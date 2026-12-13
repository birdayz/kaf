//! Registry schemas compiled into codecs.

use crate::avro::AvroCodec;
use crate::contract::Contract;
use crate::error::CodecError;
use crate::json_schema::JsonSchemaCodec;
use crate::protobuf::ProtoSchema;
use crate::registry::{
    NumericRead, RegistryClient, RegistryError, ResolvedReference, Schema, SchemaType, TypedWriter,
    VersionProof,
};

// Exact bindings need no import reads. Keep the typed witness of a spelling
// difference for inspections that will recheck the same pair.
pub(crate) struct AliasProof {
    pub(crate) writer: TypedWriter,
    pub(crate) versions: VersionProof,
}

impl AliasProof {
    pub(crate) async fn resolve(
        reg: &RegistryClient,
        context: &str,
        schema: &Schema,
    ) -> Result<Box<Self>, RegistryError> {
        // JSON compares the documents and their bindings, not the contents
        // of the referenced schemas. A denied child must not hide a verdict.
        let (imports, versions) =
            if schema.schema_type == SchemaType::Json || schema.references.is_empty() {
                Default::default()
            } else {
                reg.resolve_tracked(&schema.references, context).await?
            };
        Ok(Box::new(Self {
            writer: TypedWriter::new(schema.binding(), imports.into(), true),
            versions,
        }))
    }
}

enum AliasMatch {
    Exact,
    Equivalent(Box<AliasProof>),
    Different,
}

/// A schema ready to decode/encode.
#[derive(Debug)]
pub enum Compiled {
    Avro(AvroCodec),
    Protobuf(ProtoSchema),
    Json(JsonSchemaCodec),
}

impl Compiled {
    /// Compiles schema text with its resolved references (dependencies first).
    /// `what` names the schema in errors (e.g. "id 42", "orders-value@3").
    pub fn compile(
        schema_type: SchemaType,
        text: &str,
        references: &[ResolvedReference],
        what: &str,
    ) -> Result<Self, CodecError> {
        let err = |message: String| CodecError::Schema {
            format: schema_type,
            what: what.to_string(),
            message,
        };
        if let Some(dep) = references
            .iter()
            .find(|r| r.info.schema_type != schema_type)
        {
            return Err(err(format!(
                "reference {:?} has type {}, expected {schema_type}; check the registered dependency",
                dep.name, dep.info.schema_type
            )));
        }
        match schema_type {
            SchemaType::Avro => {
                let refs: Vec<&str> = references.iter().map(|r| r.info.schema.as_str()).collect();
                AvroCodec::parse(text, &refs)
                    .map(Compiled::Avro)
                    .map_err(err)
            }
            SchemaType::Protobuf => {
                let mut imports = crate::registry::ProtobufImports::default();
                let mut refs = Vec::with_capacity(references.len());
                for r in references {
                    imports
                        .bind(&r.name, &r.subject, r.info.version)
                        .map_err(err)?;
                    refs.push((r.name.clone(), r.info.schema.clone()));
                }
                ProtoSchema::compile(text, &refs)
                    .map(Compiled::Protobuf)
                    .map_err(err)
            }
            SchemaType::Json => JsonSchemaCodec::parse_refs(
                text,
                references
                    .iter()
                    .map(|r| (r.name.as_str(), r.info.schema.as_str())),
            )
            .map(Compiled::Json)
            .map_err(err),
        }
    }

    /// Resolve a global GUID for browsing without attributing another
    /// context's subjects to it. An unverified numeric ID is never returned.
    pub async fn guid_in_context(
        reg: &RegistryClient,
        guid: uuid::Uuid,
        context: &str,
    ) -> Result<(String, std::sync::Arc<Schema>), CodecError> {
        Ok(reg.inspect_guid(guid, context).await?.into_schema())
    }

    /// A GUID is global but numeric IDs and unqualified references are not.
    /// Keep a numeric ID only after verification. Even on error, keep any
    /// encryption rule learned for this GUID so the decoder can mask the side.
    pub(crate) async fn verify_guid(
        reg: &RegistryClient,
        guid: uuid::Uuid,
        schema: &mut Schema,
        numeric: bool,
        context: &mut String,
    ) -> Result<Option<NumericRead>, CodecError> {
        Self::verify_guid_writer(reg, guid, schema, numeric, context)
            .await
            .map(|(read, _)| read)
    }

    pub(crate) async fn verify_guid_writer(
        reg: &RegistryClient,
        guid: uuid::Uuid,
        schema: &mut Schema,
        numeric: bool,
        context: &mut String,
    ) -> Result<(Option<NumericRead>, Option<Box<AliasProof>>), CodecError> {
        let matches = |s: &Schema| Self::guid(s).ok().flatten() == Some(guid);
        // schema_by_guid already validated and filled the global GUID.
        debug_assert!(matches(schema));
        let relative = schema
            .references
            .iter()
            .any(|r| crate::subject::Subject::split_qualified(&r.subject).is_none());
        // Relative imports follow the selected context (after ID fallback),
        // never a different context just because it certified this GUID.
        let check_context = |context: &str, schema: &Schema| {
            if relative
                && let Some(owner) = reg.verified_guid_owner(guid)
                && owner != context
                && !schema.same_bindings_across(context, schema, &owner)
            {
                return Err(reg.guid_conflict(guid));
            }
            Ok(())
        };
        let Some(id) = schema.id.take() else {
            check_context(context, schema)?;
            return Ok((None, None));
        };
        let (read, destination) = match reg.numeric_in_context(context, id).await {
            Ok((read, s)) if matches(&s) => (read, s),
            // Without local references, a GUID frame is self-sufficient.
            // Do not attribute another context's subjects to this schema.
            _ if !numeric && !relative => return Ok((None, None)),
            Err(e) => return Err(e.into()),
            Ok((read, _)) => {
                return Err(CodecError::Usage(format!(
                    "schema ID {id} in destination context {} does not verify GUID {guid}; check schema-registry.context or select the registered subject explicitly",
                    read.context
                )));
            }
        };
        // The association is now confirmed for protection even if metadata
        // disagrees. Public output still requires successful reconciliation.
        context.clone_from(&read.context);
        schema.id = Some(id);
        reg.protect_input(context, Some(id), Some(guid), false);
        let aliases = [(context.as_str(), &*destination)];
        // Refusing a rebind must not dispute a numeric writer that may
        // qualify the same reference correctly.
        if let Err(error) = check_context(context, schema) {
            Self::reconcile(schema, &aliases, false)?;
            return Err(error.into());
        }
        let same = Self::aliases_agree(reg, context, schema, &aliases, None).await;
        let disputed = matches!(same, Ok(AliasMatch::Different));
        let result = Self::reconcile(schema, &aliases, disputed);
        if result.is_err() {
            reg.reject_writer(&read, disputed, None);
        }
        result?;
        let typed = match same? {
            AliasMatch::Equivalent(writer) => Some(writer),
            _ => None,
        };
        Ok((Some(read), typed))
    }

    fn guid(schema: &Schema) -> Result<Option<uuid::Uuid>, CodecError> {
        schema
            .guid
            .as_deref()
            .map(uuid::Uuid::parse_str)
            .transpose()
            .map_err(|_| {
                CodecError::Usage(
                    "the registry returned an invalid schema GUID; check the registry context"
                        .into(),
                )
            })
    }

    /// Verify a direct numeric read against its global alias, if present.
    pub(crate) async fn verify_numeric(
        reg: &RegistryClient,
        read: &NumericRead,
        schema: &mut Schema,
    ) -> Result<(), CodecError> {
        Self::verify_aliases(reg, read, schema, None, None, None).await
    }

    /// For versions and registration results, keep the context-local ID
    /// response until the global endpoint has also supplied its evidence.
    pub(crate) async fn verify_version(
        reg: &RegistryClient,
        read: &NumericRead,
        schema: &mut Schema,
        local: Option<&Schema>,
        owner: &VersionProof,
        documents: Option<&[ResolvedReference]>,
    ) -> Result<(), CodecError> {
        Self::verify_aliases(reg, read, schema, local, Some(owner), documents).await
    }

    async fn verify_aliases(
        reg: &RegistryClient,
        read: &NumericRead,
        schema: &mut Schema,
        local: Option<&Schema>,
        owner: Option<&VersionProof>,
        documents: Option<&[ResolvedReference]>,
    ) -> Result<(), CodecError> {
        let observed_numeric = owner.is_none() || local.is_some();
        let context = &read.context;
        let id = read.id;
        // A malformed GUID or a later failed lookup must not discard a rule
        // learned for the requested ID, even on a previously cached writer.
        let protected = Contract::enabled(schema.rule_set.as_ref())
            || local.is_some_and(|s| Contract::enabled(s.rule_set.as_ref()));
        // A denied ID endpoint leaves no cached writer for a decoder to use.
        // Keep the format with any protection found through another selector.
        let format = Some(schema.schema_type);
        reg.protect(context, Some(id), None, protected, format);
        let claimed = Self::guid(schema)?;
        let numeric = local.map(Self::guid).transpose()?.flatten();
        let mismatch = claimed.zip(numeric).is_some_and(|(a, b)| a != b);
        if mismatch {
            // This version is already disproved. Withdraw it under the
            // original claim and ID fences before a cancellable global GET.
            // Still request that GUID for any protection it discloses.
            reg.reject_writer(read, true, owner);
        }
        let guid = claimed.or(numeric);
        let global = match guid {
            Some(guid) => match reg.schema_by_guid(guid).await {
                Ok(schema) => Some(schema),
                Err(
                    e @ (RegistryError::InvalidResponse { .. } | RegistryError::ReferenceLimit),
                ) => {
                    // A contradictory response is not a missing endpoint. Keep
                    // any protection it reported without certifying the alias.
                    if reg.protect_input(context, None, Some(guid), false) {
                        reg.protect(context, Some(id), None, true, format);
                    }
                    if !mismatch {
                        reg.reject_writer(read, observed_numeric, None);
                    }
                    return Err(e.into());
                }
                Err(_) => None,
            },
            None => None,
        };
        if mismatch {
            if global.is_some_and(|s| Contract::enabled(s.rule_set.as_ref())) {
                reg.protect(context, Some(id), None, true, format);
            }
            return Err(CodecError::Usage(
                "the registry returned mismatched schema GUIDs; check the registry context".into(),
            ));
        }
        let verified = guid
            .filter(|_| global.as_ref().is_some_and(|s| !s.references.is_empty()))
            .and_then(|g| reg.verified_guid_owner(g));
        let global_context = verified.as_deref().unwrap_or(context);
        let aliases: Vec<_> = local
            .map(|s| (context.as_str(), s))
            .into_iter()
            .chain(global.as_deref().map(|s| (global_context, s)))
            .collect();
        // schema_by_guid already checked that the global GUID agrees.
        let same = Self::aliases_agree(reg, context, schema, &aliases, documents).await;
        let disputed = matches!(same, Ok(AliasMatch::Different));
        let result = Self::reconcile(schema, &aliases, disputed);
        let protected = protected || Contract::enabled(schema.rule_set.as_ref());
        if result.is_err() {
            // A masking link is not a successful writer verification.
            reg.protect(context, Some(id), guid, protected, format);
            reg.reject_writer(
                read,
                observed_numeric && disputed,
                owner.filter(|_| disputed),
            );
            if disputed
                && global_context != context
                && let Some((guid, global)) = guid.zip(global.as_deref())
                && !schema.same_bindings_across(context, global, global_context)
            {
                return Err(reg.guid_conflict(guid).into());
            }
        } else if protected {
            // File selectors still have to compare the submitted writer. Keep
            // protection now, but defer the identity commit until then.
            reg.protect(context, Some(id), None, true, format);
        }
        schema.guid = guid.map(|g| g.to_string());
        result?;
        same?;
        Ok(())
    }

    // A selector, the local ID and its global alias may use different wire
    // spellings. Only resolve imports on a text miss; a file already has its
    // pinned documents. Final certification rechecks the completed graph.
    async fn aliases_agree(
        reg: &RegistryClient,
        context: &str,
        schema: &Schema,
        aliases: &[(&str, &Schema)],
        documents: Option<&[ResolvedReference]>,
    ) -> Result<AliasMatch, CodecError> {
        if aliases
            .iter()
            .any(|(owner, other)| !schema.same_bindings_across(context, other, owner))
        {
            return Ok(AliasMatch::Different);
        }
        if aliases
            .iter()
            .all(|(_, other)| schema.schema == other.schema)
        {
            return Ok(AliasMatch::Exact);
        }
        let proof = match documents {
            Some(known) => Box::new(AliasProof {
                writer: TypedWriter::new(schema.binding(), known.into(), true),
                versions: VersionProof::default(),
            }),
            None => AliasProof::resolve(reg, context, schema).await?,
        };
        let same = aliases
            .iter()
            .all(|(owner, other)| proof.writer.matches_across(context, owner, other.binding()));
        proof.versions.check()?;
        Ok(if same {
            AliasMatch::Equivalent(proof)
        } else {
            AliasMatch::Different
        })
    }

    /// Decide whether the writer is protected *before* checking any pair.
    /// Keep a learned rule even on a conflict: the decoder must fail closed.
    fn reconcile(
        schema: &mut Schema,
        aliases: &[(&str, &Schema)],
        disputed: bool,
    ) -> Result<(), CodecError> {
        for (_, alias) in aliases {
            if Contract::enabled(alias.rule_set.as_ref()) {
                if Contract::enabled(schema.rule_set.as_ref()) && schema.rule_set != alias.rule_set
                {
                    return Err(CodecError::Usage("registry responses returned conflicting encryption rules; check the registry context".into()));
                }
                schema.rule_set.clone_from(&alias.rule_set);
            }
        }
        let protected = Contract::enabled(schema.rule_set.as_ref());
        for (_, alias) in aliases {
            if let Some(meta) = &alias.metadata {
                if protected && schema.metadata.as_ref().is_some_and(|m| m != meta) {
                    return Err(CodecError::Usage("registry responses returned conflicting protection metadata; check the registry context".into()));
                }
                schema.metadata.get_or_insert_with(|| meta.clone());
            }
        }
        if disputed {
            let kind = if protected {
                "protected schemas"
            } else {
                "writer schemas"
            };
            return Err(CodecError::Usage(format!(
                "registry responses returned conflicting {kind} or references; check the registry context"
            )));
        }
        Ok(())
    }

    /// A registry may normalize file text. Compare the parsed writer, not
    /// Avro parsing canonical form (which loses logical types and scales).
    /// Only the root writer is compared; callers must check reference
    /// bindings separately and compile both against the same dependencies.
    pub fn same_writer(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Json(a), Self::Json(b)) => {
                crate::json_schema::same_writer(a.schema(), b.schema())
            }
            (Self::Avro(a), Self::Avro(b)) => {
                matches!((serde_json::to_value(a.schema()), serde_json::to_value(b.schema())), (Ok(a), Ok(b)) if a == b)
            }
            (Self::Protobuf(a), Self::Protobuf(b)) => {
                let descriptor = |schema: &ProtoSchema| {
                    let mut file = schema.file().file_descriptor_proto().clone();
                    file.source_code_info = None;
                    file
                };
                descriptor(a) == descriptor(b)
            }
            _ => false,
        }
    }

    /// Fetches references from the registry and compiles.
    pub async fn from_registry(
        registry: &RegistryClient,
        schema_type: SchemaType,
        text: &str,
        references: &[crate::registry::Reference],
        context: &str,
        what: &str,
    ) -> Result<Self, CodecError> {
        Self::from_registry_tracked(registry, schema_type, text, references, context, what)
            .await
            .map(|(compiled, _)| compiled)
    }

    pub(crate) async fn from_registry_tracked(
        registry: &RegistryClient,
        schema_type: SchemaType,
        text: &str,
        references: &[crate::registry::Reference],
        context: &str,
        what: &str,
    ) -> Result<(Self, crate::registry::VersionProof), CodecError> {
        Self::from_registry_resolved(registry, schema_type, text, references, context, what)
            .await
            .map(|(compiled, proof, _)| (compiled, proof))
    }

    /// Like [`from_registry_tracked`](Self::from_registry_tracked), also returning
    /// the resolved dependency documents, so a writer plan can be seeded with
    /// their IDs and GUIDs.
    pub(crate) async fn from_registry_resolved(
        registry: &RegistryClient,
        schema_type: SchemaType,
        text: &str,
        references: &[crate::registry::Reference],
        context: &str,
        what: &str,
    ) -> Result<
        (
            Self,
            crate::registry::VersionProof,
            Vec<crate::registry::ResolvedReference>,
        ),
        CodecError,
    > {
        let (refs, proof) = registry.resolve_tracked(references, context).await?;
        let compiled = Self::compile(schema_type, text, &refs, what)?;
        proof.check()?;
        Ok((compiled, proof, refs))
    }

    pub fn schema_type(&self) -> SchemaType {
        match self {
            Compiled::Avro(_) => SchemaType::Avro,
            Compiled::Protobuf(_) => SchemaType::Protobuf,
            Compiled::Json(_) => SchemaType::Json,
        }
    }

    /// Record name for record subject strategies: Avro full name, first Protobuf
    /// message, JSON Schema `title`.
    pub fn record_name(&self) -> Option<String> {
        match self {
            Compiled::Avro(a) => a.full_name(),
            Compiled::Protobuf(p) => p.first_message().ok().map(|m| m.full_name().to_string()),
            Compiled::Json(j) => j.title(),
        }
    }
}
