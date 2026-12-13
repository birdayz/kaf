//! Keep an ID's original cache revision until we can pair it with its subjects.
//! A global GUID can stand alone, but only a verified local ID has owners.

use super::*;
use crate::{CodecError, Compiled};

/// A pending inspection. Multiple frame counts can share one subject lookup.
pub struct SchemaInspection<'a> {
    registry: &'a RegistryClient,
    context: String,
    read: Option<NumericRead>,
    schema: Arc<Schema>,
    typed: Option<TypedWriter>,
}

/// A consistent snapshot. Lack of permission to list subjects need not hide
/// the schema, but a disputed numeric identity invalidates the entire result.
pub struct SchemaDetails {
    pub context: String,
    pub id: Option<i32>,
    pub schema: Arc<Schema>,
    pub subjects: Result<Vec<SubjectVersionRef>, RegistryError>,
}

impl RegistryClient {
    /// Inspect an ID in exactly the requested context.
    pub async fn inspect_id(
        &self,
        context: &str,
        id: i32,
    ) -> Result<SchemaInspection<'_>, RegistryError> {
        let read = self.numeric_read(context, id)?;
        let schema = self.read_numeric(&read).await?;
        self.inspection(read, schema).await
    }

    /// Use the default context only on a definite missing-ID response.
    pub async fn inspect_id_with_fallback(
        &self,
        context: &str,
        id: i32,
    ) -> Result<SchemaInspection<'_>, RegistryError> {
        let (read, schema) = self.numeric_in_context(context, id).await?;
        self.inspection(read, schema).await
    }

    async fn inspection(
        &self,
        read: NumericRead,
        schema: Arc<Schema>,
    ) -> Result<SchemaInspection<'_>, RegistryError> {
        // A differently spelled global document is compared as a typed writer
        // with its pinned imports, resolved only when the cached pair differs.
        let typed = if self.numeric_needs_typed(&read, &schema) {
            let (imports, proof) =
                Box::pin(self.resolve_tracked(&schema.references, &read.context)).await?;
            proof.check()?;
            Some(TypedWriter::new(schema.binding(), imports.into(), true))
        } else {
            None
        };
        self.inspect_numeric(&read, typed.as_ref())?;
        Ok(SchemaInspection {
            registry: self,
            context: read.context.clone(),
            read: Some(read),
            schema,
            typed,
        })
    }

    /// Keep a GUID's local ID only if both endpoints agree about the writer.
    pub async fn inspect_guid(
        &self,
        guid: Uuid,
        context: &str,
    ) -> Result<SchemaInspection<'_>, CodecError> {
        let mut context = parse_context(context).map_err(CodecError::Usage)?;
        let mut schema = self.schema_by_guid(guid).await?;
        let read =
            Compiled::verify_guid(self, guid, Arc::make_mut(&mut schema), false, &mut context)
                .await?;
        if let Some(read) = &read {
            // The ID and GUID documents may spell one writer differently: carry
            // the GUID document's typed form (with its pinned imports) so the
            // numeric comparison accepts equivalents.
            let (imports, proof) = self.resolve_tracked(&schema.references, &context).await?;
            proof.check()?;
            let typed = TypedWriter::new(schema.binding(), imports.into(), true);
            self.confirm_writer(read, None, Some(&typed), &schema)?;
        }
        Ok(SchemaInspection {
            registry: self,
            context,
            read,
            schema,
            typed: None,
        })
    }
}

impl SchemaInspection<'_> {
    pub fn context(&self) -> &str {
        &self.context
    }

    pub fn id(&self) -> Option<i32> {
        self.read.as_ref().map(|read| read.id)
    }

    pub(crate) fn into_schema(self) -> (String, Arc<Schema>) {
        (self.context, self.schema)
    }

    /// Check before requesting subjects and again after the network round trip.
    /// Re-reading the current revision here would bless a replaced writer.
    pub async fn details(self) -> Result<SchemaDetails, RegistryError> {
        self.details_within(None).await
    }

    /// Like [`details`](Self::details), but the owner list itself may use at
    /// most `budget`. If it runs out, the owners are an unavailable list
    /// (a transport error in `subjects`) while the writer is still returned
    /// only after the same checks as any other outcome: the ID's revision
    /// must be unchanged and the numeric read still current.
    pub async fn details_within(
        self,
        budget: Option<std::time::Duration>,
    ) -> Result<SchemaDetails, RegistryError> {
        let subjects = if let Some(read) = &self.read {
            self.registry.inspect_numeric(read, self.typed.as_ref())?;
            let revision = self.registry.subjects_revision(&read.context);
            let listing = self.registry.subjects_for_id(&read.context, read.id);
            let result = match budget {
                None => listing.await,
                Some(budget) => tokio::time::timeout(budget, listing)
                    .await
                    .unwrap_or_else(|_| {
                        Err(RegistryError::Transport {
                            url: format!("schemas/ids/{}/versions", read.id),
                            message: "the owner list did not arrive within its budget".into(),
                        })
                    }),
            };
            self.registry.inspect_numeric(read, self.typed.as_ref())?;
            if revision != self.registry.subjects_revision(&read.context) {
                return Err(self.registry.invalid(
                    &[
                        "schemas".into(),
                        "ids".into(),
                        read.id.to_string(),
                        "versions".into(),
                    ],
                    "schema subjects may have changed during lookup; refresh the list",
                ));
            }
            result
        } else {
            Ok(Vec::new())
        };
        Ok(SchemaDetails {
            id: self.id(),
            context: self.context,
            schema: self.schema,
            subjects,
        })
    }
}
