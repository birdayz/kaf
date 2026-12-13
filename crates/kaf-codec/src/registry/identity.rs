//! Writer verification and masking both compare exact schema text and a set
//! of qualified bindings. Protection evidence alone cannot certify an alias.

use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Fingerprint([u8; 32]);

impl Fingerprint {
    pub(super) fn of(context: &str, schema: &Schema) -> Result<Self, RegistryError> {
        Self::new(
            context,
            schema.schema_type,
            &schema.schema,
            &schema.references,
        )
    }

    pub(super) fn new(
        context: &str,
        format: SchemaType,
        text: &str,
        references: &[Reference],
    ) -> Result<Self, RegistryError> {
        let mut hash = Sha256::new();
        let mut field = |value: &str| {
            hash.update(value.len().to_be_bytes());
            hash.update(value);
        };
        field(format.registry_name());
        field(text);
        for (name, subject, version) in writer::bindings(context, references)? {
            field(name);
            field(&subject.context);
            field(&subject.name);
            field(&version.to_string());
        }
        Ok(Self(hash.finalize().into()))
    }
}

/// The GUID endpoint may be unavailable, or return no numeric ID. Neither
/// the first successful GET nor the first verified binding can be replaced
/// during the client's lifetime. Thus a concurrent miss cannot overwrite a
/// writer already being compiled, even if the two selectors use different IDs.
#[derive(Default)]
pub(super) struct GuidAuthority {
    pub(super) response: Option<Arc<Schema>>,
    verified: Option<(String, Fingerprint)>,
}

impl GuidAuthority {
    // Global replies have no owner. Interpret relative references in the
    // context where the writer was verified, not the context of a later GET.
    pub(super) fn publish(&mut self, context: &str, schema: Arc<Schema>) -> Option<Arc<Schema>> {
        if let Some((owner, writer)) = &self.verified {
            if Fingerprint::of(owner, &schema).ok()? != *writer {
                return None;
            }
        } else if let Some(previous) = &self.response
            && !previous.same_writer_in(context, &schema)
        {
            return None;
        }
        Some(self.response.get_or_insert(schema).clone())
    }

    /// Inspecting a local claim is not enough to assign a context to a
    /// global response. Only a successful verification can do that.
    pub(super) fn agrees(&self, context: &str, writer: Fingerprint) -> bool {
        if let Some((_, previous)) = self.verified {
            return previous == writer;
        }
        self.response
            .as_ref()
            .is_none_or(|reply| Fingerprint::of(context, reply).ok() == Some(writer))
    }

    pub(super) fn confirm(&mut self, context: &str, writer: Fingerprint) -> bool {
        if !self.agrees(context, writer) {
            return false;
        }
        self.verified
            .get_or_insert_with(|| (context.to_owned(), writer));
        true
    }
}

impl Schema {
    pub(crate) fn same_writer_in(&self, context: &str, other: &Self) -> bool {
        self.same_writer_across(context, other, context)
    }

    pub(crate) fn same_writer_across(&self, owner: &str, other: &Self, other_owner: &str) -> bool {
        if self.schema_type != other.schema_type || self.schema != other.schema {
            return false;
        }
        if owner == other_owner {
            return same_bindings(owner, &self.references, &other.references);
        }
        // Even identical relative spellings can select different children.
        writer::bindings(owner, &self.references)
            .ok()
            .zip(writer::bindings(other_owner, &other.references).ok())
            .is_some_and(|(a, b)| a == b)
    }
}

impl ProtectedInputs {
    // Both publishing a numeric GET and certifying a selector must check the
    // exact same prior observation. Callers handle stale revisions separately.
    pub(super) fn numeric_conflict(
        &mut self,
        key: &LocalId,
        guid: Option<Uuid>,
        writer: Fingerprint,
        format: SchemaType,
    ) -> bool {
        let prior = self.numeric.get(key);
        let other = self
            .cached_guid(key)
            .or_else(|| prior.and_then(|state| state.verified))
            .zip(guid)
            .filter(|(a, b)| a != b);
        if other.is_none()
            && prior
                .and_then(|state| state.writer)
                .is_none_or(|old| old == writer)
        {
            return false;
        }
        self.invalidate_numeric(key);
        if let Some((a, b)) = other {
            self.dispute_guids(key.clone(), a, b, format);
        }
        true
    }
}
