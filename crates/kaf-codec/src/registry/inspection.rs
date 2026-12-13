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
        self.inspection(read, schema)
    }

    /// Use the default context only on a definite missing-ID response.
    pub async fn inspect_id_with_fallback(
        &self,
        context: &str,
        id: i32,
    ) -> Result<SchemaInspection<'_>, RegistryError> {
        let (read, schema) = self.numeric_in_context(context, id).await?;
        self.inspection(read, schema)
    }

    fn inspection(
        &self,
        read: NumericRead,
        schema: Arc<Schema>,
    ) -> Result<SchemaInspection<'_>, RegistryError> {
        self.inspect_numeric(&read)?;
        Ok(SchemaInspection {
            registry: self,
            context: read.context.clone(),
            read: Some(read),
            schema,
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
            self.confirm_writer(read, None, &schema)?;
        }
        Ok(SchemaInspection {
            registry: self,
            context,
            read,
            schema,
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
        let subjects = if let Some(read) = &self.read {
            self.registry.inspect_numeric(read)?;
            let revision = self.registry.subjects_revision(&read.context);
            let result = self.registry.subjects_for_id(&read.context, read.id).await;
            self.registry.inspect_numeric(read)?;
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
