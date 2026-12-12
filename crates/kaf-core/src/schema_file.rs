//! Prepare a local schema for compatibility checks and registration (RFC 0005).

use kaf_codec::registry::{NewSchema, Reference, RegistryClient, RegistryError};
use kaf_codec::{CodecError, Compiled, SchemaType, Subject, SubjectVersion, Version};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("cannot resolve the latest version of {subject}: {source}")]
    Latest {
        subject: Subject,
        #[source]
        source: RegistryError,
    },
    #[error(transparent)]
    Compile(#[from] CodecError),
}

/// Registry paths omit the default context, but an unqualified reference
/// inherits the *owner's* context. Make a cross-context default explicit.
pub(crate) fn reference(
    owner: &Subject,
    name: &str,
    dependency: &Subject,
    version: i32,
) -> Reference {
    Reference {
        name: name.to_owned(),
        subject: if !owner.is_default_context() && dependency.is_default_context() {
            format!(":.:{}", dependency.name)
        } else {
            dependency.qualified()
        },
        version,
    }
}

/// Resolve each NAME=SUBJECT[@VERSION] against the actual owner, not the
/// profile's default context. Compile the exact bindings sent to the registry.
pub async fn prepare<'a>(
    reg: &RegistryClient,
    owner: &Subject,
    kind: SchemaType,
    text: String,
    bindings: impl IntoIterator<Item = &'a str>,
    file: &str,
) -> Result<NewSchema, Error> {
    let mut schema = NewSchema::new(kind, text);
    for item in bindings {
        let (name, value) = item
            .split_once('=')
            .filter(|(name, _)| !name.is_empty())
            .ok_or_else(|| {
                Error::Invalid("expected NAME=SUBJECT[@VERSION] for each reference".into())
            })?;
        let binding = SubjectVersion::parse(value, Some(&owner.context)).map_err(Error::Invalid)?;
        let version = match binding.version {
            Version::Number(v) => v,
            Version::Latest => {
                reg.version(&binding.subject, Version::Latest, false)
                    .await
                    .map_err(|source| Error::Latest {
                        subject: binding.subject.clone(),
                        source,
                    })?
                    .version
            }
        };
        schema
            .references
            .push(reference(owner, name, &binding.subject, version));
    }
    Compiled::from_registry(
        reg,
        kind,
        &schema.schema,
        &schema.references,
        &owner.context,
        file,
    )
    .await?;
    Ok(schema)
}
