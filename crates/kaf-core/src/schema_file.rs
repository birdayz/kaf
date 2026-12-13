//! Prepare a local schema for compatibility checks and registration (RFC 0005).

use kaf_codec::registry::{NewSchema, PreparedSchema, Reference, RegistryClient, RegistryError};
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
/// The result keeps the proof of the dependency reads: send it only through the
/// `*_prepared` client methods, which re-verify that proof on every request.
pub async fn prepare<'a>(
    reg: &RegistryClient,
    owner: &Subject,
    kind: SchemaType,
    text: String,
    bindings: impl IntoIterator<Item = &'a str>,
    file: &str,
) -> Result<PreparedSchema, Error> {
    owner.validate().map_err(Error::Invalid)?;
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
            Version::Latest => -1,
        };
        schema
            .references
            .push(reference(owner, name, &binding.subject, version));
    }
    let (prepared, refs) = reg
        .prepare_file(schema, &owner.context)
        .await
        .map_err(|e| match e.latest {
            Some(subject) => Error::Latest {
                subject,
                source: e.source,
            },
            None => Error::Compile(e.source.into()),
        })?;
    Compiled::compile(kind, prepared.schema().schema.as_str(), &refs, file)?;
    Ok(prepared)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaf_codec::registry::RegistryConfig;
    use kaf_testkit::registry::serve;

    #[tokio::test]
    async fn prepare_rejects_an_unchecked_owner_before_resolving_latest() {
        let server = serve(vec![]).await;
        let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
        // No CLI or form validation here. The binding is valid independently
        // of the owner's context, so it cannot hide a missing owner check.
        for name in [
            ":.::.other:orders",
            ":.src::.other:orders",
            ":..:orders",
            ":..billing:orders",
        ] {
            let owner = Subject::parse(name, Some(".profile"));
            let err = prepare(
                &reg,
                &owner,
                SchemaType::Avro,
                "\"Dep\"".into(),
                ["Dep=:.src:dep@latest"],
                "orders.avsc",
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, Error::Invalid(ref reason) if reason.contains("ambiguous subject")),
                "{name}: {err}"
            );
            assert!(server.recorded.requests.lock().unwrap().is_empty());
        }
    }
}
