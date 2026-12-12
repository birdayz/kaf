use crate::registry::{RegistryError, SchemaType};

/// Errors of decoding, encoding and schema handling.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error(transparent)]
    Registry(#[from] RegistryError),
    /// A schema that does not parse or compile.
    #[error("invalid {format} schema{}: {message}", if what.is_empty() { String::new() } else { format!(" {what}") })]
    Schema {
        format: SchemaType,
        what: String,
        message: String,
    },
    #[error("{0}")]
    Decode(String),
    #[error("{0}")]
    Encode(String),
    /// Wrong combination of options (no registry, missing record name, ...).
    #[error("{0}")]
    Usage(String),
}

impl CodecError {
    /// The registry error, if this is one (for exit codes and hints).
    pub fn registry(&self) -> Option<&RegistryError> {
        match self {
            CodecError::Registry(e) => Some(e),
            _ => None,
        }
    }
}
