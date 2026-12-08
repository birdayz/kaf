/// Errors from the Kafka client facade.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Config(String),
    #[error("topic {0} not found")]
    TopicNotFound(String),
    #[error("{0}")]
    Kafka(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub(crate) fn from_krafka(e: krafka::error::KrafkaError) -> Self {
        Self::Kafka(e.to_string())
    }
}
