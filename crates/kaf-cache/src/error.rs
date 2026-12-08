use std::io;
use std::path::{Path, PathBuf};

/// Cache errors. The cache never fails a read that Kafka could serve, so
/// front ends treat every error as "miss, fetch from the broker".
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cache I/O error on {path}: {source}")]
    Io { path: PathBuf, source: io::Error },
    #[error("cache data is corrupt: {0}")]
    Corrupt(String),
    #[error("invalid cache input: {0}")]
    Invalid(String),
}

pub type Result<T> = std::result::Result<T, Error>;

pub(crate) trait IoContext<T> {
    fn at(self, path: &Path) -> Result<T>;
}

impl<T> IoContext<T> for io::Result<T> {
    fn at(self, path: &Path) -> Result<T> {
        self.map_err(|source| Error::Io {
            path: path.to_path_buf(),
            source,
        })
    }
}
