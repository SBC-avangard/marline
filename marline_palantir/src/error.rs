use marline_index::index::IndexError;
use thiserror::Error;

/// Errors that can occur in the Palantir pipeline.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PalantirError {
    /// The chunking operation failed.
    #[error("chunking failed: {0}")]
    ChunkError(String),

    /// Hashing or super-feature generation failed.
    #[error("hashing failed: {0}")]
    HashError(String),

    /// A metadata operation failed.
    #[error("metadata error: {0}")]
    MetadataError(String),

    /// An operation on the super-feature index failed.
    #[error("super-feature index failed")]
    Index(#[source] IndexError),

    /// Reading the input stream failed.
    #[error("reading input failed")]
    Read(#[source] std::io::Error),

    /// Lossless (de)compression of a stored block failed.
    #[error("compression failed")]
    Compression(#[source] std::io::Error),

    /// The store holds no block under the requested fingerprint.
    #[error("no stored block with fingerprint {0}")]
    UnknownBlock(String),

    /// The store contradicts itself, e.g. a delta whose base is not an
    /// independent block.
    #[error("corrupt store: {0}")]
    CorruptStore(String),
}
