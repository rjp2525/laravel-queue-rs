//! Produce and consume Laravel queue jobs on Redis from Rust.

mod encrypter;
mod payload;
pub mod php;

pub use encrypter::Encrypter;
pub use payload::{
    CALL_QUEUED_HANDLER, LaravelVersion, NATIVE_VERSION, NativePayload, Payload, PayloadData,
    backoff_seconds,
};

/// What can go wrong outside a job.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Php(#[from] php::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    /// A bad key or cipher, a payload that fails its MAC or a command that can't be read.
    #[error("{0}")]
    Invalid(String),
}

/// This crate's result.
pub type Result<T, E = Error> = std::result::Result<T, E>;
