//! Produce and consume Laravel queue jobs on Redis from Rust.
//!
//! - [`LaravelQueue`] shares a queue with Laravel's PHP workers and dispatchers: Laravel's keys,
//!   Lua scripts and payload JSON (Laravel 10 to 13), with commands in PHP's
//!   [`serialize`](php::serialize) format, encrypted when the job is `ShouldBeEncrypted`.
//! - [`NativeQueue`] shares a queue with Laravel's Rust and Go frameworks.
//! - [`HorizonQueue`] wraps a [`LaravelQueue`] so its jobs show up in Laravel Horizon.
//! - [`Worker`] runs jobs from either one by name, with Laravel's retry rules.
//!
//! ```no_run
//! use std::sync::Arc;
//! use laravel_queue::{LaravelConfig, LaravelQueue, Payload, Worker, WorkerOptions, php::Value};
//!
//! # async fn demo() -> laravel_queue::Result<()> {
//! let client = laravel_queue::redis::Client::open("redis://127.0.0.1/")?;
//! let queue = Arc::new(LaravelQueue::connect(client, LaravelConfig::default()).await?);
//!
//! let command = Value::object("App\\Jobs\\SendInvoice", [("invoiceId", Value::Int(42))]);
//! queue.dispatch("default", Payload::new(&command)?, None).await?;
//!
//! let mut worker = Worker::new(queue, WorkerOptions::default());
//! worker.on("App\\Jobs\\SendInvoice", |job| async move {
//!     let id = job.command().and_then(|c| c.get("invoiceId")).and_then(|v| v.as_int());
//!     println!("sending invoice {id:?}");
//!     Ok(())
//! });
//! worker.run(std::future::pending()).await;
//! # Ok(())
//! # }
//! ```

mod cache;
#[cfg(feature = "database")]
mod database;
mod encrypter;
#[cfg(feature = "database")]
mod failed;
mod horizon;
#[cfg(feature = "database")]
mod native_failed;
mod payload;
pub mod php;
mod queue;
mod worker;

/// The redis crate this one is built on, for its `Client`.
pub use ::redis;
/// The sqlx crate the database features are built on, for its `AnyPool`.
#[cfg(feature = "database")]
pub use ::sqlx;

pub use cache::Cache;
pub use encrypter::Encrypter;
#[cfg(feature = "database")]
pub use failed::FailedJobs;
pub use horizon::{HorizonConfig, HorizonQueue, HorizonTrim};
#[cfg(feature = "database")]
pub use native_failed::NativeFailedJobs;
pub use payload::{
    CALL_QUEUED_HANDLER, LaravelVersion, NATIVE_VERSION, NativePayload, Payload, PayloadData,
    backoff_seconds,
};
pub use queue::{LEASE, LaravelConfig, LaravelQueue, NativeQueue};
pub use worker::{
    BoxError, Driver, Job, JobError, JobKind, JobOptions, Reserved, Worker, WorkerOptions,
};

/// What can go wrong outside a job.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Php(#[from] php::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Redis(#[from] redis::RedisError),
    #[cfg(feature = "database")]
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    /// A bad key or cipher, a payload that fails its MAC or a command that can't be read.
    #[error("{0}")]
    Invalid(String),
}

/// This crate's result.
pub type Result<T, E = Error> = std::result::Result<T, E>;
