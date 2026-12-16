//! The failed jobs table of Laravel Go and Laravel Rust.

use sqlx::AnyPool;

use crate::Result;
use crate::database::{self, Dialect};

/// The app's failed jobs table, which Laravel Go and Laravel Rust create with the same columns.
/// A [`Worker`](crate::Worker) given one in [`WorkerOptions`](crate::WorkerOptions) writes each
/// native job that fails for good to it the way they do. The app's `queue:failed` then lists the
/// job and `queue:retry` pushes it back on its queue.
#[derive(Debug, Clone)]
pub struct NativeFailedJobs {
    pool: AnyPool,
    dialect: Dialect,
    table: String,
    connection: String,
}

impl NativeFailedJobs {
    /// The table named `table` (`failed_jobs` in a fresh app) on `pool`. `connection` is the
    /// app's name for the queue connection the worker reads, `redis` in a fresh app.
    /// `queue:retry` pushes the job back on it. Call `sqlx::any::install_default_drivers()`
    /// before connecting the pool.
    pub fn new(pool: AnyPool, table: &str, connection: &str) -> Result<Self> {
        database::validate_table_name(table)?;
        Ok(Self {
            dialect: Dialect::of(&pool),
            pool,
            table: table.into(),
            connection: connection.into(),
        })
    }

    /// Writes a job that failed for good, replacing an earlier failure of the same job as the
    /// frameworks do. A job whose ID isn't a UUID, such as one that can't be read, gets a new
    /// one.
    pub(crate) async fn record(
        &self,
        id: &str,
        queue: &str,
        payload: &str,
        error: &str,
    ) -> Result<()> {
        let id = match uuid::Uuid::try_parse(id) {
            Ok(_) => id.to_owned(),
            Err(_) => uuid::Uuid::now_v7().to_string(),
        };
        let delete = format!("DELETE FROM {} WHERE job_id = ?", self.table);
        sqlx::query(self.dialect.sql(&delete))
            .bind(&id)
            .execute(&self.pool)
            .await?;
        let insert = format!(
            "INSERT INTO {} (job_id, connection, queue, payload, error, failed_at) VALUES (?, ?, ?, ?, ?, ?ts)",
            self.table
        );
        sqlx::query(self.dialect.sql(&insert))
            .bind(&id)
            .bind(&self.connection)
            .bind(queue)
            .bind(payload)
            .bind(error)
            .bind(database::now())
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
