//! Laravel's `job_batches` table.

use base64::Engine;
use sqlx::{AnyPool, Row};

use crate::database::{Dialect, validate_table_name};
use crate::payload::unix_now;
use crate::{Result, php};

/// Laravel's `job_batches` table. Set it on
/// [`WorkerOptions::batches`](crate::WorkerOptions::batches) and the worker records the jobs of a
/// `Bus::batch` the way Laravel's worker does.
///
/// It works on MySQL, Postgres and SQLite. Call [`sqlx::any::install_default_drivers`] before you
/// connect the pool.
#[derive(Debug, Clone)]
pub struct Batches {
    pool: AnyPool,
    table: String,
    dialect: Dialect,
}

/// A batch as a [`Batches`] update left it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Batch {
    pub id: String,
    pub total_jobs: i64,
    pub pending_jobs: i64,
    pub failed_jobs: i64,
    /// The UUIDs of the jobs that failed and weren't retried with success.
    pub failed_job_ids: Vec<String>,
    /// Unix seconds.
    pub cancelled_at: Option<i64>,
    /// Unix seconds.
    pub finished_at: Option<i64>,
    /// Laravel's `allowFailures()`.
    pub allows_failures: bool,
    /// The kinds of callbacks the batch has: `progress`, `then`, `failure`, `catch` or `finally`.
    /// They're PHP closures, which only Laravel can run.
    pub callbacks: Vec<String>,
}

impl Batches {
    /// `table` is usually `job_batches`.
    pub fn new(pool: AnyPool, table: &str) -> Result<Self> {
        validate_table_name(table)?;
        Ok(Self {
            dialect: Dialect::of(&pool),
            pool,
            table: table.into(),
        })
    }

    /// Laravel's `Batch::recordSuccessfulJob` without the callbacks. It takes one job off
    /// `pending_jobs`, drops it from `failed_job_ids` and finishes the batch once nothing is
    /// pending. `None` when the batch doesn't exist.
    pub async fn record_successful_job(&self, id: &str, job_id: &str) -> Result<Option<Batch>> {
        let batch = self
            .update_locked(id, |batch| {
                batch.pending_jobs -= 1;
                batch.failed_job_ids.retain(|failed| failed != job_id);
            })
            .await?;
        let Some(mut batch) = batch else {
            return Ok(None);
        };
        if batch.pending_jobs == 0 {
            let now = unix_now();
            let query = format!("UPDATE {} SET finished_at = ? WHERE id = ?", self.table);
            self.execute(&query, &[now], id).await?;
            batch.finished_at = Some(now);
        }
        Ok(Some(batch))
    }

    /// Laravel's `Batch::recordFailedJob` without the callbacks. It counts the failure, adds the
    /// job to `failed_job_ids` and cancels the batch on its first failure unless it allows
    /// failures. `None` when the batch doesn't exist.
    pub async fn record_failed_job(&self, id: &str, job_id: &str) -> Result<Option<Batch>> {
        let batch = self
            .update_locked(id, |batch| {
                batch.failed_jobs += 1;
                if !batch.failed_job_ids.iter().any(|failed| failed == job_id) {
                    batch.failed_job_ids.push(job_id.into());
                }
            })
            .await?;
        let Some(mut batch) = batch else {
            return Ok(None);
        };
        if batch.failed_jobs == 1 && !batch.allows_failures {
            let now = unix_now();
            let query = format!(
                "UPDATE {} SET cancelled_at = ?, finished_at = ? WHERE id = ?",
                self.table
            );
            self.execute(&query, &[now, now], id).await?;
            batch.cancelled_at = Some(now);
            batch.finished_at = Some(now);
        }
        Ok(Some(batch))
    }

    /// Laravel's `updateAtomicValues`: reads the batch with its row locked, changes it and writes
    /// the counts back in one transaction.
    async fn update_locked(
        &self,
        id: &str,
        change: impl FnOnce(&mut Batch),
    ) -> Result<Option<Batch>> {
        // SQLite locks the whole database in a write transaction instead.
        let lock = match self.dialect {
            Dialect::Sqlite => "",
            _ => " FOR UPDATE",
        };
        let select = format!(
            "SELECT total_jobs, pending_jobs, failed_jobs, failed_job_ids, options, cancelled_at, finished_at FROM {} WHERE id = ?{lock}",
            self.table
        );
        let mut tx = self.pool.begin().await?;
        let Some(row) = sqlx::query(self.dialect.sql(&select))
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
        else {
            return Ok(None);
        };
        let failed_job_ids: Option<String> = row.try_get(3)?;
        let options: Option<String> = row.try_get(4)?;
        let options = self.options(options.as_deref().unwrap_or_default());
        let mut batch = Batch {
            id: id.into(),
            total_jobs: row.try_get(0)?,
            pending_jobs: row.try_get(1)?,
            failed_jobs: row.try_get(2)?,
            failed_job_ids: match failed_job_ids.as_deref() {
                None | Some("") => Vec::new(),
                Some(ids) => serde_json::from_str(ids)?,
            },
            cancelled_at: row.try_get(5)?,
            finished_at: row.try_get(6)?,
            allows_failures: options.get("allowFailures").and_then(php::Value::as_bool)
                == Some(true),
            callbacks: ["progress", "then", "failure", "catch", "finally"]
                .into_iter()
                .filter(
                    |kind| matches!(options.get(kind), Some(php::Value::Array(c)) if !c.is_empty()),
                )
                .map(String::from)
                .collect(),
        };
        change(&mut batch);
        let update = format!(
            "UPDATE {} SET pending_jobs = ?, failed_jobs = ?, failed_job_ids = ? WHERE id = ?",
            self.table
        );
        sqlx::query(self.dialect.sql(&update))
            .bind(batch.pending_jobs)
            .bind(batch.failed_jobs)
            .bind(serde_json::to_string(&batch.failed_job_ids)?)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Some(batch))
    }

    /// The batch's options. Laravel base64-encodes them on Postgres and reads them back as
    /// nothing when they can't be unserialized.
    fn options(&self, stored: &str) -> php::Value {
        let decoded = match self.dialect {
            Dialect::Postgres if !stored.contains([':', ';']) => {
                base64::engine::general_purpose::STANDARD
                    .decode(stored)
                    .ok()
            }
            _ => None,
        };
        let bytes = decoded.as_deref().unwrap_or(stored.as_bytes());
        php::unserialize(bytes).unwrap_or(php::Value::Array(Vec::new()))
    }

    async fn execute(&self, query: &str, times: &[i64], id: &str) -> Result<()> {
        let mut query = sqlx::query(self.dialect.sql(query));
        for &time in times {
            query = query.bind(time);
        }
        query.bind(id).execute(&self.pool).await?;
        Ok(())
    }
}

impl Batch {
    /// The callbacks Laravel would have run after recording a job, that only a Laravel worker
    /// can run.
    pub(crate) fn missed_callbacks(&self, failed: bool) -> Vec<&str> {
        let all_ran_once = self.pending_jobs == self.failed_jobs;
        self.callbacks
            .iter()
            .map(String::as_str)
            .filter(|kind| match *kind {
                "progress" => !failed || self.allows_failures,
                "then" => !failed && self.pending_jobs == 0,
                "failure" => failed && self.allows_failures,
                "catch" => failed && self.failed_jobs == 1,
                _ => all_ran_once,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn callbacks_laravel_would_have_run() {
        let batch = |pending_jobs, failed_jobs| Batch {
            pending_jobs,
            failed_jobs,
            allows_failures: true,
            callbacks: ["progress", "then", "failure", "catch", "finally"]
                .map(String::from)
                .into(),
            ..Batch::default()
        };
        assert_eq!(batch(2, 0).missed_callbacks(false), ["progress"]);
        assert_eq!(
            batch(0, 0).missed_callbacks(false),
            ["progress", "then", "finally"]
        );
        assert_eq!(
            batch(1, 1).missed_callbacks(true),
            ["progress", "failure", "catch", "finally"]
        );
        let strict = Batch {
            allows_failures: false,
            ..batch(3, 2)
        };
        assert!(strict.missed_callbacks(true).is_empty());
    }
}
