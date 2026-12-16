//! The batch tables of Laravel Go and Laravel Rust.

use serde::Deserialize;
use serde_json::{Map, Value as Json};
use sqlx::{Any, AnyPool, Transaction};

use crate::chain::{Chain, NativeBatch, invalid, links, text};
use crate::database::{self, Dialect};
use crate::payload::nullable;
use crate::{Error, Result};

/// A batch's job is pending until it runs, then succeeded, failed or skipped.
pub(crate) const PENDING: &str = "pending";
pub(crate) const SUCCEEDED: &str = "succeeded";
pub(crate) const FAILED: &str = "failed";
pub(crate) const SKIPPED: &str = "skipped";

/// Rows per `IN` list or multi-row insert.
const CHUNK: usize = 200;

/// Where Laravel Go and Laravel Rust keep batches: one row per batch in `job_batches` and one per
/// job in `job_batch_jobs`. Both frameworks create the same tables, so one `NativeBatches` works for
/// either.
#[derive(Debug, Clone)]
pub struct NativeBatches {
    pool: AnyPool,
    dialect: Dialect,
    table: String,
    jobs_table: String,
}

/// Which callbacks the end of a batch's job makes due.
#[derive(Debug, Default)]
pub(crate) struct Reached {
    pub then: bool,
    pub catch: bool,
    pub finally: bool,
    pub cancelled: bool,
    pub options: BatchOptions,
}

impl NativeBatches {
    /// The batches kept in `table` and `jobs_table` (`job_batches` and `job_batch_jobs` in a
    /// fresh app) on `pool`. Call `sqlx::any::install_default_drivers()` before connecting the
    /// pool.
    pub fn new(pool: AnyPool, table: &str, jobs_table: &str) -> Result<Self> {
        database::validate_table_name(table)?;
        database::validate_table_name(jobs_table)?;
        Ok(Self {
            dialect: Dialect::of(&pool),
            pool,
            table: table.into(),
            jobs_table: jobs_table.into(),
        })
    }

    /// The time to store. SQLite gets the text Laravel Rust writes, which Laravel Go reads too.
    fn now(&self) -> String {
        let now = database::now();
        match self.dialect {
            Dialect::Sqlite => format!("{}000+00:00", now.replacen(' ', "T", 1)),
            _ => now,
        }
    }

    /// Stores the batch with `members` pending, unless it's already stored, as Laravel Rust's
    /// store does. It reports whether it stored it.
    pub(crate) async fn create(&self, spec: &BatchSpec, members: &[String]) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let exists = format!("SELECT 1 FROM {} WHERE id = ?", self.table);
        if sqlx::query(self.dialect.sql(&exists))
            .bind(&spec.id)
            .fetch_optional(&mut *tx)
            .await?
            .is_some()
        {
            return Ok(false);
        }
        let now = self.now();
        let insert = format!(
            "INSERT INTO {} (id, name, total_jobs, pending_jobs, failed_jobs, options, created_at, finished_at) VALUES (?, ?, ?, ?, 0, ?, ?ts, ?ts)",
            self.table
        );
        sqlx::query(self.dialect.sql(&insert))
            .bind(&spec.id)
            .bind(&spec.name)
            .bind(members.len() as i64)
            .bind(members.len() as i64)
            .bind(&spec.options)
            .bind(&now)
            .bind(members.is_empty().then_some(&now))
            .execute(&mut *tx)
            .await?;
        for chunk in members.chunks(CHUNK) {
            let values = vec!["(?, ?, 'pending')"; chunk.len()].join(", ");
            let insert = format!(
                "INSERT INTO {} (batch_id, job_id, status) VALUES {values}",
                self.jobs_table
            );
            let mut query = sqlx::query(self.dialect.sql(&insert));
            for member in chunk {
                query = query.bind(&spec.id).bind(member);
            }
            query.execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(true)
    }

    /// Records that `member` of the batch `id` ended as `to`. `rest` are the members of its chain
    /// that won't run now, which a failure or a skip skips and a retried failure's success
    /// brings back. It returns `None` when `member` was already recorded or the batch is gone.
    /// This is the record and reach of both frameworks' stores.
    pub(crate) async fn record(
        &self,
        id: &str,
        member: &str,
        to: &str,
        rest: &[String],
    ) -> Result<Option<Reached>> {
        let mut tx = self.pool.begin().await?;
        let member = [member.to_owned()];
        let mut changed = self.moved(&mut tx, id, &member, PENDING, to).await?;
        let mut retried = false;
        if to == SUCCEEDED && changed == 0 {
            changed = self.moved(&mut tx, id, &member, FAILED, to).await?;
            retried = changed > 0;
        }
        let (mut skipped, mut revived) = (0, 0);
        if to == FAILED || to == SKIPPED {
            skipped = self.moved(&mut tx, id, rest, PENDING, SKIPPED).await?;
        } else if retried {
            revived = self.moved(&mut tx, id, rest, SKIPPED, PENDING).await?;
        }
        if changed == 0 && skipped == 0 {
            tx.commit().await?;
            return Ok(None);
        }

        let failed_by = match to {
            FAILED => changed,
            _ if retried => -1,
            _ => 0,
        };
        let mut pending_by = skipped - revived;
        if to != FAILED {
            pending_by += changed;
        }
        let update = format!(
            "UPDATE {} SET pending_jobs = pending_jobs - ?, failed_jobs = failed_jobs + ? WHERE id = ?",
            self.table
        );
        sqlx::query(self.dialect.sql(&update))
            .bind(pending_by)
            .bind(failed_by)
            .bind(id)
            .execute(&mut *tx)
            .await?;

        let select = format!(
            "SELECT pending_jobs, failed_jobs, CASE WHEN cancelled_at IS NULL THEN 0 ELSE 1 END, CASE WHEN finished_at IS NULL THEN 0 ELSE 1 END, options FROM {} WHERE id = ?",
            self.table
        );
        let Some((pending, failed, cancelled, finished, options)) =
            sqlx::query_as::<_, (i64, i64, i64, i64, String)>(self.dialect.sql(&select))
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?
        else {
            tx.commit().await?;
            return Ok(None);
        };
        let options: BatchOptions = serde_json::from_str(&options).map_err(|e| {
            Error::Invalid(format!("the options of the batch {id} can't be read: {e}"))
        })?;
        let (mut cancelled, finished) = (cancelled != 0, finished != 0);

        let now = self.now();
        let failed_now = to == FAILED && changed > 0;
        if failed_now && !options.allow_failures && !cancelled {
            let cancel = format!("UPDATE {} SET cancelled_at = ?ts WHERE id = ?", self.table);
            sqlx::query(self.dialect.sql(&cancel))
                .bind(&now)
                .bind(id)
                .execute(&mut *tx)
                .await?;
            cancelled = true;
        }
        let finished_now = pending - failed == 0;
        if finished_now != finished {
            let finish = format!("UPDATE {} SET finished_at = ?ts WHERE id = ?", self.table);
            sqlx::query(self.dialect.sql(&finish))
                .bind(finished_now.then_some(&now))
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(Some(Reached {
            then: !cancelled && pending + pending_by > 0 && pending == 0,
            catch: failed_now && failed - failed_by == 0,
            finally: finished_now && !finished,
            cancelled,
            options,
        }))
    }

    /// Moves those of `members` of the batch `id` that are `from` to `to`, and counts them.
    async fn moved(
        &self,
        tx: &mut Transaction<'static, Any>,
        id: &str,
        members: &[String],
        from: &str,
        to: &str,
    ) -> Result<i64> {
        let mut moved = 0;
        for chunk in members.chunks(CHUNK) {
            let update = format!(
                "UPDATE {} SET status = ? WHERE batch_id = ? AND status = ? AND job_id IN ({})",
                self.jobs_table,
                vec!["?"; chunk.len()].join(", ")
            );
            let mut query = sqlx::query(self.dialect.sql(&update))
                .bind(to)
                .bind(id)
                .bind(from);
            for member in chunk {
                query = query.bind(member);
            }
            moved += query.execute(&mut **tx).await?.rows_affected() as i64;
        }
        Ok(moved)
    }

    /// Whether the batch `id` was cancelled. A batch that's gone wasn't.
    pub(crate) async fn cancelled(&self, id: &str) -> Result<bool> {
        let select = format!(
            "SELECT CASE WHEN cancelled_at IS NULL THEN 0 ELSE 1 END FROM {} WHERE id = ?",
            self.table
        );
        let cancelled: Option<(i64,)> = sqlx::query_as(self.dialect.sql(&select))
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(cancelled.is_some_and(|(c,)| c != 0))
    }

    /// The batch `id`, or `None` when it's gone.
    pub(crate) async fn find(&self, id: &str) -> Result<Option<NativeBatch>> {
        let select = format!(
            "SELECT name, total_jobs, pending_jobs, failed_jobs, CASE WHEN cancelled_at IS NULL THEN 0 ELSE 1 END, CASE WHEN finished_at IS NULL THEN 0 ELSE 1 END FROM {} WHERE id = ?",
            self.table
        );
        let row: Option<(Option<String>, i64, i64, i64, i64, i64)> =
            sqlx::query_as(self.dialect.sql(&select))
                .bind(id)
                .fetch_optional(&self.pool)
                .await?;
        Ok(row.map(
            |(name, total_jobs, pending_jobs, failed_jobs, cancelled, finished)| NativeBatch {
                id: id.into(),
                name,
                total_jobs,
                pending_jobs,
                failed_jobs,
                cancelled: cancelled != 0,
                finished: finished != 0,
            },
        ))
    }
}

/// The options both frameworks store with a batch, as far as the worker reads them.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct BatchOptions {
    #[serde(default, deserialize_with = "nullable")]
    pub allow_failures: bool,
    #[serde(default, deserialize_with = "nullable")]
    pub then: Vec<Json>,
    #[serde(default, deserialize_with = "nullable")]
    pub catch: Vec<Json>,
    #[serde(default, deserialize_with = "nullable")]
    pub finally: Vec<Json>,
    /// The chain that continues after a Laravel Go batch.
    #[serde(default, deserialize_with = "nullable")]
    pub next: Chain,
    /// The chain that continues after a Laravel Rust batch.
    pub continuation: Option<Continuation>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct Continuation {
    #[serde(default, deserialize_with = "nullable")]
    pub chain: Chain,
    /// The batch that chain is a member of.
    #[serde(default, deserialize_with = "nullable")]
    pub member_of: String,
}

/// A batch that a chain continues with, ready to store.
#[derive(Debug)]
pub(crate) struct BatchSpec {
    pub id: String,
    pub name: Option<String>,
    pub members: Vec<Chain>,
    /// The options as JSON.
    pub options: String,
}

impl BatchSpec {
    /// Reads the batch `raw` that a chain continues with before `rest`. Like the framework that
    /// wrote it, it gives the batch's jobs the chain's routing and keeps `rest` in its options.
    /// `batch` is the batch the chain is a member of.
    pub(crate) fn prepare(raw: &Json, rest: Chain, batch: &str) -> Result<Self> {
        let Json::Object(spec) = raw else {
            return Err(Error::Invalid("a chained batch isn't an object".into()));
        };
        let mut spec = spec.clone();
        let mut name: Option<String> = field(&spec, "name")?;
        let mut members: Vec<Chain> = field::<Vec<Option<Chain>>>(&spec, "jobs")?
            .unwrap_or_default()
            .into_iter()
            .collect::<Option<_>>()
            .ok_or_else(|| Error::Invalid("a batched job is null".into()))?;
        let mut options: Chain = field(&spec, "options")?.unwrap_or_default();

        let mut chains = members.clone();
        chains.push(rest.clone());
        if go_shaped(&chains) {
            // Laravel Go's dispatchChain and dispatchBatch.
            name.get_or_insert_default();
            for key in ["connection", "queue", "group"] {
                if text(&spec, key).is_empty() && !text(&rest, key).is_empty() {
                    spec.insert(key.into(), rest[key].clone());
                }
                if !text(&spec, key).is_empty() {
                    for m in members.iter_mut().filter(|m| text(m, key).is_empty()) {
                        m.insert(key.into(), spec[key].clone());
                    }
                }
            }
            options.insert("next".into(), Json::Object(rest));
        } else {
            // Laravel Rust's BatchSpec::dispatch and push.
            for key in ["connection", "queue"] {
                if text(&options, key).is_empty() && !text(&rest, key).is_empty() {
                    options.insert(key.into(), rest[key].clone());
                }
                if !text(&options, key).is_empty() {
                    for m in &mut members {
                        m.insert(key.into(), options[key].clone());
                    }
                }
            }
            let mut continuation = Map::new();
            continuation.insert("chain".into(), Json::Object(rest));
            if !batch.is_empty() {
                continuation.insert("member_of".into(), batch.into());
            }
            options.insert("continuation".into(), Json::Object(continuation));
        }
        Ok(Self {
            id: text(&spec, "id").into(),
            name,
            members,
            options: serde_json::to_string(&options)?,
        })
    }
}

/// Reads the field `key` of `spec`, `None` when it's missing or null.
fn field<T: serde::de::DeserializeOwned>(spec: &Chain, key: &str) -> Result<Option<T>> {
    match spec.get(key) {
        None | Some(Json::Null) => Ok(None),
        Some(value) => serde_json::from_value(value.clone()).map_err(invalid),
    }
}

/// Whether `chains` were written by Laravel Go, which nests each job as `{"job":{...}}`, rather
/// than by Laravel Rust. Chains without a job read as Laravel Go's, since then nothing tells and
/// nothing continues.
fn go_shaped(chains: &[Chain]) -> bool {
    for c in chains {
        for raw in links(c).unwrap_or_default() {
            if let Some(job) = raw.get("job").filter(|j| !j.is_null()) {
                return job.is_object();
            }
            let jobs = raw.get("batch").and_then(|b| b.get("jobs")).cloned();
            if let Some(Ok(jobs)) = jobs.map(serde_json::from_value::<Vec<Chain>>)
                && !jobs.is_empty()
            {
                return go_shaped(&jobs);
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn chain(value: Json) -> Chain {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn prepare_keeps_the_rest_of_a_laravel_go_chain_in_next() {
        let raw = json!({"id":"b","jobs":[{"jobs":[{"job":{"id":"j1","job":"app.B","data":null}}]},{"jobs":[{"job":{"id":"j2","job":"app.C","data":null}}],"queue":"own"}],"options":{"then":[{"id":"t","job":"app.Then","data":null}]}});
        let rest =
            chain(json!({"jobs":[{"job":{"id":"d","job":"app.D","data":null}}],"queue":"chains"}));
        let b = BatchSpec::prepare(&raw, rest, "").unwrap();
        assert_eq!(b.id, "b");
        assert_eq!(b.name.as_deref(), Some(""));
        assert_eq!(
            serde_json::from_str::<Json>(&b.options).unwrap(),
            json!({"then":[{"id":"t","job":"app.Then","data":null}],"next":{"jobs":[{"job":{"id":"d","job":"app.D","data":null}}],"queue":"chains"}})
        );
        assert_eq!(text(&b.members[0], "queue"), "chains");
        assert_eq!(text(&b.members[1], "queue"), "own");
    }

    #[test]
    fn prepare_keeps_the_rest_of_a_laravel_rust_chain_in_continuation() {
        let raw = json!({"id":"b","name":"n","jobs":[{"jobs":[{"id":"j1","job":"app.B","data":null}],"queue":"own"}],"options":{"allow_failures":true}});
        let rest = chain(json!({"jobs":[{"id":"d","job":"app.D","data":null}],"queue":"chains"}));
        let b = BatchSpec::prepare(&raw, rest, "outer").unwrap();
        assert_eq!(b.name.as_deref(), Some("n"));
        assert_eq!(
            serde_json::from_str::<Json>(&b.options).unwrap(),
            json!({"allow_failures":true,"queue":"chains","continuation":{"chain":{"jobs":[{"id":"d","job":"app.D","data":null}],"queue":"chains"},"member_of":"outer"}})
        );
        assert_eq!(text(&b.members[0], "queue"), "chains");
        let options: BatchOptions = serde_json::from_str(&b.options).unwrap();
        assert_eq!(options.continuation.unwrap().member_of, "outer");
    }

    #[test]
    fn prepare_rejects_broken_specs() {
        for raw in [
            json!([]),
            json!({"id":"b","jobs":[null]}),
            json!({"id":"b","options":[]}),
            json!({"id":"b","name":1}),
        ] {
            assert!(BatchSpec::prepare(&raw, Chain::new(), "").is_err(), "{raw}");
        }
    }

    #[test]
    fn go_shaped_looks_into_batches() {
        let rust_batch = chain(
            json!({"jobs":[{"batch":{"id":"b","jobs":[{"jobs":[{"id":"j","job":"app.B","data":null}]}]}}]}),
        );
        assert!(!go_shaped(&[Chain::new(), rust_batch]));
        assert!(go_shaped(&[chain(
            json!({"jobs":[{"job":{"id":"j","job":"app.B","data":null}}]})
        )]));
        assert!(go_shaped(&[]));
    }

    #[test]
    fn batch_options_read_nulls() {
        let options: BatchOptions = serde_json::from_str(
            r#"{"allow_failures":null,"then":null,"catch":[{"callback":"x"}],"next":null,"continuation":null}"#,
        )
        .unwrap();
        assert_eq!(options.catch.len(), 1);
        assert!(options.then.is_empty() && options.next.is_empty());
        assert!(options.continuation.is_none());
    }
}
