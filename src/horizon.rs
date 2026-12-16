//! Laravel Horizon's records for the jobs a [`LaravelQueue`] pushes and runs, so they show up on
//! the Horizon dashboard like PHP's.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use redis::aio::MultiplexedConnection;
use redis::{AsyncCommands, Client, Pipeline, Script};
use serde::Deserialize;
use serde_json::{Map, Value as Json};

use crate::payload::Payload;
use crate::worker::{Driver, JobError, Reserved};
use crate::{Error, LaravelQueue, Result};

// Horizon's LuaScripts::updateMetrics, verbatim.
static UPDATE_METRICS: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
redis.call('hsetnx', KEYS[1], 'throughput', 0)

redis.call('sadd', KEYS[2], KEYS[1])

local hash = redis.call('hmget', KEYS[1], 'throughput', 'runtime')

local throughput = hash[1] + 1
local runtime = 0

if hash[2] then
    runtime = ((hash[1] * tonumber(hash[2])) + tonumber(ARGV[1])) / throughput
else
    runtime = tonumber(ARGV[1])
end

redis.call('hmset', KEYS[1], 'throughput', throughput, 'runtime', runtime)
",
    )
});

/// How long Horizon keeps its records, in minutes, like `config('horizon.trim')`.
#[derive(Debug, Clone)]
pub struct HorizonTrim {
    pub pending: u64,
    pub completed: u64,
    pub failed: u64,
    pub monitored: u64,
}

impl Default for HorizonTrim {
    fn default() -> Self {
        Self {
            pending: 60,
            completed: 60,
            failed: 10080,
            monitored: 10080,
        }
    }
}

/// Where Horizon keeps its records.
#[derive(Debug, Clone)]
pub struct HorizonConfig {
    /// `config('horizon.prefix')`, `laravel_horizon:` for an app named Laravel. It replaces the
    /// Redis connection's own prefix, as it does in Horizon.
    pub prefix: String,
    /// The queue connection name Horizon records, `redis` by default.
    pub connection: String,
    pub trim: HorizonTrim,
}

impl Default for HorizonConfig {
    fn default() -> Self {
        Self {
            prefix: "laravel_horizon:".into(),
            connection: "redis".into(),
            trim: HorizonTrim::default(),
        }
    }
}

/// A [`LaravelQueue`] that keeps Horizon's records the way Horizon's `RedisQueue` and its job
/// listeners do: pending, reserved, released, completed and failed jobs, runtime metrics and
/// monitored tags. Run `php artisan horizon` somewhere to trim them and take metric snapshots.
pub struct HorizonQueue {
    queue: LaravelQueue,
    conn: MultiplexedConnection,
    config: HorizonConfig,
    /// When each running job was reserved, like Horizon's `Stopwatch`.
    timers: Mutex<HashMap<String, Instant>>,
}

/// The payload keys Horizon's `JobPayload` reads.
struct Record {
    id: String,
    name: String,
    tags: Vec<String>,
    silenced: bool,
    retry_of: Option<String>,
}

/// `JobPayload`'s view of a payload, `None` without an `id` to record it under.
fn record(payload: &str) -> Option<Record> {
    #[derive(Deserialize)]
    struct Keys {
        uuid: Option<String>,
        id: Option<String>,
        #[serde(rename = "displayName")]
        display_name: Option<String>,
        #[serde(default, deserialize_with = "crate::payload::tags")]
        tags: Vec<String>,
        silenced: Option<bool>,
        retry_of: Option<String>,
    }
    let keys: Keys = serde_json::from_str(payload).ok()?;
    Some(Record {
        id: keys.uuid.or(keys.id).filter(|id| !id.is_empty())?,
        name: keys.display_name.unwrap_or_default(),
        tags: keys.tags,
        silenced: keys.silenced.unwrap_or_default(),
        retry_of: keys.retry_of,
    })
}

/// `createPayloadArray` and `JobPayload::prepare`: `id` becomes the uuid and `type`, `tags`,
/// `silenced` and `pushedAt` are set. Jobs from Rust are plain jobs, never silenced, and keep
/// the tags in their payload.
fn prepare(payload: &str) -> Result<(String, Record)> {
    let mut fields: Map<String, Json> = serde_json::from_str(payload)?;
    let record = record(payload)
        .ok_or_else(|| Error::Invalid("a Horizon job needs a uuid or an id".into()))?;
    fields.insert("id".into(), record.id.clone().into());
    fields.insert("type".into(), "job".into());
    fields.insert("tags".into(), record.tags.clone().into());
    fields.insert("silenced".into(), false.into());
    fields.insert("pushedAt".into(), microtime().into());
    Ok((serde_json::to_string(&fields)?, record))
}

fn unix() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

/// PHP's `str_replace(',', '.', microtime(true))`: 14 significant digits.
fn microtime() -> String {
    ((unix() * 1e4).round() / 1e4).to_string()
}

/// Horizon's `Stopwatch::check`: milliseconds with two decimals.
fn milliseconds(elapsed: Duration) -> String {
    ((elapsed.as_secs_f64() * 1e5).round() / 100.0).to_string()
}

impl HorizonQueue {
    /// Wraps `queue`. `client` is the Redis connection Horizon uses (`config('horizon.use')`).
    pub async fn connect(
        queue: LaravelQueue,
        client: Client,
        config: HorizonConfig,
    ) -> Result<Self> {
        Ok(Self {
            queue,
            conn: client.get_multiplexed_async_connection().await?,
            config,
            timers: Mutex::new(HashMap::new()),
        })
    }

    /// The queue underneath, for what Horizon doesn't record.
    pub fn queue(&self) -> &LaravelQueue {
        &self.queue
    }

    /// Like [`LaravelQueue::dispatch`], with Horizon's keys and records.
    pub async fn dispatch(
        &self,
        queue: &str,
        mut payload: Payload,
        delay: Option<Duration>,
    ) -> Result<String> {
        payload.delay = delay.map(|d| d.as_secs());
        let json = payload.to_json(self.queue.version(queue).await)?;
        self.push_raw(queue, &json, delay).await
    }

    /// `pushRaw`: like [`LaravelQueue::push`], and returns the job's ID.
    pub async fn push(&self, queue: &str, payload: &str) -> Result<String> {
        self.push_raw(queue, payload, None).await
    }

    /// `later`: like [`LaravelQueue::later`], and returns the job's ID.
    pub async fn later(&self, queue: &str, payload: &str, delay: Duration) -> Result<String> {
        self.push_raw(queue, payload, Some(delay)).await
    }

    async fn push_raw(
        &self,
        queue: &str,
        payload: &str,
        delay: Option<Duration>,
    ) -> Result<String> {
        let (payload, job) = prepare(payload)?;
        self.pushed(queue, &job, &payload).await;
        match delay {
            Some(delay) => self.queue.later(queue, &payload, delay).await?,
            None => self.queue.push(queue, &payload).await?,
        }
        // StoreMonitoredTags
        let mut pipe = redis::pipe();
        for tag in self.monitored(&job.tags).await {
            pipe.zadd(self.key(&tag), &job.id, unix()).ignore();
        }
        self.run(pipe).await;
        Ok(job.id)
    }

    fn key(&self, key: &str) -> String {
        format!("{}{key}", self.config.prefix)
    }

    fn expires(minutes: u64) -> i64 {
        unix() as i64 + minutes as i64 * 60
    }

    /// `storeJobReference`: newest first.
    fn reference(&self, pipe: &mut Pipeline, set: &str, id: &str) {
        pipe.zadd(self.key(set), id, -unix()).ignore();
    }

    async fn run(&self, pipe: Pipeline) {
        if pipe.is_empty() {
            return;
        }
        // Horizon's records never fail the queue operation they describe.
        if let Err(e) = pipe.query_async::<()>(&mut self.conn.clone()).await {
            eprintln!("laravel-queue: writing Horizon's records failed: {e}");
        }
    }

    /// `RedisJobRepository::pushed`.
    async fn pushed(&self, queue: &str, job: &Record, payload: &str) {
        let now = microtime();
        let mut pipe = redis::pipe();
        self.reference(&mut pipe, "recent_jobs", &job.id);
        self.reference(&mut pipe, "pending_jobs", &job.id);
        pipe.hset_multiple(
            self.key(&job.id),
            &[
                ("id", job.id.as_str()),
                ("connection", &self.config.connection),
                ("queue", queue),
                ("name", &job.name),
                ("status", "pending"),
                ("payload", payload),
                ("created_at", &now),
                ("updated_at", &now),
            ],
        )
        .ignore()
        .expire_at(self.key(&job.id), Self::expires(self.config.trim.pending))
        .ignore();
        self.run(pipe).await;
    }

    /// `RedisJobRepository::completed`, which Horizon runs for failed jobs too.
    async fn completed(&self, job: &Record, failed: bool) {
        if let Some(parent) = &job.retry_of {
            self.update_retry_parent(parent, &job.id, failed).await;
        }
        let set = if job.silenced {
            "silenced_jobs"
        } else {
            "completed_jobs"
        };
        let mut pipe = redis::pipe();
        self.reference(&mut pipe, set, &job.id);
        pipe.zrem(self.key("pending_jobs"), &job.id)
            .ignore()
            .hset_multiple(
                self.key(&job.id),
                &[("status", "completed"), ("completed_at", &microtime())],
            )
            .ignore()
            .expire_at(self.key(&job.id), Self::expires(self.config.trim.completed))
            .ignore();
        self.run(pipe).await;
    }

    /// `updateRetryInformationOnParent`: the retry's status on the job it retried.
    async fn update_retry_parent(&self, parent: &str, id: &str, failed: bool) {
        let mut conn = self.conn.clone();
        let key = self.key(parent);
        let Ok(Some(retries)) = conn.hget::<_, _, Option<String>>(&key, "retried_by").await else {
            return;
        };
        let Ok(mut retries) = serde_json::from_str::<Vec<Map<String, Json>>>(&retries) else {
            return;
        };
        let status = if failed { "failed" } else { "completed" };
        for retry in &mut retries {
            if retry.get("id").and_then(Json::as_str) == Some(id) {
                retry.insert("status".into(), status.into());
            }
        }
        let mut pipe = redis::pipe();
        pipe.hset(key, "retried_by", Json::from(retries).to_string())
            .ignore();
        self.run(pipe).await;
    }

    /// `RedisTagRepository::monitored`.
    async fn monitored(&self, tags: &[String]) -> Vec<String> {
        if tags.is_empty() {
            return Vec::new();
        }
        let monitoring: Vec<String> = match self.conn.clone().smembers(self.key("monitoring")).await
        {
            Ok(monitoring) => monitoring,
            Err(e) => {
                eprintln!("laravel-queue: reading Horizon's monitored tags failed: {e}");
                return Vec::new();
            }
        };
        tags.iter()
            .filter(|tag| monitoring.contains(tag))
            .cloned()
            .collect()
    }

    fn stop_timer(&self, id: &str) -> Option<Duration> {
        let mut timers = self.timers.lock().unwrap_or_else(|e| e.into_inner());
        timers.remove(id).map(|at| at.elapsed())
    }
}

impl Driver for HorizonQueue {
    /// `pop` with `MarkJobsAsMigrated`, `MarkJobAsReserved` and `StartTimingJob`.
    async fn pop(&self, queue: &str) -> Result<Option<Reserved>> {
        let mut pipe = redis::pipe();
        for payload in self.queue.migrate_expired(queue).await? {
            if let Some(job) = record(&payload) {
                pipe.hset_multiple(
                    self.key(&job.id),
                    &[
                        ("status", "pending"),
                        ("payload", &payload),
                        ("updated_at", &microtime()),
                        ("delay", "0"),
                    ],
                )
                .ignore();
            }
        }
        self.run(pipe).await;

        let reserved = self.queue.pop_ready(queue).await?;
        if let Some(Reserved { token, .. }) = &reserved
            && let Some(job) = record(token)
        {
            let now = microtime();
            let mut pipe = redis::pipe();
            pipe.hset_multiple(
                self.key(&job.id),
                &[
                    ("status", "reserved"),
                    ("payload", token),
                    ("updated_at", &now),
                    ("reserved_at", &now),
                ],
            )
            .ignore();
            self.run(pipe).await;
            let mut timers = self.timers.lock().unwrap_or_else(|e| e.into_inner());
            timers.insert(job.id, Instant::now());
        }
        Ok(reserved)
    }

    /// `deleteReserved` with `MarkJobAsComplete` and `UpdateJobMetrics`.
    async fn delete(&self, job: &Reserved) -> Result<()> {
        self.queue.delete(job).await?;
        let Some(record) = record(&job.token) else {
            return Ok(());
        };
        self.completed(&record, false).await;
        let mut pipe = redis::pipe();
        if !self.monitored(&record.tags).await.is_empty() {
            // RedisJobRepository::remember
            self.reference(&mut pipe, "monitored_jobs", &record.id);
            pipe.hset_multiple(
                self.key(&record.id),
                &[
                    ("id", record.id.as_str()),
                    ("connection", &self.config.connection),
                    ("queue", &job.queue),
                    ("name", &record.name),
                    ("status", "completed"),
                    ("payload", &job.token),
                    ("completed_at", &microtime()),
                ],
            )
            .ignore()
            .expire_at(
                self.key(&record.id),
                Self::expires(self.config.trim.monitored),
            )
            .ignore();
        }
        self.run(pipe).await;

        let runtime = milliseconds(self.stop_timer(&record.id).unwrap_or_default());
        for (key, set) in [
            (format!("queue:{}", job.queue), "measured_queues"),
            (format!("job:{}", record.name), "measured_jobs"),
        ] {
            let updated: redis::RedisResult<()> = UPDATE_METRICS
                .key(self.key(&key))
                .key(self.key(set))
                .arg(&runtime)
                .invoke_async(&mut self.conn.clone())
                .await;
            if let Err(e) = updated {
                eprintln!("laravel-queue: updating Horizon's metrics failed: {e}");
            }
        }
        Ok(())
    }

    /// `deleteReserved` for a failed job, with `MarkJobAsComplete`, `MarkJobAsFailed` and
    /// `StoreTagsForFailedJob`.
    async fn fail(&self, job: &Reserved, error: &JobError) -> Result<()> {
        self.queue.delete(job).await?;
        let Some(record) = record(&job.token) else {
            return Ok(());
        };
        self.stop_timer(&record.id);
        self.completed(&record, true).await;

        let mut pipe = redis::pipe();
        self.reference(&mut pipe, "failed_jobs", &record.id);
        self.reference(&mut pipe, "recent_failed_jobs", &record.id);
        for set in ["pending_jobs", "completed_jobs", "silenced_jobs"] {
            pipe.zrem(self.key(set), &record.id).ignore();
        }
        pipe.hset_multiple(
            self.key(&record.id),
            &[
                ("id", record.id.as_str()),
                ("connection", &self.config.connection),
                ("queue", &job.queue),
                ("name", &record.name),
                ("status", "failed"),
                ("payload", &job.token),
                ("exception", &error.to_string()),
                ("context", ""),
                ("failed_at", &microtime()),
            ],
        )
        .ignore()
        .expire_at(self.key(&record.id), Self::expires(self.config.trim.failed))
        .ignore();
        for tag in &record.tags {
            let key = self.key(&format!("failed:{tag}"));
            pipe.zadd(&key, &record.id, unix())
                .ignore()
                .expire(&key, self.config.trim.failed as i64 * 60)
                .ignore();
        }
        self.run(pipe).await;
        Ok(())
    }

    /// `deleteAndRelease` with `MarkJobAsReleased`.
    async fn release(&self, job: &Reserved, delay: Duration) -> Result<()> {
        self.queue.release(job, delay).await?;
        if let Some(record) = record(&job.token) {
            self.stop_timer(&record.id);
            let mut pipe = redis::pipe();
            pipe.hset_multiple(
                self.key(&record.id),
                &[
                    ("status", "pending"),
                    ("payload", &job.token),
                    ("updated_at", &microtime()),
                    ("delay", &delay.as_secs().to_string()),
                ],
            )
            .ignore();
            self.run(pipe).await;
        }
        Ok(())
    }

    async fn renew(&self, job: &Reserved) -> Result<()> {
        self.queue.renew(job).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepare_adds_horizon_keys() {
        let (json, job) = prepare(
            r#"{"uuid":"u-1","displayName":"App\\Jobs\\Ok","tags":["a"],"id":"hex","attempts":0}"#,
        )
        .unwrap();
        let fields: Map<String, Json> = serde_json::from_str(&json).unwrap();
        assert_eq!(fields["id"], "u-1");
        assert_eq!(fields["type"], "job");
        assert_eq!(fields["tags"], serde_json::json!(["a"]));
        assert_eq!(fields["silenced"], false);
        let pushed_at = fields["pushedAt"]
            .as_str()
            .expect("Horizon writes a string");
        assert!(pushed_at.parse::<f64>().unwrap() > 1e9);
        assert_eq!(
            (job.id.as_str(), job.name.as_str()),
            ("u-1", "App\\Jobs\\Ok")
        );

        let (json, _) = prepare(r#"{"uuid":"u","tags":null}"#).unwrap();
        assert!(json.contains(r#""tags":[]"#));
        assert!(prepare("nope").is_err());
        assert!(prepare("{}").is_err(), "no id to record it under");
    }

    #[test]
    fn record_reads_reserved_payloads() {
        // cjson turns [] into {} when a job is reserved.
        let job =
            record(r#"{"id":"only-id","tags":{},"silenced":true,"retry_of":"parent"}"#).unwrap();
        assert_eq!(job.id, "only-id");
        assert!(job.tags.is_empty() && job.silenced);
        assert_eq!(job.retry_of.as_deref(), Some("parent"));
        assert!(record(r#"{"displayName":"x"}"#).is_none());
        assert!(record("").is_none());
    }

    #[test]
    fn times_look_like_php() {
        assert!(microtime().len() <= "1765812345.1234".len());
        assert_eq!(milliseconds(Duration::from_micros(20_123_456)), "20123.46");
    }
}
