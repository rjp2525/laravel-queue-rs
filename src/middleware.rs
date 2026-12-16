//! Job middleware for [`Worker::middleware`](crate::Worker::middleware), the counterparts of
//! Laravel's `WithoutOverlapping`, `RateLimited` and `ThrottlesExceptions`. They keep their
//! state in Redis under the keys laravel-queue-go uses, so Go and Rust workers share it.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use redis::Script;
use redis::aio::MultiplexedConnection;

use crate::{Job, JobError, Next};

type Run = Pin<Box<dyn Future<Output = Result<(), JobError>> + Send>>;

/// Deletes a lock only while it still holds the caller's token.
static RELEASE_LOCK: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
",
    )
});

/// Counts a hit and starts the window, in milliseconds, with the first one or when the key lost
/// its TTL.
static HIT: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local count = redis.call('incr', KEYS[1])
if count == 1 or redis.call('pttl', KEYS[1]) < 0 then
    redis.call('pexpire', KEYS[1], ARGV[1])
end
return count
",
    )
});

/// Lets one job per key run at a time, like `WithoutOverlapping`. A job that finds the key
/// taken is released for 10 seconds. The lock under `laravel_overlapping:{key}` expires after
/// `ttl` (never with zero) in case a worker dies holding it.
pub fn without_overlapping(
    conn: MultiplexedConnection,
    key: impl Fn(&Job) -> String + Send + Sync + 'static,
    ttl: Duration,
) -> impl Fn(Arc<Job>, Next) -> Run + Send + Sync + 'static {
    lock(conn, key, ttl, "laravel_overlapping:", || {
        Err(JobError::Release(Duration::from_secs(10)))
    })
}

/// Like [`without_overlapping`] under `laravel_unique_job:{key}`, but a job that finds the key
/// taken is dropped as done.
pub fn unique(
    conn: MultiplexedConnection,
    key: impl Fn(&Job) -> String + Send + Sync + 'static,
    ttl: Duration,
) -> impl Fn(Arc<Job>, Next) -> Run + Send + Sync + 'static {
    lock(conn, key, ttl, "laravel_unique_job:", || Ok(()))
}

fn lock(
    conn: MultiplexedConnection,
    key: impl Fn(&Job) -> String + Send + Sync + 'static,
    ttl: Duration,
    prefix: &'static str,
    taken: fn() -> Result<(), JobError>,
) -> impl Fn(Arc<Job>, Next) -> Run + Send + Sync + 'static {
    move |job, next| {
        let (mut conn, key) = (conn.clone(), format!("{prefix}{}", key(&job)));
        Box::pin(async move {
            // A token of our own, so a lock that expired and was taken by another worker isn't
            // ours to delete.
            let owner = uuid::Uuid::new_v4().simple().to_string();
            let mut set = redis::cmd("SET");
            set.arg(&key).arg(&owner).arg("NX");
            if !ttl.is_zero() {
                set.arg("PX").arg(ttl.as_millis().max(1) as u64);
            }
            let acquired: Option<String> = set
                .query_async(&mut conn)
                .await
                .map_err(|e| JobError::Failed(e.into()))?;
            if acquired.is_none() {
                return taken();
            }
            let held = Held(Some((conn, key, owner)));
            let result = next.run(job).await;
            if let Some((conn, key, owner)) = held.take() {
                release(conn, key, owner).await;
            }
            result
        })
    }
}

/// A lock that is released even when the job is aborted, say by its timeout.
struct Held(Option<(MultiplexedConnection, String, String)>);

impl Held {
    fn take(mut self) -> Option<(MultiplexedConnection, String, String)> {
        self.0.take()
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if let (Some((conn, key, owner)), Ok(runtime)) =
            (self.0.take(), tokio::runtime::Handle::try_current())
        {
            runtime.spawn(release(conn, key, owner));
        }
    }
}

async fn release(mut conn: MultiplexedConnection, key: String, owner: String) {
    let released: redis::RedisResult<i64> = RELEASE_LOCK
        .key(&key)
        .arg(owner)
        .invoke_async(&mut conn)
        .await;
    if let Err(e) = released {
        eprintln!("laravel-queue: releasing {key} failed: {e}");
    }
}

/// Lets `max_attempts` jobs run per `decay` window, like `RateLimited`, counted under
/// `laravel_queue_rate_limit:{key}`. The rest are released for `decay`. A run that fails gives
/// its slot back.
pub fn rate_limited(
    conn: MultiplexedConnection,
    key: &str,
    max_attempts: u64,
    decay: Duration,
) -> impl Fn(Arc<Job>, Next) -> Run + Send + Sync + 'static {
    let key = format!("laravel_queue_rate_limit:{key}");
    move |job, next| {
        let (mut conn, key) = (conn.clone(), key.clone());
        Box::pin(async move {
            let count = hit(&mut conn, &key, decay)
                .await
                .map_err(|e| JobError::Failed(format!("rate limit: {e}").into()))?;
            if count > max_attempts {
                let _: redis::RedisResult<i64> =
                    redis::cmd("DECR").arg(&key).query_async(&mut conn).await;
                return Err(JobError::Release(decay));
            }
            let result = next.run(job).await;
            if matches!(result, Err(JobError::Failed(_) | JobError::Fail(_))) {
                let _: redis::RedisResult<i64> =
                    redis::cmd("DECR").arg(&key).query_async(&mut conn).await;
            }
            result
        })
    }
}

/// Releases a job for `decay` once its key has seen `max_exceptions` failed runs within
/// `decay`, like `ThrottlesExceptions`, counted under `laravel_throttle_exceptions:{key}`.
/// Other failed runs are retried as usual.
pub fn throttles_exceptions(
    conn: MultiplexedConnection,
    key: impl Fn(&Job) -> String + Send + Sync + 'static,
    max_exceptions: u64,
    decay: Duration,
) -> impl Fn(Arc<Job>, Next) -> Run + Send + Sync + 'static {
    move |job, next| {
        let (mut conn, key) = (
            conn.clone(),
            format!("laravel_throttle_exceptions:{}", key(&job)),
        );
        Box::pin(async move {
            let result = next.run(job).await;
            if !matches!(result, Err(JobError::Failed(_))) {
                return result;
            }
            match hit(&mut conn, &key, decay).await {
                Ok(count) if count >= max_exceptions => {
                    let _: redis::RedisResult<i64> =
                        redis::cmd("DEL").arg(&key).query_async(&mut conn).await;
                    Err(JobError::Release(decay))
                }
                _ => result,
            }
        })
    }
}

async fn hit(
    conn: &mut MultiplexedConnection,
    key: &str,
    window: Duration,
) -> redis::RedisResult<u64> {
    // At least 1ms: a zero TTL would delete the counter on the spot.
    let window = (window.as_millis() as u64).max(1);
    HIT.key(key).arg(window).invoke_async(conn).await
}
