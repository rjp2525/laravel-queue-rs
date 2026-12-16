//! The two Redis queue layouts: Laravel's own ([`LaravelQueue`]) and the one Laravel's Rust and
//! Go frameworks share ([`NativeQueue`]).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use redis::aio::MultiplexedConnection;
use redis::{AsyncCommands, AsyncConnectionConfig, Client, Script};
use serde::Serialize;

use crate::Result;
use crate::payload::{LaravelVersion, NativePayload, Payload};
use crate::worker::{Driver, Reserved};

// Laravel's LuaScripts, verbatim.
static PUSH: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
-- Push the job onto the queue...
redis.call('rpush', KEYS[1], ARGV[1])
-- Push a notification onto the "notify" queue...
redis.call('rpush', KEYS[2], 1)
"#,
    )
});

static LATER: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
-- Push the job onto the delayed queue...
redis.call('zadd', KEYS[1], ARGV[1], ARGV[2])
"#,
    )
});

static POP: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
-- Pop the first job off of the queue...
local job = redis.call('lpop', KEYS[1])
local reserved = false

if(job ~= false) then
    -- Increment the attempt count and place job on the reserved queue...
    reserved = cjson.decode(job)
    reserved['attempts'] = reserved['attempts'] + 1
    reserved = cjson.encode(reserved)
    redis.call('zadd', KEYS[2], ARGV[1], reserved)
    redis.call('lpop', KEYS[3])
end

return {job, reserved}
"#,
    )
});

static RELEASE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
-- Remove the job from the current queue...
redis.call('zrem', KEYS[2], ARGV[1])

-- Add the job onto the "delayed" queue...
redis.call('zadd', KEYS[1], ARGV[2], ARGV[1])

return true
"#,
    )
});

static MIGRATE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
-- Get all of the jobs with an expired "score"...
local val = redis.call('zrangebyscore', KEYS[1], '-inf', ARGV[1], 'limit', 0, ARGV[2])

-- If we have values in the array, we will remove them from the first queue
-- and add them onto the destination queue in chunks of 100, which moves
-- all of the appropriate jobs onto the destination queue very safely.
if(next(val) ~= nil) then
    redis.call('zremrangebyrank', KEYS[1], 0, #val - 1)

    for i = 1, #val, 100 do
        redis.call('rpush', KEYS[2], unpack(val, i, math.min(i+99, #val)))
        -- Push a notification for every job that was migrated...
        for j = i, math.min(i+99, #val) do
            redis.call('rpush', KEYS[3], 1)
        end
    end
end

return val
"#,
    )
});

static SIZE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        "return redis.call('llen', KEYS[1]) + redis.call('zcard', KEYS[2]) + redis.call('zcard', KEYS[3])",
    )
});

/// How a [`LaravelQueue`] reaches the app's queue, the `redis` connection of
/// `config/queue.php` and the prefix of `config/database.php`.
#[derive(Debug, Clone)]
pub struct LaravelConfig {
    /// The key prefix, `None` for the default of [`version`](Self::version) (or of the latest
    /// version when that is detected).
    pub prefix: Option<String>,
    /// The Laravel version sharing the queue, `None` to detect it from jobs on the queue.
    pub version: Option<LaravelVersion>,
    /// `retry_after`: how long a reserved job may run before it is handed out again.
    pub retry_after: Duration,
    /// `block_for`: how long a pop waits for a job when the queue is empty.
    pub block_for: Option<Duration>,
    /// `migration_batch_size`: how many due jobs one pop moves, negative for all.
    pub migration_batch_size: i64,
}

impl Default for LaravelConfig {
    fn default() -> Self {
        Self {
            prefix: None,
            version: None,
            retry_after: Duration::from_secs(90),
            block_for: None,
            migration_batch_size: -1,
        }
    }
}

/// A Laravel Redis queue, with Laravel's keys and Lua scripts, shared with PHP workers and
/// dispatchers.
pub struct LaravelQueue {
    conn: MultiplexedConnection,
    blocking: Blocking,
    prefix: String,
    config: LaravelConfig,
    /// The detected version and when detection last ran.
    detected: Mutex<(Option<LaravelVersion>, Option<Instant>)>,
    secondary_queue_had_job: AtomicBool,
}

/// How often an undetected version is looked for again.
const DETECT_INTERVAL: Duration = Duration::from_secs(30);

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

impl LaravelQueue {
    /// Connects to the app's Redis. `client` picks the database, like `REDIS_DB`.
    pub async fn connect(client: Client, config: LaravelConfig) -> Result<Self> {
        let prefix = config.prefix.clone().unwrap_or_else(|| {
            config
                .version
                .unwrap_or(LaravelVersion::LATEST)
                .redis_prefix("")
        });
        Ok(Self {
            conn: client.get_multiplexed_async_connection().await?,
            blocking: Blocking::new(client),
            prefix,
            config,
            detected: Mutex::new((None, None)),
            secondary_queue_had_job: AtomicBool::new(false),
        })
    }

    /// The Redis key of a queue's ready list, `{prefix}queues:{queue}`.
    pub fn key(&self, queue: &str) -> String {
        format!("{}queues:{queue}", self.prefix)
    }

    /// `pushRaw`: adds a payload to the end of the queue.
    pub async fn push(&self, queue: &str, payload: &str) -> Result<()> {
        let key = self.key(queue);
        let () = PUSH
            .key(&key)
            .key(format!("{key}:notify"))
            .arg(payload)
            .invoke_async(&mut self.conn.clone())
            .await?;
        Ok(())
    }

    /// `laterRaw`: adds a payload that becomes available after `delay`.
    pub async fn later(&self, queue: &str, payload: &str, delay: Duration) -> Result<()> {
        let key = format!("{}:delayed", self.key(queue));
        let available_at = now_secs() + delay.as_secs();
        let () = LATER
            .key(key)
            .arg(available_at)
            .arg(payload)
            .invoke_async(&mut self.conn.clone())
            .await?;
        Ok(())
    }

    /// Dispatches a job in the format of the queue's Laravel version and returns its UUID. A
    /// delay is recorded in the payload as Laravel 12+ does.
    pub async fn dispatch(
        &self,
        queue: &str,
        mut payload: Payload,
        delay: Option<Duration>,
    ) -> Result<String> {
        payload.delay = delay.map(|d| d.as_secs());
        let json = payload.to_json(self.version(queue).await)?;
        match delay {
            Some(delay) => self.later(queue, &json, delay).await?,
            None => self.push(queue, &json).await?,
        }
        Ok(payload.uuid)
    }

    /// The configured version, else the one detected from a job on the queue, else the latest.
    pub async fn version(&self, queue: &str) -> LaravelVersion {
        if let Some(v) = self.config.version {
            return v;
        }
        {
            let detected = self.detected.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(v) = detected.0 {
                return v;
            }
            if detected.1.is_some_and(|at| at.elapsed() < DETECT_INTERVAL) {
                return LaravelVersion::LATEST;
            }
        }
        // Detection is best effort: a failed look must not fail the dispatch.
        let found = self
            .peek(queue)
            .await
            .ok()
            .flatten()
            .and_then(|p| LaravelVersion::detect(&p));
        let mut detected = self.detected.lock().unwrap_or_else(|e| e.into_inner());
        *detected = (found, Some(Instant::now()));
        found.unwrap_or(LaravelVersion::LATEST)
    }

    async fn peek(&self, queue: &str) -> Result<Option<String>> {
        let key = self.key(queue);
        let mut conn = self.conn.clone();
        if let Some(payload) = conn.lindex(&key, 0).await? {
            return Ok(Some(payload));
        }
        for suffix in [":delayed", ":reserved"] {
            let first: Vec<String> = conn.zrange(format!("{key}{suffix}"), 0, 0).await?;
            if let Some(payload) = first.into_iter().next() {
                return Ok(Some(payload));
            }
        }
        Ok(None)
    }

    /// `migrate`: moves due delayed jobs and expired reservations back onto the queue.
    pub async fn migrate(&self, queue: &str) -> Result<()> {
        let key = self.key(queue);
        for from in [format!("{key}:delayed"), format!("{key}:reserved")] {
            let () = MIGRATE
                .key(from)
                .key(&key)
                .key(format!("{key}:notify"))
                .arg(now_secs())
                .arg(self.config.migration_batch_size)
                .invoke_async(&mut self.conn.clone())
                .await?;
        }
        Ok(())
    }

    async fn reserve(&self, key: &str) -> Result<Option<(String, String)>> {
        let reserved_until = now_secs() + self.config.retry_after.as_secs();
        let (job, reserved): (Option<String>, Option<String>) = POP
            .key(key)
            .key(format!("{key}:reserved"))
            .key(format!("{key}:notify"))
            .arg(reserved_until)
            .invoke_async(&mut self.conn.clone())
            .await?;
        Ok(job.zip(reserved))
    }

    async fn pop_one(&self, queue: &str, block: bool) -> Result<Option<Reserved>> {
        self.migrate(queue).await?;
        let key = self.key(queue);
        let mut popped = self.reserve(&key).await?;
        if popped.is_none()
            && block
            && let Some(block_for) = self.config.block_for
            && self
                .blocking
                .blpop(&[format!("{key}:notify")], block_for)
                .await?
                .is_some()
        {
            popped = self.reserve(&key).await?;
        }
        let Some((body, reserved)) = popped else {
            return Ok(None);
        };
        #[derive(serde::Deserialize)]
        struct Attempts {
            #[serde(default)]
            attempts: u32,
        }
        // Like RedisJob::attempts(): the pushed payload's count plus this run.
        let attempts = serde_json::from_str::<Attempts>(&body).map_or(1, |a| a.attempts + 1);
        Ok(Some(Reserved {
            queue: queue.into(),
            body,
            attempts,
            token: reserved,
            native: false,
        }))
    }

    /// `size`: ready, delayed and reserved jobs, the number `Queue::size()` and Horizon show.
    pub async fn size(&self, queue: &str) -> Result<u64> {
        let key = self.key(queue);
        Ok(SIZE
            .key(&key)
            .key(format!("{key}:delayed"))
            .key(format!("{key}:reserved"))
            .invoke_async(&mut self.conn.clone())
            .await?)
    }
}

impl Driver for LaravelQueue {
    /// `pop`: migrates due jobs and reserves the next one. `queue` may list several queues
    /// separated by commas, taken in that order like `queue:work --queue=high,low`. With
    /// `block_for` set the first queue waits on its notify list when it has no job, as in
    /// Laravel, except right after a later queue had one.
    async fn pop(&self, queue: &str) -> Result<Option<Reserved>> {
        for (i, queue) in queue.split(',').enumerate() {
            let block = i == 0 && !self.secondary_queue_had_job.load(Ordering::Relaxed);
            if i == 0 {
                self.secondary_queue_had_job.store(false, Ordering::Relaxed);
            }
            if let Some(job) = self.pop_one(queue, block).await? {
                if i > 0 {
                    self.secondary_queue_had_job.store(true, Ordering::Relaxed);
                }
                return Ok(Some(job));
            }
        }
        Ok(None)
    }

    /// `deleteReserved`.
    async fn delete(&self, job: &Reserved) -> Result<()> {
        let () = self
            .conn
            .clone()
            .zrem(format!("{}:reserved", self.key(&job.queue)), &job.token)
            .await?;
        Ok(())
    }

    /// `deleteAndRelease`: the reserved payload, attempts already counted, goes to the delayed
    /// set untouched.
    async fn release(&self, job: &Reserved, delay: Duration) -> Result<()> {
        let key = self.key(&job.queue);
        let () = RELEASE
            .key(format!("{key}:delayed"))
            .key(format!("{key}:reserved"))
            .arg(&job.token)
            .arg(now_secs() + delay.as_secs())
            .invoke_async(&mut self.conn.clone())
            .await?;
        Ok(())
    }

    async fn renew(&self, _job: &Reserved) -> Result<()> {
        Ok(())
    }
}

// The scripts of Laravel's Rust framework (laravel-rust-queue 0.3), which Laravel's Go
// framework runs too, give or take the notify bookkeeping.
const NATIVE_KEYS: &str = r"
local available, delayed, reserved = KEYS[1], KEYS[2], KEYS[3]
local payloads, attempts, notify = KEYS[4], KEYS[5], KEYS[6]
";

const OWNED: &str = r"
if redis.call('hget', attempts, ARGV[1]) ~= ARGV[2] or not redis.call('zscore', reserved, ARGV[1]) then
    return 0
end
";

fn native_script(body: &str) -> Script {
    Script::new(&format!("{NATIVE_KEYS}{body}"))
}

static NATIVE_PUSH: LazyLock<Script> = LazyLock::new(|| {
    native_script(
        r"
        local id = ARGV[1]
        redis.call('hset', payloads, id, ARGV[2])
        if ARGV[3] then
            redis.call('zadd', delayed, ARGV[3], id)
        else
            redis.call('rpush', available, id)
            redis.call('rpush', notify, 1)
        end
        ",
    )
});

static NATIVE_RESERVE: LazyLock<Script> = LazyLock::new(|| {
    native_script(
        r"
        -- A hundred at a time, so a large delayed dispatch coming due doesn't block the server...
        local due = redis.call('zrangebyscore', delayed, '-inf', ARGV[1], 'limit', 0, 100)
        if #due > 0 then
            redis.call('zremrangebyrank', delayed, 0, #due - 1)
            for _, id in ipairs(due) do
                redis.call('rpush', available, id)
                redis.call('rpush', notify, 1)
            end
        end

        local id = redis.call('zrangebyscore', reserved, '-inf', ARGV[1], 'limit', 0, 1)[1]
        if id then
            if ARGV[3] == '0' and redis.call('llen', available) > redis.call('llen', notify) then
                redis.call('rpush', notify, 1)
            end
        else
            id = redis.call('lpop', available)
            if not id then
                redis.call('del', notify)
                return false
            end
            if ARGV[3] ~= '0' then
                redis.call('lpop', notify)
            end
        end

        redis.call('zadd', reserved, ARGV[2], id)
        return {id, redis.call('hincrby', attempts, id, 1), redis.call('hget', payloads, id)}
        ",
    )
});

static NATIVE_RENEW: LazyLock<Script> = LazyLock::new(|| {
    native_script(&format!(
        r"{OWNED}
        redis.call('zadd', reserved, ARGV[3], ARGV[1])
        return 1
        "
    ))
});

static NATIVE_DELETE: LazyLock<Script> = LazyLock::new(|| {
    native_script(&format!(
        r"{OWNED}
        redis.call('zrem', reserved, ARGV[1])
        redis.call('hdel', payloads, ARGV[1])
        redis.call('hdel', attempts, ARGV[1])
        return 1
        "
    ))
});

static NATIVE_RELEASE: LazyLock<Script> = LazyLock::new(|| {
    native_script(&format!(
        r"{OWNED}
        redis.call('zrem', reserved, ARGV[1])
        if ARGV[3] then
            redis.call('zadd', delayed, ARGV[3], ARGV[1])
        else
            redis.call('rpush', available, ARGV[1])
            redis.call('rpush', notify, 1)
        end
        return 1
        "
    ))
});

static NATIVE_SIZE: LazyLock<Script> = LazyLock::new(|| {
    native_script(
        "return redis.call('llen', available) + redis.call('zcard', delayed) + redis.call('zcard', reserved)",
    )
});

/// How long a native reservation lasts before another worker may take the job. Workers renew
/// it while the job runs.
pub const LEASE: Duration = Duration::from_secs(60);

/// A queue in the layout of Laravel's Rust and Go frameworks: `queues:{name}` hash-tagged keys,
/// payloads in a hash by job ID, millisecond scores and a 60 second lease.
pub struct NativeQueue {
    conn: MultiplexedConnection,
    blocking: Blocking,
    block_for: Option<Duration>,
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Milliseconds from now, rounded up so a job never runs early.
fn millis_from_now(d: Duration) -> u64 {
    now_millis() + d.as_nanos().div_ceil(1_000_000) as u64
}

fn native_keys(queue: &str) -> [String; 6] {
    [
        "",
        ":delayed",
        ":reserved",
        ":payloads",
        ":attempts",
        ":notify",
    ]
    .map(|suffix| format!("queues:{{{queue}}}{suffix}"))
}

impl NativeQueue {
    /// `block_for` is how long a pop waits for a job when the queue is empty.
    pub async fn connect(client: Client, block_for: Option<Duration>) -> Result<Self> {
        Ok(Self {
            conn: client.get_multiplexed_async_connection().await?,
            blocking: Blocking::new(client),
            block_for,
        })
    }

    /// Stores a payload, available after `delay`.
    pub async fn push(&self, queue: &str, payload: &str, delay: Duration) -> Result<()> {
        let mut push = NATIVE_PUSH.prepare_invoke();
        push.key(&native_keys(queue))
            .arg(uuid::Uuid::now_v7().to_string())
            .arg(payload);
        if !delay.is_zero() {
            push.arg(millis_from_now(delay));
        }
        let () = push.invoke_async(&mut self.conn.clone()).await?;
        Ok(())
    }

    /// Dispatches the job registered as `job` with `data` as its fields and returns its ID.
    pub async fn dispatch(
        &self,
        queue: &str,
        job: &str,
        data: &impl Serialize,
        delay: Duration,
    ) -> Result<String> {
        let payload = NativePayload::new(job, data)?;
        self.push(queue, &serde_json::to_string(&payload)?, delay)
            .await?;
        Ok(payload.id)
    }

    async fn reserve(&self, queue: &str, woken: bool) -> Result<Option<(String, u32, String)>> {
        let now = now_millis();
        Ok(NATIVE_RESERVE
            .key(&native_keys(queue))
            .arg(now)
            .arg(now + LEASE.as_millis() as u64)
            .arg(u8::from(!woken))
            .invoke_async(&mut self.conn.clone())
            .await?)
    }

    /// The first job of `queues`. `woken` is the notify list a wait already took a token from.
    async fn take(&self, queues: &[&str], woken: Option<&str>) -> Result<Option<Reserved>> {
        for queue in queues {
            let woken = woken == Some(native_keys(queue)[5].as_str());
            if let Some((id, attempts, body)) = self.reserve(queue, woken).await? {
                return Ok(Some(Reserved {
                    queue: (*queue).into(),
                    body,
                    attempts,
                    token: id,
                    native: true,
                }));
            }
        }
        Ok(None)
    }

    async fn owned(&self, script: &Script, job: &Reserved, extra: Option<u64>) -> Result<()> {
        let _held: bool = script
            .key(&native_keys(&job.queue))
            .arg(&job.token)
            .arg(job.attempts)
            .arg(extra)
            .invoke_async(&mut self.conn.clone())
            .await?;
        Ok(())
    }

    /// Ready, delayed and reserved jobs.
    pub async fn size(&self, queue: &str) -> Result<u64> {
        Ok(NATIVE_SIZE
            .key(&native_keys(queue))
            .invoke_async(&mut self.conn.clone())
            .await?)
    }
}

impl Driver for NativeQueue {
    /// Reserves the next job. `queue` may list several queues separated by commas, taken in that
    /// order. With `block_for` set it waits on all of them when they are empty, as Laravel's Rust
    /// framework does.
    async fn pop(&self, queue: &str) -> Result<Option<Reserved>> {
        let queues: Vec<&str> = queue.split(',').collect();
        let mut reserved = self.take(&queues, None).await?;
        if reserved.is_none()
            && let Some(block_for) = self.block_for
        {
            let notify: Vec<String> = queues.iter().map(|q| native_keys(q)[5].clone()).collect();
            if let Some(woken) = self.blocking.blpop(&notify, block_for).await? {
                reserved = self.take(&queues, Some(&woken)).await?;
                // A higher queue won, so the token belongs back to the queue that woke us.
                if reserved
                    .as_ref()
                    .is_some_and(|r| native_keys(&r.queue)[5] != woken)
                {
                    let () = self.conn.clone().rpush(&woken, 1).await?;
                }
            }
        }
        Ok(reserved)
    }

    async fn delete(&self, job: &Reserved) -> Result<()> {
        self.owned(&NATIVE_DELETE, job, None).await
    }

    async fn release(&self, job: &Reserved, delay: Duration) -> Result<()> {
        self.owned(
            &NATIVE_RELEASE,
            job,
            (!delay.is_zero()).then(|| millis_from_now(delay)),
        )
        .await
    }

    async fn renew(&self, job: &Reserved) -> Result<()> {
        self.owned(&NATIVE_RENEW, job, Some(millis_from_now(LEASE)))
            .await
    }

    async fn push_chained(&self, queue: &str, payload: &str) -> Result<()> {
        self.push(queue, payload, Duration::ZERO).await
    }
}

/// A dedicated connection for `BLPOP`, which would stall every other command on a shared one.
struct Blocking {
    client: Client,
    conn: tokio::sync::Mutex<Option<MultiplexedConnection>>,
}

impl Blocking {
    fn new(client: Client) -> Self {
        Self {
            client,
            conn: tokio::sync::Mutex::new(None),
        }
    }

    /// The list a notification arrived on within `timeout`, if any.
    async fn blpop(&self, keys: &[String], timeout: Duration) -> Result<Option<String>> {
        let mut slot = self.conn.lock().await;
        // Taken out while waiting: a wait that is dropped closes its connection rather than
        // leaving it blocked under the next caller.
        let mut conn = match slot.take() {
            Some(conn) => conn,
            None => {
                let config = AsyncConnectionConfig::new()
                    .set_response_timeout(Some(timeout + Duration::from_secs(5)));
                self.client
                    .get_multiplexed_async_connection_with_config(&config)
                    .await?
            }
        };
        let popped: Option<[String; 2]> = conn.blpop(keys, timeout.as_secs_f64()).await?;
        *slot = Some(conn);
        Ok(popped.map(|[key, _]| key))
    }
}
