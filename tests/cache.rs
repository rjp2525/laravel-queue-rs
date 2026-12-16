//! The cache stores and the worker's `queue:restart` and `queue:pause` handling. The Redis tests
//! run against 127.0.0.1:6391, database 3 (`REDIS_URL` overrides) and skip themselves when it
//! can't be reached.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use laravel_queue::php::{Key, Value};
use laravel_queue::redis::{self, AsyncCommands};
use laravel_queue::{Cache, LaravelConfig, LaravelQueue, Payload, Worker, WorkerOptions};

async fn client() -> Option<redis::Client> {
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6391/3".into());
    let client = redis::Client::open(url).ok()?;
    let mut conn = tokio::time::timeout(
        Duration::from_secs(1),
        client.get_multiplexed_async_connection(),
    )
    .await
    .ok()?
    .ok()?;
    let _: String = redis::cmd("PING").query_async(&mut conn).await.ok()?;
    Some(client)
}

macro_rules! redis_or_skip {
    () => {
        match client().await {
            Some(client) => client,
            None => {
                eprintln!("skipped: Redis is not reachable");
                return;
            }
        }
    };
}

fn prefix() -> String {
    format!("lqrs-test-{}:", uuid::Uuid::new_v4().simple())
}

async fn cleanup(client: &redis::Client, prefix: &str) {
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let keys: Vec<String> = conn.keys(format!("{prefix}*")).await.unwrap();
    if !keys.is_empty() {
        let () = conn.del(keys).await.unwrap();
    }
}

#[tokio::test]
async fn redis_store_like_laravel() {
    let client = redis_or_skip!();
    let prefix = prefix();
    let cache = Cache::redis(client.clone(), client.clone(), format!("{prefix}c-"))
        .await
        .unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();

    cache
        .put("n", &Value::Int(0), Duration::from_secs(60))
        .await
        .unwrap();
    let raw: String = conn.get(format!("{prefix}c-n")).await.unwrap();
    assert_eq!(raw, "0", "numbers are stored as they are");
    assert_eq!(cache.increment("n").await.unwrap(), 1);
    assert_eq!(cache.get("n").await.unwrap(), Some(Value::Int(1)));
    let ttl: i64 = conn.ttl(format!("{prefix}c-n")).await.unwrap();
    assert!(ttl > 50);

    cache
        .put("b", &Value::Bool(true), Duration::ZERO)
        .await
        .unwrap();
    let raw: String = conn.get(format!("{prefix}c-b")).await.unwrap();
    assert_eq!(raw, "b:1;");
    assert_eq!(cache.get("b").await.unwrap(), Some(Value::Bool(true)));
    cache.forget("b").await.unwrap();
    assert_eq!(cache.get("b").await.unwrap(), None);

    let lock = format!("{prefix}c-lock");
    let () = conn.set(&lock, "owner-a").await.unwrap();
    cache.release_lock("lock", Some("owner-b")).await.unwrap();
    assert!(conn.exists::<_, bool>(&lock).await.unwrap(), "not ours");
    cache.release_lock("lock", Some("owner-a")).await.unwrap();
    assert!(!conn.exists::<_, bool>(&lock).await.unwrap());
    let () = conn.set(&lock, "owner-a").await.unwrap();
    cache.release_lock("lock", None).await.unwrap();
    assert!(!conn.exists::<_, bool>(&lock).await.unwrap(), "forced");
    cleanup(&client, &prefix).await;
}

fn ping() -> Payload {
    let command = Value::object("App\\Jobs\\Ping", [(Key::protected("queue"), Value::Null)]);
    Payload::new(&command).unwrap()
}

async fn setup(client: &redis::Client, prefix: &str) -> (Arc<LaravelQueue>, Cache, WorkerOptions) {
    let config = LaravelConfig {
        prefix: Some(prefix.into()),
        ..LaravelConfig::default()
    };
    let queue = Arc::new(LaravelQueue::connect(client.clone(), config).await.unwrap());
    let cache = Cache::redis(client.clone(), client.clone(), format!("{prefix}c-"))
        .await
        .unwrap();
    let options = WorkerOptions {
        stop_when_empty: true,
        sleep: Duration::from_millis(20),
        cache: Some(cache.clone()),
        ..WorkerOptions::default()
    };
    (queue, cache, options)
}

fn counting(worker: &mut Worker<LaravelQueue>) -> Arc<AtomicU32> {
    let runs = Arc::new(AtomicU32::new(0));
    let seen = runs.clone();
    worker.on("App\\Jobs\\Ping", move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
        async { Ok(()) }
    });
    runs
}

#[tokio::test]
async fn paused_queues_are_left_alone() {
    let client = redis_or_skip!();
    let prefix = prefix();
    let (queue, cache, options) = setup(&client, &prefix).await;
    queue.dispatch("default", ping(), None).await.unwrap();

    for key in [
        "illuminate:queue:paused:redis:default",
        "illuminate:queues:paused",
    ] {
        cache
            .put(key, &Value::Bool(true), Duration::from_secs(60))
            .await
            .unwrap();
        let mut worker = Worker::new(queue.clone(), options.clone());
        let runs = counting(&mut worker);
        worker.run(std::future::pending()).await;
        assert_eq!(runs.load(Ordering::SeqCst), 0, "{key} pauses it");
        assert_eq!(queue.size("default").await.unwrap(), 1);
        cache.forget(key).await.unwrap();
    }

    let other = WorkerOptions {
        connection: "other".into(),
        ..options.clone()
    };
    cache
        .put(
            "illuminate:queue:paused:redis:default",
            &Value::Bool(true),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    let mut worker = Worker::new(queue.clone(), other);
    let runs = counting(&mut worker);
    worker.run(std::future::pending()).await;
    assert_eq!(runs.load(Ordering::SeqCst), 1, "another connection runs");
    cleanup(&client, &prefix).await;
}

#[tokio::test]
async fn queue_restart_stops_the_worker() {
    let client = redis_or_skip!();
    let prefix = prefix();
    let (queue, cache, options) = setup(&client, &prefix).await;
    cache
        .put(
            "illuminate:queue:restart",
            &Value::Int(1),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    let options = WorkerOptions {
        stop_when_empty: false,
        ..options
    };
    let mut worker = Worker::new(queue.clone(), options);
    let runs = counting(&mut worker);
    let run = tokio::spawn(worker.run(std::future::pending()));

    queue.dispatch("default", ping(), None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        runs.load(Ordering::SeqCst),
        1,
        "the same signal keeps it going"
    );
    assert!(!run.is_finished());

    cache
        .put(
            "illuminate:queue:restart",
            &Value::Int(2),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), run)
        .await
        .expect("the worker stops")
        .unwrap();
    cleanup(&client, &prefix).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn database_store_like_laravel() {
    sqlx::any::install_default_drivers();
    let pool = sqlx::any::AnyPoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    // Laravel 13's create_cache_table migration.
    for table in [
        r#"CREATE TABLE cache ("key" varchar NOT NULL PRIMARY KEY, value text NOT NULL, expiration integer NOT NULL)"#,
        r#"CREATE TABLE cache_locks ("key" varchar NOT NULL PRIMARY KEY, owner varchar NOT NULL, expiration integer NOT NULL)"#,
    ] {
        sqlx::query(table).execute(&pool).await.unwrap();
    }
    let cache = Cache::database(pool.clone(), "laravel-cache-").unwrap();

    assert_eq!(cache.increment("n").await.unwrap(), 0, "a missing key");
    cache
        .put("n", &Value::Int(4), Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(cache.increment("n").await.unwrap(), 5);
    assert_eq!(cache.get("n").await.unwrap(), Some(Value::Int(5)));
    let (value, expiration): (String, i64) =
        sqlx::query_as("SELECT value, expiration FROM cache WHERE \"key\" = 'laravel-cache-n'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(value, "i:5;");
    assert!(expiration > 0);

    // A protected property holds NUL bytes, which Laravel base64-encodes on SQLite.
    let object = Value::object("Foo", [(Key::protected("bar"), Value::Int(1))]);
    cache
        .put("o", &object, Duration::from_secs(60))
        .await
        .unwrap();
    let value: String =
        sqlx::query_scalar("SELECT value FROM cache WHERE \"key\" = 'laravel-cache-o'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!value.contains(':'), "{value}");
    assert_eq!(cache.get("o").await.unwrap(), Some(object));

    cache
        .put("gone", &Value::Int(1), Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(cache.get("gone").await.unwrap(), None, "expired");
    cache.forget("n").await.unwrap();
    assert_eq!(cache.get("n").await.unwrap(), None);

    sqlx::query("INSERT INTO cache_locks VALUES ('laravel-cache-l', 'a', 9999999999)")
        .execute(&pool)
        .await
        .unwrap();
    let locks =
        || sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM cache_locks").fetch_one(&pool);
    cache.release_lock("l", Some("b")).await.unwrap();
    assert_eq!(locks().await.unwrap(), 1, "not ours");
    cache.release_lock("l", Some("a")).await.unwrap();
    assert_eq!(locks().await.unwrap(), 0);
    sqlx::query("INSERT INTO cache_locks VALUES ('laravel-cache-l', 'a', 9999999999)")
        .execute(&pool)
        .await
        .unwrap();
    cache.release_lock("l", None).await.unwrap();
    assert_eq!(locks().await.unwrap(), 0, "forced");

    assert!(Cache::database_with_tables(pool, "", "cache; drop", "cache_locks").is_err());
}
