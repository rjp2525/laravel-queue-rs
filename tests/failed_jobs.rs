//! The `failed_jobs` table on SQLite (a temp file), plus MySQL and Postgres when `MYSQL_URL` and
//! `POSTGRES_URL` point at a reachable database, with Redis as in `redis.rs`. Skipped when Redis
//! can't be reached.
#![cfg(feature = "database")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_queue::php::{Key, Value};
use laravel_queue::redis;
use laravel_queue::{FailedJobs, LaravelConfig, LaravelQueue, Payload, Worker, WorkerOptions};
use sqlx::{AnyPool, Row};

async fn redis_client() -> Option<redis::Client> {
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

/// Every database this build can reach, with the `failed_jobs` columns Laravel's migration makes.
async fn databases() -> Vec<(AnyPool, &'static str)> {
    sqlx::any::install_default_drivers();
    let mut urls = Vec::new();
    if cfg!(feature = "sqlite") {
        let file = std::env::temp_dir().join(format!("lqrs-{}.sqlite", uuid::Uuid::new_v4()));
        urls.push(format!("sqlite://{}?mode=rwc", file.display()));
    }
    urls.extend(std::env::var("MYSQL_URL").ok());
    urls.extend(std::env::var("POSTGRES_URL").ok());
    let mut pools = Vec::new();
    for url in urls {
        let id = match url.split(':').next() {
            Some("sqlite") => "id INTEGER PRIMARY KEY AUTOINCREMENT",
            Some("postgres" | "postgresql") => "id BIGSERIAL PRIMARY KEY",
            _ => "id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY",
        };
        match AnyPool::connect(&url).await {
            Ok(pool) => pools.push((pool, id)),
            Err(e) => eprintln!("skipped {url}: {e}"),
        }
    }
    pools
}

#[tokio::test]
async fn rejects_unsafe_table_names() {
    sqlx::any::install_default_drivers();
    if !cfg!(feature = "sqlite") {
        return;
    }
    let pool = AnyPool::connect_lazy("sqlite::memory:").unwrap();
    assert!(FailedJobs::new(pool.clone(), "failed_jobs; drop", "redis").is_err());
    assert!(FailedJobs::new(pool, "failed_jobs", "redis").is_ok());
}

#[tokio::test]
async fn the_worker_records_laravel_jobs_that_fail_for_good() {
    let Some(client) = redis_client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    for (pool, id) in databases().await {
        let table = format!("failed_jobs_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE {table} ({id}, uuid VARCHAR(255) NOT NULL UNIQUE, connection TEXT NOT NULL, queue TEXT NOT NULL, payload TEXT NOT NULL, exception TEXT NOT NULL, failed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)"
        )))
        .execute(&pool)
        .await
        .unwrap();

        let prefix = format!("lqrs-test-{}:", uuid::Uuid::new_v4().simple());
        let config = LaravelConfig {
            prefix: Some(prefix.clone()),
            ..LaravelConfig::default()
        };
        let queue = Arc::new(LaravelQueue::connect(client.clone(), config).await.unwrap());
        let command = Value::object("App\\Jobs\\Ping", [(Key::from("n"), Value::Int(1))]);
        let payload = Payload::new(&command).unwrap();
        let uuid = payload.uuid.clone();
        queue.dispatch("emails", payload, None).await.unwrap();

        let mut worker = Worker::new(
            queue.clone(),
            WorkerOptions {
                queue: "emails".into(),
                stop_when_empty: true,
                failed_jobs: Some(FailedJobs::new(pool.clone(), &table, "redis").unwrap()),
                ..WorkerOptions::default()
            },
        );
        worker.on("App\\Jobs\\Ping", |_| async { Err("boom".into()) });
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let seen = bodies.clone();
        worker.on_failed(move |job, _| {
            let seen = seen.clone();
            async move { seen.lock().unwrap().push(job.body.clone()) }
        });
        worker.run(std::future::pending()).await;

        let bodies = bodies.lock().unwrap().clone();
        assert_eq!(bodies.len(), 1, "on_failed still runs");
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT uuid, connection, queue, payload, exception FROM {table} WHERE failed_at IS NOT NULL"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(row.get::<String, _>(0), uuid);
        assert_eq!(row.get::<String, _>(1), "redis");
        assert_eq!(row.get::<String, _>(2), "emails");
        assert_eq!(row.get::<String, _>(3), bodies[0]);
        assert_eq!(row.get::<String, _>(4), "boom");

        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
            .execute(&pool)
            .await
            .unwrap();
        let mut conn = client.get_multiplexed_async_connection().await.unwrap();
        let keys: Vec<String> = redis::AsyncCommands::keys(&mut conn, format!("{prefix}*"))
            .await
            .unwrap();
        if !keys.is_empty() {
            let () = redis::AsyncCommands::del(&mut conn, keys).await.unwrap();
        }
    }
}
