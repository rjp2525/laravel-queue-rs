//! The `job_batches` table on SQLite (a temp file), plus MySQL and Postgres when `MYSQL_URL` and
//! `POSTGRES_URL` point at a reachable database. The worker test also needs Redis as in
//! `redis.rs` and is skipped without it.
#![cfg(feature = "database")]

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use laravel_queue::php::{Key, Value};
use laravel_queue::redis;
use laravel_queue::{Batches, LaravelConfig, LaravelQueue, Payload, Worker, WorkerOptions};
use sqlx::AnyPool;

const ALLOW_FAILURES: &str = r#"a:2:{s:13:"allowFailures";b:1;s:4:"then";a:1:{i:0;i:1;}}"#;
const STRICT: &str = r#"a:1:{s:13:"allowFailures";b:0;}"#;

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

/// A `job_batches` table with Laravel's columns in every database this build can reach.
async fn tables() -> Vec<(AnyPool, String)> {
    sqlx::any::install_default_drivers();
    let mut urls = Vec::new();
    if cfg!(feature = "sqlite") {
        let file = std::env::temp_dir().join(format!("lqrs-{}.sqlite", uuid::Uuid::new_v4()));
        urls.push(format!("sqlite://{}?mode=rwc", file.display()));
    }
    urls.extend(std::env::var("MYSQL_URL").ok());
    urls.extend(std::env::var("POSTGRES_URL").ok());
    let mut tables = Vec::new();
    for url in urls {
        let pool = match AnyPool::connect(&url).await {
            Ok(pool) => pool,
            Err(e) => {
                eprintln!("skipped {url}: {e}");
                continue;
            }
        };
        let table = format!("job_batches_{}", uuid::Uuid::new_v4().simple());
        sql(&pool, &format!("CREATE TABLE {table} (id VARCHAR(255) PRIMARY KEY, name VARCHAR(255) NOT NULL, total_jobs INTEGER NOT NULL, pending_jobs INTEGER NOT NULL, failed_jobs INTEGER NOT NULL, failed_job_ids TEXT NOT NULL, options TEXT, cancelled_at INTEGER, created_at INTEGER NOT NULL, finished_at INTEGER)")).await;
        tables.push((pool, table));
    }
    tables
}

async fn sql(pool: &AnyPool, query: &str) {
    sqlx::query(sqlx::AssertSqlSafe(query.to_string()))
        .execute(pool)
        .await
        .unwrap();
}

/// A batch of `jobs` jobs, its options stored the way Laravel stores them.
async fn insert(pool: &AnyPool, table: &str, jobs: i64, options: &str) -> String {
    let id = uuid::Uuid::now_v7().to_string();
    let options = if pool.connect_options().database_url.scheme() == "postgres" {
        base64::engine::general_purpose::STANDARD.encode(options)
    } else {
        options.into()
    };
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {table} (id, name, total_jobs, pending_jobs, failed_jobs, failed_job_ids, options, created_at) VALUES ('{id}', 'import', {jobs}, {jobs}, 0, '[]', '{options}', 1)"
    )))
    .execute(pool)
    .await
    .unwrap();
    id
}

#[tokio::test]
async fn successful_jobs_count_down_and_finish_the_batch() {
    for (pool, table) in tables().await {
        let batches = Batches::new(pool.clone(), &table).unwrap();
        let id = insert(&pool, &table, 2, ALLOW_FAILURES).await;

        let failed = batches.record_failed_job(&id, "a").await.unwrap().unwrap();
        assert_eq!((failed.pending_jobs, failed.failed_jobs), (2, 1));
        assert!(failed.allows_failures);
        assert_eq!(failed.cancelled_at, None, "the batch allows failures");
        assert_eq!(failed.callbacks, ["then"]);

        let retried = batches
            .record_successful_job(&id, "a")
            .await
            .unwrap()
            .unwrap();
        assert_eq!((retried.pending_jobs, retried.failed_jobs), (1, 1));
        assert!(retried.failed_job_ids.is_empty());
        assert_eq!(retried.finished_at, None);

        let last = batches
            .record_successful_job(&id, "b")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(last.pending_jobs, 0);
        assert!(last.finished_at.is_some());
        let stored = Batches::new(pool.clone(), &table).unwrap();
        assert!(
            stored
                .record_successful_job("gone", "c")
                .await
                .unwrap()
                .is_none()
        );
        sql(&pool, &format!("DROP TABLE {table}")).await;
    }
}

#[tokio::test]
async fn the_first_failure_cancels_a_strict_batch() {
    for (pool, table) in tables().await {
        let batches = Batches::new(pool.clone(), &table).unwrap();
        let id = insert(&pool, &table, 3, STRICT).await;

        let first = batches.record_failed_job(&id, "a").await.unwrap().unwrap();
        assert!(first.cancelled_at.is_some());
        assert_eq!(first.finished_at, first.cancelled_at);
        let again = batches.record_failed_job(&id, "a").await.unwrap().unwrap();
        assert_eq!(again.failed_jobs, 2);
        assert_eq!(again.failed_job_ids, ["a"], "a job is listed once");
        assert_eq!(
            again.pending_jobs, 3,
            "failed jobs stay pending, as in Laravel"
        );
        sql(&pool, &format!("DROP TABLE {table}")).await;
    }
}

#[tokio::test]
async fn the_worker_records_batched_laravel_jobs() {
    let Some(client) = redis_client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    for (pool, table) in tables().await {
        let id = insert(&pool, &table, 2, STRICT).await;
        let prefix = format!("lqrs-test-{}:", uuid::Uuid::new_v4().simple());
        let config = LaravelConfig {
            prefix: Some(prefix.clone()),
            ..LaravelConfig::default()
        };
        let queue = Arc::new(LaravelQueue::connect(client.clone(), config).await.unwrap());
        for n in [1, 2] {
            let command = Value::object(
                "App\\Jobs\\Import",
                [
                    (Key::from("n"), Value::Int(n)),
                    (Key::from("batchId"), Value::from(id.as_str())),
                ],
            );
            let payload = Payload::new(&command).unwrap();
            queue.dispatch("default", payload, None).await.unwrap();
        }

        let mut worker = Worker::new(
            queue.clone(),
            WorkerOptions {
                stop_when_empty: true,
                batches: Some(Batches::new(pool.clone(), &table).unwrap()),
                ..WorkerOptions::default()
            },
        );
        worker.on("App\\Jobs\\Import", |job| async move {
            match job
                .command()
                .and_then(|c| c.get("n"))
                .and_then(Value::as_int)
            {
                Some(1) => Ok(()),
                _ => Err("boom".into()),
            }
        });
        worker.run(std::future::pending()).await;

        // Recording a job again shows the counts the worker left.
        let batches = Batches::new(pool.clone(), &table).unwrap();
        let batch = batches
            .record_failed_job(&id, "probe")
            .await
            .unwrap()
            .unwrap();
        assert_eq!((batch.pending_jobs, batch.failed_jobs), (1, 2));
        assert!(
            batch.cancelled_at.is_some(),
            "the strict batch was cancelled"
        );
        assert_eq!(batch.failed_job_ids.len(), 2);

        sql(&pool, &format!("DROP TABLE {table}")).await;
        let mut conn = client.get_multiplexed_async_connection().await.unwrap();
        let keys: Vec<String> = redis::AsyncCommands::keys(&mut conn, format!("{prefix}*"))
            .await
            .unwrap();
        if !keys.is_empty() {
            let () = redis::AsyncCommands::del(&mut conn, keys).await.unwrap();
        }
    }
}
