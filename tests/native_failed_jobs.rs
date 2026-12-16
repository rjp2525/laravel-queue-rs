//! Native jobs that fail for good land in a SQLite failed jobs table, against a real Redis on
//! 127.0.0.1:6391, database 3 (`REDIS_URL` overrides). Skipped when it can't be reached.
#![cfg(feature = "sqlite")]

use std::sync::Arc;
use std::time::Duration;

use laravel_queue::redis;
use laravel_queue::sqlx::{self, AnyPool, any::AnyPoolOptions};
use laravel_queue::{NativeFailedJobs, NativeQueue, Worker, WorkerOptions};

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

async fn sqlite() -> AnyPool {
    sqlx::any::install_default_drivers();
    let pool = AnyPoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    // Laravel Go's CreateTables on SQLite.
    sqlx::query(
        "CREATE TABLE lost_jobs (id integer primary key autoincrement not null, job_id varchar(36) not null unique, connection varchar(255) not null, queue varchar(255) not null, payload text not null, error text not null, failed_at datetime not null)",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool
}

#[tokio::test]
async fn keeps_native_jobs_that_fail_for_good() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let pool = sqlite().await;
    let queue = format!("lqrs-test-{}", uuid::Uuid::new_v4().simple());
    let native = Arc::new(NativeQueue::connect(client, None).await.unwrap());
    let id = native
        .dispatch(&queue, "broken", &serde_json::json!({}), Duration::ZERO)
        .await
        .unwrap();
    native
        .push(&queue, "not json", Duration::ZERO)
        .await
        .unwrap();

    let options = |pool| WorkerOptions {
        queue: queue.clone(),
        stop_when_empty: true,
        sleep: Duration::from_millis(50),
        native_failed_jobs: Some(NativeFailedJobs::new(pool, "lost_jobs", "jobs").unwrap()),
        ..WorkerOptions::default()
    };
    let mut worker = Worker::new(native.clone(), options(pool.clone()));
    worker.on("broken", |_| async { Err("boom".into()) });
    worker.run(std::future::pending()).await;

    let rows: Vec<(String, String, String, String, String, String)> = sqlx::query_as(
        "SELECT job_id, connection, queue, payload, error, CAST(failed_at AS TEXT) FROM lost_jobs ORDER BY id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(
        (&*rows[0].0, &*rows[0].1, &*rows[0].2, &*rows[0].4),
        (id.as_str(), "jobs", queue.as_str(), "boom")
    );
    assert!(rows[0].3.contains(&id), "the payload is kept as stored");
    assert_eq!(rows[1].3, "not json");
    assert!(
        uuid::Uuid::try_parse(&rows[1].0).is_ok(),
        "an unreadable job gets a UUID"
    );
    assert_eq!(rows[0].5.len(), 26, "{}", rows[0].5);

    // A job that fails again replaces its row.
    native
        .push(&queue, &rows[0].3, Duration::ZERO)
        .await
        .unwrap();
    let mut worker = Worker::new(native, options(pool.clone()));
    worker.on("broken", |_| async { Err("boom again".into()) });
    worker.run(std::future::pending()).await;
    let errors: Vec<(String,)> = sqlx::query_as("SELECT error FROM lost_jobs WHERE job_id = ?")
        .bind(&id)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(errors, [("boom again".to_owned(),)]);
}

#[tokio::test]
async fn refuses_bad_table_names() {
    let pool = sqlite().await;
    assert!(NativeFailedJobs::new(pool.clone(), "failed_jobs; DROP TABLE users", "redis").is_err());
    assert!(NativeFailedJobs::new(pool, "failed_jobs", "redis").is_ok());
}
