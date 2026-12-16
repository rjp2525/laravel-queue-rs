//! Horizon's records against a real Redis on 127.0.0.1:6391, database 3 (`REDIS_URL`
//! overrides). Skipped when it can't be reached.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use laravel_queue::php::Value;
use laravel_queue::redis::{self, AsyncCommands};
use laravel_queue::{
    HorizonConfig, HorizonQueue, JobError, LaravelConfig, LaravelQueue, LaravelVersion, Payload,
    Worker, WorkerOptions,
};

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

fn job(class: &str, tries: u32, tags: &[&str]) -> Payload {
    Payload {
        max_tries: Some(tries),
        tags: tags.iter().map(|t| t.to_string()).collect(),
        ..Payload::new(&Value::object(class, [("n", Value::Int(1))])).unwrap()
    }
}

#[tokio::test]
async fn records_the_lifecycle_like_horizon() {
    let Some(client) = client().await else {
        eprintln!("skipped: Redis is not reachable");
        return;
    };
    let id = uuid::Uuid::new_v4().simple().to_string();
    let (queue_prefix, h) = (format!("lqrs-q-{id}:"), format!("lqrs-h-{id}:"));
    let queue = LaravelQueue::connect(
        client.clone(),
        LaravelConfig {
            prefix: Some(queue_prefix.clone()),
            version: Some(LaravelVersion::V13),
            ..LaravelConfig::default()
        },
    )
    .await
    .unwrap();
    let config = HorizonConfig {
        prefix: h.clone(),
        ..HorizonConfig::default()
    };
    let horizon = Arc::new(
        HorizonQueue::connect(queue, client.clone(), config)
            .await
            .unwrap(),
    );
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let () = conn.sadd(format!("{h}monitoring"), "ok").await.unwrap();

    horizon
        .dispatch("default", job("Ok", 1, &["ok"]), None)
        .await
        .unwrap();
    horizon
        .dispatch("default", job("Boom", 1, &["boom"]), None)
        .await
        .unwrap();
    horizon
        .dispatch("default", job("Flaky", 2, &[]), None)
        .await
        .unwrap();

    let ids: Vec<String> = conn.zrange(format!("{h}recent_jobs"), 0, -1).await.unwrap();
    assert_eq!(ids.len(), 3);
    let pending: usize = conn.zcard(format!("{h}pending_jobs")).await.unwrap();
    assert_eq!(pending, 3);
    let first: HashMap<String, String> = conn.hgetall(format!("{h}{}", ids[0])).await.unwrap();
    assert_eq!(
        (first["status"].as_str(), first["connection"].as_str()),
        ("pending", "redis")
    );
    assert!(first["payload"].contains(r#""type":"job""#));
    let tagged: usize = conn.zcard(format!("{h}ok")).await.unwrap();
    assert_eq!(tagged, 1, "monitored tag stored on push");

    let mut worker = Worker::new(
        horizon.clone(),
        WorkerOptions {
            sleep: Duration::from_millis(50),
            stop_when_empty: true,
            ..WorkerOptions::default()
        },
    );
    worker.on("Ok", |_| async { Ok(()) });
    worker.on("Boom", |_| async { Err::<(), _>(JobError::from("boom")) });
    worker.on("Flaky", |job| async move {
        match job.attempts {
            1 => Err(JobError::Release(Duration::ZERO)),
            _ => Ok(()),
        }
    });
    worker.run(std::future::pending()).await;

    let mut status = HashMap::new();
    for id in &ids {
        let h: HashMap<String, String> = conn.hgetall(format!("{h}{id}")).await.unwrap();
        assert!(!h["reserved_at"].is_empty(), "{}", h["name"]);
        match h["name"].as_str() {
            "Boom" => assert_eq!(
                (h["exception"].as_str(), h["failed_at"].is_empty()),
                ("boom", false)
            ),
            "Flaky" => assert_eq!(h["delay"], "0"),
            _ => {}
        }
        status.insert(h["name"].clone(), h["status"].clone());
    }
    let want = [
        ("Ok", "completed"),
        ("Boom", "failed"),
        ("Flaky", "completed"),
    ];
    assert_eq!(
        status,
        want.map(|(k, v)| (k.to_string(), v.to_string())).into()
    );

    for (set, n) in [
        ("pending_jobs", 0),
        ("completed_jobs", 2),
        ("failed_jobs", 1),
        ("recent_failed_jobs", 1),
        ("failed:boom", 1),
        ("monitored_jobs", 1),
    ] {
        let count: usize = conn.zcard(format!("{h}{set}")).await.unwrap();
        assert_eq!(count, n, "{set}");
    }
    let queues: Vec<String> = conn.smembers(format!("{h}measured_queues")).await.unwrap();
    assert_eq!(queues, [format!("{h}queue:default")]);
    let mut jobs: Vec<String> = conn.smembers(format!("{h}measured_jobs")).await.unwrap();
    jobs.sort();
    assert_eq!(jobs, [format!("{h}job:Flaky"), format!("{h}job:Ok")]);
    let throughput: String = conn
        .hget(format!("{h}queue:default"), "throughput")
        .await
        .unwrap();
    assert_eq!(throughput, "2");

    for pattern in [format!("{queue_prefix}*"), format!("{h}*")] {
        let keys: Vec<String> = conn.keys(pattern).await.unwrap();
        if !keys.is_empty() {
            let () = conn.del(keys).await.unwrap();
        }
    }
}
