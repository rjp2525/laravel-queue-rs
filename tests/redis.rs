//! Against a real Redis on 127.0.0.1:6391, database 3 (`REDIS_URL` overrides). Skipped when it
//! can't be reached.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_queue::php::{Key, Value};
use laravel_queue::redis::{self, AsyncCommands};
use laravel_queue::{
    Driver, Encrypter, JobError, JobOptions, LaravelConfig, LaravelQueue, LaravelVersion,
    NativeQueue, Payload, Worker, WorkerOptions,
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

/// A queue under a prefix of its own, so tests can run at once.
async fn laravel(client: &redis::Client, config: LaravelConfig) -> (Arc<LaravelQueue>, String) {
    let prefix = format!("lqrs-test-{}:", uuid::Uuid::new_v4().simple());
    let config = LaravelConfig {
        prefix: Some(prefix.clone()),
        ..config
    };
    (
        Arc::new(LaravelQueue::connect(client.clone(), config).await.unwrap()),
        prefix,
    )
}

async fn cleanup(client: &redis::Client, pattern: &str) {
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let keys: Vec<String> = conn.keys(pattern).await.unwrap();
    if !keys.is_empty() {
        let () = conn.del(keys).await.unwrap();
    }
}

fn options(stop_when_empty: bool) -> WorkerOptions {
    WorkerOptions {
        stop_when_empty,
        sleep: Duration::from_millis(50),
        ..WorkerOptions::default()
    }
}

fn ping(n: i64) -> Value {
    Value::object(
        "App\\Jobs\\Ping",
        [
            (Key::from("n"), Value::Int(n)),
            (Key::protected("queue"), Value::Null),
        ],
    )
}

type Log = Arc<Mutex<Vec<String>>>;

#[tokio::test]
async fn laravel_dispatch_and_work() {
    let client = redis_or_skip!();
    let (queue, prefix) = laravel(&client, LaravelConfig::default()).await;
    for n in 1..=3 {
        queue
            .dispatch("default", Payload::new(&ping(n)).unwrap(), None)
            .await
            .unwrap();
    }
    assert_eq!(queue.size("default").await.unwrap(), 3);

    let log: Log = Log::default();
    let mut worker = Worker::new(queue.clone(), options(true));
    let seen = log.clone();
    worker.on("App\\Jobs\\Ping", move |job| {
        let seen = seen.clone();
        async move {
            let n = job
                .command()
                .and_then(|c| c.get("n"))
                .and_then(Value::as_int)
                .unwrap();
            seen.lock().unwrap().push(format!("{n}@{}", job.attempts));
            Ok(())
        }
    });
    worker.run(std::future::pending()).await;

    assert_eq!(*log.lock().unwrap(), ["1@1", "2@1", "3@1"]);
    assert_eq!(queue.size("default").await.unwrap(), 0);
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn laravel_pop_reserves_like_laravel() {
    let client = redis_or_skip!();
    let (queue, prefix) = laravel(&client, LaravelConfig::default()).await;
    let payload = Payload {
        tags: vec![],
        ..Payload::new(&ping(1)).unwrap()
    };
    let json = payload.to_json(LaravelVersion::V13).unwrap();
    queue.push("default", &json).await.unwrap();

    let reserved = queue.pop("default").await.unwrap().unwrap();
    assert_eq!(reserved.body, json, "the body is the payload as pushed");
    assert_eq!(reserved.attempts, 1);
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let held: Vec<String> = conn
        .zrange(format!("{prefix}queues:default:reserved"), 0, -1)
        .await
        .unwrap();
    let held: serde_json::Value = serde_json::from_str(&held[0]).unwrap();
    assert_eq!(held["attempts"], 1, "the Lua script counted the attempt");
    assert_eq!(
        held["tags"],
        serde_json::json!({}),
        "cjson turns [] into {{}}"
    );
    let notify: u64 = conn
        .llen(format!("{prefix}queues:default:notify"))
        .await
        .unwrap();
    assert_eq!(notify, 0, "the pop consumed the notification");

    // A release moves the reserved copy, which then reads fine despite cjson's {}.
    queue.release(&reserved, Duration::ZERO).await.unwrap();
    let again = queue.pop("default").await.unwrap().unwrap();
    assert_eq!(again.attempts, 2);
    let reread: Payload = serde_json::from_str(&again.body).unwrap();
    assert!(reread.tags.is_empty());
    queue.delete(&again).await.unwrap();
    assert_eq!(queue.size("default").await.unwrap(), 0);
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn laravel_retries_with_backoff_then_fails() {
    let client = redis_or_skip!();
    let (queue, prefix) = laravel(&client, LaravelConfig::default()).await;
    let payload = Payload {
        max_tries: Some(3),
        backoff: Some("0".into()),
        ..Payload::new(&ping(1)).unwrap()
    };
    queue.dispatch("default", payload, None).await.unwrap();

    let log: Log = Log::default();
    let mut worker = Worker::new(queue.clone(), options(true));
    let seen = log.clone();
    worker.on("App\\Jobs\\Ping", move |job| {
        let seen = seen.clone();
        async move {
            seen.lock().unwrap().push(format!("run {}", job.attempts));
            Err("boom".into())
        }
    });
    let failed = log.clone();
    worker.on_failed(move |job, error| {
        let failed = failed.clone();
        async move {
            failed
                .lock()
                .unwrap()
                .push(format!("failed {} {error}", job.attempts))
        }
    });
    worker.run(std::future::pending()).await;

    assert_eq!(
        *log.lock().unwrap(),
        ["run 1", "run 2", "run 3", "failed 3 boom"]
    );
    assert_eq!(queue.size("default").await.unwrap(), 0);
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn laravel_release_and_delay_land_in_the_delayed_set() {
    let client = redis_or_skip!();
    let (queue, prefix) = laravel(&client, LaravelConfig::default()).await;
    let uuid = queue
        .dispatch(
            "default",
            Payload::new(&ping(1)).unwrap(),
            Some(Duration::from_secs(60)),
        )
        .await
        .unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let delayed: Vec<String> = conn
        .zrange(format!("{prefix}queues:default:delayed"), 0, -1)
        .await
        .unwrap();
    let delayed: Payload = serde_json::from_str(&delayed[0]).unwrap();
    assert_eq!(
        (delayed.uuid.as_str(), delayed.delay),
        (uuid.as_str(), Some(60))
    );
    assert!(queue.pop("default").await.unwrap().is_none(), "not due yet");

    queue
        .dispatch("now", Payload::new(&ping(2)).unwrap(), None)
        .await
        .unwrap();
    let mut worker = Worker::new(
        queue.clone(),
        WorkerOptions {
            queue: "now".into(),
            ..options(true)
        },
    );
    worker.on("App\\Jobs\\Ping", |_| async {
        Err(JobError::Release(Duration::from_secs(30)))
    });
    worker.run(std::future::pending()).await;
    let released: Vec<(String, f64)> = conn
        .zrange_withscores(format!("{prefix}queues:now:delayed"), 0, -1)
        .await
        .unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    assert!((released[0].1 - now - 30.0).abs() < 3.0);
    assert_eq!(queue.size("now").await.unwrap(), 1);
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn laravel_encrypted_jobs() {
    let client = redis_or_skip!();
    let (queue, prefix) = laravel(&client, LaravelConfig::default()).await;
    let encrypter = Encrypter::from_app_key(
        "base64:AckfSECXIvnK5r28GVIWUAxmbBSjTsmF6vU9QNM8Pkc=",
        "aes-256-cbc",
    )
    .unwrap();
    queue
        .dispatch(
            "default",
            Payload::encrypted(&ping(7), &encrypter).unwrap(),
            None,
        )
        .await
        .unwrap();

    let log: Log = Log::default();
    let mut worker = Worker::new(
        queue.clone(),
        WorkerOptions {
            encrypter: Some(encrypter),
            ..options(true)
        },
    );
    let seen = log.clone();
    worker.on("App\\Jobs\\Ping", move |job| {
        let seen = seen.clone();
        async move {
            seen.lock()
                .unwrap()
                .push(format!("{:?}", job.command().and_then(|c| c.get("n"))));
            Ok(())
        }
    });
    worker.run(std::future::pending()).await;
    assert_eq!(*log.lock().unwrap(), ["Some(Int(7))"]);
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn laravel_fails_unhandled_unreadable_and_crashed_jobs() {
    let client = redis_or_skip!();
    let (queue, prefix) = laravel(
        &client,
        LaravelConfig {
            retry_after: Duration::ZERO,
            ..LaravelConfig::default()
        },
    )
    .await;
    queue
        .dispatch(
            "default",
            Payload::new(&Value::object::<Key>("App\\Jobs\\Unknown", [])).unwrap(),
            None,
        )
        .await
        .unwrap();
    queue
        .push(
            "default",
            r#"{"job":"x","data":"not an object","attempts":0}"#,
        )
        .await
        .unwrap();
    queue
        .dispatch("default", Payload::new(&ping(1)).unwrap(), None)
        .await
        .unwrap();
    // A worker that reserved the job and died: retry_after 0 makes the reservation lapse.
    let unhandled = queue.pop("default").await.unwrap().unwrap();
    queue.release(&unhandled, Duration::ZERO).await.unwrap();
    let crashed = loop {
        let r = queue.pop("default").await.unwrap().unwrap();
        if r.body.contains("Ping") {
            break r;
        }
        queue.release(&r, Duration::ZERO).await.unwrap();
    };
    assert_eq!(crashed.attempts, 1);

    let log: Log = Log::default();
    let mut worker = Worker::new(queue.clone(), options(true));
    worker.on("App\\Jobs\\Ping", |_| async {
        panic!("a job past its tries must not run")
    });
    let failed = log.clone();
    worker.on_failed(move |job, error| {
        let failed = failed.clone();
        async move {
            failed
                .lock()
                .unwrap()
                .push(format!("{}: {error}", job.name()))
        }
    });
    worker.run(std::future::pending()).await;

    let mut log = log.lock().unwrap().clone();
    log.sort();
    assert_eq!(log.len(), 3, "{log:?}");
    assert!(
        log[0].starts_with(": invalid type: string \"not an object\""),
        "{}",
        log[0]
    );
    assert_eq!(
        log[1],
        "App\\Jobs\\Ping: App\\Jobs\\Ping has been attempted too many times"
    );
    assert_eq!(
        log[2],
        "App\\Jobs\\Unknown: no handler is registered for App\\Jobs\\Unknown"
    );
    assert_eq!(queue.size("default").await.unwrap(), 0);
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn laravel_timeouts() {
    let client = redis_or_skip!();
    let (queue, prefix) = laravel(&client, LaravelConfig::default()).await;
    let payload = Payload {
        timeout: Some(1),
        fail_on_timeout: true,
        max_tries: Some(5),
        ..Payload::new(&ping(1)).unwrap()
    };
    queue.dispatch("default", payload, None).await.unwrap();

    let log: Log = Log::default();
    let mut worker = Worker::new(queue.clone(), options(true));
    worker.on("App\\Jobs\\Ping", |_| async {
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(())
    });
    let failed = log.clone();
    worker.on_failed(move |_, error| {
        let failed = failed.clone();
        async move { failed.lock().unwrap().push(error.to_string()) }
    });
    let started = std::time::Instant::now();
    worker.run(std::future::pending()).await;
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(*log.lock().unwrap(), ["App\\Jobs\\Ping timed out after 1s"]);
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn laravel_version_detection() {
    let client = redis_or_skip!();
    let (queue, prefix) = laravel(&client, LaravelConfig::default()).await;
    assert_eq!(
        queue.version("default").await,
        LaravelVersion::LATEST,
        "nothing to look at"
    );

    let (queue, prefix2) = laravel(&client, LaravelConfig::default()).await;
    let laravel10 = Payload::new(&ping(1))
        .unwrap()
        .to_json(LaravelVersion::V10)
        .unwrap();
    queue.push("default", &laravel10).await.unwrap();
    queue
        .dispatch("default", Payload::new(&ping(2)).unwrap(), None)
        .await
        .unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let ours: String = conn
        .lindex(format!("{prefix2}queues:default"), 1)
        .await
        .unwrap();
    assert_eq!(LaravelVersion::detect(&ours), Some(LaravelVersion::V10));
    assert!(!ours.contains("createdAt"));
    cleanup(&client, &format!("{prefix}*")).await;
    cleanup(&client, &format!("{prefix2}*")).await;
}

#[tokio::test]
async fn laravel_blocking_pop_wakes_on_push() {
    let client = redis_or_skip!();
    let (queue, prefix) = laravel(
        &client,
        LaravelConfig {
            block_for: Some(Duration::from_secs(5)),
            ..LaravelConfig::default()
        },
    )
    .await;
    let pusher = queue.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        pusher
            .dispatch("default", Payload::new(&ping(1)).unwrap(), None)
            .await
            .unwrap();
    });
    let started = std::time::Instant::now();
    let popped = queue.pop("default").await.unwrap();
    assert!(popped.is_some());
    assert!(started.elapsed() < Duration::from_secs(3));
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn graceful_shutdown_finishes_running_jobs() {
    let client = redis_or_skip!();
    let (queue, prefix) = laravel(&client, LaravelConfig::default()).await;
    for n in 0..4 {
        queue
            .dispatch("default", Payload::new(&ping(n)).unwrap(), None)
            .await
            .unwrap();
    }
    let log: Log = Log::default();
    let mut worker = Worker::new(
        queue.clone(),
        WorkerOptions {
            concurrency: 2,
            ..options(false)
        },
    );
    let seen = log.clone();
    let started = Arc::new(tokio::sync::Semaphore::new(0));
    let starts = started.clone();
    worker.on("App\\Jobs\\Ping", move |_| {
        let (seen, starts) = (seen.clone(), starts.clone());
        async move {
            starts.add_permits(1);
            tokio::time::sleep(Duration::from_millis(400)).await;
            seen.lock().unwrap().push("done".into());
            Ok(())
        }
    });
    worker
        .run(async move {
            let _ = started.acquire_many(2).await;
        })
        .await;
    assert_eq!(
        log.lock().unwrap().len(),
        2,
        "the two running jobs finished, no more started"
    );
    assert_eq!(queue.size("default").await.unwrap(), 2);
    cleanup(&client, &format!("{prefix}*")).await;
}

#[tokio::test]
async fn native_dispatch_retry_and_fail() {
    let client = redis_or_skip!();
    let name = format!("lqrs-test-{}", uuid::Uuid::new_v4().simple());
    let queue = Arc::new(NativeQueue::connect(client.clone(), None).await.unwrap());
    queue
        .dispatch(
            &name,
            "send_email",
            &serde_json::json!({"to": "a@b.c"}),
            Duration::ZERO,
        )
        .await
        .unwrap();
    queue
        .dispatch(&name, "flaky", &serde_json::json!({}), Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(queue.size(&name).await.unwrap(), 2);

    let log: Log = Log::default();
    let mut worker = Worker::new(
        queue.clone(),
        WorkerOptions {
            queue: name.clone(),
            ..options(true)
        },
    );
    let seen = log.clone();
    worker.on("send_email", move |job| {
        let seen = seen.clone();
        async move {
            seen.lock().unwrap().push(format!(
                "email {} {}",
                job.data().unwrap()["to"],
                job.attempts
            ));
            Ok(())
        }
    });
    let seen = log.clone();
    worker.on_with(
        "flaky",
        JobOptions {
            tries: 2,
            ..JobOptions::default()
        },
        move |job| {
            let seen = seen.clone();
            async move {
                seen.lock().unwrap().push(format!("flaky {}", job.attempts));
                Err("nope".into())
            }
        },
    );
    let failed = log.clone();
    worker.on_failed(move |job, error| {
        let failed = failed.clone();
        async move {
            failed
                .lock()
                .unwrap()
                .push(format!("failed {} {error}", job.name()))
        }
    });
    worker.run(std::future::pending()).await;

    assert_eq!(
        *log.lock().unwrap(),
        [
            "email \"a@b.c\" 1",
            "flaky 1",
            "flaky 2",
            "failed flaky nope"
        ]
    );
    assert_eq!(queue.size(&name).await.unwrap(), 0);
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let left: u64 = conn
        .hlen(format!("queues:{{{name}}}:payloads"))
        .await
        .unwrap();
    assert_eq!(left, 0, "deleting drops the payload");
    cleanup(&client, &format!("queues:{{{name}}}*")).await;
}

#[tokio::test]
async fn native_layout_and_delay() {
    let client = redis_or_skip!();
    let name = format!("lqrs-test-{}", uuid::Uuid::new_v4().simple());
    let queue = NativeQueue::connect(client.clone(), Some(Duration::from_secs(1)))
        .await
        .unwrap();
    let id = queue
        .dispatch(
            &name,
            "later",
            &serde_json::json!([1, 2]),
            Duration::from_millis(1200),
        )
        .await
        .unwrap();
    assert!(queue.pop(&name).await.unwrap().is_none(), "not due yet");

    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let delayed: Vec<String> = conn
        .zrange(format!("queues:{{{name}}}:delayed"), 0, -1)
        .await
        .unwrap();
    let body: String = conn
        .hget(format!("queues:{{{name}}}:payloads"), &delayed[0])
        .await
        .unwrap();
    let payload: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(payload["version"], 1);
    assert_eq!(payload["id"], id);
    assert_eq!(payload["job"], "later");
    assert_eq!(payload["data"], serde_json::json!([1, 2]));
    assert!(payload["dispatched_at"].as_i64().unwrap() > 1_700_000_000);

    tokio::time::sleep(Duration::from_millis(1300)).await;
    let job = queue.pop(&name).await.unwrap().unwrap();
    assert_eq!((job.attempts, job.body.as_str()), (1, body.as_str()));
    queue.renew(&job).await.unwrap();
    queue.release(&job, Duration::ZERO).await.unwrap();
    let again = queue.pop(&name).await.unwrap().unwrap();
    assert_eq!(again.attempts, 2);
    queue.delete(&job).await.unwrap();
    assert_eq!(
        queue.size(&name).await.unwrap(),
        1,
        "a stale reservation can't delete the job"
    );
    queue.delete(&again).await.unwrap();
    assert_eq!(queue.size(&name).await.unwrap(), 0);
    cleanup(&client, &format!("queues:{{{name}}}*")).await;
}
