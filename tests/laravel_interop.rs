//! Against Laravel's own `RedisQueue` (tests/fixtures/interop.php). Opt in with
//! `LARAVEL_VENDOR=/path/to/vendor/autoload.php` from a Composer project that requires
//! illuminate/queue, illuminate/redis and predis/predis. Redis has to run on 127.0.0.1:6391.

use std::process::Command;
use std::sync::{Arc, Mutex};

use laravel_queue::php::Value;
use laravel_queue::redis::{self, AsyncCommands};
use laravel_queue::{
    Driver, Encrypter, LaravelConfig, LaravelQueue, Payload, Worker, WorkerOptions,
};

const APP_KEY: &str = "base64:AckfSECXIvnK5r28GVIWUAxmbBSjTsmF6vU9QNM8Pkc=";

fn php(vendor: &str, prefix: &str, action: &str) -> String {
    let out = Command::new(std::env::var("PHP").unwrap_or_else(|_| "php".into()))
        .args(["tests/fixtures/interop.php", vendor, prefix, action])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[tokio::test]
async fn jobs_cross_between_laravel_and_rust() {
    let Ok(vendor) = std::env::var("LARAVEL_VENDOR") else {
        eprintln!("skipped: set LARAVEL_VENDOR");
        return;
    };
    let client = redis::Client::open("redis://127.0.0.1:6391/3").unwrap();
    let prefix = format!("lqrs-interop-{}:", uuid::Uuid::new_v4().simple());
    let config = LaravelConfig {
        prefix: Some(prefix.clone()),
        ..LaravelConfig::default()
    };
    let queue = Arc::new(LaravelQueue::connect(client.clone(), config).await.unwrap());
    let encrypter = Encrypter::from_app_key(APP_KEY, "aes-256-cbc").unwrap();

    // Laravel dispatches, Rust works.
    php(&vendor, &prefix, "push");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let options = WorkerOptions {
        stop_when_empty: true,
        encrypter: Some(encrypter.clone()),
        ..WorkerOptions::default()
    };
    let mut worker = Worker::new(queue.clone(), options);
    for class in ["App\\Jobs\\Ping", "App\\Jobs\\SecretPing"] {
        let seen = seen.clone();
        worker.on(class, move |job| {
            let seen = seen.clone();
            async move {
                let laravel_queue::JobKind::Laravel { payload, command } = &job.kind else {
                    unreachable!()
                };
                let n = command.get("n").and_then(Value::as_int).unwrap();
                seen.lock().unwrap().push(format!(
                    "{} {n} {:?} {:?}",
                    job.name(),
                    payload.max_tries,
                    payload.backoff
                ));
                Ok(())
            }
        });
    }
    worker.run(std::future::pending()).await;
    assert_eq!(
        *seen.lock().unwrap(),
        [
            "App\\Jobs\\Ping 5 Some(3) Some(\"1,5\")",
            "App\\Jobs\\SecretPing 6 Some(3) Some(\"1,5\")"
        ]
    );

    // Rust dispatches, Laravel pops and releases, Rust picks the released jobs up.
    let ping = |class: &str, n| Value::object(class, [("n", Value::Int(n))]);
    let payload = Payload {
        max_tries: Some(3),
        backoff: Some("1,5".into()),
        ..Payload::new(&ping("App\\Jobs\\Ping", 7)).unwrap()
    };
    queue.dispatch("default", payload, None).await.unwrap();
    queue
        .dispatch(
            "default",
            Payload::encrypted(&ping("App\\Jobs\\SecretPing", 8), &encrypter).unwrap(),
            None,
        )
        .await
        .unwrap();
    let lines: Vec<serde_json::Value> = php(&vendor, &prefix, "2")
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(
        lines[0],
        serde_json::json!({"class": "App\\Jobs\\Ping", "n": 7, "attempts": 1, "maxTries": 3, "backoff": "1,5", "tags": []})
    );
    assert_eq!(lines[1]["class"], "App\\Jobs\\SecretPing");
    assert_eq!(lines[1]["n"], 8);

    for _ in 0..2 {
        let job = queue
            .pop("default")
            .await
            .unwrap()
            .expect("released by Laravel");
        assert_eq!(job.attempts, 2);
        queue.delete(&job).await.unwrap();
    }
    assert_eq!(queue.size("default").await.unwrap(), 0);
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let keys: Vec<String> = conn.keys(format!("{prefix}*")).await.unwrap();
    if !keys.is_empty() {
        let () = conn.del(keys).await.unwrap();
    }
}
