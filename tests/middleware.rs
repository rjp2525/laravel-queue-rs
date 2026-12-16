//! Middleware and events, against a real Redis on 127.0.0.1:6391, database 3 (`REDIS_URL` overrides). Skipped when it
//! can't be reached.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_queue::php::{Key, Value};
use laravel_queue::redis::{self, AsyncCommands};
use laravel_queue::{
    Event, LaravelConfig, LaravelQueue, Payload, Worker, WorkerOptions, middleware,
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

struct Setup {
    client: redis::Client,
    conn: redis::aio::MultiplexedConnection,
    queue: Arc<LaravelQueue>,
    id: String,
}

impl Setup {
    async fn new(client: redis::Client) -> Self {
        let id = format!("lqrs-test-{}", uuid::Uuid::new_v4().simple());
        let config = LaravelConfig {
            prefix: Some(format!("{id}:")),
            ..LaravelConfig::default()
        };
        Self {
            conn: client.get_multiplexed_async_connection().await.unwrap(),
            queue: Arc::new(LaravelQueue::connect(client.clone(), config).await.unwrap()),
            client,
            id,
        }
    }

    async fn dispatch(&self, payload: Payload) {
        self.queue.dispatch("default", payload, None).await.unwrap();
    }

    fn worker(&self) -> Worker<LaravelQueue> {
        Worker::new(
            self.queue.clone(),
            WorkerOptions {
                stop_when_empty: true,
                sleep: Duration::from_millis(20),
                ..WorkerOptions::default()
            },
        )
    }

    async fn cleanup(self) {
        let mut conn = self
            .client
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let keys: Vec<String> = conn.keys(format!("*{}*", self.id)).await.unwrap();
        if !keys.is_empty() {
            let () = conn.del(keys).await.unwrap();
        }
    }
}

fn job() -> Payload {
    let command = Value::object("App\\Jobs\\Ping", [(Key::protected("queue"), Value::Null)]);
    Payload::new(&command).unwrap()
}

type Log = Arc<Mutex<Vec<String>>>;

fn log(log: &Log, entry: impl Into<String>) {
    log.lock().unwrap().push(entry.into());
}

#[tokio::test]
async fn middleware_wraps_handlers_in_order() {
    let s = Setup::new(redis_or_skip!()).await;
    s.dispatch(job()).await;
    let entries = Log::default();
    let mut worker = s.worker();
    for name in ["a", "b"] {
        let entries = entries.clone();
        worker.middleware(move |job, next| {
            let entries = entries.clone();
            async move {
                log(&entries, format!("{name}>"));
                let result = next.run(job).await;
                log(&entries, format!("<{name}"));
                result
            }
        });
    }
    let seen = entries.clone();
    worker.on("App\\Jobs\\Ping", move |_| {
        log(&seen, "handler");
        async { Ok(()) }
    });
    worker.run(std::future::pending()).await;
    assert_eq!(
        *entries.lock().unwrap(),
        ["a>", "b>", "handler", "<b", "<a"]
    );

    s.dispatch(job()).await;
    let mut worker = s.worker();
    worker.middleware(|_, _| async { Ok(()) });
    worker.on("App\\Jobs\\Ping", |_| async { panic!("skipped") });
    worker.run(std::future::pending()).await;
    assert_eq!(
        s.queue.size("default").await.unwrap(),
        0,
        "a skipped job is done"
    );
    s.cleanup().await;
}

#[tokio::test]
async fn events_follow_the_job() {
    let s = Setup::new(redis_or_skip!()).await;
    s.dispatch(job()).await;
    s.dispatch(Payload {
        max_tries: Some(2),
        ..job()
    })
    .await;
    let entries = Log::default();
    let mut worker = s.worker();
    let seen = entries.clone();
    worker.on_event(move |event| {
        let entry = match event {
            Event::JobProcessing(job) => format!("processing {}", job.attempts),
            Event::JobProcessed(..) => "processed".into(),
            Event::JobExceptionOccurred(_, e) => format!("exception {e}"),
            Event::JobReleasedAfterError(..) => "released".into(),
            Event::JobFailed(_, e) => format!("failed {e}"),
            Event::WorkerStopping => "stopping".into(),
        };
        log(&seen, entry);
    });
    let runs = Arc::new(Mutex::new(0));
    worker.on("App\\Jobs\\Ping", move |_| {
        let run = {
            let mut runs = runs.lock().unwrap();
            *runs += 1;
            *runs
        };
        async move { if run == 1 { Ok(()) } else { Err("boom".into()) } }
    });
    worker.run(std::future::pending()).await;
    assert_eq!(
        *entries.lock().unwrap(),
        [
            "processing 1",
            "processed",
            "processing 1",
            "exception boom",
            "released",
            "processing 2",
            "exception boom",
            "failed boom",
            "stopping",
        ]
    );
    s.cleanup().await;
}

#[tokio::test]
async fn without_overlapping_holds_a_lock_of_its_own() {
    let s = Setup::new(redis_or_skip!()).await;
    let mut conn = s.conn.clone();
    let lock = format!("laravel_overlapping:{}", s.id);
    let () = conn.set(&lock, "someone-else").await.unwrap();
    s.dispatch(Payload {
        max_tries: Some(2),
        ..job()
    })
    .await;

    let worker = |held: Arc<Mutex<Option<String>>>| {
        let mut worker = s.worker();
        let id = s.id.clone();
        worker.middleware(middleware::without_overlapping(
            s.conn.clone(),
            move |_| id.clone(),
            Duration::from_secs(60),
        ));
        let (conn, lock) = (s.conn.clone(), lock.clone());
        worker.on("App\\Jobs\\Ping", move |_| {
            let (mut conn, lock, held) = (conn.clone(), lock.clone(), held.clone());
            async move {
                *held.lock().unwrap() = conn.get(&lock).await.unwrap();
                Ok(())
            }
        });
        worker
    };
    let held = Arc::new(Mutex::new(None));
    worker(held.clone()).run(std::future::pending()).await;
    assert_eq!(*held.lock().unwrap(), None, "it didn't run");
    assert_eq!(
        s.queue.size("default").await.unwrap(),
        1,
        "released for later"
    );
    let owner: String = conn.get(&lock).await.unwrap();
    assert_eq!(owner, "someone-else", "not ours to delete");

    let () = conn.del(&lock).await.unwrap();
    let mut delayed: Vec<String> = conn
        .zrange(format!("{}:queues:default:delayed", s.id), 0, -1)
        .await
        .unwrap();
    let () = conn
        .del(format!("{}:queues:default:delayed", s.id))
        .await
        .unwrap();
    s.queue.push("default", &delayed.remove(0)).await.unwrap();
    worker(held.clone()).run(std::future::pending()).await;
    assert!(held.lock().unwrap().is_some(), "it ran holding the lock");
    assert!(
        !conn.exists::<_, bool>(&lock).await.unwrap(),
        "and let it go"
    );
    s.cleanup().await;
}

#[tokio::test]
async fn without_overlapping_lets_go_when_the_job_times_out() {
    let s = Setup::new(redis_or_skip!()).await;
    s.dispatch(Payload {
        timeout: Some(1),
        ..job()
    })
    .await;
    let mut worker = s.worker();
    let id = s.id.clone();
    worker.middleware(middleware::without_overlapping(
        s.conn.clone(),
        move |_| id.clone(),
        Duration::ZERO,
    ));
    worker.on("App\\Jobs\\Ping", |_| async {
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(())
    });
    worker.run(std::future::pending()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut conn = s.conn.clone();
    let left: bool = conn
        .exists(format!("laravel_overlapping:{}", s.id))
        .await
        .unwrap();
    assert!(!left);
    s.cleanup().await;
}

#[tokio::test]
async fn rate_limited_releases_what_is_over_the_limit() {
    let s = Setup::new(redis_or_skip!()).await;
    for _ in 0..3 {
        s.dispatch(job()).await;
    }
    let mut worker = s.worker();
    worker.middleware(middleware::rate_limited(
        s.conn.clone(),
        &s.id,
        2,
        Duration::from_secs(60),
    ));
    let runs = Arc::new(Mutex::new(0));
    let seen = runs.clone();
    worker.on("App\\Jobs\\Ping", move |_| {
        *seen.lock().unwrap() += 1;
        async { Ok(()) }
    });
    worker.run(std::future::pending()).await;
    assert_eq!(*runs.lock().unwrap(), 2);
    assert_eq!(s.queue.size("default").await.unwrap(), 1, "released");
    let mut conn = s.conn.clone();
    let key = format!("laravel_queue_rate_limit:{}", s.id);
    let count: u64 = conn.get(&key).await.unwrap();
    assert_eq!(count, 2, "the released one gave its hit back");
    let ttl: i64 = conn.pttl(&key).await.unwrap();
    assert!(ttl > 50_000);
    s.cleanup().await;
}

#[tokio::test]
async fn throttles_exceptions_releases_after_too_many() {
    let s = Setup::new(redis_or_skip!()).await;
    s.dispatch(Payload {
        max_tries: Some(5),
        ..job()
    })
    .await;
    let mut worker = s.worker();
    let id = s.id.clone();
    worker.middleware(middleware::throttles_exceptions(
        s.conn.clone(),
        move |_| id.clone(),
        2,
        Duration::from_secs(60),
    ));
    let released = Log::default();
    let seen = released.clone();
    worker.on_event(move |event| {
        if let Event::JobProcessing(job) = event {
            log(&seen, format!("run {}", job.attempts));
        }
    });
    worker.on("App\\Jobs\\Ping", |_| async { Err("boom".into()) });
    worker.run(std::future::pending()).await;
    assert_eq!(*released.lock().unwrap(), ["run 1", "run 2"]);
    assert_eq!(
        s.queue.size("default").await.unwrap(),
        1,
        "released for the decay"
    );
    let mut conn = s.conn.clone();
    let left: bool = conn
        .exists(format!("laravel_throttle_exceptions:{}", s.id))
        .await
        .unwrap();
    assert!(!left, "the count starts over");
    s.cleanup().await;
}
