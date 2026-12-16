# laravel-queue

I wanted Rust services to push jobs onto a Laravel queue and to work jobs that Laravel pushed, without running PHP. This crate does that on Redis. It's the Rust port of my Go library [laravel-queue-go](https://github.com/rjp2525/laravel-queue-go) and it carries over the compatibility fixes that library learned the hard way.

It speaks two queue formats:

- **Laravel's own** (`LaravelQueue`): the keys, Lua scripts and payload JSON of `Illuminate\Queue\RedisQueue` for Laravel 10 to 13. Commands are PHP `serialize()` output. `ShouldBeEncrypted` commands are encrypted with your `APP_KEY`.
- **Native** (`NativeQueue`): the layout Laravel's Rust and Go frameworks share. JSON payloads with `version: 1`, hash-tagged `queues:{name}` keys, millisecond scores and a 60 second lease.

## Install

```toml
[dependencies]
laravel-queue = { git = "https://github.com/rjp2525/laravel-queue-rs" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Dispatch a job to Laravel

```rust
use std::sync::Arc;
use laravel_queue::php::{Key, Value};
use laravel_queue::{LaravelConfig, LaravelQueue, LaravelVersion, Payload, redis};

let client = redis::Client::open("redis://127.0.0.1/0")?;
let queue = Arc::new(LaravelQueue::connect(client, LaravelConfig {
    version: Some(LaravelVersion::V12),
    ..LaravelConfig::default()
}).await?);

// new App\Jobs\SendInvoice(42), with a protected property like Laravel's
let command = Value::object("App\\Jobs\\SendInvoice", [
    (Key::from("invoiceId"), Value::Int(42)),
    (Key::protected("queue"), Value::Null),
]);
let job = Payload { max_tries: Some(3), backoff: Some("10,60".into()), ..Payload::new(&command)? };
queue.dispatch("default", job, None).await?;
```

Leave `version` empty and the queue looks at jobs already on it to pick the payload format. The Redis prefix follows the version too (`laravel_database_` for 10 and 11, `laravel-database-` from 12). Set `prefix` if your app overrides it.

## Work jobs from Laravel

```rust
use laravel_queue::{JobError, Worker, WorkerOptions};

let mut worker = Worker::new(queue, WorkerOptions::default());
worker.on("App\\Jobs\\SendInvoice", |job| async move {
    let id = job.command().and_then(|c| c.get("invoiceId")).and_then(|v| v.as_int());
    if id.is_none() {
        return Err(JobError::Fail("no invoice".into()));
    }
    Ok(())
});
worker.on_failed(|job, error| async move {
    eprintln!("{} failed for good: {error}", job.name());
});
worker.run(async { tokio::signal::ctrl_c().await.ok(); }).await;
```

The worker follows Laravel's rules. `Ok(())` deletes the job. Any other error releases it with its backoff until it runs out of tries or passes `retryUntil`. `JobError::Release(delay)` and `JobError::Fail(error)` do what `$this->release()` and `$this->fail()` do. The payload's `timeout` aborts the handler and `failOnTimeout` fails it on the spot. A job with no handler or a payload it can't read is failed rather than dropped, so nothing disappears quietly. On shutdown it stops taking jobs and lets the running ones finish.

For encrypted jobs, pass the app's key:

```rust
let encrypter = Encrypter::from_app_key(&std::env::var("APP_KEY")?, "aes-256-cbc")?;
let options = WorkerOptions { encrypter: Some(encrypter), ..WorkerOptions::default() };
```

## Middleware and events

Middleware wrap every handler, like a job's `middleware()`. Call `next.run(job)` to go on or return without it to skip the job. `middleware` has `without_overlapping`, `unique`, `rate_limited` and `throttles_exceptions`. They keep their state in Redis under the same keys as laravel-queue-go, so Go and Rust workers share it.

```rust
let conn = client.get_multiplexed_async_connection().await?;
worker.middleware(middleware::without_overlapping(conn.clone(), |job| job.name().into(), Duration::from_secs(300)));
worker.middleware(middleware::rate_limited(conn, "mailgun", 100, Duration::from_secs(60)));
worker.middleware(|job, next| async move {
    let started = std::time::Instant::now();
    let result = next.run(job).await;
    println!("took {:?}", started.elapsed());
    result
});
```

`on_event` hears what Laravel's queue events say: `JobProcessing`, `JobProcessed`, `JobExceptionOccurred`, `JobReleasedAfterError`, `JobFailed` and `WorkerStopping`. A `JobError::Release` or `JobError::Fail` isn't an exception, so it doesn't count toward `JobExceptionOccurred` or `throttles_exceptions`.

```rust
worker.on_event(|event| {
    if let Event::JobFailed(job, error) = event {
        eprintln!("{} failed: {error}", job.name());
    }
});
```

## Laravel's Rust and Go frameworks

```rust
let queue = Arc::new(NativeQueue::connect(client, None).await?);
queue.dispatch("default", "send_email", &serde_json::json!({"to": "taylor@example.com"}), Duration::ZERO).await?;

let mut worker = Worker::new(queue, WorkerOptions::default());
worker.on_with("send_email", JobOptions { tries: 3, backoff: "10,60".into(), ..JobOptions::default() }, |job| async move {
    println!("to {}", job.data().unwrap()["to"]);
    Ok(())
});
```

Native payloads carry no retry settings, so `JobOptions` holds them like `#[job(tries = 3)]` does. The worker renews the 60 second lease every 15 seconds while a job runs.

The worker continues native chains. Laravel Go and Laravel Rust store chains in different shapes, and it reads both. It copies the rest of the chain as it found it, so the framework that dispatched the chain can still pick it up. A chain that goes on to a batch fails the job, since this crate doesn't run batches.

## PHP serialization

`php::serialize` and `php::unserialize` match PHP byte for byte, floats included. They handle arrays, objects with mangled private and protected properties, enums, `r:` and `R:` references and `Serializable` objects. `ModelIdentifier` reads and writes what `SerializesModels` stores.

```rust
let value = php::unserialize(br#"a:2:{s:1:"7";d:0.1;i:1;E:11:"Suit:Hearts";}"#)?;
assert_eq!(php::serialize(&value), br#"a:2:{i:7;d:0.1;i:1;E:11:"Suit:Hearts";}"#);
```

The decoder takes PHP's checks on untrusted input. Lengths and counts have to fit the input and references have to point somewhere real. Nesting stops at 512 levels.

## What it leaves out

Batches, Laravel PHP chains (the worker doesn't dispatch the next job of one), the unique and overlapping locks of PHP workers, `maxExceptions`, a `failed_jobs` table and Redis Cluster. The middleware keep their own keys, so they don't coordinate with Laravel's PHP middleware. There's no timeout middleware since the worker enforces timeouts itself. Use `on_failed` to record failures wherever you keep them.

## Tests

`cargo test` runs everything. The PHP differential test needs `php` on the path and the Redis tests need Redis on `127.0.0.1:6391` (database 3). Both skip themselves when those aren't there. `tests/laravel_interop.rs` runs Laravel's own `RedisQueue` against this crate when `LARAVEL_VENDOR` points at a Composer `vendor/autoload.php` with illuminate/queue, illuminate/redis and predis/predis.

## License

MIT
