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

## Batches

Turn on a database feature (`mysql`, `postgres` or `sqlite`) and the worker can keep Laravel's `job_batches` table up to date for jobs dispatched with `Bus::batch`, the way Laravel's worker does.

```toml
laravel-queue = { git = "https://github.com/rjp2525/laravel-queue-rs", features = ["postgres"] }
```

```rust
use laravel_queue::Batches;

laravel_queue::sqlx::any::install_default_drivers();
let pool = laravel_queue::sqlx::AnyPool::connect("postgres://forge:secret@127.0.0.1/forge").await?;
let options = WorkerOptions {
    batches: Some(Batches::new(pool, "job_batches")?),
    ..WorkerOptions::default()
};
```

A job that succeeds takes one off `pending_jobs` and drops out of `failed_job_ids` if it failed before. The last one sets `finished_at`. A job that fails for good counts in `failed_jobs` and `failed_job_ids`. The first failure cancels the batch unless it allows failures. Each update locks the batch row in a transaction like Laravel's. If the update fails after the handler succeeded, the run counts as failed and is retried like any other. That's what Laravel does when its own update throws.

The `then`, `catch`, `finally`, `progress` and `failure` callbacks are PHP closures, so they don't run. The worker prints a warning when Laravel would have run one. The worker doesn't skip the jobs of a cancelled batch. Laravel doesn't either. PHP jobs use `SkipIfBatchCancelled` for that, so read `cancelled_at` in the handler if you need it. `Batches::record_successful_job` and `record_failed_job` do the same bookkeeping on their own. sqlx has no SQL Server driver, so SQL Server isn't supported. On MySQL 8 with `caching_sha2_password` turn on sqlx's `mysql-rsa` feature or use TLS.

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

The worker continues native chains. Laravel Go and Laravel Rust store chains in different shapes, and it reads both. It copies the rest of the chain as it found it, so the framework that dispatched the chain can still pick it up. A chain's `catch` callbacks run when one of its jobs fails for good.

With a database feature the worker runs native batches too. Both frameworks keep them in the same `job_batches` and `job_batch_jobs` tables, so one `NativeBatches` works for either:

```rust
laravel_queue::sqlx::any::install_default_drivers();
let pool = laravel_queue::sqlx::AnyPool::connect(&std::env::var("DATABASE_URL")?).await?;
let options = WorkerOptions {
    native_batches: Some(NativeBatches::new(pool, "job_batches", "job_batch_jobs")?),
    ..WorkerOptions::default()
};
let mut worker = Worker::new(queue, options);
worker.on_callback("import_finished", |call| async move {
    // call.method is "then", "catch" or "finally"
    Ok(())
});
```

- It records each job of a batch as succeeded, failed or skipped. It skips the job when the batch was cancelled. A failure cancels the batch unless it allows failures, and skips the rest of the job's chain.
- The job that finishes a batch calls its `then`, `catch` and `finally` callbacks and continues the chain after it.
- A chain that goes on to a batch stores the batch and dispatches its jobs. The rest of the chain stays in the batch's options where the framework that wrote it looks: `next` for Laravel Go and `continuation` for Laravel Rust.
- The frameworks store callbacks as data, so you register each one by its name. Like the frameworks, the worker calls it in place and logs its error without retrying.

The frameworks' workers and this one can share a batch. Any of them can run any of its jobs, finish it and continue the chain after it. Without `native_batches` a batch's job fails, and so does a job whose chain goes on to a batch.

## PHP serialization

`php::serialize` and `php::unserialize` match PHP byte for byte, floats included. They handle arrays, objects with mangled private and protected properties, enums, `r:` and `R:` references and `Serializable` objects. `ModelIdentifier` reads and writes what `SerializesModels` stores.

```rust
let value = php::unserialize(br#"a:2:{s:1:"7";d:0.1;i:1;E:11:"Suit:Hearts";}"#)?;
assert_eq!(php::serialize(&value), br#"a:2:{i:7;d:0.1;i:1;E:11:"Suit:Hearts";}"#);
```

The decoder takes PHP's checks on untrusted input. Lengths and counts have to fit the input and references have to point somewhere real. Nesting stops at 512 levels.

## What it leaves out

Job middleware, batch callbacks, Laravel PHP chains (the worker doesn't dispatch the next job of one), unique and overlapping locks, `maxExceptions`, events, a `failed_jobs` table and Redis Cluster. Use `on_failed` to record failures wherever you keep them.

## Tests

`cargo test` runs everything. The PHP differential test needs `php` on the path and the Redis tests need Redis on `127.0.0.1:6391` (database 3). Both skip themselves when those aren't there. `cargo test --all-features` adds the database tests. They use a SQLite file and also MySQL and Postgres when `MYSQL_URL` and `POSTGRES_URL` point at one. `tests/laravel_interop.rs` runs Laravel's own `RedisQueue` against this crate when `LARAVEL_VENDOR` points at a Composer `vendor/autoload.php` with illuminate/queue, illuminate/redis and predis/predis.

## License

MIT
