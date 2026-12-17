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

## Laravel Horizon

Wrap the queue in a `HorizonQueue` and the jobs Rust pushes and runs show up on the Horizon dashboard like PHP's. It writes what Horizon's `RedisQueue` and its listeners write: the payload keys Horizon adds, pending, reserved, released, completed and failed jobs, runtime metrics and monitored tags.

```rust
let queue = LaravelQueue::connect(client.clone(), LaravelConfig::default()).await?;
let horizon = Arc::new(HorizonQueue::connect(queue, client, HorizonConfig::default()).await?);
horizon.dispatch("default", Payload { tags: vec!["invoice:42".into()], ..Payload::new(&command)? }, None).await?;
let worker = Worker::new(horizon, WorkerOptions::default());
```

Set `HorizonConfig::prefix` if your app's `horizon.prefix` isn't `laravel_horizon:`. Jobs from Rust are plain jobs that are never silenced, and their tags are the ones in the payload. Failed jobs record the error's message where PHP records the exception with its stack trace. Keep `php artisan horizon` running somewhere, since it trims Horizon's lists and takes the metric snapshots.

## Failed jobs in Laravel's table

Turn on a database feature (`mysql`, `postgres` or `sqlite`) and the worker can record the Laravel jobs that fail for good in Laravel's `failed_jobs` table. Then `php artisan queue:failed` lists them and `queue:retry` puts them back for PHP to run.

```toml
laravel-queue = { git = "https://github.com/rjp2525/laravel-queue-rs", features = ["postgres"] }
```

```rust
use laravel_queue::FailedJobs;

laravel_queue::sqlx::any::install_default_drivers();
let pool = laravel_queue::sqlx::AnyPool::connect("postgres://forge:secret@127.0.0.1/forge").await?;
let options = WorkerOptions {
    failed_jobs: Some(FailedJobs::new(pool, "failed_jobs", "redis")?),
    ..WorkerOptions::default()
};
```

The last argument is the name of the queue connection in `config/queue.php`. `queue:retry` pushes jobs back on it. The row has the layout of Laravel's default `database-uuids` driver with the error's message as the exception. `failed_at` is in UTC. `on_failed` still runs after the row is written. Jobs of Laravel's Rust and Go frameworks go to their own table with `NativeFailedJobs`, below. sqlx has no SQL Server driver, so SQL Server isn't supported. On MySQL 8 with `caching_sha2_password` turn on sqlx's `mysql-rsa` feature or use TLS.

## `queue:restart` and `queue:pause`

Laravel keeps these signals in the app's cache. Give the worker the cache and it stops once `php artisan queue:restart` runs and leaves a queue alone while `queue:pause` (or Laravel 13's `Queue::pauseAll()`) holds it. Running jobs finish and `run` returns, so let your process manager start it again.

```rust
// CACHE_STORE=redis: values on the cache connection (REDIS_CACHE_DB, 1 by default) and locks
// on the default one. The prefix is the Redis prefix followed by the cache prefix.
let cache = Cache::redis(
    redis::Client::open("redis://127.0.0.1/1")?,
    redis::Client::open("redis://127.0.0.1/0")?,
    format!("{}{}", LaravelVersion::V13.redis_prefix("Laravel"), LaravelVersion::V13.cache_prefix("Laravel")),
).await?;
let options = WorkerOptions { cache: Some(cache), ..WorkerOptions::default() };
```

With the cache the worker enforces `maxExceptions` too. It counts each exception under `job-exceptions:{uuid}` for a day, shared with PHP workers, and fails the job once the count reaches the limit even with tries left. `JobError::Release` isn't an exception.

With the cache the worker also releases the lock of a `ShouldBeUnique` job when the handler succeeds or the job fails for good, as Laravel's worker does. It finds the lock in the payload, where Laravel 11 and up record it, and uses the owner Laravel 13 records too. List your `ShouldBeUniqueUntilProcessing` classes in `WorkerOptions::unique_until_processing` so their lock goes before the handler runs.

`CACHE_STORE=database`, Laravel's default since 11, needs the `database` feature and one of `mysql`, `postgres` or `sqlite`. Install the sqlx drivers as above, then call `Cache::database(pool, "laravel-cache-")` on the `AnyPool`. `queue:pause` names a connection, so set `WorkerOptions::connection` if yours isn't called `redis`.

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

Native payloads carry no retry settings, so `JobOptions` holds them like `#[job(tries = 3)]` does. A timeout fails the run and it's retried like any other failure. `retry_for` counts whole seconds from `dispatched_at` and a retry whose backoff would end past it fails the job instead. The worker renews the 60 second lease every 15 seconds while a job runs.

With a database feature the worker can keep native jobs that fail for good in the app's `failed_jobs` table. It writes the row the way Laravel Go and Laravel Rust do, so the app's `queue:failed` lists the job and `queue:retry` pushes it back:

```rust
laravel_queue::sqlx::any::install_default_drivers();
let pool = laravel_queue::sqlx::AnyPool::connect(&std::env::var("DATABASE_URL")?).await?;
let options = WorkerOptions {
    // "redis" is the app's name for the queue connection the worker reads.
    native_failed_jobs: Some(NativeFailedJobs::new(pool, "failed_jobs", "redis")?),
    ..WorkerOptions::default()
};
```

The row replaces any earlier failure of the same job. `on_failed` still runs after it's written.

The worker continues native chains. Laravel Go and Laravel Rust store chains in different shapes, and it reads both. It copies the rest of the chain as it found it, so the framework that dispatched the chain can still pick it up. A chain that goes on to a batch fails the job, since this crate doesn't run batches.

## PHP serialization

`php::serialize` and `php::unserialize` match PHP byte for byte, floats included. They handle arrays, objects with mangled private and protected properties, enums, `r:` and `R:` references and `Serializable` objects. `ModelIdentifier` reads and writes what `SerializesModels` stores.

A `Serializable` object (`C:`) keeps its payload byte for byte, so it serializes back the same. When the payload is one serialized value, which it is for classes that call `serialize()` inside `serialize()`, `value` holds it decoded. It shares the outer reference slots the way PHP does. `php::DateTime` reads Carbon and `DateTime` objects into their parts and writes them back. It gives a `SystemTime` when the zone is an offset or UTC, since Rust has no time zone database without another crate. `Value::collection_items` returns the items of a Laravel or Eloquent collection.

```rust
let value = php::unserialize(br#"a:2:{s:1:"7";d:0.1;i:1;E:11:"Suit:Hearts";}"#)?;
assert_eq!(php::serialize(&value), br#"a:2:{i:7;d:0.1;i:1;E:11:"Suit:Hearts";}"#);
```

The decoder takes PHP's checks on untrusted input. Lengths and counts have to fit the input and references have to point somewhere real. Nesting stops at 512 levels.

## What it leaves out

Job middleware, batches, Laravel PHP chains (the worker doesn't dispatch the next job of one), overlapping locks, unique locks of jobs from Laravel 10 or on another `uniqueVia()` store, `maxExceptions` without a cache, Laravel 13's `countCrashesAsExceptions`, events, cache stores other than `redis` and `database`, SQL Server and Redis Cluster. Horizon's supervisors, trimming and metric snapshots stay with `php artisan horizon`. Without a database feature use `on_failed` to record failures wherever you keep them.

## Tests

`cargo test` runs everything. The PHP differential test needs `php` on the path and the Redis tests need Redis on `127.0.0.1:6391` (database 3). Both skip themselves when those aren't there. `cargo test --all-features` adds the database tests, the cache one included. They use a SQLite file and also MySQL and Postgres when `MYSQL_URL` and `POSTGRES_URL` point at one. `tests/laravel_interop.rs` runs Laravel's own `RedisQueue` against this crate when `LARAVEL_VENDOR` points at a Composer `vendor/autoload.php` with illuminate/queue, illuminate/redis and predis/predis.

## License

MIT
