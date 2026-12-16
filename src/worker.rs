//! A worker that runs jobs from either queue layout, with Laravel's retry rules.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value as Json;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

#[cfg(feature = "database")]
use crate::NativeBatches;
use crate::chain::{self, Call, Chain, NativeBatch, Stored};
#[cfg(feature = "database")]
use crate::native_batches::{BatchSpec, FAILED, Reached, SKIPPED, SUCCEEDED};
use crate::payload::{NATIVE_VERSION, NativePayload, Payload, backoff_seconds, unix_now};
use crate::{Encrypter, Error, Result, php};

/// A queue a [`Worker`] takes jobs from: [`LaravelQueue`](crate::LaravelQueue) or
/// [`NativeQueue`](crate::NativeQueue).
pub trait Driver: Send + Sync + 'static {
    /// Reserves the next job on `queue`.
    fn pop(&self, queue: &str) -> impl Future<Output = Result<Option<Reserved>>> + Send;
    /// Removes a reserved job for good.
    fn delete(&self, job: &Reserved) -> impl Future<Output = Result<()>> + Send;
    /// Puts a reserved job back, available after `delay`.
    fn release(&self, job: &Reserved, delay: Duration) -> impl Future<Output = Result<()>> + Send;
    /// Extends a reservation while the job runs.
    fn renew(&self, job: &Reserved) -> impl Future<Output = Result<()>> + Send;
    /// Queues the next job of a native chain.
    fn push_chained(
        &self,
        _queue: &str,
        _payload: &str,
    ) -> impl Future<Output = Result<()>> + Send {
        async {
            Err(crate::Error::Invalid(
                "this queue can't hold native jobs".into(),
            ))
        }
    }
}

/// A job a [`Driver`] reserved.
#[derive(Debug, Clone)]
pub struct Reserved {
    pub queue: String,
    /// The payload as it was pushed: what Laravel stores in `failed_jobs`.
    pub body: String,
    /// This run's number, 1 on the first run.
    pub attempts: u32,
    /// What the driver addresses the reservation by: the reserved payload or the job ID.
    pub(crate) token: String,
    pub(crate) native: bool,
}

/// A job handed to a handler.
#[derive(Debug)]
pub struct Job {
    pub queue: String,
    /// This run's number, 1 on the first run.
    pub attempts: u32,
    /// The payload as it was pushed.
    pub body: String,
    pub kind: JobKind,
}

/// What a job's payload holds.
#[derive(Debug, Clone)]
pub enum JobKind {
    /// A job dispatched by Laravel with its command (`Null` when the command couldn't be read,
    /// which only a failure callback sees).
    Laravel {
        payload: Box<Payload>,
        command: php::Value,
    },
    /// A job dispatched by Laravel's Rust or Go framework.
    Native(NativePayload),
    /// A payload that couldn't be read at all, which only a failure callback sees.
    Unreadable,
}

impl Job {
    /// The name the handler is registered under: the command class or the native job name.
    pub fn name(&self) -> &str {
        match &self.kind {
            JobKind::Laravel { payload, .. } => &payload.data.command_name,
            JobKind::Native(payload) => &payload.job,
            JobKind::Unreadable => "",
        }
    }

    /// The command of a Laravel job.
    pub fn command(&self) -> Option<&php::Value> {
        match &self.kind {
            JobKind::Laravel { command, .. } => Some(command),
            _ => None,
        }
    }

    /// The fields of a native job.
    pub fn data(&self) -> Option<&Json> {
        match &self.kind {
            JobKind::Native(payload) => Some(&payload.data),
            _ => None,
        }
    }
}

/// Any error a handler returns.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// How a run ended, other than in success. Any error converts into [`JobError::Failed`], so
/// `?` works in handlers.
#[derive(Debug)]
pub enum JobError {
    /// The run failed: retried after the backoff until the job runs out of tries.
    Failed(BoxError),
    /// Put the job back, available after the delay, like `$this->release($delay)`.
    Release(Duration),
    /// Fail the job for good, like `$this->fail($e)`.
    Fail(BoxError),
}

impl<E: Into<BoxError>> From<E> for JobError {
    fn from(error: E) -> Self {
        Self::Failed(error.into())
    }
}

impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed(e) | Self::Fail(e) => e.fmt(f),
            Self::Release(d) => write!(f, "released for {d:?}"),
        }
    }
}

/// Retry rules. A Laravel payload's own `maxTries`, `backoff`, `timeout`, `retryUntil` and
/// `failOnTimeout` replace these.
#[derive(Debug, Clone)]
pub struct JobOptions {
    /// Runs before the job fails for good, 0 for no limit. Laravel's `--tries` defaults to 1.
    pub tries: u32,
    /// Seconds before each retry, comma-joined like `--backoff=10,60`. The last one repeats.
    pub backoff: String,
    /// How long a run may take, `None` for no limit. Laravel's `--timeout` defaults to 60s.
    pub timeout: Option<Duration>,
    /// For native jobs: how long after dispatch the job may be retried. It replaces `tries`.
    pub retry_for: Option<Duration>,
    /// Fail the job for good, instead of retrying it, when a run times out.
    pub fail_on_timeout: bool,
}

impl Default for JobOptions {
    fn default() -> Self {
        Self {
            tries: 1,
            backoff: "0".into(),
            timeout: Some(Duration::from_secs(60)),
            retry_for: None,
            fail_on_timeout: false,
        }
    }
}

/// What a [`Worker`] runs.
#[derive(Debug, Clone)]
pub struct WorkerOptions {
    pub queue: String,
    /// Jobs run at once. Each one is reserved only once a slot is free.
    pub concurrency: usize,
    /// How long to wait after finding the queue empty.
    pub sleep: Duration,
    /// Return once the queue is empty, like `--stop-when-empty`.
    pub stop_when_empty: bool,
    /// Decrypts the commands of `ShouldBeEncrypted` jobs.
    pub encrypter: Option<Encrypter>,
    /// Rules for jobs whose handler was registered without its own.
    pub defaults: JobOptions,
    /// Where the jobs of a `Bus::batch` are recorded as they succeed or fail for good. The
    /// batch's callbacks only run in Laravel.
    #[cfg(feature = "database")]
    pub batches: Option<crate::Batches>,
    /// Where Laravel Go and Laravel Rust keep batches. Without it a native batch's job and a
    /// chain that goes on to a batch fail.
    #[cfg(feature = "database")]
    pub native_batches: Option<NativeBatches>,
}

impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            queue: "default".into(),
            concurrency: 1,
            sleep: Duration::from_secs(3),
            stop_when_empty: false,
            encrypter: None,
            defaults: JobOptions::default(),
            #[cfg(feature = "database")]
            batches: None,
            #[cfg(feature = "database")]
            native_batches: None,
        }
    }
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type Handler = Arc<dyn Fn(Arc<Job>) -> BoxFuture<Result<(), JobError>> + Send + Sync>;
type FailedHandler = Arc<dyn Fn(Arc<Job>, JobError) -> BoxFuture<()> + Send + Sync>;
type Callback = Arc<dyn Fn(Arc<Call>) -> BoxFuture<Result<(), BoxError>> + Send + Sync>;
type Step<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

/// Why a native batch can't go on without [`WorkerOptions`]`::native_batches`.
const NO_BATCHES: &str = "the worker keeps no batches";

/// How often a running job's reservation is renewed, as Laravel's Rust framework does.
const HEARTBEAT: Duration = Duration::from_secs(15);

/// Runs jobs by name with handlers and retries them the way Laravel's worker does. Jobs that run
/// out of tries, have no handler or can't be read are failed.
pub struct Worker<D> {
    driver: Arc<D>,
    options: WorkerOptions,
    handlers: HashMap<String, (Option<JobOptions>, Handler)>,
    callbacks: HashMap<String, Callback>,
    failed: Option<FailedHandler>,
}

impl<D: Driver> Worker<D> {
    /// A worker without handlers yet.
    pub fn new(driver: Arc<D>, options: WorkerOptions) -> Self {
        Self {
            driver,
            options,
            handlers: HashMap::new(),
            callbacks: HashMap::new(),
            failed: None,
        }
    }

    /// Handles the jobs named `name`: a command class such as `App\Jobs\ProcessPodcast` for
    /// Laravel jobs (its `displayName` works too), the registered job name for native ones.
    pub fn on<F, Fut>(&mut self, name: &str, handler: F) -> &mut Self
    where
        F: Fn(Arc<Job>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), JobError>> + Send + 'static,
    {
        self.handlers.insert(
            name.into(),
            (None, Arc::new(move |job| Box::pin(handler(job)))),
        );
        self
    }

    /// Like [`on`](Self::on), with this job's own retry rules.
    pub fn on_with<F, Fut>(&mut self, name: &str, options: JobOptions, handler: F) -> &mut Self
    where
        F: Fn(Arc<Job>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), JobError>> + Send + 'static,
    {
        self.on(name, handler);
        self.handlers.get_mut(name).expect("just inserted").0 = Some(options);
        self
    }

    /// Runs the native batch and chain callbacks named `name`: the callback's job name in
    /// Laravel Go or its `#[callback(name = ...)]` in Laravel Rust. The frameworks store
    /// callbacks as data, not closures, and call them in place, so a failed callback is logged
    /// and not retried.
    pub fn on_callback<F, Fut>(&mut self, name: &str, callback: F) -> &mut Self
    where
        F: Fn(Arc<Call>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.callbacks
            .insert(name.into(), Arc::new(move |call| Box::pin(callback(call))));
        self
    }

    /// Called once a job has failed for good and was removed from the queue, like a job's
    /// `failed()` method and the `failed_jobs` table together.
    pub fn on_failed<F, Fut>(&mut self, callback: F) -> &mut Self
    where
        F: Fn(Arc<Job>, JobError) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.failed = Some(Arc::new(move |job, error| Box::pin(callback(job, error))));
        self
    }

    /// Runs jobs until `shutdown` resolves (or the queue is empty with `stop_when_empty`), then
    /// waits for the running ones to finish.
    pub async fn run(self, shutdown: impl Future<Output = ()>) {
        let worker = Arc::new(self);
        let slots = Arc::new(Semaphore::new(worker.options.concurrency.max(1)));
        let mut running = JoinSet::new();
        tokio::pin!(shutdown);
        loop {
            let slot = tokio::select! {
                biased;
                () = &mut shutdown => break,
                slot = slots.clone().acquire_owned() => slot.expect("the semaphore is never closed"),
            };
            while running.try_join_next().is_some() {}
            let popped = tokio::select! {
                biased;
                () = &mut shutdown => break,
                popped = worker.driver.pop(&worker.options.queue) => popped,
            };
            match popped {
                Ok(Some(reserved)) => {
                    let worker = worker.clone();
                    running.spawn(async move {
                        worker.process(reserved).await;
                        drop(slot);
                    });
                    continue;
                }
                Ok(None) if worker.options.stop_when_empty => break,
                Ok(None) => {}
                // shortcut: errors that can't be returned go to stderr, add a callback if a
                // caller needs them in its own logs.
                Err(e) => eprintln!(
                    "laravel-queue: popping from {} failed: {e}",
                    worker.options.queue
                ),
            }
            drop(slot);
            tokio::select! {
                () = &mut shutdown => break,
                () = tokio::time::sleep(worker.options.sleep) => {}
            }
        }
        while running.join_next().await.is_some() {}
    }

    async fn process(&self, reserved: Reserved) {
        let job = match self.read(&reserved) {
            (job, None) => Arc::new(job),
            (job, Some(error)) => {
                return self
                    .fail(&reserved, Arc::new(job), JobError::Fail(error))
                    .await;
            }
        };
        let Some((options, handler)) = self.handler(&job) else {
            let error = format!("no handler is registered for {}", job.name());
            return self
                .fail(&reserved, job, JobError::Fail(error.into()))
                .await;
        };
        let limits = self.limits(&job, options.as_ref().unwrap_or(&self.options.defaults));
        if limits.already_exceeded(job.attempts) {
            let error = format!("{} has been attempted too many times", job.name());
            return self
                .fail(&reserved, job, JobError::Fail(error.into()))
                .await;
        }

        let stored = match &job.kind {
            JobKind::Native(_) => match Stored::read(&job.body, &job.queue) {
                Ok(stored) => stored,
                Err(error) => {
                    let error = format!("the chain of {} can't continue: {error}", job.name());
                    return self
                        .fail(&reserved, job, JobError::Fail(error.into()))
                        .await;
                }
            },
            _ => Stored::default(),
        };
        if !stored.batch.is_empty() {
            if !self.keeps_batches() {
                let error = format!(
                    "{} is in the batch {}: {NO_BATCHES}",
                    job.name(),
                    stored.batch
                );
                return self
                    .fail(&reserved, job, JobError::Fail(error.into()))
                    .await;
            }
            #[cfg(feature = "database")]
            if let Some(batches) = &self.options.native_batches {
                match batches.cancelled(&stored.batch).await {
                    Ok(false) => {}
                    Ok(true) => return self.skip(&reserved, &stored).await,
                    Err(e) => {
                        return eprintln!(
                            "laravel-queue: reading the batch of {} failed: {e}",
                            job.name()
                        );
                    }
                }
            }
        }

        let mut task = tokio::spawn(handler(job.clone()));
        let mut timed_out = false;
        let result = tokio::select! {
            joined = &mut task => joined.unwrap_or_else(|e| Err(format!("the handler panicked: {e}").into())),
            () = deadline(limits.timeout) => {
                task.abort();
                timed_out = true;
                Err(format!("{} timed out after {:?}", job.name(), limits.timeout.unwrap_or_default()).into())
            }
            () = self.heartbeat(&reserved) => unreachable!("the heartbeat never ends"),
        };

        // Like Laravel, a batch that can't be updated fails this run.
        #[cfg(feature = "database")]
        let result = match result {
            Ok(()) => self.record_batch(&job, false).await.map_err(JobError::from),
            failed => failed,
        };
        let outcome = match result {
            Ok(()) => match self.continue_chain(&job, &stored).await {
                Ok(()) => self.driver.delete(&reserved).await,
                Err(error @ Error::Invalid(_)) => {
                    let error = format!("the chain of {} can't continue: {error}", job.name());
                    return self
                        .fail(&reserved, job, JobError::Fail(error.into()))
                        .await;
                }
                Err(error) => Err(error),
            },
            Err(JobError::Release(delay)) => self.driver.release(&reserved, delay).await,
            Err(error @ JobError::Fail(_)) => return self.fail(&reserved, job, error).await,
            Err(error)
                if (timed_out && limits.fail_on_timeout) || limits.will_exceed(job.attempts) =>
            {
                return self.fail(&reserved, job, error).await;
            }
            Err(_) => {
                self.driver
                    .release(&reserved, Duration::from_secs(limits.backoff))
                    .await
            }
        };
        if let Err(e) = outcome {
            eprintln!("laravel-queue: finishing {} failed: {e}", job.name());
        }
    }

    /// Records a native job's success in its batch, if it has one, then dispatches the next
    /// step of its chain. A chain that can't continue is [`Error::Invalid`].
    async fn continue_chain(&self, job: &Job, stored: &Stored) -> Result<()> {
        if !matches!(job.kind, JobKind::Native(_)) {
            return Ok(());
        }
        #[cfg(feature = "database")]
        if !stored.batch.is_empty() {
            let rest = chain::member_ids(&stored.chain)?;
            self.record(stored, &stored.batch, &stored.id, SUCCEEDED, &rest, None)
                .await?;
        }
        self.dispatch_chain(stored, &stored.chain, &stored.batch)
            .await
    }

    /// Dispatches the first step of `c`, as a member of `batch` when it isn't empty. A job goes
    /// on the chain's queue, or the queue of the job that ran when it names none.
    fn dispatch_chain<'a>(&'a self, stored: &'a Stored, c: &'a Chain, batch: &'a str) -> Step<'a> {
        Box::pin(async move {
            let Some((link, rest)) = chain::first(c)? else {
                return Ok(());
            };
            #[cfg(feature = "database")]
            if let Some(spec) = &link.batch {
                return self.dispatch_batch(stored, spec, rest, batch).await;
            }
            #[cfg(not(feature = "database"))]
            if link.batch.is_some() {
                return Err(Error::Invalid(NO_BATCHES.into()));
            }
            let queue = match chain::text(&rest, "queue") {
                "" => stored.queue.clone(),
                queue => queue.to_owned(),
            };
            let payload = stored.payload(&link, rest, batch)?;
            self.driver.push_chained(&queue, &payload).await
        })
    }

    /// Calls the chain's `catch` callbacks of a native job that failed for good and records the
    /// failure in its batch, with the rest of its chain skipped.
    async fn fail_chain_and_batch(&self, job: &Job, failure: &str) {
        let Ok(stored) = Stored::read(&job.body, &job.queue) else {
            return;
        };
        for callback in chain::callbacks(&stored.chain, "catch") {
            self.call(callback, "catch", None, Some(failure)).await;
        }
        #[cfg(feature = "database")]
        if !stored.batch.is_empty() && self.keeps_batches() {
            let recorded = match chain::member_ids(&stored.chain) {
                Ok(rest) => {
                    self.record(
                        &stored,
                        &stored.batch,
                        &stored.id,
                        FAILED,
                        &rest,
                        Some(failure),
                    )
                    .await
                }
                Err(e) => Err(e),
            };
            if let Err(e) = recorded {
                eprintln!(
                    "laravel-queue: recording the failure of {} in the batch {} failed: {e}",
                    job.name(),
                    stored.batch
                );
            }
        }
    }

    /// Calls the callback `raw`. Laravel Go stores it as `{"job":..,"data":..}` and Laravel Rust
    /// as `{"callback":..,"data":..}`.
    async fn call(
        &self,
        raw: &Json,
        method: &'static str,
        batch: Option<NativeBatch>,
        error: Option<&str>,
    ) {
        let name = ["job", "callback"]
            .into_iter()
            .find_map(|key| raw.get(key).and_then(Json::as_str))
            .unwrap_or("");
        let call = Arc::new(Call {
            name: name.into(),
            method,
            data: raw.get("data").cloned().unwrap_or_default(),
            batch,
            error: error.map(Into::into),
        });
        let result = match self.callbacks.get(name) {
            Some(callback) => tokio::spawn(callback(call))
                .await
                .unwrap_or_else(|e| Err(format!("the callback panicked: {e}").into())),
            None => Err(format!("no callback is registered for {name}").into()),
        };
        if let Err(e) = result {
            eprintln!("laravel-queue: the {method} callback {name} failed: {e}");
        }
    }

    #[cfg(feature = "database")]
    fn keeps_batches(&self) -> bool {
        self.options.native_batches.is_some()
    }

    #[cfg(not(feature = "database"))]
    fn keeps_batches(&self) -> bool {
        false
    }

    /// Records a Laravel job's outcome in its batch, like `CallQueuedHandler` does.
    #[cfg(feature = "database")]
    async fn record_batch(&self, job: &Job, failed: bool) -> Result<()> {
        let (Some(batches), JobKind::Laravel { payload, command }) =
            (&self.options.batches, &job.kind)
        else {
            return Ok(());
        };
        let Some(id) = command.get("batchId").and_then(php::Value::as_str) else {
            return Ok(());
        };
        let batch = if failed {
            batches.record_failed_job(id, &payload.uuid).await?
        } else {
            batches.record_successful_job(id, &payload.uuid).await?
        };
        let missed = batch
            .map(|b| b.missed_callbacks(failed).join(", "))
            .unwrap_or_default();
        if !missed.is_empty() {
            eprintln!(
                "laravel-queue: the {missed} callbacks of batch {id} are PHP closures and didn't run"
            );
        }
        Ok(())
    }

    async fn heartbeat(&self, reserved: &Reserved) {
        loop {
            tokio::time::sleep(HEARTBEAT).await;
            if let Err(e) = self.driver.renew(reserved).await {
                eprintln!("laravel-queue: renewing a reservation failed: {e}");
            }
        }
    }

    /// The job with the reason it can't run, if any.
    fn read(&self, reserved: &Reserved) -> (Job, Option<BoxError>) {
        let (kind, error): (JobKind, Option<BoxError>) = if reserved.native {
            match serde_json::from_str::<NativePayload>(&reserved.body) {
                Ok(p) if p.version != NATIVE_VERSION => {
                    let error = format!("payload format {} is not supported", p.version);
                    (JobKind::Native(p), Some(error.into()))
                }
                Ok(p) => (JobKind::Native(p), None),
                Err(e) => (JobKind::Unreadable, Some(e.into())),
            }
        } else {
            match serde_json::from_str::<Payload>(&reserved.body) {
                Ok(payload) => match payload.command(self.options.encrypter.as_ref()) {
                    Ok(command) => (
                        JobKind::Laravel {
                            payload: Box::new(payload),
                            command,
                        },
                        None,
                    ),
                    Err(e) => {
                        let command = php::Value::Null;
                        (
                            JobKind::Laravel {
                                payload: Box::new(payload),
                                command,
                            },
                            Some(e.into()),
                        )
                    }
                },
                Err(e) => (JobKind::Unreadable, Some(e.into())),
            }
        };
        let job = Job {
            queue: reserved.queue.clone(),
            attempts: reserved.attempts,
            body: reserved.body.clone(),
            kind,
        };
        (job, error)
    }

    fn handler(&self, job: &Job) -> Option<(Option<JobOptions>, Handler)> {
        let display_name = match &job.kind {
            JobKind::Laravel { payload, .. } => Some(payload.display_name.as_str()),
            _ => None,
        };
        let (options, handler) = self
            .handlers
            .get(job.name())
            .or_else(|| self.handlers.get(display_name?))?;
        Some((options.clone(), handler.clone()))
    }

    fn limits(&self, job: &Job, options: &JobOptions) -> Limits {
        let mut limits = Limits {
            tries: options.tries,
            backoff: backoff_seconds(&options.backoff, job.attempts),
            timeout: options.timeout,
            retry_until: None,
            fail_on_timeout: options.fail_on_timeout,
        };
        match &job.kind {
            JobKind::Laravel { payload, .. } => {
                limits.tries = payload.max_tries.unwrap_or(options.tries);
                limits.backoff = payload.backoff_seconds(job.attempts, &options.backoff);
                if let Some(seconds) = payload.timeout {
                    limits.timeout = (seconds > 0).then(|| Duration::from_secs(seconds));
                }
                // Like Laravel, a zero timestamp counts as unset.
                limits.retry_until = payload.retry_until.filter(|&until| until != 0);
                limits.fail_on_timeout = payload.fail_on_timeout;
            }
            JobKind::Native(payload) => {
                limits.retry_until = options
                    .retry_for
                    .map(|d| payload.dispatched_at + d.as_secs() as i64);
            }
            JobKind::Unreadable => {}
        }
        limits
    }

    /// Removes the job for good, records it in its batch and tells the failure callback.
    async fn fail(&self, reserved: &Reserved, job: Arc<Job>, error: JobError) {
        if let Err(e) = self.driver.delete(reserved).await {
            eprintln!(
                "laravel-queue: deleting failed job {} failed: {e}",
                job.name()
            );
        }
        #[cfg(feature = "database")]
        if let Err(e) = self.record_batch(&job, true).await {
            eprintln!(
                "laravel-queue: recording failed job {} in its batch failed: {e}",
                job.name()
            );
        }
        if reserved.native {
            self.fail_chain_and_batch(&job, &error.to_string()).await;
        }
        if let Some(failed) = &self.failed {
            failed(job, error).await;
        }
    }
}

#[cfg(feature = "database")]
impl<D: Driver> Worker<D> {
    fn store(&self) -> Result<&NativeBatches> {
        self.options
            .native_batches
            .as_ref()
            .ok_or_else(|| Error::Invalid(NO_BATCHES.into()))
    }

    /// Stores the batch `spec` that a chain goes on to before `rest`, then dispatches each of
    /// its jobs. `batch` is the batch the chain is a member of.
    async fn dispatch_batch(
        &self,
        stored: &Stored,
        spec: &Json,
        rest: Chain,
        batch: &str,
    ) -> Result<()> {
        let store = self.store()?;
        let spec = BatchSpec::prepare(spec, rest, batch)?;
        let mut members = Vec::new();
        for m in &spec.members {
            members.extend(chain::member_ids(m)?);
        }
        // shortcut: a Redis error partway through leaves the rest of the batch undispatched, as
        // in Laravel Go. Cancel the batch like Laravel Rust if that bites.
        if !store.create(&spec, &members).await? {
            return Ok(());
        }
        if members.is_empty() {
            let options =
                serde_json::from_str(&spec.options).map_err(|e| Error::Invalid(e.to_string()))?;
            let due = Reached {
                then: true,
                finally: true,
                options,
                ..Reached::default()
            };
            return self.fire(stored, &spec.id, due, None).await;
        }
        for m in &spec.members {
            self.dispatch_chain(stored, m, &spec.id).await?;
        }
        Ok(())
    }

    /// Records a native job of a cancelled batch as skipped, with the rest of its chain, and
    /// deletes it.
    async fn skip(&self, reserved: &Reserved, stored: &Stored) {
        let skipped = match chain::member_ids(&stored.chain) {
            Ok(rest) => {
                self.record(stored, &stored.batch, &stored.id, SKIPPED, &rest, None)
                    .await
            }
            Err(e) => Err(e),
        };
        if let Err(e) = match skipped {
            Ok(()) => self.driver.delete(reserved).await,
            Err(e) => Err(e),
        } {
            eprintln!("laravel-queue: skipping {} failed: {e}", stored.id);
        }
    }

    /// Records how `member` of `batch` ended, then calls the callbacks that makes due and
    /// continues the chain after the batch once it has finished.
    fn record<'a>(
        &'a self,
        stored: &'a Stored,
        batch: &'a str,
        member: &'a str,
        to: &'static str,
        rest: &'a [String],
        failure: Option<&'a str>,
    ) -> Step<'a> {
        Box::pin(async move {
            match self.store()?.record(batch, member, to, rest).await? {
                Some(due) => self.fire(stored, batch, due, failure).await,
                None => Ok(()),
            }
        })
    }

    async fn fire(
        &self,
        stored: &Stored,
        id: &str,
        due: Reached,
        failure: Option<&str>,
    ) -> Result<()> {
        let batch = self.store()?.find(id).await?;
        let o = &due.options;
        if due.catch {
            let cancelled = format!("a batch in a chain of the batch {id} was cancelled");
            let failure = failure.unwrap_or(&cancelled);
            for callback in &o.catch {
                self.call(callback, "catch", batch.clone(), Some(failure))
                    .await;
            }
            if let Some(c) = o.continuation.as_ref().filter(|_| !o.allow_failures) {
                for callback in chain::callbacks(&c.chain, "catch") {
                    self.call(callback, "catch", None, Some(failure)).await;
                }
            }
        }
        if due.then {
            for callback in &o.then {
                self.call(callback, "then", batch.clone(), None).await;
            }
        }
        if !due.finally {
            return Ok(());
        }
        for callback in &o.finally {
            self.call(callback, "finally", batch.clone(), None).await;
        }

        if let Some(c) = &o.continuation {
            // Laravel Rust's go_on: the batch ends as a step of the batch its chain is a member
            // of.
            let (to, rest) = if due.cancelled {
                (FAILED, chain::member_ids(&c.chain)?)
            } else {
                self.dispatch_chain(stored, &c.chain, &c.member_of).await?;
                (SUCCEEDED, Vec::new())
            };
            if c.member_of.is_empty() {
                return Ok(());
            }
            return self.record(stored, &c.member_of, id, to, &rest, None).await;
        }
        if due.cancelled {
            return Ok(());
        }
        self.dispatch_chain(stored, &o.next, "").await
    }
}

async fn deadline(timeout: Option<Duration>) {
    match timeout {
        Some(timeout) => tokio::time::sleep(timeout).await,
        None => std::future::pending().await,
    }
}

struct Limits {
    tries: u32,
    backoff: u64,
    timeout: Option<Duration>,
    retry_until: Option<i64>,
    fail_on_timeout: bool,
}

impl Limits {
    /// `markJobAsFailedIfAlreadyExceedsMaxAttempts`: earlier runs used up the tries without
    /// reporting back, say because their worker was killed.
    fn already_exceeded(&self, attempts: u32) -> bool {
        match self.retry_until {
            Some(until) => unix_now() > until,
            None => self.tries != 0 && attempts > self.tries,
        }
    }

    /// `markJobAsFailedIfWillExceedMaxAttempts`: the run that just failed was the last one.
    fn will_exceed(&self, attempts: u32) -> bool {
        match self.retry_until {
            Some(until) => until <= unix_now(),
            None => self.tries > 0 && attempts >= self.tries,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn laravel_retry_rules() {
        let limits = |tries, retry_until| Limits {
            tries,
            backoff: 0,
            timeout: None,
            retry_until,
            fail_on_timeout: false,
        };
        assert!(!limits(3, None).will_exceed(2));
        assert!(limits(3, None).will_exceed(3));
        assert!(!limits(0, None).will_exceed(100), "0 tries means unlimited");
        assert!(
            !limits(1, Some(unix_now() + 60)).will_exceed(5),
            "retryUntil replaces tries"
        );
        assert!(limits(9, Some(unix_now() - 1)).will_exceed(1));
        assert!(!limits(2, None).already_exceeded(2));
        assert!(limits(2, None).already_exceeded(3));
        assert!(!limits(0, None).already_exceeded(3));
    }

    #[test]
    fn question_mark_works_in_handlers() {
        fn handler() -> Result<(), JobError> {
            let n: i64 = "x".parse()?;
            Err(format!("{n}").into())
        }
        assert!(matches!(handler(), Err(JobError::Failed(_))));
    }
}
