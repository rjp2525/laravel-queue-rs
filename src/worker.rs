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

use crate::payload::{
    NATIVE_VERSION, NativePayload, Payload, backoff_seconds, next_in_chain, unix_now,
};
use crate::{Cache, Encrypter, Result, php};

/// A queue a [`Worker`] takes jobs from: [`LaravelQueue`](crate::LaravelQueue) or
/// [`NativeQueue`](crate::NativeQueue).
pub trait Driver: Send + Sync + 'static {
    /// Reserves the next job on `queue`.
    fn pop(&self, queue: &str) -> impl Future<Output = Result<Option<Reserved>>> + Send;
    /// Removes a reserved job for good.
    fn delete(&self, job: &Reserved) -> impl Future<Output = Result<()>> + Send;
    /// Puts a reserved job back, available after `delay`.
    fn release(&self, job: &Reserved, delay: Duration) -> impl Future<Output = Result<()>> + Send;
    /// Removes a job that failed for good, for the reason in `error`.
    fn fail(&self, job: &Reserved, _error: &JobError) -> impl Future<Output = Result<()>> + Send {
        self.delete(job)
    }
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
    /// The name of the connection this worker's queue is in `config/queue.php`. A Laravel chain
    /// that continues on another connection fails.
    pub connection: String,
    /// Where Laravel jobs that fail for good are recorded for `php artisan queue:failed`.
    #[cfg(feature = "database")]
    pub failed_jobs: Option<crate::FailedJobs>,
    /// Where native jobs that fail for good are recorded for Laravel Go's and Laravel Rust's
    /// `queue:failed`, before `on_failed` is called.
    #[cfg(feature = "database")]
    pub native_failed_jobs: Option<crate::NativeFailedJobs>,
    /// The app's cache. With it the worker stops after `php artisan queue:restart` and leaves
    /// a queue alone while `queue:pause` holds it, like `queue:work`.
    pub cache: Option<Cache>,
    /// The job classes that implement `ShouldBeUniqueUntilProcessing`, whose lock is released
    /// before the handler runs. The payload doesn't say which ones do.
    pub unique_until_processing: Vec<String>,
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
            connection: "redis".into(),
            #[cfg(feature = "database")]
            failed_jobs: None,
            #[cfg(feature = "database")]
            native_failed_jobs: None,
            cache: None,
            unique_until_processing: Vec::new(),
        }
    }
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type Handler = Arc<dyn Fn(Arc<Job>) -> BoxFuture<Result<(), JobError>> + Send + Sync>;
type FailedHandler = Arc<dyn Fn(Arc<Job>, JobError) -> BoxFuture<()> + Send + Sync>;

/// How often a running job's reservation is renewed, as Laravel's Rust framework does.
const HEARTBEAT: Duration = Duration::from_secs(15);

/// Runs jobs by name with handlers and retries them the way Laravel's worker does. Jobs that run
/// out of tries, have no handler or can't be read are failed.
pub struct Worker<D> {
    driver: Arc<D>,
    options: WorkerOptions,
    handlers: HashMap<String, (Option<JobOptions>, Handler)>,
    failed: Option<FailedHandler>,
}

impl<D: Driver> Worker<D> {
    /// A worker without handlers yet.
    pub fn new(driver: Arc<D>, options: WorkerOptions) -> Self {
        Self {
            driver,
            options,
            handlers: HashMap::new(),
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

    /// Called once a job has failed for good and was removed from the queue, like a job's
    /// `failed()` method. It runs after the job is recorded in
    /// [`failed_jobs`](WorkerOptions::failed_jobs), if that's set.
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
        let last_restart = worker.restart_signal().await.ok().flatten();
        loop {
            let slot = tokio::select! {
                biased;
                () = &mut shutdown => break,
                slot = slots.clone().acquire_owned() => slot.expect("the semaphore is never closed"),
            };
            while running.try_join_next().is_some() {}
            match worker.restart_signal().await {
                Ok(signal) if signal != last_restart => break,
                Ok(_) => {}
                Err(e) => eprintln!("laravel-queue: reading the restart signal failed: {e}"),
            }
            let popped = tokio::select! {
                biased;
                () = &mut shutdown => break,
                popped = worker.pop() => popped,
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

    /// The time `queue:restart` stores.
    async fn restart_signal(&self) -> Result<Option<php::Value>> {
        match &self.options.cache {
            Some(cache) => cache.get("illuminate:queue:restart").await,
            None => Ok(None),
        }
    }

    /// Pops a job unless the queue is paused, which looks like an empty queue as in
    /// `Worker::getNextJob`. Laravel 13's `Queue::pauseAll` pauses every queue.
    async fn pop(&self) -> Result<Option<Reserved>> {
        let queue = &self.options.queue;
        if let Some(cache) = &self.options.cache {
            let one = format!(
                "illuminate:queue:paused:{}:{queue}",
                self.options.connection
            );
            for key in ["illuminate:queues:paused", &one] {
                if cache.get(key).await?.and_then(|v| v.as_bool()) == Some(true) {
                    return Ok(None);
                }
            }
        }
        self.driver.pop(queue).await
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

        let until_processing = self.unique_until_processing(&job);
        // CallQueuedHandler::uniqueJobLockShouldBeReleased: a retry without a recorded owner
        // leaves the lock alone, since it may belong to a newer dispatch by then.
        if until_processing
            && (job.attempts <= 1 || unique_lock(&job).is_some_and(|(_, owner)| owner.is_some()))
        {
            self.release_unique_lock(&job).await;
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

        let outcome = match result {
            Ok(()) => match self.release_after_success(&job, until_processing).await {
                Ok(()) => self.driver.delete(&reserved).await,
                Err(error @ crate::Error::Invalid(_)) => {
                    let error = format!("the chain of {} can't continue: {error}", job.name());
                    return self
                        .fail(&reserved, job, JobError::Fail(error.into()))
                        .await;
                }
                Err(error) => Err(error),
            },
            Err(JobError::Release(delay)) => self.driver.release(&reserved, delay).await,
            Err(error @ JobError::Fail(_)) => return self.fail(&reserved, job, error).await,
            Err(error) => {
                // Both count, as in Worker::handleJobException.
                let exhausted = limits.will_exceed(job.attempts);
                if self.will_exceed_max_exceptions(&job).await
                    || exhausted
                    || (timed_out && limits.fail_on_timeout)
                {
                    return self.fail(&reserved, job, error).await;
                }
                self.driver
                    .release(&reserved, Duration::from_secs(limits.backoff))
                    .await
            }
        };
        if let Err(e) = outcome {
            eprintln!("laravel-queue: finishing {} failed: {e}", job.name());
        }
    }

    /// `markJobAsFailedIfWillExceedMaxExceptions`: counts the exception under
    /// `job-exceptions:{uuid}` for a day and tells whether the job reached its `maxExceptions`.
    async fn will_exceed_max_exceptions(&self, job: &Job) -> bool {
        let (Some(cache), JobKind::Laravel { payload, .. }) = (&self.options.cache, &job.kind)
        else {
            return false;
        };
        let Some(max_exceptions) = payload.max_exceptions.filter(|_| !payload.uuid.is_empty())
        else {
            return false;
        };
        let key = format!("job-exceptions:{}", payload.uuid);
        let count = async {
            let current = cache.get(&key).await?;
            if current.and_then(|v| v.as_int()).unwrap_or(0) == 0 {
                let day = Duration::from_secs(24 * 60 * 60);
                cache.put(&key, &php::Value::Int(0), day).await?;
            }
            cache.increment(&key).await
        };
        match count.await {
            Ok(count) if count >= i64::from(max_exceptions) => {
                if let Err(e) = cache.forget(&key).await {
                    eprintln!("laravel-queue: clearing {key} failed: {e}");
                }
                true
            }
            Ok(_) => false,
            Err(e) => {
                eprintln!(
                    "laravel-queue: counting the exceptions of {} failed: {e}",
                    job.name()
                );
                false
            }
        }
    }

    async fn release_after_success(&self, job: &Job, until_processing: bool) -> Result<()> {
        if !until_processing {
            self.release_unique_lock(job).await;
        }
        self.continue_chain(job).await
    }

    fn unique_until_processing(&self, job: &Job) -> bool {
        self.options
            .unique_until_processing
            .iter()
            .any(|class| class == job.name())
    }

    /// `CallQueuedHandler::ensureUniqueJobLockIsReleased`: the owner's lock when Laravel recorded
    /// one, any holder's otherwise.
    async fn release_unique_lock(&self, job: &Job) {
        let (Some(cache), Some((key, owner))) = (&self.options.cache, unique_lock(job)) else {
            return;
        };
        if let Err(e) = cache.release_lock(&key, owner.as_deref()).await {
            eprintln!(
                "laravel-queue: releasing the unique lock of {} failed: {e}",
                job.name()
            );
        }
    }

    /// Dispatches the next job of a native job's chain. A chain that can't continue is
    /// [`Error::Invalid`](crate::Error::Invalid).
    async fn continue_chain(&self, job: &Job) -> Result<()> {
        if !matches!(job.kind, JobKind::Native(_)) {
            return Ok(());
        }
        let next = next_in_chain(&job.body, &job.queue).map_err(|e| match e {
            crate::Error::Json(e) => crate::Error::Invalid(e.to_string()),
            e => e,
        })?;
        match next {
            Some((queue, payload)) => self.driver.push_chained(&queue, &payload).await,
            None => Ok(()),
        }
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
            native: false,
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
                limits.native = true;
                limits.retry_until = options
                    .retry_for
                    .map(|d| payload.dispatched_at + d.as_secs() as i64);
            }
            JobKind::Unreadable => {}
        }
        limits
    }

    /// Removes the job for good, records it and tells the failure callback.
    async fn fail(&self, reserved: &Reserved, job: Arc<Job>, error: JobError) {
        if let Err(e) = self.driver.fail(reserved, &error).await {
            eprintln!(
                "laravel-queue: deleting failed job {} failed: {e}",
                job.name()
            );
        }
        #[cfg(feature = "database")]
        if let (Some(table), JobKind::Laravel { payload, .. }) =
            (&self.options.failed_jobs, &job.kind)
        {
            let logged = table
                .log(&payload.uuid, &job.queue, &job.body, &error.to_string())
                .await;
            if let Err(e) = logged {
                eprintln!(
                    "laravel-queue: recording failed job {} failed: {e}",
                    job.name()
                );
            }
        }
        #[cfg(feature = "database")]
        if let Some(table) = &self.options.native_failed_jobs
            && reserved.native
        {
            let id = match &job.kind {
                JobKind::Native(payload) => payload.id.as_str(),
                _ => "",
            };
            let error = error.to_string();
            if let Err(e) = table.record(id, &job.queue, &job.body, &error).await {
                eprintln!(
                    "laravel-queue: keeping failed job {} failed: {e}",
                    job.name()
                );
            }
        }
        // CallQueuedHandler::failed
        if !self.unique_until_processing(&job) {
            self.release_unique_lock(&job).await;
        }
        if let Some(failed) = &self.failed {
            failed(job, error).await;
        }
    }
}

/// The `ShouldBeUnique` lock a job was dispatched with, from its hidden context: the key since
/// Laravel 11 and the owner since Laravel 13. `None` for a job that isn't unique.
fn unique_lock(job: &Job) -> Option<(String, Option<String>)> {
    let JobKind::Laravel { payload, .. } = &job.kind else {
        return None;
    };
    let hidden = payload.log_context.as_ref()?.get("hidden")?;
    let read = |name: &str| {
        let value = php::unserialize(hidden.get(name)?.as_str()?.as_bytes()).ok()?;
        value.as_str().filter(|s| !s.is_empty()).map(String::from)
    };
    Some((
        read("laravel_unique_job_key")?,
        read("laravel_unique_job_lock_owner"),
    ))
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
    /// Native jobs count their `retry_for` like both frameworks: it ends on its last second and
    /// a retry whose backoff would end past it isn't made.
    native: bool,
}

impl Limits {
    /// `markJobAsFailedIfAlreadyExceedsMaxAttempts`: earlier runs used up the tries without
    /// reporting back, say because their worker was killed.
    fn already_exceeded(&self, attempts: u32) -> bool {
        match self.retry_until {
            Some(until) if self.native => until <= unix_now(),
            Some(until) => unix_now() > until,
            None => self.tries != 0 && attempts > self.tries,
        }
    }

    /// `markJobAsFailedIfWillExceedMaxAttempts`: the run that just failed was the last one.
    fn will_exceed(&self, attempts: u32) -> bool {
        match self.retry_until {
            Some(until) if self.native => until <= unix_now() + self.backoff as i64,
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
            native: false,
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
    fn native_retry_for_rules() {
        let limits = |backoff, until| Limits {
            tries: 1,
            backoff,
            timeout: None,
            retry_until: Some(until),
            fail_on_timeout: false,
            native: true,
        };
        let now = unix_now();
        assert!(
            limits(0, now).already_exceeded(1),
            "the window ends on its last second"
        );
        assert!(!limits(0, now + 2).already_exceeded(9));
        assert!(!limits(5, now + 10).will_exceed(9));
        assert!(
            limits(10, now + 10).will_exceed(1),
            "the backoff would end past the window"
        );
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
