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
use crate::{Encrypter, Result, php};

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
        }
    }
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type Run = BoxFuture<Result<(), JobError>>;
type Handler = Arc<dyn Fn(Arc<Job>) -> Run + Send + Sync>;
type FailedHandler = Arc<dyn Fn(Arc<Job>, JobError) -> BoxFuture<()> + Send + Sync>;
type Middleware = Arc<dyn Fn(Arc<Job>, Next) -> Run + Send + Sync>;
type Listener = Arc<dyn Fn(&Event) + Send + Sync>;

/// The rest of a middleware chain: the next middleware, then the handler.
pub struct Next(Box<dyn FnOnce(Arc<Job>) -> Run + Send>);

impl Next {
    /// Runs the rest of the chain.
    pub async fn run(self, job: Arc<Job>) -> Result<(), JobError> {
        (self.0)(job).await
    }
}

/// What happened in a [`Worker`], for [`Worker::on_event`].
#[derive(Debug)]
pub enum Event<'a> {
    /// The job is about to run.
    JobProcessing(&'a Job),
    /// The job ran and was deleted, after this long.
    JobProcessed(&'a Job, Duration),
    /// A run returned [`JobError::Failed`], timed out or panicked.
    JobExceptionOccurred(&'a Job, &'a JobError),
    /// The failed run was put back to be retried after its backoff.
    JobReleasedAfterError(&'a Job, &'a JobError),
    /// The job failed for good and was removed from the queue.
    JobFailed(&'a Job, &'a JobError),
    /// The worker stopped and its running jobs have finished.
    WorkerStopping,
}

/// How often a running job's reservation is renewed, as Laravel's Rust framework does.
const HEARTBEAT: Duration = Duration::from_secs(15);

/// Runs jobs by name with handlers and retries them the way Laravel's worker does. Jobs that run
/// out of tries, have no handler or can't be read are failed.
pub struct Worker<D> {
    driver: Arc<D>,
    options: WorkerOptions,
    handlers: HashMap<String, (Option<JobOptions>, Handler)>,
    failed: Option<FailedHandler>,
    middleware: Vec<Middleware>,
    listeners: Vec<Listener>,
}

impl<D: Driver> Worker<D> {
    /// A worker without handlers yet.
    pub fn new(driver: Arc<D>, options: WorkerOptions) -> Self {
        Self {
            driver,
            options,
            handlers: HashMap::new(),
            failed: None,
            middleware: Vec::new(),
            listeners: Vec::new(),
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
    /// `failed()` method and the `failed_jobs` table together.
    pub fn on_failed<F, Fut>(&mut self, callback: F) -> &mut Self
    where
        F: Fn(Arc<Job>, JobError) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.failed = Some(Arc::new(move |job, error| Box::pin(callback(job, error))));
        self
    }

    /// Runs `middleware` around every handler, like a job's `middleware()`. It calls
    /// [`Next::run`] to go on, or returns without doing so to skip the job. The first one added
    /// runs outermost. [`middleware`](crate::middleware) has Laravel's common ones.
    pub fn middleware<F, Fut>(&mut self, middleware: F) -> &mut Self
    where
        F: Fn(Arc<Job>, Next) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), JobError>> + Send + 'static,
    {
        self.middleware
            .push(Arc::new(move |job, next| Box::pin(middleware(job, next))));
        self
    }

    /// Calls `listener` with each [`Event`], like Laravel's queue events. It runs on the worker's
    /// task, so keep it quick.
    pub fn on_event(&mut self, listener: impl Fn(&Event) + Send + Sync + 'static) -> &mut Self {
        self.listeners.push(Arc::new(listener));
        self
    }

    fn fire(&self, event: Event) {
        for listener in &self.listeners {
            listener(&event);
        }
    }

    /// The handler wrapped in the middleware.
    fn through(&self, job: Arc<Job>, handler: Handler) -> Run {
        let mut next = Next(Box::new(move |job| handler(job)));
        for middleware in self.middleware.iter().rev() {
            let (middleware, inner) = (middleware.clone(), next);
            next = Next(Box::new(move |job| middleware(job, inner)));
        }
        (next.0)(job)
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
        worker.fire(Event::WorkerStopping);
    }

    async fn process(&self, reserved: Reserved) {
        let start = std::time::Instant::now();
        let job = match self.read(&reserved) {
            (job, None) => Arc::new(job),
            (job, Some(error)) => {
                return self
                    .fail(&reserved, Arc::new(job), JobError::Fail(error))
                    .await;
            }
        };
        self.fire(Event::JobProcessing(&job));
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

        let mut task = tokio::spawn(self.through(job.clone(), handler));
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

        if let Err(error @ JobError::Failed(_)) = &result {
            self.fire(Event::JobExceptionOccurred(&job, error));
        }
        let outcome = match result {
            Ok(()) => match self.continue_chain(&job).await {
                Ok(()) => {
                    let deleted = self.driver.delete(&reserved).await;
                    self.fire(Event::JobProcessed(&job, start.elapsed()));
                    deleted
                }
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
            Err(error)
                if (timed_out && limits.fail_on_timeout) || limits.will_exceed(job.attempts) =>
            {
                return self.fail(&reserved, job, error).await;
            }
            Err(error) => {
                let released = self
                    .driver
                    .release(&reserved, Duration::from_secs(limits.backoff))
                    .await;
                self.fire(Event::JobReleasedAfterError(&job, &error));
                released
            }
        };
        if let Err(e) = outcome {
            eprintln!("laravel-queue: finishing {} failed: {e}", job.name());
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

    /// Removes the job for good and tells the failure callback.
    async fn fail(&self, reserved: &Reserved, job: Arc<Job>, error: JobError) {
        if let Err(e) = self.driver.delete(reserved).await {
            eprintln!(
                "laravel-queue: deleting failed job {} failed: {e}",
                job.name()
            );
        }
        self.fire(Event::JobFailed(&job, &error));
        if let Some(failed) = &self.failed {
            failed(job, error).await;
        }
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
