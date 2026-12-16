//! Job payloads: Laravel's PHP format and the native format of Laravel's Rust and Go frameworks.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value as Json};

use crate::{Encrypter, Error, Result, php};

/// The `job` every object payload names: Laravel's handler for queued commands.
pub const CALL_QUEUED_HANDLER: &str = "Illuminate\\Queue\\CallQueuedHandler@call";

/// The native payload format this crate reads and writes.
pub const NATIVE_VERSION: u32 = 1;

/// The major version of the Laravel app sharing the queue. It decides the payload keys
/// [`Payload::to_json`] writes and the default Redis key prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LaravelVersion {
    V10 = 10,
    V11 = 11,
    V12 = 12,
    V13 = 13,
}

impl LaravelVersion {
    /// The newest version this crate knows. Its payload is a superset of the older ones, which
    /// Laravel 10 to 12 read fine.
    pub const LATEST: Self = Self::V13;

    /// Reads `"12"` and the forms Composer prints: `"12.x"`, `"v12.3.1"`, `"^12.0"`.
    pub fn parse(s: &str) -> Option<Self> {
        let s = s.trim().trim_start_matches(['v', '^', '~', '>', '=', ' ']);
        match s.split('.').next()?.parse().ok()? {
            10 => Some(Self::V10),
            11 => Some(Self::V11),
            12 => Some(Self::V12),
            13 => Some(Self::V13),
            _ => None,
        }
    }

    /// The Redis key prefix a fresh app of this version uses for `APP_NAME`:
    /// `Str::slug(APP_NAME, '_').'_database_'` in Laravel 10 and 11,
    /// `Str::slug(APP_NAME).'-database-'` from 12. `REDIS_PREFIX` overrides it in the app. An app
    /// upgraded from 11 keeps its old config, so check
    /// `php artisan tinker --execute="echo config('database.redis.options.prefix');"` when in doubt.
    pub fn redis_prefix(self, app_name: &str) -> String {
        let sep = if self <= Self::V11 { '_' } else { '-' };
        let name = if app_name.is_empty() {
            "laravel"
        } else {
            app_name
        };
        format!("{}{sep}database{sep}", slug(name, sep))
    }

    /// The oldest version that writes the keys this payload carries. `None` when it isn't a
    /// Laravel job payload. Laravel 11 only marks its payloads when the app uses the `Context`
    /// facade, so an 11 payload often reads as 10. Both write the same payload and prefix.
    pub fn detect(payload: &str) -> Option<Self> {
        let keys: Map<String, Json> = serde_json::from_str(payload).ok()?;
        keys.get("job")?;
        let has = |names: &[&str]| names.iter().any(|n| keys.contains_key(*n));
        let data_has_batch = keys
            .get("data")
            .and_then(Json::as_object)
            .is_some_and(|d| d.contains_key("batchId"));
        Some(
            if has(&["countCrashesAsExceptions", "deleteWhenMissingModels"]) {
                Self::V13
            } else if has(&["createdAt", "delay"]) || data_has_batch {
                Self::V12
            } else if has(&["illuminate:log:context"]) {
                Self::V11
            } else {
                Self::V10
            },
        )
    }
}

/// `Str::slug` without transliteration: the other separator and whitespace become `sep`, `@`
/// becomes `at`, anything else that isn't a letter or digit is dropped.
fn slug(s: &str, sep: char) -> String {
    let flip = if sep == '-' { '_' } else { '-' };
    let s = s
        .replace(flip, &sep.to_string())
        .replace('@', &format!("{sep}at{sep}"))
        .to_lowercase();
    let mut out = String::new();
    let mut gap = false;
    for c in s.chars() {
        if c == sep || c.is_whitespace() {
            gap = true;
        } else if c.is_alphanumeric() {
            if gap && !out.is_empty() {
                out.push(sep);
            }
            gap = false;
            out.push(c);
        }
    }
    out
}

/// A Laravel queue payload, the JSON `Queue::createPayload` writes for a queued job.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Payload {
    #[serde(default, deserialize_with = "nullable")]
    pub uuid: String,
    #[serde(default, deserialize_with = "nullable")]
    pub display_name: String,
    #[serde(default, deserialize_with = "nullable")]
    pub job: String,
    #[serde(default)]
    pub max_tries: Option<u32>,
    #[serde(default)]
    pub max_exceptions: Option<u32>,
    #[serde(default, deserialize_with = "nullable")]
    pub fail_on_timeout: bool,
    /// Written by Laravel 13.
    #[serde(default, deserialize_with = "nullable")]
    pub count_crashes_as_exceptions: bool,
    /// Seconds before each retry, comma-joined the way Laravel writes it: `"10"` or `"1,5,10"`.
    /// A number or array read from JSON is joined the same way, because Laravel's worker runs
    /// `explode(',', ...)` on it and throws on anything but a string.
    #[serde(default, deserialize_with = "backoff")]
    pub backoff: Option<String>,
    #[serde(default)]
    pub timeout: Option<u64>,
    /// A Unix timestamp after which the job isn't retried. It replaces `max_tries`.
    #[serde(default)]
    pub retry_until: Option<i64>,
    /// Written by Laravel 13.
    #[serde(default, deserialize_with = "nullable")]
    pub delete_when_missing_models: bool,
    #[serde(default)]
    pub data: PayloadData,
    /// Written by Laravel 12+.
    #[serde(default)]
    pub created_at: Option<i64>,
    /// Laravel 11+'s dehydrated `Context`.
    #[serde(default, rename = "illuminate:log:context")]
    pub log_context: Option<Json>,
    /// Horizon's tags. Redis' cjson re-encodes an empty array as `{}` when a job is reserved and
    /// released, which reads back as no tags.
    #[serde(default, deserialize_with = "tags")]
    pub tags: Vec<String>,
    #[serde(default, deserialize_with = "nullable")]
    pub id: String,
    #[serde(default, deserialize_with = "nullable")]
    pub attempts: u32,
    /// The dispatch delay in seconds, written by Laravel 12+. Every Laravel worker falls back to
    /// it as the backoff when the payload has none.
    #[serde(default)]
    pub delay: Option<u64>,
}

/// The `data` of a [`Payload`].
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PayloadData {
    #[serde(default, deserialize_with = "nullable")]
    pub command_name: String,
    /// The serialized command. With `ShouldBeEncrypted` it's encrypted too.
    #[serde(default, deserialize_with = "nullable")]
    pub command: String,
    /// Written by Laravel 12+. The command's own `batchId` property is what Laravel trusts.
    #[serde(default)]
    pub batch_id: Option<String>,
}

fn nullable<'de, D: Deserializer<'de>, T: Default + Deserialize<'de>>(d: D) -> Result<T, D::Error> {
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

fn backoff<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let part = |v: &Json| v.as_str().map_or_else(|| v.to_string(), String::from);
    Ok(match Json::deserialize(d)? {
        Json::Null => None,
        Json::Array(items) => Some(items.iter().map(part).collect::<Vec<_>>().join(",")),
        other => Some(part(&other)),
    })
}

fn tags<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    Ok(match Json::deserialize(d)? {
        Json::Array(items) => items
            .into_iter()
            .filter_map(|t| t.as_str().map(String::from))
            .collect(),
        _ => Vec::new(),
    })
}

fn object_class(command: &php::Value) -> Result<&str> {
    match command {
        php::Value::Object { class, .. } => Ok(class),
        _ => Err(Error::Invalid(
            "a queued command must be a PHP object".into(),
        )),
    }
}

pub(crate) fn unix_now() -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    now.as_secs() as i64
}

impl Payload {
    /// The payload of a command object, like `dispatch(new ProcessPodcast($podcast))`. The
    /// command's class is its display name and the handler Laravel looks up.
    pub fn new(command: &php::Value) -> Result<Self> {
        let class = object_class(command)?;
        // PHP's json_encode refuses invalid UTF-8 too: encrypt commands that carry raw bytes.
        let serialized = String::from_utf8(php::serialize(command)).map_err(|_| {
            Error::Invalid("the serialized command is not UTF-8, which JSON can't carry".into())
        })?;
        Ok(Self::with_command(class, serialized))
    }

    /// The payload of a `ShouldBeEncrypted` command: `encrypt(serialize($command))`.
    pub fn encrypted(command: &php::Value, encrypter: &Encrypter) -> Result<Self> {
        let class = object_class(command)?;
        let serialized = php::Value::String(php::serialize(command));
        Ok(Self::with_command(class, encrypter.encrypt(&serialized)))
    }

    fn with_command(class: &str, command: String) -> Self {
        Self {
            uuid: uuid::Uuid::new_v4().to_string(),
            display_name: class.into(),
            job: CALL_QUEUED_HANDLER.into(),
            data: PayloadData {
                command_name: class.into(),
                command,
                batch_id: None,
            },
            created_at: Some(unix_now()),
            id: uuid::Uuid::new_v4().simple().to_string(),
            ..Self::default()
        }
    }

    /// The command, the way `CallQueuedHandler::getCommand` reads it: unserialized when it
    /// starts with `O:`, decrypted first otherwise.
    pub fn command(&self, encrypter: Option<&Encrypter>) -> Result<php::Value> {
        let command = &self.data.command;
        if command.starts_with("O:") {
            return Ok(php::unserialize(command.as_bytes())?);
        }
        let encrypter =
            encrypter.ok_or_else(|| Error::Invalid("unable to extract job payload".into()))?;
        match encrypter.decrypt(command)? {
            php::Value::String(serialized) => Ok(php::unserialize(&serialized)?),
            _ => Err(Error::Invalid(
                "the encrypted command is not a serialized string".into(),
            )),
        }
    }

    /// Seconds to wait before retrying after the `attempts`-th run, like Laravel's
    /// `Worker::calculateBackoff`: the payload's backoff, else its dispatch delay, else
    /// `default` (`queue:work --backoff`).
    pub fn backoff_seconds(&self, attempts: u32, default: &str) -> u64 {
        let delay = self.delay.map(|d| d.to_string());
        backoff_seconds(
            self.backoff
                .as_deref()
                .or(delay.as_deref())
                .unwrap_or(default),
            attempts,
        )
    }

    /// The JSON of this payload with the keys, in the order, that `version` writes them.
    pub fn to_json(&self, version: LaravelVersion) -> Result<String> {
        let v = version;
        let mut data = vec![
            ("commandName", json(&self.data.command_name)?),
            ("command", json(&self.data.command)?),
        ];
        if v >= LaravelVersion::V12 {
            data.push(("batchId", json(&self.data.batch_id)?));
        }

        let mut out = vec![
            ("uuid", json(&self.uuid)?),
            ("displayName", json(&self.display_name)?),
            ("job", json(&self.job)?),
            ("maxTries", json(&self.max_tries)?),
            ("maxExceptions", json(&self.max_exceptions)?),
            ("failOnTimeout", json(&self.fail_on_timeout)?),
        ];
        if v >= LaravelVersion::V13 {
            out.push((
                "countCrashesAsExceptions",
                json(&self.count_crashes_as_exceptions)?,
            ));
        }
        out.push(("backoff", json(&self.backoff)?));
        out.push(("timeout", json(&self.timeout)?));
        out.push(("retryUntil", json(&self.retry_until)?));
        if v >= LaravelVersion::V13 {
            out.push((
                "deleteWhenMissingModels",
                json(&self.delete_when_missing_models)?,
            ));
        }
        out.push(("data", object(data)));
        if let Some(created_at) = self.created_at.filter(|_| v >= LaravelVersion::V12) {
            out.push(("createdAt", json(&created_at)?));
        }
        if let Some(context) = self
            .log_context
            .as_ref()
            .filter(|_| v >= LaravelVersion::V11)
        {
            out.push(("illuminate:log:context", json(context)?));
        }
        // Not Laravel's own: Horizon adds tags and laravel-queue-go always wrote them.
        out.push(("tags", json(&self.tags)?));
        out.push(("id", json(&self.id)?));
        out.push(("attempts", json(&self.attempts)?));
        if v >= LaravelVersion::V12 {
            out.push(("delay", json(&self.delay)?));
        }
        Ok(object(out))
    }
}

fn json(value: &impl Serialize) -> Result<String> {
    Ok(serde_json::to_string(value)?)
}

fn object(fields: Vec<(&str, String)>) -> String {
    let fields: Vec<String> = fields
        .into_iter()
        .map(|(k, v)| format!("\"{k}\":{v}"))
        .collect();
    format!("{{{}}}", fields.join(","))
}

/// The `attempts`-th entry of a comma-joined backoff (1-based) or the last one when there are
/// fewer. Each entry is cast like PHP's `(int)`, so anything unparsable counts as 0.
pub fn backoff_seconds(backoff: &str, attempts: u32) -> u64 {
    let parts: Vec<&str> = backoff.split(',').collect();
    let part = parts
        .get(attempts.saturating_sub(1) as usize)
        .or(parts.last())
        .copied()
        .unwrap_or("");
    part.trim().parse::<f64>().map_or(0, |s| s.max(0.0) as u64)
}

/// A job as Laravel's Rust and Go frameworks queue it (payload format 1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NativePayload {
    pub version: u32,
    pub id: String,
    /// The name the job is registered under.
    pub job: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// The job's fields.
    pub data: Json,
    /// Log context the dispatcher carried, restored on each run.
    #[serde(
        default,
        deserialize_with = "nullable",
        skip_serializing_if = "Map::is_empty"
    )]
    pub context: Map<String, Json>,
    #[serde(
        default,
        deserialize_with = "nullable",
        skip_serializing_if = "Map::is_empty"
    )]
    pub hidden_context: Map<String, Json>,
    /// Unix seconds.
    pub dispatched_at: i64,
}

impl NativePayload {
    /// A payload for the job registered as `job`, with `data` as its fields.
    pub fn new(job: &str, data: &impl Serialize) -> Result<Self> {
        Ok(Self {
            version: NATIVE_VERSION,
            id: uuid::Uuid::now_v7().to_string(),
            job: job.into(),
            display_name: None,
            data: serde_json::to_value(data)?,
            context: Map::new(),
            hidden_context: Map::new(),
            dispatched_at: unix_now(),
        })
    }
}

/// The queue and payload of the next job in a native job's chain, if there is one. Laravel Go
/// nests each step as `{"job":{...}}` and Laravel Rust stores it flat. The rest of the chain is
/// copied as stored, so the framework that wrote it can still read it.
pub(crate) fn next_in_chain(body: &str, queue: &str) -> Result<Option<(String, String)>> {
    let stored: Map<String, Json> = serde_json::from_str(body)?;
    let Some(Json::Object(mut chain)) = stored.get("chain").cloned() else {
        return Ok(None);
    };
    let mut jobs = match chain.remove("jobs") {
        Some(Json::Array(jobs)) if !jobs.is_empty() => jobs,
        _ => return Ok(None),
    };
    let first = jobs.remove(0);
    if first.get("batch").is_some() {
        return Err(Error::Invalid("batches in chains aren't supported".into()));
    }
    let link = match first.get("job") {
        Some(nested @ Json::Object(_)) => nested.clone(),
        _ => first,
    };
    let (Some(Json::String(_)), Some(Json::String(_))) = (link.get("id"), link.get("job")) else {
        return Err(Error::Invalid("a chained job has no id or name".into()));
    };

    let mut next = Map::new();
    next.insert("version".into(), NATIVE_VERSION.into());
    for key in ["id", "job", "data", "debounce_id"] {
        if let Some(value) = link.get(key) {
            next.insert(key.into(), value.clone());
        }
    }
    next.entry("data").or_insert(Json::Null);
    next.insert("dispatched_at".into(), unix_now().into());
    for key in ["context", "hidden_context", "group"] {
        if let Some(value) = stored.get(key) {
            next.insert(key.into(), value.clone());
        }
    }
    let next_queue = chain
        .get("queue")
        .and_then(Json::as_str)
        .unwrap_or(queue)
        .to_owned();
    chain.insert("jobs".into(), Json::Array(jobs));
    next.insert("chain".into(), Json::Object(chain));
    Ok(Some((next_queue, serde_json::to_string(&next)?)))
}

/// `Queueable`'s properties in declaration order, the order `serialize()` writes them in.
const QUEUEABLE: [&str; 13] = [
    "connection",
    "queue",
    "messageGroup",
    "deduplicator",
    "debounceOwner",
    "uniqueLockOwner",
    "delay",
    "afterCommit",
    "middleware",
    "chained",
    "chainConnection",
    "chainQueue",
    "chainCatchCallbacks",
];

/// The queue, payload and delay of the next job in a Laravel job's chain, if there is one, like
/// `Queueable::dispatchNextJobInChain`. The payload is in the format of the Laravel version that
/// wrote `body`. A chain that can't continue here is [`Error::Invalid`].
pub(crate) fn next_in_php_chain(
    body: &str,
    payload: &Payload,
    command: &php::Value,
    encrypter: Option<&Encrypter>,
    connection: &str,
) -> Result<Option<(String, String, std::time::Duration)>> {
    use php::Value;
    let Some(Value::Array(chained)) = command.get("chained") else {
        return Ok(None);
    };
    let Some(((_, first), rest)) = chained.split_first() else {
        return Ok(None);
    };
    let invalid = |m: &str| Error::Invalid(m.into());
    let mut next = match first {
        Value::String(s) => php::unserialize(s).ok(),
        _ => None,
    }
    .filter(|v| matches!(v, Value::Object { .. }))
    .ok_or_else(|| invalid("the next job is not a serialized command"))?;

    let carried = |name| command.get(name).cloned().unwrap_or(Value::Null);
    // Copying values between two serialize() slot tables would leave r: and R: pointing elsewhere.
    if has_refs(&next) || has_refs(&carried("chainCatchCallbacks")) {
        return Err(invalid("chained jobs with PHP references aren't supported"));
    }
    let or_chain = |own: Option<&Value>, chain| match own {
        Some(v) if truthy(v) => v.clone(),
        _ => carried(chain),
    };
    let next_connection = or_chain(next.get("connection"), "chainConnection");
    let next_queue = or_chain(next.get("queue"), "chainQueue");
    for (name, value) in [
        ("chained", Value::list(rest.iter().map(|(_, v)| v.clone()))),
        ("connection", next_connection.clone()),
        ("queue", next_queue.clone()),
        ("chainConnection", carried("chainConnection")),
        ("chainQueue", carried("chainQueue")),
        ("chainCatchCallbacks", carried("chainCatchCallbacks")),
    ] {
        set_queueable(&mut next, name, value);
    }
    if let Some(other) = next_connection
        .as_str()
        .filter(|c| !c.is_empty() && *c != connection)
    {
        return Err(Error::Invalid(format!(
            "it continues on connection {other} and this worker pushes to {connection}"
        )));
    }

    let encrypted = !payload.data.command.starts_with("O:")
        || next.get("shouldBeEncrypted") == Some(&Value::Bool(true));
    let mut out = match encrypter.filter(|_| encrypted) {
        Some(encrypter) => Payload::encrypted(&next, encrypter)?,
        None => Payload::new(&next)?,
    };
    let int = |name| next.get(name).and_then(Value::as_int);
    let flag = |name| next.get(name) == Some(&Value::Bool(true));
    out.max_tries = int("tries").and_then(|n| n.try_into().ok());
    out.max_exceptions = int("maxExceptions").and_then(|n| n.try_into().ok());
    out.timeout = int("timeout").and_then(|n| n.try_into().ok());
    out.retry_until = int("retryUntil");
    out.backoff = next.get("backoff").and_then(php_backoff);
    out.fail_on_timeout = flag("failOnTimeout");
    out.count_crashes_as_exceptions = flag("countCrashesAsExceptions");
    out.delete_when_missing_models = flag("deleteWhenMissingModels");
    out.data.batch_id = next
        .get("batchId")
        .and_then(Value::as_str)
        .map(String::from);
    out.log_context = payload.log_context.clone();
    out.delay = match next.get("delay") {
        None | Some(Value::Null) => None,
        Some(Value::Int(n)) => Some((*n).max(0) as u64),
        Some(_) => return Err(invalid("a delay other than seconds isn't supported")),
    };

    let version = LaravelVersion::detect(body).unwrap_or(LaravelVersion::LATEST);
    let queue = next_queue
        .as_str()
        .filter(|q| !q.is_empty())
        .unwrap_or("default");
    let delay = std::time::Duration::from_secs(out.delay.unwrap_or(0));
    Ok(Some((queue.into(), out.to_json(version)?, delay)))
}

/// Sets a `Queueable` property where PHP would serialize it. Like `SerializesModels`, a property
/// left at its default is not written.
fn set_queueable(object: &mut php::Value, name: &str, value: php::Value) {
    let php::Value::Object { properties, .. } = object else {
        return;
    };
    let at = properties
        .iter()
        .position(|(k, _)| k.visibility().1 == name.as_bytes());
    let default = matches!(&value, php::Value::Null)
        || (name == "chained" && value == php::Value::Array(Vec::new()));
    match (at, default) {
        (Some(i), true) => {
            properties.remove(i);
        }
        (Some(i), false) => properties[i].1 = value,
        (None, true) => {}
        (None, false) => {
            let later = &QUEUEABLE[QUEUEABLE.iter().position(|n| *n == name).unwrap_or(0) + 1..];
            let i = properties
                .iter()
                .position(|(k, _)| later.iter().any(|n| k.visibility().1 == n.as_bytes()))
                .unwrap_or(properties.len());
            properties.insert(i, (name.into(), value));
        }
    }
}

/// PHP's truthiness for the values `?:` sees here.
fn truthy(v: &php::Value) -> bool {
    !matches!(
        v,
        php::Value::Null | php::Value::Bool(false) | php::Value::Int(0)
    ) && !matches!(v, php::Value::String(s) if s.is_empty() || s == b"0")
}

fn has_refs(v: &php::Value) -> bool {
    match v {
        php::Value::Ref(_) | php::Value::ObjectRef(_) => true,
        php::Value::Array(items)
        | php::Value::Object {
            properties: items, ..
        } => items.iter().any(|(_, v)| has_refs(v)),
        _ => false,
    }
}

/// A `backoff` property as `getJobBackoff` writes it: `Collection::wrap($backoff)->implode(',')`.
fn php_backoff(v: &php::Value) -> Option<String> {
    let part = |v: &php::Value| match v {
        php::Value::Int(n) => Some(n.to_string()),
        php::Value::Float(f) => Some(f.to_string()),
        _ => v.as_str().map(String::from),
    };
    match v {
        php::Value::Null => None,
        php::Value::Array(items) => Some(
            items
                .iter()
                .filter_map(|(_, v)| part(v))
                .collect::<Vec<_>>()
                .join(","),
        ),
        v => part(v),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload() -> Payload {
        Payload {
            uuid: "u".into(),
            display_name: "App\\Jobs\\Ping".into(),
            job: CALL_QUEUED_HANDLER.into(),
            data: PayloadData {
                command_name: "App\\Jobs\\Ping".into(),
                command: "O:0".into(),
                batch_id: None,
            },
            created_at: Some(1),
            id: "i".into(),
            delay: Some(5),
            backoff: Some("1,5".into()),
            ..Payload::default()
        }
    }

    #[test]
    fn next_in_chain_reads_both_shapes() {
        let go = r#"{"version":1,"id":"a","job":"first","data":{},"dispatched_at":1,"context":{"user":7},"group":"g","batch":"b","chain":{"jobs":[{"job":{"id":"n","job":"second","data":{"x":1}}},{"job":{"id":"m","job":"third","data":null}}],"queue":"chains","catch":[{"id":"c","job":"catch","data":null}]}}"#;
        let (queue, next) = next_in_chain(go, "default").unwrap().unwrap();
        assert_eq!(queue, "chains");
        let next: Json = serde_json::from_str(&next).unwrap();
        assert_eq!(next["id"], "n");
        assert_eq!(next["job"], "second");
        assert_eq!(next["data"], serde_json::json!({"x": 1}));
        assert_eq!(next["context"], serde_json::json!({"user": 7}));
        assert_eq!(next["group"], "g");
        assert!(next.get("batch").is_none());
        assert_eq!(
            next["chain"],
            serde_json::json!({"jobs":[{"job":{"id":"m","job":"third","data":null}}],"queue":"chains","catch":[{"id":"c","job":"catch","data":null}]})
        );

        let rust = r#"{"version":1,"id":"a","job":"first","data":{},"dispatched_at":1,"chain":{"jobs":[{"id":"n","job":"second","data":{"x":1},"debounce_id":"d"},{"id":"m","job":"third","data":null}]}}"#;
        let (queue, next) = next_in_chain(rust, "default").unwrap().unwrap();
        assert_eq!(queue, "default");
        let next: Json = serde_json::from_str(&next).unwrap();
        assert_eq!(next["job"], "second");
        assert_eq!(next["debounce_id"], "d");
        assert_eq!(
            next["chain"],
            serde_json::json!({"jobs":[{"id":"m","job":"third","data":null}]})
        );
    }

    #[test]
    fn next_in_chain_ends_or_refuses() {
        assert!(next_in_chain(r#"{"id":"a"}"#, "q").unwrap().is_none());
        assert!(
            next_in_chain(r#"{"chain":{"jobs":[],"queue":"x"}}"#, "q")
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            next_in_chain(r#"{"chain":{"jobs":[{"batch":{"id":"b"}}]}}"#, "q"),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            next_in_chain(r#"{"chain":{"jobs":[{"job":{"data":null}}]}}"#, "q"),
            Err(Error::Invalid(_))
        ));
    }

    #[test]
    fn next_in_php_chain_matches_laravel() {
        let fixture: Map<String, Json> =
            serde_json::from_str(include_str!("../tests/fixtures/laravel13_chain.json")).unwrap();
        let step = |name: &str| {
            let body = fixture[name].as_str().unwrap();
            let payload: Payload = serde_json::from_str(body).unwrap();
            let command = payload.command(None).unwrap();
            next_in_php_chain(body, &payload, &command, None, "redis").unwrap()
        };
        for (from, to, delay) in [("first", "second", 0), ("second", "third", 1)] {
            let (queue, json, wait) = step(from).unwrap();
            assert_eq!((queue.as_str(), wait.as_secs()), ("x", delay));
            let got: Json = serde_json::from_str(&json).unwrap();
            let want: Json = serde_json::from_str(fixture[to].as_str().unwrap()).unwrap();
            for key in ["displayName", "maxTries", "backoff", "delay", "timeout"] {
                assert_eq!(got[key], want[key], "{from} -> {to}: {key}");
            }
            // PHP signs the catch closure again when it serializes it, so only that part differs.
            let command = |v: &Json| {
                let c = v["data"]["command"].as_str().unwrap().to_owned();
                c[..c.find("O:46:").unwrap()].to_owned()
            };
            assert_eq!(command(&got), command(&want));
        }
        assert!(step("third").is_none());
    }

    #[test]
    fn next_in_php_chain_refuses_what_it_cant_continue() {
        let chain = |next: &str, connection: &str| {
            let command = php::Value::object(
                "App\\Jobs\\A",
                [
                    ("chained", php::Value::list([next.into()])),
                    ("chainConnection", connection.into()),
                ],
            );
            let payload = Payload::new(&command).unwrap();
            let body = payload.to_json(LaravelVersion::V13).unwrap();
            next_in_php_chain(&body, &payload, &command, None, "redis")
        };
        let b = r#"O:10:"App\Jobs\B":0:{}"#;
        assert!(chain(b, "redis").unwrap().is_some());
        assert!(matches!(chain("nope", "redis"), Err(Error::Invalid(_))));
        assert!(matches!(chain(b, "sqs"), Err(Error::Invalid(m)) if m.contains("sqs")));
        let c = r#"O:10:"App\Jobs\C":1:{s:10:"connection";s:3:"sqs";}"#;
        assert!(chain(c, "redis").is_err());
        let d = r#"O:10:"App\Jobs\D":1:{s:5:"delay";O:8:"DateTime":0:{}}"#;
        assert!(chain(d, "redis").is_err());
    }

    #[test]
    fn next_in_php_chain_stays_encrypted() {
        let e = Encrypter::new(&[3; 32], "aes-256-cbc").unwrap();
        let command = php::Value::object(
            "App\\Jobs\\A",
            [(
                "chained",
                php::Value::list([r#"O:10:"App\Jobs\B":0:{}"#.into()]),
            )],
        );
        let payload = Payload::encrypted(&command, &e).unwrap();
        let body = payload.to_json(LaravelVersion::V10).unwrap();
        let (queue, json, _) = next_in_php_chain(&body, &payload, &command, Some(&e), "redis")
            .unwrap()
            .unwrap();
        assert_eq!(queue, "default");
        let next: Payload = serde_json::from_str(&json).unwrap();
        assert_eq!(LaravelVersion::detect(&json), Some(LaravelVersion::V10));
        assert!(!next.data.command.starts_with("O:"));
        assert_eq!(
            next.command(Some(&e)).unwrap().class(),
            Some("App\\Jobs\\B")
        );
    }

    #[test]
    fn key_order_per_version() {
        let p = payload();
        assert_eq!(
            p.to_json(LaravelVersion::V10).unwrap(),
            r#"{"uuid":"u","displayName":"App\\Jobs\\Ping","job":"Illuminate\\Queue\\CallQueuedHandler@call","maxTries":null,"maxExceptions":null,"failOnTimeout":false,"backoff":"1,5","timeout":null,"retryUntil":null,"data":{"commandName":"App\\Jobs\\Ping","command":"O:0"},"tags":[],"id":"i","attempts":0}"#
        );
        assert_eq!(
            p.to_json(LaravelVersion::V13).unwrap(),
            r#"{"uuid":"u","displayName":"App\\Jobs\\Ping","job":"Illuminate\\Queue\\CallQueuedHandler@call","maxTries":null,"maxExceptions":null,"failOnTimeout":false,"countCrashesAsExceptions":false,"backoff":"1,5","timeout":null,"retryUntil":null,"deleteWhenMissingModels":false,"data":{"commandName":"App\\Jobs\\Ping","command":"O:0","batchId":null},"createdAt":1,"tags":[],"id":"i","attempts":0,"delay":5}"#
        );
        for v in [
            LaravelVersion::V10,
            LaravelVersion::V12,
            LaravelVersion::V13,
        ] {
            assert_eq!(LaravelVersion::detect(&p.to_json(v).unwrap()), Some(v));
            let back: Payload = serde_json::from_str(&p.to_json(v).unwrap()).unwrap();
            assert_eq!(back.backoff.as_deref(), Some("1,5"));
        }
        assert_eq!(LaravelVersion::detect(r#"{"uuid":"x"}"#), None);
        assert_eq!(
            LaravelVersion::detect(r#"{"job":"x","illuminate:log:context":{}}"#),
            Some(LaravelVersion::V11)
        );
    }

    #[test]
    fn reads_every_backoff_shape_and_cjson_tags() {
        let read = |json: &str| serde_json::from_str::<Payload>(json).unwrap();
        assert_eq!(
            read(r#"{"backoff":[1,5,10]}"#).backoff.as_deref(),
            Some("1,5,10")
        );
        assert_eq!(read(r#"{"backoff":10}"#).backoff.as_deref(), Some("10"));
        assert_eq!(read(r#"{"backoff":null,"tags":{}}"#).backoff, None);
        assert_eq!(read(r#"{"tags":["a"],"displayName":null}"#).tags, ["a"]);
    }

    #[test]
    fn backoff_follows_calculate_backoff() {
        assert_eq!(backoff_seconds("1,5,10", 1), 1);
        assert_eq!(backoff_seconds("1,5,10", 3), 10);
        assert_eq!(backoff_seconds("1,5,10", 9), 10);
        assert_eq!(backoff_seconds("x", 1), 0);
        let mut p = payload();
        assert_eq!(p.backoff_seconds(2, "0"), 5);
        p.backoff = None;
        assert_eq!(p.backoff_seconds(2, "0"), 5, "falls back to delay");
        p.delay = None;
        assert_eq!(p.backoff_seconds(2, "3"), 3, "falls back to the worker's");
    }

    #[test]
    fn versions_and_prefixes() {
        assert_eq!(LaravelVersion::parse("v12.3.1"), Some(LaravelVersion::V12));
        assert_eq!(LaravelVersion::parse("^11.0"), Some(LaravelVersion::V11));
        assert_eq!(LaravelVersion::parse("9"), None);
        assert_eq!(LaravelVersion::V13.redis_prefix(""), "laravel-database-");
        assert_eq!(
            LaravelVersion::V10.redis_prefix("My App"),
            "my_app_database_"
        );
        assert_eq!(
            LaravelVersion::V12.redis_prefix("My_App"),
            "my-app-database-"
        );
        assert_eq!(
            LaravelVersion::V12.redis_prefix("Foo.Bar@Baz"),
            "foobar-at-baz-database-"
        );
    }

    #[test]
    fn commands_plain_and_encrypted() {
        let cmd = php::Value::object("App\\Jobs\\Ping", [("n", php::Value::Int(1))]);
        let p = Payload::new(&cmd).unwrap();
        assert_eq!(p.command(None).unwrap(), cmd);
        let e = Encrypter::new(&[3; 32], "aes-256-cbc").unwrap();
        let p = Payload::encrypted(&cmd, &e).unwrap();
        assert_eq!(p.display_name, "App\\Jobs\\Ping");
        assert!(p.command(None).is_err());
        assert_eq!(p.command(Some(&e)).unwrap(), cmd);
        assert!(Payload::new(&php::Value::Int(1)).is_err());
    }
}
