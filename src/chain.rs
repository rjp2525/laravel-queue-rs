//! Native chains and the batches in them, as Laravel Go and Laravel Rust store them.

use serde::Deserialize;
use serde_json::{Map, Value as Json};

use crate::payload::{NATIVE_VERSION, nullable, unix_now};
use crate::{Error, Result};

/// A batch as Laravel Go and Laravel Rust keep it in `job_batches`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeBatch {
    pub id: String,
    pub name: Option<String>,
    pub total_jobs: i64,
    pub pending_jobs: i64,
    pub failed_jobs: i64,
    pub cancelled: bool,
    pub finished: bool,
}

/// A call of a batch's `then`, `catch` or `finally` callback, or of a chain's `catch` callback.
#[derive(Debug, Clone)]
pub struct Call {
    /// The callback's job name in Laravel Go or its callback name in Laravel Rust.
    pub name: String,
    /// `then`, `catch` or `finally`.
    pub method: &'static str,
    pub data: Json,
    /// `None` for a chain's `catch` callback.
    pub batch: Option<NativeBatch>,
    /// The failure a `catch` callback is called for.
    pub error: Option<String>,
}

/// The rest of a chain or a batch's job as stored, so the fields this crate doesn't read
/// survive.
pub(crate) type Chain = Map<String, Json>;

/// What the worker reads of a native payload to continue its chain and its batch.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct Stored {
    #[cfg_attr(not(feature = "database"), allow(dead_code))]
    #[serde(default, deserialize_with = "nullable")]
    pub id: String,
    /// The queue the job ran on, where its chain goes on unless the chain names one.
    #[serde(skip)]
    pub queue: String,
    #[serde(default, deserialize_with = "nullable")]
    pub chain: Chain,
    #[serde(default, deserialize_with = "nullable")]
    pub batch: String,
    context: Option<Json>,
    hidden_context: Option<Json>,
    #[serde(default, deserialize_with = "nullable")]
    group: String,
}

impl Stored {
    pub(crate) fn read(body: &str, queue: &str) -> Result<Self> {
        let mut stored: Self = serde_json::from_str(body).map_err(invalid)?;
        stored.queue = queue.into();
        Ok(stored)
    }

    /// The payload of `link`, the first job of a chain whose rest is `rest`, as a member of
    /// `batch` when it isn't empty. The chain is copied as stored, so the framework that wrote it
    /// can still read it.
    pub(crate) fn payload(&self, link: &Link, rest: Chain, batch: &str) -> Result<String> {
        let mut next = Map::new();
        next.insert("version".into(), NATIVE_VERSION.into());
        next.insert("id".into(), link.id.clone().into());
        next.insert("job".into(), link.job.clone().into());
        next.insert("data".into(), link.data.clone());
        next.insert("dispatched_at".into(), unix_now().into());
        if let Some(debounce_id) = &link.debounce_id {
            next.insert("debounce_id".into(), debounce_id.clone().into());
        }
        for (key, value) in [
            ("context", &self.context),
            ("hidden_context", &self.hidden_context),
        ] {
            if let Some(value) = value {
                next.insert(key.into(), value.clone());
            }
        }
        let group = match text(&rest, "group") {
            "" => self.group.as_str(),
            group => group,
        };
        if !group.is_empty() {
            next.insert("group".into(), group.into());
        }
        next.insert("chain".into(), Json::Object(rest));
        if !batch.is_empty() {
            next.insert("batch".into(), batch.into());
        }
        Ok(serde_json::to_string(&next)?)
    }
}

/// A step of a chain: a job, or a batch when `batch` holds its spec.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct Link {
    #[serde(default, deserialize_with = "nullable")]
    pub id: String,
    #[serde(default, deserialize_with = "nullable")]
    pub job: String,
    #[serde(default)]
    pub data: Json,
    pub debounce_id: Option<String>,
    #[serde(skip)]
    pub batch: Option<Json>,
}

impl Link {
    /// Reads a step in either framework's shape. Laravel Go nests the job as `{"job":{...}}` and
    /// Laravel Rust stores it flat. Both store a batch as `{"batch":{"id":...}}`.
    fn parse(raw: &Json) -> Result<Self> {
        if let Some(batch) = raw.get("batch").filter(|b| !b.is_null()) {
            let id = batch.get("id").and_then(Json::as_str).unwrap_or("");
            if id.is_empty() {
                return Err(Error::Invalid("a chained batch has no id".into()));
            }
            return Ok(Self {
                id: id.into(),
                batch: Some(batch.clone()),
                ..Self::default()
            });
        }
        let raw = raw.get("job").filter(|j| j.is_object()).unwrap_or(raw);
        let link: Self = serde_json::from_value(raw.clone()).map_err(invalid)?;
        if link.id.is_empty() || link.job.is_empty() {
            return Err(Error::Invalid("a chained job has no id or name".into()));
        }
        Ok(link)
    }
}

/// The string field `key` of `c`, or `""` when it's missing or not a string.
pub(crate) fn text<'a>(c: &'a Chain, key: &str) -> &'a str {
    c.get(key).and_then(Json::as_str).unwrap_or("")
}

pub(crate) fn links(c: &Chain) -> Result<&[Json]> {
    match c.get("jobs") {
        None | Some(Json::Null) => Ok(&[]),
        Some(Json::Array(links)) => Ok(links),
        Some(_) => Err(Error::Invalid("a chain's jobs aren't a list".into())),
    }
}

/// The first step of `c` and the rest of the chain, or `None` when no steps are left.
pub(crate) fn first(c: &Chain) -> Result<Option<(Link, Chain)>> {
    let Some((head, tail)) = links(c)?.split_first() else {
        return Ok(None);
    };
    let link = Link::parse(head)?;
    let mut rest = c.clone();
    rest.insert("jobs".into(), Json::Array(tail.to_vec()));
    Ok(Some((link, rest)))
}

/// The IDs that the steps of `c` have as members of a batch.
#[cfg(feature = "database")]
pub(crate) fn member_ids(c: &Chain) -> Result<Vec<String>> {
    links(c)?
        .iter()
        .map(|raw| Link::parse(raw).map(|l| l.id))
        .collect()
}

/// The callbacks of `c` under `key`.
pub(crate) fn callbacks<'a>(c: &'a Chain, key: &str) -> &'a [Json] {
    c.get(key)
        .and_then(Json::as_array)
        .map_or(&[], Vec::as_slice)
}

pub(crate) fn invalid(e: serde_json::Error) -> Error {
    Error::Invalid(e.to_string())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn chain(value: Json) -> Chain {
        serde_json::from_value(value).unwrap()
    }

    /// The queue and payload of the next job of the chain in `body`, as the worker builds them.
    fn next(body: &str, queue: &str) -> Option<(String, Json)> {
        let stored = Stored::read(body, queue).unwrap();
        let (link, rest) = first(&stored.chain).unwrap()?;
        let queue = match text(&rest, "queue") {
            "" => queue.to_owned(),
            q => q.to_owned(),
        };
        let payload = stored.payload(&link, rest, "").unwrap();
        Some((queue, serde_json::from_str(&payload).unwrap()))
    }

    #[test]
    fn next_reads_both_shapes() {
        let go = r#"{"version":1,"id":"a","job":"first","data":{},"dispatched_at":1,"context":{"user":7},"group":"g","batch":"b","chain":{"jobs":[{"job":{"id":"n","job":"second","data":{"x":1}}},{"job":{"id":"m","job":"third","data":null}}],"queue":"chains","catch":[{"id":"c","job":"catch","data":null}]}}"#;
        let (queue, next_job) = next(go, "default").unwrap();
        assert_eq!(queue, "chains");
        assert_eq!(next_job["id"], "n");
        assert_eq!(next_job["job"], "second");
        assert_eq!(next_job["data"], json!({"x": 1}));
        assert_eq!(next_job["context"], json!({"user": 7}));
        assert_eq!(next_job["group"], "g");
        assert!(
            next_job.get("batch").is_none(),
            "the batch isn't the next job's"
        );
        assert_eq!(
            next_job["chain"],
            json!({"jobs":[{"job":{"id":"m","job":"third","data":null}}],"queue":"chains","catch":[{"id":"c","job":"catch","data":null}]})
        );

        let rust = r#"{"version":1,"id":"a","job":"first","data":{},"dispatched_at":1,"chain":{"jobs":[{"id":"n","job":"second","data":{"x":1},"debounce_id":"d"},{"id":"m","job":"third","data":null}]}}"#;
        let (queue, next_job) = next(rust, "default").unwrap();
        assert_eq!(queue, "default");
        assert_eq!(next_job["debounce_id"], "d");
        assert_eq!(
            next_job["chain"],
            json!({"jobs":[{"id":"m","job":"third","data":null}]})
        );
    }

    #[test]
    fn next_ends_or_refuses_broken_links() {
        assert!(next(r#"{"id":"a"}"#, "q").is_none());
        assert!(next(r#"{"chain":{"jobs":[],"queue":"x"}}"#, "q").is_none());
        assert!(first(&chain(json!({"jobs":[{"job":{"data":null}}]}))).is_err());
        assert!(first(&chain(json!({"jobs":[{"batch":{"jobs":[]}}]}))).is_err());
        assert!(first(&chain(json!({"jobs":"x"}))).is_err());
    }

    #[cfg(feature = "database")]
    #[test]
    fn member_ids_cover_jobs_and_batches() {
        let c = chain(
            json!({"jobs":[{"job":{"id":"a","job":"app.A","data":null}},{"id":"b","job":"app.B","data":null},{"batch":{"id":"c"}}]}),
        );
        assert_eq!(member_ids(&c).unwrap(), ["a", "b", "c"]);
    }
}
