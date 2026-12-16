//! What the SQL for Laravel's tables needs from each database.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlx::{AnyPool, AssertSqlSafe};

use crate::{Error, Result};

/// A database Laravel can keep its tables in. sqlx has no SQL Server driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dialect {
    MySql,
    Postgres,
    Sqlite,
}

impl Dialect {
    /// The pool's database, from its URL. Anything else gets MySQL's `?` placeholders.
    pub(crate) fn of(pool: &AnyPool) -> Self {
        match pool.connect_options().database_url.scheme() {
            "postgres" | "postgresql" => Self::Postgres,
            "sqlite" => Self::Sqlite,
            _ => Self::MySql,
        }
    }

    /// A query with its `?` placeholders rewritten as `$1`, `$2` and so on for Postgres. `?ts` is
    /// a timestamp bound as [`now`] text, which Postgres has to be told to cast. Values are bound
    /// and table names validated, so it's safe. The queries in this crate have no `?` inside
    /// string literals.
    pub(crate) fn sql(self, query: &str) -> AssertSqlSafe<String> {
        let mut out = String::with_capacity(query.len() + 8);
        let mut n = 0;
        let mut rest = query;
        while let Some(at) = rest.find('?') {
            out.push_str(&rest[..at]);
            rest = &rest[at + 1..];
            let timestamp = rest.starts_with("ts");
            if timestamp {
                rest = &rest[2..];
            }
            n += 1;
            match (self, timestamp) {
                (Self::Postgres, true) => out.push_str(&format!("CAST(${n} AS TIMESTAMP)")),
                (Self::Postgres, false) => out.push_str(&format!("${n}")),
                _ => out.push('?'),
            }
        }
        out.push_str(rest);
        AssertSqlSafe(out)
    }

    /// A quoted column name, for names like `key` that MySQL reserves.
    pub(crate) fn quote(self, column: &str) -> String {
        match self {
            Self::MySql => format!("`{column}`"),
            _ => format!("\"{column}\""),
        }
    }

    /// The row lock to end a `SELECT` with inside a transaction. SQLite locks the whole file.
    pub(crate) fn lock_for_update(self) -> &'static str {
        match self {
            Self::Sqlite => "",
            _ => " FOR UPDATE",
        }
    }
}

/// The current time in UTC as `2006-01-02 15:04:05.000000`, which Laravel Go and Laravel Rust
/// read back from any of the three databases.
pub(crate) fn now() -> String {
    utc(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default())
}

fn utc(since: Duration) -> String {
    let secs = since.as_secs() as i64;
    let (days, time) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{:06}",
        time / 3600,
        time / 60 % 60,
        time % 60,
        since.subsec_micros()
    )
}

/// Table names go into SQL as they are, so only plain identifiers are allowed.
pub(crate) fn validate_table_name(name: &str) -> Result<()> {
    let mut chars = name.chars();
    let valid = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(Error::Invalid(format!("invalid table name {name:?}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholders() {
        let query = "UPDATE t SET a = ? WHERE id = ?";
        assert_eq!(Dialect::MySql.sql(query).0, query);
        assert_eq!(Dialect::Sqlite.sql(query).0, query);
        assert_eq!(
            Dialect::Postgres.sql(query).0,
            "UPDATE t SET a = $1 WHERE id = $2"
        );
        assert_eq!(Dialect::MySql.quote("key"), "`key`");
        assert_eq!(Dialect::Postgres.quote("key"), "\"key\"");
        assert_eq!(Dialect::Sqlite.lock_for_update(), "");
    }

    #[test]
    fn timestamp_placeholders() {
        let query = "UPDATE t SET at = ?ts WHERE id = ? AND n IN (?, ?)";
        assert_eq!(
            Dialect::Postgres.sql(query).0,
            "UPDATE t SET at = CAST($1 AS TIMESTAMP) WHERE id = $2 AND n IN ($3, $4)"
        );
        assert_eq!(
            Dialect::MySql.sql(query).0,
            "UPDATE t SET at = ? WHERE id = ? AND n IN (?, ?)"
        );
    }

    #[test]
    fn utc_text() {
        assert_eq!(utc(Duration::ZERO), "1970-01-01 00:00:00.000000");
        assert_eq!(
            utc(Duration::new(1_709_210_096, 7_000)),
            "2024-02-29 12:34:56.000007"
        );
        assert_eq!(
            utc(Duration::new(4_107_542_399, 999_999_999)),
            "2100-02-28 23:59:59.999999"
        );
    }

    #[test]
    fn table_names() {
        for good in ["failed_jobs", "_t", "Jobs2"] {
            assert!(validate_table_name(good).is_ok(), "{good}");
        }
        for bad in ["", "2jobs", "jobs;drop", "a.b", "a b", "jöbs"] {
            assert!(validate_table_name(bad).is_err(), "{bad}");
        }
    }
}
