//! What the SQL for Laravel's tables needs from each database.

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

    /// A query with its `?` placeholders rewritten as `$1`, `$2` and so on for Postgres. Values
    /// are bound and table names validated, so it's safe. The queries in this crate have no `?`
    /// inside string literals.
    pub(crate) fn sql(self, query: &str) -> AssertSqlSafe<String> {
        if self != Self::Postgres {
            return AssertSqlSafe(query.into());
        }
        let mut out = String::with_capacity(query.len() + 8);
        let mut n = 0;
        for c in query.chars() {
            if c == '?' {
                n += 1;
                out.push_str(&format!("${n}"));
            } else {
                out.push(c);
            }
        }
        AssertSqlSafe(out)
    }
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
