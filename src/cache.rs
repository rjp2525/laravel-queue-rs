//! A Laravel app's cache, where `queue:restart` and `queue:pause` leave their signals.

use std::fmt;
use std::time::Duration;

use redis::aio::MultiplexedConnection;
use redis::{AsyncCommands, Client, Script};

use crate::Result;
use crate::php::{self, Value};

/// Laravel's `LuaScripts::releaseLock`.
const RELEASE_LOCK: &str = r#"
if redis.call("get",KEYS[1]) == ARGV[1] then
    return redis.call("del",KEYS[1])
else
    return 0
end
"#;

/// The app's cache store, read and written the way Laravel's `redis` store does or, with the
/// `database` feature, its `database` store. Keys are given without the cache prefix, as with
/// the `Cache` facade.
#[derive(Clone)]
pub struct Cache(Store);

#[derive(Clone)]
enum Store {
    Redis {
        values: MultiplexedConnection,
        locks: MultiplexedConnection,
        prefix: String,
    },
    #[cfg(feature = "database")]
    Database(Database),
}

impl fmt::Debug for Cache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Store::Redis { prefix, .. } => write!(f, "Cache::redis({prefix:?})"),
            #[cfg(feature = "database")]
            Store::Database(db) => write!(f, "Cache::database({:?})", db.prefix),
        }
    }
}

impl Cache {
    /// The `redis` store. `values` is the `cache` connection, which uses `REDIS_CACHE_DB` (1 by
    /// default). `locks` is the `default` one (`REDIS_DB`), where Laravel keeps cache locks.
    /// `prefix` is the Redis prefix followed by the cache prefix, `laravel-database-laravel-cache-`
    /// for a Laravel 12 or 13 app called Laravel:
    /// `php artisan tinker --execute="echo config('database.redis.options.prefix').config('cache.prefix');"`
    pub async fn redis(values: Client, locks: Client, prefix: impl Into<String>) -> Result<Self> {
        Ok(Self(Store::Redis {
            values: values.get_multiplexed_async_connection().await?,
            locks: locks.get_multiplexed_async_connection().await?,
            prefix: prefix.into(),
        }))
    }

    /// The `database` store on the `cache` and `cache_locks` tables, Laravel's default since 11.
    /// `prefix` is `config('cache.prefix')`. It works on MySQL, PostgreSQL and SQLite.
    #[cfg(feature = "database")]
    pub fn database(pool: sqlx::AnyPool, prefix: impl Into<String>) -> Result<Self> {
        Self::database_with_tables(pool, prefix, "cache", "cache_locks")
    }

    /// Like [`database`](Self::database) on other tables (`DB_CACHE_TABLE` and
    /// `DB_CACHE_LOCK_TABLE`).
    #[cfg(feature = "database")]
    pub fn database_with_tables(
        pool: sqlx::AnyPool,
        prefix: impl Into<String>,
        table: &str,
        lock_table: &str,
    ) -> Result<Self> {
        crate::database::validate_table_name(table)?;
        crate::database::validate_table_name(lock_table)?;
        Ok(Self(Store::Database(Database {
            dialect: crate::database::Dialect::of(&pool),
            pool,
            table: table.into(),
            lock_table: lock_table.into(),
            prefix: prefix.into(),
        })))
    }

    /// The value under `key`, `None` when it is missing or expired.
    pub async fn get(&self, key: &str) -> Result<Option<Value>> {
        match &self.0 {
            Store::Redis { values, prefix, .. } => {
                let raw: Option<Vec<u8>> = values.clone().get(format!("{prefix}{key}")).await?;
                raw.map(|raw| redis_unserialize(&raw)).transpose()
            }
            #[cfg(feature = "database")]
            Store::Database(db) => db.get(key).await,
        }
    }

    /// Stores `value` under `key` for `ttl`.
    pub async fn put(&self, key: &str, value: &Value, ttl: Duration) -> Result<()> {
        match &self.0 {
            Store::Redis { values, prefix, .. } => {
                let () = values
                    .clone()
                    .set_ex(
                        format!("{prefix}{key}"),
                        redis_serialize(value),
                        ttl.as_secs().max(1),
                    )
                    .await?;
                Ok(())
            }
            #[cfg(feature = "database")]
            Store::Database(db) => db.put(key, value, ttl).await,
        }
    }

    /// Adds one to the value under `key` and returns the result, like `Cache::increment`. The
    /// database store leaves a missing key alone and returns 0, as Laravel's does.
    pub async fn increment(&self, key: &str) -> Result<i64> {
        match &self.0 {
            Store::Redis { values, prefix, .. } => {
                Ok(values.clone().incr(format!("{prefix}{key}"), 1).await?)
            }
            #[cfg(feature = "database")]
            Store::Database(db) => db.increment(key).await,
        }
    }

    /// Removes `key`.
    pub async fn forget(&self, key: &str) -> Result<()> {
        match &self.0 {
            Store::Redis { values, prefix, .. } => {
                let () = values.clone().del(format!("{prefix}{key}")).await?;
                Ok(())
            }
            #[cfg(feature = "database")]
            Store::Database(db) => db.forget(key).await,
        }
    }

    /// Releases the lock called `name`: only while `owner` holds it, like `Lock::release`, or
    /// whoever holds it with `None`, like `Lock::forceRelease`.
    pub async fn release_lock(&self, name: &str, owner: Option<&str>) -> Result<()> {
        match &self.0 {
            Store::Redis { locks, prefix, .. } => {
                let key = format!("{prefix}{name}");
                let mut locks = locks.clone();
                let _: i64 = match owner {
                    Some(owner) => {
                        Script::new(RELEASE_LOCK)
                            .key(key)
                            .arg(owner)
                            .invoke_async(&mut locks)
                            .await?
                    }
                    None => locks.del(key).await?,
                };
                Ok(())
            }
            #[cfg(feature = "database")]
            Store::Database(db) => db.release_lock(name, owner).await,
        }
    }
}

/// Numbers are stored as they are, everything else serialized.
fn redis_serialize(value: &Value) -> Vec<u8> {
    match value {
        Value::Int(i) => i.to_string().into_bytes(),
        Value::Float(f) if f.is_finite() => {
            let s = php::serialize(value);
            s[2..s.len() - 1].to_vec()
        }
        _ => php::serialize(value),
    }
}

fn redis_unserialize(raw: &[u8]) -> Result<Value> {
    match numeric(raw) {
        Some(n) => Ok(n),
        None => Ok(php::unserialize(raw)?),
    }
}

/// A number PHP's `is_numeric` would accept, the way the cache stores them.
fn numeric(raw: &[u8]) -> Option<Value> {
    let s = std::str::from_utf8(raw).ok()?.trim();
    if let Ok(i) = s.parse() {
        return Some(Value::Int(i));
    }
    let digits = s.trim_start_matches(['+', '-']);
    if !digits.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
        return None;
    }
    s.parse::<f64>()
        .ok()
        .filter(|f| f.is_finite())
        .map(Value::Float)
}

/// `(int) $value` for what `is_numeric` accepts, `None` for anything else.
#[cfg_attr(not(feature = "database"), allow(dead_code))]
fn to_int(value: &Value) -> Option<i64> {
    match value {
        Value::Int(i) => Some(*i),
        Value::Float(f) => Some(*f as i64),
        Value::String(s) => match numeric(s)? {
            Value::Int(i) => Some(i),
            Value::Float(f) => Some(f as i64),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(feature = "database")]
#[derive(Clone)]
struct Database {
    pool: sqlx::AnyPool,
    dialect: crate::database::Dialect,
    table: String,
    lock_table: String,
    prefix: String,
}

#[cfg(feature = "database")]
impl Database {
    /// The query for this database. Table names were validated.
    fn sql(&self, query: &str) -> sqlx::AssertSqlSafe<String> {
        let query = query
            .replace("{table}", &self.table)
            .replace("{lock_table}", &self.lock_table)
            .replace("{key}", &self.dialect.quote("key"));
        self.dialect.sql(&query)
    }

    /// Laravel base64-encodes values with a NUL byte on PostgreSQL and SQLite.
    fn base64(&self) -> bool {
        self.dialect != crate::database::Dialect::MySql
    }

    fn serialize(&self, value: &Value) -> Result<String> {
        use base64::Engine;
        let raw = php::serialize(value);
        if self.base64() && raw.contains(&0) {
            return Ok(base64::engine::general_purpose::STANDARD.encode(raw));
        }
        String::from_utf8(raw)
            .map_err(|_| crate::Error::Invalid("the value is not valid UTF-8".into()))
    }

    fn unserialize(&self, stored: &str) -> Result<Value> {
        use base64::Engine;
        if self.base64() && !stored.contains([':', ';']) {
            let raw = base64::engine::general_purpose::STANDARD
                .decode(stored)
                .map_err(|e| crate::Error::Invalid(e.to_string()))?;
            return Ok(php::unserialize(&raw)?);
        }
        Ok(php::unserialize(stored.as_bytes())?)
    }

    fn key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    async fn get(&self, key: &str) -> Result<Option<Value>> {
        let value: Option<String> = sqlx::query_scalar(
            self.sql("SELECT value FROM {table} WHERE {key} = ? AND expiration > ?"),
        )
        .bind(self.key(key))
        .bind(crate::payload::unix_now())
        .fetch_optional(&self.pool)
        .await?;
        value.map(|v| self.unserialize(&v)).transpose()
    }

    async fn put(&self, key: &str, value: &Value, ttl: Duration) -> Result<()> {
        let value = self.serialize(value)?;
        let mut tx = self.pool.begin().await?;
        // Laravel upserts. Delete and insert does the same on every database.
        sqlx::query(self.sql("DELETE FROM {table} WHERE {key} = ?"))
            .bind(self.key(key))
            .execute(&mut *tx)
            .await?;
        sqlx::query(self.sql("INSERT INTO {table} ({key}, value, expiration) VALUES (?, ?, ?)"))
            .bind(self.key(key))
            .bind(value)
            .bind(crate::payload::unix_now() + ttl.as_secs() as i64)
            .execute(&mut *tx)
            .await?;
        Ok(tx.commit().await?)
    }

    async fn increment(&self, key: &str) -> Result<i64> {
        let mut tx = self.pool.begin().await?;
        let query = format!(
            "SELECT value FROM {{table}} WHERE {{key}} = ?{}",
            self.dialect.lock_for_update()
        );
        let current: Option<String> = sqlx::query_scalar(self.sql(&query))
            .bind(self.key(key))
            .fetch_optional(&mut *tx)
            .await?;
        let Some(n) = current
            .map(|v| self.unserialize(&v))
            .transpose()?
            .as_ref()
            .and_then(to_int)
        else {
            return Ok(0);
        };
        let n = n + 1;
        sqlx::query(self.sql("UPDATE {table} SET value = ? WHERE {key} = ?"))
            .bind(self.serialize(&Value::Int(n))?)
            .bind(self.key(key))
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(n)
    }

    async fn forget(&self, key: &str) -> Result<()> {
        sqlx::query(self.sql("DELETE FROM {table} WHERE {key} = ?"))
            .bind(self.key(key))
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn release_lock(&self, name: &str, owner: Option<&str>) -> Result<()> {
        let mut query = "DELETE FROM {lock_table} WHERE {key} = ?".to_string();
        if owner.is_some() {
            query += " AND owner = ?";
        }
        let mut delete = sqlx::query(self.sql(&query)).bind(self.key(name));
        if let Some(owner) = owner {
            delete = delete.bind(owner.to_string());
        }
        delete.execute(&self.pool).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_are_stored_as_they_are() {
        assert_eq!(redis_serialize(&Value::Int(-3)), b"-3");
        assert_eq!(redis_serialize(&Value::Float(0.1)), b"0.1");
        assert_eq!(redis_serialize(&Value::Bool(true)), b"b:1;");
        assert_eq!(
            redis_unserialize(b"1734300000").unwrap(),
            Value::Int(1734300000)
        );
        assert_eq!(redis_unserialize(b"1.5").unwrap(), Value::Float(1.5));
        assert_eq!(redis_unserialize(b"b:1;").unwrap(), Value::Bool(true));
        assert!(redis_unserialize(b"inf").is_err());
        assert_eq!(to_int(&Value::String(b" 7.9".to_vec())), Some(7));
        assert_eq!(to_int(&Value::String(b"7x".to_vec())), None);
        assert_eq!(to_int(&Value::Bool(true)), None);
    }
}
