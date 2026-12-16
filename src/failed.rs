//! Laravel's `failed_jobs` table.

use sqlx::AnyPool;

use crate::Result;
use crate::database::{Dialect, validate_table_name};
use crate::payload::unix_now;

/// Laravel's `failed_jobs` table, in the layout of its default `database-uuids` driver. Set it on
/// [`WorkerOptions::failed_jobs`](crate::WorkerOptions::failed_jobs) and the worker records the
/// Laravel jobs that fail for good, so `php artisan queue:failed` lists them and `queue:retry`
/// puts them back.
///
/// It works on MySQL, Postgres and SQLite. Call [`sqlx::any::install_default_drivers`] before you
/// connect the pool.
#[derive(Debug, Clone)]
pub struct FailedJobs {
    pool: AnyPool,
    table: String,
    connection: String,
    dialect: Dialect,
}

impl FailedJobs {
    /// `table` is usually `failed_jobs`. `connection` is the name of the queue connection in
    /// Laravel's `config/queue.php`, usually `redis`. `queue:retry` pushes jobs back on it.
    pub fn new(pool: AnyPool, table: &str, connection: &str) -> Result<Self> {
        validate_table_name(table)?;
        Ok(Self {
            dialect: Dialect::of(&pool),
            pool,
            table: table.into(),
            connection: connection.into(),
        })
    }

    /// Records a failed job like Laravel's `DatabaseUuidFailedJobProvider::log`. `payload` is the
    /// job as it was pushed. `failed_at` is in UTC, Laravel's default timezone.
    pub async fn log(&self, uuid: &str, queue: &str, payload: &str, exception: &str) -> Result<()> {
        let uuid = match uuid {
            "" => uuid::Uuid::new_v4().to_string(),
            uuid => uuid.into(),
        };
        // Postgres won't put a text parameter in a timestamp column without a cast.
        let failed_at = match self.dialect {
            Dialect::Postgres => "CAST(? AS TIMESTAMP)",
            _ => "?",
        };
        let query = format!(
            "INSERT INTO {} (uuid, connection, queue, payload, exception, failed_at) VALUES (?, ?, ?, ?, ?, {failed_at})",
            self.table
        );
        sqlx::query(self.dialect.sql(&query))
            .bind(uuid)
            .bind(&self.connection)
            .bind(queue)
            .bind(payload)
            .bind(exception)
            .bind(datetime(unix_now()))
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

/// A unix timestamp as `Y-m-d H:i:s` in UTC, the way Laravel writes dates.
fn datetime(unix: i64) -> String {
    let (days, seconds) = (unix.div_euclid(86_400), unix.rem_euclid(86_400));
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
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_like_php() {
        // php -r 'echo gmdate("Y-m-d H:i:s", N);'
        assert_eq!(datetime(0), "1970-01-01 00:00:00");
        assert_eq!(datetime(951_782_400), "2000-02-29 00:00:00");
        assert_eq!(datetime(1_765_799_999), "2025-12-15 11:59:59");
        assert_eq!(datetime(4_107_542_399), "2100-02-28 23:59:59");
    }
}
