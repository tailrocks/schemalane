//! Polls `pg_locks` for a relation lock. Loaded with `#[path]` by the tests that need it.

use std::error::Error;
use std::time::Duration;

use deadpool_postgres::Pool;

pub async fn wait_for_lock(
    admin: &Pool,
    relation: &str,
    mode: &str,
    granted: bool,
) -> Result<(), Box<dyn Error>> {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let present: bool = admin
            .get()
            .await?
            .query_one(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_catalog.pg_locks
                     WHERE relation OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)
                       AND mode OPERATOR(pg_catalog.=) $2
                       AND granted OPERATOR(pg_catalog.=) $3
                 )",
                &[&relation, &mode, &granted],
            )
            .await?
            .get(0);
        if present {
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            return Err(format!("timed out waiting for {mode} granted={granted}").into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
