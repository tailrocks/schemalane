//! The history row that `up` writes after a migration runs: whether a row is
//! written, in which transaction, and with which values.

use std::error::Error;
use std::fs;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{SchemalaneConfig, SchemalaneError, SchemalaneMigrator};
use tempfile::TempDir;
use tokio_postgres::NoTls;

mod support;
use support::postgres;

type TestResult = Result<(), Box<dyn Error>>;

#[test]
#[ignore = "requires Docker daemon"]
fn failure_in_a_new_transaction_after_commit_records_a_failed_row() -> TestResult {
    on_database(async |pool| {
        let script = "V1__commit_then_fail.sql";
        let dir = migrations(&[(
            script,
            "CREATE TABLE kept (id int);\nCOMMIT;\nBEGIN;\nSELECT 1/0;\n",
        )])?;
        let migrator = migrator(&dir);
        expect_execution_failure(&pool, &migrator).await?;
        assert!(relation_exists(&pool, "public.kept").await?);
        assert_eq!(history(&pool).await?, [row(1, script, false)]);
        expect_blocked_retry(&pool, &migrator).await
    })
}

fn on_database(scenario: impl AsyncFnOnce(Pool) -> TestResult) -> TestResult {
    let node = postgres("18").start()?;
    let config: tokio_postgres::Config = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    )
    .parse()?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let manager = deadpool_postgres::Manager::from_config(
            config,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        scenario(Pool::builder(manager).max_size(3).build()?).await
    })
}

fn migrations(files: &[(&str, &str)]) -> Result<TempDir, std::io::Error> {
    let dir = TempDir::new()?;
    for (name, content) in files {
        fs::write(dir.path().join(name), content)?;
    }
    Ok(dir)
}

fn migrator(dir: &TempDir) -> SchemalaneMigrator {
    SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(dir.path()))
}

async fn expect_execution_failure(pool: &Pool, migrator: &SchemalaneMigrator) -> TestResult {
    let error = migrator.up(pool).await.expect_err("the migration fails");
    assert!(
        matches!(error, SchemalaneError::MigrationExecution { .. }),
        "{error}"
    );
    Ok(())
}

async fn expect_blocked_retry(pool: &Pool, migrator: &SchemalaneMigrator) -> TestResult {
    let error = migrator
        .up(pool)
        .await
        .expect_err("the failed row blocks the next run");
    assert!(
        matches!(error, SchemalaneError::FailedHistory(_)),
        "{error}"
    );
    Ok(())
}

/// `(installed_rank, script, success)`.
type Row = (i32, String, bool);

fn row(installed_rank: i32, script: &str, success: bool) -> Row {
    (installed_rank, script.to_owned(), success)
}

/// History rows in rank order.
async fn history(pool: &Pool) -> Result<Vec<Row>, Box<dyn Error>> {
    Ok(pool
        .get()
        .await?
        .query(
            "SELECT installed_rank, script, success FROM flyway_schema_history
             ORDER BY installed_rank",
            &[],
        )
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect())
}

async fn relation_exists(pool: &Pool, name: &str) -> Result<bool, Box<dyn Error>> {
    Ok(pool
        .get()
        .await?
        .query_one(
            "SELECT pg_catalog.to_regclass($1::text) IS NOT NULL",
            &[&name],
        )
        .await?
        .get(0))
}
