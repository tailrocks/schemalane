//! The history row that `up` writes after a migration runs: whether a row is
//! written, in which transaction, and with which values.

use std::error::Error;
use std::fs;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    RustMigrationExecutor, SchemalaneConfig, SchemalaneError, SchemalaneMigrator,
};
use tempfile::TempDir;
use tokio_postgres::NoTls;

mod support;
use support::postgres;

type TestResult = Result<(), Box<dyn Error>>;

/// `child` rows are checked against `parent` only at `COMMIT`.
const DEFERRED_PARENT_CHECK: &str = "CREATE TABLE parent (id int PRIMARY KEY);
     CREATE TABLE child (parent_id int REFERENCES parent DEFERRABLE INITIALLY DEFERRED);";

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

#[test]
#[ignore = "requires Docker daemon"]
fn failed_final_commit_after_an_earlier_commit_records_a_failed_row() -> TestResult {
    on_database(async |pool| {
        let script = "V1__deferred_after_commit.sql";
        let sql = format!(
            "{DEFERRED_PARENT_CHECK}\nCOMMIT;\nBEGIN;\nINSERT INTO child VALUES (1);\n"
        );
        let dir = migrations(&[(script, &sql)])?;
        let migrator = migrator(&dir);
        expect_execution_failure(&pool, &migrator).await?;
        assert!(relation_exists(&pool, "public.child").await?);
        assert_eq!(history(&pool).await?, [row(1, script, false)]);
        expect_blocked_retry(&pool, &migrator).await
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn failed_commit_of_the_only_transaction_records_no_row() -> TestResult {
    on_database(async |pool| {
        let tables = "V1__tables.sql";
        let insert = "V2__child.sql";
        let dir = migrations(&[
            (tables, DEFERRED_PARENT_CHECK),
            (insert, "INSERT INTO child VALUES (1);"),
        ])?;
        let migrator = migrator(&dir);
        expect_execution_failure(&pool, &migrator).await?;
        assert_eq!(history(&pool).await?, [row(1, tables, true)]);

        pool.get()
            .await?
            .batch_execute("INSERT INTO parent VALUES (1)")
            .await?;
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        assert_eq!(
            history(&pool).await?,
            [row(1, tables, true), row(2, insert, true)]
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn failure_after_an_autocommitted_statement_records_a_failed_row() -> TestResult {
    on_database(async |pool| {
        let script = "V1__autocommit_then_fail.sql";
        // After ROLLBACK there is no transaction, so CREATE TABLE commits alone.
        let dir = migrations(&[(
            script,
            "ROLLBACK;\nCREATE TABLE kept (id int);\nBEGIN;\nSELECT 1/0;\n",
        )])?;
        let migrator = migrator(&dir);
        expect_execution_failure(&pool, &migrator).await?;
        assert!(relation_exists(&pool, "public.kept").await?);
        assert_eq!(history(&pool).await?, [row(1, script, false)]);
        expect_blocked_retry(&pool, &migrator).await
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn failure_after_a_script_rollback_records_no_row() -> TestResult {
    on_database(async |pool| {
        let dir = migrations(&[(
            "V1__rollback_then_fail.sql",
            "CREATE TABLE discarded (id int);\nROLLBACK AND CHAIN;\nSELECT 1/0;\n",
        )])?;
        let migrator = migrator(&dir);
        expect_execution_failure(&pool, &migrator).await?;
        assert!(!relation_exists(&pool, "public.discarded").await?);
        assert_eq!(history(&pool).await?, []);
        // Nothing was committed, so the next run tries the script again.
        expect_execution_failure(&pool, &migrator).await
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_row_commits_with_the_last_transaction_of_a_script() -> TestResult {
    on_database(async |pool| {
        let dir = migrations(&[
            ("V1__items.sql", "CREATE TABLE items (id int);"),
            (
                "V2__chain.sql",
                "COMMIT AND CHAIN;\nINSERT INTO items VALUES (2);\n",
            ),
            (
                "V3__begin.sql",
                "COMMIT;\nBEGIN;\nINSERT INTO items VALUES (3);\n",
            ),
            (
                "V4__start.sql",
                "COMMIT;\nSTART TRANSACTION;\nINSERT INTO items VALUES (4);\n",
            ),
        ])?;
        assert_eq!(migrator(&dir).up(&pool).await?.applied.len(), 4);
        // Equal `xmin` means one transaction wrote both rows, so a crash cannot
        // keep the data and lose the record of it.
        let together: Vec<(i32, bool)> = pool
            .get()
            .await?
            .query(
                "SELECT i.id, i.xmin::text = h.xmin::text
                 FROM items i
                 JOIN flyway_schema_history h ON h.installed_rank = i.id
                 ORDER BY i.id",
                &[],
            )
            .await?
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        assert_eq!(together, [(2, true), (3, true), (4, true)]);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn rust_transaction_that_commits_before_failing_records_a_failed_row() -> TestResult {
    on_database(async |pool| {
        let script = "V1__commits.rs";
        let dir = migrations(&[(script, "// the executor is registered by the test")])?;
        let mut migrator = migrator(&dir);
        migrator.register_rust_migration(
            script,
            RustMigrationExecutor::transactional(|client| {
                Box::pin(async {
                    client
                        .batch_execute("CREATE TABLE kept (id int); COMMIT")
                        .await?;
                    client.batch_execute("SELECT 1/0").await
                })
            }),
        );
        expect_execution_failure(&pool, &migrator).await?;
        assert!(relation_exists(&pool, "public.kept").await?);
        assert_eq!(history(&pool).await?, [row(1, script, false)]);
        expect_blocked_retry(&pool, &migrator).await
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn rust_transaction_that_cannot_commit_records_no_row() -> TestResult {
    on_database(async |pool| {
        let tables = "V1__tables.sql";
        let insert = "V2__child.rs";
        let dir = migrations(&[
            (tables, DEFERRED_PARENT_CHECK),
            (insert, "// the executor is registered by the test"),
        ])?;
        let mut migrator = migrator(&dir);
        migrator.register_rust_migration(
            insert,
            RustMigrationExecutor::transactional(|client| {
                Box::pin(client.batch_execute("INSERT INTO child VALUES (1)"))
            }),
        );
        expect_execution_failure(&pool, &migrator).await?;
        assert_eq!(history(&pool).await?, [row(1, tables, true)]);

        pool.get()
            .await?
            .batch_execute("INSERT INTO parent VALUES (1)")
            .await?;
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        assert_eq!(
            history(&pool).await?,
            [row(1, tables, true), row(2, insert, true)]
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn next_rank_follows_the_highest_recorded_rank() -> TestResult {
    on_database(async |pool| {
        let dir = migrations(&[("V1__a.sql", "SELECT 1;"), ("V2__b.sql", "SELECT 2;")])?;
        let migrator = migrator(&dir);
        migrator.up(&pool).await?;
        // Ranks need not be contiguous: repair leaves gaps in place.
        pool.get()
            .await?
            .batch_execute(
                "UPDATE flyway_schema_history SET installed_rank = 3 WHERE installed_rank = 2",
            )
            .await?;
        fs::write(dir.path().join("V3__c.sql"), "SELECT 3;")?;
        migrator.up(&pool).await?;
        assert_eq!(
            history(&pool).await?,
            [
                row(1, "V1__a.sql", true),
                row(3, "V2__b.sql", true),
                row(4, "V3__c.sql", true),
            ]
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_rows_record_the_installer_and_the_execution_time() -> TestResult {
    on_database(async |pool| {
        let sql = "V1__sql.sql";
        let rust = "V2__rust.rs";
        let failing = "V3__failing.rs";
        let dir = migrations(&[
            (sql, "SELECT pg_catalog.pg_sleep(0.3);"),
            (rust, "// the executor is registered by the test"),
            (failing, "// the executor is registered by the test"),
        ])?;
        let mut migrator = SchemalaneMigrator::new(
            SchemalaneConfig::new()
                .with_migrations_dir(dir.path())
                .with_installed_by(Some("release-bot".to_owned())),
        );
        migrator.register_rust_migration(
            rust,
            RustMigrationExecutor::new(|client| {
                Box::pin(client.batch_execute("SELECT pg_catalog.pg_sleep(0.3)"))
            }),
        );
        migrator.register_rust_migration(
            failing,
            RustMigrationExecutor::new(|client| {
                Box::pin(async {
                    client
                        .batch_execute("SELECT pg_catalog.pg_sleep(0.3)")
                        .await?;
                    client.batch_execute("SELECT 1/0").await
                })
            }),
        );
        expect_execution_failure(&pool, &migrator).await?;
        // Each migration sleeps 300 ms; the margin absorbs clock granularity.
        let recorded: Vec<(String, String, bool)> = pool
            .get()
            .await?
            .query(
                "SELECT script, installed_by, execution_time >= 250
                 FROM flyway_schema_history ORDER BY installed_rank",
                &[],
            )
            .await?
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect();
        let expected = [sql, rust, failing]
            .map(|script| (script.to_owned(), "release-bot".to_owned(), true));
        assert_eq!(recorded, expected);
        Ok(())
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
