//! How the migration history is read and judged against the local files.
//!
//! Each test changes the history or the files the way an operator or another
//! tool could, then observes `status`, `validate`, `plan_up`, and `up`.

use std::error::Error;
use std::fs;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    MigrationState, RustMigrationExecutor, SchemalaneConfig, SchemalaneError, SchemalaneMigrator,
    StatusReport, StatusSummary, should_fail_on_pending,
};
use tempfile::TempDir;
use testcontainers::{Container, GenericImage};
use tokio_postgres::NoTls;

mod support;
use support::postgres;

type TestResult = Result<(), Box<dyn Error>>;

/// Server version for tests that do not depend on it.
const DEFAULT_VERSION: &str = "18";

#[test]
fn pending_gate_trips_on_a_single_pending_migration() {
    let report = |pending| {
        StatusReport::new(
            "public".to_owned(),
            "flyway_schema_history".to_owned(),
            Vec::new(),
            StatusSummary::new(0, pending, 0, 0, 0, 0),
        )
    };

    assert!(should_fail_on_pending(&report(0)).is_ok());
    assert!(matches!(
        should_fail_on_pending(&report(1)),
        Err(SchemalaneError::PendingMigrations(1))
    ));
}

/// Owns one disposable `PostgreSQL` server and one migrations directory.
struct Fixture {
    pool: Pool,
    dir: TempDir,
    runtime: tokio::runtime::Runtime,
    _node: Container<GenericImage>,
}

impl Fixture {
    fn new(version: &str) -> Result<Self, Box<dyn Error>> {
        let node = postgres(version).start()?;
        let config: tokio_postgres::Config = format!(
            "postgres://postgres:postgres@{}:{}/postgres",
            node.get_host()?,
            node.get_host_port_ipv4(5432)?
        )
        .parse()?;
        let manager = deadpool_postgres::Manager::from_config(
            config,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        Ok(Self {
            pool: Pool::builder(manager).max_size(4).build()?,
            dir: TempDir::new()?,
            runtime: tokio::runtime::Runtime::new()?,
            _node: node,
        })
    }

    fn write(&self, file_name: &str, content: &str) -> std::io::Result<()> {
        fs::write(self.dir.path().join(file_name), content)
    }

    fn migrator(&self) -> SchemalaneMigrator {
        SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(self.dir.path()))
    }

    async fn sql(&self, sql: &str) -> TestResult {
        self.pool.get().await?.batch_execute(sql).await?;
        Ok(())
    }

    /// Adds a history row the way another writer of the same table would.
    async fn insert_row(
        &self,
        rank: i32,
        version: Option<&str>,
        migration_type: &str,
        script: &str,
        success: bool,
    ) -> TestResult {
        self.pool
            .get()
            .await?
            .execute(
                "INSERT INTO public.flyway_schema_history (installed_rank, version, description, \
                 type, script, checksum, installed_by, execution_time, success) \
                 VALUES ($1, $2, 'row', $3, $4, NULL, 'test', 0, $5)",
                &[
                    &rank,
                    &version.map(str::to_owned),
                    &migration_type,
                    &script,
                    &success,
                ],
            )
            .await?;
        Ok(())
    }

    async fn relation_exists(&self, name: &str) -> Result<bool, Box<dyn Error>> {
        Ok(self
            .pool
            .get()
            .await?
            .query_one("SELECT pg_catalog.to_regclass($1) IS NOT NULL", &[&name])
            .await?
            .get(0))
    }
}

fn state_of(report: &StatusReport, script: &str) -> Option<MigrationState> {
    report
        .migrations
        .iter()
        .find(|entry| entry.script == script)
        .map(|entry| entry.state)
}

#[test]
#[ignore = "requires Docker daemon"]
fn latest_history_row_is_chosen_by_rank_not_by_physical_order() -> TestResult {
    let fixture = Fixture::new(DEFAULT_VERSION)?;
    fixture.write("V1__one.sql", "CREATE TABLE one (id int);\n")?;
    let migrator = fixture.migrator();
    fixture.runtime.block_on(async {
        migrator.up(&fixture.pool).await?;
        // Rank 2 records a failure. Updating rank 1 afterwards stores its new
        // tuple behind rank 2, so heap order no longer follows the ranks.
        fixture
            .sql(
                "INSERT INTO public.flyway_schema_history
                 SELECT 2, version, description, type, script, checksum, installed_by,
                        installed_on, execution_time, false
                 FROM public.flyway_schema_history WHERE installed_rank = 1;
                 UPDATE public.flyway_schema_history SET execution_time = execution_time
                 WHERE installed_rank = 1;",
            )
            .await?;
        let heap_order: Vec<i32> = fixture
            .pool
            .get()
            .await?
            .query(
                "SELECT installed_rank FROM public.flyway_schema_history",
                &[],
            )
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(heap_order, [2, 1], "the fixture needs a reordered heap");

        let status = migrator.status(&fixture.pool).await?;
        assert_eq!(
            state_of(&status, "V1__one.sql"),
            Some(MigrationState::Failed)
        );
        assert!(matches!(
            migrator.validate(&fixture.pool).await,
            Err(SchemalaneError::FailedHistory(_))
        ));
        assert!(matches!(
            migrator.up(&fixture.pool).await,
            Err(SchemalaneError::FailedHistory(_))
        ));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn applied_row_without_a_checksum_is_drift() -> TestResult {
    let fixture = Fixture::new(DEFAULT_VERSION)?;
    fixture.write("V1__one.sql", "CREATE TABLE one (id int);\n")?;
    let migrator = fixture.migrator();
    fixture.runtime.block_on(async {
        migrator.up(&fixture.pool).await?;
        fixture
            .sql("UPDATE public.flyway_schema_history SET checksum = NULL")
            .await?;

        let status = migrator.status(&fixture.pool).await?;
        assert_eq!(
            state_of(&status, "V1__one.sql"),
            Some(MigrationState::ChecksumMismatch)
        );
        for result in [
            migrator.validate(&fixture.pool).await.map(|_| ()),
            migrator.plan_up(&fixture.pool).await.map(|_| ()),
            migrator.up(&fixture.pool).await.map(|_| ()),
        ] {
            assert!(matches!(result, Err(SchemalaneError::Drift(_))));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trailing_whitespace_edit_is_drift() -> TestResult {
    let fixture = Fixture::new(DEFAULT_VERSION)?;
    fixture.write(
        "V1__one.sql",
        "CREATE TABLE one (note text DEFAULT 'a\nb');\n",
    )?;
    let migrator = fixture.migrator();
    fixture.runtime.block_on(async {
        migrator.up(&fixture.pool).await?;
        // The added spaces are inside a string literal, so they change the
        // column default. The checksum has to notice them.
        fixture.write(
            "V1__one.sql",
            "CREATE TABLE one (note text DEFAULT 'a  \nb');\n",
        )?;

        assert!(matches!(
            migrator.validate(&fixture.pool).await,
            Err(SchemalaneError::Drift(_))
        ));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn edited_rust_migration_is_drift() -> TestResult {
    let fixture = Fixture::new(DEFAULT_VERSION)?;
    fixture.write("V1__seed.rs", "// first body\n")?;
    let mut migrator = fixture.migrator();
    migrator.register_rust_migration(
        "V1__seed.rs",
        RustMigrationExecutor::new(|_client| Box::pin(async { Ok(()) })),
    );
    fixture.runtime.block_on(async {
        migrator.up(&fixture.pool).await?;
        migrator.validate(&fixture.pool).await?;
        fixture.write("V1__seed.rs", "// second body\n")?;

        let status = migrator.status(&fixture.pool).await?;
        assert_eq!(
            state_of(&status, "V1__seed.rs"),
            Some(MigrationState::ChecksumMismatch)
        );
        assert!(matches!(
            migrator.validate(&fixture.pool).await,
            Err(SchemalaneError::Drift(_))
        ));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn baseline_without_a_usable_version_stops_the_run() -> TestResult {
    let fixture = Fixture::new(DEFAULT_VERSION)?;
    let migrator = fixture.migrator();
    fixture.runtime.block_on(async {
        migrator.up(&fixture.pool).await?;
        fixture.write("V1__one.sql", "CREATE TABLE one (id int);\n")?;
        for (rank, version) in [(1, None), (2, Some("not-a-version"))] {
            fixture
                .sql("DELETE FROM public.flyway_schema_history")
                .await?;
            fixture
                .insert_row(rank, version, "BASELINE", "<< Baseline >>", true)
                .await?;

            for result in [
                migrator.validate(&fixture.pool).await.map(|_| ()),
                migrator.plan_up(&fixture.pool).await.map(|_| ()),
                migrator.up(&fixture.pool).await.map(|_| ()),
            ] {
                assert!(
                    matches!(result, Err(SchemalaneError::Drift(_))),
                    "baseline version {version:?}: {result:?}"
                );
            }
            assert!(!fixture.relation_exists("public.one").await?);
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn baseline_covered_files_stay_out_of_a_run_with_a_future_row() -> TestResult {
    let fixture = Fixture::new(DEFAULT_VERSION)?;
    let migrator = fixture.migrator();
    fixture.runtime.block_on(async {
        migrator.up(&fixture.pool).await?;
        fixture
            .insert_row(1, Some("5"), "BASELINE", "<< Baseline >>", true)
            .await?;
        fixture
            .insert_row(2, Some("9"), "SQL", "V9__ahead.sql", true)
            .await?;
        fixture.write("V1__old.sql", "CREATE TABLE old (id int);\n")?;

        // V1 is at or below the baseline, so it is not pending work that a
        // future row would block, and it is not part of the plan.
        migrator.validate(&fixture.pool).await?;
        let plan = migrator.plan_up(&fixture.pool).await?;
        assert!(plan.migrations.is_empty());
        assert_eq!(plan.future, ["V9__ahead.sql"]);
        assert!(migrator.up(&fixture.pool).await?.applied.is_empty());
        assert!(!fixture.relation_exists("public.old").await?);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn newer_rows_of_every_migration_type_are_future() -> TestResult {
    let fixture = Fixture::new(DEFAULT_VERSION)?;
    fixture.write("V1__one.sql", "CREATE TABLE one (id int);\n")?;
    let migrator = fixture.migrator();
    fixture.runtime.block_on(async {
        migrator.up(&fixture.pool).await?;
        for migration_type in ["SQL", "RUST", "JDBC", "SPRING_JDBC", "CUSTOM"] {
            fixture
                .insert_row(2, Some("9"), migration_type, "V9__ahead", true)
                .await?;

            let status = migrator.status(&fixture.pool).await?;
            assert_eq!(
                state_of(&status, "V9__ahead"),
                Some(MigrationState::Future),
                "{migration_type}"
            );
            migrator.validate(&fixture.pool).await?;
            fixture
                .sql("DELETE FROM public.flyway_schema_history WHERE installed_rank = 2")
                .await?;
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn failed_row_without_a_local_file_stays_failed_and_does_not_raise_the_applied_version()
-> TestResult {
    let fixture = Fixture::new(DEFAULT_VERSION)?;
    fixture.write("V1__one.sql", "CREATE TABLE one (id int);\n")?;
    let migrator = fixture.migrator();
    fixture.runtime.block_on(async {
        migrator.up(&fixture.pool).await?;
        fixture
            .insert_row(2, Some("3"), "SQL", "V3__broken.sql", false)
            .await?;
        fixture.write("V2__two.sql", "CREATE TABLE two (id int);\n")?;

        let status = migrator.status(&fixture.pool).await?;
        assert_eq!(
            state_of(&status, "V3__broken.sql"),
            Some(MigrationState::Failed)
        );
        assert_eq!(status.summary.failed, 1);
        // V3 never succeeded, so V2 is still above the highest applied version.
        assert_eq!(
            state_of(&status, "V2__two.sql"),
            Some(MigrationState::Pending)
        );
        assert_eq!(status.summary.pending, 1);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn migrations_are_planned_and_applied_in_numeric_version_order() -> TestResult {
    let fixture = Fixture::new(DEFAULT_VERSION)?;
    // V10 depends on V2, and sorts before it as text.
    fixture.write("V2__create.sql", "CREATE TABLE ordered (id int);\n")?;
    fixture.write("V10__alter.sql", "ALTER TABLE ordered ADD note text;\n")?;
    let migrator = fixture.migrator();
    let expected = ["V2__create.sql", "V10__alter.sql"];
    fixture.runtime.block_on(async {
        let plan = migrator.plan_up(&fixture.pool).await?;
        let planned: Vec<_> = plan.migrations.iter().map(|m| m.script.as_str()).collect();
        assert_eq!(planned, expected);
        let report = migrator.up(&fixture.pool).await?;
        let applied: Vec<_> = report.applied.iter().map(|m| m.script.as_str()).collect();
        assert_eq!(applied, expected);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn uppercase_extensions_are_discovered() -> TestResult {
    let fixture = Fixture::new(DEFAULT_VERSION)?;
    fixture.write("V1__upper.SQL", "CREATE TABLE upper_sql (id int);\n")?;
    fixture.write("V2__upper.RS", "// rust body\n")?;
    let mut migrator = fixture.migrator();
    migrator.register_rust_migration(
        "V2__upper.RS",
        RustMigrationExecutor::new(|_client| Box::pin(async { Ok(()) })),
    );
    fixture.runtime.block_on(async {
        let report = migrator.up(&fixture.pool).await?;
        let applied: Vec<_> = report.applied.iter().map(|m| m.script.as_str()).collect();
        assert_eq!(applied, ["V1__upper.SQL", "V2__upper.RS"]);
        Ok(())
    })
}

/// A history table that differs from the canonical definition in one respect.
const SHAPE_CHANGES: &[(&str, &str, &str)] = &[
    (
        "nullable success",
        "ALTER TABLE public.flyway_schema_history ALTER success DROP NOT NULL",
        "ALTER TABLE public.flyway_schema_history ALTER success SET NOT NULL",
    ),
    (
        "wider version",
        "ALTER TABLE public.flyway_schema_history ALTER version TYPE varchar(100)",
        "ALTER TABLE public.flyway_schema_history ALTER version TYPE varchar(50)",
    ),
    (
        "extra column",
        "ALTER TABLE public.flyway_schema_history ADD note text",
        // A dropped column keeps its attribute slot, which the check ignores.
        "ALTER TABLE public.flyway_schema_history DROP note",
    ),
    (
        "renamed column",
        "ALTER TABLE public.flyway_schema_history RENAME installed_by TO applied_by",
        "ALTER TABLE public.flyway_schema_history RENAME applied_by TO installed_by",
    ),
    (
        "unlogged table",
        "ALTER TABLE public.flyway_schema_history SET UNLOGGED",
        "ALTER TABLE public.flyway_schema_history SET LOGGED",
    ),
    (
        "primary key on another column",
        "ALTER TABLE public.flyway_schema_history DROP CONSTRAINT flyway_schema_history_pk, \
         ADD CONSTRAINT flyway_schema_history_pk PRIMARY KEY (execution_time)",
        "ALTER TABLE public.flyway_schema_history DROP CONSTRAINT flyway_schema_history_pk, \
         ADD CONSTRAINT flyway_schema_history_pk PRIMARY KEY (installed_rank)",
    ),
];

// PostgreSQL 18 also records NOT NULL as a constraint, which makes the
// column check redundant there. Version 16 exercises that check alone.
#[test]
#[ignore = "requires Docker daemon"]
fn altered_history_table_is_refused_on_postgresql_16() -> TestResult {
    altered_history_table_is_refused("16")
}

#[test]
#[ignore = "requires Docker daemon"]
fn altered_history_table_is_refused_on_postgresql_18() -> TestResult {
    altered_history_table_is_refused("18")
}

fn altered_history_table_is_refused(version: &str) -> TestResult {
    let fixture = Fixture::new(version)?;
    fixture.write("V1__one.sql", "CREATE TABLE one (id int);\n")?;
    let migrator = fixture.migrator();
    fixture.runtime.block_on(async {
        migrator.up(&fixture.pool).await?;
        let mut accepted = Vec::new();
        for (name, change, undo) in SHAPE_CHANGES {
            fixture.sql(change).await?;
            match migrator.validate(&fixture.pool).await {
                Err(SchemalaneError::Validation(message))
                    if message.contains("history table structure") => {}
                other => accepted.push(format!("{name}: {other:?}")),
            }
            fixture.sql(undo).await?;
            migrator.validate(&fixture.pool).await?;
        }
        assert!(accepted.is_empty(), "{}", accepted.join("\n"));
        Ok(())
    })
}
