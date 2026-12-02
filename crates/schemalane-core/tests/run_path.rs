//! What `up`, `plan_up`, `fresh`, and `repair` guarantee before and around execution:
//! which migrations are pending, their order, mutual exclusion between runners,
//! and where a failed run stops.

use std::error::Error;
use std::fs;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use deadpool_postgres::{Hook, ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    RustMigrationExecutor, SchemalaneConfig, SchemalaneError, SchemalaneMigrator,
    derive_advisory_lock_id, should_fail_on_pending,
};
use tempfile::TempDir;
use testcontainers::{Container, GenericImage};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_postgres::NoTls;

mod support;
use support::postgres;

type TestResult = Result<(), Box<dyn Error>>;

/// How long a call is given to finish when it should instead be waiting for the lock.
const BLOCKED_FOR: Duration = Duration::from_secs(2);
const START_TIMEOUT: Duration = Duration::from_secs(30);

#[test]
fn derived_lock_key_does_not_change_between_releases() {
    // Runners of different releases must exclude each other during a rollout.
    assert_eq!(
        derive_advisory_lock_id("public", "flyway_schema_history"),
        7_333_653_698_696_545
    );
}

#[test]
#[ignore = "requires Docker daemon"]
fn second_runner_waits_and_then_applies_nothing() -> TestResult {
    let database = Database::start()?;
    let dir = migrations(&[
        ("V1__table.sql", "CREATE TABLE raced (id int);"),
        ("V2__gated.rs", ""),
        (
            "V3__index.sql",
            "CREATE INDEX CONCURRENTLY raced_idx ON raced (id);",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let runs = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let mut first = migrator(dir.path());
        first.register_rust_migration(
            "V2__gated.rs",
            gated(runs.clone(), started.clone(), release.clone()),
        );
        let first_pool = database.pool()?;
        let first = tokio::spawn(async move { first.up(&first_pool).await });
        let mut first = first;
        wait_for_task_signal(
            &mut first,
            started.notified(),
            "first runner to start its gated migration",
        )
        .await;

        let mut second = migrator(dir.path());
        second.register_rust_migration("V2__gated.rs", counting(runs.clone()));
        let connections = Arc::new(AtomicUsize::new(0));
        let second_pool = database.counted_pool(connections.clone())?;
        let mut second = tokio::spawn(async move { second.up(&second_pool).await });
        wait_for_task_signal(
            &mut second,
            async {
                loop {
                    if connections.load(Ordering::SeqCst) > 0 {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
            "second runner to acquire a connection",
        )
        .await;
        tokio::time::sleep(BLOCKED_FOR).await;
        assert!(!second.is_finished(), "second runner did not wait");
        assert_eq!(runs.load(Ordering::SeqCst), 1);

        // The waiting runner must not hold a snapshot, or the index build deadlocks.
        release.notify_one();
        let first = tokio::time::timeout(Duration::from_secs(60), first).await???;
        let second = tokio::time::timeout(Duration::from_secs(60), second).await???;
        assert_eq!(first.applied.len(), 3);
        assert!(second.applied.is_empty());
        assert_eq!(second.skipped, 3);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn cancelled_run_releases_the_lock_for_other_sessions() -> TestResult {
    let database = Database::start()?;
    let dir = migrations(&[("V1__gated.rs", "")])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let started = Arc::new(Notify::new());
        let mut runner = migrator(dir.path());
        runner.register_rust_migration(
            "V1__gated.rs",
            gated(
                Arc::new(AtomicUsize::new(0)),
                started.clone(),
                Arc::new(Notify::new()),
            ),
        );
        // The pool outlives the cancelled run, as it does in a long-lived process.
        let pool = database.pool()?;
        let run_pool = pool.clone();
        let mut run = tokio::spawn(async move { runner.up(&run_pool).await });
        wait_for_task_signal(
            &mut run,
            started.notified(),
            "runner to start its gated migration",
        )
        .await;
        run.abort();
        assert!(run.await.is_err_and(|error| error.is_cancelled()));

        // A session of another pool: the same session could re-enter its own lock.
        let observer = database.pool()?.get().await?;
        let key = derive_advisory_lock_id("public", "flyway_schema_history");
        tokio::time::timeout(
            Duration::from_secs(10),
            observer.execute("SELECT pg_advisory_lock($1)", &[&key]),
        )
        .await
        .expect("cancelled run still holds the migration lock")?;
        drop(pool);
        Ok(())
    })
}

async fn wait_for_task_signal<T, E>(
    task: &mut JoinHandle<Result<T, E>>,
    signal: impl Future<Output = ()>,
    description: &str,
) where
    E: std::fmt::Display,
{
    let result = tokio::time::timeout(START_TIMEOUT, async {
        tokio::select! {
            biased;
            result = &mut *task => Err(task_ended(result, description)),
            () = signal => Ok(()),
        }
    })
    .await;

    match result {
        Ok(Ok(())) => {}
        Ok(Err(message)) => panic!("{message}"),
        Err(error) => panic!("timed out waiting for {description}: {error}"),
    }
}

fn task_ended<T, E: std::fmt::Display>(
    result: Result<Result<T, E>, tokio::task::JoinError>,
    description: &str,
) -> String {
    match result {
        Ok(Ok(_)) => format!("task finished successfully before {description}"),
        Ok(Err(error)) => format!("task failed before {description}: {error}"),
        Err(error) => format!("task join failed before {description}: {error}"),
    }
}

#[test]
#[ignore = "requires Docker daemon"]
fn repair_and_fresh_wait_for_the_migration_lock() -> TestResult {
    let database = Database::start()?;
    let dir = migrations(&[("V1__kept.sql", "CREATE TABLE kept (id int);")])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        let migrator = migrator(dir.path());
        migrator.up(&pool).await?;
        let holder = pool.get().await?;
        holder
            .batch_execute(
                "INSERT INTO kept VALUES (1); \
                 INSERT INTO flyway_schema_history VALUES \
                 (2, '2', 'failed', 'SQL', 'V2__failed.sql', 1, 'test', now(), 0, false)",
            )
            .await?;
        let key = derive_advisory_lock_id("public", "flyway_schema_history");
        holder
            .execute("SELECT pg_advisory_lock($1)", &[&key])
            .await?;

        assert!(
            tokio::time::timeout(BLOCKED_FOR, migrator.repair(&pool))
                .await
                .is_err(),
            "repair did not wait for the lock"
        );
        assert_eq!(count(&pool, "flyway_schema_history").await?, 2);
        assert!(
            tokio::time::timeout(BLOCKED_FOR, migrator.fresh(&pool, true))
                .await
                .is_err(),
            "fresh did not wait for the lock"
        );
        assert_eq!(count(&pool, "kept").await?, 1);

        holder
            .execute("SELECT pg_advisory_unlock($1)", &[&key])
            .await?;
        assert_eq!(migrator.repair(&pool).await?.failed_rows_removed.len(), 1);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn configured_lock_key_is_the_one_runners_wait_on() -> TestResult {
    let database = Database::start()?;
    let dir = migrations(&[("V1__keyed.sql", "CREATE TABLE keyed (id int);")])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        let key = 4_242_i64;
        let migrator = SchemalaneMigrator::new(
            SchemalaneConfig::new()
                .with_migrations_dir(dir.path())
                .with_advisory_lock_id(Some(key)),
        );
        let holder = pool.get().await?;
        holder
            .execute("SELECT pg_advisory_lock($1)", &[&key])
            .await?;
        assert!(
            tokio::time::timeout(BLOCKED_FOR, migrator.up(&pool))
                .await
                .is_err(),
            "up ignored the configured lock key"
        );
        assert!(!exists(&pool, "public.keyed").await?);
        holder
            .execute("SELECT pg_advisory_unlock($1)", &[&key])
            .await?;
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn fresh_refuses_before_dropping_anything() -> TestResult {
    let database = Database::start()?;
    let dir = migrations(&[("V1__kept.sql", "CREATE TABLE kept (id int);")])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        let migrator = migrator(dir.path());
        migrator.up(&pool).await?;
        pool.get()
            .await?
            .batch_execute("INSERT INTO kept VALUES (1)")
            .await?;

        let unconfirmed = migrator.fresh(&pool, false).await;
        assert!(matches!(
            unconfirmed,
            Err(SchemalaneError::FreshRequiresConfirm)
        ));
        assert_eq!(count(&pool, "kept").await?, 1);

        fs::write(dir.path().join("V2__unregistered.rs"), "")?;
        let unregistered = migrator.fresh(&pool, true).await;
        assert!(matches!(unregistered, Err(SchemalaneError::Validation(_))));
        assert_eq!(count(&pool, "kept").await?, 1);
        fs::remove_file(dir.path().join("V2__unregistered.rs"))?;

        pool.get()
            .await?
            .batch_execute(&format!("ALTER DATABASE {} SET backslash_quote = on", database.name))
            .await?;
        let unsafe_lexing = migrator.fresh(&database.pool()?, true).await;
        assert!(
            matches!(unsafe_lexing, Err(SchemalaneError::Validation(ref message)) if message.contains("backslash_quote=on")),
            "{unsafe_lexing:?}"
        );
        assert_eq!(count(&pool, "kept").await?, 1);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn missing_rust_executor_stops_before_any_migration() -> TestResult {
    let database = Database::start()?;
    let dir = migrations(&[
        ("V1__first.sql", "CREATE TABLE first_step (id int);"),
        ("V2__unregistered.rs", ""),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        let migrator = migrator(dir.path());
        let planned = migrator
            .plan_up(&pool)
            .await
            .map(|plan| plan.migrations.len());
        assert!(
            matches!(planned, Err(SchemalaneError::Validation(_))),
            "{planned:?}"
        );
        let applied = migrator.up(&pool).await;
        assert!(matches!(applied, Err(SchemalaneError::Validation(_))));
        assert!(!exists(&pool, "public.first_step").await?);
        assert!(!exists(&pool, "public.flyway_schema_history").await?);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn unusable_migration_source_is_refused_not_skipped() -> TestResult {
    let database = Database::start()?;
    let dir = migrations(&[
        ("V1__first.sql", "CREATE TABLE first_step (id int);"),
        (
            "v2__lowercase_prefix.sql",
            "CREATE TABLE second_step (id int);",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        let misnamed = migrator(dir.path()).up(&pool).await;
        assert!(
            matches!(misnamed, Err(SchemalaneError::Validation(ref message)) if message.contains("v2__lowercase_prefix.sql")),
            "{misnamed:?}"
        );
        let absent = migrator(&dir.path().join("absent")).up(&pool).await;
        assert!(
            matches!(absent, Err(SchemalaneError::Validation(_))),
            "{absent:?}"
        );
        assert!(!exists(&pool, "public.first_step").await?);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn pending_migrations_run_in_numeric_version_order() -> TestResult {
    let database = Database::start()?;
    // Each statement needs the one before it, and the file names sort differently.
    let dir = migrations(&[
        ("V10__fill.sql", "INSERT INTO ordered (added) VALUES (1);"),
        ("V2__create.SQL", "CREATE TABLE ordered (id int);"),
        (
            "V9_1__widen.sql",
            "ALTER TABLE ordered ADD COLUMN added int;",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        let migrator = migrator(dir.path());
        let expected = ["V2__create.SQL", "V9_1__widen.sql", "V10__fill.sql"];
        let plan = migrator.plan_up(&pool).await?;
        let planned: Vec<_> = plan.migrations.iter().map(|m| m.script.as_str()).collect();
        assert_eq!(planned, expected);
        let report = migrator.up(&pool).await?;
        let applied: Vec<_> = report.applied.iter().map(|m| m.script.as_str()).collect();
        assert_eq!(applied, expected);
        assert_eq!(count(&pool, "ordered").await?, 1);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn baseline_version_itself_is_not_pending() -> TestResult {
    let database = Database::start()?;
    let dir = migrations(&[
        ("V1__below.sql", "CREATE TABLE below (id int);"),
        ("V2__level.sql", "CREATE TABLE level (id int);"),
        ("V3__above.sql", "CREATE TABLE above (id int);"),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        let migrator = migrator(dir.path());
        // An empty directory creates the history table without applying anything.
        let empty = TempDir::new()?;
        self::migrator(empty.path()).up(&pool).await?;
        pool.get()
            .await?
            .batch_execute(
                "INSERT INTO flyway_schema_history VALUES \
                 (1, '2', '<< Baseline >>', 'BASELINE', '<< Baseline >>', NULL, 'test', now(), 0, true)",
            )
            .await?;
        let plan = migrator.plan_up(&pool).await?;
        let planned: Vec<_> = plan.migrations.iter().map(|m| m.script.as_str()).collect();
        assert_eq!(planned, ["V3__above.sql"]);
        let report = migrator.up(&pool).await?;
        let applied: Vec<_> = report.applied.iter().map(|m| m.script.as_str()).collect();
        assert_eq!(applied, ["V3__above.sql"]);
        assert!(!exists(&pool, "public.level").await?);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn one_pending_migration_fails_the_pending_gate() -> TestResult {
    let database = Database::start()?;
    let dir = migrations(&[("V1__only.sql", "CREATE TABLE only_one (id int);")])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        let migrator = migrator(dir.path());
        let empty = TempDir::new()?;
        self::migrator(empty.path()).up(&pool).await?;
        let gate = should_fail_on_pending(&migrator.status(&pool).await?);
        assert!(
            matches!(gate, Err(SchemalaneError::PendingMigrations(1))),
            "{gate:?}"
        );
        migrator.up(&pool).await?;
        should_fail_on_pending(&migrator.status(&pool).await?)?;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn failed_migration_stops_the_run() -> TestResult {
    let database = Database::start()?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        for (schema, failing) in [
            ("transactional", "SELECT 1 / 0;"),
            (
                "autocommit",
                "CREATE INDEX CONCURRENTLY nothing_idx ON nothing (id);",
            ),
        ] {
            let dir = migrations(&[
                ("V1__before.sql", "CREATE TABLE before_it (id int);"),
                ("V2__failing.sql", failing),
                ("V3__after.sql", "CREATE TABLE after_it (id int);"),
            ])?;
            let result = in_schema(dir.path(), schema).up(&pool).await;
            assert!(
                matches!(result, Err(SchemalaneError::MigrationExecution { ref script, .. }) if script == "V2__failing.sql"),
                "{schema}: {result:?}"
            );
            assert!(exists(&pool, &format!("{schema}.before_it")).await?);
            assert!(!exists(&pool, &format!("{schema}.after_it")).await?, "{schema}");
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn failed_commit_fails_the_migration_and_stops_the_run() -> TestResult {
    const SCHEMA: &str = "CREATE TABLE parent (id int PRIMARY KEY); \
        CREATE TABLE child (parent_id int REFERENCES parent DEFERRABLE INITIALLY DEFERRED);";
    const ORPHAN: &str = "INSERT INTO child VALUES (99);";
    let database = Database::start()?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        // The deferred constraint is checked by COMMIT, after every statement succeeded.
        for (schema, failing, body) in [
            ("sql_commit", "V2__orphan.sql", ORPHAN),
            ("rust_commit", "V2__orphan.rs", ""),
        ] {
            let dir = migrations(&[
                ("V1__schema.sql", SCHEMA),
                (failing, body),
                ("V3__after.sql", "CREATE TABLE after_it (id int);"),
            ])?;
            let mut migrator = in_schema(dir.path(), schema);
            migrator.register_rust_migration(
                "V2__orphan.rs",
                RustMigrationExecutor::transactional(|client| {
                    Box::pin(client.batch_execute(ORPHAN))
                }),
            );
            let result = migrator.up(&pool).await;
            assert!(
                matches!(result, Err(SchemalaneError::MigrationExecution { .. })),
                "{schema}: {result:?}"
            );
            assert!(
                !exists(&pool, &format!("{schema}.after_it")).await?,
                "{schema}"
            );
            let history = format!("{schema}.flyway_schema_history");
            assert_eq!(count(&pool, &history).await?, 1, "{schema}");
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn unqualified_ddl_lands_in_the_configured_schema() -> TestResult {
    let database = Database::start()?;
    let dir = migrations(&[("V1__widget.sql", "CREATE TABLE widget (id int);")])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = database.pool()?;
        in_schema(dir.path(), "tenant").up(&pool).await?;
        assert!(exists(&pool, "tenant.widget").await?);
        assert!(!exists(&pool, "public.widget").await?);
        Ok(())
    })
}

struct Database {
    url: String,
    name: String,
    _node: Container<GenericImage>,
}

impl Database {
    fn start() -> Result<Self, Box<dyn Error>> {
        let node = postgres("11-alpine").start()?;
        let url = format!(
            "postgres://postgres:postgres@{}:{}/postgres",
            node.get_host()?,
            node.get_host_port_ipv4(5432)?
        );
        Ok(Self {
            url,
            name: "postgres".to_owned(),
            _node: node,
        })
    }

    fn pool(&self) -> Result<Pool, Box<dyn Error>> {
        self.counted_pool(Arc::new(AtomicUsize::new(0)))
    }

    /// A pool that counts the connections it opens.
    fn counted_pool(&self, connections: Arc<AtomicUsize>) -> Result<Pool, Box<dyn Error>> {
        let manager = deadpool_postgres::Manager::from_config(
            self.url.parse()?,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        Ok(Pool::builder(manager)
            .max_size(5)
            .post_create(Hook::sync_fn(move |_, _| {
                connections.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }))
            .build()?)
    }
}

fn migrations(files: &[(&str, &str)]) -> Result<TempDir, std::io::Error> {
    let dir = TempDir::new()?;
    for (name, content) in files {
        fs::write(dir.path().join(name), content)?;
    }
    Ok(dir)
}

fn migrator(dir: &Path) -> SchemalaneMigrator {
    SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(dir))
}

fn in_schema(dir: &Path, schema: &str) -> SchemalaneMigrator {
    SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_migrations_dir(dir),
    )
}

fn counting(runs: Arc<AtomicUsize>) -> RustMigrationExecutor {
    RustMigrationExecutor::new(move |_| {
        runs.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    })
}

/// Reports that it started, then waits to be released.
fn gated(
    runs: Arc<AtomicUsize>,
    started: Arc<Notify>,
    release: Arc<Notify>,
) -> RustMigrationExecutor {
    RustMigrationExecutor::new(move |_| {
        runs.fetch_add(1, Ordering::SeqCst);
        let (started, release) = (started.clone(), release.clone());
        Box::pin(async move {
            started.notify_one();
            release.notified().await;
            Ok(())
        })
    })
}

async fn exists(pool: &Pool, relation: &str) -> Result<bool, Box<dyn Error>> {
    Ok(pool
        .get()
        .await?
        .query_one("SELECT to_regclass($1::text) IS NOT NULL", &[&relation])
        .await?
        .get(0))
}

async fn count(pool: &Pool, relation: &str) -> Result<i64, Box<dyn Error>> {
    Ok(pool
        .get()
        .await?
        .query_one(&format!("SELECT count(*) FROM {relation}"), &[])
        .await?
        .get(0))
}
