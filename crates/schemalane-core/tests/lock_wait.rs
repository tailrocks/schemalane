//! Cancelling and bounding a run that waits for a lock another session holds, against a
//! real server.

use std::error::Error;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    CancelToken, NoopMigrationHooks, NoopMigrationObserver, SchemalaneConfig, SchemalaneError,
    SchemalaneMigrator,
};
use tempfile::TempDir;
use tokio_postgres::NoTls;

mod support;
use support::postgres;

type TestResult = Result<(), Box<dyn Error>>;

/// The longest a cancelled or timed-out wait may take here. The slice is 200 ms.
const BOUND: Duration = Duration::from_secs(5);
const HISTORY: &str = "flyway_schema_history";

#[test]
#[ignore = "requires Docker daemon"]
fn lock_wait_postgres_18() -> TestResult {
    with_postgres("18")
}

#[test]
#[ignore = "requires Docker daemon"]
fn lock_wait_postgres_19() -> TestResult {
    with_postgres("19")
}

fn with_postgres(version: &str) -> TestResult {
    let node = postgres(version).start()?;
    let url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    );
    tokio::runtime::Runtime::new()?.block_on(async {
        // The migration session holds one slot; the cancelling connection needs another.
        let runner = pool(&url, 2, "lockwait_runner")?;
        let admin = pool(&url, 4, "lockwait_admin")?;
        cancel_while_history_is_loaded(&runner, &admin).await?;
        cancel_while_a_migration_takes_the_history_lock(&runner, &admin).await?;
        cancel_while_the_advisory_lock_is_held(&runner, &admin).await?;
        timeout_on_the_history_lock(&runner, &admin).await?;
        blocked_history_write_stops_a_non_transactional_file_before_it_runs(&runner, &admin)
            .await?;
        timeout_on_the_advisory_lock(&runner, &admin).await?;
        lock_released_in_time_runs_normally(&runner, &admin).await?;
        Ok(())
    })
}

fn pool(url: &str, max_size: usize, name: &str) -> Result<Pool, Box<dyn Error>> {
    let mut config: tokio_postgres::Config = url.parse()?;
    config.application_name(name);
    let manager = deadpool_postgres::Manager::from_config(
        config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    Ok(Pool::builder(manager).max_size(max_size).build()?)
}

fn migrator(schema: &str, dir: &Path, timeout: Option<Duration>) -> SchemalaneMigrator {
    SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_migrations_dir(dir)
            .with_advisory_lock_id(Some(advisory_key(schema)))
            .with_lock_wait_timeout(timeout),
    )
}

/// One key per schema, so the cases cannot block each other.
fn advisory_key(schema: &str) -> i64 {
    schema
        .bytes()
        .fold(7, |key, byte| key * 31 + i64::from(byte))
}

fn files(files: &[(&str, &str)]) -> Result<TempDir, Box<dyn Error>> {
    let dir = TempDir::new()?;
    for (name, sql) in files {
        fs::write(dir.path().join(name), sql)?;
    }
    Ok(dir)
}

async fn history_rows(admin: &Pool, schema: &str) -> Result<Vec<(String, bool)>, Box<dyn Error>> {
    let client = admin.get().await?;
    let rows = client
        .query(
            &format!("SELECT script, success FROM {schema}.{HISTORY} ORDER BY installed_rank"),
            &[],
        )
        .await?;
    Ok(rows.iter().map(|row| (row.get(0), row.get(1))).collect())
}

fn applied(scripts: &[&str]) -> Vec<(String, bool)> {
    scripts
        .iter()
        .map(|script| ((*script).to_owned(), true))
        .collect()
}

async fn table_exists(admin: &Pool, qualified: &str) -> Result<bool, Box<dyn Error>> {
    let client = admin.get().await?;
    Ok(client
        .query_one("SELECT to_regclass($1) IS NOT NULL", &[&qualified])
        .await?
        .get(0))
}

/// Backends of the migration pool that are waiting for a lock right now.
async fn lock_waiters(admin: &Pool, application: &str) -> Result<i64, Box<dyn Error>> {
    let client = admin.get().await?;
    Ok(client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity
             WHERE application_name = $1 AND wait_event_type = 'Lock'",
            &[&application],
        )
        .await?
        .get(0))
}

/// Creates the history table with `V1` applied, then leaves `V2` pending.
async fn with_v1_applied(runner: &Pool, schema: &str, v2: &str) -> Result<TempDir, Box<dyn Error>> {
    let dir = files(&[("V1__a.sql", &format!("CREATE TABLE {schema}.a(id int)"))])?;
    migrator(schema, dir.path(), None).up(runner).await?;
    fs::write(dir.path().join("V2__b.sql"), v2)?;
    Ok(dir)
}

/// A pooled session that keeps `lock` on the history table until `release`.
struct Holder {
    client: deadpool_postgres::Object,
    pid: i32,
}

impl Holder {
    async fn lock_history(admin: &Pool, schema: &str, mode: &str) -> Result<Self, Box<dyn Error>> {
        let client = admin.get().await?;
        let pid = client
            .query_one("SELECT pg_backend_pid()", &[])
            .await?
            .get(0);
        client
            .batch_execute(&format!(
                "BEGIN; LOCK TABLE {schema}.{HISTORY} IN {mode} MODE"
            ))
            .await?;
        Ok(Self { client, pid })
    }

    async fn release(self) -> TestResult {
        self.client.batch_execute("ROLLBACK").await?;
        Ok(())
    }
}

/// Fires `token` once a run has been seen waiting for a lock, and returns how long the run
/// took to end after that.
async fn cancel_blocked_run(
    migrator: SchemalaneMigrator,
    runner: &Pool,
    token: &CancelToken,
) -> Result<(SchemalaneError, Duration), Box<dyn Error>> {
    let handle = {
        let (runner, token) = (runner.clone(), token.clone());
        tokio::spawn(async move {
            migrator
                .up_with_hooks(&runner, &NoopMigrationObserver, &NoopMigrationHooks, &token)
                .await
        })
    };
    // Let the wait be real: a run that has not blocked yet would prove nothing.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(!handle.is_finished(), "the run must be blocked on the lock");
    let fired = Instant::now();
    token.cancel();
    let result = tokio::time::timeout(BOUND, handle)
        .await
        .expect("a cancelled lock wait must end within the bound")?;
    let error = result.expect_err("the cancelled run fails");
    Ok((error, fired.elapsed()))
}

async fn no_backend_waits(admin: &Pool) -> TestResult {
    let mut waiting = lock_waiters(admin, "lockwait_runner").await?;
    for _ in 0..50 {
        if waiting == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        waiting = lock_waiters(admin, "lockwait_runner").await?;
    }
    assert_eq!(waiting, 0, "no cancelled backend may keep waiting");
    Ok(())
}

/// The run waits in `load`, before any migration starts: ACCESS SHARE behind ACCESS EXCLUSIVE.
async fn cancel_while_history_is_loaded(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = with_v1_applied(runner, "lw_load", "CREATE TABLE lw_load.b(id int)").await?;
    let holder = Holder::lock_history(admin, "lw_load", "ACCESS EXCLUSIVE").await?;
    let token = CancelToken::new();
    let (error, took) =
        cancel_blocked_run(migrator("lw_load", dir.path(), None), runner, &token).await?;
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 0 }),
        "{error}"
    );
    assert!(took < BOUND, "{took:?}");
    no_backend_waits(admin).await?;
    holder.release().await?;
    assert_eq!(
        history_rows(admin, "lw_load").await?,
        applied(&["V1__a.sql"])
    );
    assert!(!table_exists(admin, "lw_load.b").await?);
    migrator("lw_load", dir.path(), None).up(runner).await?;
    assert_eq!(
        history_rows(admin, "lw_load").await?,
        applied(&["V1__a.sql", "V2__b.sql"])
    );
    Ok(())
}

/// The run waits for the write lock a transactional migration takes before its history row.
async fn cancel_while_a_migration_takes_the_history_lock(
    runner: &Pool,
    admin: &Pool,
) -> TestResult {
    let dir = with_v1_applied(runner, "lw_write", "CREATE TABLE lw_write.b(id int)").await?;
    let holder = Holder::lock_history(admin, "lw_write", "SHARE UPDATE EXCLUSIVE").await?;
    let token = CancelToken::new();
    let (error, took) =
        cancel_blocked_run(migrator("lw_write", dir.path(), None), runner, &token).await?;
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 0 }),
        "{error}"
    );
    assert!(took < BOUND, "{took:?}");
    no_backend_waits(admin).await?;
    holder.release().await?;
    assert_eq!(
        history_rows(admin, "lw_write").await?,
        applied(&["V1__a.sql"])
    );
    assert!(
        !table_exists(admin, "lw_write.b").await?,
        "the cancelled migration must roll back"
    );
    migrator("lw_write", dir.path(), None).up(runner).await?;
    assert_eq!(
        history_rows(admin, "lw_write").await?,
        applied(&["V1__a.sql", "V2__b.sql"])
    );
    Ok(())
}

async fn cancel_while_the_advisory_lock_is_held(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = files(&[("V1__a.sql", "CREATE TABLE lw_adv.a(id int)")])?;
    let holder = admin.get().await?;
    holder
        .execute("SELECT pg_advisory_lock($1)", &[&advisory_key("lw_adv")])
        .await?;
    let token = CancelToken::new();
    let (error, took) =
        cancel_blocked_run(migrator("lw_adv", dir.path(), None), runner, &token).await?;
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 0 }),
        "{error}"
    );
    assert!(took < BOUND, "{took:?}");
    holder
        .execute("SELECT pg_advisory_unlock($1)", &[&advisory_key("lw_adv")])
        .await?;
    assert!(!table_exists(admin, "lw_adv.a").await?);
    migrator("lw_adv", dir.path(), None).up(runner).await?;
    assert_eq!(
        history_rows(admin, "lw_adv").await?,
        applied(&["V1__a.sql"])
    );
    Ok(())
}

/// `up` has no token; the timeout alone ends both history waits, names the holder, and
/// leaves nothing behind.
async fn timeout_on_the_history_lock(runner: &Pool, admin: &Pool) -> TestResult {
    for (schema, mode) in [
        ("lw_to_load", "ACCESS EXCLUSIVE"),
        ("lw_to_write", "SHARE UPDATE EXCLUSIVE"),
    ] {
        let dir =
            with_v1_applied(runner, schema, &format!("CREATE TABLE {schema}.b(id int)")).await?;
        let holder = Holder::lock_history(admin, schema, mode).await?;
        let started = Instant::now();
        let error = migrator(schema, dir.path(), Some(Duration::from_millis(500)))
            .up(runner)
            .await
            .expect_err("the lock stays held");
        let took = started.elapsed();
        let SchemalaneError::LockWaitTimeout {
            lock,
            timeout,
            blocked_by,
        } = &error
        else {
            panic!("expected LockWaitTimeout, got {error}");
        };
        assert!(lock.contains(HISTORY), "{error}");
        assert_eq!(*timeout, Duration::from_millis(500));
        assert!(blocked_by.contains(&holder.pid.to_string()), "{error}");
        assert!(
            took >= Duration::from_millis(500) && took < BOUND,
            "{took:?}"
        );
        no_backend_waits(admin).await?;
        holder.release().await?;
        assert_eq!(history_rows(admin, schema).await?, applied(&["V1__a.sql"]));
        assert!(!table_exists(admin, &format!("{schema}.b")).await?);
        migrator(schema, dir.path(), None).up(runner).await?;
        assert_eq!(
            history_rows(admin, schema).await?,
            applied(&["V1__a.sql", "V2__b.sql"])
        );
    }
    Ok(())
}

/// A non-transactional file writes its history row after it ran, so a history write that is
/// already blocked must stop the run before the file's effects, for a configured timeout and
/// for a token alike (neither depends on the older delegated-owner timeout).
async fn blocked_history_write_stops_a_non_transactional_file_before_it_runs(
    runner: &Pool,
    admin: &Pool,
) -> TestResult {
    let schema = "lw_pre";
    let index = format!("{schema}.lw_pre_idx");
    let dir = with_v1_applied(
        runner,
        schema,
        &format!("CREATE INDEX CONCURRENTLY lw_pre_idx ON {schema}.a(id)"),
    )
    .await?;
    let holder = Holder::lock_history(admin, schema, "SHARE UPDATE EXCLUSIVE").await?;

    let error = tokio::time::timeout(
        BOUND,
        migrator(schema, dir.path(), Some(Duration::from_millis(500))).up(runner),
    )
    .await
    .expect("the blocked history write must stop the run before the file runs")
    .expect_err("the lock stays held");
    assert!(
        matches!(error, SchemalaneError::LockWaitTimeout { .. }),
        "{error}"
    );
    assert!(!table_exists(admin, &index).await?, "the file must not run");

    let token = CancelToken::new();
    let (error, took) =
        cancel_blocked_run(migrator(schema, dir.path(), None), runner, &token).await?;
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 0 }),
        "{error}"
    );
    assert!(took < BOUND, "{took:?}");
    assert!(!table_exists(admin, &index).await?, "the file must not run");
    no_backend_waits(admin).await?;

    holder.release().await?;
    assert_eq!(history_rows(admin, schema).await?, applied(&["V1__a.sql"]));
    migrator(schema, dir.path(), None).up(runner).await?;
    assert_eq!(
        history_rows(admin, schema).await?,
        applied(&["V1__a.sql", "V2__b.sql"])
    );
    assert!(table_exists(admin, &index).await?);
    Ok(())
}

async fn timeout_on_the_advisory_lock(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = files(&[("V1__a.sql", "CREATE TABLE lw_adv_to.a(id int)")])?;
    let holder = admin.get().await?;
    let pid: i32 = holder
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    holder
        .execute("SELECT pg_advisory_lock($1)", &[&advisory_key("lw_adv_to")])
        .await?;
    let started = Instant::now();
    let error = migrator("lw_adv_to", dir.path(), Some(Duration::from_millis(500)))
        .up(runner)
        .await
        .expect_err("the advisory lock stays held");
    let took = started.elapsed();
    let SchemalaneError::LockWaitTimeout {
        lock, blocked_by, ..
    } = &error
    else {
        panic!("expected LockWaitTimeout, got {error}");
    };
    assert!(lock.contains("advisory"), "{error}");
    assert!(blocked_by.contains(&pid.to_string()), "{error}");
    assert!(
        took >= Duration::from_millis(500) && took < BOUND,
        "{took:?}"
    );
    holder
        .execute(
            "SELECT pg_advisory_unlock($1)",
            &[&advisory_key("lw_adv_to")],
        )
        .await?;
    assert!(!table_exists(admin, "lw_adv_to.a").await?);
    migrator("lw_adv_to", dir.path(), None).up(runner).await?;
    assert_eq!(
        history_rows(admin, "lw_adv_to").await?,
        applied(&["V1__a.sql"])
    );
    Ok(())
}

/// A holder that lets go inside the timeout does not fail the run.
async fn lock_released_in_time_runs_normally(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = with_v1_applied(runner, "lw_ok", "CREATE TABLE lw_ok.b(id int)").await?;
    let holder = Holder::lock_history(admin, "lw_ok", "SHARE UPDATE EXCLUSIVE").await?;
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(700)).await;
        holder.release().await.map_err(|error| error.to_string())
    });
    let migrator = migrator("lw_ok", dir.path(), Some(Duration::from_secs(20)));
    migrator.up(runner).await?;
    release
        .await?
        .map_err(|error| -> Box<dyn Error> { error.into() })?;
    assert_eq!(
        history_rows(admin, "lw_ok").await?,
        applied(&["V1__a.sql", "V2__b.sql"])
    );
    Ok(())
}
