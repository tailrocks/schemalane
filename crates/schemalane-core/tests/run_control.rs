//! Hooks, backend pid and cancellation of `up_with_hooks` against a real server.

use std::error::Error;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    BackendInfo, CancelFailed, CancelToken, HookError, MigrationFinished, MigrationHooks,
    MigrationInfo, MigrationObserver, MigrationStarted, NoopMigrationHooks, RustMigrationExecutor,
    SchemalaneConfig, SchemalaneError, SchemalaneMigrator, SqlStatementFailed,
    SqlStatementFinished, SqlStatementStarted,
};
use tempfile::TempDir;
use tokio_postgres::{Client, NoTls, Transaction};

mod support;
use support::postgres;

type TestResult = Result<(), Box<dyn Error>>;

#[test]
#[ignore = "requires Docker daemon"]
fn run_control_postgres_18() -> TestResult {
    with_postgres("18")
}

#[test]
#[ignore = "requires Docker daemon"]
fn run_control_postgres_19() -> TestResult {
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
        let runner = pool(&url, 2, "runner")?;
        let admin = pool(&url, 4, "admin")?;
        refused_entry_stops_the_run_and_resumes(&runner, &admin).await?;
        refused_commit_leaves_no_object_and_no_row(&runner, &admin).await?;
        pid_is_the_session_that_ran_the_migration(&runner, &admin).await?;
        cancel_between_entries_stops_before_the_next(&runner, &admin).await?;
        cancel_during_a_statement_rolls_back(&runner, &admin).await?;
        cancelled_token_never_starts_a_migration(&runner, &admin).await?;
        commit_guard_refuses_files_it_cannot_guard(&runner, &admin).await?;
        token_fired_between_statements_stops_the_file(&runner, &admin).await?;
        token_fired_between_statements_of_a_non_transactional_file(&runner, &admin).await?;
        cancel_inside_before_commit_is_cancelled_not_refused(&runner, &admin).await?;
        cancelled_index_build_leaves_an_invalid_index(&runner, &admin).await?;
        unsendable_cancel_is_reported(&runner, &admin).await?;
        a_pool_of_one_is_refused(&url, &admin).await?;
        runs_sharing_a_small_pool_do_not_deadlock(&runner, &admin).await?;
        commit_hook_that_swallows_an_error_is_not_a_success(&runner, &admin).await?;
        rust_migration_that_committed_before_cancel_records_a_failed_row(&runner, &admin).await?;
        token_fired_before_a_rust_executor_starts_never_runs_it(&runner, &admin).await?;
        token_fired_in_the_statement_start_callback_sends_nothing(&runner, &admin).await?;
        random_cancels_never_leave_a_row(&runner, &admin).await?;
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

fn target(schema: &str, dir: &Path) -> SchemalaneMigrator {
    SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_migrations_dir(dir),
    )
}

fn migrations(files: &[(&str, &str)]) -> Result<TempDir, Box<dyn Error>> {
    let dir = TempDir::new()?;
    for (name, sql) in files {
        fs::write(dir.path().join(name), sql)?;
    }
    Ok(dir)
}

async fn history_scripts(admin: &Pool, schema: &str) -> Result<Vec<String>, Box<dyn Error>> {
    let client = admin.get().await?;
    let exists: bool = client
        .query_one(
            "SELECT to_regclass($1) IS NOT NULL",
            &[&format!("{schema}.flyway_schema_history")],
        )
        .await?
        .get(0);
    if !exists {
        return Ok(Vec::new());
    }
    let rows = client
        .query(
            &format!("SELECT script FROM {schema}.flyway_schema_history WHERE success ORDER BY installed_rank"),
            &[],
        )
        .await?;
    Ok(rows.iter().map(|row| row.get(0)).collect())
}

/// Every history row, successful or failed, in installed order.
async fn history_rows(admin: &Pool, schema: &str) -> Result<Vec<(String, bool)>, Box<dyn Error>> {
    let client = admin.get().await?;
    let exists: bool = client
        .query_one(
            "SELECT to_regclass($1) IS NOT NULL",
            &[&format!("{schema}.flyway_schema_history")],
        )
        .await?
        .get(0);
    if !exists {
        return Ok(Vec::new());
    }
    let rows = client
        .query(
            &format!(
                "SELECT script, success FROM {schema}.flyway_schema_history ORDER BY installed_rank"
            ),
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

/// A rolled-back run left no row of any kind, so a plain `up` applies what is left.
async fn plain_up_succeeds(
    runner: &Pool,
    admin: &Pool,
    migrator: &SchemalaneMigrator,
    schema: &str,
    expected: &[&str],
) -> TestResult {
    migrator.up(runner).await?;
    assert_eq!(history_rows(admin, schema).await?, applied(expected));
    Ok(())
}

async fn table_exists(admin: &Pool, qualified: &str) -> Result<bool, Box<dyn Error>> {
    let client = admin.get().await?;
    Ok(client
        .query_one("SELECT to_regclass($1) IS NOT NULL", &[&qualified])
        .await?
        .get(0))
}

/// Records what the hooks saw and applies the configured refusals.
#[derive(Default)]
struct Script {
    refuse_entry: Option<&'static str>,
    refuse_commit: Option<&'static str>,
    sleep_in_commit: Option<(&'static str, CancelToken)>,
    /// Runs a failing statement in the commit hook, ignores its error and returns Ok.
    swallow_error_in_commit: Option<&'static str>,
    guards: bool,
    cancel_before: Option<(&'static str, CancelToken)>,
    pids: Mutex<Vec<i32>>,
    commit_saw_history_row: Mutex<Vec<bool>>,
}

impl MigrationHooks for Script {
    async fn before_migration(
        &self,
        migration: &MigrationInfo,
        backend: &BackendInfo,
        client: &Client,
    ) -> Result<(), HookError> {
        let session_pid: i32 = client
            .query_one("SELECT pg_backend_pid()", &[])
            .await?
            .get(0);
        assert_eq!(
            session_pid, backend.pid,
            "the hook gets the session's own pid"
        );
        self.pids.lock().unwrap().push(backend.pid);
        if let Some((script, token)) = &self.cancel_before
            && migration.script == *script
        {
            token.cancel();
        }
        if self.refuse_entry == Some(migration.script.as_str()) {
            return Err("fence lost".into());
        }
        Ok(())
    }

    async fn before_commit(
        &self,
        migration: &MigrationInfo,
        transaction: &Transaction<'_>,
    ) -> Result<(), HookError> {
        // The history row of this very migration is already written in this transaction.
        let row = transaction
            .query_one(
                "SELECT count(*) FROM flyway_schema_history WHERE script = $1",
                &[&migration.script],
            )
            .await;
        self.commit_saw_history_row
            .lock()
            .unwrap()
            .push(matches!(row, Ok(ref row) if row.get::<_, i64>(0) == 1));
        if let Some((script, token)) = &self.sleep_in_commit
            && migration.script == *script
        {
            // The token fires while the hook runs its own statement.
            token.cancel();
            transaction.batch_execute("SELECT pg_sleep(30)").await?;
        }
        if self.swallow_error_in_commit == Some(migration.script.as_str()) {
            let _ = transaction.batch_execute("SELECT 1/0").await;
        }
        if self.refuse_commit == Some(migration.script.as_str()) {
            return Err("lease proof failed".into());
        }
        Ok(())
    }

    fn guards_commit(&self) -> bool {
        self.guards
    }
}

#[derive(Default)]
struct Events {
    started: Mutex<Vec<(String, i32)>>,
    finished: Mutex<Vec<(String, i32)>>,
    /// Fires the token when that statement (file, one-based index) finishes.
    fire_after_statement: Option<(&'static str, usize, CancelToken)>,
    /// Fires the token in the start callback of that statement (file, one-based index).
    fire_at_statement_start: Option<(&'static str, usize, CancelToken)>,
    /// Fires the token in the started callback of that migration.
    fire_at_migration_start: Option<(&'static str, CancelToken)>,
    failed_statements: Mutex<Vec<(usize, String)>>,
    cancel_failed: Mutex<Vec<String>>,
}

impl MigrationObserver for Events {
    fn on_migration_start(&self, event: &MigrationStarted) {
        if let Some((script, token)) = &self.fire_at_migration_start
            && event.migration.script == *script
        {
            token.cancel();
        }
        self.started
            .lock()
            .unwrap()
            .push((event.migration.script.clone(), event.backend_pid));
    }
    fn on_sql_statement_start(&self, event: &SqlStatementStarted) {
        if let Some((script, index, token)) = &self.fire_at_statement_start
            && event.migration.script == *script
            && event.statement_index == *index
        {
            token.cancel();
        }
    }
    fn on_sql_statement_failed(&self, event: &SqlStatementFailed) {
        self.failed_statements
            .lock()
            .unwrap()
            .push((event.statement_index, event.error.clone()));
    }
    fn on_sql_statement_finish(&self, event: &SqlStatementFinished) {
        if let Some((script, index, token)) = &self.fire_after_statement
            && event.migration.script == *script
            && event.statement_index == *index
        {
            token.cancel();
        }
    }
    fn on_cancel_failed(&self, event: &CancelFailed) {
        self.cancel_failed.lock().unwrap().push(event.error.clone());
    }
    fn on_migration_finish(&self, event: &MigrationFinished) {
        self.finished
            .lock()
            .unwrap()
            .push((event.migration.script.clone(), event.backend_pid));
    }
}

async fn refused_entry_stops_the_run_and_resumes(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = migrations(&[
        ("V1__a.sql", "CREATE TABLE refuse_entry.a(id int)"),
        ("V2__b.sql", "CREATE TABLE refuse_entry.b(id int)"),
        ("V3__c.sql", "CREATE TABLE refuse_entry.c(id int)"),
    ])?;
    let migrator = target("refuse_entry", dir.path());
    let events = Events::default();
    let hooks = Script {
        refuse_entry: Some("V2__b.sql"),
        ..Script::default()
    };
    let error = migrator
        .up_with_hooks(runner, &events, &hooks, &CancelToken::new())
        .await
        .expect_err("the hook refuses V2");
    assert!(
        matches!(&error, SchemalaneError::HookRefused { script, .. } if script == "V2__b.sql"),
        "{error}"
    );
    assert_eq!(history_scripts(admin, "refuse_entry").await?, ["V1__a.sql"]);
    assert!(!table_exists(admin, "refuse_entry.b").await?);
    assert!(
        !table_exists(admin, "refuse_entry.c").await?,
        "V3 must not start after a refusal"
    );
    let started: Vec<_> = events
        .started
        .lock()
        .unwrap()
        .iter()
        .map(|(s, _)| s.clone())
        .collect();
    assert_eq!(
        started,
        ["V1__a.sql"],
        "a refused entry emits no started event"
    );

    // The refusal is not recorded anywhere: an accepting run finishes the rest.
    let report = migrator
        .up_with_hooks(runner, &events, &NoopMigrationHooks, &CancelToken::new())
        .await?;
    assert_eq!(report.applied.len(), 2);
    assert_eq!(
        history_scripts(admin, "refuse_entry").await?,
        ["V1__a.sql", "V2__b.sql", "V3__c.sql"]
    );
    Ok(())
}

async fn refused_commit_leaves_no_object_and_no_row(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = migrations(&[
        ("V1__a.sql", "CREATE TABLE refuse_commit.a(id int)"),
        (
            "V2__b.sql",
            "CREATE TABLE refuse_commit.b(id int); INSERT INTO refuse_commit.b VALUES (1)",
        ),
    ])?;
    let migrator = target("refuse_commit", dir.path());
    let hooks = Script {
        refuse_commit: Some("V2__b.sql"),
        guards: true,
        ..Script::default()
    };
    let error = migrator
        .up_with_hooks(runner, &Events::default(), &hooks, &CancelToken::new())
        .await
        .expect_err("the commit hook refuses V2");
    assert!(
        matches!(&error, SchemalaneError::HookRefused { script, source }
            if script == "V2__b.sql" && source.to_string() == "lease proof failed"),
        "{error}"
    );
    assert_eq!(
        *hooks.commit_saw_history_row.lock().unwrap(),
        [true, true],
        "before_commit runs after the history write, inside the migration transaction"
    );
    assert_eq!(
        history_scripts(admin, "refuse_commit").await?,
        ["V1__a.sql"]
    );
    assert!(table_exists(admin, "refuse_commit.a").await?);
    assert!(
        !table_exists(admin, "refuse_commit.b").await?,
        "the refused migration must roll back"
    );
    let client = admin.get().await?;
    let failed: i64 = client
        .query_one(
            "SELECT count(*) FROM refuse_commit.flyway_schema_history WHERE NOT success",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(failed, 0, "a rolled-back migration records no failed row");

    migrator
        .up_with_hooks(
            runner,
            &Events::default(),
            &NoopMigrationHooks,
            &CancelToken::new(),
        )
        .await?;
    assert_eq!(
        history_scripts(admin, "refuse_commit").await?,
        ["V1__a.sql", "V2__b.sql"]
    );
    Ok(())
}

async fn pid_is_the_session_that_ran_the_migration(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = migrations(&[
        (
            "V1__pid.sql",
            "CREATE TABLE pid_check.builder AS SELECT pg_backend_pid() AS pid",
        ),
        (
            "V2__pid.sql",
            "INSERT INTO pid_check.builder SELECT pg_backend_pid()",
        ),
    ])?;
    let events = Events::default();
    let hooks = Script::default();
    target("pid_check", dir.path())
        .up_with_hooks(runner, &events, &hooks, &CancelToken::new())
        .await?;
    let client = admin.get().await?;
    let seen: Vec<i32> = client
        .query("SELECT pid FROM pid_check.builder ORDER BY pid", &[])
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    let pid = hooks.pids.lock().unwrap()[0];
    assert_eq!(
        seen,
        [pid, pid],
        "both files ran on the pid the hook was given"
    );
    assert_eq!(*hooks.pids.lock().unwrap(), [pid, pid]);
    for list in [&events.started, &events.finished] {
        let pids: Vec<i32> = list.lock().unwrap().iter().map(|(_, pid)| *pid).collect();
        assert_eq!(pids, [pid, pid]);
    }
    Ok(())
}

async fn cancel_between_entries_stops_before_the_next(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = migrations(&[
        ("V1__a.sql", "CREATE TABLE between.a(id int)"),
        ("V2__b.sql", "CREATE TABLE between.b(id int)"),
    ])?;
    let token = CancelToken::new();
    let hooks = Script {
        cancel_before: Some(("V2__b.sql", token.clone())),
        ..Script::default()
    };
    let migrator = target("between", dir.path());
    let error = migrator
        .up_with_hooks(runner, &Events::default(), &hooks, &token)
        .await
        .expect_err("the token fired before V2");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 1 }),
        "{error}"
    );
    assert_eq!(
        history_rows(admin, "between").await?,
        applied(&["V1__a.sql"])
    );
    assert!(!table_exists(admin, "between.b").await?);
    plain_up_succeeds(
        runner,
        admin,
        &migrator,
        "between",
        &["V1__a.sql", "V2__b.sql"],
    )
    .await
}

async fn cancel_during_a_statement_rolls_back(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = migrations(&[
        ("V1__a.sql", "CREATE TABLE midway.a(id int)"),
        (
            "V2__slow.sql",
            "CREATE TABLE midway.slow(id int); INSERT INTO midway.slow VALUES (1); SELECT pg_sleep(120)",
        ),
    ])?;
    let token = CancelToken::new();
    let migrator = target("midway", dir.path());
    let hooks = std::sync::Arc::new(Script::default());
    let handle = {
        let (runner, token, hooks) = (runner.clone(), token.clone(), hooks.clone());
        tokio::spawn(async move {
            migrator
                .up_with_hooks(&runner, &Events::default(), &*hooks, &token)
                .await
        })
    };
    let client = admin.get().await?;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let running: bool = client
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                     WHERE query LIKE '%pg_sleep(120)%' AND pid <> pg_backend_pid() AND state = 'active')",
                    &[],
                )
                .await?
                .get(0);
            if running {
                break Ok::<_, tokio_postgres::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    token.cancel();
    let error = tokio::time::timeout(Duration::from_secs(30), handle)
        .await??
        .expect_err("the statement is cancelled");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 1 }),
        "{error}"
    );
    assert_eq!(
        history_rows(admin, "midway").await?,
        applied(&["V1__a.sql"])
    );
    assert!(
        !table_exists(admin, "midway.slow").await?,
        "the cancelled migration must roll back"
    );
    fs::write(
        dir.path().join("V2__slow.sql"),
        "CREATE TABLE midway.slow(id int); INSERT INTO midway.slow VALUES (1)",
    )?;
    plain_up_succeeds(
        runner,
        admin,
        &target("midway", dir.path()),
        "midway",
        &["V1__a.sql", "V2__slow.sql"],
    )
    .await?;
    let pid = *hooks.pids.lock().unwrap().last().unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let alive: bool = client
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)",
                    &[&pid],
                )
                .await?
                .get(0);
            if !alive {
                break Ok::<_, tokio_postgres::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("no migration backend may outlive the cancelled run")?;
    Ok(())
}

async fn cancelled_token_never_starts_a_migration(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = migrations(&[("V1__a.sql", "CREATE TABLE precancelled.a(id int)")])?;
    let token = CancelToken::new();
    token.cancel();
    let migrator = target("precancelled", dir.path());
    let error = migrator
        .up_with_hooks(runner, &Events::default(), &NoopMigrationHooks, &token)
        .await
        .expect_err("a cancelled token stops the run");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 0 }),
        "{error}"
    );
    assert_eq!(history_rows(admin, "precancelled").await?, []);
    assert!(!table_exists(admin, "precancelled.a").await?);
    plain_up_succeeds(runner, admin, &migrator, "precancelled", &["V1__a.sql"]).await
}

async fn commit_guard_refuses_files_it_cannot_guard(runner: &Pool, admin: &Pool) -> TestResult {
    let guarded = Script {
        guards: true,
        ..Script::default()
    };
    let dir = migrations(&[
        ("V1__t.sql", "CREATE TABLE guard.t(id int)"),
        (
            "V2__index.sql",
            "CREATE INDEX CONCURRENTLY t_idx ON guard.t(id)",
        ),
    ])?;
    let migrator = target("guard", dir.path());
    let error = migrator
        .up_with_hooks(runner, &Events::default(), &guarded, &CancelToken::new())
        .await
        .expect_err("the commit hook cannot guard a non-transactional file");
    assert!(
        matches!(&error, SchemalaneError::Validation(message) if message.contains("V2__index.sql")),
        "{error}"
    );
    assert_eq!(
        history_scripts(admin, "guard").await?,
        Vec::<String>::new(),
        "the refusal comes before any pending file applies"
    );
    assert!(
        guarded.pids.lock().unwrap().is_empty(),
        "no hook ran for a refused run"
    );
    assert!(!table_exists(admin, "guard.t").await?);

    let dir = migrations(&[(
        "V1__commit.sql",
        "CREATE TABLE guard_commit.t(id int); COMMIT; CREATE TABLE guard_commit.u(id int)",
    )])?;
    let error = target("guard_commit", dir.path())
        .up_with_hooks(runner, &Events::default(), &guarded, &CancelToken::new())
        .await
        .expect_err("a file that ends its own transaction has no single commit to guard");
    assert!(
        matches!(&error, SchemalaneError::Validation(message) if message.contains("V1__commit.sql")),
        "{error}"
    );
    assert!(
        !table_exists(admin, "guard_commit.t").await?,
        "the refused file must not start"
    );

    // An unguarded run applies the non-transactional file.
    migrator
        .up_with_hooks(
            runner,
            &Events::default(),
            &NoopMigrationHooks,
            &CancelToken::new(),
        )
        .await?;
    assert_eq!(
        history_scripts(admin, "guard").await?,
        ["V1__t.sql", "V2__index.sql"]
    );
    Ok(())
}

async fn wait_until_active(admin: &Pool, needle: &str) -> TestResult {
    let client = admin.get().await?;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let running: bool = client
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                     WHERE query LIKE $1 AND pid <> pg_backend_pid() AND state = 'active')",
                    &[&format!("%{needle}%")],
                )
                .await?
                .get(0);
            if running {
                break Ok::<_, tokio_postgres::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    Ok(())
}

/// A token that fires after the first statements of a file must not let the file finish:
/// the cancel request reaches an idle session and is dropped, so only the check before
/// each statement stops the run.
async fn token_fired_between_statements_stops_the_file(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = migrations(&[(
        "V1__a.sql",
        "CREATE TABLE sticky.a(id int); SELECT 1; SELECT pg_sleep(30)",
    )])?;
    let token = CancelToken::new();
    let events = Events {
        fire_after_statement: Some(("V1__a.sql", 2, token.clone())),
        ..Events::default()
    };
    let started = std::time::Instant::now();
    let migrator = target("sticky", dir.path());
    let error = migrator
        .up_with_hooks(runner, &events, &Script::default(), &token)
        .await
        .expect_err("a fired token must not report success");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 0 }),
        "{error}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the sleeping statement must not start: {:?}",
        started.elapsed()
    );
    assert_eq!(history_rows(admin, "sticky").await?, []);
    assert!(!table_exists(admin, "sticky.a").await?);
    fs::write(
        dir.path().join("V1__a.sql"),
        "CREATE TABLE sticky.a(id int); SELECT 1",
    )?;
    plain_up_succeeds(runner, admin, &migrator, "sticky", &["V1__a.sql"]).await
}

/// A non-transactional file stops before its next statement; the statements that already
/// ran stay, and the failed history row marks the file for `repair`.
async fn token_fired_between_statements_of_a_non_transactional_file(
    runner: &Pool,
    admin: &Pool,
) -> TestResult {
    let dir = migrations(&[
        ("V1__t.sql", "CREATE TABLE sticky_nt.t(id int)"),
        (
            "V2__indexes.sql",
            "CREATE INDEX CONCURRENTLY first_idx ON sticky_nt.t(id); CREATE INDEX CONCURRENTLY second_idx ON sticky_nt.t(id)",
        ),
    ])?;
    let token = CancelToken::new();
    let events = Events {
        fire_after_statement: Some(("V2__indexes.sql", 1, token.clone())),
        ..Events::default()
    };
    let error = target("sticky_nt", dir.path())
        .up_with_hooks(runner, &events, &Script::default(), &token)
        .await
        .expect_err("the token fired inside V2");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 1 }),
        "{error}"
    );
    assert_eq!(history_scripts(admin, "sticky_nt").await?, ["V1__t.sql"]);
    let client = admin.get().await?;
    let indexes: Vec<String> = client
        .query(
            "SELECT indexname FROM pg_indexes WHERE schemaname = 'sticky_nt' AND indexname IN ('first_idx', 'second_idx') ORDER BY 1",
            &[],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        indexes,
        ["first_idx"],
        "the second statement must not start"
    );
    let failed: i64 = client
        .query_one(
            "SELECT count(*) FROM sticky_nt.flyway_schema_history WHERE NOT success AND script = 'V2__indexes.sql'",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(
        failed, 1,
        "a cancelled non-transactional file records a failed row"
    );
    Ok(())
}

/// The hook's own statement is interrupted by the cancel: that is a cancel, not a refusal.
async fn cancel_inside_before_commit_is_cancelled_not_refused(
    runner: &Pool,
    admin: &Pool,
) -> TestResult {
    let dir = migrations(&[("V1__a.sql", "CREATE TABLE hook_cancel.a(id int)")])?;
    let token = CancelToken::new();
    let hooks = Script {
        sleep_in_commit: Some(("V1__a.sql", token.clone())),
        guards: true,
        ..Script::default()
    };
    let migrator = target("hook_cancel", dir.path());
    let error = migrator
        .up_with_hooks(runner, &Events::default(), &hooks, &token)
        .await
        .expect_err("the hook statement is cancelled");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 0 }),
        "{error}"
    );
    assert_eq!(history_rows(admin, "hook_cancel").await?, []);
    assert!(!table_exists(admin, "hook_cancel.a").await?);
    plain_up_succeeds(runner, admin, &migrator, "hook_cancel", &["V1__a.sql"]).await
}

/// Cancelling `CREATE INDEX CONCURRENTLY` leaves an INVALID index behind and a failed
/// history row; the docs say how to find and drop it.
async fn cancelled_index_build_leaves_an_invalid_index(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = migrations(&[
        (
            "V1__slow_table.sql",
            "CREATE TABLE invalid_idx.t(id int);
             CREATE FUNCTION invalid_idx.slow(v int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $$ BEGIN PERFORM pg_sleep(0.2); RETURN v; END $$;
             INSERT INTO invalid_idx.t SELECT generate_series(1, 200)",
        ),
        (
            "V2__index.sql",
            "CREATE INDEX CONCURRENTLY t_slow_idx ON invalid_idx.t (invalid_idx.slow(id))",
        ),
    ])?;
    let token = CancelToken::new();
    let handle = {
        let (runner, token) = (runner.clone(), token.clone());
        let migrator = target("invalid_idx", dir.path());
        tokio::spawn(async move {
            migrator
                .up_with_hooks(&runner, &Events::default(), &NoopMigrationHooks, &token)
                .await
        })
    };
    wait_until_active(admin, "t_slow_idx").await?;
    token.cancel();
    let error = tokio::time::timeout(Duration::from_secs(30), handle)
        .await??
        .expect_err("the index build is cancelled");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 1 }),
        "{error}"
    );
    let client = admin.get().await?;
    let valid: Vec<bool> = client
        .query(
            "SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
             WHERE c.relname = 't_slow_idx'",
            &[],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        valid,
        [false],
        "the cancelled build leaves an invalid index"
    );
    let failed: i64 = client
        .query_one(
            "SELECT count(*) FROM invalid_idx.flyway_schema_history WHERE NOT success AND script = 'V2__index.sql'",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(failed, 1);
    Ok(())
}

/// A cancel that cannot be sent reaches the observer instead of vanishing.
async fn unsendable_cancel_is_reported(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = migrations(&[("V1__slow.sql", "SELECT pg_sleep(60)")])?;
    let token = CancelToken::new();
    let events = std::sync::Arc::new(Events::default());
    let handle = {
        let (runner, token, events) = (runner.clone(), token.clone(), events.clone());
        let migrator = target("unsendable", dir.path());
        tokio::spawn(async move {
            migrator
                .up_with_hooks(&runner, &*events, &NoopMigrationHooks, &token)
                .await
        })
    };
    wait_until_active(admin, "pg_sleep(60)").await?;
    let client = admin.get().await?;
    // The run's idle second connection is the cancel connection: close it.
    client
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE application_name = 'runner' AND state = 'idle'",
            &[],
        )
        .await?;
    token.cancel();
    tokio::time::timeout(Duration::from_secs(30), async {
        while events.cancel_failed.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the failed cancel request must be reported");
    // End the statement from outside; the run then stops as cancelled.
    client
        .execute(
            "SELECT pg_cancel_backend(pid) FROM pg_stat_activity
             WHERE application_name = 'runner' AND state = 'active'",
            &[],
        )
        .await?;
    let error = tokio::time::timeout(Duration::from_secs(30), handle)
        .await??
        .expect_err("the statement was cancelled from outside");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 0 }),
        "{error}"
    );
    Ok(())
}

/// With one connection the migration session leaves nothing for the cancel request, so the
/// run refuses to start instead of ignoring a cancel it could never send.
async fn a_pool_of_one_is_refused(url: &str, admin: &Pool) -> TestResult {
    let single = pool(url, 1, "single")?;
    let dir = migrations(&[("V1__a.sql", "CREATE TABLE single.a(id int)")])?;
    let error = target("single", dir.path())
        .up_with_hooks(
            &single,
            &Events::default(),
            &NoopMigrationHooks,
            &CancelToken::new(),
        )
        .await
        .expect_err("a pool of one cannot cancel");
    assert!(
        matches!(&error, SchemalaneError::Validation(message) if message.contains("two connections")),
        "{error}"
    );
    assert!(!table_exists(admin, "single.a").await?);
    Ok(())
}

/// Two runs that each hold one of the two pool connections must not wait for the other
/// one for ever: the pair is taken without keeping half of it while waiting.
async fn runs_sharing_a_small_pool_do_not_deadlock(runner: &Pool, admin: &Pool) -> TestResult {
    for (first, second) in [("twin", "twin"), ("twin_a", "twin_b")] {
        let dir_a = migrations(&[("V1__a.sql", &format!("CREATE TABLE {first}.a(id int)"))])?;
        let dir_b = migrations(&[("V1__a.sql", &format!("CREATE TABLE {second}.a(id int)"))])?;
        let (a, b) = (target(first, dir_a.path()), target(second, dir_b.path()));
        let (events, token) = (Events::default(), CancelToken::new());
        let (done_a, done_b) = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(
                a.up_with_hooks(runner, &events, &NoopMigrationHooks, &token),
                b.up_with_hooks(runner, &events, &NoopMigrationHooks, &token)
            )
        })
        .await
        .expect("two runs on a pool of two connections must not wait on each other");
        let applied_now = done_a?.applied.len() + done_b?.applied.len();
        assert_eq!(
            applied_now,
            if first == second { 1 } else { 2 },
            "{first}/{second}"
        );
        assert_eq!(history_rows(admin, first).await?, applied(&["V1__a.sql"]));
        assert_eq!(history_rows(admin, second).await?, applied(&["V1__a.sql"]));
    }
    Ok(())
}

/// A commit hook that handles its own SQL error and returns Ok leaves the transaction
/// aborted; PostgreSQL would answer COMMIT with a rollback, and the run must not report the
/// migration as applied.
async fn commit_hook_that_swallows_an_error_is_not_a_success(
    runner: &Pool,
    admin: &Pool,
) -> TestResult {
    let dir = migrations(&[("V1__a.sql", "CREATE TABLE swallow.a(id int)")])?;
    let events = Events::default();
    let hooks = Script {
        swallow_error_in_commit: Some("V1__a.sql"),
        guards: true,
        ..Script::default()
    };
    let migrator = target("swallow", dir.path());
    let error = migrator
        .up_with_hooks(runner, &events, &hooks, &CancelToken::new())
        .await
        .expect_err("an aborted transaction cannot be a successful migration");
    assert!(
        matches!(&error, SchemalaneError::HookRefused { script, .. } if script == "V1__a.sql"),
        "{error}"
    );
    assert!(
        events.finished.lock().unwrap().is_empty(),
        "no finished event for a rolled-back migration"
    );
    assert_eq!(history_rows(admin, "swallow").await?, []);
    assert!(!table_exists(admin, "swallow.a").await?);
    plain_up_succeeds(runner, admin, &migrator, "swallow", &["V1__a.sql"]).await
}

/// A transactional Rust executor that committed its own work and returned Ok after the token
/// fired cannot be rolled back: the run records the failed row so a retry does not repeat it.
async fn rust_migration_that_committed_before_cancel_records_a_failed_row(
    runner: &Pool,
    admin: &Pool,
) -> TestResult {
    let dir = migrations(&[("V1__s.rs", "// the body is registered in the test")])?;
    let token = CancelToken::new();
    let mut migrator = target("rust_committed", dir.path());
    migrator.register_rust_migration(
        "V1__s.rs",
        RustMigrationExecutor::transactional({
            let token = token.clone();
            move |client| {
                let token = token.clone();
                Box::pin(async move {
                    client
                        .batch_execute("CREATE TABLE rust_committed.a(id int); COMMIT")
                        .await?;
                    token.cancel();
                    Ok(())
                })
            }
        }),
    );
    let error = migrator
        .up_with_hooks(runner, &Events::default(), &NoopMigrationHooks, &token)
        .await
        .expect_err("the token fired inside the executor");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 0 }),
        "{error}"
    );
    assert!(
        table_exists(admin, "rust_committed.a").await?,
        "the executor committed its table"
    );
    assert_eq!(
        history_rows(admin, "rust_committed").await?,
        [("V1__s.rs".to_owned(), false)],
        "committed work leaves a failed row, not nothing"
    );
    Ok(())
}

/// An observer that fires the token in `on_migration_start` stops the run before the Rust
/// executor's body starts, whatever its transaction mode.
async fn token_fired_before_a_rust_executor_starts_never_runs_it(
    runner: &Pool,
    admin: &Pool,
) -> TestResult {
    for transactional in [false, true] {
        let schema = format!("rust_precancel_{transactional}");
        let dir = migrations(&[("V1__s.rs", "// the body is registered in the test")])?;
        let token = CancelToken::new();
        let ran = Arc::new(AtomicBool::new(false));
        let mut migrator = target(&schema, dir.path());
        // The closure must be written where it is passed, so its lifetimes are inferred.
        macro_rules! body {
            () => {{
                let (ran, schema) = (ran.clone(), schema.clone());
                move |client| {
                    let (ran, schema) = (ran.clone(), schema.clone());
                    Box::pin(async move {
                        ran.store(true, Ordering::SeqCst);
                        client
                            .batch_execute(&format!("CREATE TABLE {schema}.a(id int)"))
                            .await
                    })
                }
            }};
        }
        migrator.register_rust_migration(
            "V1__s.rs",
            if transactional {
                RustMigrationExecutor::transactional(body!())
            } else {
                RustMigrationExecutor::new(body!())
            },
        );
        let events = Events {
            fire_at_migration_start: Some(("V1__s.rs", token.clone())),
            ..Events::default()
        };
        let error = migrator
            .up_with_hooks(runner, &events, &NoopMigrationHooks, &token)
            .await
            .expect_err("the token fired before the executor");
        assert!(
            matches!(error, SchemalaneError::Cancelled { applied: 0 }),
            "transactional {transactional}: {error}"
        );
        assert!(
            !ran.load(Ordering::SeqCst),
            "transactional {transactional}: the executor must not start"
        );
        assert_eq!(history_rows(admin, &schema).await?, []);
        assert!(!table_exists(admin, &format!("{schema}.a")).await?);
    }
    Ok(())
}

/// An observer that fires the token in `on_sql_statement_start` must stop that statement
/// before it is sent: the slow statement never reaches the server, so the server never
/// reports a cancelled statement, and the started event still gets its closing event.
async fn token_fired_in_the_statement_start_callback_sends_nothing(
    runner: &Pool,
    admin: &Pool,
) -> TestResult {
    for (schema, script, index) in [("start_tx", "V1__a.sql", 3), ("start_nt", "V2__idx.sql", 2)] {
        let dir = if schema == "start_tx" {
            migrations(&[(
                "V1__a.sql",
                "CREATE TABLE start_tx.t(id int); SELECT 1; SELECT pg_sleep(30)",
            )])?
        } else {
            migrations(&[
                ("V1__t.sql", "CREATE TABLE start_nt.t(id int)"),
                (
                    "V2__idx.sql",
                    "CREATE INDEX CONCURRENTLY first_idx ON start_nt.t(id); CREATE INDEX CONCURRENTLY second_idx ON start_nt.t(id)",
                ),
            ])?
        };
        let token = CancelToken::new();
        let events = Events {
            fire_at_statement_start: Some((script, index, token.clone())),
            ..Events::default()
        };
        let started = std::time::Instant::now();
        let error = target(schema, dir.path())
            .up_with_hooks(runner, &events, &NoopMigrationHooks, &token)
            .await
            .expect_err("the token fired at the start of the last statement");
        let applied_before = usize::from(schema == "start_nt");
        assert!(
            matches!(&error, SchemalaneError::Cancelled { applied } if *applied == applied_before),
            "{schema}: {error}"
        );
        assert!(started.elapsed() < Duration::from_secs(20), "{schema}");
        let failed = events.failed_statements.lock().unwrap().clone();
        assert!(
            matches!(failed.as_slice(), [(i, message)]
                if *i == index && message.contains("Cancelled") && !message.contains("canceling statement")),
            "{schema}: the statement must close without a server round trip: {failed:?}"
        );
    }
    assert_eq!(history_rows(admin, "start_tx").await?, []);
    assert_eq!(
        history_rows(admin, "start_nt").await?,
        [
            ("V1__t.sql".to_owned(), true),
            ("V2__idx.sql".to_owned(), false)
        ]
    );
    let client = admin.get().await?;
    let second: bool = client
        .query_one("SELECT to_regclass('start_nt.second_idx') IS NOT NULL", &[])
        .await?
        .get(0);
    assert!(!second, "the second statement must never be sent");
    Ok(())
}

/// Fires the token at an unpredictable point of a transactional file, many times, and checks
/// the same invariant every time: the run either completes with its success row, or returns
/// `Cancelled` with no table and no history row of any kind, and a plain `up` then applies the
/// file. The cancel request must never land on a bookkeeping query and turn a rollback into a
/// failed row.
async fn random_cancels_never_leave_a_row(runner: &Pool, admin: &Pool) -> TestResult {
    const SQL_RUNS: usize = 200;
    const RUST_RUNS: usize = 100;
    let seed = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
            % u128::from(u64::MAX),
    )? | 1;
    let mut rng = Rng(seed);
    let (mut cancelled, mut completed) = (0usize, 0usize);
    for run in 0..SQL_RUNS + RUST_RUNS {
        let rust = run >= SQL_RUNS;
        let schema = format!("stress_{run}");
        let context = format!("seed {seed}, run {run}, rust {rust}");
        let dir = if rust {
            migrations(&[("V1__s.rs", "// the body is registered in the test")])?
        } else {
            let sql = format!(
                "CREATE TABLE {schema}.a(id int); SELECT pg_sleep(0.003); SELECT 1; SELECT pg_sleep(0.003); SELECT 2"
            );
            migrations(&[("V1__s.sql", &sql)])?
        };
        let mut migrator = target(&schema, dir.path());
        let script = if rust { "V1__s.rs" } else { "V1__s.sql" };
        if rust {
            let schema = schema.clone();
            migrator.register_rust_migration(
                script,
                RustMigrationExecutor::transactional(move |client| {
                    let schema = schema.clone();
                    Box::pin(async move {
                        client
                            .batch_execute(&format!("CREATE TABLE {schema}.a(id int)"))
                            .await?;
                        client.batch_execute("SELECT pg_sleep(0.003)").await?;
                        client.batch_execute("SELECT 1").await?;
                        client.batch_execute("SELECT pg_sleep(0.003)").await?;
                        client.batch_execute("SELECT 2").await
                    })
                }),
            );
        }
        let token = CancelToken::new();
        // Even runs fire on a timer, odd runs right after one chosen statement; the timer
        // covers every other point, the statement hook covers the gaps between statements.
        let mut events = Events::default();
        let timer = if run % 2 == 0 || rust {
            let (token, delay) = (token.clone(), Duration::from_micros(rng.next() % 30_000));
            Some(tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                token.cancel();
            }))
        } else {
            let index = usize::try_from(rng.next() % 5)? + 1;
            events.fire_after_statement = Some(("V1__s.sql", index, token.clone()));
            None
        };
        let result = migrator
            .up_with_hooks(runner, &events, &NoopMigrationHooks, &token)
            .await;
        if let Some(timer) = timer {
            timer.abort();
        }
        match result {
            Ok(report) => {
                completed += 1;
                assert_eq!(report.applied.len(), 1, "{context}");
                assert_eq!(
                    history_rows(admin, &schema).await?,
                    applied(&[script]),
                    "{context}"
                );
                assert!(
                    table_exists(admin, &format!("{schema}.a")).await?,
                    "{context}"
                );
            }
            Err(SchemalaneError::Cancelled { applied: 0 }) => {
                cancelled += 1;
                assert_eq!(history_rows(admin, &schema).await?, [], "{context}");
                assert!(
                    !table_exists(admin, &format!("{schema}.a")).await?,
                    "{context}"
                );
                plain_up_succeeds(runner, admin, &migrator, &schema, &[script]).await?;
            }
            Err(error) => panic!("{context}: {error}"),
        }
    }
    assert!(
        cancelled >= (SQL_RUNS + RUST_RUNS) / 4,
        "the cancel points must reach the migration (seed {seed}): {cancelled} cancelled, {completed} completed"
    );
    Ok(())
}

/// xorshift64: enough randomness to pick cancel points, reproducible from the printed seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}
