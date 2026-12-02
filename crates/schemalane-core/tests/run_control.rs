//! Hooks, backend pid and cancellation of `up_with_hooks` against a real server.

use std::error::Error;
use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    BackendInfo, CancellationToken, HookError, MigrationFinished, MigrationHooks, MigrationInfo,
    MigrationObserver, MigrationStarted, NoopMigrationHooks, SchemalaneConfig, SchemalaneError,
    SchemalaneMigrator,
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
        let runner = pool(&url, 2)?;
        let admin = pool(&url, 4)?;
        refused_entry_stops_the_run_and_resumes(&runner, &admin).await?;
        refused_commit_leaves_no_object_and_no_row(&runner, &admin).await?;
        pid_is_the_session_that_ran_the_migration(&runner, &admin).await?;
        cancel_between_entries_stops_before_the_next(&runner, &admin).await?;
        cancel_during_a_statement_rolls_back(&runner, &admin).await?;
        cancelled_token_never_starts_a_migration(&runner, &admin).await?;
        commit_guard_refuses_files_it_cannot_guard(&runner, &admin).await?;
        Ok(())
    })
}

fn pool(url: &str, max_size: usize) -> Result<Pool, Box<dyn Error>> {
    let config: tokio_postgres::Config = url.parse()?;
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
    guards: bool,
    cancel_before: Option<(&'static str, CancellationToken)>,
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
}

impl MigrationObserver for Events {
    fn on_migration_start(&self, event: &MigrationStarted) {
        self.started
            .lock()
            .unwrap()
            .push((event.migration.script.clone(), event.backend_pid));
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
        .up_with_hooks(runner, &events, &hooks, &CancellationToken::new())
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
        .up_with_hooks(
            runner,
            &events,
            &NoopMigrationHooks,
            &CancellationToken::new(),
        )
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
        .up_with_hooks(
            runner,
            &Events::default(),
            &hooks,
            &CancellationToken::new(),
        )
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
            &CancellationToken::new(),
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
        .up_with_hooks(runner, &events, &hooks, &CancellationToken::new())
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
    let token = CancellationToken::new();
    let hooks = Script {
        cancel_before: Some(("V2__b.sql", token.clone())),
        ..Script::default()
    };
    let error = target("between", dir.path())
        .up_with_hooks(runner, &Events::default(), &hooks, &token)
        .await
        .expect_err("the token fired before V2");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 1 }),
        "{error}"
    );
    assert_eq!(history_scripts(admin, "between").await?, ["V1__a.sql"]);
    assert!(!table_exists(admin, "between.b").await?);
    Ok(())
}

async fn cancel_during_a_statement_rolls_back(runner: &Pool, admin: &Pool) -> TestResult {
    let dir = migrations(&[
        ("V1__a.sql", "CREATE TABLE midway.a(id int)"),
        (
            "V2__slow.sql",
            "CREATE TABLE midway.slow(id int); INSERT INTO midway.slow VALUES (1); SELECT pg_sleep(120)",
        ),
    ])?;
    let token = CancellationToken::new();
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
    assert_eq!(history_scripts(admin, "midway").await?, ["V1__a.sql"]);
    assert!(
        !table_exists(admin, "midway.slow").await?,
        "the cancelled migration must roll back"
    );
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
    let token = CancellationToken::new();
    token.cancel();
    let error = target("precancelled", dir.path())
        .up_with_hooks(runner, &Events::default(), &NoopMigrationHooks, &token)
        .await
        .expect_err("a cancelled token stops the run");
    assert!(
        matches!(error, SchemalaneError::Cancelled { applied: 0 }),
        "{error}"
    );
    assert_eq!(
        history_scripts(admin, "precancelled").await?,
        Vec::<String>::new()
    );
    assert!(!table_exists(admin, "precancelled.a").await?);
    Ok(())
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
        .up_with_hooks(
            runner,
            &Events::default(),
            &guarded,
            &CancellationToken::new(),
        )
        .await
        .expect_err("the commit hook cannot guard a non-transactional file");
    assert!(
        matches!(&error, SchemalaneError::Validation(message) if message.contains("V2__index.sql")),
        "{error}"
    );
    assert_eq!(history_scripts(admin, "guard").await?, ["V1__t.sql"]);
    assert_eq!(*guarded.commit_saw_history_row.lock().unwrap(), [true]);

    let dir = migrations(&[(
        "V1__commit.sql",
        "CREATE TABLE guard_commit.t(id int); COMMIT; CREATE TABLE guard_commit.u(id int)",
    )])?;
    let error = target("guard_commit", dir.path())
        .up_with_hooks(
            runner,
            &Events::default(),
            &guarded,
            &CancellationToken::new(),
        )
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
            &CancellationToken::new(),
        )
        .await?;
    assert_eq!(
        history_scripts(admin, "guard").await?,
        ["V1__t.sql", "V2__index.sql"]
    );
    Ok(())
}
