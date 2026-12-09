//! Which relation lock each history operation takes, against a real server.
//!
//! The discriminator is `pg_locks`, never the clock: a blocked read or write is reported
//! with the lock mode it is waiting for, and the safety timeout only ends a hung test.

use std::error::Error;
use std::fs;
use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::time::Duration;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use futures_util::future::{Either, select};
use schemalane_core::{
    BackendInfo, CancelToken, HookError, MigrationHooks, NoopMigrationObserver, SchemalaneConfig,
    SchemalaneError, SchemalaneMigrator,
};
use tempfile::TempDir;
use tokio_postgres::NoTls;

#[path = "support/lock_probe.rs"]
mod lock_probe;
mod support;
use lock_probe::wait_for_lock;
use support::postgres;

type TestResult = Result<(), Box<dyn Error + 'static>>;

const RUNNER_APP: &str = "hl_runner";
const SAFETY: Duration = Duration::from_secs(30);

fn history(schema: &str) -> String {
    format!("{schema}.flyway_schema_history")
}

fn url(node: &testcontainers::Container<testcontainers::GenericImage>) -> TestResultOf<String> {
    Ok(format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    ))
}

type TestResultOf<T> = Result<T, Box<dyn Error + 'static>>;

fn pool(config: tokio_postgres::Config, size: usize) -> TestResultOf<Pool> {
    let manager = deadpool_postgres::Manager::from_config(
        config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    Ok(Pool::builder(manager).max_size(size).build()?)
}

struct Pools {
    admin: Pool,
    runner: Pool,
}

fn pools(url: &str) -> TestResultOf<Pools> {
    let mut admin: tokio_postgres::Config = url.parse()?;
    admin.application_name("hl_admin");
    let mut runner: tokio_postgres::Config = url.parse()?;
    runner
        .user("history_runner")
        .password("runner")
        .application_name(RUNNER_APP)
        .options("-c search_path=pg_catalog");
    Ok(Pools {
        admin: pool(admin, 6)?,
        runner: pool(runner, 2)?,
    })
}

async fn provision_roles(admin: &Pool) -> TestResult {
    admin
        .get()
        .await?
        .batch_execute(
            "CREATE ROLE history_runner LOGIN PASSWORD 'runner';
             CREATE ROLE hostile_history_owner NOLOGIN;
             CREATE ROLE settable_history_owner NOLOGIN;
             CREATE ROLE no_set_history_owner NOLOGIN;
             GRANT settable_history_owner TO history_runner WITH SET TRUE;
             GRANT no_set_history_owner TO history_runner WITH SET FALSE;",
        )
        .await?;
    Ok(())
}

fn migrations(pending: bool) -> TestResultOf<TempDir> {
    let dir = TempDir::new()?;
    fs::write(dir.path().join("V1__base.sql"), "SELECT 1;")?;
    if pending {
        fs::write(dir.path().join("V2__next.sql"), "SELECT 2;")?;
    }
    Ok(dir)
}

fn migrator(
    schema: &str,
    dir: &Path,
    delegated: bool,
    configure: impl FnOnce(SchemalaneConfig) -> SchemalaneConfig,
) -> SchemalaneMigrator {
    SchemalaneMigrator::new(configure(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_allow_delegated_history_owner(delegated)
            .with_migrations_dir(dir),
    ))
}

/// A schema owned by the runner whose history holds `V1` only.
async fn runner_schema(pools: &Pools, schema: &str) -> TestResult {
    pools
        .admin
        .get()
        .await?
        .batch_execute(&format!(
            "CREATE SCHEMA {schema} AUTHORIZATION history_runner"
        ))
        .await?;
    let only_v1 = migrations(false)?;
    migrator(schema, only_v1.path(), false, |c| c)
        .up(&pools.runner)
        .await?;
    Ok(())
}

/// A session that keeps `mode` on the history relation until it is released.
struct Holder {
    client: deadpool_postgres::Client,
    pid: i32,
}

impl Holder {
    async fn lock(
        admin: &Pool,
        schema: &str,
        mode: &str,
        catalog_mode: &str,
    ) -> TestResultOf<Self> {
        let client = admin.get().await?;
        let pid: i32 = client
            .query_one("SELECT pg_catalog.pg_backend_pid()", &[])
            .await?
            .get(0);
        client
            .batch_execute(&format!(
                "BEGIN; LOCK TABLE ONLY {} IN {mode} MODE",
                history(schema)
            ))
            .await?;
        wait_for_lock(admin, &history(schema), catalog_mode, true).await?;
        Ok(Self { client, pid })
    }

    async fn release(self) -> TestResult {
        self.client.batch_execute("ROLLBACK").await?;
        Ok(())
    }
}

/// The mode the runner is waiting for on the history relation, if it waits.
async fn runner_wait(admin: &Pool, schema: &str) -> TestResultOf<Option<String>> {
    let row = admin
        .get()
        .await?
        .query_opt(
            "SELECT l.mode || ' (' || a.query || ')' FROM pg_catalog.pg_locks l
             JOIN pg_catalog.pg_stat_activity a ON a.pid OPERATOR(pg_catalog.=) l.pid
             WHERE a.application_name OPERATOR(pg_catalog.=) $1
               AND l.relation OPERATOR(pg_catalog.=) pg_catalog.to_regclass($2)
               AND NOT l.granted",
            &[&RUNNER_APP, &history(schema)],
        )
        .await?;
    Ok(row.map(|row| row.get(0)))
}

/// Runs `call` and fails at once, naming the mode, when the runner starts waiting for a
/// history lock. A call that finishes first is returned whole.
async fn guarded<T>(
    pools: &Pools,
    schema: &str,
    what: &str,
    call: impl Future<Output = T>,
) -> TestResultOf<T> {
    let watcher = async {
        loop {
            if let Ok(Some(mode)) = runner_wait(&pools.admin, schema).await {
                return mode;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let call = pin!(call);
    let watcher = pin!(watcher);
    match tokio::time::timeout(SAFETY, select(call, watcher)).await {
        Ok(Either::Left((value, _))) => Ok(value),
        Ok(Either::Right((mode, _))) => {
            Err(format!("{what} waits for {mode} on the history relation").into())
        }
        Err(_) => Err(format!("{what} neither finished nor waited for a lock").into()),
    }
}

fn ok<T>(what: &str, result: Result<T, SchemalaneError>) -> T {
    match result {
        Ok(value) => value,
        Err(error) => panic!("{what} failed: {error} ({error:?})"),
    }
}

/// `status`, `validate` and `plan_up` as the owner while `holder_mode` is held.
async fn owner_reads_pass(pools: &Pools, schema: &str, m: &SchemalaneMigrator) -> TestResult {
    let status = guarded(pools, schema, "status", m.status(&pools.runner)).await?;
    let status = ok("status", status);
    assert_eq!((status.summary.success, status.summary.pending), (1, 0));
    let validated = guarded(pools, schema, "validate", m.validate(&pools.runner)).await?;
    let validated = ok("validate", validated);
    assert_eq!(
        (validated.summary.success, validated.summary.pending),
        (1, 0)
    );
    let plan = guarded(pools, schema, "plan_up", m.plan_up(&pools.runner)).await?;
    assert!(ok("plan_up", plan).migrations.is_empty());
    Ok(())
}

fn with_node<F, Fut>(version: &str, body: F) -> TestResult
where
    F: FnOnce(Pools) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let node = postgres(version).start()?;
    let pools = pools(&url(&node)?)?;
    tokio::runtime::Runtime::new()?.block_on(async {
        provision_roles(&pools.admin).await?;
        body(pools).await
    })
}

// T1: an owner's read takes at most ACCESS SHARE. EXCLUSIVE conflicts with every other mode.
fn owner_reads_take_at_most_access_share(version: &str) -> TestResult {
    with_node(version, |pools| async move {
        for (delegated, schema) in [(false, "hl_t1_plain"), (true, "hl_t1_delegated")] {
            let dir = migrations(false)?;
            runner_schema(&pools, schema).await?;
            let holder = Holder::lock(&pools.admin, schema, "EXCLUSIVE", "ExclusiveLock").await?;
            let m = migrator(schema, dir.path(), delegated, |c| c);
            let result = owner_reads_pass(&pools, schema, &m).await;
            holder.release().await?;
            result?;
        }
        Ok(())
    })
}

// T2 lives in the standby section below.

// T3: a foreign owner is rejected before any lock is requested. ACCESS EXCLUSIVE held by
// the holder blocks every lock the runner could request, so only a rejection can return.
// Covers status, validate, plan_up, up and fresh.
fn foreign_owner_is_rejected_before_any_lock(version: &str) -> TestResult {
    with_node(version, |pools| async move {
        for (case, owner) in [
            ("hostile", "hostile_history_owner"),
            ("no_set", "no_set_history_owner"),
            ("settable", "settable_history_owner"),
        ] {
            let schema = format!("hl_t3_{case}");
            let dir = migrations(false)?;
            runner_schema(&pools, &schema).await?;
            let privilege = lock_privilege(&pools.admin).await?;
            pools
                .admin
                .get()
                .await?
                .batch_execute(&format!(
                    "ALTER TABLE {rel} OWNER TO {owner};
                     GRANT SELECT, INSERT, {privilege} ON {rel} TO history_runner",
                    rel = history(&schema)
                ))
                .await?;
            let holder = Holder::lock(
                &pools.admin,
                &schema,
                "ACCESS EXCLUSIVE",
                "AccessExclusiveLock",
            )
            .await?;
            let m = migrator(&schema, dir.path(), false, |c| c);
            let outcome = async {
                let status = guarded(&pools, &schema, "status", m.status(&pools.runner)).await?;
                assert!(
                    matches!(status, Err(SchemalaneError::Validation(_))),
                    "{case}: status returned {status:?}"
                );
                let validate =
                    guarded(&pools, &schema, "validate", m.validate(&pools.runner)).await?;
                assert!(
                    matches!(validate, Err(SchemalaneError::Validation(_))),
                    "{case}: validate returned {validate:?}"
                );
                let plan = guarded(&pools, &schema, "plan_up", m.plan_up(&pools.runner)).await?;
                assert!(
                    matches!(plan, Err(SchemalaneError::Validation(_))),
                    "{case}: plan_up returned {plan:?}"
                );
                let up = guarded(&pools, &schema, "up", m.up(&pools.runner)).await?;
                assert!(
                    matches!(up, Err(SchemalaneError::Validation(_))),
                    "{case}: up returned {up:?}"
                );
                let fresh = guarded(&pools, &schema, "fresh", m.fresh(&pools.runner, true)).await?;
                assert!(
                    matches!(fresh, Err(SchemalaneError::Validation(_))),
                    "{case}: fresh returned {fresh:?}"
                );
                // The refused `fresh` dropped nothing.
                assert!(
                    relation_exists(&pools.admin, &history(&schema)).await?,
                    "{case}"
                );
                Ok::<(), Box<dyn Error>>(())
            }
            .await;
            holder.release().await?;
            outcome?;
        }
        Ok(())
    })
}

async fn lock_privilege(admin: &Pool) -> TestResultOf<&'static str> {
    let version: String = admin
        .get()
        .await?
        .query_one("SHOW server_version_num", &[])
        .await?
        .get(0);
    Ok(if version.parse::<i32>()? >= 170_000 {
        "MAINTAIN"
    } else {
        "DELETE"
    })
}

// T4: a genuinely delegated owner still takes ACCESS EXCLUSIVE, bounded by the history timeout.
fn delegated_owner_read_is_bounded(version: &str) -> TestResult {
    with_node(version, |pools| async move {
        let schema = "hl_t4";
        let dir = migrations(false)?;
        runner_schema(&pools, schema).await?;
        let privilege = lock_privilege(&pools.admin).await?;
        pools
            .admin
            .get()
            .await?
            .batch_execute(&format!(
                "ALTER TABLE {rel} OWNER TO settable_history_owner;
                 GRANT SELECT, INSERT, {privilege} ON {rel} TO history_runner",
                rel = history(schema)
            ))
            .await?;
        let holder = Holder::lock(&pools.admin, schema, "ACCESS SHARE", "AccessShareLock").await?;
        let m = migrator(schema, dir.path(), true, |c| {
            c.with_history_lock_timeout(Some("1s".to_owned()))
        });
        let result = m.status(&pools.runner).await;
        let pid = holder.pid;
        holder.release().await?;
        let Err(SchemalaneError::HistoryLockTimeout {
            mode, blocked_by, ..
        }) = result
        else {
            panic!("expected HistoryLockTimeout, got {result:?}");
        };
        assert_eq!(mode, "ACCESS EXCLUSIVE");
        assert!(blocked_by.contains(&pid.to_string()), "{blocked_by}");
        Ok(())
    })
}

// T5: the writers' lock follows the probed owner. ROW EXCLUSIVE conflicts with SHARE and
// above, not with SHARE UPDATE EXCLUSIVE; a SHARE UPDATE EXCLUSIVE holder stops the write.
fn writer_lock_mode_is_pinned(version: &str) -> TestResult {
    with_node(version, |pools| async move {
        for (delegated, tag) in [(false, "plain"), (true, "delegated")] {
            // (i) a ROW EXCLUSIVE holder does not stop `up`.
            let schema = format!("hl_t5_row_{tag}");
            let dir = migrations(true)?;
            runner_schema(&pools, &schema).await?;
            let holder =
                Holder::lock(&pools.admin, &schema, "ROW EXCLUSIVE", "RowExclusiveLock").await?;
            let m = migrator(&schema, dir.path(), delegated, |c| c);
            let outcome = guarded(&pools, &schema, "up", m.up(&pools.runner)).await;
            holder.release().await?;
            let report = ok("up", outcome?);
            assert_eq!((report.applied.len(), report.skipped), (1, 1), "{tag}");

            // (ii) a SHARE UPDATE EXCLUSIVE holder: the reads pass. A no-op `up` takes no history lock, so
            // the wait is the write of the pending V2, and it times out there.
            let schema = format!("hl_t5_sue_{tag}");
            runner_schema(&pools, &schema).await?;
            let holder = Holder::lock(
                &pools.admin,
                &schema,
                "SHARE UPDATE EXCLUSIVE",
                "ShareUpdateExclusiveLock",
            )
            .await?;
            let m = migrator(&schema, dir.path(), delegated, |c| {
                c.with_lock_wait_timeout(Some(Duration::from_millis(500)))
            });
            let status = match guarded(&pools, &schema, "status", m.status(&pools.runner)).await {
                Ok(status) => status,
                Err(error) => {
                    holder.release().await?;
                    return Err(error);
                }
            };
            let up = m.up(&pools.runner).await;
            let pid = holder.pid;
            holder.release().await?;
            let status = ok("status", status);
            assert_eq!(status.summary.pending, 1, "{tag}");
            let Err(SchemalaneError::LockWaitTimeout { blocked_by, .. }) = &up else {
                panic!("{tag}: expected LockWaitTimeout from the write, got {up:?}");
            };
            assert!(blocked_by.contains(&pid.to_string()), "{tag}: {blocked_by}");
            let applied: i64 = pools
                .admin
                .get()
                .await?
                .query_one(&format!("SELECT count(*) FROM {}", history(&schema)), &[])
                .await?
                .get(0);
            assert_eq!(applied, 1, "{tag}: V2 must not be recorded");
        }
        Ok(())
    })
}

// T2: on a hot standby only locks up to ROW EXCLUSIVE are allowed. The primary is stopped
// cleanly, and a second container starts on the same data directory with `standby.signal`.
fn owner_reads_work_on_a_hot_standby(version: &str) -> TestResult {
    let data = TempDir::new()?;
    let schema = "hl_t2";
    let dir = migrations(false)?;
    {
        let mut primary = postgres(version);
        primary.data_dir = Some(data.path().to_path_buf());
        let node = primary.start()?;
        let pools = pools(&url(&node)?)?;
        tokio::runtime::Runtime::new()?.block_on(async {
            provision_roles(&pools.admin).await?;
            runner_schema(&pools, schema).await
        })?;
        node.stop()?;
        node.rm()?;
    }
    let mut standby = postgres(version);
    standby.data_dir = Some(data.path().to_path_buf());
    standby.standby = true;
    let node = standby.start()?;
    let pools = pools(&url(&node)?)?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let in_recovery: bool = pools
            .admin
            .get()
            .await?
            .query_one("SELECT pg_catalog.pg_is_in_recovery()", &[])
            .await?
            .get(0);
        assert!(in_recovery, "the second container must be a standby");
        for delegated in [false, true] {
            let m = migrator(schema, dir.path(), delegated, |c| c);
            owner_reads_pass(&pools, schema, &m).await?;
            // A no-op `up` takes no history lock, so a standby (which refuses LOCK TABLE above
            // ROW EXCLUSIVE) runs it.
            let report = guarded(&pools, schema, "up", m.up(&pools.runner)).await?;
            let report = ok("up", report);
            assert_eq!(
                (report.applied.len(), report.skipped),
                (0, 1),
                "delegated={delegated}"
            );
        }
        Ok(())
    })
}

// T6: a role with TRIGGER on the history table can park CREATE TRIGGER (SHARE ROW EXCLUSIVE)
// in an open transaction. The unsafe grant is refused from the catalog before any lock is
// requested, so the run returns at once instead of waiting behind it.
fn unsafe_grant_is_refused_before_the_write_lock(version: &str) -> TestResult {
    with_node(version, |pools| async move {
        let schema = "hl_t6";
        let dir = migrations(true)?;
        runner_schema(&pools, schema).await?;
        let admin = pools.admin.get().await?;
        admin
            .batch_execute(&format!(
                "CREATE ROLE trigger_holder NOLOGIN;
                 GRANT USAGE ON SCHEMA {schema} TO trigger_holder;
                 GRANT TRIGGER ON {rel} TO trigger_holder;
                 CREATE FUNCTION public.hl_noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;",
                rel = history(schema)
            ))
            .await?;
        let holder = pools.admin.get().await?;
        holder
            .batch_execute(&format!(
                "BEGIN; SET LOCAL ROLE trigger_holder;
                 CREATE TRIGGER hl_parked BEFORE INSERT ON {} FOR EACH ROW EXECUTE FUNCTION public.hl_noop()",
                history(schema)
            ))
            .await?;
        wait_for_lock(
            &pools.admin,
            &history(schema),
            "ShareRowExclusiveLock",
            true,
        )
        .await?;
        let m = migrator(schema, dir.path(), false, |c| c);
        let up = guarded(&pools, schema, "up", m.up(&pools.runner)).await;
        holder.batch_execute("ROLLBACK").await?;
        let up = up?;
        assert!(
            matches!(&up, Err(SchemalaneError::Validation(message))
                if message.contains("revoke table and column privileges")),
            "expected the unsafe-grant rejection, got {up:?}"
        );
        Ok(())
    })
}

async fn relation_exists(admin: &Pool, relation: &str) -> TestResultOf<bool> {
    Ok(admin
        .get()
        .await?
        .query_one(
            "SELECT pg_catalog.to_regclass($1) IS NOT NULL",
            &[&relation],
        )
        .await?
        .get(0))
}

/// Fails, instead of hanging, when a call that is expected to wait for a lock never ends.
async fn within_safety<T>(what: &str, call: impl Future<Output = T>) -> TestResultOf<T> {
    tokio::time::timeout(SAFETY, call).await.map_err(|_| {
        format!("{what} did not finish: it waits for a history lock without a bound").into()
    })
}

/// A pending non-transactional V2 whose only effect is the index `hl_marker`.
async fn non_transactional_pending(pools: &Pools, schema: &str) -> TestResultOf<TempDir> {
    pools
        .runner
        .get()
        .await?
        .batch_execute(&format!("CREATE TABLE {schema}.a (id int)"))
        .await?;
    let dir = migrations(false)?;
    fs::write(
        dir.path().join("V2__marker.sql"),
        format!("CREATE INDEX CONCURRENTLY hl_marker ON {schema}.a (id);"),
    )?;
    Ok(dir)
}

async fn drop_success_index(admin: &Pool, schema: &str) -> TestResult {
    admin
        .get()
        .await?
        .batch_execute(&format!("DROP INDEX {schema}.flyway_schema_history_s_idx"))
        .await?;
    Ok(())
}

// N1: with nothing to repair, `up` takes no history lock. A SHARE UPDATE EXCLUSIVE holder
// (a manual VACUUM or CREATE INDEX CONCURRENTLY) must not stop it. When the success index is
// missing the repair needs that lock, so the same holder is then waited for.
fn noop_up_takes_no_history_lock(version: &str) -> TestResult {
    with_node(version, |pools| async move {
        for (delegated, tag) in [(false, "plain"), (true, "delegated")] {
            let dir = migrations(false)?;
            let schema = format!("hl_n1_noop_{tag}");
            runner_schema(&pools, &schema).await?;
            let holder = Holder::lock(
                &pools.admin,
                &schema,
                "SHARE UPDATE EXCLUSIVE",
                "ShareUpdateExclusiveLock",
            )
            .await?;
            let m = migrator(&schema, dir.path(), delegated, |c| c);
            let outcome = guarded(&pools, &schema, "no-op up", m.up(&pools.runner)).await;
            holder.release().await?;
            let report = ok("up", outcome?);
            assert_eq!((report.applied.len(), report.skipped), (0, 1), "{tag}");

            // Control: the repair branch does take it, so the watcher and the holder work.
            let schema = format!("hl_n1_repair_{tag}");
            runner_schema(&pools, &schema).await?;
            drop_success_index(&pools.admin, &schema).await?;
            let holder = Holder::lock(
                &pools.admin,
                &schema,
                "SHARE UPDATE EXCLUSIVE",
                "ShareUpdateExclusiveLock",
            )
            .await?;
            let m = migrator(&schema, dir.path(), delegated, |c| c);
            let outcome = guarded(&pools, &schema, "repairing up", m.up(&pools.runner)).await;
            holder.release().await?;
            let Err(waited) = outcome else {
                panic!("{tag}: the index repair must wait for SHARE UPDATE EXCLUSIVE");
            };
            assert!(
                waited.to_string().contains("ShareUpdateExclusiveLock"),
                "{tag}: {waited}"
            );
            let report = ok("up", m.up(&pools.runner).await);
            assert_eq!(report.applied.len(), 0, "{tag}");
            assert!(
                relation_exists(
                    &pools.admin,
                    &format!("{schema}.flyway_schema_history_s_idx")
                )
                .await?,
                "{tag}"
            );
        }
        Ok(())
    })
}

/// Returns once the runner session waits for any lock.
async fn wait_until_runner_waits(admin: &Pool) -> TestResult {
    let started = std::time::Instant::now();
    loop {
        let waiting: bool = admin
            .get()
            .await?
            .query_one(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_catalog.pg_locks l
                     JOIN pg_catalog.pg_stat_activity a ON a.pid OPERATOR(pg_catalog.=) l.pid
                     WHERE a.application_name OPERATOR(pg_catalog.=) $1 AND NOT l.granted
                 )",
                &[&RUNNER_APP],
            )
            .await?
            .get(0);
        if waiting {
            return Ok(());
        }
        if started.elapsed() > SAFETY {
            return Err("the runner never waited for a lock".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Hands the history table to a hostile role and parks SHARE ROW EXCLUSIVE on it, from inside
/// `before_migration`: after `ensure_table` and `load` passed, before the migration's BEGIN.
struct SwapOwner {
    admin: Pool,
    schema: String,
    privilege: &'static str,
    held: std::sync::Mutex<Vec<deadpool_postgres::Client>>,
}

impl MigrationHooks for SwapOwner {
    async fn before_migration(
        &self,
        _migration: &schemalane_core::MigrationInfo,
        _backend: &BackendInfo,
        _client: &tokio_postgres::Client,
    ) -> Result<(), HookError> {
        self.swap_and_hold().await
    }
}

impl SwapOwner {
    async fn swap_and_hold(&self) -> Result<(), HookError> {
        let client = self.admin.get().await?;
        client
            .batch_execute(&format!(
                "ALTER TABLE {rel} OWNER TO hostile_history_owner;
                 GRANT SELECT, INSERT, TRIGGER, {privilege} ON {rel} TO history_runner",
                rel = history(&self.schema),
                privilege = self.privilege,
            ))
            .await?;
        // A separate batch: after an implicit transaction block, BEGIN would keep the
        // owner change uncommitted until the holder rolls back.
        client
            .batch_execute(&format!(
                "BEGIN; LOCK TABLE ONLY {} IN SHARE ROW EXCLUSIVE MODE",
                history(&self.schema)
            ))
            .await?;
        self.held.lock().map_err(|_| "poisoned")?.push(client);
        Ok(())
    }

    async fn release(&self) -> TestResult {
        let held = std::mem::take(&mut *self.held.lock().map_err(|_| "poisoned")?);
        for client in held {
            client.batch_execute("ROLLBACK").await?;
        }
        Ok(())
    }
}

// N2: the owner changes after the run started. Every transaction that takes the history lock
// is preceded by a catalog probe, so the run is refused instead of queueing behind a
// SHARE ROW EXCLUSIVE holder (a TRIGGER grant can park one). Three lock sites:
// the migration's own transaction, the pre-run lock of a non-transactional file, and the
// history write after it.
fn writer_probes_before_locking(version: &str, case: &'static str) -> TestResult {
    with_node(version, move |pools| async move {
        let privilege = lock_privilege(&pools.admin).await?;
        {
            let schema = format!("hl_n2_{case}");
            runner_schema(&pools, &schema).await?;
            let dir = if case == "transactional" {
                migrations(true)?
            } else {
                non_transactional_pending(&pools, &schema).await?
            };
            let hooks = SwapOwner {
                admin: pools.admin.clone(),
                schema: schema.clone(),
                privilege,
                held: std::sync::Mutex::new(Vec::new()),
            };
            // `with_lock_wait_timeout` arms the pre-run lock; without it only the write remains.
            let m = migrator(&schema, dir.path(), false, |c| {
                if case == "pre_run_lock" {
                    c.with_lock_wait_timeout(Some(Duration::from_millis(500)))
                } else {
                    c
                }
            });
            let outcome = if case == "write_after_file" {
                // A plain `up` arms no pre-run lock, so the history write is the only lock
                // site left. The swap happens while the file runs: its CREATE INDEX
                // CONCURRENTLY waits for a ROW EXCLUSIVE holder on the indexed table.
                let blocker = pools.admin.get().await?;
                blocker
                    .batch_execute(&format!(
                        "BEGIN; LOCK TABLE {schema}.a IN ROW EXCLUSIVE MODE"
                    ))
                    .await?;
                let run = guarded(&pools, &schema, case, m.up(&pools.runner));
                let driver = async {
                    wait_until_runner_waits(&pools.admin).await?;
                    hooks.swap_and_hold().await.map_err(|e| e.to_string())?;
                    blocker.batch_execute("ROLLBACK").await?;
                    Ok::<(), Box<dyn Error>>(())
                };
                let (outcome, swapped) = futures_util::future::join(run, driver).await;
                swapped?;
                outcome
            } else {
                guarded(
                    &pools,
                    &schema,
                    case,
                    m.up_with_hooks(
                        &pools.runner,
                        &NoopMigrationObserver,
                        &hooks,
                        &CancelToken::new(),
                    ),
                )
                .await
            };
            hooks.release().await?;
            let error = outcome?.expect_err("the swapped owner must be refused");
            assert!(
                format!("{error:?}").contains("Validation(")
                    && error
                        .to_string()
                        .contains("is not a trusted migration history relation"),
                "{case}: {error:?}"
            );
            let marker = relation_exists(&pools.admin, &format!("{schema}.hl_marker")).await?;
            // Only the write-after-file case runs the file before it is refused.
            assert_eq!(marker, case == "write_after_file", "{case}");
        }
        Ok(())
    })
}

// N5: `history_lock_timeout` bounds every mode, not only ACCESS EXCLUSIVE. These waits are
// the point of the test, so `guarded` (which fails on any wait) cannot be used; a call that
// never gives up ends at the safety timeout and fails.
fn history_lock_timeout_bounds_every_mode(version: &str, case: &'static str) -> TestResult {
    with_node(version, move |pools| async move {
        {
            let schema = format!("hl_n5_{case}");
            runner_schema(&pools, &schema).await?;
            let dir = match case {
                "repair" => migrations(false)?,
                // V2 takes the history lock before its first snapshot (execute.rs, before SELECT 2).
                "pre_snapshot_lock" => migrations(true)?,
                // V2 only has statements that take no snapshot, so the lock is first taken
                // by the in-transaction history write, after the file's statements.
                "in_transaction_write" => {
                    let dir = migrations(false)?;
                    fs::write(
                        dir.path().join("V2__next.sql"),
                        "SET LOCAL work_mem = '4MB';",
                    )?;
                    dir
                }
                _ => non_transactional_pending(&pools, &schema).await?,
            };
            if case == "repair" {
                drop_success_index(&pools.admin, &schema).await?;
            }
            let holder = Holder::lock(
                &pools.admin,
                &schema,
                "SHARE UPDATE EXCLUSIVE",
                "ShareUpdateExclusiveLock",
            )
            .await?;
            let m = migrator(&schema, dir.path(), false, |c| {
                c.with_history_lock_timeout(Some("300ms".to_owned()))
            });
            let outcome = within_safety(case, m.up(&pools.runner)).await;
            let pid = holder.pid;
            holder.release().await?;
            let result = outcome?;
            let Err(SchemalaneError::HistoryLockTimeout {
                mode, blocked_by, ..
            }) = &result
            else {
                panic!("{case}: expected HistoryLockTimeout, got {result:?}");
            };
            assert_eq!(*mode, "SHARE UPDATE EXCLUSIVE", "{case}");
            assert!(
                blocked_by.contains(&pid.to_string()),
                "{case}: {blocked_by}"
            );
            let recorded: i64 = pools
                .admin
                .get()
                .await?
                .query_one(&format!("SELECT count(*) FROM {}", history(&schema)), &[])
                .await?
                .get(0);
            assert_eq!(recorded, 1, "{case}: V2 must not be recorded");
            if case == "non_transactional" {
                let marker = relation_exists(&pools.admin, &format!("{schema}.hl_marker")).await?;
                assert!(
                    !marker,
                    "the file must not run behind a blocked history write"
                );
            }
        }
        Ok(())
    })
}

macro_rules! on_postgres {
    ($name:ident, $body:path) => {
        mod $name {
            use super::*;

            #[test]
            #[ignore = "requires Docker daemon"]
            fn postgres_18() -> TestResult {
                $body("18")
            }

            #[test]
            #[ignore = "requires Docker daemon"]
            fn postgres_19() -> TestResult {
                $body("19")
            }
        }
    };
}

on_postgres!(
    owner_reads_take_at_most_access_share_on,
    owner_reads_take_at_most_access_share
);
on_postgres!(
    owner_reads_work_on_a_hot_standby_on,
    owner_reads_work_on_a_hot_standby
);
on_postgres!(
    foreign_owner_is_rejected_before_any_lock_on,
    foreign_owner_is_rejected_before_any_lock
);
on_postgres!(
    delegated_owner_read_is_bounded_on,
    delegated_owner_read_is_bounded
);
on_postgres!(writer_lock_mode_is_pinned_on, writer_lock_mode_is_pinned);
on_postgres!(
    unsafe_grant_is_refused_before_the_write_lock_on,
    unsafe_grant_is_refused_before_the_write_lock
);
on_postgres!(
    noop_up_takes_no_history_lock_on,
    noop_up_takes_no_history_lock
);

macro_rules! on_postgres_case {
    ($name:ident, $body:path, $case:literal) => {
        mod $name {
            use super::*;

            #[test]
            #[ignore = "requires Docker daemon"]
            fn postgres_18() -> TestResult {
                $body("18", $case)
            }

            #[test]
            #[ignore = "requires Docker daemon"]
            fn postgres_19() -> TestResult {
                $body("19", $case)
            }
        }
    };
}

on_postgres_case!(
    probe_before_migration_transaction_on,
    writer_probes_before_locking,
    "transactional"
);
on_postgres_case!(
    probe_before_pre_run_lock_on,
    writer_probes_before_locking,
    "pre_run_lock"
);
on_postgres_case!(
    probe_before_history_write_on,
    writer_probes_before_locking,
    "write_after_file"
);
on_postgres_case!(
    timeout_bounds_index_repair_on,
    history_lock_timeout_bounds_every_mode,
    "repair"
);
on_postgres_case!(
    timeout_bounds_pre_snapshot_lock_on,
    history_lock_timeout_bounds_every_mode,
    "pre_snapshot_lock"
);
on_postgres_case!(
    timeout_bounds_in_transaction_write_on,
    history_lock_timeout_bounds_every_mode,
    "in_transaction_write"
);
on_postgres_case!(
    timeout_bounds_non_transactional_run_on,
    history_lock_timeout_bounds_every_mode,
    "non_transactional"
);
