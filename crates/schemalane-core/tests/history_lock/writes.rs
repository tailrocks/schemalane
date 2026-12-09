use std::error::Error;
use std::time::Duration;

use deadpool_postgres::Pool;
use schemalane_core::{
    BackendInfo, CancelToken, HookError, MigrationHooks, NoopMigrationObserver, SchemalaneError,
};

use crate::helpers::*;
use crate::lock_probe::wait_for_lock;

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

// The writers' lock follows the probed owner. ROW EXCLUSIVE conflicts with SHARE and
// above, not with SHARE UPDATE EXCLUSIVE; a SHARE UPDATE EXCLUSIVE holder stops the write.
fn writer_lock_mode_is_pinned(version: &str) -> TestResult {
    with_node(version, |pools| async move {
        for (delegated, tag) in [(false, "plain"), (true, "delegated")] {
            // A ROW EXCLUSIVE holder does not stop `up`.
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

            // A SHARE UPDATE EXCLUSIVE holder: the reads pass. A no-op `up` takes no history
            // lock, so the wait is the write of the pending V2, and it times out there.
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
            assert_eq!(*blocked_by, format!("pid {pid}"), "{tag}");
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

// A role with TRIGGER on the history table can park CREATE TRIGGER (SHARE ROW EXCLUSIVE)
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

// The owner changes after the run started. Every transaction that takes the history lock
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
            let refusal = owner_refusal(&schema, &untrusted_owner_reason("hostile_history_owner"));
            let refused = if case == "write_after_file" {
                let SchemalaneError::AppliedNotRecorded { source, .. } = &error else {
                    panic!("{case}: expected AppliedNotRecorded, got {error:?}");
                };
                source.as_ref()
            } else {
                &error
            };
            assert!(
                matches!(refused, SchemalaneError::Validation(message) if *message == refusal),
                "{case}: expected {refusal:?}, got {error:?}"
            );
            let marker = relation_exists(&pools.admin, &format!("{schema}.hl_marker")).await?;
            // Only the write-after-file case runs the file before it is refused.
            assert_eq!(marker, case == "write_after_file", "{case}");
        }
        Ok(())
    })
}

on_postgres!(writer_lock_mode_is_pinned_on, writer_lock_mode_is_pinned);

on_postgres!(
    unsafe_grant_is_refused_before_the_write_lock_on,
    unsafe_grant_is_refused_before_the_write_lock
);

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
