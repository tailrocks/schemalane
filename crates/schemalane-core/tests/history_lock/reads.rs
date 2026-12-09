use std::error::Error;

use schemalane_core::{SchemalaneError, SchemalaneMigrator};
use tempfile::TempDir;

use crate::helpers::*;
use crate::support::postgres;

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

// An owner's read takes at most ACCESS SHARE. EXCLUSIVE conflicts with every other mode.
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

#[track_caller]
fn assert_refused<T: std::fmt::Debug>(
    case: &str,
    call: &str,
    result: &Result<T, SchemalaneError>,
    expected: &str,
) {
    assert!(
        matches!(result, Err(SchemalaneError::Validation(message)) if message == expected),
        "{case} {call}: expected {expected:?}, got {result:?}"
    );
}

// A foreign owner is rejected before any lock is requested. ACCESS EXCLUSIVE held by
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
            let refusal = if case == "settable" {
                owner_refusal(
                    &schema,
                    "delegated history ownership requires --allow-delegated-history-owner",
                )
            } else {
                owner_refusal(&schema, &untrusted_owner_reason(owner))
            };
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
                assert_refused(case, "status", &status, &refusal);
                let validate =
                    guarded(&pools, &schema, "validate", m.validate(&pools.runner)).await?;
                assert_refused(case, "validate", &validate, &refusal);
                let plan = guarded(&pools, &schema, "plan_up", m.plan_up(&pools.runner)).await?;
                assert_refused(case, "plan_up", &plan, &refusal);
                let up = guarded(&pools, &schema, "up", m.up(&pools.runner)).await?;
                assert_refused(case, "up", &up, &refusal);
                let fresh = guarded(&pools, &schema, "fresh", m.fresh(&pools.runner, true)).await?;
                assert_refused(case, "fresh", &fresh, &refusal);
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

// On a hot standby only locks up to ROW EXCLUSIVE are allowed. The primary is stopped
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
