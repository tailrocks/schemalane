use std::fs;
use std::future::Future;

use schemalane_core::SchemalaneError;
use tokio_postgres::error::SqlState;

use crate::helpers::*;

// A genuinely delegated owner still takes ACCESS EXCLUSIVE, bounded by the history timeout.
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
        assert_eq!(blocked_by, format!("pid {pid}"));
        Ok(())
    })
}

fn owned_read_preserves_shorter_session_timeout(version: &str) -> TestResult {
    with_node(version, |pools| async move {
        let schema = "hl_owned_session_timeout";
        let dir = migrations(false)?;
        runner_schema(&pools, schema).await?;
        pools
            .runner
            .get()
            .await?
            .batch_execute("SET lock_timeout = '100ms'")
            .await?;
        let holder = Holder::lock(
            &pools.admin,
            schema,
            "ACCESS EXCLUSIVE",
            "AccessExclusiveLock",
        )
        .await?;
        for timeout in ["5s", "0"] {
            let m = migrator(schema, dir.path(), false, |c| {
                c.with_history_lock_timeout(Some(timeout.to_owned()))
            });
            let result = within_safety(timeout, m.status(&pools.runner)).await?;
            assert!(
                matches!(&result, Err(SchemalaneError::Db(error)) if error.code() == Some(&SqlState::LOCK_NOT_AVAILABLE)),
                "{timeout}: expected the server's lock timeout, got {result:?}"
            );
        }
        holder.release().await
    })
}

/// Fails, instead of hanging, when a call that is expected to wait for a lock never ends.
async fn within_safety<T>(what: &str, call: impl Future<Output = T>) -> TestResultOf<T> {
    tokio::time::timeout(SAFETY, call).await.map_err(|_| {
        format!("{what} did not finish: it waits for a history lock without a bound").into()
    })
}

// `history_lock_timeout` bounds the waits in each mode the runner takes, not only ACCESS
// EXCLUSIVE. These waits are the point of the test, so `guarded` (which fails on any wait)
// cannot be used; a call that never gives up ends at the safety timeout and fails.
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
            assert_eq!(*blocked_by, format!("pid {pid}"), "{case}");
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

on_postgres!(
    delegated_owner_read_is_bounded_on,
    delegated_owner_read_is_bounded
);
on_postgres!(
    owned_read_preserves_shorter_session_timeout_on,
    owned_read_preserves_shorter_session_timeout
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
