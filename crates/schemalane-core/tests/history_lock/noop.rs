use crate::helpers::*;

// With nothing to repair, `up` takes no history lock. A SHARE UPDATE EXCLUSIVE holder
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

            // The repair branch does take it, so the watcher and the holder work.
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

on_postgres!(
    noop_up_takes_no_history_lock_on,
    noop_up_takes_no_history_lock
);
