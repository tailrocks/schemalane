use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    DeferPolicy, MigrationState, RustMigrationExecutor, RustTransactionMode, SchemalaneConfig,
    SchemalaneError, SchemalaneMigrator, derive_advisory_lock_id,
};
use std::error::Error;
use std::fs;
use std::path::Path;
use tempfile::TempDir;

use tokio_postgres::NoTls;

mod support;
use support::postgres;

#[test]
#[ignore = "requires Docker daemon"]
fn transactional_rust_migration_can_set_isolation_after_deferred_flush()
-> Result<(), Box<dyn Error>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let dir = TempDir::new()?;
    write_migration(
        dir.path(),
        "V1__base.sql",
        "CREATE TABLE items (id int); CREATE INDEX items_idx ON items (id);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = create_pool(&db_url)?;
        pool.get()
            .await?
            .batch_execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            .await?;
        let mut migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(dir.path()));
        migrator.up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(migrator.deferred_status(&pool).await?.pending, 1);
        write_rust_migration(dir.path(), "V2__insert.rs")?;
        migrator.register_rust_migration(
            "V2__insert.rs",
            RustMigrationExecutor::transactional(|client| {
                Box::pin(client.batch_execute(
                    "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; INSERT INTO items VALUES (1)",
                ))
            }),
        );
        migrator.up_deferred(&pool, &DeferPolicy::default()).await?;
        let status = migrator.deferred_status(&pool).await?;
        assert_eq!(status.pending, 0);
        assert!(status.entries[0].flushed);
        let client = pool.get().await?;
        assert_eq!(
            client
                .query_one("SELECT count(*) FROM items", &[])
                .await?
                .get::<_, i64>(0),
            1
        );
        assert!(
            client
                .query_one(
                    "SELECT pg_catalog.to_regclass('public.items_idx') IS NOT NULL",
                    &[]
                )
                .await?
                .get::<_, bool>(0)
        );
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_dependencies_flush_before_sql_and_rust_migrations() -> Result<(), Box<dyn Error>> {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let dir = TempDir::new()?;
    write_migration(
        dir.path(),
        "V1__base.sql",
        "CREATE TABLE parent (id int); CREATE UNIQUE INDEX parent_uq ON parent (id);
         CREATE TABLE child (parent_id int REFERENCES parent (id));
         CREATE INDEX child_idx ON child (parent_id);
         CREATE INDEX child_rust_idx ON child (parent_id DESC);",
    )?;

    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = create_pool(&db_url)?;
        pool.get()
            .await?
            .batch_execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            .await?;
        let mut migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(dir.path()));
        let policy = DeferPolicy::default().with_unique_indexes(true);
        migrator.up_deferred(&pool, &policy).await?;
        assert!(matches!(
            migrator.plan_up(&pool).await,
            Err(SchemalaneError::DeferredPending(3))
        ));

        write_migration(
            dir.path(),
            "V2__write.sql",
            "INSERT INTO parent VALUES (1); INSERT INTO child VALUES (1);
             COMMENT ON INDEX child_idx IS 'set by SQL';",
        )?;
        write_rust_migration(dir.path(), "V3__comment.rs")?;
        migrator.register_rust_migration(
            "V3__comment.rs",
            RustMigrationExecutor::new(|client| {
                Box::pin(client.batch_execute("COMMENT ON INDEX child_rust_idx IS 'set by Rust'"))
            }),
        );
        migrator.up_deferred(&pool, &policy).await?;
        write_migration(
            dir.path(),
            "V4__another.sql",
            "CREATE TABLE another (parent_id int REFERENCES parent (id));",
        )?;
        write_migration(dir.path(), "V5__vacuum.sql", "VACUUM parent;")?;
        migrator.up_deferred(&pool, &policy).await?;
        let status = migrator.deferred_status(&pool).await?;
        assert_eq!(status.pending, 0);
        assert_eq!(status.applied, 5);
        assert!(status.entries.iter().all(|entry| entry.flushed));
        assert!(migrator.plan_up(&pool).await?.migrations.is_empty());
        Ok::<(), Box<dyn Error>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn up_and_status_with_sql_migrations() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;

    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;

    write_migration(
        &migrations_dir,
        "V1__create_cake.sql",
        r"
CREATE TABLE cake (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL
);
INSERT INTO cake(name) VALUES ('chocolate');
",
    )?;

    write_migration(
        &migrations_dir,
        "V2__create_price_histories.sql",
        r"
CREATE TABLE price_histories (
    id SERIAL PRIMARY KEY,
    asset TEXT NOT NULL,
    price NUMERIC NOT NULL
);
",
    )?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url)?;

        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));

        let plan = migrator.plan_up(&pool).await?;
        assert_eq!(plan.migrations.len(), 2);
        assert_eq!(plan.migrations[0].script, "V1__create_cake.sql");
        assert_eq!(plan.migrations[1].script, "V2__create_price_histories.sql");
        assert!(plan.migrations[0].statements[0].contains("CREATE TABLE cake"));

        let up_report = migrator.up(&pool).await?;
        assert_eq!(up_report.applied.len(), 2);
        assert_eq!(up_report.skipped, 0);

        let second_up_report = migrator.up(&pool).await?;
        assert_eq!(second_up_report.applied.len(), 0);
        assert_eq!(second_up_report.skipped, 2);

        let status = migrator.status(&pool).await?;
        assert_eq!(status.summary.success, 2);
        assert_eq!(status.summary.pending, 0);
        assert_eq!(status.summary.failed, 0);
        assert_eq!(status.summary.missing, 0);
        assert_eq!(status.summary.checksum_mismatch, 0);
        let validation = migrator.validate(&pool).await?;
        assert_eq!(validation.summary.success, 2);

        let history_count = scalar_i64(
            &pool,
            "SELECT COUNT(*) AS count FROM public.flyway_schema_history",
        )
        .await?;
        assert_eq!(history_count, 2);

        let cake_count = scalar_i64(&pool, "SELECT COUNT(*) AS count FROM public.cake").await?;
        assert_eq!(cake_count, 1);

        Ok::<(), Box<dyn Error + 'static>>(())
    })?;

    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn characterize_late_migration_below_the_applied_version_is_ignored()
-> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__first.sql",
        "CREATE TABLE first_table (id int);",
    )?;
    write_migration(
        &migrations_dir,
        "V3__third.sql",
        "CREATE TABLE third_table (id int);",
    )?;

    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator = SchemalaneMigrator::new(
            SchemalaneConfig::new().with_migrations_dir(&migrations_dir),
        );
        migrator.up(&pool).await?;

        write_migration(
            &migrations_dir,
            "V2__late.sql",
            "CREATE TABLE late_table (id int);",
        )?;
        let before = migrator.status(&pool).await?;
        assert_eq!(
            before
                .migrations
                .iter()
                .find(|entry| entry.script == "V2__late.sql")
                .map(|entry| entry.state),
            Some(MigrationState::Ignored)
        );

        let refused = migrator.up(&pool).await.expect_err("version below applied");
        assert_eq!(refused.exit_code(), 2);
        assert!(refused.to_string().contains("V2__late.sql"));
        let after = migrator.status(&pool).await?;
        assert_eq!(
            after
                .migrations
                .iter()
                .find(|entry| entry.script == "V2__late.sql")
                .map(|entry| entry.state),
            Some(MigrationState::Ignored)
        );

        let client = pool.get().await?;
        let rows = client
            .query(
                "SELECT installed_rank, script FROM public.flyway_schema_history ORDER BY installed_rank",
                &[],
            )
            .await?;
        let history = rows
            .iter()
            .map(|row| (row.get::<_, i32>(0), row.get::<_, String>(1)))
            .collect::<Vec<_>>();
        assert_eq!(
            history,
            vec![
                (1, "V1__first.sql".to_owned()),
                (2, "V3__third.sql".to_owned()),
            ]
        );
        let late_exists: bool = client
            .query_one(
                "SELECT to_regclass('public.late_table') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        assert!(!late_exists);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn status_sees_history_in_mixed_case_schema() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__create_cake.sql",
        "CREATE TABLE cake (id SERIAL PRIMARY KEY);",
    )?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator = SchemalaneMigrator::new(
            SchemalaneConfig::new()
                .with_schema("MyApp")
                .with_migrations_dir(migrations_dir),
        );

        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        let status = migrator.status(&pool).await?;
        assert_eq!(status.summary.success, 1);
        assert_eq!(status.summary.pending, 0);

        Ok::<(), Box<dyn Error + 'static>>(())
    })?;

    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn advisory_locks_do_not_contend_across_schemas() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__create_t.sql",
        "CREATE TABLE t (id INT);",
    )?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url)?;
        let holder = pool.get().await?;
        let public_lock = derive_advisory_lock_id("public", "flyway_schema_history");
        holder
            .execute("SELECT pg_advisory_lock($1)", &[&public_lock])
            .await?;

        let migrator = SchemalaneMigrator::new(
            SchemalaneConfig::new()
                .with_schema("other")
                .with_migrations_dir(migrations_dir),
        );
        let report = tokio::time::timeout(std::time::Duration::from_secs(5), migrator.up(&pool))
            .await
            .expect("different-schema lock must not block")?;
        assert_eq!(report.applied.len(), 1);

        holder
            .execute("SELECT pg_advisory_unlock($1)", &[&public_lock])
            .await?;
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn fresh_recreates_schema() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;

    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;

    write_migration(
        &migrations_dir,
        "V1__create_cake.sql",
        r"
CREATE TABLE cake (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL
);
",
    )?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url)?;

        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));

        migrator.up(&pool).await?;
        {
            let client = pool.get().await?;
            client
                .batch_execute("INSERT INTO public.cake(name) VALUES ('temp-row')")
                .await?;
        }

        let before = scalar_i64(&pool, "SELECT COUNT(*) AS count FROM public.cake").await?;
        assert_eq!(before, 1);

        let fresh_report = migrator.fresh(&pool, true).await?;
        assert_eq!(fresh_report.applied.len(), 1);

        let after = scalar_i64(&pool, "SELECT COUNT(*) AS count FROM public.cake").await?;
        assert_eq!(after, 0);

        let history_count = scalar_i64(
            &pool,
            "SELECT COUNT(*) AS count FROM public.flyway_schema_history",
        )
        .await?;
        assert_eq!(history_count, 1);

        Ok::<(), Box<dyn Error + 'static>>(())
    })?;

    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn fresh_drops_only_target_schema() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;

    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__create_cake.sql",
        "CREATE TABLE cake (id SERIAL PRIMARY KEY);",
    )?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));

        migrator.up(&pool).await?;
        {
            let client = pool.get().await?;
            client
                .batch_execute("CREATE SCHEMA other_app; CREATE TABLE other_app.keep_me (id INT);")
                .await?;
        }

        let report = migrator.fresh(&pool, true).await?;
        assert_eq!(report.applied.len(), 1);

        let client = pool.get().await?;
        let row = client
            .query_one(
                "SELECT to_regclass('other_app.keep_me') IS NOT NULL AS exists",
                &[],
            )
            .await?;
        assert!(row.get::<_, bool>("exists"));
        drop(client);

        let history_count = scalar_i64(
            &pool,
            "SELECT COUNT(*) AS count FROM public.flyway_schema_history",
        )
        .await?;
        assert_eq!(history_count, 1);

        Ok::<(), Box<dyn Error + 'static>>(())
    })?;

    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn status_detects_checksum_mismatch() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;

    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;

    let migration_path = migrations_dir.join("V1__create_cake.sql");
    fs::write(
        &migration_path,
        r"
CREATE TABLE cake (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL
);
",
    )?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url)?;

        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));

        migrator.up(&pool).await?;

        fs::write(
            &migration_path,
            r"
CREATE TABLE cake (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    note TEXT
);
",
        )?;

        let status = migrator.status(&pool).await?;
        assert_eq!(status.summary.checksum_mismatch, 1);
        assert_eq!(status.summary.success, 0);

        let mismatch_entry = status
            .migrations
            .iter()
            .find(|entry| entry.script == "V1__create_cake.sql")
            .ok_or_else(|| "expected migration entry".to_string())?;

        assert_eq!(mismatch_entry.state, MigrationState::ChecksumMismatch);
        assert!(matches!(
            migrator.validate(&pool).await,
            Err(SchemalaneError::Drift(_))
        ));
        assert!(matches!(
            migrator.plan_up(&pool).await,
            Err(SchemalaneError::Drift(_))
        ));

        Ok::<(), Box<dyn Error + 'static>>(())
    })?;

    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn rust_migration_success_and_history_type() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;

    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_rust_migration(&migrations_dir, "V1__create_rust_records.rs")?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url)?;

        let mut migrator = SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        migrator.register_rust_migration(
            "V1__create_rust_records.rs",
            RustMigrationExecutor::new(|client| Box::pin(create_rust_records(client))),
        );

        let report = migrator.up(&pool).await?;
        assert_eq!(report.applied.len(), 1);
        assert_eq!(report.applied[0].migration_type, "RUST");
        assert_eq!(report.applied[0].script, "V1__create_rust_records.rs");

        let row_count = scalar_i64(
            &pool,
            "SELECT COUNT(*) AS count FROM public.rust_records WHERE name = 'from-rust'",
        )
        .await?;
        assert_eq!(row_count, 1);

        let client = pool.get().await?;
        let history_row = client
            .query_one(
                "SELECT \"type\", \"script\", \"success\" FROM public.flyway_schema_history ORDER BY \"installed_rank\" LIMIT 1",
                &[],
            )
            .await?;

        let migration_type: String = history_row.get("type");
        let script: String = history_row.get("script");
        let success: bool = history_row.get("success");
        assert_eq!(migration_type, "RUST");
        assert_eq!(script, "V1__create_rust_records.rs");
        assert!(success);

        let status = migrator.status(&pool).await?;
        assert_eq!(status.summary.success, 1);
        assert_eq!(status.summary.failed, 0);

        Ok::<(), Box<dyn Error + 'static>>(())
    })?;

    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn swallowed_transactional_rust_error_does_not_record_success_pg14() -> Result<(), Box<dyn Error>> {
    swallowed_transactional_rust_error_does_not_record_success("14")
}

#[test]
#[ignore = "requires Docker daemon"]
fn swallowed_transactional_rust_error_does_not_record_success_pg19() -> Result<(), Box<dyn Error>> {
    swallowed_transactional_rust_error_does_not_record_success("19")
}

fn swallowed_transactional_rust_error_does_not_record_success(
    version: &str,
) -> Result<(), Box<dyn Error>> {
    let mut fixture = postgres(version);
    fixture.container_name = Some(format!("codex-schemalane-swallowed-error-pg{version}"));
    let node = fixture.start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    write_rust_migration(temp.path(), "V1__swallowed_error.rs")?;

    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = create_pool(&db_url)?;
        let mut migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(temp.path()));
        migrator.register_rust_migration(
            "V1__swallowed_error.rs",
            RustMigrationExecutor::transactional(|client| {
                Box::pin(async move {
                    client.batch_execute("CREATE TABLE swallowed_error_items (id integer)").await?;
                    let error = client.batch_execute("INSERT INTO missing_table VALUES (1)").await;
                    assert!(error.is_err(), "fixture must trigger a SQL error");
                    Ok(())
                })
            }),
        );

        let result = migrator.up(&pool).await;
        let table_exists = table_exists(&pool, "swallowed_error_items").await?;
        let successes = scalar_i64(
            &pool,
            "SELECT count(*) FROM public.flyway_schema_history WHERE success",
        )
        .await?;
        let failures = scalar_i64(
            &pool,
            "SELECT count(*) FROM public.flyway_schema_history WHERE NOT success",
        )
        .await?;
        assert!(
            result.is_err() && !table_exists && successes == 0 && failures == 0,
            "expected migration error, absent table and no history; got result {result:?}, table_exists={table_exists}, success_rows={successes}, failed_rows={failures}"
        );
        Ok::<(), Box<dyn Error>>(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn rust_migration_transaction_mode_rolls_back_on_failure() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;

    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_rust_migration(&migrations_dir, "V2__rust_tx_failure.rs")?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url)?;

        let mut migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        migrator.register_rust_migration(
            "V2__rust_tx_failure.rs",
            RustMigrationExecutor::transactional(|client| {
                Box::pin(fail_after_insert(client, "rust_tx_failure_items"))
            }),
        );

        let err = migrator.up(&pool).await.expect_err("migration should fail");
        assert!(
            matches!(err, SchemalaneError::MigrationExecution { .. }),
            "expected MigrationExecution, got: {err}"
        );

        let exists = table_exists(&pool, "rust_tx_failure_items").await?;
        assert!(
            !exists,
            "transactional failure should roll back table creation"
        );

        let status = migrator.status(&pool).await?;
        assert_eq!(status.summary.failed, 0);
        assert_eq!(status.summary.pending, 1);

        let failed_entry = status
            .migrations
            .iter()
            .find(|entry| entry.script == "V2__rust_tx_failure.rs")
            .ok_or_else(|| "expected pending rust migration entry".to_string())?;
        assert_eq!(failed_entry.state, MigrationState::Pending);
        let retry = migrator
            .up(&pool)
            .await
            .expect_err("rolled-back rust migration must be retried");
        assert!(
            matches!(retry, SchemalaneError::MigrationExecution { .. }),
            "expected retry, got: {retry}"
        );

        Ok::<(), Box<dyn Error + 'static>>(())
    })?;

    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn rust_migration_no_transaction_mode_persists_partial_work_on_failure()
-> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;

    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_rust_migration(&migrations_dir, "V3__rust_no_tx_failure.rs")?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url)?;

        let mut migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        migrator.register_rust_migration(
            "V3__rust_no_tx_failure.rs",
            RustMigrationExecutor::with_mode(RustTransactionMode::NoTransaction, |client| {
                Box::pin(fail_after_insert(client, "rust_no_tx_failure_items"))
            }),
        );

        let err = migrator.up(&pool).await.expect_err("migration should fail");
        assert!(
            matches!(err, SchemalaneError::MigrationExecution { .. }),
            "expected MigrationExecution, got: {err}"
        );

        let exists = table_exists(&pool, "rust_no_tx_failure_items").await?;
        assert!(
            exists,
            "non-transactional failure should keep created table"
        );

        let row_count = scalar_i64(
            &pool,
            "SELECT COUNT(*) AS count FROM public.rust_no_tx_failure_items",
        )
        .await?;
        assert_eq!(row_count, 1);

        let status = migrator.status(&pool).await?;
        assert_eq!(status.summary.failed, 1);

        let failed_entry = status
            .migrations
            .iter()
            .find(|entry| entry.script == "V3__rust_no_tx_failure.rs")
            .ok_or_else(|| "expected failed rust migration entry".to_string())?;
        assert_eq!(failed_entry.state, MigrationState::Failed);

        Ok::<(), Box<dyn Error + 'static>>(())
    })?;

    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn rust_migration_requires_registered_executor() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;

    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_rust_migration(&migrations_dir, "V9__missing_executor.rs")?;

    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url)?;

        let migrator = SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));

        let err = migrator.up(&pool).await.expect_err("expected validation error");
        assert!(
            matches!(err, SchemalaneError::Validation(ref message) if message.contains("missing Rust migration executor")),
            "expected Validation for missing Rust migration executor, got: {err}"
        );

        Ok::<(), Box<dyn Error + 'static>>(())
    })?;

    Ok(())
}

fn connection_string(
    node: &testcontainers::Container<testcontainers::GenericImage>,
) -> Result<String, Box<dyn Error + 'static>> {
    let host = node.get_host()?;
    let port = node.get_host_port_ipv4(5432)?;
    Ok(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres"
    ))
}

#[test]
#[ignore = "requires Docker daemon"]
fn sql_migration_failure_rolls_back_without_failed_row() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__fail.sql",
        "CREATE TABLE roll_a (id int); SELECT * FROM missing_table_xyz;",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(&migrations_dir));
        assert!(matches!(
            migrator.up(&pool).await,
            Err(SchemalaneError::MigrationExecution { .. })
        ));
        assert!(!table_exists(&pool, "roll_a").await?);
        assert_eq!(history_count(&pool, "TRUE").await?, 0);
        fs::write(
            migrations_dir.join("V1__fail.sql"),
            "CREATE TABLE roll_a (id int);",
        )?;
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        assert!(table_exists(&pool, "roll_a").await?);
        assert_eq!(history_count(&pool, "\"success\"").await?, 1);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn transactional_migration_and_history_commit_atomically() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__atomic.sql",
        "CREATE TABLE atomic_t (id int); INSERT INTO atomic_t VALUES (1);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        assert_eq!(
            scalar_i64(&pool, "SELECT COUNT(*) AS count FROM public.atomic_t").await?,
            1
        );
        assert_eq!(
            scalar_i64(
                &pool,
                "SELECT COUNT(*) AS count FROM public.flyway_schema_history WHERE \"success\""
            )
            .await?,
            1
        );
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn failed_transactional_migration_leaves_no_history_row() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__atomic_fail.sql",
        "CREATE TABLE atomic_fail (id int); SELECT * FROM missing_atomic_table;",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        assert!(matches!(
            migrator.up(&pool).await,
            Err(SchemalaneError::MigrationExecution { .. })
        ));
        let retry = migrator
            .up(&pool)
            .await
            .expect_err("the same migration is retried");
        assert!(matches!(retry, SchemalaneError::MigrationExecution { .. }));
        assert!(!table_exists(&pool, "atomic_fail").await?);
        assert_eq!(history_count(&pool, "TRUE").await?, 0);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn syntax_error_leaves_no_failed_row() -> Result<(), Box<dyn Error + 'static>> {
    for version in ["18", "19"] {
        let node = postgres(version).start()?;
        let db_url = connection_string(&node)?;
        let temp = TempDir::new()?;
        let migrations_dir = temp.path().join("migrations");
        fs::create_dir_all(&migrations_dir)?;
        let script = migrations_dir.join("V1__syntax.sql");
        fs::write(&script, "CREATE TABLE syntax_kept (id int);\nSELEC 1;\n")?;
        tokio::runtime::Runtime::new()?.block_on(async {
            let pool = create_pool(&db_url)?;
            let migrator = SchemalaneMigrator::new(
                SchemalaneConfig::new().with_migrations_dir(&migrations_dir),
            );
            let err = migrator
                .up(&pool)
                .await
                .expect_err("syntax error fails the migration");
            assert!(
                matches!(err, SchemalaneError::Validation(ref message) if message.contains("failed to parse") || message.contains("failed to split")),
                "{version}: {err}"
            );
            assert_eq!(history_count(&pool, "TRUE").await?, 0, "{version}");
            assert!(!table_exists(&pool, "syntax_kept").await?, "{version}");
            let retry = migrator
                .up(&pool)
                .await
                .expect_err("syntax error is retried");
            assert!(
                matches!(retry, SchemalaneError::Validation(_)),
                "{version}: {retry}"
            );
            fs::write(&script, "CREATE TABLE syntax_kept (id int);\n")?;
            assert_eq!(migrator.up(&pool).await?.applied.len(), 1, "{version}");
            assert!(table_exists(&pool, "syntax_kept").await?, "{version}");
            assert_eq!(history_count(&pool, "\"success\"").await?, 1, "{version}");
            Ok::<(), Box<dyn Error + 'static>>(())
        })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn failure_before_begin_leaves_no_failed_row() -> Result<(), Box<dyn Error + 'static>> {
    for version in ["18", "19"] {
        let node = postgres(version).start()?;
        let db_url = connection_string(&node)?;
        let temp = TempDir::new()?;
        let migrations_dir = temp.path().join("migrations");
        fs::create_dir_all(&migrations_dir)?;
        write_rust_migration(&migrations_dir, "V1__session.rs")?;
        write_migration(
            &migrations_dir,
            "V2__before_begin.sql",
            "CREATE TABLE before_begin (id int);",
        )?;
        tokio::runtime::Runtime::new()?.block_on(async {
            let pool = create_pool(&db_url)?;
            let mut migrator = SchemalaneMigrator::new(
                SchemalaneConfig::new().with_migrations_dir(&migrations_dir),
            );
            migrator.register_rust_migration(
                "V1__session.rs",
                RustMigrationExecutor::new(|client| {
                    Box::pin(async move {
                        client
                            .batch_execute("SET backslash_quote = on")
                            .await
                    })
                }),
            );
            let err = migrator
                .up(&pool)
                .await
                .expect_err("lexical settings fail before BEGIN");
            assert!(
                matches!(err, SchemalaneError::Validation(ref message) if message.contains("backslash_quote=on")),
                "{version}: {err}"
            );
            assert_eq!(history_count(&pool, "NOT \"success\"").await?, 0, "{version}");
            assert_eq!(history_count(&pool, "\"success\"").await?, 1, "{version}");
            assert!(!table_exists(&pool, "before_begin").await?, "{version}");
            let retry_pool = create_pool(&db_url)?;
            assert_eq!(
                migrator.up(&retry_pool).await?.applied.len(),
                1,
                "{version}"
            );
            assert!(table_exists(&retry_pool, "before_begin").await?, "{version}");
            assert_eq!(
                history_count(&retry_pool, "\"success\"").await?,
                2,
                "{version}"
            );
            Ok::<(), Box<dyn Error + 'static>>(())
        })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn committed_script_failure_keeps_failed_row() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__commit.sql",
        "CREATE TABLE committed_kept (id int);\nCOMMIT;\nSELECT 1/0;\n",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(&migrations_dir));
        let err = migrator
            .up(&pool)
            .await
            .expect_err("statement after COMMIT fails");
        assert!(
            matches!(err, SchemalaneError::MigrationExecution { .. }),
            "{err}"
        );
        assert!(table_exists(&pool, "committed_kept").await?);
        assert_eq!(history_count(&pool, "NOT \"success\"").await?, 1);
        let blocked = migrator
            .up(&pool)
            .await
            .expect_err("failed row blocks retry");
        assert!(
            matches!(blocked, SchemalaneError::FailedHistory(_)),
            "{blocked}"
        );
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

/// `IGNORE NULLS` is valid PostgreSQL and rejected by the pinned `pg_query`.
/// Re-parsing that rejection used to look like a non-transactional failure.
const UNPARSEABLE_VALID_SQL: &str = "SELECT lag(1) IGNORE NULLS OVER ()";

#[test]
#[ignore = "requires Docker daemon"]
fn unparseable_valid_sql_leaves_no_failed_row() -> Result<(), Box<dyn Error + 'static>> {
    // PostgreSQL 19 accepts IGNORE NULLS. The pinned parser is PostgreSQL 18.
    let node = postgres("19").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(&migrations_dir, "V1__unparsed.sql", UNPARSEABLE_VALID_SQL)?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = create_pool(&db_url)?;
        pool.get()
            .await?
            .batch_execute(UNPARSEABLE_VALID_SQL)
            .await
            .expect("PostgreSQL accepts the statement");
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(&migrations_dir));
        let err = migrator
            .up(&pool)
            .await
            .expect_err("client parse fails before execution");
        assert!(
            matches!(err, SchemalaneError::Validation(ref message) if message.contains("failed to parse") || message.contains("failed to split")),
            "{err}"
        );
        assert_eq!(history_count(&pool, "TRUE").await?, 0);
        let retry = migrator
            .up(&pool)
            .await
            .expect_err("parse error is retried");
        assert!(matches!(retry, SchemalaneError::Validation(_)), "{retry}");
        assert_eq!(history_count(&pool, "TRUE").await?, 0);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn existing_failed_history_row_still_blocks_until_repair() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(&migrations_dir, "V1__ok.sql", "CREATE TABLE kept (id int);")?;
    write_migration(
        &migrations_dir,
        "V2__next.sql",
        "CREATE TABLE next_t (id int);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(&migrations_dir));
        fs::remove_file(migrations_dir.join("V2__next.sql"))?;
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        let client = pool.get().await?;
        client
            .batch_execute(
                "INSERT INTO public.flyway_schema_history (\"installed_rank\", \"version\", \"description\", \"type\", \"script\", \"checksum\", \"installed_by\", \"execution_time\", \"success\") VALUES (2, '2', 'next', 'SQL', 'V2__next.sql', NULL, 'older', 0, false)",
            )
            .await?;
        drop(client);
        write_migration(
            &migrations_dir,
            "V2__next.sql",
            "CREATE TABLE next_t (id int);",
        )?;
        let err = migrator
            .up(&pool)
            .await
            .expect_err("an existing failed row still blocks");
        assert!(matches!(err, SchemalaneError::FailedHistory(_)));
        assert_eq!(err.exit_code(), 4);
        let removed = migrator.repair(&pool).await?;
        assert_eq!(removed.failed_rows_removed.len(), 1);
        assert_eq!(removed.failed_rows_removed[0].installed_rank, 2);
        assert_eq!(removed.failed_rows_removed[0].script, "V2__next.sql");
        assert_eq!(history_count(&pool, "\"success\"").await?, 1);
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        assert!(table_exists(&pool, "kept").await?);
        assert!(table_exists(&pool, "next_t").await?);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn lock_timeout_rolls_back_without_failed_row_and_retries() -> Result<(), Box<dyn Error + 'static>>
{
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__held.sql",
        "CREATE TABLE held (id int);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(&migrations_dir));
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        write_migration(
            &migrations_dir,
            "V2__alter.sql",
            "SET lock_timeout = '500ms'; ALTER TABLE held ADD COLUMN extra int;",
        )?;
        let holder = pool.get().await?;
        holder
            .batch_execute("BEGIN; LOCK TABLE held IN ACCESS EXCLUSIVE MODE")
            .await?;
        let err = migrator.up(&pool).await.expect_err("lock timeout");
        assert!(matches!(err, SchemalaneError::MigrationExecution { .. }));
        assert_eq!(history_count(&pool, "TRUE").await?, 1);
        assert_eq!(history_count(&pool, "\"success\"").await?, 1);
        let retry = migrator
            .up(&pool)
            .await
            .expect_err("lock timeout is retried");
        assert!(
            matches!(retry, SchemalaneError::MigrationExecution { .. }),
            "expected retry, got: {retry}"
        );
        holder.batch_execute("ROLLBACK").await?;
        drop(holder);
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        assert_eq!(history_count(&pool, "\"success\"").await?, 2);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn nontransactional_failure_keeps_failed_row_until_repair() -> Result<(), Box<dyn Error + 'static>>
{
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(&migrations_dir, "V1__t.sql", "CREATE TABLE t (id int);")?;
    write_migration(
        &migrations_dir,
        "V2__idx.sql",
        "CREATE INDEX CONCURRENTLY idx_t ON t (id); CREATE INDEX CONCURRENTLY missing_idx ON no_such (id);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(&migrations_dir));
        assert!(matches!(
            migrator.up(&pool).await,
            Err(SchemalaneError::MigrationExecution { .. })
        ));
        assert!(table_exists(&pool, "t").await?);
        assert!(table_exists(&pool, "idx_t").await?);
        assert!(!table_exists(&pool, "missing_idx").await?);
        assert_eq!(history_count(&pool, "NOT \"success\"").await?, 1);
        assert_eq!(history_count(&pool, "\"success\"").await?, 1);
        let blocked = migrator
            .up(&pool)
            .await
            .expect_err("failed non-transactional history blocks");
        assert!(matches!(blocked, SchemalaneError::FailedHistory(_)));
        assert_eq!(blocked.exit_code(), 4);
        let removed = migrator.repair(&pool).await?;
        assert_eq!(removed.failed_rows_removed.len(), 1);
        assert_eq!(removed.failed_rows_removed[0].script, "V2__idx.sql");
        assert!(table_exists(&pool, "idx_t").await?);
        assert_eq!(history_count(&pool, "\"success\"").await?, 1);
        assert_eq!(history_count(&pool, "NOT \"success\"").await?, 0);
        write_migration(
            &migrations_dir,
            "V2__idx.sql",
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_t ON t (id);",
        )?;
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        assert_eq!(history_count(&pool, "\"success\"").await?, 2);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn mixed_statements_records_no_history_row() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__mixed.sql",
        "CREATE TABLE t (id int); CREATE INDEX CONCURRENTLY i ON t (id);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        assert!(matches!(
            migrator.up(&pool).await,
            Err(SchemalaneError::MixedStatements { .. })
        ));
        assert_eq!(
            scalar_i64(
                &pool,
                "SELECT COUNT(*) AS count FROM public.flyway_schema_history"
            )
            .await?,
            0
        );
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn non_transactional_sql_executes_outside_txn() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(&migrations_dir, "V1__t.sql", "CREATE TABLE t (id int);")?;
    write_migration(
        &migrations_dir,
        "V2__idx.sql",
        "CREATE INDEX CONCURRENTLY idx_t ON t (id);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        assert_eq!(migrator.up(&pool).await?.applied.len(), 2);
        assert!(table_exists(&pool, "idx_t").await?);
        assert_eq!(
            scalar_i64(
                &pool,
                "SELECT COUNT(*) AS count FROM public.flyway_schema_history WHERE \"success\""
            )
            .await?,
            2
        );
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn up_blocks_while_lock_held() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(&migrations_dir, "V1__t.sql", "CREATE TABLE t (id int);")?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let holder = pool.get().await?;
        let key = derive_advisory_lock_id("public", "flyway_schema_history");
        holder
            .execute("SELECT pg_advisory_lock($1)", &[&key])
            .await?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), migrator.up(&pool))
                .await
                .is_err()
        );
        holder
            .execute("SELECT pg_advisory_unlock($1)", &[&key])
            .await?;
        assert_eq!(migrator.up(&pool).await?.applied.len(), 1);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn lock_released_after_successful_up() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(&migrations_dir, "V1__t.sql", "CREATE TABLE t (id int);")?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        migrator.up(&pool).await?;
        let client = pool.get().await?;
        let key = derive_advisory_lock_id("public", "flyway_schema_history");
        let row = client
            .query_one("SELECT pg_try_advisory_lock($1) AS acquired", &[&key])
            .await?;
        assert!(row.get::<_, bool>("acquired"));
        client
            .execute("SELECT pg_advisory_unlock($1)", &[&key])
            .await?;
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn failed_transactional_sql_records_no_history_row() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__session_fail.sql",
        "CREATE TABLE session_fail(id int); SELECT * FROM absent_session_table;",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        assert!(matches!(
            migrator.up(&pool).await,
            Err(SchemalaneError::MigrationExecution { .. })
        ));
        assert!(!table_exists(&pool, "session_fail").await?);
        assert_eq!(history_count(&pool, "TRUE").await?, 0);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn up_works_with_pool_max_size_one() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_migration(
        &migrations_dir,
        "V1__single.sql",
        "CREATE TABLE single_pool(id int);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool_with_size(&db_url, 1)?;
        let migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        let report = tokio::time::timeout(std::time::Duration::from_secs(5), migrator.up(&pool))
            .await
            .expect("size-one pool must not deadlock")?;
        assert_eq!(report.applied.len(), 1);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn cancelled_up_releases_detached_session_lock() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    write_rust_migration(&migrations_dir, "V1__sleep.rs")?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool_with_size(&db_url, 1)?;
        let mut migrator =
            SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir));
        migrator.register_rust_migration(
            "V1__sleep.rs",
            RustMigrationExecutor::new(|_| {
                Box::pin(async {
                    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                    Ok(())
                })
            }),
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(250), migrator.up(&pool))
                .await
                .is_err()
        );
        let key = derive_advisory_lock_id("public", "flyway_schema_history");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let client = pool.get().await?;
            let acquired: bool = client
                .query_one("SELECT pg_try_advisory_lock($1) AS acquired", &[&key])
                .await?
                .get("acquired");
            if acquired {
                client
                    .execute("SELECT pg_advisory_unlock($1)", &[&key])
                    .await?;
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "detached session lock was not released"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn baseline_marker_does_not_apply_older_versions() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = temp_migrations(&[
        ("V1__one.sql", "CREATE TABLE below_one (id int);"),
        ("V2__two.sql", "CREATE TABLE below_two (id int);"),
        ("V3__three.sql", "CREATE TABLE below_three (id int);"),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let migrations_dir = temp.path().join("migrations");
        let pool = create_pool(&db_url)?;
        insert_history_row(&pool, 1, Some("5"), "BASELINE", "<< Baseline >>", true).await?;
        let migrator = migrator_for(&migrations_dir);
        let report = migrator.up(&pool).await?;
        assert!(report.applied.is_empty());
        assert!(!table_exists(&pool, "below_one").await?);
        assert!(!table_exists(&pool, "below_two").await?);
        assert!(!table_exists(&pool, "below_three").await?);
        assert_eq!(history_count(&pool, "TRUE").await?, 1);
        let status = migrator.validate(&pool).await?;
        assert_eq!(status.summary.future, 0);
        assert_eq!(status.summary.pending, 0);
        assert!(status.migrations.iter().all(|entry| {
            entry.state != MigrationState::Future && entry.state != MigrationState::Pending
        }));
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn baseline_applies_only_versions_above_it() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = temp_migrations(&[
        ("V1__old.sql", "CREATE TABLE under_baseline (id int);"),
        ("V6__new.sql", "CREATE TABLE above_baseline (id int);"),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let migrations_dir = temp.path().join("migrations");
        let pool = create_pool(&db_url)?;
        insert_history_row(&pool, 1, Some("5"), "BASELINE", "<< Baseline >>", true).await?;
        let migrator = migrator_for(&migrations_dir);
        let report = migrator.up(&pool).await?;
        assert_eq!(
            report
                .applied
                .iter()
                .map(|applied| applied.script.as_str())
                .collect::<Vec<_>>(),
            vec!["V6__new.sql"]
        );
        assert!(!table_exists(&pool, "under_baseline").await?);
        assert!(table_exists(&pool, "above_baseline").await?);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn future_version_with_no_pending_is_reported() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = temp_migrations(&[
        ("V1__kept.sql", "CREATE TABLE kept_plain (id int);"),
        ("V4__ahead.sql", "CREATE TABLE ahead_plain (id int);"),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let migrations_dir = temp.path().join("migrations");
        let pool = create_pool(&db_url)?;
        let migrator = migrator_for(&migrations_dir);
        assert_eq!(migrator.up(&pool).await?.applied.len(), 2);
        fs::remove_file(migrations_dir.join("V4__ahead.sql"))?;
        let again = migrator.up(&pool).await?;
        assert!(again.applied.is_empty());
        assert_eq!(again.future, vec!["V4__ahead.sql".to_owned()]);
        let status = migrator.validate(&pool).await?;
        assert_eq!(status.summary.future, 1);
        assert_eq!(status.summary.pending, 0);
        let plan = migrator.plan_up(&pool).await?;
        assert!(plan.migrations.is_empty());
        assert_eq!(plan.future, vec!["V4__ahead.sql".to_owned()]);
        assert!(table_exists(&pool, "ahead_plain").await?);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn future_applied_row_rejects_pending_migrations() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = temp_migrations(&[
        ("V1__kept.sql", "CREATE TABLE kept_gap (id int);"),
        ("V5__ahead.sql", "CREATE TABLE ahead_gap (id int);"),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let migrations_dir = temp.path().join("migrations");
        let pool = create_pool(&db_url)?;
        pool.get()
            .await?
            .batch_execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            .await?;
        let migrator = migrator_for(&migrations_dir);
        migrator.up(&pool).await?;
        fs::remove_file(migrations_dir.join("V5__ahead.sql"))?;
        write_migration(
            &migrations_dir,
            "V2__gap.sql",
            "CREATE TABLE gap_two (id int);",
        )?;
        write_migration(
            &migrations_dir,
            "V3__gap.sql",
            "CREATE TABLE gap_three (id int);",
        )?;
        for result in [
            migrator.validate(&pool).await.map(|_| ()),
            migrator.plan_up(&pool).await.map(|_| ()),
            migrator.up(&pool).await.map(|_| ()),
            migrator
                .up_deferred(&pool, &DeferPolicy::default())
                .await
                .map(|_| ()),
        ] {
            let err = result.expect_err("pending work must fail while a future row exists");
            assert!(matches!(err, SchemalaneError::Validation(_)));
            assert_eq!(err.exit_code(), 2);
            assert!(err.to_string().contains("resolved migration not applied"));
        }
        assert!(!table_exists(&pool, "gap_two").await?);
        assert!(!table_exists(&pool, "gap_three").await?);
        assert_eq!(history_count(&pool, "TRUE").await?, 2);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn repeatable_history_row_is_missing_not_future() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = temp_migrations(&[("V1__kept.sql", "CREATE TABLE kept_repeatable (id int);")])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let migrations_dir = temp.path().join("migrations");
        let pool = create_pool(&db_url)?;
        let migrator = migrator_for(&migrations_dir);
        migrator.up(&pool).await?;
        insert_history_row(&pool, 2, None, "SQL", "R__seed.sql", true).await?;
        let status = migrator.status(&pool).await?;
        let repeatable = status
            .migrations
            .iter()
            .find(|entry| entry.script == "R__seed.sql")
            .expect("repeatable row");
        assert_eq!(repeatable.state, MigrationState::Missing);
        assert_eq!(status.summary.future, 0);
        let err = migrator
            .validate(&pool)
            .await
            .expect_err("missing repeatable");
        assert!(matches!(err, SchemalaneError::Drift(_)));
        assert_eq!(err.exit_code(), 3);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn future_row_rejects_deferred_pending_migration() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = temp_migrations(&[("V5__ahead.sql", "CREATE TABLE ahead_deferred (id int);")])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let migrations_dir = temp.path().join("migrations");
        let pool = create_pool(&db_url)?;
        pool.get()
            .await?
            .batch_execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            .await?;
        let migrator = migrator_for(&migrations_dir);
        migrator.up(&pool).await?;
        fs::remove_file(migrations_dir.join("V5__ahead.sql"))?;
        write_migration(
            &migrations_dir,
            "V2__defer.sql",
            "CREATE TABLE deferred_items (id int); CREATE INDEX deferred_items_idx ON deferred_items (id);",
        )?;
        let err = migrator
            .up_deferred(&pool, &DeferPolicy::default())
            .await
            .expect_err("deferred up must fail");
        assert!(matches!(err, SchemalaneError::Validation(_)));
        assert_eq!(err.exit_code(), 2);
        assert!(err.to_string().contains("resolved migration not applied"));
        assert!(!table_exists(&pool, "deferred_items").await?);
        assert!(!table_exists(&pool, "deferred_items_idx").await?);
        let client = pool.get().await?;
        let sidecar_exists: bool = client
            .query_one(
                "SELECT to_regclass('public.flyway_schema_history_deferred') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        assert!(!sidecar_exists);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn failed_future_row_blocks_with_exit_four() -> Result<(), Box<dyn Error + 'static>> {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let temp = temp_migrations(&[(
        "V1__local.sql",
        "CREATE TABLE after_failed_future (id int);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let migrations_dir = temp.path().join("migrations");
        let pool = create_pool(&db_url)?;
        insert_history_row(&pool, 1, Some("9"), "SQL", "V9__failed.sql", false).await?;
        let migrator = migrator_for(&migrations_dir);
        let err = migrator.up(&pool).await.expect_err("failed future row");
        assert!(matches!(err, SchemalaneError::FailedHistory(_)));
        assert_eq!(err.exit_code(), 4);
        assert!(!table_exists(&pool, "after_failed_future").await?);
        let status = migrator.status(&pool).await?;
        assert_eq!(
            status
                .migrations
                .iter()
                .find(|entry| entry.script == "V9__failed.sql")
                .map(|entry| entry.state),
            Some(MigrationState::Failed)
        );
        assert_eq!(status.summary.future, 0);
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

fn migrator_for(migrations_dir: &Path) -> SchemalaneMigrator {
    SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(migrations_dir))
}

fn temp_migrations(files: &[(&str, &str)]) -> Result<TempDir, Box<dyn Error + 'static>> {
    let temp = TempDir::new()?;
    let migrations_dir = temp.path().join("migrations");
    fs::create_dir_all(&migrations_dir)?;
    for (name, sql) in files {
        write_migration(&migrations_dir, name, sql)?;
    }
    Ok(temp)
}

async fn insert_history_row(
    pool: &Pool,
    rank: i32,
    version: Option<&str>,
    migration_type: &str,
    script: &str,
    success: bool,
) -> Result<(), Box<dyn Error + 'static>> {
    let client = pool.get().await?;
    client
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS public.flyway_schema_history (\
\"installed_rank\" INTEGER PRIMARY KEY,\
\"version\" VARCHAR(50),\
\"description\" VARCHAR(200) NOT NULL,\
\"type\" VARCHAR(20) NOT NULL,\
\"script\" VARCHAR(1000) NOT NULL,\
\"checksum\" INTEGER,\
\"installed_by\" VARCHAR(100) NOT NULL,\
\"installed_on\" TIMESTAMP NOT NULL DEFAULT now(),\
\"execution_time\" INTEGER NOT NULL,\
\"success\" BOOLEAN NOT NULL)",
        )
        .await?;
    let version = version.map(str::to_owned);
    client
        .execute(
            "INSERT INTO public.flyway_schema_history \
(\"installed_rank\", \"version\", \"description\", \"type\", \"script\", \"checksum\", \"installed_by\", \"execution_time\", \"success\") \
VALUES ($1, $2, $3, $4, $5, NULL, 'test', 0, $6)",
            &[&rank, &version, &script, &migration_type, &script, &success],
        )
        .await?;
    Ok(())
}

fn create_pool(db_url: &str) -> Result<Pool, Box<dyn Error + 'static>> {
    create_pool_with_size(db_url, 5)
}

fn create_pool_with_size(db_url: &str, max_size: usize) -> Result<Pool, Box<dyn Error + 'static>> {
    let pg_config: tokio_postgres::Config = db_url.parse()?;
    let mgr = deadpool_postgres::Manager::from_config(
        pg_config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    Ok(Pool::builder(mgr).max_size(max_size).build()?)
}

fn write_migration(
    migrations_dir: &Path,
    file_name: &str,
    sql: &str,
) -> Result<(), std::io::Error> {
    let path = migrations_dir.join(file_name);
    fs::write(path, sql)
}

fn write_rust_migration(migrations_dir: &Path, file_name: &str) -> Result<(), std::io::Error> {
    let path = migrations_dir.join(file_name);
    fs::write(
        path,
        r"
use tokio_postgres::Client;

pub async fn migration(client: &Client) -> Result<(), tokio_postgres::Error> {
    let _ = client;
    Ok(())
}
",
    )
}

async fn history_count(pool: &Pool, predicate: &str) -> Result<i64, Box<dyn Error + 'static>> {
    scalar_i64(
        pool,
        &format!("SELECT COUNT(*) AS count FROM public.flyway_schema_history WHERE {predicate}"),
    )
    .await
}

async fn scalar_i64(pool: &Pool, sql: &str) -> Result<i64, Box<dyn Error + 'static>> {
    let client = pool.get().await?;
    let row = client.query_one(sql, &[]).await?;
    Ok(row.get("count"))
}

async fn table_exists(pool: &Pool, table: &str) -> Result<bool, Box<dyn Error + 'static>> {
    let client = pool.get().await?;
    let regclass = format!("public.{table}");
    let row = client
        .query_one("SELECT to_regclass($1) IS NOT NULL AS exists", &[&regclass])
        .await?;
    Ok(row.get("exists"))
}

async fn create_rust_records(client: &tokio_postgres::Client) -> Result<(), tokio_postgres::Error> {
    client
        .batch_execute(
            r"
CREATE TABLE rust_records (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL
);
INSERT INTO rust_records(name) VALUES ('from-rust');
",
        )
        .await
}

async fn fail_after_insert(
    client: &tokio_postgres::Client,
    table_name: &str,
) -> Result<(), tokio_postgres::Error> {
    client
        .batch_execute(&format!(
            "CREATE TABLE {table_name} (id SERIAL PRIMARY KEY, note TEXT NOT NULL);"
        ))
        .await?;
    client
        .batch_execute(&format!(
            "INSERT INTO {table_name}(note) VALUES ('partial-write');"
        ))
        .await?;

    // Intentional failure via invalid SQL
    client
        .batch_execute("SELECT * FROM this_table_does_not_exist_intentional_failure")
        .await
}
