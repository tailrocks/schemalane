//! Connection-pool progress for independent deferred apply operations.
use std::{error::Error, fs, time::Duration};

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{ApplyDeferredOptions, DeferPolicy, SchemalaneConfig, SchemalaneMigrator};
use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{ImageExt, runners::SyncRunner},
};
use tokio_postgres::NoTls;

#[test]
#[ignore = "requires Docker daemon"]
fn unrelated_target_progresses_while_another_waits_for_a_table_lock() -> Result<(), Box<dyn Error>>
{
    let node = Postgres::default().with_tag("18").start()?;
    let url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    );
    let temp = tempfile::TempDir::new()?;
    fs::write(
        temp.path().join("V1__index.sql"),
        "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let mut config: tokio_postgres::Config = url.parse()?;
        config.options("-c search_path=pg_catalog");
        let make_pool = |max_size| -> Result<Pool, Box<dyn Error>> {
            let manager = deadpool_postgres::Manager::from_config(config.clone(), NoTls, ManagerConfig { recycling_method: RecyclingMethod::Fast });
            Ok(Pool::builder(manager).max_size(max_size).build()?)
        };
        let pool = make_pool(4)?;
        let external = make_pool(1)?;
        let make_migrator = |schema: &str| SchemalaneMigrator::new(SchemalaneConfig::new().with_schema(schema).with_migrations_dir(temp.path()));
        make_migrator("a").up_deferred(&pool, &DeferPolicy::default()).await?;
        make_migrator("b").up_deferred(&pool, &DeferPolicy::default()).await?;
        let mut client = external.get().await?;
        let blocker = client.transaction().await?;
        blocker.batch_execute("LOCK TABLE a.flyway_schema_history IN ACCESS EXCLUSIVE MODE").await?;
        let a = make_migrator("a");
        let shared = pool.clone();
        let task = tokio::spawn(async move { a.apply_deferred(&shared, &ApplyDeferredOptions::new().with_concurrently(true)).await });
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if blocker.query_one("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks WHERE relation = 'a.flyway_schema_history'::regclass AND NOT granted)", &[]).await?.get::<_, bool>(0) { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok::<(), tokio_postgres::Error>(())
        }).await.expect("target A must wait for its history table")?;
        // A concurrent build can wait for old snapshots from unrelated sessions;
        // a regular build isolates whether A's wait monopolizes the shared pool.
        tokio::time::timeout(Duration::from_secs(15), make_migrator("b").apply_deferred(&pool, &ApplyDeferredOptions::new())).await.expect("target B must progress while A waits")?;
        assert!(!task.is_finished());
        blocker.commit().await?;
        tokio::time::timeout(Duration::from_secs(30), task).await???;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn saturated_pool_releases_target_lock_before_retrying() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().with_tag("18").start()?;
    let url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    );
    let temp = tempfile::TempDir::new()?;
    fs::write(
        temp.path().join("V1__index.sql"),
        "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let mut config: tokio_postgres::Config = url.parse()?;
        config.options("-c search_path=pg_catalog");
        let make_pool = |size| -> Result<Pool, Box<dyn Error>> {
            let manager = deadpool_postgres::Manager::from_config(config.clone(), NoTls, ManagerConfig { recycling_method: RecyclingMethod::Fast });
            Ok(Pool::builder(manager).max_size(size).build()?)
        };
        let pool = make_pool(2)?;
        let external = make_pool(1)?;
        let migrator = SchemalaneMigrator::new(SchemalaneConfig::new().with_schema("a").with_migrations_dir(temp.path()));
        migrator.up_deferred(&pool, &DeferPolicy::default()).await?;
        let held = pool.get().await?;
        let shared = pool.clone();
        let task = tokio::spawn(async move { migrator.apply_deferred(&shared, &ApplyDeferredOptions::new().with_concurrently(true)).await });
        let observer = external.get().await?;
        let lock_id = schemalane_core::derive_advisory_lock_id("a", "flyway_schema_history");
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if observer.query_one("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks WHERE locktype = 'advisory' AND granted)", &[]).await?.get::<_, bool>(0) { break; }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            loop {
                if observer.query_one("SELECT pg_catalog.pg_try_advisory_lock($1)", &[&lock_id]).await?.get::<_, bool>(0) {
                    observer.execute("SELECT pg_catalog.pg_advisory_unlock($1)", &[&lock_id]).await?;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<(), tokio_postgres::Error>(())
        }).await??;
        assert!(!task.is_finished());
        drop(held);
        tokio::time::timeout(Duration::from_secs(30), task).await???;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn apply_acquisition_times_out_and_releases_its_sessions() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().with_tag("18").start()?;
    let url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    );
    let temp = tempfile::TempDir::new()?;
    fs::write(
        temp.path().join("V1__index.sql"),
        "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let mut config: tokio_postgres::Config = url.parse()?;
        config.options("-c search_path=pg_catalog");
        let make_pool = |size| -> Result<Pool, Box<dyn Error>> {
            let manager = deadpool_postgres::Manager::from_config(
                config.clone(),
                NoTls,
                ManagerConfig {
                    recycling_method: RecyclingMethod::Fast,
                },
            );
            Ok(Pool::builder(manager).max_size(size).build()?)
        };
        let pool = make_pool(2)?;
        let external = make_pool(1)?;
        let migrator = SchemalaneMigrator::new(
            SchemalaneConfig::new()
                .with_schema("a")
                .with_migrations_dir(temp.path()),
        );
        migrator.up_deferred(&pool, &DeferPolicy::default()).await?;
        let blocker = external.get().await?;
        let lock_id = schemalane_core::derive_advisory_lock_id("a", "flyway_schema_history");
        blocker
            .execute("SELECT pg_catalog.pg_advisory_lock($1)", &[&lock_id])
            .await?;
        let error = tokio::time::timeout(
            Duration::from_secs(40),
            migrator.apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true)),
        )
        .await?
        .expect_err("contended acquisition must time out");
        assert!(
            error
                .to_string()
                .contains("timed out acquiring the deferred apply")
        );
        blocker
            .execute("SELECT pg_catalog.pg_advisory_unlock($1)", &[&lock_id])
            .await?;
        tokio::time::timeout(
            Duration::from_secs(30),
            migrator.apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true)),
        )
        .await??;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn no_new_index_needs_no_worker_slot() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().with_tag("18").start()?;
    let url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    );
    let temp = tempfile::TempDir::new()?;
    fs::write(
        temp.path().join("V1__fk.sql"),
        "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(id int); ALTER TABLE c ADD FOREIGN KEY(id) REFERENCES p(id);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let mut config: tokio_postgres::Config = url.parse()?;
        config.options("-c search_path=pg_catalog");
        let manager = deadpool_postgres::Manager::from_config(
            config,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        let pool = Pool::builder(manager).max_size(2).build()?;
        let migrator = SchemalaneMigrator::new(
            SchemalaneConfig::new()
                .with_schema("a")
                .with_migrations_dir(temp.path()),
        );
        migrator.up_deferred(&pool, &DeferPolicy::default()).await?;
        let held = pool.get().await?;
        let options = ApplyDeferredOptions::new().with_concurrently(true);
        tokio::time::timeout(
            Duration::from_secs(10),
            migrator.apply_deferred(&pool, &options),
        )
        .await??;
        tokio::time::timeout(
            Duration::from_secs(10),
            migrator.apply_deferred(&pool, &options),
        )
        .await??;
        drop(held);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn index_worker_is_released_before_waiting_on_foreign_key() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().with_tag("18").start()?;
    let url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    );
    let temp = tempfile::TempDir::new()?;
    fs::write(
        temp.path().join("V1__index_fk.sql"),
        "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(id int); CREATE INDEX c_idx ON c(id); ALTER TABLE c ADD FOREIGN KEY(id) REFERENCES p(id);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let mut config: tokio_postgres::Config = url.parse()?;
        config.options("-c search_path=pg_catalog");
        let make_pool = |size| -> Result<Pool, Box<dyn Error>> {
            let manager = deadpool_postgres::Manager::from_config(config.clone(), NoTls, ManagerConfig { recycling_method: RecyclingMethod::Fast });
            Ok(Pool::builder(manager).max_size(size).build()?)
        };
        let pool = make_pool(3)?;
        let external = make_pool(1)?;
        let make_migrator = |schema: &str| SchemalaneMigrator::new(SchemalaneConfig::new().with_schema(schema).with_migrations_dir(temp.path()));
        make_migrator("a").up_deferred(&pool, &DeferPolicy::default()).await?;
        make_migrator("b").up_deferred(&pool, &DeferPolicy::default()).await?;
        let mut observer = external.get().await?;
        let blocker = observer.transaction().await?;
        blocker.batch_execute("LOCK TABLE a.p IN ACCESS EXCLUSIVE MODE").await?;
        let a = make_migrator("a");
        let shared = pool.clone();
        let task = tokio::spawn(async move { a.apply_deferred(&shared, &ApplyDeferredOptions::new().with_concurrently(true)).await });
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if blocker.query_one("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks WHERE relation = 'a.p'::regclass AND NOT granted)", &[]).await?.get::<_, bool>(0) { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok::<(), tokio_postgres::Error>(())
        }).await??;
        tokio::time::timeout(Duration::from_secs(20), make_migrator("b").apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))).await??;
        assert!(!task.is_finished());
        blocker.commit().await?;
        tokio::time::timeout(Duration::from_secs(30), task).await???;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn worker_deadline_closes_coordinator_and_releases_target_lock() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().with_tag("18").start()?;
    let url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    );
    let temp = tempfile::TempDir::new()?;
    fs::write(
        temp.path().join("V1__index.sql"),
        "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let mut config: tokio_postgres::Config = url.parse()?;
        config.options("-c search_path=pg_catalog");
        let make_pool = |size| -> Result<Pool, Box<dyn Error>> {
            let manager = deadpool_postgres::Manager::from_config(
                config.clone(),
                NoTls,
                ManagerConfig {
                    recycling_method: RecyclingMethod::Fast,
                },
            );
            Ok(Pool::builder(manager).max_size(size).build()?)
        };
        let pool = make_pool(2)?;
        let external = make_pool(1)?;
        let migrator = SchemalaneMigrator::new(
            SchemalaneConfig::new()
                .with_schema("a")
                .with_migrations_dir(temp.path()),
        );
        migrator.up_deferred(&pool, &DeferPolicy::default()).await?;
        let held = pool.get().await?;
        let options = ApplyDeferredOptions::new().with_concurrently(true);
        let error = tokio::time::timeout(
            Duration::from_secs(40),
            migrator.apply_deferred(&pool, &options),
        )
        .await?
        .expect_err("saturated pool must reach the acquisition deadline");
        assert!(
            error
                .to_string()
                .contains("timed out acquiring the deferred apply")
        );
        let observer = external.get().await?;
        let lock_id = schemalane_core::derive_advisory_lock_id("a", "flyway_schema_history");
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if observer
                    .query_one("SELECT pg_catalog.pg_try_advisory_lock($1)", &[&lock_id])
                    .await?
                    .get::<_, bool>(0)
                {
                    observer
                        .execute("SELECT pg_catalog.pg_advisory_unlock($1)", &[&lock_id])
                        .await?;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<(), tokio_postgres::Error>(())
        })
        .await??;
        drop(held);
        tokio::time::timeout(
            Duration::from_secs(30),
            migrator.apply_deferred(&pool, &options),
        )
        .await??;
        Ok(())
    })
}
