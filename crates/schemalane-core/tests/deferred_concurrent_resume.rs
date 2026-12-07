mod support;
use support::postgres;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    ApplyDeferredOptions, DeferPolicy, DeferredStatus, SchemalaneConfig, SchemalaneError,
    SchemalaneMigrator,
};
use std::error::Error;
use std::fs;
use std::path::Path;
use tempfile::TempDir;
use tokio_postgres::NoTls;

type TestResult = Result<(), Box<dyn Error + 'static>>;

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_index_retry_adopts_captured_oid() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX target_idx ON t(a);",
    )])?;

    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        let index_oid = seed_captured_index(&pool, &deferred).await?;

        let result = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
            .await?;
        assert_eq!(result.applied.len(), 1);
        assert_eq!(result.applied[0].status, DeferredStatus::Applied);

        let status = deferred.deferred_status(&pool).await?;
        assert_eq!(status.pending, 0);
        assert_eq!(status.applied, 1);

        let client = pool.get().await?;
        let row = client
            .query_one(
                "SELECT status, created_oid FROM bulk.flyway_schema_history_deferred",
                &[],
            )
            .await?;
        assert_eq!(row.get::<_, String>(0), "applied");
        assert_eq!(row.get::<_, Option<u32>>(1), Some(index_oid));
        drop(client);
        assert!(deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_index_retry_rejects_replaced_index() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX target_idx ON t(a);",
    )])?;

    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        let (definition, captured_oid) = seed_captured_index(&pool, &deferred).await?;

        let mut client = pool.get().await?;
        client.batch_execute("DROP INDEX bulk.target_idx").await?;
        let transaction = client.transaction().await?;
        transaction
            .batch_execute("SET LOCAL search_path TO bulk, pg_catalog")
            .await?;
        transaction.batch_execute(&definition).await?;
        transaction.commit().await?;
        let replacement_oid: u32 = client
            .query_one(
                "SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'bulk' AND c.relname = 'target_idx' AND c.relkind = 'i'",
                &[],
            )
            .await?
            .get(0);
        assert_ne!(replacement_oid, captured_oid);
        drop(client);

        let retry = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
            .await;
        let error = match retry {
            Err(error) => error,
            Ok(_) => panic!("retry should reject an index whose captured OID was replaced"),
        };
        match error {
            SchemalaneError::Validation(message) => {
                assert!(message.contains("missing or was replaced"), "{message}");
            }
            other => return Err(other.into()),
        }

        let status = deferred.deferred_status(&pool).await?;
        assert_eq!(status.entries.len(), 1);
        assert_eq!(status.pending, 1);
        assert_eq!(status.applied, 0);

        let client = pool.get().await?;
        let current_oid: u32 = client
            .query_one(
                "SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'bulk' AND c.relname = 'target_idx' AND c.relkind = 'i'",
                &[],
            )
            .await?
            .get(0);
        assert_eq!(current_oid, replacement_oid);
        let row = client
            .query_one(
                "SELECT status, created_oid FROM bulk.flyway_schema_history_deferred",
                &[],
            )
            .await?;
        assert_eq!(row.get::<_, String>(0), "pending");
        assert_eq!(row.get::<_, Option<u32>>(1), None);
        Ok(())
    })
}

async fn seed_captured_index(
    pool: &Pool,
    deferred: &SchemalaneMigrator,
) -> Result<(String, u32), Box<dyn Error + 'static>> {
    deferred.up_deferred(pool, &DeferPolicy::default()).await?;

    let mut client = pool.get().await?;
    let definition: String = client
        .query_one("SELECT sql FROM bulk.flyway_schema_history_deferred", &[])
        .await?
        .get(0);
    let transaction = client.transaction().await?;
    transaction
        .batch_execute("SET LOCAL search_path TO bulk, pg_catalog")
        .await?;
    transaction.batch_execute(&definition).await?;
    transaction.commit().await?;

    let index_oid: u32 = client
        .query_one(
            "SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'bulk' AND c.relname = 'target_idx' AND c.relkind = 'i'",
            &[],
        )
        .await?
        .get(0);
    let updated = client
        .execute(
            "UPDATE bulk.flyway_schema_history_deferred SET index_started = true, index_oid = $1 WHERE status = 'pending'",
            &[&index_oid],
        )
        .await?;
    assert_eq!(updated, 1);
    Ok((definition, index_oid))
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

fn create_pool(db_url: &str, max_size: usize) -> Result<Pool, Box<dyn Error + 'static>> {
    let mut pg_config: tokio_postgres::Config = db_url.parse()?;
    pg_config.options("-c search_path=pg_catalog");
    let manager = deadpool_postgres::Manager::from_config(
        pg_config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    Ok(Pool::builder(manager).max_size(max_size).build()?)
}

fn migrations(files: &[(&str, &str)]) -> Result<(TempDir, std::path::PathBuf), std::io::Error> {
    let temp = TempDir::new()?;
    let dir = temp.path().join("migrations");
    fs::create_dir_all(&dir)?;
    for (name, sql) in files {
        fs::write(dir.join(name), sql)?;
    }
    Ok((temp, dir))
}

fn migrator(dir: &Path, schema: &str) -> SchemalaneMigrator {
    SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_migrations_dir(dir),
    )
}
