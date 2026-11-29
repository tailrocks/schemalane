//! Ordering of ordinary index definitions during deferred migrations.

use std::{error::Error, fs};

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{ApplyDeferredOptions, DeferPolicy, SchemalaneConfig, SchemalaneMigrator};
use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{ImageExt, runners::SyncRunner},
};
use tokio_postgres::NoTls;

#[test]
#[ignore = "requires Docker daemon"]
fn expression_and_partial_indexes_run_in_order_while_plain_index_is_deferred()
-> Result<(), Box<dyn Error>> {
    let node = Postgres::default().with_tag("18").start()?;
    let url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    );
    let temp = tempfile::TempDir::new()?;
    fs::write(
        temp.path().join("V1__indexes.sql"),
        "CREATE TABLE t(a text, n int, s smallint, l bigint, b boolean, u uuid, v bytea, g int GENERATED ALWAYS AS (n + 1) STORED); \
         CREATE INDEX expression_idx ON t (lower(a)); \
         CREATE INDEX partial_idx ON t (a) WHERE a IS NOT NULL; \
         DO $$ BEGIN IF to_regclass('expression_idx') IS NULL OR to_regclass('partial_idx') IS NULL THEN RAISE EXCEPTION 'indexes missing'; END IF; END $$; \
         CREATE INDEX first_idx ON t (n); \
         CREATE INDEX text_idx ON t (a); \
         CREATE INDEX generated_idx ON t (g); \
         DO $$ BEGIN IF to_regclass('first_idx') IS NULL OR to_regclass('text_idx') IS NULL OR to_regclass('generated_idx') IS NULL THEN RAISE EXCEPTION 'indexes missing'; END IF; END $$; \
         CREATE INDEX plain_idx ON t (n, s, l, b, u, v);",
    )?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let config: tokio_postgres::Config = url.parse()?;
        let manager = deadpool_postgres::Manager::from_config(
            config,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        let pool = Pool::builder(manager).max_size(3).build()?;
        let migrator = SchemalaneMigrator::new(
            SchemalaneConfig::new()
                .with_schema("index_order")
                .with_migrations_dir(temp.path()),
        );
        migrator.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        assert!(
            client
                .query_one(
                    "SELECT pg_catalog.to_regclass('index_order.plain_idx') IS NULL",
                    &[]
                )
                .await?
                .get::<_, bool>(0)
        );
        drop(client);
        migrator
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        let client = pool.get().await?;
        assert!(
            client
                .query_one(
                    "SELECT pg_catalog.to_regclass('index_order.plain_idx') IS NOT NULL",
                    &[]
                )
                .await?
                .get::<_, bool>(0)
        );
        Ok(())
    })
}
