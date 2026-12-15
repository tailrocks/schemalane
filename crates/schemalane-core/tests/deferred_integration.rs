//! `PostgreSQL` integration tests for deferred indexes and foreign keys: apply the schema
//! without them, bulk-load with COPY, then apply the deferred set.

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use futures_util::{SinkExt, pin_mut};
use schemalane_core::{
    ApplyDeferredOptions, DeferPolicy, DeferredKind, DeferredStatus, FkMode, SchemalaneConfig,
    SchemalaneError, SchemalaneMigrator, derive_advisory_lock_id,
};
use std::collections::BTreeSet;
use std::error::Error;
use std::fs;
use std::io::Cursor;
use std::path::Path;
use std::time::Duration;
use tempfile::TempDir;

use tokio_postgres::NoTls;

mod support;
use support::postgres;

#[test]
#[ignore = "requires Docker daemon"]
fn untrusted_sidecar_metadata_is_rejected_before_loading() -> TestResult {
    let node = postgres("11").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__safe.sql",
        "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client.batch_execute("CREATE ROLE metadata_fixture NOLOGIN; CREATE SCHEMA wrong_owner; CREATE TABLE wrong_owner.flyway_schema_history_deferred (seq int); ALTER TABLE wrong_owner.flyway_schema_history_deferred OWNER TO metadata_fixture; COMMENT ON TABLE wrong_owner.flyway_schema_history_deferred IS 'schemalane deferred sidecar v1'; CREATE SCHEMA wrong_kind; CREATE VIEW wrong_kind.flyway_schema_history_deferred AS SELECT 1 AS seq; COMMENT ON VIEW wrong_kind.flyway_schema_history_deferred IS 'schemalane deferred sidecar v1'; CREATE SCHEMA writable; GRANT CREATE ON SCHEMA writable TO metadata_fixture; CREATE SCHEMA wrong_history; CREATE VIEW wrong_history.flyway_schema_history AS SELECT 1 AS installed_rank;").await?;
        client.batch_execute("CREATE SCHEMA wrong_schema AUTHORIZATION metadata_fixture").await?;
        drop(client);
        for schema in ["wrong_owner", "wrong_kind", "wrong_schema"] {
            assert!(matches!(migrator(&dir, schema).deferred_status(&pool).await, Err(SchemalaneError::Validation(_))), "{schema}");
        }
        assert!(matches!(migrator(&dir, "writable").up_deferred(&pool, &DeferPolicy::default()).await, Err(SchemalaneError::Validation(_))));
        assert!(matches!(migrator(&dir, "wrong_history").up_deferred(&pool, &DeferPolicy::default()).await, Err(SchemalaneError::Validation(_))));
        let client = pool.get().await?;
        assert!(!client.query_one("SELECT pg_catalog.to_regclass('writable.flyway_schema_history') IS NOT NULL", &[]).await?.get::<_, bool>(0));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn altered_sidecar_rows_are_rejected_before_execution() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__safe.sql",
        "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let runner = migrator(&dir, "bulk");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        let original: String = client.query_one("SELECT sql FROM bulk.flyway_schema_history_deferred", &[]).await?.get(0);
        for (changed, expected_error) in [(original.replace("idx", "other_idx"), "does not match its migration"), (format!("{original}; SELECT 1"), "exactly one statement")] {
            client.execute("UPDATE bulk.flyway_schema_history_deferred SET sql = $1", &[&changed]).await?;
            let error = runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await.expect_err("altered entry must be rejected");
            assert!(matches!(&error, SchemalaneError::Validation(message) if message.contains(expected_error)), "{error}");
            assert!(client.query_one("SELECT pg_catalog.to_regclass('bulk.idx') IS NULL AND pg_catalog.to_regclass('bulk.other_idx') IS NULL", &[]).await?.get::<_, bool>(0));
        }
        client.execute("UPDATE bulk.flyway_schema_history_deferred SET sql = $1", &[&original]).await?;
        client.batch_execute("CREATE ROLE row_fixture NOLOGIN; GRANT UPDATE ON bulk.flyway_schema_history_deferred TO row_fixture").await?;
        assert!(matches!(runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await, Err(SchemalaneError::Validation(_))));
        Ok(())
    })
}

type TestResult = Result<(), Box<dyn Error + 'static>>;

#[test]
#[ignore = "requires Docker daemon"]
fn event_trigger_writes_observe_foreign_keys_in_migration_order() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__tables.sql",
        "CREATE TABLE parent(id int PRIMARY KEY); CREATE TABLE child(pid int REFERENCES parent(id));",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client.batch_execute("CREATE FUNCTION public.insert_child_on_ddl() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_TAG = 'CREATE TABLE' AND pg_catalog.to_regclass('child') IS NOT NULL THEN INSERT INTO child(pid) VALUES (7); END IF; END $$; CREATE EVENT TRIGGER insert_child_on_ddl ON ddl_command_end EXECUTE FUNCTION public.insert_child_on_ddl();").await?;
        drop(client);
        for (schema, defer) in [("plain_event", false), ("deferred_event", true)] {
            let runner = migrator(&dir, schema);
            let error = if defer {
                runner.up_deferred(&pool, &DeferPolicy::default()).await.expect_err("foreign key must reject the trigger's insert")
            } else {
                runner.up(&pool).await.expect_err("foreign key must reject the trigger's insert")
            };
            assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)), "{schema}");
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn event_trigger_added_after_deferral_blocks_pending_ddl() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let runner = migrator(&dir, "event_pending");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        client.batch_execute("CREATE FUNCTION public.event_noop() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN END $$; CREATE EVENT TRIGGER event_noop ON ddl_command_end EXECUTE FUNCTION public.event_noop();").await?;
        drop(client);
        let error = runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await.expect_err("pending work must not run with an event trigger");
        assert!(error.to_string().contains("event trigger"), "{error}");
        fs::write(dir.join("V2__alter.sql"), "ALTER TABLE t ALTER COLUMN a TYPE bigint;")?;
        let error = runner.up_deferred(&pool, &DeferPolicy::default()).await.expect_err("migration flush must not run with an event trigger");
        assert!(error.to_string().contains("event trigger"), "{error}");
        assert_eq!(runner.deferred_status(&pool).await?.pending, 1);
        drop(temp);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn descendant_foreign_key_checks_generated_expression_rewrite() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        (
            "V1__child.sql",
            "CREATE TABLE r(id int PRIMARY KEY); INSERT INTO r VALUES (1); CREATE TABLE p(a int, g int GENERATED ALWAYS AS (a) STORED); CREATE TABLE c() INHERITS (p); INSERT INTO c(a) VALUES (1); ALTER TABLE c ADD CONSTRAINT child_fk FOREIGN KEY(g) REFERENCES r(id);",
        ),
        (
            "V2__expression.sql",
            "ALTER TABLE p ALTER COLUMN g SET EXPRESSION AS (a + 1);",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for (schema, deferred) in [("expression_plain", false), ("expression_deferred", true)] {
            let runner = migrator(&dir, schema);
            let error = if deferred {
                runner.up_deferred(&pool, &DeferPolicy::default()).await.expect_err("rewrite must reject the descendant FK violation")
            } else {
                runner.up(&pool).await.expect_err("rewrite must reject the descendant FK violation")
            };
            assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)), "{schema}");
            let client = pool.get().await?;
            let value: i32 = client.query_one(&format!("SELECT g FROM {schema}.c"), &[]).await?.get(0);
            assert_eq!(value, 1, "{schema}");
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_partition_and_generated_names_match_plain_execution() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let cases = [
            "CREATE TABLE r(id int PRIMARY KEY); CREATE TABLE p(k int, x int, CONSTRAINT fk FOREIGN KEY(x) REFERENCES r) PARTITION BY RANGE(k); CREATE TABLE c(k int, x int, CONSTRAINT fk FOREIGN KEY(x) REFERENCES r); ALTER TABLE p ATTACH PARTITION c FOR VALUES FROM (0) TO (10);",
            "CREATE TABLE r(id int PRIMARY KEY); CREATE TABLE p(k int, x int) PARTITION BY RANGE(k); CREATE TABLE c PARTITION OF p FOR VALUES FROM (0) TO (10) PARTITION BY RANGE(k); CREATE TABLE leaf PARTITION OF c FOR VALUES FROM (0) TO (10); ALTER TABLE p ADD CONSTRAINT fk FOREIGN KEY(x) REFERENCES r(id); ALTER TABLE c DETACH PARTITION leaf;",
            "CREATE TABLE p(id int PRIMARY KEY) PARTITION BY RANGE(id); CREATE TABLE c PARTITION OF p FOR VALUES FROM (0) TO (10); CREATE TABLE r(pid int REFERENCES c(id)); ALTER TABLE p DROP CONSTRAINT p_pkey CASCADE;",
            "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE q(id int PRIMARY KEY); CREATE TABLE c (FOREIGN KEY(id) REFERENCES p, id int REFERENCES q DEFERRABLE); ALTER TABLE c DROP CONSTRAINT c_id_fkey;",
            "CREATE TABLE z(x int); CREATE TABLE p(x int) PARTITION BY RANGE(x); CREATE TABLE c PARTITION OF p FOR VALUES FROM (0) TO (10); CREATE INDEX c_x_idx ON z(x); CREATE INDEX parentidx ON p(x);",
            "CREATE TABLE p(x int) PARTITION BY RANGE(x); CREATE TABLE c PARTITION OF p FOR VALUES FROM (0) TO (10); CREATE INDEX parentidx ON p(x); COMMENT ON INDEX c_x_idx IS 'child'; ALTER INDEX c_x_idx RENAME TO child_renamed;",
            "CREATE TABLE r(id int PRIMARY KEY); CREATE TABLE c(x int, CONSTRAINT fk FOREIGN KEY(x) REFERENCES r); ALTER TABLE c ALTER CONSTRAINT fk DEFERRABLE INITIALLY DEFERRED;",
        ];
        let pool = create_pool(&db_url, 4)?;
        for (i, sql) in cases.iter().enumerate() {
            let (_temp, dir) = migrations(&[("V1__case.sql", sql)])?;
            let plain = format!("ordering_plain_{i}");
            let bulk = format!("ordering_bulk_{i}");
            migrator(&dir, &plain).up(&pool).await?;
            let runner = migrator(&dir, &bulk);
            runner.up_deferred(&pool, &DeferPolicy::default()).await?;
            runner.apply_deferred(&pool, &ApplyDeferredOptions::new().with_parallelism(3)).await?;
            assert_eq!(constraint_definitions(&pool, &bulk).await?, constraint_definitions(&pool, &plain).await?, "case {i}");
            assert_eq!(index_definitions(&pool, &bulk).await?, index_definitions(&pool, &plain).await?, "case {i}");
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn transaction_settings_precede_internal_queries() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        (
            "V1__pending.sql",
            "CREATE TABLE t(x int); CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(x int, CONSTRAINT fk FOREIGN KEY(x) REFERENCES p(id) DEFERRABLE); CREATE INDEX t_x_idx ON t(x);",
        ),
        (
            "V2__transaction.sql",
            "SHOW transaction_isolation; LOCK TABLE t IN ACCESS SHARE MODE; NOTIFY migration_events; SET CONSTRAINTS fk DEFERRED; SET CONSTRAINTS ALL DEFERRED; SET CONSTRAINTS ALL IMMEDIATE; SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; CREATE TABLE marker(x int);",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        migrator(&dir, "txn_up").up(&pool).await?;
        migrator(&dir, "txn_fresh").fresh(&pool, true).await?;
        let runner = migrator(&dir, "txn_deferred");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        runner
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert_eq!(
            index_definitions(&pool, "txn_deferred").await?,
            index_definitions(&pool, "txn_up").await?
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn prior_foreign_key_flush_works_with_read_only_default() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        (
            "V1__foreign_key.sql",
            "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(x int, CONSTRAINT fk FOREIGN KEY(x) REFERENCES p(id) DEFERRABLE); SET default_transaction_read_only = on;",
        ),
        (
            "V2__transaction.sql",
            "SET CONSTRAINTS fk DEFERRED; SET TRANSACTION READ WRITE; CREATE TABLE marker(x int);",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        migrator(&dir, "read_only_plain").up(&pool).await?;
        let runner = migrator(&dir, "read_only_deferred");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(
            constraint_definitions(&pool, "read_only_deferred").await?,
            constraint_definitions(&pool, "read_only_plain").await?
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn added_check_cannot_write_around_pending_foreign_key() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__check.sql",
        "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(p int); CREATE TABLE target(id int); INSERT INTO target VALUES (1); CREATE FUNCTION bad_check(int) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN INSERT INTO c VALUES (99); RETURN true; END $$; ALTER TABLE c ADD FOREIGN KEY(p) REFERENCES p(id); ALTER TABLE target ADD CHECK (bad_check(id));",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for error in [migrator(&dir, "plain").up(&pool).await.expect_err("plain rejects orphan"), migrator(&dir, "bulk").up_deferred(&pool, &DeferPolicy::default()).await.expect_err("deferred must reject orphan")] {
            assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn distinct_targets_share_two_connection_pool_without_deadlock() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let external = create_pool(&db_url, 1)?;
        migrator(&dir, "a").up_deferred(&pool, &DeferPolicy::default()).await?;
        migrator(&dir, "b").up_deferred(&pool, &DeferPolicy::default()).await?;
        let mut blocker = external.get().await?;
        let transaction = blocker.transaction().await?;
        transaction.batch_execute("LOCK TABLE a.flyway_schema_history, b.flyway_schema_history IN ACCESS EXCLUSIVE MODE").await?;
        let runner_a = migrator(&dir, "a");
        let runner_b = migrator(&dir, "b");
        let pool_a = pool.clone();
        let pool_b = pool.clone();
        let a = tokio::spawn(async move { runner_a.apply_deferred(&pool_a, &ApplyDeferredOptions::new().with_concurrently(true)).await });
        let b = tokio::spawn(async move { runner_b.apply_deferred(&pool_b, &ApplyDeferredOptions::new().with_concurrently(true)).await });
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let waiting: i64 = transaction.query_one("SELECT count(*) FROM pg_catalog.pg_locks WHERE relation IN ('a.flyway_schema_history'::regclass, 'b.flyway_schema_history'::regclass) AND NOT granted", &[]).await?.get(0);
                if waiting == 2 { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok::<(), tokio_postgres::Error>(())
        }).await??;
        transaction.commit().await?;
        tokio::time::timeout(Duration::from_secs(30), async { a.await??; b.await??; Ok::<(), Box<dyn Error>>(()) }).await.expect("appliers must not exhaust the shared pool")?;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn parent_column_rename_preserves_deferred_child_foreign_key() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__rename.sql",
        "CREATE TABLE ref(id int PRIMARY KEY); CREATE TABLE p(id int) PARTITION BY RANGE(id); CREATE TABLE c PARTITION OF p FOR VALUES FROM (0) TO (10); ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY(id) REFERENCES ref(id); ALTER TABLE p RENAME COLUMN id TO renamed;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        migrator(&dir, "plain").up(&pool).await?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert_eq!(
            constraint_definitions(&pool, "bulk").await?,
            constraint_definitions(&pool, "plain").await?
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn partial_index_uses_migration_date_style() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__date.sql",
        "CREATE TABLE t(d date); SET DateStyle TO 'ISO, DMY'; CREATE INDEX idx ON t(d) WHERE d >= '02/03/2020'::date;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        migrator(&dir, "plain").up(&pool).await?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert_eq!(
            index_definitions(&pool, "bulk").await?,
            index_definitions(&pool, "plain").await?
        );
        let concurrent = migrator(&dir, "concurrent");
        concurrent
            .up_deferred(&pool, &DeferPolicy::default())
            .await?;
        concurrent
            .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
            .await?;
        assert_eq!(
            index_definitions(&pool, "concurrent").await?,
            index_definitions(&pool, "plain").await?
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn partial_index_preserves_later_migration_date_style() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__date.sql",
        "CREATE TABLE t(d date); SET DateStyle TO 'ISO, DMY'; CREATE INDEX idx ON t(d) WHERE d >= '02/03/2020'::date; SET DateStyle TO 'ISO, MDY'; ALTER TABLE t ADD COLUMN extra int; CREATE TABLE result(d date); INSERT INTO result VALUES ('02/03/2020');",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        migrator(&dir, "plain").up(&pool).await?;
        migrator(&dir, "bulk").up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(index_definitions(&pool, "bulk").await?, index_definitions(&pool, "plain").await?);
        let client = pool.get().await?;
        let dates = client.query_one("SELECT to_char((SELECT d FROM plain.result), 'YYYY-MM-DD'), to_char((SELECT d FROM bulk.result), 'YYYY-MM-DD')", &[]).await?;
        assert_eq!(dates.get::<_, String>(0), "2020-02-03");
        assert_eq!(dates.get::<_, String>(1), "2020-02-03");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_preflight_ignores_application_pg_class() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__shadow.sql",
        "CREATE SCHEMA shadow; CREATE TABLE shadow.pg_class(oid oid, relkind \"char\"); CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let options = ApplyDeferredOptions::new()
            .with_concurrently(true)
            .with_session_setting("search_path", "shadow, pg_catalog, bulk");
        let report = deferred.apply_deferred(&pool, &options).await?;
        assert_eq!(report.applied.len(), 1);
        assert!(deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_record_and_apply_ignore_shadowed_catalogs() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__shadow.sql",
        "CREATE SCHEMA shadow; CREATE TABLE shadow.pg_class AS TABLE pg_catalog.pg_class WITH NO DATA; CREATE TABLE shadow.pg_index AS TABLE pg_catalog.pg_index WITH NO DATA; CREATE TABLE shadow.pg_constraint AS TABLE pg_catalog.pg_constraint WITH NO DATA; CREATE TABLE shadow.pg_namespace AS TABLE pg_catalog.pg_namespace WITH NO DATA; CREATE VIEW shadow.pg_stat_activity AS SELECT * FROM pg_catalog.pg_stat_activity WHERE false; CREATE VIEW shadow.pg_stat_progress_create_index AS SELECT * FROM pg_catalog.pg_stat_progress_create_index WHERE false; CREATE TABLE parent(a int PRIMARY KEY); CREATE TABLE child(a int); CREATE TABLE t(a int); SET search_path TO shadow, pg_catalog, bulk; ALTER TABLE bulk.child ADD CONSTRAINT child_fk FOREIGN KEY(a) REFERENCES bulk.parent(a); CREATE INDEX t_idx ON bulk.t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 2);
        let report = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
            .await?;
        assert_eq!(report.applied.len(), 2);
        let verify_pool = create_pool(&db_url, 1)?;
        let client = verify_pool.get().await?;
        client
            .batch_execute("SET search_path TO shadow, pg_catalog, bulk")
            .await?;
        drop(client);
        let client = verify_pool.get().await?;
        let path: String = client
            .query_one("SELECT current_setting('search_path')", &[])
            .await?
            .get(0);
        assert_eq!(path, "shadow, pg_catalog, bulk");
        drop(client);
        assert!(deferred.verify_deferred(&verify_pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn partitioned_only_index_is_available_for_child_attachment() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__partitioned_index.sql",
        "CREATE TABLE t(a int); CREATE TABLE p(a int) PARTITION BY RANGE(a); CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10); CREATE INDEX p_idx ON ONLY p(a); CREATE INDEX p1_idx ON p1(a); ALTER INDEX p_idx ATTACH PARTITION p1_idx; CREATE INDEX t_idx ON ONLY t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        migrator(&dir, "plain").up(&pool).await?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 1);
        deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        let client = pool.get().await?;
        let attached: bool = client.query_one("SELECT i.indisvalid AND EXISTS (SELECT 1 FROM pg_inherits WHERE inhparent = 'bulk.p_idx'::regclass AND inhrelid = 'bulk.p1_idx'::regclass) FROM pg_index i WHERE i.indexrelid = 'bulk.p_idx'::regclass", &[]).await?.get(0);
        assert!(attached);
        drop(client);
        assert_eq!(index_definitions(&pool, "bulk").await?, index_definitions(&pool, "plain").await?);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn partitioned_index_flushes_prior_index_in_migration_order() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__indexes.sql",
        "CREATE TABLE t(a int); CREATE TABLE p(a int) PARTITION BY RANGE(a); CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10); CREATE INDEX t_idx ON t(a); CREATE INDEX p_idx ON p(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let status = deferred.deferred_status(&pool).await?;
        assert_eq!(status.pending, 0);
        assert_eq!(status.applied, 1);
        let client = pool.get().await?;
        assert!(
            client
                .query_one("SELECT to_regclass('bulk.t_idx') IS NOT NULL AND to_regclass('bulk.p_idx') IS NOT NULL", &[])
                .await?
                .get::<_, bool>(0)
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_missing_target_is_rejected_before_any_build() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__indexes.sql",
        "CREATE TABLE t(a int); CREATE TABLE missing(a int); CREATE INDEX t_idx ON t(a); CREATE INDEX missing_idx ON missing(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        client.batch_execute("DROP TABLE bulk.missing").await?;
        drop(client);
        assert!(
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
                .await
                .is_err()
        );
        let after_missing = deferred.deferred_status(&pool).await?;
        assert_eq!(after_missing.pending, 2);
        assert_eq!(after_missing.applied, 0);
        let client = pool.get().await?;
        assert!(
            client
                .query_one("SELECT to_regclass('bulk.t_idx') IS NULL", &[])
                .await?
                .get::<_, bool>(0)
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn competing_appliers_do_not_exhaust_two_connection_pool() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let external = create_pool(&db_url, 1)?;
        migrator(&dir, "bulk").up_deferred(&pool, &DeferPolicy::default()).await?;
        let mut client = external.get().await?;
        let writer = client.transaction().await?;
        writer.batch_execute("LOCK TABLE bulk.t IN ROW EXCLUSIVE MODE").await?;
        let first = migrator(&dir, "bulk");
        let first_pool = pool.clone();
        let task1 = tokio::spawn(async move { first.apply_deferred(&first_pool, &ApplyDeferredOptions::new().with_concurrently(true)).await });
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                writer.batch_execute("SELECT pg_stat_clear_snapshot()").await?;
                if writer.query_one("SELECT EXISTS (SELECT 1 FROM pg_stat_progress_create_index WHERE relid = 'bulk.t'::regclass AND index_relid <> 0)", &[]).await?.get::<_, bool>(0) { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok::<(), tokio_postgres::Error>(())
        }).await??;
        let second = migrator(&dir, "bulk");
        let second_pool = pool.clone();
        let task2 = tokio::spawn(async move { second.apply_deferred(&second_pool, &ApplyDeferredOptions::new().with_concurrently(true)).await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        writer.commit().await?;
        tokio::time::timeout(Duration::from_secs(30), async { task1.await??; task2.await??; Ok::<(), Box<dyn Error>>(()) }).await??;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_handoff_works_with_repeatable_read_default() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred
            .apply_deferred(
                &pool,
                &ApplyDeferredOptions::new()
                    .with_concurrently(true)
                    .with_session_setting("default_transaction_isolation", "repeatable read"),
            )
            .await?;
        assert!(deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn interrupted_migration_with_flushed_index_is_not_replayed() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        ("V1__table.sql", "CREATE TABLE t(a int);"),
        (
            "V2__retry.sql",
            "CREATE INDEX CONCURRENTLY idx ON t(a); DROP INDEX CONCURRENTLY idx; CREATE INDEX CONCURRENTLY IF NOT EXISTS bad ON missing(a);",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        assert!(deferred.up_deferred(&pool, &DeferPolicy::default()).await.is_err());
        let client = pool.get().await?;
        client.batch_execute("DELETE FROM bulk.flyway_schema_history WHERE NOT success; CREATE TABLE bulk.missing(a int)").await?;
        drop(client);
        let error = deferred.up_deferred(&pool, &DeferPolicy::default()).await.expect_err("replay is unsafe");
        assert!(error.to_string().contains("cannot safely replay"), "{error}");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn materialized_view_index_cannot_steal_unnamed_index_name() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__view.sql",
        "CREATE TABLE t(a int); CREATE MATERIALIZED VIEW mv AS SELECT a FROM t; CREATE INDEX ON t(a); CREATE INDEX t_a_idx ON mv(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for error in [migrator(&dir, "plain").up(&pool).await.expect_err("plain must conflict"), migrator(&dir, "bulk").up_deferred(&pool, &DeferPolicy::default()).await.expect_err("deferred must conflict")] {
            assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::DUPLICATE_TABLE)));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn volatile_type_rewrite_cannot_bypass_foreign_key() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__type.sql",
        "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(p int); CREATE TABLE target(a text); INSERT INTO target VALUES('1'); CREATE FUNCTION bad_rewrite() RETURNS int LANGUAGE plpgsql AS $$ BEGIN INSERT INTO c VALUES(99); RETURN 1; END $$; ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY(p) REFERENCES p(id); ALTER TABLE target ALTER COLUMN a TYPE int USING bad_rewrite();",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for error in [migrator(&dir, "plain").up(&pool).await.expect_err("plain rejects"), migrator(&dir, "bulk").up_deferred(&pool, &DeferPolicy::default()).await.expect_err("deferred rejects")] {
            assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_build_holds_both_pool_permits() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let external = create_pool(&db_url, 1)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let mut holder = external.get().await?;
        let transaction = holder.transaction().await?;
        transaction
            .batch_execute("LOCK TABLE bulk.t IN ROW EXCLUSIVE MODE")
            .await?;
        let runner = migrator(&dir, "bulk");
        let runner_pool = pool.clone();
        let apply = tokio::spawn(async move {
            runner
                .apply_deferred(
                    &runner_pool,
                    &ApplyDeferredOptions::new().with_concurrently(true),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(30), async {
            while pool.status().size != 2 || pool.status().available != 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        assert!(
            tokio::time::timeout(Duration::from_millis(300), pool.get())
                .await
                .is_err()
        );
        transaction.commit().await?;
        apply.await??;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_index_lock_timeout_can_retry() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let mut holder = pool.get().await?;
        let transaction = holder.transaction().await?;
        transaction
            .batch_execute("LOCK TABLE bulk.t IN SHARE UPDATE EXCLUSIVE MODE")
            .await?;
        let runner = migrator(&dir, "bulk");
        let runner_pool = pool.clone();
        let apply = tokio::spawn(async move {
            runner
                .apply_deferred(
                    &runner_pool,
                    &ApplyDeferredOptions::new()
                        .with_concurrently(true)
                        .with_session_setting("lock_timeout", "200ms"),
                )
                .await
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        transaction.commit().await?;
        assert!(apply.await?.is_err());
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
            .await?;
        assert!(deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn repaired_unchanged_nontransactional_migration_resumes() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        ("V1__table.sql", "CREATE TABLE t(a int);"),
        (
            "V2__retry.sql",
            "CREATE INDEX CONCURRENTLY good_idx ON t(a); DROP INDEX CONCURRENTLY missing_idx;",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        assert!(deferred.up_deferred(&pool, &DeferPolicy::default()).await.is_err());
        let client = pool.get().await?;
        client.batch_execute("DELETE FROM bulk.flyway_schema_history WHERE NOT success; CREATE INDEX missing_idx ON bulk.t(a)").await?;
        drop(client);
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        assert!(deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn active_migration_keeps_pool_permit_while_waiting_for_table_lock() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[("V1__table.sql", "ALTER TABLE t ADD COLUMN b int;")])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 1)?;
        let external = create_pool(&db_url, 1)?;
        let mut blocker = external.get().await?;
        blocker.batch_execute("CREATE SCHEMA bulk; CREATE TABLE bulk.t(a int)").await?;
        let transaction = blocker.transaction().await?;
        transaction.batch_execute("LOCK TABLE bulk.t IN ACCESS EXCLUSIVE MODE").await?;
        let runner = migrator(&dir, "bulk");
        let runner_pool = pool.clone();
        let run = tokio::spawn(async move { runner.up(&runner_pool).await });
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                transaction.batch_execute("SELECT pg_stat_clear_snapshot()").await?;
                if transaction.query_one("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE query LIKE 'ALTER TABLE t ADD COLUMN b%' AND wait_event_type = 'Lock')", &[]).await?.get::<_, bool>(0) { break; }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<(), tokio_postgres::Error>(())
        }).await??;
        assert!(
            tokio::time::timeout(Duration::from_millis(300), pool.get())
                .await
                .is_err()
        );
        transaction.commit().await?;
        run.await??;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn materialized_view_index_runs_without_deferral() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__view.sql",
        "CREATE TABLE t(a int); CREATE MATERIALIZED VIEW mv AS SELECT a FROM t; CREATE INDEX mv_idx ON mv(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 1)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 0);
        let client = pool.get().await?;
        assert!(
            client
                .query_one("SELECT to_regclass('bulk.mv_idx') IS NOT NULL", &[])
                .await?
                .get::<_, bool>(0)
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn schema_rename_flushes_foreign_keys_referencing_it() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__schema.sql",
        "CREATE SCHEMA original; CREATE TABLE original.p(id int PRIMARY KEY); CREATE TABLE c(p int); ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY(p) REFERENCES original.p(id); ALTER SCHEMA original RENAME TO renamed;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        let matches: bool = client.query_one("SELECT confrelid = 'renamed.p'::regclass FROM pg_constraint WHERE conname = 'c_fk'", &[]).await?.get(0);
        assert!(matches);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn volatile_column_default_cannot_bypass_foreign_key() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__default.sql",
        "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(p int); CREATE TABLE target(id int); INSERT INTO target VALUES(1); CREATE FUNCTION bad_default() RETURNS int LANGUAGE plpgsql AS $$ BEGIN INSERT INTO c VALUES(99); RETURN 1; END $$; ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY(p) REFERENCES p(id); ALTER TABLE target ADD COLUMN x int DEFAULT bad_default();",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for error in [migrator(&dir, "plain").up(&pool).await.expect_err("plain rejects"), migrator(&dir, "bulk").up_deferred(&pool, &DeferPolicy::default()).await.expect_err("deferred rejects")] {
            assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_index_rejects_old_postgres_without_changing_state() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let error = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
            .await
            .expect_err("PostgreSQL 11 lacks progress reporting");
        assert!(error.to_string().contains("PostgreSQL 12"), "{error}");
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert!(deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_index_recording_blocks_replacement() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int,b int); CREATE INDEX target_idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let external = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let mut writer = external.get().await?;
        let writer_tx = writer.transaction().await?;
        writer_tx.batch_execute("LOCK TABLE bulk.t IN ROW EXCLUSIVE MODE").await?;
        let runner = migrator(&dir, "bulk");
        let runner_pool = pool.clone();
        let apply = tokio::spawn(async move { runner.apply_deferred(&runner_pool, &ApplyDeferredOptions::new().with_concurrently(true)).await });
        tokio::time::timeout(Duration::from_secs(45), async {
            loop {
                writer_tx.batch_execute("SELECT pg_catalog.pg_stat_clear_snapshot()").await?;
                let found: bool = writer_tx.query_one("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_progress_create_index WHERE relid = 'bulk.t'::regclass AND index_relid <> 0) AND EXISTS (SELECT 1 FROM bulk.flyway_schema_history_deferred WHERE index_oid IS NOT NULL)", &[]).await?.get(0);
                if found { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok::<(), tokio_postgres::Error>(())
        }).await.expect("index identity must be recorded")?;
        let mut holder = external.get().await?;
        let holder_tx = holder.transaction().await?;
        holder_tx.query_one("SELECT seq FROM bulk.flyway_schema_history_deferred FOR UPDATE", &[]).await?;
        // Drop the snapshot before the table lock is released. CREATE INDEX
        // CONCURRENTLY waits for it, and a later statement would publish another.
        holder_tx.batch_execute("SELECT pg_catalog.pg_stat_clear_snapshot()").await?;
        writer_tx.commit().await?;
        drop(writer);
        let observer = external.get().await?;
        tokio::time::timeout(Duration::from_secs(45), async {
            loop {
                observer.batch_execute("SELECT pg_catalog.pg_stat_clear_snapshot()").await?;
                let found: bool = observer.query_one("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE query LIKE 'UPDATE %created_oid%' AND wait_event_type = 'Lock')", &[]).await?.get(0);
                if found { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok::<(), tokio_postgres::Error>(())
        }).await.expect("index completion must wait on the sidecar row")?;
        drop(observer);
        let attacker = external.get().await?;
        let replace = tokio::spawn(async move { attacker.batch_execute("DROP INDEX bulk.target_idx; CREATE INDEX target_idx ON bulk.t(b)").await });
        tokio::time::timeout(Duration::from_secs(45), async {
            loop {
                holder_tx.batch_execute("SELECT pg_catalog.pg_stat_clear_snapshot()").await?;
                let waiting: bool = holder_tx.query_one("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE query LIKE 'DROP INDEX bulk.target_idx%' AND wait_event_type = 'Lock')", &[]).await?.get(0);
                if waiting { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok::<(), tokio_postgres::Error>(())
        }).await.expect("replacement must wait for the table lock")?;
        holder_tx.commit().await?;
        apply.await??;
        replace.await??;
        let client = pool.get().await?;
        let definition: String = client.query_one("SELECT pg_get_indexdef('bulk.target_idx'::regclass)", &[]).await?.get(0);
        assert!(definition.contains("(b)"), "{definition}");
        drop(client);
        assert!(!deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn orphan_pending_entry_cannot_flush_during_later_migration() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        ("V1__table.sql", "CREATE TABLE t(a int);"),
        (
            "V2__failed.sql",
            "CREATE INDEX CONCURRENTLY stale_idx ON t(a); DROP INDEX CONCURRENTLY missing_idx;",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        assert!(
            deferred
                .up_deferred(&pool, &DeferPolicy::default())
                .await
                .is_err()
        );
        let client = pool.get().await?;
        client
            .batch_execute("DELETE FROM bulk.flyway_schema_history WHERE NOT success")
            .await?;
        drop(client);
        fs::remove_file(dir.join("V2__failed.sql"))?;
        fs::write(dir.join("V3__later.sql"), "ALTER TABLE t DROP COLUMN a;")?;
        assert!(matches!(
            deferred.up_deferred(&pool, &DeferPolicy::default()).await,
            Err(SchemalaneError::Validation(_))
        ));
        let client = pool.get().await?;
        let absent: bool = client
            .query_one("SELECT to_regclass('bulk.stale_idx') IS NULL", &[])
            .await?
            .get(0);
        assert!(absent);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn table_rename_cannot_steal_deferred_index_name() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__rename.sql",
        "CREATE TABLE t(a int); CREATE TABLE u(a int); CREATE INDEX reserved ON t(a); ALTER TABLE u RENAME TO reserved;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for error in [migrator(&dir, "plain").up(&pool).await.expect_err("plain rename conflicts"), migrator(&dir, "bulk").up_deferred(&pool, &DeferPolicy::default()).await.expect_err("deferred rename conflicts")] {
            assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::DUPLICATE_TABLE)));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn selecting_view_cannot_bypass_deferred_foreign_key() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__view.sql",
        "CREATE TABLE parent(id int PRIMARY KEY); CREATE TABLE p(id int, parent_id int) PARTITION BY RANGE(id); CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10); CREATE FUNCTION write_bad() RETURNS int LANGUAGE plpgsql AS $$ BEGIN INSERT INTO p1 VALUES (1,99); RETURN 1; END $$; CREATE VIEW v AS SELECT write_bad(); ALTER TABLE p ADD CONSTRAINT p_fk FOREIGN KEY(parent_id) REFERENCES parent(id); SELECT * FROM v;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for error in [migrator(&dir, "plain").up(&pool).await.expect_err("plain select violates FK"), migrator(&dir, "bulk").up_deferred(&pool, &DeferPolicy::default()).await.expect_err("deferred select violates FK")] {
            assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn schema_qualified_creation_respects_earlier_search_path_table() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__tree.sql",
        "CREATE SCHEMA fallback; CREATE TABLE fallback.tree(id int PRIMARY KEY); SET search_path TO fallback, bulk; CREATE TABLE bulk.tree(id int PRIMARY KEY, parent int REFERENCES tree(id));",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        let client = pool.get().await?;
        let referenced: bool = client.query_one("SELECT confrelid = 'fallback.tree'::regclass FROM pg_constraint WHERE conrelid = 'bulk.tree'::regclass AND contype='f'", &[]).await?.get(0);
        assert!(referenced);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn immediate_indexes_and_constraints_preserve_prior_deferred_names() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__names.sql",
        "CREATE TABLE t(a int,b int); CREATE INDEX t_a_idx ON t(b); CREATE UNIQUE INDEX ON t(a); CREATE TABLE u(a int,b int); CREATE INDEX u_a_key ON u(b); ALTER TABLE u ADD UNIQUE(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        migrator(&dir, "plain").up(&pool).await?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert_eq!(
            index_definitions(&pool, "bulk").await?,
            index_definitions(&pool, "plain").await?
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn partition_insert_cannot_bypass_pending_parent_foreign_key() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for (name, write) in [("insert", "INSERT INTO p1 VALUES (1,99)"), ("copy", "COPY p1 FROM PROGRAM 'printf ''1\\t99\\n'''")] {
            let sql = format!("CREATE TABLE parent(id int PRIMARY KEY); CREATE TABLE p(id int, parent_id int) PARTITION BY RANGE(id); CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10); ALTER TABLE p ADD CONSTRAINT p_fk FOREIGN KEY (parent_id) REFERENCES parent(id); {write};");
            let (_temp, dir) = migrations(&[("V1__partition.sql", &sql)])?;
            for error in [migrator(&dir, &format!("plain_{name}")).up(&pool).await.expect_err("plain must reject"), migrator(&dir, &format!("bulk_{name}")).up_deferred(&pool, &DeferPolicy::default()).await.expect_err("deferred must reject")] {
                assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)), "{name}");
            }
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn verification_rejects_replaced_index_and_foreign_key() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__objects.sql",
        "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(a int,b int); CREATE INDEX c_idx ON c(a); ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY(a) REFERENCES p(id);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        assert!(deferred.verify_deferred(&pool).await?.ok);
        let client = pool.get().await?;
        client.batch_execute("DROP INDEX bulk.c_idx; CREATE INDEX c_idx ON bulk.c(b); ALTER TABLE bulk.c DROP CONSTRAINT c_fk; ALTER TABLE bulk.c ADD CONSTRAINT c_fk FOREIGN KEY(b) REFERENCES bulk.p(id)").await?;
        drop(client);
        let result = deferred.verify_deferred(&pool).await?;
        assert!(!result.ok);
        assert!(result.entries.iter().all(|entry| !entry.exists));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn staged_foreign_key_validation_does_not_block_writes() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__fk.sql",
        "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(p int); ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY(p) REFERENCES p(id);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        client
            .batch_execute("INSERT INTO bulk.c VALUES (1)")
            .await?;
        drop(client);
        assert!(
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await
                .is_err()
        );
        let mut client = pool.get().await?;
        client.batch_execute("DELETE FROM bulk.c").await?;
        let transaction = client.transaction().await?;
        transaction
            .batch_execute("INSERT INTO bulk.c VALUES (NULL)")
            .await?;
        tokio::time::timeout(
            Duration::from_secs(10),
            deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()),
        )
        .await??;
        transaction.rollback().await?;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn self_reference_binds_to_new_table_not_fallback() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__tree.sql",
        "CREATE SCHEMA fallback; CREATE TABLE fallback.tree(id int PRIMARY KEY); SET search_path TO bulk, fallback; CREATE TABLE tree(id int PRIMARY KEY, parent int REFERENCES tree(id));",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        let client = pool.get().await?;
        let same: bool = client.query_one("SELECT confrelid = conrelid FROM pg_constraint WHERE conrelid = 'bulk.tree'::regclass AND contype='f'", &[]).await?.get(0);
        assert!(same);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn cascading_set_null_enforces_pending_unique_index() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__cascade.sql",
        "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(id int PRIMARY KEY, p int); INSERT INTO p VALUES(1),(2); INSERT INTO c VALUES(1,1),(2,2); CREATE UNIQUE INDEX c_p_uq ON c(p) NULLS NOT DISTINCT; ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES p ON DELETE SET NULL; DELETE FROM p;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let policy = DeferPolicy::default().with_unique_indexes(true);
        let deferred_error = migrator(&dir, "bulk").up_deferred(&pool, &policy).await.expect_err("cascade must violate uniqueness");
        let plain_error = migrator(&dir, "plain").up(&pool).await.expect_err("cascade must violate uniqueness");
        for error in [deferred_error, plain_error] {
            assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION)));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn unrelated_sidecar_name_is_detected_without_reading_or_changing_it() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[("V1__table.sql", "CREATE TABLE t(id int);")])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client.batch_execute("CREATE SCHEMA bulk; CREATE TABLE bulk.flyway_schema_history_deferred (value int); INSERT INTO bulk.flyway_schema_history_deferred VALUES (42)").await?;
        drop(client);
        let migrator = migrator(&dir, "bulk");
        migrator.plan_up(&pool).await?;
        migrator.up(&pool).await?;
        assert!(matches!(migrator.up_deferred(&pool, &DeferPolicy::default()).await, Err(SchemalaneError::Validation(_))));
        let client = pool.get().await?;
        let value: i32 = client.query_one("SELECT value FROM bulk.flyway_schema_history_deferred", &[]).await?.get(0);
        assert_eq!(value, 42);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn index_names_are_allocated_in_original_order_before_ddl() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__indexes.sql",
        "CREATE TABLE t(a int,b int); CREATE INDEX t_a_idx ON t(b); CREATE INDEX ON t(a); ALTER TABLE t DROP COLUMN b;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        migrator(&dir, "plain").up(&pool).await?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert_eq!(
            index_definitions(&pool, "bulk").await?,
            index_definitions(&pool, "plain").await?
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn staged_foreign_key_replacement_is_rejected() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__fk.sql",
        "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(p int); ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY (p) REFERENCES p(id);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        client.batch_execute("INSERT INTO bulk.c VALUES (1)").await?;
        drop(client);
        assert!(deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await.is_err());
        let client = pool.get().await?;
        client.batch_execute("ALTER TABLE bulk.c DROP CONSTRAINT c_fk; ALTER TABLE bulk.c ADD CONSTRAINT c_fk FOREIGN KEY (p) REFERENCES bulk.p(id) NOT VALID; DELETE FROM bulk.c").await?;
        drop(client);
        assert!(matches!(deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await, Err(SchemalaneError::Validation(_))));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn repaired_history_rejects_changed_deferred_statement() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        ("V1__table.sql", "CREATE TABLE t(a int,b int);"),
        (
            "V2__indexes.sql",
            "CREATE INDEX CONCURRENTLY good_idx ON t(a); DROP INDEX CONCURRENTLY missing_idx;",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        assert!(
            deferred
                .up_deferred(&pool, &DeferPolicy::default())
                .await
                .is_err()
        );
        let client = pool.get().await?;
        client
            .batch_execute("DELETE FROM bulk.flyway_schema_history WHERE NOT success")
            .await?;
        drop(client);
        assert!(matches!(
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await,
            Err(SchemalaneError::Validation(_))
        ));
        fs::write(
            dir.join("V2__indexes.sql"),
            "CREATE INDEX CONCURRENTLY good_idx ON t(b); DROP INDEX CONCURRENTLY missing_idx;",
        )?;
        assert!(matches!(
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await,
            Err(SchemalaneError::Validation(_))
        ));
        let error = deferred
            .up_deferred(&pool, &DeferPolicy::default())
            .await
            .expect_err("changed statement must be rejected");
        assert!(
            error.to_string().contains("changed after it was recorded"),
            "{error}"
        );
        fs::write(dir.join("V2__indexes.sql"), "SELECT 1;")?;
        let error = deferred
            .up_deferred(&pool, &DeferPolicy::default())
            .await
            .expect_err("removed deferred statement must be rejected");
        assert!(
            error.to_string().contains("changed after it was recorded"),
            "{error}"
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn foreign_key_binding_survives_search_path_shadowing() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__shadow.sql",
        "CREATE SCHEMA shadow; CREATE TABLE bulk.parent (id int PRIMARY KEY); CREATE TABLE bulk.child (parent_id int); SET search_path TO shadow, bulk; ALTER TABLE bulk.child ADD CONSTRAINT child_fk FOREIGN KEY (parent_id) REFERENCES parent(id); CREATE TABLE shadow.parent (id int PRIMARY KEY);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        let client = pool.get().await?;
        let schema: String = client.query_one("SELECT n.nspname::text FROM pg_constraint k JOIN pg_class c ON c.oid=k.confrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE k.conname='child_fk'", &[]).await?.get(0);
        assert_eq!(schema, "bulk");
        client.batch_execute("ALTER TABLE bulk.child DROP CONSTRAINT child_fk; ALTER TABLE bulk.child ADD CONSTRAINT child_fk FOREIGN KEY (parent_id) REFERENCES shadow.parent(id)").await?;
        drop(client);
        assert!(!deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_foreign_keys_preserve_transitive_cascades() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__cascade.sql",
        "CREATE TABLE p (id int PRIMARY KEY); CREATE TABLE c (id int PRIMARY KEY, p int); CREATE TABLE g (id int PRIMARY KEY, c int); INSERT INTO p VALUES (1); INSERT INTO c VALUES (1,1); INSERT INTO g VALUES (1,1); ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES p ON DELETE CASCADE; ALTER TABLE g ADD FOREIGN KEY (c) REFERENCES c ON DELETE CASCADE; DELETE FROM p;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        let count: i64 = client
            .query_one("SELECT count(*) FROM bulk.g", &[])
            .await?
            .get(0);
        assert_eq!(count, 0);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn failed_nontransactional_migration_blocks_deferred_apply() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        ("V1__table.sql", "CREATE TABLE t (a int);"),
        (
            "V2__indexes.sql",
            "CREATE INDEX CONCURRENTLY good_idx ON t(a); DROP INDEX CONCURRENTLY missing_idx;",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        assert!(
            deferred
                .up_deferred(&pool, &DeferPolicy::default())
                .await
                .is_err()
        );
        assert!(matches!(
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await,
            Err(SchemalaneError::FailedHistory(_))
        ));
        let client = pool.get().await?;
        let exists: bool = client
            .query_one("SELECT to_regclass('bulk.good_idx') IS NOT NULL", &[])
            .await?
            .get(0);
        assert!(!exists);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn long_history_table_has_distinct_sidecar_constraints() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__table.sql",
        "CREATE TABLE t (a int); CREATE INDEX t_idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for length in [56, 63] {
            let deferred = SchemalaneMigrator::new(
                SchemalaneConfig::new()
                    .with_schema(format!("bulk{length}"))
                    .with_history_table("h".repeat(length))
                    .with_migrations_dir(&dir),
            );
            deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
            let status = deferred.deferred_status(&pool).await?;
            assert!(status.table.len() <= 63);
            assert_eq!(status.pending, 1);
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await?;
        }
        Ok(())
    })
}

const V1: &str = "
CREATE TABLE parent (
    id BIGINT PRIMARY KEY,
    name TEXT NOT NULL
);
CREATE TABLE child (
    id BIGINT PRIMARY KEY,
    parent_id BIGINT NOT NULL REFERENCES parent (id),
    note TEXT
);
CREATE INDEX child_parent_id_idx ON child (parent_id);
";

const V2: &str = "
CREATE TABLE grandchild (
    id BIGINT PRIMARY KEY,
    child_id BIGINT NOT NULL,
    label TEXT
);
ALTER TABLE grandchild ADD CONSTRAINT grandchild_child_fk FOREIGN KEY (child_id) REFERENCES child (id) ON DELETE CASCADE;
CREATE INDEX ON grandchild (child_id) WHERE label IS NOT NULL;
CREATE UNIQUE INDEX grandchild_label_uq ON grandchild (label);
";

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
    // PostgreSQL 11 grants CREATE on public to PUBLIC by default. Most tests
    // need a trusted path; the default-path behavior is covered separately.
    pg_config.options("-c search_path=pg_catalog");
    pool_from_config(pg_config, max_size)
}

fn pool_from_config(
    pg_config: tokio_postgres::Config,
    max_size: usize,
) -> Result<Pool, Box<dyn Error + 'static>> {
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

async fn strings(
    pool: &Pool,
    sql: &str,
    params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
) -> Result<BTreeSet<String>, Box<dyn Error + 'static>> {
    let client = pool.get().await?;
    Ok(client
        .query(sql, params)
        .await?
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect())
}

/// Index definitions of `schema`, with the schema name removed so schemas compare equal.
async fn index_definitions(
    pool: &Pool,
    schema: &str,
) -> Result<BTreeSet<String>, Box<dyn Error + 'static>> {
    strings(
        pool,
        "SELECT replace(indexdef, $1 || '.', '') FROM pg_indexes WHERE schemaname = $1 \
         AND tablename NOT LIKE 'flyway_schema_history%'",
        &[&schema],
    )
    .await
}

/// Constraint definitions of `schema` (without the history tables), schema-independent.
async fn constraint_definitions(
    pool: &Pool,
    schema: &str,
) -> Result<BTreeSet<String>, Box<dyn Error + 'static>> {
    strings(
        pool,
        "SELECT c.relname || ': ' || k.conname || ' ' || replace(pg_get_constraintdef(k.oid), $1 || '.', '') \
         FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1 AND c.relname NOT LIKE 'flyway_schema_history%'",
        &[&schema],
    )
    .await
}

async fn history_rows(pool: &Pool, schema: &str) -> Result<Vec<String>, Box<dyn Error + 'static>> {
    let client = pool.get().await?;
    let sql = format!(
        "SELECT installed_rank::text || '|' || version || '|' || description || '|' || type || '|' || script || '|' || checksum::text || '|' || success::text FROM \"{schema}\".flyway_schema_history ORDER BY installed_rank"
    );
    Ok(client
        .query(&sql, &[])
        .await?
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect())
}

async fn copy_rows(
    pool: &Pool,
    schema: &str,
    table: &str,
    columns: &str,
    data: String,
) -> TestResult {
    let client = pool.get().await?;
    client
        .batch_execute(&format!("SET search_path TO \"{schema}\""))
        .await?;
    let sink = client
        .copy_in(&format!("COPY {table} ({columns}) FROM STDIN"))
        .await?;
    pin_mut!(sink);
    sink.send(Cursor::new(data.into_bytes())).await?;
    sink.finish().await?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
#[expect(clippy::format_collect, reason = "small generated COPY fixtures")]
fn bulk_load_then_apply_deferred_matches_plain_up() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[("V1__base.sql", V1), ("V2__more.sql", V2)])?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url, 6)?;
        let policy = DeferPolicy::secondary_indexes_and_foreign_keys();

        // Reference: the same migrations applied plainly.
        migrator(&dir, "plain").up(&pool).await?;

        // Phase 1: schema without deferred objects.
        let deferred = migrator(&dir, "bulk");
        let report = deferred.up_deferred(&pool, &policy).await?;
        assert_eq!(report.applied.len(), 2);
        let fks = strings(
            &pool,
            "SELECT conname::text FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace WHERE n.nspname = 'bulk' AND k.contype = 'f'",
            &[],
        )
        .await?;
        // The partial index is not allowlisted, so it applies the earlier index and
        // both foreign keys before control returns. The unique index stays immediate.
        assert!(
            fks.contains("child_parent_id_fkey") && fks.contains("grandchild_child_fk"),
            "partial index flushes foreign keys: {fks:?}"
        );
        let indexes = strings(
            &pool,
            "SELECT indexname::text FROM pg_indexes WHERE schemaname = 'bulk' AND tablename NOT LIKE 'flyway_schema_history%'",
            &[],
        )
        .await?;
        assert!(indexes.contains("child_parent_id_idx"), "{indexes:?}");
        assert!(
            indexes.contains("grandchild_label_uq"),
            "unique indexes stay by default: {indexes:?}"
        );

        // The history is exactly the plain run's history.
        assert_eq!(
            history_rows(&pool, "bulk").await?,
            history_rows(&pool, "plain").await?
        );

        let status = deferred.deferred_status(&pool).await?;
        assert_eq!(status.pending, 0);
        assert!(status.applied >= 1);
        assert_eq!(status.pending + status.applied, status.entries.len());
        assert!(status.entries.iter().any(|e| e.kind == DeferredKind::ForeignKey));
        assert!(status.entries.iter().any(|e| e.kind == DeferredKind::Index));
        assert!(deferred.verify_deferred(&pool).await?.ok);

        let continued = migrator(&dir, "bulk").up(&pool).await?;
        assert!(continued.applied.is_empty());

        // Bulk load with COPY while the remaining objects are deferred.
        copy_rows(&pool, "bulk", "parent", "id, name", (1..=1000).map(|i| format!("{i}\tp{i}\n")).collect()).await?;
        copy_rows(
            &pool,
            "bulk",
            "child",
            "id, parent_id",
            (1..=3000).map(|i| format!("{i}\t{}\n", (i % 1000) + 1)).collect(),
        )
        .await?;
        copy_rows(
            &pool,
            "bulk",
            "grandchild",
            "id, child_id, label",
            (1..=500).map(|i| format!("{i}\t{i}\tl{i}\n")).collect(),
        )
        .await?;

        // Phase 2: indexes then foreign keys, validated.
        let options = ApplyDeferredOptions::new()
            .with_parallelism(3)
            .with_session_setting("maintenance_work_mem", "64MB");
        let applied = deferred.apply_deferred(&pool, &options).await?;
        assert!(applied.applied.is_empty());
        assert_eq!(applied.already_applied, status.applied);
        assert!(applied.applied.iter().all(|e| e.status == DeferredStatus::Applied));

        let verification = deferred.verify_deferred(&pool).await?;
        assert!(verification.ok, "{verification:#?}");
        assert!(verification.entries.iter().all(|e| e.exists && e.valid));

        // A later column drop conservatively flushes pending objects. Apply it
        // after the bulk-load phase so this test still exercises deferred work.
        fs::write(dir.join("V3__drop_note.sql"), "ALTER TABLE child DROP COLUMN note;")?;
        assert_eq!(migrator(&dir, "plain").up(&pool).await?.applied.len(), 1);
        assert_eq!(migrator(&dir, "bulk").up(&pool).await?.applied.len(), 1);
        assert_eq!(history_rows(&pool, "bulk").await?, history_rows(&pool, "plain").await?);

        // Same schema as a plain `up`: indexes and constraints.
        assert_eq!(
            index_definitions(&pool, "bulk").await?,
            index_definitions(&pool, "plain").await?
        );
        assert_eq!(
            constraint_definitions(&pool, "bulk").await?,
            constraint_definitions(&pool, "plain").await?
        );
        let unvalidated = strings(
            &pool,
            "SELECT conname::text FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace WHERE n.nspname = 'bulk' AND NOT k.convalidated",
            &[],
        )
        .await?;
        assert!(unvalidated.is_empty(), "{unvalidated:?}");

        // Applying again is a no-op, and plain `up` works again.
        let again = deferred.apply_deferred(&pool, &options).await?;
        assert!(again.applied.is_empty());
        let plain_up = migrator(&dir, "bulk").up(&pool).await?;
        assert!(plain_up.applied.is_empty());
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn ordinary_trigger_preserves_or_flushes_pending_work() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        for (event, suffix, should_remain_pending) in [("UPDATE", "update", true), ("INSERT", "insert", false)] {
            let sql = format!("CREATE TABLE parent(id integer PRIMARY KEY); CREATE TABLE child(id integer PRIMARY KEY, parent_id integer); CREATE FUNCTION child_noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$; ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY(parent_id) REFERENCES parent(id); CREATE INDEX child_parent_idx ON child(parent_id); CREATE TRIGGER child_trigger BEFORE {event} ON child FOR EACH ROW EXECUTE FUNCTION child_noop();");
            let (_temp, dir) = migrations(&[("V1__trigger.sql", &sql)])?;
            let plain = format!("trigger_plain_{suffix}");
            let bulk = format!("trigger_bulk_{suffix}");
            migrator(&dir, &plain).up(&pool).await?;
            let deferred = migrator(&dir, &bulk);
            deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
            let status = deferred.deferred_status(&pool).await?;
            for kind in [DeferredKind::Index, DeferredKind::ForeignKey] {
                let entry = status.entries.iter().find(|entry| entry.kind == kind).ok_or("missing deferred entry")?;
                assert_eq!(entry.status == DeferredStatus::Pending, should_remain_pending, "{event}: {kind:?}");
                if !should_remain_pending {
                    assert!(entry.flushed, "{event}: {kind:?} should be flushed");
                }
            }
            deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
            assert!(deferred.verify_deferred(&pool).await?.ok);
            assert_eq!(index_definitions(&pool, &bulk).await?, index_definitions(&pool, &plain).await?);
            assert_eq!(constraint_definitions(&pool, &bulk).await?, constraint_definitions(&pool, &plain).await?);
            assert_eq!(history_rows(&pool, &bulk).await?, history_rows(&pool, &plain).await?);
            let trigger_sql = "SELECT replace(pg_get_triggerdef(t.oid), $1 || '.', '') FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND NOT t.tgisinternal";
            let bulk_triggers = strings(&pool, trigger_sql, &[&bulk]).await?;
            assert_eq!(bulk_triggers.len(), 1);
            assert_eq!(bulk_triggers, strings(&pool, trigger_sql, &[&plain]).await?);
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn enum_creation_keeps_prior_deferred_work_pending() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        (
            "V1__base.sql",
            "CREATE TABLE parent(id integer PRIMARY KEY); CREATE TABLE child(id integer PRIMARY KEY, parent_id integer);",
        ),
        (
            "V2__objects.sql",
            "ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY(parent_id) REFERENCES parent(id); CREATE INDEX child_parent_idx ON child(parent_id); COMMENT ON INDEX child_parent_idx IS 'parent lookup'; COMMENT ON CONSTRAINT child_parent_fk ON child IS 'parent integrity'; CREATE TYPE first_mood AS ENUM ('calm', 'busy');",
        ),
        (
            "V3__enum.sql",
            "CREATE TYPE second_mood AS ENUM ('new', 'done');",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        migrator(&dir, "enum_plain").up(&pool).await?;
        let deferred = migrator(&dir, "enum_bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let status = deferred.deferred_status(&pool).await?;
        assert!(status.entries.iter().any(|entry| entry.kind == DeferredKind::Index && entry.status == DeferredStatus::Pending));
        assert!(status.entries.iter().any(|entry| entry.kind == DeferredKind::ForeignKey && entry.status == DeferredStatus::Pending));
        for kind in [DeferredKind::IndexComment, DeferredKind::ForeignKeyComment] {
            assert!(status.entries.iter().any(|entry| entry.kind == kind && entry.status == DeferredStatus::Pending));
        }
        assert_eq!(history_rows(&pool, "enum_bulk").await?, history_rows(&pool, "enum_plain").await?);
        drop(deferred);
        drop(pool);
        let pool = create_pool(&db_url, 3)?;
        let deferred = migrator(&dir, "enum_bulk");
        deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        assert!(deferred.verify_deferred(&pool).await?.ok);
        assert_eq!(index_definitions(&pool, "enum_bulk").await?, index_definitions(&pool, "enum_plain").await?);
        assert_eq!(constraint_definitions(&pool, "enum_bulk").await?, constraint_definitions(&pool, "enum_plain").await?);
        let query = "SELECT t.typname || ':' || e.enumlabel FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace JOIN pg_catalog.pg_enum e ON e.enumtypid = t.oid WHERE n.nspname = $1 ORDER BY t.typname, e.enumsortorder";
        assert_eq!(strings(&pool, query, &[&"enum_bulk"]).await?, strings(&pool, query, &[&"enum_plain"]).await?);
        let comments = "SELECT 'index:' || c.relname || ':' || coalesce(pg_catalog.obj_description(c.oid, 'pg_class'), '') FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = 'child_parent_idx' UNION ALL SELECT 'constraint:' || k.conname || ':' || coalesce(pg_catalog.obj_description(k.oid, 'pg_constraint'), '') FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_namespace n ON n.oid = k.connamespace WHERE n.nspname = $1 AND k.conname = 'child_parent_fk'";
        let actual_comments = strings(&pool, comments, &[&"enum_bulk"]).await?;
        assert_eq!(actual_comments, strings(&pool, comments, &[&"enum_plain"]).await?);
        assert!(actual_comments.contains("index:child_parent_idx:parent lookup"));
        assert!(actual_comments.contains("constraint:child_parent_fk:parent integrity"));
        drop(deferred);
        drop(pool);
        let pool = create_pool(&db_url, 3)?;
        let resumed = migrator(&dir, "enum_bulk");
        assert!(resumed.up(&pool).await?.applied.is_empty());
        assert!(resumed.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?.applied.is_empty());
        assert_eq!(history_rows(&pool, "enum_bulk").await?, history_rows(&pool, "enum_plain").await?);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn ordinary_migrations_finalize_and_resume_like_plain_up() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        (
            "V1__tables.sql",
            "CREATE TABLE parent(id integer PRIMARY KEY); CREATE TABLE child(id integer PRIMARY KEY, parent_id integer); COMMENT ON TABLE child IS 'child records'; COMMENT ON COLUMN child.parent_id IS 'parent reference';",
        ),
        (
            "V2__function.sql",
            "CREATE FUNCTION child_noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;",
        ),
        (
            "V3__indexes_and_fk.sql",
            "ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY(parent_id) REFERENCES parent(id); CREATE INDEX child_parent_idx ON child(parent_id); CREATE TRIGGER child_before_update BEFORE UPDATE ON child FOR EACH ROW EXECUTE FUNCTION child_noop(); COMMENT ON INDEX child_parent_idx IS 'parent lookup'; COMMENT ON CONSTRAINT child_parent_fk ON child IS 'parent integrity';",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        migrator(&dir, "ordinary_plain").up(&pool).await?;
        let deferred = migrator(&dir, "ordinary_bulk");
        assert_eq!(deferred.up_deferred(&pool, &DeferPolicy::default()).await?.applied.len(), 3);
        let status = deferred.deferred_status(&pool).await?;
        assert!(status.entries.iter().any(|entry| entry.kind == DeferredKind::Index && entry.status == DeferredStatus::Pending));
        assert!(status.entries.iter().any(|entry| entry.kind == DeferredKind::ForeignKey && entry.status == DeferredStatus::Pending));
        assert!(matches!(deferred.up(&pool).await, Err(SchemalaneError::DeferredPending(_))));
        assert_eq!(history_rows(&pool, "ordinary_bulk").await?, history_rows(&pool, "ordinary_plain").await?);

        let client = pool.get().await?;
        client.batch_execute("INSERT INTO ordinary_bulk.child VALUES (1, 999)").await?;
        drop(client);
        assert!(matches!(deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await, Err(SchemalaneError::MigrationExecution { source, .. }) if source.code() == Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)));
        assert!(matches!(deferred.up(&pool).await, Err(SchemalaneError::DeferredPending(_))));
        let client = pool.get().await?;
        client.batch_execute("DELETE FROM ordinary_bulk.child WHERE id = 1").await?;
        drop(client);
        drop(deferred);
        drop(pool);
        let pool = create_pool(&db_url, 3)?;
        let deferred = migrator(&dir, "ordinary_bulk");
        deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        let client = pool.get().await?;
        let error = client.batch_execute("INSERT INTO ordinary_bulk.child VALUES (2, 999)").await.expect_err("finalized foreign key must reject an orphan");
        assert_eq!(error.code(), Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION));
        drop(client);
        let finalized = deferred.deferred_status(&pool).await?;
        assert_eq!(finalized.pending, 0);
        assert_eq!(finalized.applied, status.pending + status.applied);
        assert!(deferred.verify_deferred(&pool).await?.ok);
        assert!(deferred.up(&pool).await?.applied.is_empty());
        assert!(deferred.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?.applied.is_empty());
        assert_eq!(history_rows(&pool, "ordinary_bulk").await?, history_rows(&pool, "ordinary_plain").await?);
        assert_eq!(index_definitions(&pool, "ordinary_bulk").await?, index_definitions(&pool, "ordinary_plain").await?);
        assert_eq!(constraint_definitions(&pool, "ordinary_bulk").await?, constraint_definitions(&pool, "ordinary_plain").await?);
        let pool_ref = &pool;
        let object_details = |schema: &'static str| async move {
            strings(pool_ref, "SELECT 'table:' || c.relname || ':' || coalesce(obj_description(c.oid, 'pg_class'), '') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = 'child' UNION ALL SELECT 'column:' || a.attname || ':' || coalesce(col_description(c.oid, a.attnum), '') FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = 'child' AND a.attname = 'parent_id' UNION ALL SELECT 'index:' || c.relname || ':' || coalesce(obj_description(c.oid, 'pg_class'), '') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = 'child_parent_idx' UNION ALL SELECT 'constraint:' || k.conname || ':' || coalesce(obj_description(k.oid, 'pg_constraint'), '') FROM pg_constraint k JOIN pg_namespace n ON n.oid = k.connamespace WHERE n.nspname = $1 AND k.conname = 'child_parent_fk' UNION ALL SELECT 'trigger:' || t.tgname || ':' || replace(pg_get_triggerdef(t.oid), $1 || '.', '') FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND NOT t.tgisinternal", &[&schema]).await
        };
        let details = object_details("ordinary_bulk").await?;
        assert_eq!(details, object_details("ordinary_plain").await?);
        assert!(details.contains("index:child_parent_idx:parent lookup"));
        assert!(details.contains("constraint:child_parent_fk:parent integrity"));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn later_migrations_see_the_same_schema_as_a_plain_run() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        ("V1__base.sql", V1),
        ("V2__more.sql", V2),
        ("V3__drop_index.sql", "DROP INDEX child_parent_id_idx;"),
        (
            "V4__data.sql",
            "INSERT INTO parent VALUES (1, 'a'); INSERT INTO child VALUES (1, 1); \
             INSERT INTO grandchild VALUES (1, 1, 'x'); DELETE FROM child WHERE id = 1;",
        ),
        (
            "V5__rename.sql",
            "CREATE INDEX child_note_idx ON child (id); \
             ALTER INDEX child_note_idx RENAME TO child_note_renamed;",
        ),
    ])?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url, 4)?;
        migrator(&dir, "plain").up(&pool).await?;
        let deferred = migrator(&dir, "bulk");
        deferred
            .up_deferred(&pool, &DeferPolicy::secondary_indexes_and_foreign_keys())
            .await?;

        // The `ON DELETE CASCADE` foreign key was in place when V4 deleted the child row.
        for schema in ["plain", "bulk"] {
            let client = pool.get().await?;
            let remaining: i64 = client
                .query_one(
                    &format!("SELECT count(*) FROM \"{schema}\".grandchild"),
                    &[],
                )
                .await?
                .get(0);
            assert_eq!(remaining, 0, "{schema}");
        }
        let status = deferred.deferred_status(&pool).await?;
        let flushed: BTreeSet<String> = status
            .entries
            .iter()
            .filter(|entry| entry.flushed)
            .filter_map(|entry| entry.object_name.clone())
            .collect();
        assert!(flushed.contains("child_parent_id_idx"), "{flushed:?}");
        assert!(flushed.contains("grandchild_child_fk"), "{flushed:?}");
        assert!(flushed.contains("child_note_idx"), "{flushed:?}");

        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert!(deferred.verify_deferred(&pool).await?.ok);
        assert_eq!(
            index_definitions(&pool, "bulk").await?,
            index_definitions(&pool, "plain").await?
        );
        assert_eq!(
            constraint_definitions(&pool, "bulk").await?,
            constraint_definitions(&pool, "plain").await?
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn invalid_data_fails_validation_and_apply_resumes() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[("V1__base.sql", V1)])?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        let deferred = migrator(&dir, "bulk");
        deferred
            .up_deferred(&pool, &DeferPolicy::secondary_indexes_and_foreign_keys())
            .await?;
        // An orphan row: parent 999 does not exist.
        copy_rows(
            &pool,
            "bulk",
            "child",
            "id, parent_id",
            "1\t999\n".to_owned(),
        )
        .await?;

        let failed = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await;
        assert!(failed.is_err(), "validation must reject the orphan row");
        // The index (applied before) stays applied; the foreign key stays pending.
        let status = deferred.deferred_status(&pool).await?;
        assert_eq!(status.applied, 1);
        assert_eq!(status.pending, 1);
        let staged = status
            .entries
            .iter()
            .find(|entry| entry.kind == DeferredKind::ForeignKey)
            .ok_or("missing foreign key entry")?;
        assert_eq!(
            staged.resolved_name.as_deref(),
            Some("child_parent_id_fkey")
        );
        assert!(
            constraint_definitions(&pool, "bulk")
                .await?
                .iter()
                .any(|definition| definition.ends_with("NOT VALID"))
        );

        // Fix the data and resume: only the foreign key is left.
        copy_rows(
            &pool,
            "bulk",
            "parent",
            "id, name",
            "999\tfixed\n".to_owned(),
        )
        .await?;
        let resumed = deferred
            .apply_deferred(
                &pool,
                &ApplyDeferredOptions::new().with_fk_mode(FkMode::NotValidThenValidate),
            )
            .await?;
        assert_eq!(resumed.applied.len(), 1);
        assert_eq!(resumed.already_applied, 1);
        assert!(deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_index_apply_rejects_without_touching_existing_index() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__indexes.sql",
        "CREATE SCHEMA other; CREATE TABLE t (id int, value int); \
         CREATE TABLE other.u (value int); CREATE UNIQUE INDEX t_id_idx ON t (id); \
         CREATE INDEX t_value_idx ON t (value); CREATE INDEX u_value_idx ON other.u (value);",
    )])?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        let deferred = migrator(&dir, "bulk");
        deferred
            .up_deferred(&pool, &DeferPolicy::default().with_unique_indexes(true))
            .await?;
        let client = pool.get().await?;
        client
            .batch_execute("CREATE INDEX t_id_idx ON bulk.t(value)")
            .await?;
        drop(client);
        let options = ApplyDeferredOptions::new()
            .with_concurrently(true)
            .with_parallelism(3);
        assert!(deferred.apply_deferred(&pool, &options).await.is_err());
        let status = deferred.deferred_status(&pool).await?;
        assert_eq!(status.applied, 0);
        assert_eq!(status.pending, 3);
        let client = pool.get().await?;
        let definition: String = client
            .query_one("SELECT pg_get_indexdef('bulk.t_id_idx'::regclass)", &[])
            .await?
            .get(0);
        assert!(definition.contains("(value)"), "{definition}");
        client.batch_execute("DROP INDEX bulk.t_id_idx").await?;
        drop(client);
        let report = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert_eq!(report.applied.len(), 3);
        assert!(deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn unnamed_index_is_flushed_before_an_immediate_name_collision() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t (id int, value int); CREATE INDEX ON t (id); \
         CREATE INDEX IF NOT EXISTS t_id_idx ON t (value);",
    )])?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url, 1)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        let definition: String = client
            .query_one("SELECT pg_get_indexdef('bulk.t_id_idx'::regclass)", &[])
            .await?
            .get(0);
        assert!(definition.contains("(id)"), "{definition}");
        drop(client);
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 0);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_unnamed_index_is_tracked_by_oid() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t (id int); CREATE INDEX ON t (id);",
    )])?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
            .await?;
        let names = strings(
            &pool,
            "SELECT indexname::text FROM pg_indexes WHERE schemaname = 'bulk' AND tablename = 't'",
            &[],
        )
        .await?;
        assert_eq!(names.len(), 1);
        assert!(deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn explicitly_unvalidated_foreign_key_matches_plain_run() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__not_valid.sql",
        "CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child (parent_id int); \
         ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (parent_id) REFERENCES parent (id) NOT VALID;",
    )])?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url, 1)?;
        let deferred = migrator(&dir, "bulk");
        migrator(&dir, "plain").up(&pool).await?;
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let applied = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert_eq!(applied.applied.len(), 1);
        let verification = deferred.verify_deferred(&pool).await?;
        assert!(verification.ok);
        assert!(verification.entries[0].exists);
        assert!(!verification.entries[0].valid);
        assert!(!verification.entries[0].expected_validation);
        assert_eq!(
            constraint_definitions(&pool, "bulk").await?,
            constraint_definitions(&pool, "plain").await?
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn replay_uses_the_migration_search_path() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__search_path.sql",
        "CREATE SCHEMA \"different path\"; CREATE TABLE bulk.t (value int); \
         SET search_path TO \"different path\", bulk; \
         CREATE TABLE t (value int); CREATE INDEX t_value_idx ON t (value);",
    )])?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url, 1)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 1);
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert!(deferred.verify_deferred(&pool).await?.ok);
        let schemas = strings(
            &pool,
            "SELECT schemaname::text FROM pg_indexes WHERE indexname = 't_value_idx'",
            &[],
        )
        .await?;
        assert_eq!(schemas, [String::from("different path")].into());
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn dropping_apply_waiter_keeps_the_migration_lock_until_workers_finish() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__indexes.sql",
        "CREATE TABLE t (value int); CREATE TABLE u (value int); \
         CREATE INDEX t_idx ON t (value); CREATE INDEX u_idx ON u (value);",
    )])?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let mut blockers = pool.get().await?;
        let blocker = blockers.transaction().await?;
        blocker
            .batch_execute("LOCK TABLE bulk.t, bulk.u IN ACCESS EXCLUSIVE MODE")
            .await?;

        let apply_pool = pool.clone();
        let waiter = tokio::spawn(async move {
            let options = ApplyDeferredOptions::new().with_parallelism(2);
            deferred
                .apply_deferred(&apply_pool, &options)
                .await
                .map(|_| ())
        });
        let client = pool.get().await?;
        let lock_id = derive_advisory_lock_id("bulk", "flyway_schema_history");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let acquired: bool = client
                    .query_one("SELECT pg_try_advisory_lock($1)", &[&lock_id])
                    .await?
                    .get(0);
                if !acquired {
                    return Ok::<_, tokio_postgres::Error>(());
                }
                client
                    .execute("SELECT pg_advisory_unlock($1)", &[&lock_id])
                    .await?;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        waiter.abort();
        assert!(waiter.await.is_err_and(|error| error.is_cancelled()));
        let acquired: bool = client
            .query_one("SELECT pg_try_advisory_lock($1)", &[&lock_id])
            .await?
            .get(0);
        assert!(!acquired);
        drop(client);
        blocker.commit().await?;
        let deferred = migrator(&dir, "bulk");
        let applied = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert_eq!(applied.already_applied, 2);
        assert!(deferred.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_index_build_and_fresh_deferred() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let named_v2 = V2.replace(
        "CREATE INDEX ON grandchild",
        "CREATE INDEX grandchild_child_idx ON grandchild",
    ) + "\nCREATE UNIQUE INDEX grandchild_unique_id ON grandchild (id);";
    let (_temp, dir) = migrations(&[("V1__base.sql", V1), ("V2__more.sql", &named_v2)])?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        let deferred = migrator(&dir, "bulk");
        let policy = DeferPolicy::secondary_indexes_and_foreign_keys().with_unique_indexes(true);
        deferred.fresh_deferred(&pool, true, &policy).await?;
        let status = deferred.deferred_status(&pool).await?;
        assert!(
            status
                .entries
                .iter()
                .any(|e| e.kind == DeferredKind::UniqueIndex)
        );

        let applied = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
            .await?;
        assert_eq!(applied.applied.len(), status.pending);
        assert_eq!(applied.already_applied, status.applied);
        assert!(deferred.verify_deferred(&pool).await?.ok);

        // Fresh again resets the schema and the deferred set with it.
        deferred.fresh_deferred(&pool, true, &policy).await?;
        assert_eq!(
            deferred.deferred_status(&pool).await?.applied,
            status.applied
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn quoted_role_and_inherited_metadata() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__safe.sql",
        "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 1)?;
        let client = pool.get().await?;
        client.batch_execute("CREATE ROLE \"Mixed Role\"; GRANT CREATE ON DATABASE postgres TO \"Mixed Role\"; CREATE SCHEMA quoted AUTHORIZATION \"Mixed Role\"; SET SESSION AUTHORIZATION \"Mixed Role\"").await?;
        drop(client);
        migrator(&dir, "quoted").up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        client.batch_execute("RESET SESSION AUTHORIZATION; CREATE SCHEMA inherited_history; CREATE TABLE inherited_history.flyway_schema_history (id int); CREATE TABLE inherited_history.child () INHERITS (inherited_history.flyway_schema_history); CREATE SCHEMA inherited_sidecar; CREATE TABLE inherited_sidecar.flyway_schema_history_deferred (id int); COMMENT ON TABLE inherited_sidecar.flyway_schema_history_deferred IS 'schemalane deferred sidecar v1'; CREATE TABLE inherited_sidecar.child () INHERITS (inherited_sidecar.flyway_schema_history_deferred)").await?;
        drop(client);
        assert!(matches!(migrator(&dir, "inherited_history").up_deferred(&pool, &DeferPolicy::default()).await, Err(SchemalaneError::Validation(_))));
        assert!(matches!(migrator(&dir, "inherited_sidecar").deferred_status(&pool).await, Err(SchemalaneError::Validation(_))));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn flush_preserves_local_settings_after_commit() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        (
            "V1__local.sql",
            "CREATE TABLE t(d int); CREATE INDEX idx ON t(d); SET LOCAL DateStyle TO 'ISO, DMY'; ALTER TABLE t ALTER COLUMN d TYPE bigint;",
        ),
        (
            "V2__date.sql",
            "CREATE TABLE result(d date); INSERT INTO result VALUES ('02/03/2020');",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 1)?;
        migrator(&dir, "plain").up(&pool).await?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let status = deferred.deferred_status(&pool).await?;
        assert!(
            status
                .entries
                .iter()
                .any(|entry| entry.object_name.as_deref() == Some("idx") && entry.flushed)
        );
        let client = pool.get().await?;
        let row = client
            .query_one(
                "SELECT (SELECT d::text FROM plain.result), (SELECT d::text FROM bulk.result)",
                &[],
            )
            .await?;
        assert_eq!(row.get::<_, String>(0), row.get::<_, String>(1));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn validate_check_flushes_unrelated_foreign_keys() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__check.sql",
        "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE c(p int); CREATE TABLE target(id int); INSERT INTO target VALUES (1); CREATE FUNCTION check_count(int) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN INSERT INTO c VALUES (99); RETURN true; END $$; ALTER TABLE target ADD CONSTRAINT ck CHECK (check_count(id)) NOT VALID; ALTER TABLE c ADD FOREIGN KEY(p) REFERENCES p(id); ALTER TABLE target VALIDATE CONSTRAINT ck;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for error in [migrator(&dir, "plain").up(&pool).await.expect_err("plain rejects orphan"), migrator(&dir, "bulk").up_deferred(&pool, &DeferPolicy::default()).await.expect_err("deferred rejects orphan")] {
            assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn unsupported_lexical_settings_are_rejected() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        for (index, setting) in ["SET standard_conforming_strings = off", "SET LOCAL standard_conforming_strings = off", "SET backslash_quote = off", "SET backslash_quote = on", "SELECT pg_catalog.set_config('standard_conforming_strings', 'off', false)", "DO $$ BEGIN PERFORM pg_catalog.set_config('backslash_quote', 'off', false); END $$"].iter().enumerate() {
            let (_temp, dir) = migrations(&[("V1__lexical.sql", &format!("CREATE TABLE marker(id int); {setting}; INSERT INTO marker VALUES (1);"))])?;
            let pool = create_pool(&db_url, 2)?;
            let error = migrator(&dir, &format!("lexical_{index}")).up_deferred(&pool, &DeferPolicy::default()).await.expect_err("changed lexical settings must be rejected");
            assert!(matches!(error, SchemalaneError::Validation(message) if message.contains("unsupported SQL lexical settings")));
            let client = pool.get().await?;
            assert!(client.query_one("SELECT pg_catalog.to_regclass($1) IS NULL", &[&format!("lexical_{index}.marker")]).await?.get::<_, bool>(0));
        }
        for (index, setting) in ["SET standard_conforming_strings = off", "SET backslash_quote = off"].iter().enumerate() {
            let (_temp, dir) = migrations(&[("V1__safe.sql", "CREATE TABLE marker(id int);")])?;
            let pool = create_pool(&db_url, 1)?;
            let client = pool.get().await?;
            client.batch_execute(setting).await?;
            drop(client);
            let error = migrator(&dir, &format!("session_{index}")).up(&pool).await.expect_err("unsupported session settings must be rejected");
            assert!(matches!(error, SchemalaneError::Validation(message) if message.contains("unsupported SQL lexical settings")));
            let client = pool.get().await?;
            assert!(client.query_one("SELECT pg_catalog.to_regclass($1) IS NULL", &[&format!("session_{index}.marker")]).await?.get::<_, bool>(0));
        }
        let (_temp, dir) = migrations(&[("V1__deferred.sql", "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);")])?;
        let pool = create_pool(&db_url, 2)?;
        let runner = migrator(&dir, "old_lexical");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        client.batch_execute("UPDATE old_lexical.flyway_schema_history_deferred SET semantic_settings[4] = 'off'").await?;
        drop(client);
        let error = runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await.expect_err("unsupported recorded settings must be rejected");
        assert!(matches!(error, SchemalaneError::Validation(message) if message.contains("unsupported deferred SQL lexical settings")));
        let client = pool.get().await?;
        assert!(client.query_one("SELECT pg_catalog.to_regclass('old_lexical.idx') IS NULL", &[]).await?.get::<_, bool>(0));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn initial_lexical_rejection_preserves_schema_and_history() -> TestResult {
    for version in ["11", "18"] {
        let node = postgres(version).start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(async move {
        for (i, mode) in ["fresh", "fresh_deferred", "up", "up_deferred"].iter().enumerate() {
            let (_temp, dir) = migrations(&[("V1__marker.sql", "CREATE TABLE marker(id int); INSERT INTO marker VALUES (7);")])?;
            let pool = create_pool(&db_url, 1)?;
            let runner = migrator(&dir, &format!("guard_{i}"));
            runner.up(&pool).await?;
            fs::write(dir.join("V2__next.sql"), "CREATE TABLE next_item(id int);")?;
            let client = pool.get().await?;
            client.batch_execute("SET standard_conforming_strings = off").await?;
            drop(client);
            let result = match *mode {
                "up" => runner.up(&pool).await,
                "up_deferred" => runner.up_deferred(&pool, &DeferPolicy::default()).await,
                "fresh" => runner.fresh(&pool, true).await,
                _ => runner.fresh_deferred(&pool, true, &DeferPolicy::default()).await,
            };
            assert!(matches!(result, Err(SchemalaneError::Validation(_))), "{mode}: {result:?}");
            let client = pool.get().await?;
            let row = client.query_one(&format!("SELECT (SELECT count(*) FROM guard_{i}.marker), (SELECT count(*) FROM guard_{i}.flyway_schema_history), (SELECT count(*) FROM guard_{i}.flyway_schema_history WHERE NOT success)"), &[]).await?;
            assert_eq!((row.get::<_, i64>(0), row.get::<_, i64>(1), row.get::<_, i64>(2)), (1, 1, 0), "{mode}");
        }
        Ok::<(), Box<dyn Error>>(())
    })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn non_utf8_encoding_is_rejected_at_migration_and_replay() -> TestResult {
    for version in ["11", "18"] {
        let node = postgres(version).start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(async move {
        let (_temp, dir) = migrations(&[("V1__index.sql", "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);")])?;
        let pool = create_pool(&db_url, 1)?;
        let client = pool.get().await?;
        client.batch_execute("SET client_encoding TO 'LATIN1'").await?;
        drop(client);
        let error = migrator(&dir, "encoding").up(&pool).await.expect_err("non-UTF8 session must be rejected");
        assert!(matches!(error, SchemalaneError::Validation(ref message) if message.contains("client_encoding")), "{error:?}");
        let client = pool.get().await?;
        assert!(client.query_one("SELECT pg_catalog.to_regnamespace('encoding') IS NULL", &[]).await?.get::<_, bool>(0));
        drop(client);
        let pool = create_pool(&db_url, 2)?;
        let runner = migrator(&dir, "replay_encoding");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let options = ApplyDeferredOptions::new().with_session_setting("client_encoding", "LATIN1");
        let error = runner.apply_deferred(&pool, &options).await.expect_err("non-UTF8 replay must be rejected");
        assert!(matches!(error, SchemalaneError::Validation(ref message) if message.contains("client_encoding")), "{error:?}");
        let client = pool.get().await?;
        assert!(client.query_one("SELECT pg_catalog.to_regclass('replay_encoding.idx') IS NULL", &[]).await?.get::<_, bool>(0));
        drop(client);
        let options = ApplyDeferredOptions::new().with_concurrently(true).with_session_setting("client_encoding", "LATIN1");
        let error = runner.apply_deferred(&pool, &options).await.expect_err("non-UTF8 concurrent replay must be rejected");
        assert!(matches!(error, SchemalaneError::Validation(ref message) if message.contains("client_encoding")), "{error:?}");
        let (_temp, changed_dir) = migrations(&[("V1__change.sql", "CREATE TABLE marker(id int); SET client_encoding TO 'LATIN1'; INSERT INTO marker VALUES (1);")])?;
        let changed = migrator(&changed_dir, "changed_encoding");
        let error = changed.up(&pool).await.expect_err("migration encoding change must be rejected");
        assert!(matches!(error, SchemalaneError::Validation(ref message) if message.contains("client_encoding")), "{error:?}");
        let client = pool.get().await?;
        assert!(client.query_one("SELECT pg_catalog.to_regclass('changed_encoding.marker') IS NULL", &[]).await?.get::<_, bool>(0));
        Ok::<(), Box<dyn Error>>(())
    })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn descendant_foreign_keys_follow_parent_cascade() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        for (i, action) in ["DROP TABLE p CASCADE", "ALTER TABLE p DROP COLUMN x CASCADE"].iter().enumerate() {
            let sql = format!("CREATE TABLE r(id int PRIMARY KEY); CREATE TABLE p(k int, x int) PARTITION BY RANGE(k); CREATE TABLE c PARTITION OF p FOR VALUES FROM (0) TO (10); ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY(x) REFERENCES r(id); {action};");
            let (_temp, dir) = migrations(&[("V1__cascade.sql", &sql)])?;
            let pool = create_pool(&db_url, 2)?;
            let plain = format!("cascade_plain_{i}");
            let bulk = format!("cascade_bulk_{i}");
            migrator(&dir, &plain).up(&pool).await?;
            let runner = migrator(&dir, &bulk);
            runner.up_deferred(&pool, &DeferPolicy::default()).await?;
            runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
            assert_eq!(constraint_definitions(&pool, &bulk).await?, constraint_definitions(&pool, &plain).await?, "{action}");
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn sidecar_sequence_grants_are_rejected() -> TestResult {
    let node = postgres("11").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let runner = migrator(&dir, "seq_acl");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        client.batch_execute("CREATE ROLE seq_acl_fixture NOLOGIN; GRANT USAGE ON SEQUENCE seq_acl.flyway_schema_history_deferred_seq_seq TO seq_acl_fixture").await?;
        drop(client);
        assert!(matches!(runner.deferred_status(&pool).await, Err(SchemalaneError::Validation(_))));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn altered_sidecar_structure_is_rejected_before_loading() -> TestResult {
    for version in ["11", "18"] {
        let mut fixture = postgres(version);
        fixture.container_name = Some(format!("schemalane-schema-owner5-sidecar-{version}"));
        let node = fixture.start()?;
        let db_url = connection_string(&node)?;
        let (_temp, dir) = migrations(&[(
            "V1__index.sql",
            "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
        )])?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 2)?;
            let runner = migrator(&dir, "sidecar_shape");
            runner.up_deferred(&pool, &DeferPolicy::default()).await?;
            let client = pool.get().await?;
            let table = "sidecar_shape.flyway_schema_history_deferred";
            for (change, restore) in [
                (
                    format!("ALTER TABLE {table} ADD COLUMN extra text"),
                    format!("ALTER TABLE {table} DROP COLUMN extra"),
                ),
                (
                    format!("ALTER TABLE {table} ALTER COLUMN status SET DEFAULT 'other'"),
                    format!("ALTER TABLE {table} ALTER COLUMN status SET DEFAULT 'pending'"),
                ),
                (
                    format!("CREATE INDEX extra_idx ON {table} (status)"),
                    "DROP INDEX sidecar_shape.extra_idx".to_owned(),
                ),
            ] {
                assert_eq!(runner.deferred_status(&pool).await?.pending, 1);
                client.batch_execute(&change).await?;
                let error = runner
                    .deferred_status(&pool)
                    .await
                    .expect_err("altered sidecar structure must be rejected");
                assert!(
                    matches!(error, SchemalaneError::Validation(ref reason) if reason.contains("deferred sidecar structure")),
                    "{version}: {change}: {error}"
                );
                client.batch_execute(&restore).await?;
            }
            assert_eq!(runner.deferred_status(&pool).await?.pending, 1);
            let sequence = "sidecar_shape.flyway_schema_history_deferred_seq_seq";
            client
                .batch_execute(&format!("ALTER SEQUENCE {sequence} CACHE 2"))
                .await?;
            let error = runner
                .deferred_status(&pool)
                .await
                .expect_err("altered sidecar identity sequence must be rejected");
            assert!(
                matches!(error, SchemalaneError::Validation(ref reason) if reason.contains("sequence")),
                "{version}: {error}"
            );
            client
                .batch_execute(&format!("ALTER SEQUENCE {sequence} CACHE 1"))
                .await?;
            assert_eq!(runner.deferred_status(&pool).await?.pending, 1);
            Ok::<(), Box<dyn Error>>(())
        })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn default_sequence_acl_rejects_sidecar_creation_atomically() -> TestResult {
    for version in ["11", "18"] {
        let node = postgres(version).start()?;
        let db_url = connection_string(&node)?;
        let (_temp, dir) = migrations(&[("V1__plain.sql", "CREATE TABLE marker(id int);")])?;
        tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client.batch_execute("CREATE ROLE default_acl_fixture NOLOGIN; ALTER DEFAULT PRIVILEGES GRANT USAGE ON SEQUENCES TO default_acl_fixture").await?;
        drop(client);
        for (schema, fresh) in [("default_acl_fresh", true), ("default_acl_up", false)] {
            let runner = migrator(&dir, schema);
            let result = if fresh {
                runner.fresh_deferred(&pool, true, &DeferPolicy::default()).await
            } else {
                runner.up_deferred(&pool, &DeferPolicy::default()).await
            };
            let client = pool.get().await?;
            let name = format!("{schema}.flyway_schema_history_deferred");
            let sidecar_exists: bool = client.query_one("SELECT pg_catalog.to_regclass($1) IS NOT NULL", &[&name]).await?.get(0);
            assert!(!sidecar_exists, "{schema}: untrusted sidecar committed; result {result:?}");
            let sequence = format!("{schema}.flyway_schema_history_deferred_seq_seq");
            assert!(client.query_one("SELECT pg_catalog.to_regclass($1) IS NULL", &[&sequence]).await?.get::<_, bool>(0));
            assert!(matches!(result, Err(SchemalaneError::Validation(_))), "{schema}: {result:?}");
            let marker = format!("{schema}.marker");
            assert!(client.query_one("SELECT pg_catalog.to_regclass($1) IS NULL", &[&marker]).await?.get::<_, bool>(0));
        }
        Ok::<(), Box<dyn Error>>(())
    })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn unnamed_foreign_key_referencing_partitioned_table() -> TestResult {
    for version in ["12", "18"] {
        let node = postgres(version).start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(async move {
        for (i, suffix) in ["", "ALTER TABLE child DROP COLUMN extra;"].iter().enumerate() {
            let sql = format!("CREATE TABLE parent(id int PRIMARY KEY) PARTITION BY RANGE (id); CREATE TABLE p1 PARTITION OF parent FOR VALUES FROM (0) TO (10); CREATE TABLE p2 PARTITION OF parent FOR VALUES FROM (10) TO (20); CREATE TABLE child(id int, extra int); ALTER TABLE child ADD FOREIGN KEY(id) REFERENCES parent(id); {suffix}");
            let (_temp, dir) = migrations(&[("V1__foreign_key.sql", &sql)])?;
            let pool = create_pool(&db_url, 2)?;
            let plain = format!("fk_plain_{i}");
            migrator(&dir, &plain).up(&pool).await?;
            let client = pool.get().await?;
            let relation = format!("{plain}.child");
            let row = client.query_one("SELECT count(*), count(*) FILTER (WHERE conparentid = 0) FROM pg_catalog.pg_constraint WHERE conrelid = pg_catalog.to_regclass($1) AND contype = 'f'", &[&relation]).await?;
            assert_eq!((row.get::<_, i64>(0), row.get::<_, i64>(1)), (3, 1));
            drop(client);
            for (j, mode) in [FkMode::Direct, FkMode::NotValidThenValidate].into_iter().enumerate() {
                let schema = format!("fk_deferred_{i}_{j}");
                let runner = migrator(&dir, &schema);
                runner.up_deferred(&pool, &DeferPolicy::default()).await?;
                runner.apply_deferred(&pool, &ApplyDeferredOptions::new().with_fk_mode(mode)).await?;
                assert!(runner.verify_deferred(&pool).await?.ok);
                assert_eq!(constraint_definitions(&pool, &schema).await?, constraint_definitions(&pool, &plain).await?);
            }
        }
        Ok::<(), Box<dyn Error>>(())
    })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_search_path_rejects_untrusted_schema() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client.batch_execute("CREATE ROLE path_fixture NOLOGIN; CREATE SCHEMA writable_path; GRANT CREATE ON SCHEMA writable_path TO path_fixture; CREATE SCHEMA foreign_path AUTHORIZATION path_fixture; CREATE SCHEMA safe_path; CREATE SCHEMA flush_safe").await?;
        drop(client);
        for (schema, path) in [("reject_grant", "writable_path"), ("reject_owner", "foreign_path")] {
            let sql = format!("CREATE TABLE {schema}.t(a int); SET search_path TO {path}, {schema}; CREATE INDEX idx ON {schema}.t(a);");
            let (_temp, dir) = migrations(&[("V1__index.sql", &sql)])?;
            let error = migrator(&dir, schema).up_deferred(&pool, &DeferPolicy::default()).await.expect_err("untrusted path must be rejected");
            assert!(matches!(error, SchemalaneError::Validation(ref msg) if msg.contains("not trusted for deferred search path")), "{error}");
        }
        let (_temp, dir) = migrations(&[("V1__index.sql", "CREATE TABLE replay_path.t(a int); SET search_path TO safe_path, replay_path; CREATE INDEX idx ON replay_path.t(a);")])?;
        let runner = migrator(&dir, "replay_path");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        client.batch_execute("GRANT CREATE ON SCHEMA safe_path TO path_fixture").await?;
        drop(client);
        let error = runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await.expect_err("newly writable path must be rejected");
        assert!(matches!(error, SchemalaneError::Validation(ref msg) if msg.contains("not trusted for deferred search path")), "{error}");
        let client = pool.get().await?;
        assert!(client.query_one("SELECT pg_catalog.to_regclass('replay_path.idx') IS NULL", &[]).await?.get::<_, bool>(0));
        client.batch_execute("REVOKE CREATE ON SCHEMA safe_path FROM path_fixture; DROP SCHEMA safe_path").await?;
        drop(client);
        let error = runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await.expect_err("missing recorded schema must be rejected");
        assert!(matches!(error, SchemalaneError::Validation(ref msg) if msg.contains("no longer resolves")), "{error}");
        let client = pool.get().await?;
        client.batch_execute("CREATE SCHEMA safe_path").await?;
        drop(client);
        runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        assert!(runner.verify_deferred(&pool).await?.ok);
        let (_temp, flush_dir) = migrations(&[("V1__index.sql", "CREATE TABLE flush_path.t(a int, spare int); SET search_path TO flush_safe, flush_path; CREATE INDEX idx ON flush_path.t(a);")])?;
        let flush_runner = migrator(&flush_dir, "flush_path");
        flush_runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let client = pool.get().await?;
        client.batch_execute("GRANT CREATE ON SCHEMA flush_safe TO path_fixture").await?;
        drop(client);
        fs::write(flush_dir.join("V2__flush.sql"), "ALTER TABLE flush_path.t DROP COLUMN spare;")?;
        let error = flush_runner.up_deferred(&pool, &DeferPolicy::default()).await.expect_err("flush must reject a newly writable path");
        assert!(matches!(error, SchemalaneError::Validation(ref msg) if msg.contains("not trusted for deferred search path")), "{error}");
        let client = pool.get().await?;
        assert!(client.query_one("SELECT pg_catalog.to_regclass('flush_path.idx') IS NULL", &[]).await?.get::<_, bool>(0));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn postgres_11_writable_default_path_is_rejected() -> TestResult {
    let node = postgres("11").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE t(a int); CREATE INDEX idx ON t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = pool_from_config(db_url.parse()?, 2)?;
        let error = migrator(&dir, "untrusted_default").up_deferred(&pool, &DeferPolicy::default()).await.expect_err("writable public path must be rejected");
        assert!(matches!(error, SchemalaneError::Validation(ref msg) if msg.contains("public") && msg.contains("not trusted for deferred search path")), "{error}");
        let client = pool.get().await?;
        client.batch_execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC").await?;
        drop(client);
        let runner = migrator(&dir, "trusted_default");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        assert!(runner.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn inherited_schema_create_privilege_is_rejected() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE inherited_target.t(a int); SET search_path TO inherited_path, inherited_target; CREATE INDEX idx ON inherited_target.t(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 1)?;
        let client = pool.get().await?;
        client.batch_execute("CREATE ROLE path_owner NOLOGIN; CREATE ROLE path_member NOLOGIN; GRANT path_owner TO path_member; GRANT CREATE ON DATABASE postgres TO path_owner; CREATE SCHEMA inherited_path AUTHORIZATION path_owner; CREATE SCHEMA inherited_target").await?;
        drop(client);
        let error = migrator(&dir, "inherited_target").up_deferred(&pool, &DeferPolicy::default()).await.expect_err("inherited CREATE must be rejected");
        assert!(matches!(error, SchemalaneError::Validation(ref msg) if msg.contains("not trusted for deferred search path")), "{error}");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn inherited_schema_grant_option_is_rejected() -> TestResult {
    for version in ["11", "18"] {
        let node = postgres(version).start()?;
        let db_url = connection_string(&node)?;
        let (_temp, dir) = migrations(&[(
            "V1__index.sql",
            "CREATE TABLE grant_target.t(a int); SET search_path TO grant_path, grant_target; CREATE INDEX idx ON grant_target.t(a);",
        )])?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 1)?;
            let client = pool.get().await?;
            client.batch_execute("CREATE ROLE grant_owner NOLOGIN; CREATE ROLE grant_member NOLOGIN; GRANT CREATE ON DATABASE postgres TO grant_owner; CREATE SCHEMA grant_path; GRANT USAGE, CREATE ON SCHEMA grant_path TO grant_owner WITH GRANT OPTION; CREATE SCHEMA grant_target").await?;
            let membership = if version == "18" {
                "GRANT grant_owner TO grant_member WITH INHERIT TRUE, SET FALSE"
            } else {
                "GRANT grant_owner TO grant_member"
            };
            client.batch_execute(membership).await?;
            assert!(client.query_one("SELECT pg_catalog.has_schema_privilege('grant_member', 'grant_path', 'CREATE WITH GRANT OPTION')", &[]).await?.get::<_, bool>(0));
            drop(client);
            let error = migrator(&dir, "grant_target").up_deferred(&pool, &DeferPolicy::default()).await.expect_err("inherited grant option must be rejected");
            assert!(matches!(error, SchemalaneError::Validation(ref msg) if msg.contains("schema grant_path is not trusted for deferred search path")), "{error}");
            Ok::<(), Box<dyn Error>>(())
        })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn attached_comments_follow_concurrent_indexes_and_staged_foreign_keys() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        (
            "V1__tables.sql",
            "CREATE TABLE parent(id int PRIMARY KEY); CREATE TABLE child(parent_id int);",
        ),
        (
            "V2__comments.sql",
            r"ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id);
          COMMENT ON CONSTRAINT child_parent_fk ON child IS 'earlier';
          COMMENT ON CONSTRAINT child_parent_fk ON child IS NULL;
          CREATE INDEX child_parent_idx ON child(parent_id);
          COMMENT ON INDEX child_parent_idx IS 'earlier';
          COMMENT ON INDEX child_parent_idx IS E'parent''s path \\ lookup';",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 3)?;
        migrator(&dir, "comment_plain").up(&pool).await?;
        for (schema, options) in [
            ("comment_staged", ApplyDeferredOptions::new()),
            ("comment_concurrent", ApplyDeferredOptions::new().with_concurrently(true).with_fk_mode(FkMode::Direct)),
        ] {
            let runner = migrator(&dir, schema);
            runner.up_deferred(&pool, &DeferPolicy::default()).await?;
            let pending = runner.deferred_status(&pool).await?;
            assert_eq!(pending.pending, 6, "{pending:#?}");
            assert_eq!(pending.entries.iter().filter(|row| row.kind == DeferredKind::IndexComment).count(), 2);
            assert_eq!(pending.entries.iter().filter(|row| row.kind == DeferredKind::ForeignKeyComment).count(), 2);

            if schema == "comment_staged" {
                let client = pool.get().await?;
                client.batch_execute("INSERT INTO comment_staged.child VALUES (999)").await?;
                let error = runner.apply_deferred(&pool, &options).await.expect_err("orphan must fail validation");
                assert!(matches!(error, SchemalaneError::MigrationExecution { source, .. } if source.code() == Some(&tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION)));
                let staged = runner.deferred_status(&pool).await?;
                assert_eq!((staged.pending, staged.applied), (3, 3));
                assert!(staged.entries.iter().filter(|row| row.kind == DeferredKind::ForeignKeyComment).all(|row| row.status == DeferredStatus::Pending));
                let described: bool = client.query_one("SELECT obj_description(oid, 'pg_constraint') IS NOT NULL FROM pg_constraint WHERE conrelid = 'comment_staged.child'::regclass AND conname = 'child_parent_fk' AND NOT convalidated", &[]).await?.get(0);
                assert!(!described);
                client.batch_execute("DELETE FROM comment_staged.child").await?;
            }

            runner.apply_deferred(&pool, &options).await?;
            let verified = runner.verify_deferred(&pool).await?;
            assert!(verified.ok, "{verified:#?}");
            assert_eq!(verified.entries.iter().filter(|row| matches!(row.entry.kind, DeferredKind::IndexComment | DeferredKind::ForeignKeyComment) && row.expected_validation && row.valid).count(), 2);
            assert!(runner.apply_deferred(&pool, &options).await?.applied.is_empty());

            let query = "SELECT obj_description(c.oid, 'pg_class') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = 'child_parent_idx'";
            let client = pool.get().await?;
            let actual: String = client.query_one(query, &[&schema]).await?.get(0);
            let plain: String = client.query_one(query, &[&"comment_plain"]).await?.get(0);
            assert_eq!(actual, plain);
            client.batch_execute(&format!("COMMENT ON INDEX {schema}.child_parent_idx IS 'changed'")).await?;
            assert!(!runner.verify_deferred(&pool).await?.ok);
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn later_comments_supersede_attached_comments_before_or_after_apply() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        (
            "V1__tables.sql",
            "CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child (parent_id int);",
        ),
        (
            "V2__comments.sql",
            "ALTER TABLE child ADD CONSTRAINT child_fk FOREIGN KEY (parent_id) REFERENCES parent(id); \
         COMMENT ON CONSTRAINT child_fk ON child IS 'first'; \
         CREATE INDEX child_idx ON child (parent_id); COMMENT ON INDEX child_idx IS 'first';",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let policy = DeferPolicy::default();
        let options = ApplyDeferredOptions::new();
        let rollback = migrator(&dir, "comment_rollback");
        rollback.up_deferred(&pool, &policy).await?;
        rollback.apply_deferred(&pool, &options).await?;
        let later = dir.join("V3__replace_comment.sql");
        fs::write(&later, "COMMENT ON INDEX child_idx IS 'rolled back'; SELECT 1 / 0;")?;
        assert!(matches!(rollback.up(&pool).await, Err(SchemalaneError::MigrationExecution { source, .. }) if source.code() == Some(&tokio_postgres::error::SqlState::DIVISION_BY_ZERO)));
        assert!(rollback.verify_deferred(&pool).await?.ok);
        assert!(rollback.deferred_status(&pool).await?.entries.iter().all(|entry| entry.status == DeferredStatus::Applied));
        fs::remove_file(&later)?;

        let pending = migrator(&dir, "comment_pending");
        let plain = migrator(&dir, "comment_plain_up");
        let deferred = migrator(&dir, "comment_deferred_up");
        for runner in [&pending, &plain, &deferred] {
            runner.up_deferred(&pool, &policy).await?;
        }
        plain.apply_deferred(&pool, &options).await?;
        deferred.apply_deferred(&pool, &options).await?;
        fs::write(&later, "COMMENT ON INDEX child_idx IS 'second'; COMMENT ON CONSTRAINT child_fk ON child IS 'second';")?;
        pending.up_deferred(&pool, &policy).await?;
        plain.up(&pool).await?;
        deferred.up_deferred(&pool, &policy).await?;

        for (schema, runner) in [("comment_pending", &pending), ("comment_plain_up", &plain), ("comment_deferred_up", &deferred)] {
            let report = runner.deferred_status(&pool).await?;
            assert_eq!((report.pending, report.applied), (0, 4));
            assert_eq!(report.entries.iter().filter(|entry| entry.status == DeferredStatus::Superseded).count(), 2);
            assert!(report.entries.iter().all(|entry| entry.flushed == (schema == "comment_pending")));
            assert_eq!(runner.apply_deferred(&pool, &options).await?.already_applied, 4);
            assert!(runner.verify_deferred(&pool).await?.ok);
            let values = strings(&pool, "SELECT 'index:' || obj_description(to_regclass(format('%I.child_idx', $1::text)), 'pg_class') UNION ALL SELECT 'constraint:' || obj_description(oid, 'pg_constraint') FROM pg_constraint WHERE conrelid = to_regclass(format('%I.child', $1::text)) AND conname = 'child_fk'", &[&schema]).await?;
            assert_eq!(values, BTreeSet::from(["constraint:second".to_owned(), "index:second".to_owned()]));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn migration_insert_defaults_observe_deferred_index_comments() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__observed_comment.sql",
        "CREATE TABLE records (id int); \
         CREATE TABLE observations (description text DEFAULT COALESCE(\
             pg_catalog.obj_description(pg_catalog.to_regclass('described_idx'), 'pg_class'), 'missing')); \
         CREATE INDEX described_idx ON records (id); \
         COMMENT ON INDEX described_idx IS 'record lookup'; \
         INSERT INTO observations DEFAULT VALUES;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        migrator(&dir, "plain_observations").up(&pool).await?;
        let deferred = migrator(&dir, "bulk_observations");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let status = deferred.deferred_status(&pool).await?;
        assert_eq!((status.pending, status.applied), (0, 2));
        assert!(status.entries.iter().all(|entry| entry.flushed));
        let plain = strings(
            &pool,
            "SELECT description FROM plain_observations.observations",
            &[],
        )
        .await?;
        let bulk = strings(
            &pool,
            "SELECT description FROM bulk_observations.observations",
            &[],
        )
        .await?;
        assert_eq!(plain, BTreeSet::from(["record lookup".to_owned()]));
        assert_eq!(bulk, plain);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_constraint_trigger_observes_comment_at_migration_commit() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__queued_trigger.sql",
        "CREATE TABLE records (id int); CREATE TABLE observed (description text); CREATE TABLE queue (id int); \
         CREATE FUNCTION record_observation() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           INSERT INTO observed VALUES (COALESCE(pg_catalog.obj_description(pg_catalog.to_regclass('described_idx'), 'pg_class'), 'missing')); \
           RETURN NEW; END $$; \
         CREATE CONSTRAINT TRIGGER observe_queue AFTER INSERT ON queue DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION record_observation(); \
         INSERT INTO queue VALUES (1); CREATE INDEX described_idx ON records (id); \
         COMMENT ON INDEX described_idx IS 'record lookup';",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        migrator(&dir, "plain_queue").up(&pool).await?;
        let deferred = migrator(&dir, "bulk_queue");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        let plain = strings(&pool, "SELECT description FROM plain_queue.observed", &[]).await?;
        let bulk = strings(&pool, "SELECT description FROM bulk_queue.observed", &[]).await?;
        assert_eq!(plain, BTreeSet::from(["record lookup".to_owned()]));
        assert_eq!(bulk, plain);
        let status = deferred.deferred_status(&pool).await?;
        assert_eq!((status.pending, status.applied), (0, 2));
        assert!(status.entries.iter().all(|entry| entry.flushed));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn unrelated_deferred_trigger_does_not_flush_comments_after_show() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE records (id int); CREATE INDEX described_idx ON records (id); \
         COMMENT ON INDEX described_idx IS 'record lookup';",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let runner = migrator(&dir, "bulk_no_write");
        let policy = DeferPolicy::default();
        runner.up_deferred(&pool, &policy).await?;
        assert_eq!(runner.deferred_status(&pool).await?.pending, 2);
        let client = pool.get().await?;
        client.batch_execute("CREATE TABLE public.unrelated_queue (id int); \
            CREATE FUNCTION public.unrelated_trigger() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$; \
            CREATE CONSTRAINT TRIGGER unrelated AFTER INSERT ON public.unrelated_queue DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.unrelated_trigger();").await?;
        drop(client);
        fs::write(dir.join("V2__show.sql"), "SHOW search_path;")?;
        runner.up_deferred(&pool, &policy).await?;
        let status = runner.deferred_status(&pool).await?;
        assert_eq!((status.pending, status.applied), (2, 0));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn primary_key_table_creation_keeps_commented_index_pending() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE records (id int PRIMARY KEY); CREATE INDEX records_idx ON records (id); \
         COMMENT ON INDEX records_idx IS 'record lookup'; \
         CREATE TABLE unrelated (id int PRIMARY KEY);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let runner = migrator(&dir, "bulk_primary_key_barrier");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let status = runner.deferred_status(&pool).await?;
        assert_eq!((status.pending, status.applied), (2, 0));
        assert!(status.entries.iter().all(|entry| !entry.flushed));
        runner
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert!(runner.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn set_keeps_deferred_comments_pending_until_apply() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__index.sql",
        "CREATE TABLE records (id int); CREATE INDEX described_idx ON records (id); \
         COMMENT ON INDEX described_idx IS 'record lookup';",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let runner = migrator(&dir, "bulk_commit_barrier");
        let policy = DeferPolicy::default();
        runner.up_deferred(&pool, &policy).await?;
        assert_eq!(runner.deferred_status(&pool).await?.pending, 2);
        fs::write(
            dir.join("V2__set.sql"),
            "SET application_name = 'migration';",
        )?;
        runner.up_deferred(&pool, &policy).await?;
        let status = runner.deferred_status(&pool).await?;
        assert_eq!((status.pending, status.applied), (2, 0));
        assert!(status.entries.iter().all(|entry| !entry.flushed));
        runner
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert!(runner.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn unrelated_deferred_trigger_does_not_flush_new_declarative_ddl() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__declarative.sql",
        "CREATE TABLE records (id int, parent_id int); \
         CREATE TRIGGER records_update BEFORE UPDATE ON records FOR EACH ROW EXECUTE FUNCTION public.unrelated_trigger(); \
         ALTER TABLE records ADD CONSTRAINT records_fk FOREIGN KEY (parent_id) REFERENCES public.parent(id); \
         COMMENT ON CONSTRAINT records_fk ON records IS 'parent reference'; \
         CREATE INDEX described_idx ON records (id); COMMENT ON INDEX described_idx IS 'record lookup';",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client.batch_execute("CREATE TABLE public.parent (id int PRIMARY KEY); CREATE TABLE public.unrelated_queue (id int); \
            CREATE FUNCTION public.unrelated_trigger() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$; \
            CREATE CONSTRAINT TRIGGER unrelated AFTER INSERT ON public.unrelated_queue DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.unrelated_trigger();").await?;
        drop(client);
        let runner = migrator(&dir, "bulk_declarative");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let status = runner.deferred_status(&pool).await?;
        assert_eq!((status.pending, status.applied), (4, 0));
        fs::write(dir.join("V2__history_trigger.sql"), "CREATE CONSTRAINT TRIGGER history_observer AFTER INSERT ON flyway_schema_history DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.unrelated_trigger();")?;
        let error = runner.up_deferred(&pool, &DeferPolicy::default()).await.expect_err("history triggers must fail validation before the history insert");
        assert!(error.to_string().contains("trusted migration history"), "{error}");
        Ok(())
    })
}

const KEEP_PENDING: &str = "
CREATE TABLE parent (id bigint PRIMARY KEY);
CREATE TABLE child (
    id bigint PRIMARY KEY,
    parent_id bigint NOT NULL,
    FOREIGN KEY (parent_id) REFERENCES parent (id)
);
CREATE INDEX child_parent ON child (parent_id);
";

const KEEP_THREE: &str = "
CREATE TABLE parent (id bigint PRIMARY KEY);
CREATE TABLE child (
    id bigint PRIMARY KEY,
    parent_id bigint NOT NULL,
    extra bigint,
    FOREIGN KEY (parent_id) REFERENCES parent (id)
);
CREATE INDEX child_parent ON child (parent_id);
CREATE INDEX child_extra ON child (extra);
CREATE INDEX parent_extra ON parent (id);
";

async fn pending_kinds(
    pool: &Pool,
    schema: &str,
    dir: &Path,
) -> Result<Vec<DeferredKind>, Box<dyn Error + 'static>> {
    let migrator = migrator(dir, schema);
    migrator.up_deferred(pool, &DeferPolicy::default()).await?;
    let status = migrator.deferred_status(pool).await?;
    Ok(status
        .entries
        .iter()
        .filter(|entry| entry.status == DeferredStatus::Pending)
        .map(|entry| entry.kind)
        .collect())
}

fn assert_index_and_foreign_key_pending(kinds: &[DeferredKind]) {
    assert!(kinds.contains(&DeferredKind::Index), "{kinds:?}");
    assert!(kinds.contains(&DeferredKind::ForeignKey), "{kinds:?}");
}

#[test]
#[ignore = "requires Docker daemon"]
fn eligible_index_and_foreign_key_stay_pending_until_apply() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 4)?;
        let cases = [
            ("keep_only", &[("V1__objects.sql", KEEP_PENDING)][..]),
            (
                "keep_brin",
                &[
                    ("V1__objects.sql", KEEP_PENDING),
                    (
                        "V2__brin.sql",
                        "CREATE INDEX child_parent_brin ON child USING brin (parent_id);",
                    ),
                ][..],
            ),
            (
                "keep_pk_comment",
                &[
                    ("V1__objects.sql", KEEP_PENDING),
                    (
                        "V2__pk_comment.sql",
                        "COMMENT ON CONSTRAINT child_pkey ON child IS 'primary key';",
                    ),
                ][..],
            ),
            (
                "keep_comment",
                &[(
                    "V1__objects.sql",
                    "CREATE TABLE parent (id bigint PRIMARY KEY);
                     CREATE TABLE child (
                         id bigint PRIMARY KEY,
                         parent_id bigint NOT NULL,
                         FOREIGN KEY (parent_id) REFERENCES parent (id)
                     );
                     CREATE INDEX child_parent ON child (parent_id);
                     COMMENT ON INDEX child_parent IS 'parent lookup';",
                )][..],
            ),
        ];
        let mut dirs = Vec::new();
        for (schema, files) in cases {
            let (temp, dir) = migrations(files)?;
            let kinds = pending_kinds(&pool, schema, &dir).await?;
            assert_index_and_foreign_key_pending(&kinds);
            if schema == "keep_comment" {
                assert!(kinds.contains(&DeferredKind::IndexComment), "{kinds:?}");
            } else {
                assert!(!kinds.contains(&DeferredKind::IndexComment), "{kinds:?}");
                assert!(
                    !kinds.contains(&DeferredKind::ForeignKeyComment),
                    "{kinds:?}"
                );
            }
            if schema == "keep_pk_comment" {
                let comments: i64 = pool
                    .get()
                    .await?
                    .query_one(
                        "SELECT count(*) FROM pg_catalog.pg_description d \
                     JOIN pg_catalog.pg_constraint k ON k.oid = d.objoid \
                     WHERE k.conrelid = 'keep_pk_comment.child'::regclass \
                     AND k.conname = 'child_pkey' AND d.description = 'primary key'",
                        &[],
                    )
                    .await?
                    .get(0);
                assert_eq!(comments, 1);
            }
            dirs.push((schema, temp, dir));
        }

        let plain_dir = {
            let (temp, dir) = migrations(&[("V1__objects.sql", KEEP_PENDING)])?;
            migrator(&dir, "keep_plain").up(&pool).await?;
            (temp, dir)
        };
        let deferred = migrator(&plain_dir.1, "keep_only");
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert!(deferred.verify_deferred(&pool).await?.ok);
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 0);
        assert_eq!(
            index_definitions(&pool, "keep_only").await?,
            index_definitions(&pool, "keep_plain").await?
        );
        assert_eq!(
            constraint_definitions(&pool, "keep_only").await?,
            constraint_definitions(&pool, "keep_plain").await?
        );
        assert_eq!(
            history_rows(&pool, "keep_only").await?,
            history_rows(&pool, "keep_plain").await?
        );
        drop(plain_dir);
        drop(dirs);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn plpgsql_function_flushes_the_index_it_names_before_later_files() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        ("V1__objects.sql", KEEP_THREE),
        (
            "V2__plpgsql.sql",
            "CREATE FUNCTION child_noop() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 'child_parent'::regclass; END $$;",
        ),
        (
            "V3__brin.sql",
            "CREATE INDEX child_parent_brin ON child USING brin (parent_id);",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let kinds = pending_kinds(&pool, "flush_later", &dir).await?;
        assert_eq!(kinds, [DeferredKind::ForeignKey]);
        let present: bool = pool
            .get()
            .await?
            .query_one(
                "SELECT pg_catalog.to_regclass('flush_later.child_parent') IS NOT NULL \
             AND pg_catalog.to_regclass('flush_later.child_extra') IS NOT NULL \
             AND pg_catalog.to_regclass('flush_later.parent_extra') IS NOT NULL \
             AND pg_catalog.to_regclass('flush_later.child_parent_brin') IS NOT NULL \
             AND pg_catalog.to_regprocedure('flush_later.child_noop()') IS NOT NULL \
             AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint \
               WHERE conrelid = 'flush_later.child'::regclass AND contype = 'f')",
                &[],
            )
            .await?
            .get(0);
        assert!(present);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn statements_that_can_observe_pending_work_flush_it() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for (schema, later) in [
            (
                "flush_replaced",
                "CREATE OR REPLACE FUNCTION child_const() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;",
            ),
            (
                "flush_partial",
                "CREATE INDEX child_parent_open ON child (parent_id) WHERE parent_id > 0;",
            ),
            ("flush_insert", "INSERT INTO parent (id) VALUES (1);"),
            ("flush_alter", "ALTER TABLE parent ADD COLUMN value text;"),
        ] {
            let (_temp, dir) = migrations(&[
                ("V1__objects.sql", KEEP_THREE),
                ("V2__later.sql", later),
            ])?;
            let kinds = pending_kinds(&pool, schema, &dir).await?;
            assert!(
                !kinds.iter().any(|kind| {
                    *kind == DeferredKind::Index || *kind == DeferredKind::ForeignKey
                }),
                "{schema}: {kinds:?}"
            );
            let installed: bool = pool
                .get()
                .await?
                .query_one(
                    "SELECT pg_catalog.to_regclass(format('%I.child_parent', $1::text)) IS NOT NULL \
                     AND pg_catalog.to_regclass(format('%I.child_extra', $1::text)) IS NOT NULL \
                     AND pg_catalog.to_regclass(format('%I.parent_extra', $1::text)) IS NOT NULL",
                    &[&schema],
                )
                .await?
                .get(0);
            assert!(installed, "{schema}");
        }
        Ok(())
    })
}

const DEFINITION_TABLES: &str = "CREATE TABLE parent (id bigint PRIMARY KEY, name text); \
     CREATE TABLE child (id bigint PRIMARY KEY, parent_id bigint NOT NULL, note bigint, \
     updated_at timestamptz);";

const DEFINITION_DEFERRED: &str = "CREATE INDEX child_parent_idx ON child (parent_id); \
     CREATE INDEX child_note_idx ON child (note); \
     ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent (id); \
     COMMENT ON INDEX child_parent_idx IS 'parent lookup';";

const DEFINITIONS: &str = "CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger LANGUAGE plpgsql AS \
     $$ BEGIN NEW.updated_at := pg_catalog.now(); RAISE DEBUG 'touched %', NEW.id; RETURN NEW; END $$; \
     CREATE TRIGGER child_touch BEFORE UPDATE ON child FOR EACH ROW EXECUTE FUNCTION touch_updated_at(); \
     CREATE FUNCTION child_count(wanted bigint) RETURNS bigint LANGUAGE sql STABLE AS \
     $$ SELECT count(*) FROM child WHERE parent_id = wanted $$; \
     CREATE FUNCTION parent_total() RETURNS bigint LANGUAGE sql STABLE BEGIN ATOMIC SELECT count(*) FROM parent; END; \
     CREATE VIEW parent_children AS SELECT p.id, p.name, count(c.id) AS children \
     FROM parent p LEFT JOIN child c ON c.parent_id = p.id GROUP BY p.id; \
     CREATE OR REPLACE VIEW parent_children AS SELECT p.id, p.name, count(c.id) AS children \
     FROM parent p LEFT JOIN child c ON c.parent_id = p.id GROUP BY p.id; \
     CREATE PROCEDURE tidy() LANGUAGE plpgsql AS $$ BEGIN PERFORM 1; END $$;";

#[test]
#[ignore = "requires Docker daemon"]
fn function_and_view_definitions_keep_pending_work_like_plain_up() -> TestResult {
    for tag in ["14", "19"] {
        let node = postgres(tag).start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(async {
            let pool = create_pool(&db_url, 2)?;
            let policy = DeferPolicy::default();
            compare_definitions(
                &pool,
                "kept",
                &[
                    ("V1__tables.sql", DEFINITION_TABLES),
                    ("V2__deferred.sql", DEFINITION_DEFERRED),
                    ("V3__definitions.sql", DEFINITIONS),
                ],
                &policy,
                &["ForeignKey", "Index", "Index", "IndexComment"],
            )
            .await?;
            compare_definitions(
                &pool,
                "regclass",
                &[
                    ("V1__tables.sql", DEFINITION_TABLES),
                    ("V2__deferred.sql", DEFINITION_DEFERRED),
                    (
                        "V3__size.sql",
                        "CREATE FUNCTION note_size() RETURNS bigint LANGUAGE sql AS \
                         $$ SELECT pg_catalog.pg_relation_size('child_note_idx') $$;",
                    ),
                ],
                &policy,
                &["ForeignKey"],
            )
            .await?;
            compare_definitions(
                &pool,
                "column_type",
                &[
                    ("V1__tables.sql", DEFINITION_TABLES),
                    ("V2__deferred.sql", DEFINITION_DEFERRED),
                    (
                        "V3__type.sql",
                        "CREATE FUNCTION note_value(child_note_idx.note%TYPE) RETURNS bigint \
                         LANGUAGE plpgsql AS $$ BEGIN RETURN $1; END $$;",
                    ),
                ],
                &policy,
                &["ForeignKey"],
            )
            .await?;
            compare_definitions(
                &pool,
                "grouped_key",
                &[
                    ("V1__tables.sql", DEFINITION_TABLES),
                    (
                        "V2__grouped.sql",
                        "CREATE VIEW parent_names AS SELECT id, name FROM parent GROUP BY id;",
                    ),
                ],
                &policy.with_primary_keys(true),
                &[],
            )
            .await?;
            compare_definitions(
                &pool,
                "ungrouped_key",
                &[
                    ("V1__tables.sql", DEFINITION_TABLES),
                    ("V2__view.sql", "CREATE VIEW notes AS SELECT 1 AS one;"),
                ],
                &policy.with_primary_keys(true),
                &["PrimaryKey", "PrimaryKey"],
            )
            .await?;
            Ok::<(), Box<dyn Error + 'static>>(())
        })?;
    }
    Ok(())
}

async fn compare_definitions(
    pool: &Pool,
    name: &str,
    files: &[(&str, &str)],
    policy: &DeferPolicy,
    expected_pending: &[&str],
) -> TestResult {
    let (_temp, dir) = migrations(files)?;
    let plain = format!("{name}_plain");
    let bulk = format!("{name}_bulk");
    migrator(&dir, &plain).up(pool).await?;
    let deferred = migrator(&dir, &bulk);
    deferred.up_deferred(pool, policy).await?;
    let mut pending: Vec<String> = deferred
        .deferred_status(pool)
        .await?
        .entries
        .iter()
        .filter(|entry| entry.status == DeferredStatus::Pending)
        .map(|entry| format!("{:?}", entry.kind))
        .collect();
    pending.sort();
    assert_eq!(pending, expected_pending, "{name}");
    deferred
        .apply_deferred(pool, &ApplyDeferredOptions::new())
        .await?;
    assert!(deferred.verify_deferred(pool).await?.ok, "{name}");
    assert_eq!(deferred.deferred_status(pool).await?.pending, 0, "{name}");
    assert_eq!(
        index_definitions(pool, &bulk).await?,
        index_definitions(pool, &plain).await?,
        "{name}"
    );
    assert_eq!(
        constraint_definitions(pool, &bulk).await?,
        constraint_definitions(pool, &plain).await?,
        "{name}"
    );
    assert_eq!(
        comment_texts(pool, &bulk).await?,
        comment_texts(pool, &plain).await?,
        "{name}"
    );
    assert_eq!(
        history_rows(pool, &bulk).await?,
        history_rows(pool, &plain).await?,
        "{name}"
    );
    assert_eq!(
        routine_definitions(pool, &bulk).await?,
        routine_definitions(pool, &plain).await?,
        "{name}"
    );
    Ok(())
}

async fn routine_definitions(
    pool: &Pool,
    schema: &str,
) -> Result<BTreeSet<String>, Box<dyn Error + 'static>> {
    strings(
        pool,
        "SELECT replace(pg_catalog.pg_get_functiondef(p.oid), $1 || '.', '') \
         FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
         WHERE n.nspname = $1 \
         UNION ALL \
         SELECT c.relname || ': ' || replace(pg_catalog.pg_get_viewdef(c.oid), $1 || '.', '') \
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1 AND c.relkind = 'v' \
         UNION ALL \
         SELECT replace(pg_catalog.pg_get_triggerdef(t.oid), $1 || '.', '') \
         FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1 AND NOT t.tgisinternal \
         UNION ALL \
         SELECT v.relname || ' depends on ' || k.conname \
         FROM pg_catalog.pg_depend d \
         JOIN pg_catalog.pg_rewrite r ON r.oid = d.objid \
         JOIN pg_catalog.pg_class v ON v.oid = r.ev_class \
         JOIN pg_catalog.pg_namespace n ON n.oid = v.relnamespace \
         JOIN pg_catalog.pg_constraint k ON k.oid = d.refobjid \
         WHERE d.classid = 'pg_catalog.pg_rewrite'::regclass \
           AND d.refclassid = 'pg_catalog.pg_constraint'::regclass AND n.nspname = $1",
        &[&schema],
    )
    .await
}

#[test]
#[ignore = "requires Docker daemon"]
fn real_migration_shapes_keep_earlier_indexes_pending() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        ("V1__objects.sql", KEEP_THREE),
        (
            "V2__shapes.sql",
            "COMMENT ON TABLE child IS 'child rows'; \
             COMMENT ON COLUMN child.parent_id IS 'parent'; \
             CREATE TABLE notes (id bigint PRIMARY KEY, body bigint NOT NULL); \
             CREATE INDEX notes_body ON notes (body);",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let kinds = pending_kinds(&pool, "keep_shapes", &dir).await?;
        assert!(kinds.contains(&DeferredKind::ForeignKey), "{kinds:?}");
        assert!(
            kinds
                .iter()
                .filter(|kind| **kind == DeferredKind::Index)
                .count()
                == 4,
            "{kinds:?}"
        );
        let present: bool = pool
            .get()
            .await?
            .query_one(
                "SELECT pg_catalog.to_regclass('keep_shapes.child_parent') IS NULL \
                 AND pg_catalog.to_regclass('keep_shapes.child_extra') IS NULL \
                 AND pg_catalog.to_regclass('keep_shapes.parent_extra') IS NULL \
                 AND pg_catalog.to_regclass('keep_shapes.notes') IS NOT NULL \
                 AND pg_catalog.to_regclass('keep_shapes.notes_pkey') IS NOT NULL \
                 AND pg_catalog.to_regclass('keep_shapes.notes_body') IS NULL",
                &[],
            )
            .await?
            .get(0);
        assert!(present);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn existing_constraint_comments_keep_unrelated_foreign_key_pending() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        (
            "V1__tables.sql",
            "CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child (id int PRIMARY KEY, parent_id int, CONSTRAINT child_unique UNIQUE (parent_id), CONSTRAINT child_check CHECK (id > 0));",
        ),
        (
            "V2__constraint.sql",
            "ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id); COMMENT ON CONSTRAINT child_pkey ON child IS 'primary key'; COMMENT ON CONSTRAINT child_unique ON child IS 'unique'; COMMENT ON CONSTRAINT child_check ON child IS 'check';",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let runner = migrator(&dir, "comment_primary_key");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let status = runner.deferred_status(&pool).await?;
        assert_eq!((status.pending, status.applied), (1, 0));
        assert!(status.entries.iter().all(|entry| entry.kind == DeferredKind::ForeignKey && entry.status == DeferredStatus::Pending));
        let client = pool.get().await?;
        let comments: i64 = client.query_one("SELECT count(*) FROM pg_catalog.pg_constraint WHERE conrelid = 'comment_primary_key.child'::regclass AND (conname, obj_description(oid, 'pg_constraint')) IN (('child_pkey', 'primary key'), ('child_unique', 'unique'), ('child_check', 'check'))", &[]).await?.get(0);
        assert_eq!(comments, 3);
        drop(client);
        runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        assert_eq!(runner.deferred_status(&pool).await?.pending, 0);
        assert!(runner.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn catalog_boundary_preserves_ordinary_role_search_path() -> TestResult {
    for version in ["11", "18"] {
        let node = postgres(version).start()?;
        let db_url = connection_string(&node)?;
        let (_temp, dir) = migrations(&[(
            "V1__boundary.sql",
            "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);",
        )])?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let admin = create_pool(&db_url, 1)?;
            let client = admin.get().await?;
            client.batch_execute("CREATE ROLE boundary_runner NOLOGIN; GRANT CREATE ON DATABASE postgres TO boundary_runner; CREATE SCHEMA boundary_lookup; GRANT USAGE ON SCHEMA boundary_lookup TO boundary_runner; CREATE TABLE boundary_lookup.pg_class (id integer)").await?;
            drop(client);
            let mut config: tokio_postgres::Config = db_url.parse()?;
            config.options("-c role=boundary_runner -c search_path=boundary_lookup,pg_catalog");
            let pool = pool_from_config(config, 2)?;
            let runner = migrator(&dir, "boundary_target");
            runner.up_deferred(&pool, &DeferPolicy::default()).await?;
            assert_eq!(runner.deferred_status(&pool).await?.pending, 1);
            runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
            assert!(runner.verify_deferred(&pool).await?.ok);
            let client = pool.get().await?;
            let path: String = client.query_one("SELECT pg_catalog.current_setting('search_path')", &[]).await?.get(0);
            assert_eq!(path, "boundary_lookup,pg_catalog");
            Ok::<(), Box<dyn Error>>(())
        })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_partitioned_target_is_rejected_before_any_build() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__indexes.sql",
        "CREATE TABLE t(a int); CREATE TABLE p(a int); CREATE INDEX t_idx ON t(a); CREATE INDEX p_idx ON p(a);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 2);
        let client = pool.get().await?;
        client
            .batch_execute("DROP TABLE bulk.p; CREATE TABLE bulk.p (a int) PARTITION BY RANGE (a)")
            .await?;
        drop(client);
        let error = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
            .await
            .expect_err("partitioned parent must be rejected before applying indexes");
        assert!(
            error.to_string().contains("not an ordinary table"),
            "{error}"
        );
        let after = deferred.deferred_status(&pool).await?;
        assert_eq!((after.pending, after.applied), (2, 0));
        let client = pool.get().await?;
        assert!(
            client
                .query_one("SELECT to_regclass('bulk.t_idx') IS NULL", &[])
                .await?
                .get::<_, bool>(0)
        );
        client.batch_execute("DROP TABLE bulk.p CASCADE").await?;
        drop(client);
        assert!(
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new().with_concurrently(true))
                .await
                .is_err()
        );
        let after_missing = deferred.deferred_status(&pool).await?;
        assert_eq!((after_missing.pending, after_missing.applied), (2, 0));
        let client = pool.get().await?;
        assert!(
            client
                .query_one("SELECT to_regclass('bulk.t_idx') IS NULL", &[])
                .await?
                .get::<_, bool>(0)
        );
        Ok(())
    })
}

fn unnamed_object_cases() -> [Case<'static>; 15] {
    [
        Case {
            name: "comment_inline",
            sql: "CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child (parent_id int REFERENCES parent (id), b int); CREATE INDEX ON child (b); COMMENT ON CONSTRAINT child_parent_id_fkey ON child IS 'fk note'; COMMENT ON INDEX child_b_idx IS 'idx note';",
            expect: Expect::Match {
                indexes: 1,
                foreign_keys: 1,
            },
        },
        Case {
            name: "comment_alter",
            sql: "CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child (parent_id int); ALTER TABLE child ADD FOREIGN KEY (parent_id) REFERENCES parent (id); COMMENT ON CONSTRAINT child_parent_id_fkey ON child IS 'fk note';",
            expect: Expect::Match {
                indexes: 0,
                foreign_keys: 1,
            },
        },
        Case {
            name: "partial_steal",
            sql: "CREATE TABLE t (a int, b int); CREATE INDEX ON t (a); CREATE INDEX ON t (a) WHERE a > 0;",
            expect: Expect::Match {
                indexes: 0,
                foreign_keys: 0,
            },
        },
        Case {
            name: "brin_steal",
            sql: "CREATE TABLE t (a int); CREATE INDEX ON t (a); CREATE INDEX ON t USING brin (a);",
            expect: Expect::Match {
                indexes: 0,
                foreign_keys: 0,
            },
        },
        Case {
            name: "two_then_partial",
            sql: "CREATE TABLE t (a int, b int); CREATE INDEX ON t (a); CREATE INDEX ON t (b); CREATE INDEX ON t (a) WHERE a > 0;",
            expect: Expect::Match {
                indexes: 0,
                foreign_keys: 0,
            },
        },
        Case {
            name: "named_partial",
            sql: "CREATE TABLE t (a int, b int); CREATE INDEX ON t (a); CREATE INDEX named_b ON t (b) WHERE b > 0;",
            expect: Expect::Match {
                indexes: 0,
                foreign_keys: 0,
            },
        },
        Case {
            name: "cross_table",
            sql: "CREATE TABLE t (a int, b int); CREATE TABLE u (a int); CREATE INDEX u_a_idx ON t (b); CREATE INDEX ON u (a);",
            expect: Expect::Match {
                indexes: 2,
                foreign_keys: 0,
            },
        },
        Case {
            name: "multi_column",
            sql: "CREATE TABLE t (a int, b int); CREATE INDEX ON t (a, b); CREATE INDEX ON t (a, b) WHERE a > 0;",
            expect: Expect::Match {
                indexes: 0,
                foreign_keys: 0,
            },
        },
        Case {
            name: "include_column",
            sql: "CREATE TABLE t (a int, b int, c int); CREATE INDEX ON t (a, b) INCLUDE (c); CREATE INDEX ON t (a, b, c);",
            expect: Expect::Match {
                indexes: 2,
                foreign_keys: 0,
            },
        },
        Case {
            name: "quoted_names",
            sql: "CREATE TABLE \"T\" (\"A\" int); CREATE INDEX ON \"T\" (\"A\"); CREATE INDEX ON \"T\" (\"A\") WHERE \"A\" > 0;",
            expect: Expect::Match {
                indexes: 0,
                foreign_keys: 0,
            },
        },
        Case {
            name: "two_foreign_keys",
            sql: "CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child (a int REFERENCES parent (id), b int REFERENCES parent (id));",
            expect: Expect::Match {
                indexes: 0,
                foreign_keys: 2,
            },
        },
        Case {
            name: "foreign_key_suffix",
            sql: "CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child (a int); ALTER TABLE child ADD FOREIGN KEY (a) REFERENCES parent (id); ALTER TABLE child ADD FOREIGN KEY (a) REFERENCES parent (id);",
            expect: Expect::Match {
                indexes: 0,
                foreign_keys: 1,
            },
        },
        Case {
            name: "primary_not_null_fk",
            sql: "CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child (id int PRIMARY KEY, parent_id int NOT NULL REFERENCES parent (id));",
            expect: Expect::Match {
                indexes: 0,
                foreign_keys: 1,
            },
        },
        Case {
            name: "explicit_index",
            sql: "CREATE TABLE t (a int, b int); CREATE INDEX ON t (a); CREATE INDEX t_a_idx ON t (b);",
            expect: Expect::SameError,
        },
        Case {
            name: "explicit_partial",
            sql: "CREATE TABLE t (a int); CREATE INDEX ON t (a); CREATE INDEX t_a_idx ON t (a) WHERE a > 0;",
            expect: Expect::SameError,
        },
    ]
}

#[test]
#[ignore = "requires Docker daemon"]
#[allow(clippy::print_stderr)]
fn unnamed_objects_match_plain_execution() -> TestResult {
    let long_table = "a".repeat(60);
    let unicode_table = "界".repeat(20);
    let long_sql = format!(
        "CREATE TABLE \"{long_table}\" (a int); CREATE INDEX ON \"{long_table}\" (a); CREATE INDEX ON \"{long_table}\" (a) WHERE a > 0;"
    );
    let unicode_sql = format!(
        "CREATE TABLE \"{unicode_table}\" (a int); CREATE INDEX ON \"{unicode_table}\" (a); CREATE INDEX ON \"{unicode_table}\" (a) WHERE a > 0;"
    );
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 4)?;
        let mut residue = Vec::new();
        for case in unnamed_object_cases() {
            residue.push((case.name, compare_case(&pool, case).await?));
        }
        residue.push((
            "long_ascii",
            compare_case(
                &pool,
                Case {
                    name: "long_ascii",
                    sql: &long_sql,
                    expect: Expect::Match {
                        indexes: 0,
                        foreign_keys: 0,
                    },
                },
            )
            .await?,
        ));
        residue.push((
            "unicode_boundary",
            compare_case(
                &pool,
                Case {
                    name: "unicode_boundary",
                    sql: &unicode_sql,
                    expect: Expect::Match {
                        indexes: 0,
                        foreign_keys: 0,
                    },
                },
            )
            .await?,
        ));
        eprintln!("case\tresult");
        for (name, result) in &residue {
            eprintln!("{name}\t{result}");
        }
        Ok(())
    })
}

enum Expect {
    Match { indexes: usize, foreign_keys: usize },
    SameError,
}

struct Case<'a> {
    name: &'a str,
    sql: &'a str,
    expect: Expect,
}

async fn compare_case(pool: &Pool, case: Case<'_>) -> Result<String, Box<dyn Error + 'static>> {
    let (_temp, dir) = migrations(&[("V1__objects.sql", case.sql)])?;
    let plain_schema = format!("{}_plain", case.name);
    let bulk_schema = format!("{}_bulk", case.name);
    let plain = migrator(&dir, &plain_schema).up(pool).await;
    let deferred_migrator = migrator(&dir, &bulk_schema);
    let deferred = deferred_migrator
        .up_deferred(pool, &DeferPolicy::default())
        .await;
    match case.expect {
        Expect::SameError => {
            let plain_state = sqlstate(plain.expect_err("plain execution must fail"));
            let deferred_state = sqlstate(deferred.expect_err("deferred execution must fail"));
            assert_eq!(plain_state, deferred_state, "{}", case.name);
            let state = plain_state.expect("postgresql sqlstate");
            Ok(state)
        }
        Expect::Match {
            indexes,
            foreign_keys,
        } => {
            plain?;
            deferred?;
            let status = deferred_migrator.deferred_status(pool).await?;
            let pending = |kind| {
                status
                    .entries
                    .iter()
                    .filter(|entry| entry.status == DeferredStatus::Pending && entry.kind == kind)
                    .count()
            };
            assert_eq!(pending(DeferredKind::Index), indexes, "{}", case.name);
            assert_eq!(
                pending(DeferredKind::ForeignKey),
                foreign_keys,
                "{}",
                case.name
            );
            deferred_migrator
                .apply_deferred(pool, &ApplyDeferredOptions::new())
                .await?;
            assert!(
                deferred_migrator.verify_deferred(pool).await?.ok,
                "{}",
                case.name
            );
            assert_eq!(
                deferred_migrator.deferred_status(pool).await?.pending,
                0,
                "{}",
                case.name
            );
            assert_eq!(
                index_definitions(pool, &bulk_schema).await?,
                index_definitions(pool, &plain_schema).await?,
                "{}",
                case.name
            );
            assert_eq!(
                constraint_definitions(pool, &bulk_schema).await?,
                constraint_definitions(pool, &plain_schema).await?,
                "{}",
                case.name
            );
            assert_eq!(
                comment_texts(pool, &bulk_schema).await?,
                comment_texts(pool, &plain_schema).await?,
                "{}",
                case.name
            );
            assert_eq!(
                history_rows(pool, &bulk_schema).await?,
                history_rows(pool, &plain_schema).await?,
                "{}",
                case.name
            );
            Ok("match".to_owned())
        }
    }
}

struct LaterIndexCase {
    name: &'static str,
    setup: &'static str,
    later: &'static str,
    expected_sqlstate: Option<&'static str>,
}

const LATER_INDEX_CASES: &[LaterIndexCase] = &[
    LaterIndexCase {
        name: "partial_index_callback",
        setup: "INSERT INTO t VALUES (1); \
                CREATE FUNCTION keep_row(int) RETURNS boolean IMMUTABLE LANGUAGE plpgsql AS \
                $$ BEGIN PERFORM '{schema}.t_idx'::regclass; RETURN $1 > 0; END $$;",
        later: "CREATE INDEX partial_idx ON t(a) WHERE keep_row(a);",
        expected_sqlstate: None,
    },
    LaterIndexCase {
        name: "brin_index_callback",
        setup: "INSERT INTO t VALUES (1); \
                CREATE FUNCTION index_value(int) RETURNS int IMMUTABLE LANGUAGE plpgsql AS \
                $$ BEGIN PERFORM '{schema}.t_idx'::regclass; RETURN $1; END $$;",
        later: "CREATE INDEX brin_idx ON t USING brin (index_value(a));",
        expected_sqlstate: None,
    },
    LaterIndexCase {
        name: "sql_body_implicit_regclass",
        setup: "",
        later: "CREATE FUNCTION index_size() RETURNS bigint LANGUAGE sql AS \
                $$ SELECT pg_catalog.pg_relation_size('{schema}.t_idx') $$;",
        expected_sqlstate: None,
    },
    LaterIndexCase {
        name: "function_parameter_type",
        setup: "",
        later: "CREATE FUNCTION input_type(t_idx.a%TYPE) RETURNS int LANGUAGE plpgsql AS \
                $$ BEGIN RETURN $1; END $$;",
        expected_sqlstate: None,
    },
    LaterIndexCase {
        name: "procedural_language_validator",
        setup: "CREATE FUNCTION validate_index(oid) RETURNS void LANGUAGE plpgsql AS \
                $$ BEGIN PERFORM 't_idx'::regclass; END $$; \
                CREATE PROCEDURAL LANGUAGE {schema}_lang HANDLER pg_catalog.plpgsql_call_handler \
                VALIDATOR validate_index;",
        later: "CREATE FUNCTION validated() RETURNS int LANGUAGE {schema}_lang AS \
                $$ BEGIN RETURN 1; END $$;",
        expected_sqlstate: None,
    },
    LaterIndexCase {
        name: "lock_index",
        setup: "",
        later: "LOCK TABLE t_idx IN ACCESS SHARE MODE;",
        expected_sqlstate: Some("42809"),
    },
    LaterIndexCase {
        name: "comment_on_view",
        setup: "",
        later: "COMMENT ON VIEW t_idx IS 'fixture';",
        expected_sqlstate: Some("42809"),
    },
];

#[test]
#[ignore = "requires Docker daemon"]
fn later_migration_index_dependencies_pg18() -> TestResult {
    later_migration_index_dependencies("18")
}

#[test]
#[ignore = "requires Docker daemon"]
fn later_migration_index_dependencies_pg19() -> TestResult {
    later_migration_index_dependencies("19")
}

fn later_migration_index_dependencies(tag: &str) -> TestResult {
    let container = format!("schemalane-deferred-classes-pg{tag}");
    let mut fixture = postgres(tag);
    fixture.container_name = Some(container.clone());
    let node = fixture.start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = create_pool(&db_url, 2)?;
        let mut failures = Vec::new();
        for case in LATER_INDEX_CASES {
            if let Err(error) = compare_later_index_case(&pool, case, &container).await {
                failures.push(format!("{}: {error}", case.name));
            }
        }
        assert!(
            failures.is_empty(),
            "PostgreSQL {tag} differences:\n{}",
            failures.join("\n")
        );
        Ok(())
    })
}

async fn compare_later_index_case(
    pool: &Pool,
    case: &LaterIndexCase,
    container: &str,
) -> TestResult {
    let mut dumps = Vec::new();
    for (mode, defer) in [("plain", false), ("bulk", true)] {
        let schema = format!("{}_{mode}", case.name);
        let first = format!(
            "CREATE TABLE t (a int); {} CREATE INDEX t_idx ON t(a);",
            case.setup.replace("{schema}", &schema)
        );
        let (_temp, dir) = migrations(&[("V1__setup.sql", &first)])?;
        let runner = migrator(&dir, &schema);
        let policy = DeferPolicy::default();
        if defer {
            runner.up_deferred(pool, &policy).await?;
            let pending = runner.deferred_status(pool).await?.pending;
            if pending != 1 {
                return Err(format!("expected one pending index after V1, found {pending}").into());
            }
        } else {
            runner.up(pool).await?;
        }
        // Add V2 after V1 commits so the test crosses a persisted deferral boundary.
        fs::write(
            dir.join("V2__later.sql"),
            case.later.replace("{schema}", &schema),
        )?;
        let later = if defer {
            runner.up_deferred(pool, &policy).await
        } else {
            runner.up(pool).await
        };
        if let Some(expected) = case.expected_sqlstate {
            let state = later.err().and_then(sqlstate);
            if state.as_deref() != Some(expected) {
                return Err(
                    format!("{mode} V2 expected SQLSTATE {expected}, got {state:?}").into(),
                );
            }
            continue;
        }
        if let Err(error) = later {
            return Err(format!("{mode} V2 failed: {}", later_index_error(&error)).into());
        }
        if defer
            && let Err(error) = runner
                .apply_deferred(pool, &ApplyDeferredOptions::new())
                .await
        {
            return Err(format!("{mode} replay failed: {}", later_index_error(&error)).into());
        }
        dumps.push(schema_dump(container, &schema)?);
    }
    match dumps.as_slice() {
        [plain, deferred] => same_dump(plain, deferred),
        _ => Ok(()),
    }
}

fn schema_dump(container: &str, schema: &str) -> Result<String, Box<dyn Error + 'static>> {
    let history = format!("{schema}.flyway_schema_history");
    let sidecar = format!("{schema}.flyway_schema_history_deferred");
    let output = std::process::Command::new("docker")
        .args([
            "exec",
            container,
            "pg_dump",
            "-U",
            "postgres",
            "-d",
            "postgres",
            "-n",
            schema,
            "--schema-only",
            "--no-owner",
            "--no-privileges",
            "--exclude-table",
            &history,
            "--exclude-table",
            &sidecar,
        ])
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "pg_dump {schema}: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(normalize_dump(&String::from_utf8(output.stdout)?, schema))
}

fn normalize_dump(dump: &str, schema: &str) -> String {
    dump.lines()
        .filter(|line| {
            let trimmed = line.trim_start();
            !trimmed.starts_with("\\restrict ") && !trimmed.starts_with("\\unrestrict ")
        })
        .map(|line| line.replace(schema, "SCHEMA"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn same_dump(plain: &str, deferred: &str) -> TestResult {
    if plain == deferred {
        return Ok(());
    }
    let mismatch = plain
        .lines()
        .zip(deferred.lines())
        .enumerate()
        .find(|(_, (left, right))| left != right);
    let detail = match mismatch {
        Some((index, (left, right))) => format!("line {}: {left} != {right}", index + 1),
        None => format!(
            "length {} != {}",
            plain.lines().count(),
            deferred.lines().count()
        ),
    };
    Err(format!("pg_dump differs: {detail}").into())
}

fn later_index_error(error: &SchemalaneError) -> String {
    if let SchemalaneError::MigrationExecution { source, .. } = error
        && let Some(db) = source.as_db_error()
    {
        return format!("{} ({})", db.message(), db.code().code());
    }
    error.to_string()
}

fn sqlstate(error: SchemalaneError) -> Option<String> {
    match error {
        SchemalaneError::MigrationExecution { source, .. } => {
            source.code().map(|code| code.code().to_owned())
        }
        _ => None,
    }
}

async fn comment_texts(
    pool: &Pool,
    schema: &str,
) -> Result<BTreeSet<String>, Box<dyn Error + 'static>> {
    strings(
        pool,
        "SELECT 'index ' || c.relname || ' ' || d.description \
         FROM pg_catalog.pg_description d \
         JOIN pg_catalog.pg_class c ON c.oid = d.objoid \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE d.classoid = 'pg_catalog.pg_class'::regclass AND n.nspname = $1 \
         AND c.relname NOT LIKE 'flyway_schema_history%' \
         UNION ALL \
         SELECT 'constraint ' || c.relname || ' ' || k.conname || ' ' || d.description \
         FROM pg_catalog.pg_description d \
         JOIN pg_catalog.pg_constraint k ON k.oid = d.objoid \
         JOIN pg_catalog.pg_class c ON c.oid = k.conrelid \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE d.classoid = 'pg_catalog.pg_constraint'::regclass AND n.nspname = $1 \
         AND c.relname NOT LIKE 'flyway_schema_history%'",
        &[&schema],
    )
    .await
}

#[test]
#[ignore = "requires Docker daemon"]
fn existing_and_pending_constraint_comments_match_plain_finalization() -> TestResult {
    let node = postgres("11-alpine").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[
        (
            "V1__tables.sql",
            "CREATE TABLE parent (id int PRIMARY KEY); CREATE TABLE child (id int PRIMARY KEY, parent_id int, CONSTRAINT child_unique UNIQUE (parent_id), CONSTRAINT child_check CHECK (id > 0));",
        ),
        (
            "V2__comments.sql",
            "ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent(id); COMMENT ON CONSTRAINT child_pkey ON child IS 'primary key'; COMMENT ON CONSTRAINT child_unique ON child IS 'unique'; COMMENT ON CONSTRAINT child_check ON child IS 'check'; COMMENT ON CONSTRAINT child_parent_fk ON child IS 'foreign key';",
        ),
    ])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        migrator(&dir, "comment_plain_constraints").up(&pool).await?;
        let runner = migrator(&dir, "comment_deferred_constraints");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        let status = runner.deferred_status(&pool).await?;
        assert_eq!((status.pending, status.applied), (2, 0));
        assert!(status.entries.iter().any(|entry| entry.kind == DeferredKind::ForeignKeyComment && entry.status == DeferredStatus::Pending));
        runner.apply_deferred(&pool, &ApplyDeferredOptions::new()).await?;
        assert!(runner.verify_deferred(&pool).await?.ok);
        let query = "SELECT conname || ':' || coalesce(pg_catalog.obj_description(oid, 'pg_constraint'), '') FROM pg_catalog.pg_constraint WHERE conrelid = pg_catalog.to_regclass(format('%I.child', $1::text))";
        assert_eq!(strings(&pool, query, &[&"comment_plain_constraints"]).await?, strings(&pool, query, &[&"comment_deferred_constraints"]).await?);
        assert_eq!(constraint_definitions(&pool, "comment_plain_constraints").await?, constraint_definitions(&pool, "comment_deferred_constraints").await?);
        assert_eq!(history_rows(&pool, "comment_plain_constraints").await?, history_rows(&pool, "comment_deferred_constraints").await?);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_primary_and_unique_constraints_match_plain_catalog_order() -> TestResult {
    for tag in ["14", "19"] {
        deferred_keys_match_plain_catalog(tag)?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_foreign_key_builds_the_key_it_references_first() -> TestResult {
    for tag in ["14", "19"] {
        let node = postgres(tag).start()?;
        let db_url = connection_string(&node)?;
        let sql = "\
CREATE TABLE ledger (id bigint NOT NULL, code bigint NOT NULL, \
  CONSTRAINT ledger_pk PRIMARY KEY (id), UNIQUE (code));\
CREATE TABLE note (id bigint PRIMARY KEY, ledger_id bigint NOT NULL \
  REFERENCES ledger (id));\
ALTER TABLE note ADD UNIQUE (ledger_id);";
        let (_temp, dir) = migrations(&[("V1__ledger.sql", sql)])?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 4)?;
            let policy = DeferPolicy::default()
                .with_primary_keys(true)
                .with_unique_constraints(true);
            migrator(&dir, "plain").up(&pool).await?;
            let deferred = migrator(&dir, "bulk");
            deferred.up_deferred(&pool, &policy).await?;
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await?;
            assert!(deferred.verify_deferred(&pool).await?.ok);
            assert_eq!(
                history_rows(&pool, "bulk").await?,
                history_rows(&pool, "plain").await?
            );
            assert_eq!(
                constraint_definitions(&pool, "bulk").await?,
                constraint_definitions(&pool, "plain").await?
            );
            assert_eq!(
                ordered_names(&pool, &constraint_order_sql("bulk")).await?,
                ordered_names(&pool, &constraint_order_sql("plain")).await?
            );
            assert_eq!(
                index_definitions(&pool, "bulk").await?,
                index_definitions(&pool, "plain").await?
            );
            Ok::<(), Box<dyn Error + 'static>>(())
        })?;
    }
    Ok(())
}

fn key_policy() -> DeferPolicy {
    DeferPolicy::default()
        .with_primary_keys(true)
        .with_unique_constraints(true)
}

async fn key_constraint_names(
    pool: &Pool,
    schema: &str,
) -> Result<BTreeSet<String>, Box<dyn Error + 'static>> {
    strings(
        pool,
        "SELECT k.conname::text FROM pg_constraint k \
         JOIN pg_class r ON r.oid = k.conrelid \
         JOIN pg_namespace n ON n.oid = r.relnamespace \
         WHERE n.nspname = $1 AND r.relname NOT LIKE 'flyway_schema_history%' \
         AND k.contype IN ('p', 'u')",
        &[&schema],
    )
    .await
}

#[test]
#[ignore = "requires Docker daemon"]
fn coalesced_keys_keep_native_constraint_and_index_definitions() -> TestResult {
    let sql = "\
CREATE TABLE create_keys (id int CONSTRAINT create_pk PRIMARY KEY, CONSTRAINT create_uq UNIQUE (id));\
CREATE TABLE alter_keys (id int);\
ALTER TABLE alter_keys ADD CONSTRAINT alter_pk PRIMARY KEY (id), ADD CONSTRAINT alter_uq UNIQUE (id);";
    for tag in ["14", "19"] {
        let node = postgres(tag).start()?;
        let db_url = connection_string(&node)?;
        let (_temp, dir) = migrations(&[("V1__keys.sql", sql)])?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 4)?;
            let plain = migrator(&dir, "plain");
            plain.up(&pool).await?;
            let deferred = migrator(&dir, "bulk");
            deferred.up_deferred(&pool, &key_policy()).await?;
            assert_eq!(deferred.deferred_status(&pool).await?.pending, 0, "{tag}");
            assert_eq!(
                key_constraint_names(&pool, "plain").await?,
                // CREATE TABLE merges the equivalent UNIQUE into the primary key, while
                // ALTER TABLE keeps both. Deferral keeps the statements inline either way.
                BTreeSet::from([
                    "alter_pk".to_owned(),
                    "alter_uq".to_owned(),
                    "create_pk".to_owned()
                ]),
                "{tag}"
            );
            assert_eq!(
                constraint_definitions(&pool, "bulk").await?,
                constraint_definitions(&pool, "plain").await?
            );
            assert_eq!(
                index_definitions(&pool, "bulk").await?,
                index_definitions(&pool, "plain").await?
            );
            let committed_history = history_rows(&pool, "plain").await?;
            assert_eq!(history_rows(&pool, "bulk").await?, committed_history);

            for (sql, expected) in [
                (
                    "COMMENT ON CONSTRAINT create_uq ON create_keys IS 'discarded key';",
                    tokio_postgres::error::SqlState::UNDEFINED_OBJECT,
                ),
                (
                    "CREATE TABLE copied_keys (LIKE create_keys INCLUDING INDEXES, \
                     local_id int, CONSTRAINT copied_pk PRIMARY KEY (local_id));",
                    tokio_postgres::error::SqlState::INVALID_TABLE_DEFINITION,
                ),
            ] {
                fs::write(dir.join("V2__invalid_keys.sql"), sql)?;
                let native_error = plain
                    .up(&pool)
                    .await
                    .expect_err("native PostgreSQL rejects the migration");
                let deferred_error = deferred
                    .up_deferred(&pool, &key_policy())
                    .await
                    .expect_err("deferral must reject the same migration");
                for error in [native_error, deferred_error] {
                    let SchemalaneError::MigrationExecution { script, source } = error else {
                        panic!("{tag}: expected migration execution error, got {error}");
                    };
                    assert_eq!(script, "V2__invalid_keys.sql", "{tag}");
                    assert_eq!(source.code(), Some(&expected), "{tag}: {source:?}");
                }
            }
            assert_eq!(deferred.deferred_status(&pool).await?.pending, 0, "{tag}");
            for schema in ["plain", "bulk"] {
                assert_eq!(history_rows(&pool, schema).await?, committed_history);
            }
            assert!(
                strings(
                    &pool,
                    "SELECT relname::text FROM pg_class WHERE relname = 'copied_keys'",
                    &[],
                )
                .await?
                .is_empty(),
                "{tag}: a rejected CREATE TABLE must not commit"
            );
            Ok::<(), Box<dyn Error + 'static>>(())
        })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn alters_defer_keys_on_columns_defined_in_the_same_statement() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let runtime = tokio::runtime::Runtime::new()?;
    for (sql, plain, bulk) in [
        (
            "CREATE TABLE parent (base int);
             ALTER TABLE parent ADD COLUMN id int CONSTRAINT parent_pk PRIMARY KEY;",
            "plain_pk",
            "bulk_pk",
        ),
        (
            "CREATE TABLE child (base int);
             ALTER TABLE child ADD COLUMN id int, ADD CONSTRAINT child_key UNIQUE (base, id);",
            "plain_unique",
            "bulk_unique",
        ),
    ] {
        let (_temp, dir) = migrations(&[("V1__keys.sql", sql)])?;
        runtime.block_on(async {
            let pool = create_pool(&db_url, 4)?;
            migrator(&dir, plain).up(&pool).await?;
            let deferred = migrator(&dir, bulk);
            deferred.up_deferred(&pool, &key_policy()).await?;
            assert_eq!(deferred.deferred_status(&pool).await?.pending, 1, "{sql}");
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await?;
            assert_eq!(
                constraint_definitions(&pool, bulk).await?,
                constraint_definitions(&pool, plain).await?,
                "{sql}"
            );
            Ok::<(), Box<dyn Error>>(())
        })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn pending_key_preserves_a_later_not_null_constraint_name() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__names.sql",
        "CREATE TABLE parent (id int CONSTRAINT u_id_not_null UNIQUE);
         CREATE TABLE u (id int NOT NULL);
         ALTER TABLE u DROP CONSTRAINT u_id_not_null1;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = create_pool(&db_url, 4)?;
        migrator(&dir, "plain").up(&pool).await?;
        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &key_policy()).await?;
        assert_eq!(
            constraint_definitions(&pool, "bulk").await?,
            constraint_definitions(&pool, "plain").await?
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferral_preserves_native_rejection_of_incompatible_key_attributes() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let runtime = tokio::runtime::Runtime::new()?;
    for sql in [
        "CREATE TABLE t (id int CHECK (id > 0) UNIQUE NOT ENFORCED);",
        "CREATE TABLE t (base int);
         ALTER TABLE t ADD COLUMN id int NOT NULL NO INHERIT PRIMARY KEY;",
        "CREATE TABLE t (base int);
         ALTER TABLE t ADD COLUMN id int CONSTRAINT t_id_not_null PRIMARY KEY;",
        "CREATE TABLE t (base int);
         ALTER TABLE t ADD COLUMN a int PRIMARY KEY, ADD COLUMN b int PRIMARY KEY;",
    ] {
        let (_temp, dir) = migrations(&[("V1__invalid_key.sql", sql)])?;
        runtime.block_on(async {
            let pool = create_pool(&db_url, 4)?;
            let native = migrator(&dir, "plain")
                .up(&pool)
                .await
                .expect_err("PostgreSQL rejects the incompatible key attributes");
            let deferred = migrator(&dir, "bulk")
                .up_deferred(&pool, &key_policy())
                .await
                .expect_err("deferral must preserve PostgreSQL key errors");
            let SchemalaneError::MigrationExecution { source: native, .. } = native else {
                panic!("expected native migration execution failure");
            };
            let SchemalaneError::MigrationExecution {
                source: deferred, ..
            } = deferred
            else {
                panic!("expected deferred migration execution failure");
            };
            assert_eq!(deferred.code(), native.code(), "{sql}");
            Ok::<(), Box<dyn Error>>(())
        })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn new_key_columns_use_resolved_postgresql_type_identity() -> TestResult {
    let sql = r#"
CREATE DOMAIN "UUID" AS pg_catalog.uuid;
CREATE TABLE quoted_key (id "UUID" CONSTRAINT quoted_pk PRIMARY KEY);
CREATE TABLE quoted_include (
    id pg_catalog.uuid,
    payload "UUID",
    CONSTRAINT include_uq UNIQUE (id) INCLUDE (payload)
);
CREATE TABLE path_key (id uuid CONSTRAINT path_pk PRIMARY KEY);
CREATE TABLE eligible (
    id pg_catalog.uuid CONSTRAINT eligible_pk PRIMARY KEY,
    seq serial CONSTRAINT eligible_seq_uq UNIQUE
);
"#;
    for tag in ["14", "19"] {
        let node = postgres(tag).start()?;
        let db_url = connection_string(&node)?;
        let (_temp, dir) = migrations(&[("V1__types.sql", sql)])?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let admin = create_pool(&db_url, 1)?;
            admin
                .get()
                .await?
                .batch_execute(
                    "CREATE SCHEMA key_types; CREATE DOMAIN key_types.uuid AS pg_catalog.uuid;",
                )
                .await?;
            let mut config: tokio_postgres::Config = db_url.parse()?;
            config.options("-c search_path=key_types,pg_catalog");
            let pool = pool_from_config(config, 4)?;
            migrator(&dir, "plain").up(&pool).await?;
            let deferred = migrator(&dir, "bulk");
            deferred.up_deferred(&pool, &key_policy()).await?;
            let status = deferred.deferred_status(&pool).await?;
            assert_eq!(status.pending, 2, "{tag}");
            assert!(
                status.entries.iter().all(|entry| {
                    entry.status == DeferredStatus::Pending && entry.relation_name == "eligible"
                }),
                "{tag}: {:?}",
                status.entries
            );
            let checked_types = strings(
                &pool,
                "SELECT c.relname::text FROM pg_attribute a \
                 JOIN pg_class c ON c.oid = a.attrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = 'bulk' AND (\
                   (c.relname = 'quoted_key' AND a.attname = 'id' \
                    AND a.atttypid = pg_catalog.to_regtype('bulk.\"UUID\"')) OR \
                   (c.relname = 'quoted_include' AND a.attname = 'payload' \
                    AND a.atttypid = pg_catalog.to_regtype('bulk.\"UUID\"')) OR \
                   (c.relname = 'path_key' AND a.attname = 'id' \
                    AND a.atttypid = pg_catalog.to_regtype('key_types.uuid')))",
                &[],
            )
            .await?;
            assert_eq!(
                checked_types,
                BTreeSet::from([
                    "path_key".to_owned(),
                    "quoted_include".to_owned(),
                    "quoted_key".to_owned()
                ]),
                "{tag}"
            );
            assert_eq!(
                key_constraint_names(&pool, "bulk").await?,
                BTreeSet::from([
                    "include_uq".to_owned(),
                    "path_pk".to_owned(),
                    "quoted_pk".to_owned()
                ]),
                "{tag}"
            );
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await?;
            assert!(deferred.verify_deferred(&pool).await?.ok, "{tag}");
            assert_eq!(
                constraint_definitions(&pool, "bulk").await?,
                constraint_definitions(&pool, "plain").await?
            );
            assert_eq!(
                index_definitions(&pool, "bulk").await?,
                index_definitions(&pool, "plain").await?
            );
            assert_eq!(
                history_rows(&pool, "bulk").await?,
                history_rows(&pool, "plain").await?
            );
            Ok::<(), Box<dyn Error + 'static>>(())
        })?;
    }
    Ok(())
}

/// Two primary keys in one statement fail in plain PostgreSQL. The deferred run
/// must fail the same way, inside its migration, with nothing recorded.
#[test]
#[ignore = "requires Docker daemon"]
fn second_primary_key_in_one_statement_is_rejected_up_front() -> TestResult {
    let statements = [
        "CREATE TABLE t (a int PRIMARY KEY, b int PRIMARY KEY);",
        "CREATE TABLE t (a int PRIMARY KEY, b int, PRIMARY KEY (b));",
        "CREATE TABLE t (a int, b int, PRIMARY KEY (a), PRIMARY KEY (b));",
        "CREATE TABLE t (a int PRIMARY KEY, b int); ALTER TABLE t ADD PRIMARY KEY (b);",
        "CREATE TABLE t (a int, b int); ALTER TABLE t ADD PRIMARY KEY (a), ADD PRIMARY KEY (b);",
        "CREATE TABLE t (a int, b int); ALTER TABLE t ADD COLUMN c int PRIMARY KEY, ADD PRIMARY KEY (b);",
    ];
    for tag in ["14", "19"] {
        let node = postgres(tag).start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 4)?;
            for sql in statements {
                let (_temp, dir) = migrations(&[("V1__keys.sql", sql)])?;
                let plain = migrator(&dir, "plain")
                    .up(&pool)
                    .await
                    .expect_err("plain PostgreSQL rejects two primary keys");
                let deferred = migrator(&dir, "bulk");
                let error = deferred
                    .up_deferred(&pool, &key_policy())
                    .await
                    .expect_err("the deferred run must reject two primary keys too");
                for failure in [&plain, &error] {
                    let SchemalaneError::MigrationExecution { source, .. } = failure else {
                        panic!("{tag} {sql}: expected an execution error, got {failure}");
                    };
                    let message = source
                        .as_db_error()
                        .map(tokio_postgres::error::DbError::message);
                    assert!(
                        message.is_some_and(|message| message.contains("multiple primary keys")),
                        "{tag} {sql}: {source:?}"
                    );
                }
                assert_eq!(
                    deferred.deferred_status(&pool).await?.pending,
                    0,
                    "{tag} {sql}"
                );
                assert_eq!(
                    constraint_definitions(&pool, "bulk").await?,
                    constraint_definitions(&pool, "plain").await?,
                    "{tag} {sql}"
                );
                assert!(
                    strings(
                        &pool,
                        "SELECT relname::text FROM pg_class WHERE relname = 't' \
                         AND relnamespace = pg_catalog.to_regnamespace('bulk')",
                        &[],
                    )
                    .await?
                    .is_empty(),
                    "{tag} {sql}: the table of a rejected migration must not commit"
                );
                pool.get()
                    .await?
                    .batch_execute(
                        "DROP SCHEMA IF EXISTS plain CASCADE; DROP SCHEMA IF EXISTS bulk CASCADE",
                    )
                    .await?;
            }
            Ok::<(), Box<dyn Error + 'static>>(())
        })?;
    }
    Ok(())
}

/// A foreign key written before the key it needs, in one statement, must still
/// be applied after that key when an unrelated statement flushes it.
#[test]
#[ignore = "requires Docker daemon"]
fn foreign_key_recorded_before_its_key_is_applied_after_it() -> TestResult {
    let tables = [
        "CREATE TABLE t (manager_id int REFERENCES t (id), id int PRIMARY KEY);",
        "CREATE TABLE t (id int REFERENCES t (id) PRIMARY KEY, other int);",
        "CREATE TABLE t (manager_id int, id int, FOREIGN KEY (manager_id) REFERENCES t (id), PRIMARY KEY (id));",
        "CREATE TABLE t (manager_id int, id int UNIQUE); ALTER TABLE t ADD FOREIGN KEY (manager_id) REFERENCES t (id), ADD UNIQUE (manager_id);",
    ];
    for tag in ["14", "19"] {
        let node = postgres(tag).start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 4)?;
            for sql in tables {
                let sql = format!(
                    "{sql} CREATE TABLE u (id int); CREATE INDEX u_idx ON u (id); DROP INDEX u_idx;"
                );
                let (_temp, dir) = migrations(&[("V1__tree.sql", sql.as_str())])?;
                migrator(&dir, "plain").up(&pool).await?;
                let deferred = migrator(&dir, "bulk");
                deferred
                    .up_deferred(&pool, &key_policy())
                    .await
                    .unwrap_or_else(|error| panic!("{tag} {sql}: {error}"));
                deferred
                    .apply_deferred(&pool, &ApplyDeferredOptions::new())
                    .await?;
                assert!(deferred.verify_deferred(&pool).await?.ok, "{tag} {sql}");
                assert_eq!(
                    constraint_definitions(&pool, "bulk").await?,
                    constraint_definitions(&pool, "plain").await?,
                    "{tag} {sql}"
                );
                assert_eq!(
                    ordered_names(&pool, &constraint_order_sql("bulk")).await?,
                    ordered_names(&pool, &constraint_order_sql("plain")).await?,
                    "{tag} {sql}"
                );
                pool.get()
                    .await?
                    .batch_execute("DROP SCHEMA plain CASCADE; DROP SCHEMA bulk CASCADE")
                    .await?;
            }
            Ok::<(), Box<dyn Error + 'static>>(())
        })?;
    }
    Ok(())
}

/// Parallel apply groups builds by table. Keys are builds too and replay through
/// their own path, so a pool that allows parallelism builds them like one worker.
#[test]
#[ignore = "requires Docker daemon"]
fn parallel_apply_builds_keys_and_indexes() -> TestResult {
    let sql = "\
CREATE TABLE a (id int PRIMARY KEY, code int UNIQUE, note int);\
CREATE TABLE b (id int PRIMARY KEY, code int, note int);\
CREATE TABLE c (id int, note int);\
CREATE INDEX a_note_idx ON a (note);\
CREATE INDEX c_note_idx ON c (note);\
CREATE INDEX b_note_idx ON b (note);";
    for tag in ["14", "19"] {
        let node = postgres(tag).start()?;
        let db_url = connection_string(&node)?;
        let (_temp, dir) = migrations(&[("V1__keys.sql", sql)])?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 6)?;
            migrator(&dir, "plain").up(&pool).await?;
            let deferred = migrator(&dir, "bulk");
            deferred.up_deferred(&pool, &key_policy()).await?;
            assert_eq!(deferred.deferred_status(&pool).await?.pending, 6, "{tag}");
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new().with_parallelism(3))
                .await
                .unwrap_or_else(|error| panic!("{tag}: {error}"));
            assert_eq!(deferred.deferred_status(&pool).await?.pending, 0, "{tag}");
            assert!(deferred.verify_deferred(&pool).await?.ok, "{tag}");
            assert_eq!(
                constraint_definitions(&pool, "bulk").await?,
                constraint_definitions(&pool, "plain").await?,
                "{tag}"
            );
            assert_eq!(
                index_definitions(&pool, "bulk").await?,
                index_definitions(&pool, "plain").await?,
                "{tag}"
            );
            Ok::<(), Box<dyn Error + 'static>>(())
        })?;
    }
    Ok(())
}

fn deferred_keys_match_plain_catalog(tag: &str) -> TestResult {
    let node = postgres(tag).start()?;
    let db_url = connection_string(&node)?;
    let sql = "\
CREATE TABLE ledger (\
  id bigint NOT NULL,\
  code bigint NOT NULL,\
  CONSTRAINT ledger_pk PRIMARY KEY (id),\
  CONSTRAINT ledger_code_uq UNIQUE (code)\
);\
CREATE INDEX ledger_code_idx ON ledger (code);\
CREATE TABLE note (\
  id bigint NOT NULL,\
  ledger_id bigint NOT NULL,\
  CONSTRAINT note_pk PRIMARY KEY (id)\
);";
    let (_temp, dir) = migrations(&[("V1__ledger.sql", sql)])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 4)?;
        let policy = DeferPolicy::default()
            .with_primary_keys(true)
            .with_unique_constraints(true)
            .with_unique_indexes(true);
        migrator(&dir, "plain").up(&pool).await?;
        let stock = migrator(&dir, "stock");
        stock.up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(
            history_rows(&pool, "stock").await?,
            history_rows(&pool, "plain").await?
        );
        let stock_keys = strings(
            &pool,
            "SELECT k.conname::text FROM pg_constraint k \
             JOIN pg_class r ON r.oid = k.conrelid \
             JOIN pg_namespace n ON n.oid = r.relnamespace \
             WHERE n.nspname = 'stock' AND k.contype IN ('p', 'u')",
            &[],
        )
        .await?;
        assert!(stock_keys.contains("ledger_pk"), "{stock_keys:?}");

        let deferred = migrator(&dir, "bulk");
        deferred.up_deferred(&pool, &policy).await?;
        assert_eq!(
            history_rows(&pool, "bulk").await?,
            history_rows(&pool, "plain").await?
        );
        let pending = deferred.deferred_status(&pool).await?;
        assert!(pending.pending >= 4, "{pending:?}");
        let early = strings(
            &pool,
            "SELECT k.conname::text FROM pg_constraint k \
             JOIN pg_class r ON r.oid = k.conrelid \
             JOIN pg_namespace n ON n.oid = r.relnamespace \
             WHERE n.nspname = 'bulk' AND r.relname IN ('ledger', 'note') \
             AND k.contype IN ('p', 'u', 'f')",
            &[],
        )
        .await?;
        assert!(early.is_empty(), "keys exist before apply: {early:?}");

        let client = pool.get().await?;
        client
            .batch_execute("INSERT INTO bulk.ledger (id, code) VALUES (1, 10), (1, 11)")
            .await?;
        drop(client);
        let error = deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await
            .expect_err("duplicate primary key");
        match &error {
            SchemalaneError::MigrationExecution { script, source } => {
                assert!(script.contains("duplicate"), "{script}");
                assert!(script.contains("ledger"), "{script}");
                assert_eq!(
                    source.code().map(tokio_postgres::error::SqlState::code),
                    Some("23505"),
                    "{source}"
                );
            }
            other => panic!("expected execution error, got {other}"),
        }
        assert!(
            deferred
                .deferred_status(&pool)
                .await?
                .entries
                .iter()
                .any(|entry| {
                    entry.kind == DeferredKind::PrimaryKey
                        && entry.status == DeferredStatus::Pending
                })
        );
        let client = pool.get().await?;
        client
            .batch_execute("DELETE FROM bulk.ledger WHERE code = 11")
            .await?;
        drop(client);
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        let bulk_indexes = ordered_names(&pool, &index_order_sql("bulk")).await?;
        let plain_indexes = ordered_names(&pool, &index_order_sql("plain")).await?;
        assert_eq!(bulk_indexes, plain_indexes, "index oid order");
        let bulk_constraints = ordered_names(&pool, &constraint_order_sql("bulk")).await?;
        let plain_constraints = ordered_names(&pool, &constraint_order_sql("plain")).await?;
        assert_eq!(bulk_constraints, plain_constraints, "constraint oid order");
        assert_eq!(
            index_definitions(&pool, "bulk").await?,
            index_definitions(&pool, "plain").await?
        );
        assert_eq!(
            constraint_definitions(&pool, "bulk").await?,
            constraint_definitions(&pool, "plain").await?
        );

        let resume = migrator(&dir, "resume");
        resume.up_deferred(&pool, &policy).await?;
        let client = pool.get().await?;
        client
            .batch_execute(
                "CREATE UNIQUE INDEX ledger_pk ON resume.ledger (id); \
                 UPDATE resume.flyway_schema_history_deferred \
                 SET index_started = TRUE, \
                     resolved_name = 'ledger_pk', \
                     index_oid = (SELECT c.oid FROM pg_class c \
                       JOIN pg_namespace n ON n.oid = c.relnamespace \
                       WHERE n.nspname = 'resume' AND c.relname = 'ledger_pk') \
                 WHERE kind = 'PRIMARY_KEY' AND relation_name = 'ledger'",
            )
            .await?;
        drop(client);
        resume
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        let indexes = ordered_names(&pool, &index_order_sql("resume")).await?;
        assert_eq!(
            indexes.iter().filter(|name| *name == "ledger_pk").count(),
            1,
            "{indexes:?}"
        );
        assert_eq!(indexes, plain_indexes, "resumed catalog order");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_key_retries_after_its_invalid_index_is_dropped() -> TestResult {
    let node = postgres("19").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__t.sql",
        "CREATE TABLE t (id int NOT NULL, CONSTRAINT t_pk PRIMARY KEY (id));",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 4)?;
        let migrator = migrator(&dir, "app");
        migrator.up_deferred(&pool, &key_policy()).await?;
        let client = pool.get().await?;
        client
            .batch_execute("INSERT INTO app.t VALUES (1), (1)")
            .await?;
        client
            .batch_execute("CREATE UNIQUE INDEX CONCURRENTLY t_pk ON app.t (id)")
            .await
            .expect_err("duplicates leave an invalid index");
        client
            .batch_execute(
                "UPDATE app.flyway_schema_history_deferred \
                 SET index_started = TRUE, resolved_name = 't_pk', \
                     index_oid = 'app.t_pk'::regclass \
                 WHERE kind = 'PRIMARY_KEY'",
            )
            .await?;
        migrator
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await
            .expect_err("rebuild still finds duplicates");
        client
            .batch_execute("DELETE FROM app.t WHERE ctid = (SELECT max(ctid) FROM app.t)")
            .await?;
        migrator
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        assert!(migrator.verify_deferred(&pool).await?.ok);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_key_recovery_refuses_the_recorded_index_on_a_renamed_table() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__t.sql",
        "CREATE TABLE t (id int CONSTRAINT t_pk PRIMARY KEY);",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let pool = create_pool(&db_url, 4)?;
        let runner = migrator(&dir, "app");
        runner.up_deferred(&pool, &key_policy()).await?;
        let client = pool.get().await?;
        client
            .batch_execute(
                "CREATE UNIQUE INDEX t_pk ON app.t (id);
                 UPDATE app.flyway_schema_history_deferred
                 SET index_started = TRUE, resolved_name = 't_pk',
                     index_oid = 'app.t_pk'::regclass WHERE kind = 'PRIMARY_KEY';
                 ALTER TABLE app.t RENAME TO old_t;
                 ALTER INDEX app.t_pk RENAME TO old_t_pk;
                 CREATE TABLE app.t (id int);",
            )
            .await?;
        let error = runner
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await
            .expect_err("retry must preserve ownership of the recorded build");
        assert!(
            error
                .to_string()
                .contains("belongs to a different relation")
        );
        assert_eq!(runner.deferred_status(&pool).await?.pending, 1);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn deferred_key_name_matches_postgresql_when_include_repeats_a_column() -> TestResult {
    let node = postgres("19").start()?;
    let db_url = connection_string(&node)?;
    let (_temp, dir) = migrations(&[(
        "V1__t.sql",
        "CREATE TABLE t (a int, UNIQUE (a) INCLUDE (a));\
         ALTER TABLE t DROP CONSTRAINT t_a_a1_key;",
    )])?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 4)?;
        migrator(&dir, "app")
            .up_deferred(&pool, &key_policy())
            .await?;
        Ok(())
    })
}

fn index_order_sql(schema: &str) -> String {
    format!(
        "SELECT ic.relname::text FROM pg_index i \
         JOIN pg_class ic ON ic.oid = i.indexrelid \
         JOIN pg_class r ON r.oid = i.indrelid \
         JOIN pg_namespace n ON n.oid = r.relnamespace \
         WHERE n.nspname = '{schema}' AND r.relname NOT LIKE 'flyway_schema_history%' \
         ORDER BY i.indexrelid"
    )
}

fn constraint_order_sql(schema: &str) -> String {
    format!(
        "SELECT r.relname || ' ' || k.conname || ' ' || k.contype::text \
         FROM pg_constraint k \
         JOIN pg_class r ON r.oid = k.conrelid \
         JOIN pg_namespace n ON n.oid = r.relnamespace \
         WHERE n.nspname = '{schema}' AND r.relname NOT LIKE 'flyway_schema_history%' \
         AND k.contype IN ('p', 'u', 'f') \
         ORDER BY k.oid"
    )
}

async fn ordered_names(pool: &Pool, sql: &str) -> Result<Vec<String>, Box<dyn Error + 'static>> {
    let client = pool.get().await?;
    Ok(client
        .query(sql, &[])
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect())
}
