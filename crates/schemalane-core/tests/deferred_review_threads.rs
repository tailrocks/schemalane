//! One PostgreSQL comparison for each open review thread on deferred names.
//! Plain `up` and `up_deferred` plus `apply_deferred` must agree, or both must
//! fail the same way. An event trigger installed after deferral must reject a
//! later function.

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    ApplyDeferredOptions, DeferPolicy, DeferredStatus, SchemalaneConfig, SchemalaneError,
    SchemalaneMigrator,
};
use std::collections::BTreeSet;
use std::error::Error;
use std::fmt::Write as _;
use std::fs;
use std::path::Path;
use tempfile::TempDir;
use testcontainers::{ImageExt, runners::SyncRunner};
use tokio_postgres::NoTls;

mod support;
use support::postgres;

type TestResult = Result<(), Box<dyn Error + 'static>>;

#[test]
#[ignore = "requires Docker daemon"]
fn comment_on_generated_index_and_foreign_key_matches_plain() -> TestResult {
    same_catalog(
        "comment_generated",
        "CREATE TABLE parent(id int PRIMARY KEY); \
         CREATE TABLE child(a int REFERENCES parent(id)); \
         COMMENT ON CONSTRAINT child_a_fkey ON child IS 'fk lookup'; \
         CREATE TABLE t(a int); \
         CREATE INDEX ON t(a); \
         COMMENT ON INDEX t_a_idx IS 'idx lookup';",
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn partial_and_brin_indexes_keep_earlier_generated_names() -> TestResult {
    same_catalog(
        "partial_name",
        "CREATE TABLE t(a int, b int); \
         CREATE INDEX t_a_idx ON t(b); \
         CREATE INDEX ON t(a) WHERE a > 0; \
         CREATE TABLE u(a int); \
         CREATE INDEX ON u(a); \
         CREATE INDEX ON u(a) WHERE a > 0; \
         CREATE INDEX ON u USING brin (a);",
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn function_creation_rejects_pending_work_when_an_event_trigger_exists() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let (plain_dir, plain_path) = migrations(&[
            ("V1__index.sql", "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);"),
            (
                "V2__function.sql",
                "CREATE FUNCTION noop() RETURNS integer LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$;",
            ),
        ])?;
        migrator(&plain_path, "plain_event_fn").up(&pool).await?;
        let (deferred_dir, deferred_path) =
            migrations(&[("V1__index.sql", "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);")])?;
        let deferred = migrator(&deferred_path, "bulk_event_fn");
        deferred
            .up_deferred(&pool, &DeferPolicy::default())
            .await?;
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 1);
        let client = pool.get().await?;
        client
            .batch_execute(
                "CREATE FUNCTION public.review_event_noop() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN END $$; \
                 CREATE EVENT TRIGGER review_event_noop ON ddl_command_end EXECUTE FUNCTION public.review_event_noop();",
            )
            .await?;
        drop(client);
        fs::write(
            deferred_path.join("V2__function.sql"),
            "CREATE FUNCTION noop() RETURNS integer LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$;",
        )?;
        let error = deferred
            .up_deferred(&pool, &DeferPolicy::default())
            .await
            .expect_err("a function must not run while an event trigger can see pending objects");
        assert!(
            error.to_string().contains("event trigger"),
            "{error}"
        );
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 1);
        let client = pool.get().await?;
        let function_exists: bool = client
            .query_one(
                "SELECT pg_catalog.to_regprocedure('bulk_event_fn.noop()') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        assert!(!function_exists);
        let plain_exists: bool = client
            .query_one(
                "SELECT pg_catalog.to_regprocedure('plain_event_fn.noop()') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        assert!(plain_exists);
        drop(client);
        drop(plain_dir);
        drop(deferred_dir);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn queued_deferrable_trigger_cannot_bypass_pending_foreign_key() -> TestResult {
    let sql = "CREATE TABLE parent(id int PRIMARY KEY); \
         CREATE TABLE child(id int PRIMARY KEY, parent_id int); \
         CREATE TABLE queue(id int); \
         CREATE FUNCTION bad_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           INSERT INTO child(id, parent_id) VALUES (1, 99); RETURN NEW; END $$; \
         CREATE CONSTRAINT TRIGGER queue_bad AFTER INSERT ON queue \
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION bad_insert(); \
         INSERT INTO queue VALUES (1); \
         ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY(parent_id) REFERENCES parent(id); \
         CREATE INDEX child_id_idx ON child(id); \
         COMMENT ON INDEX child_id_idx IS 'lookup';";
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let (_temp, dir) = migrations(&[("V1__queue.sql", sql)])?;
        let plain = migrator(&dir, "plain_queue_fk")
            .up(&pool)
            .await
            .expect_err("plain execution must reject the queued insert");
        let deferred = migrator(&dir, "bulk_queue_fk")
            .up_deferred(&pool, &DeferPolicy::default())
            .await
            .expect_err("deferral must reject the queued insert");
        let plain_state = sqlstate(&plain);
        let deferred_state = sqlstate(&deferred);
        assert_eq!(plain_state, deferred_state);
        assert_eq!(deferred_state.as_deref(), Some("23503"));
        let client = pool.get().await?;
        for schema in ["plain_queue_fk", "bulk_queue_fk"] {
            let rows: i64 = client
                .query_one(
                    "SELECT count(*) FROM pg_catalog.pg_class c \
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = $1 AND c.relname = 'child'",
                    &[&schema],
                )
                .await?
                .get(0);
            assert_eq!(rows, 0, "{schema}");
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn expression_partial_index_comment_uses_postgresql_name() -> TestResult {
    same_catalog(
        "expr_index",
        "CREATE TABLE t(a text); \
         CREATE INDEX ON t(lower(a)) WHERE a IS NOT NULL; \
         COMMENT ON INDEX t_lower_idx IS 'lookup';",
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn partitioned_mixed_foreign_keys_keep_plain_names() -> TestResult {
    same_catalog(
        "partition_fk",
        "CREATE TABLE parent(id int PRIMARY KEY); \
         CREATE TABLE child( \
           a int, \
           b int, \
           CONSTRAINT child_a_fkey FOREIGN KEY(b) REFERENCES parent(id), \
           FOREIGN KEY(a) REFERENCES parent(id) \
         ) PARTITION BY LIST(a);",
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn sql_standard_function_body_sees_deferred_index() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let sql = "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a); \
                   CREATE FUNCTION idx_oid() RETURNS regclass LANGUAGE sql RETURN 't_idx'::regclass;";
        same_catalog_on(&pool, "sql_body", sql).await?;
        let client = pool.get().await?;
        for schema in ["sql_body_plain", "sql_body_bulk"] {
            client
                .batch_execute(&format!("SET search_path TO \"{schema}\""))
                .await?;
            let name: String = client
                .query_one(
                    "SELECT c.relname::text FROM pg_catalog.pg_class c WHERE c.oid = idx_oid()",
                    &[],
                )
                .await?
                .get(0);
            assert_eq!(name, "t_idx", "{schema}");
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn sql_string_regclass_spellings_see_deferred_index() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let sql = "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a); \
                   CREATE FUNCTION cast_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT CAST('t_idx' AS regclass) $$; \
                   CREATE FUNCTION qualified_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT 't_idx'::pg_catalog.regclass $$; \
                   CREATE FUNCTION typed_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT regclass 't_idx' $$; \
                   CREATE FUNCTION spaced_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT 't_idx' :: regclass $$;";
        same_catalog_on(&pool, "sql_spellings", sql).await?;
        let client = pool.get().await?;
        for schema in ["sql_spellings_plain", "sql_spellings_bulk"] {
            client
                .batch_execute(&format!("SET search_path TO \"{schema}\""))
                .await?;
            for function in ["cast_idx()", "qualified_idx()", "typed_idx()", "spaced_idx()"] {
                let name: String = client
                    .query_one(
                        &format!("SELECT c.relname::text FROM pg_catalog.pg_class c WHERE c.oid = {function}"),
                        &[],
                    )
                    .await?
                    .get(0);
                assert_eq!(name, "t_idx", "{schema} {function}");
            }
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn plpgsql_regclass_body_flushes_pending_index() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let sql = "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a); \
                   CREATE FUNCTION cast_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN CAST('t_idx' AS regclass); END $$; \
                   CREATE FUNCTION qualified_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 't_idx'::pg_catalog.regclass; END $$; \
                   CREATE FUNCTION typed_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN regclass 't_idx'; END $$; \
                   CREATE FUNCTION spaced_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 't_idx' :: regclass; END $$;";
        let (_temp, dir) = migrations(&[("V1__plpgsql.sql", sql)])?;
        let deferred = migrator(&dir, "plpgsql_reg");
        deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 0);
        let client = pool.get().await?;
        let present: bool = client
            .query_one(
                "SELECT pg_catalog.to_regclass('plpgsql_reg.t_idx') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        assert!(present);
        let defined: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_catalog.pg_proc p \
                 JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
                 WHERE n.nspname = 'plpgsql_reg' AND p.proname IN ('cast_idx', 'qualified_idx', 'typed_idx', 'spaced_idx')",
                &[],
            )
            .await?
            .get(0);
        assert_eq!(defined, 4);
        drop(client);
        deferred
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        let client = pool.get().await?;
        client
            .batch_execute("SET search_path TO plpgsql_reg")
            .await?;
        for function in ["cast_idx()", "qualified_idx()", "typed_idx()", "spaced_idx()"] {
            let name: String = client
                .query_one(
                    &format!(
                        "SELECT c.relname::text FROM pg_catalog.pg_class c WHERE c.oid = {function}"
                    ),
                    &[],
                )
                .await?
                .get(0);
            assert_eq!(name, "t_idx", "{function}");
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn partial_index_regclass_predicate_sees_deferred_index() -> TestResult {
    same_catalog(
        "regclass_predicate",
        "CREATE TABLE t(a int); \
         CREATE INDEX t_idx ON t(a); \
         CREATE INDEX partial_idx ON t(a) WHERE a IS NOT NULL AND 't_idx'::regclass IS NOT NULL;",
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn functional_regclass_cast_matches_plain_execution() -> TestResult {
    on_servers(
        "fn_cast",
        "CREATE TABLE t(a int); \
         CREATE INDEX t_idx ON t(a); \
         CREATE INDEX call_idx ON t(a) WHERE regclass('t_idx') IS NOT NULL; \
         CREATE INDEX qual_idx ON t(a) WHERE pg_catalog.regclass('t_idx') IS NOT NULL; \
         ALTER TABLE t ADD CONSTRAINT t_idx_seen CHECK (regclass('t_idx') IS NOT NULL);",
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn queued_trigger_sees_uncommented_index() -> TestResult {
    on_servers(
        "queue_idx",
        "CREATE TABLE t(a int); CREATE TABLE queue(id int); \
         CREATE FUNCTION touch_idx() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           PERFORM 'target_idx'::regclass; RETURN NEW; END $$; \
         CREATE CONSTRAINT TRIGGER touch_idx_trg AFTER INSERT ON queue \
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION touch_idx(); \
         INSERT INTO queue VALUES (1); \
         CREATE INDEX target_idx ON t(a); \
         CREATE INDEX other_idx ON t(a); \
         COMMENT ON INDEX other_idx IS 'lookup';",
    )?;
    on_servers(
        "set_idx",
        "CREATE TABLE t(a int); CREATE TABLE queue(id int); \
         CREATE FUNCTION touch_idx() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           PERFORM 'target_idx'::regclass; RETURN NEW; END $$; \
         CREATE CONSTRAINT TRIGGER touch_idx_trg AFTER INSERT ON queue \
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION touch_idx(); \
         INSERT INTO queue VALUES (1); \
         CREATE INDEX target_idx ON t(a); \
         SET CONSTRAINTS ALL IMMEDIATE;",
    )?;
    on_servers(
        "row_idx",
        "CREATE TABLE t(a int); CREATE TABLE queue(id int); \
         CREATE FUNCTION touch_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           PERFORM 'target_idx'::regclass; RETURN NEW; END $$; \
         CREATE TRIGGER touch_row_trg AFTER INSERT ON queue \
           FOR EACH ROW EXECUTE FUNCTION touch_row(); \
         CREATE INDEX target_idx ON t(a); \
         INSERT INTO queue VALUES (1);",
    )?;
    on_servers(
        "check_idx",
        "CREATE TABLE t(a int); CREATE TABLE seen(id int); \
         ALTER TABLE seen ADD CHECK (pg_catalog.to_regclass('target_idx') IS NOT NULL); \
         CREATE INDEX target_idx ON t(a); \
         INSERT INTO seen VALUES (1);",
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn qualified_schema_pin_requires_create_trust() -> TestResult {
    for version in ["18", "19"] {
        let node = postgres(version).start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 2)?;
            let admin = pool.get().await?;
            admin
                .batch_execute("CREATE ROLE other_creator NOLOGIN")
                .await?;
            drop(admin);
            let open_sql = "CREATE SCHEMA shared_open; \
                 GRANT USAGE, CREATE ON SCHEMA shared_open TO other_creator; \
                 CREATE TABLE shared_open.parent(id int PRIMARY KEY); \
                 CREATE TABLE shared_open.child(parent_id int REFERENCES shared_open.parent(id)); \
                 CREATE TABLE shared_open.t(a int); \
                 CREATE INDEX ON shared_open.t(a);";
            let (_open_dir, open_path) = migrations(&[("V1__open.sql", open_sql)])?;
            let open = migrator(&open_path, &format!("pin_open_{version}"));
            open.up_deferred(&pool, &DeferPolicy::default()).await?;
            assert_eq!(open.deferred_status(&pool).await?.pending, 0);
            let client = pool.get().await?;
            let created: bool = client
                .query_one(
                    "SELECT pg_catalog.to_regclass('shared_open.t_a_idx') IS NOT NULL \
                     AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint \
                       WHERE conrelid = 'shared_open.child'::regclass AND contype = 'f')",
                    &[],
                )
                .await?
                .get(0);
            assert!(
                created,
                "untrusted schema must run generated names immediately"
            );
            drop(client);
            open.apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await?;

            let later_sql = "CREATE SCHEMA shared_later; \
                 CREATE TABLE shared_later.t(a int); \
                 CREATE INDEX ON shared_later.t(a);";
            let (_later_dir, later_path) = migrations(&[("V1__later.sql", later_sql)])?;
            let later = migrator(&later_path, &format!("pin_later_{version}"));
            later.up_deferred(&pool, &DeferPolicy::default()).await?;
            let status = later.deferred_status(&pool).await?;
            assert_eq!(status.pending, 1);
            assert!(status.entries.iter().any(|entry| {
                entry.status == DeferredStatus::Pending
                    && entry.object_name.as_deref() == Some("t_a_idx")
            }));
            let client = pool.get().await?;
            let absent: bool = client
                .query_one(
                    "SELECT pg_catalog.to_regclass('shared_later.t_a_idx') IS NULL",
                    &[],
                )
                .await?
                .get(0);
            assert!(absent);
            client
                .batch_execute(
                    "GRANT USAGE, CREATE ON SCHEMA shared_later TO other_creator; \
                     SET ROLE other_creator; \
                     CREATE TABLE shared_later.t_a_idx(id int); \
                     RESET ROLE;",
                )
                .await?;
            drop(client);
            later
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await?;
            let client = pool.get().await?;
            let name: String = client
                .query_one(
                    "SELECT c.relname::text FROM pg_catalog.pg_index i \
                     JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid \
                     JOIN pg_catalog.pg_class t ON t.oid = i.indrelid \
                     JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace \
                     WHERE n.nspname = 'shared_later' AND t.relname = 't'",
                    &[],
                )
                .await?
                .get(0);
            assert_eq!(name, "t_a_idx1");
            assert!(later.verify_deferred(&pool).await?.ok);
            drop(client);
            Ok::<(), Box<dyn Error + 'static>>(())
        })?;
    }
    Ok(())
}

fn on_servers(schema: &str, sql: &str) -> TestResult {
    for version in ["18", "19"] {
        let node = postgres(version).start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 2)?;
            same_catalog_on(&pool, &format!("{schema}_{version}"), sql).await
        })?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn latin1_generated_index_name_matches_plain_execution() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let admin = create_pool(&db_url, 1)?;
        let client = admin.get().await?;
        client
            .batch_execute(
                "CREATE DATABASE review_latin1 WITH ENCODING 'LATIN1' TEMPLATE template0 \
                 LC_COLLATE 'C' LC_CTYPE 'C'",
            )
            .await?;
        drop(client);
        let mut config: tokio_postgres::Config = db_url.parse()?;
        config.dbname("review_latin1");
        config.options("-c search_path=pg_catalog");
        let pool = pool_from_config(config, 2)?;
        let part = "é".repeat(20);
        let index = format!("{part}_{part}_idx");
        let sql = format!(
            "CREATE TABLE \"{part}\" (\"{part}\" int); CREATE INDEX ON \"{part}\" (\"{part}\"); \
             COMMENT ON INDEX \"{index}\" IS 'lookup';"
        );
        same_catalog_on(&pool, "latin1_name", &sql).await?;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn volatile_default_binds_foreign_key_before_search_path_change() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        for (schema, defer) in [("plain_bind", false), ("bulk_bind", true)] {
            let shadow = format!("shadow_{schema}");
            let sql = format!(
                "CREATE SCHEMA {shadow}; \
                 CREATE TABLE parent(id int PRIMARY KEY); \
                 CREATE TABLE {shadow}.parent(id int PRIMARY KEY); \
                 CREATE TABLE child(parent_id int); \
                 INSERT INTO child(parent_id) VALUES (NULL); \
                 SET search_path TO {schema}, {shadow}; \
                 ALTER TABLE child ADD COLUMN marker text DEFAULT set_config('search_path', '{shadow}, {schema}', true), \
                   ADD CONSTRAINT fk FOREIGN KEY(parent_id) REFERENCES parent(id);"
            );
            let (_temp, dir) = migrations(&[("V1__bind.sql", &sql)])?;
            let runner = migrator(&dir, schema);
            if defer {
                runner
                    .up_deferred(&pool, &DeferPolicy::default())
                    .await?;
                runner
                    .apply_deferred(&pool, &ApplyDeferredOptions::new())
                    .await?;
            } else {
                runner.up(&pool).await?;
            }
            let client = pool.get().await?;
            let referenced: String = client
                .query_one(
                    "SELECT n.nspname::text FROM pg_catalog.pg_constraint k \
                     JOIN pg_catalog.pg_class c ON c.oid = k.confrelid \
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                     WHERE k.conname = 'fk' AND k.connamespace = pg_catalog.to_regnamespace($1)",
                    &[&schema],
                )
                .await?
                .get(0);
            assert_eq!(referenced, schema, "{schema}");
        }
        Ok(())
    })
}

mod randomized_migrations_match_plain_catalog_and_observations {
    use super::*;

    macro_rules! postgres_versions {
        ($($test:ident => $version:literal),+ $(,)?) => {
            $(
                #[test]
                #[ignore = "requires Docker daemon"]
                fn $test() -> TestResult {
                    check_generated_migrations($version)
                }
            )+
        };
    }

    postgres_versions! {
        postgres_14 => "14",
        postgres_15 => "15",
        postgres_16 => "16",
        postgres_17 => "17",
        postgres_18 => "18",
        postgres_19 => "19",
    }
}

fn check_generated_migrations(version: &str) -> TestResult {
    let node = postgres(version)
        .with_container_name(format!("schemalane-sch56b-pg{version}"))
        .start()?;
    let pool = create_pool(&connection_string(&node)?, 2)?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let server: i32 = pool
            .get()
            .await?
            .query_one("SELECT current_setting('server_version_num')::int", &[])
            .await?
            .get(0);
        assert_eq!((server / 10_000).to_string(), version);
        for seed in [1, 2, 3, 7, 11, 19, 42, 100] {
            compare_generated_migrations(&pool, &format!("pg{version}_{seed}"), seed)
                .await
                .map_err(|error| format!("PostgreSQL {version}, seed {seed}: {error:?}"))?;
        }
        assert_rowtype_error_matches(&pool).await?;
        if version == "18" {
            assert_role_change_preserves_index_installation(&pool).await?;
        }
        Ok(())
    })
}

fn generated_migrations(seed: u64) -> Result<Vec<String>, std::fmt::Error> {
    let mut state = seed;
    let mut random = || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        state >> 32
    };
    let mut statements = Vec::new();
    let mut kinds: Vec<_> = (0..7).chain(0..7).collect();
    kinds.sort_by_cached_key(|_| random());
    for (i, kind) in kinds.into_iter().enumerate() {
        let table = format!("target_{i}");
        let source = format!("source_{i}");
        let index = match kind {
            0 => format!("{table}_pkey"),
            1 | 6 => format!("{table}_id_key"),
            _ => format!("{source}_id_idx"),
        };
        statements.push(format!("CREATE TABLE {source}(id int);"));
        if random().is_multiple_of(2) || matches!(kind, 0 | 1 | 6) {
            statements.push(format!("CREATE INDEX {index} ON {source}(id);"));
        } else {
            statements.push(format!("CREATE INDEX ON {source}(id);"));
        }
        let next = match kind {
            0 => format!("CREATE TABLE {table}(id int PRIMARY KEY);"),
            1 => {
                statements.push(format!("CREATE TABLE {table}(id int);"));
                format!("ALTER TABLE {table} ADD UNIQUE(id);")
            }
            2 => format!(
                "INSERT INTO observations SELECT {i}, pg_catalog.to_regclass('{index}')::text;"
            ),
            3 => {
                let separator = if random().is_multiple_of(2) {
                    " % "
                } else {
                    "%/* gap */"
                };
                format!(
                    "CREATE FUNCTION read_{i}(arg regclass DEFAULT '{index}'::regclass) \
                     RETURNS int LANGUAGE plpgsql AS $$ \
                     DECLARE value {source}.id{separator}TYPE; BEGIN RETURN value; END $$;"
                )
            }
            4 => format!(
                "CREATE INDEX ON {source}(id); \
                 CREATE INDEX ON {source}(id) WHERE id > {i}; \
                 COMMENT ON INDEX {index} IS 'lookup';"
            ),
            6 => format!("CREATE TABLE {table}(id int UNIQUE);"),
            _ => format!(
                "CREATE TABLE {table}(id int PRIMARY KEY); \
                 ALTER TABLE {source} ADD FOREIGN KEY(id) REFERENCES {table}(id);"
            ),
        };
        statements.push(next);
    }
    let mut migrations = Vec::new();
    let mut sql = String::from("CREATE TABLE observations(id int, index_name text);\n");
    for statement in statements {
        writeln!(sql, "{statement}")?;
        if random().is_multiple_of(3) {
            migrations.push(std::mem::take(&mut sql));
        }
    }
    if !sql.is_empty() {
        migrations.push(sql);
    }
    // Exercise apply_deferred even if the generated statements flush all earlier work.
    migrations.push("CREATE INDEX observation_lookup ON observations(id);".to_owned());
    Ok(migrations)
}

async fn assert_rowtype_error_matches(pool: &Pool) -> TestResult {
    for (i, separator) in [" % ", "%/* gap */"].into_iter().enumerate() {
        let statement = format!(
            "CREATE FUNCTION inspect_index() RETURNS int LANGUAGE plpgsql AS $$ \
             DECLARE value lookup{separator}ROWTYPE; BEGIN RETURN 1; END $$;"
        );
        let (_temp, dir) = migrations(&[
            (
                "V1__index.sql",
                "CREATE TABLE source(id int); CREATE INDEX lookup ON source(id);",
            ),
            ("V2__function.sql", &statement),
        ])?;
        let plain = migrator(&dir, &format!("rowtype_{i}_plain"))
            .up(pool)
            .await
            .expect_err("an index has no composite row type");
        let deferred = migrator(&dir, &format!("rowtype_{i}_bulk"))
            .up_deferred(pool, &DeferPolicy::default())
            .await
            .expect_err("deferral preserves the relation kind seen by the validator");
        let database_error = |error| match error {
            schemalane_core::SchemalaneError::MigrationExecution { source, .. } => {
                let error = source.as_db_error().expect("PostgreSQL validation error");
                (error.code().clone(), error.message().to_owned())
            }
            other => panic!("expected migration execution error, got {other:?}"),
        };
        let plain = database_error(plain);
        assert!(
            plain.1.contains("does not have a composite type"),
            "{plain:?}"
        );
        assert_eq!(database_error(deferred), plain);
    }
    Ok(())
}

async fn assert_role_change_preserves_index_installation(pool: &Pool) -> TestResult {
    pool.get()
        .await?
        .batch_execute("CREATE ROLE migration_writer")
        .await?;
    for (schema, defer) in [("role_plain", false), ("role_bulk", true)] {
        let setup = format!(
            "CREATE TABLE target(id int); GRANT USAGE ON SCHEMA {schema} TO migration_writer; \
             GRANT INSERT ON target TO migration_writer; CREATE INDEX lookup ON target(id);"
        );
        let (_temp, dir) = migrations(&[
            ("V1__index.sql", &setup),
            (
                "V2__isolation.sql",
                "SET \"ROLE\" TO 'migration_writer'; \
                 SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; RESET ROLE;",
            ),
            (
                "V3__write.sql",
                "CREATE INDEX other_lookup ON target(id); \
                 SET \"ROLE\" TO 'migration_writer'; INSERT INTO target VALUES (1); RESET ROLE;",
            ),
        ])?;
        let migrator = migrator(&dir, schema);
        if defer {
            migrator.up_deferred(pool, &DeferPolicy::default()).await?;
            assert_eq!(migrator.deferred_status(pool).await?.pending, 0);
        } else {
            migrator.up(pool).await?;
        }
    }
    compare_catalogs(pool, "role switch", "role_plain", "role_bulk").await
}

async fn compare_generated_migrations(pool: &Pool, schema: &str, seed: u64) -> TestResult {
    let generated = generated_migrations(seed)?;
    let files: Vec<_> = generated
        .iter()
        .enumerate()
        .map(|(i, sql)| (format!("V{}__generated.sql", i + 1), sql))
        .collect();
    let file_refs: Vec<_> = files
        .iter()
        .map(|(name, sql)| (name.as_str(), sql.as_str()))
        .collect();
    let (_temp, dir) = migrations(&file_refs)?;
    let plain = format!("{schema}_plain");
    let bulk = format!("{schema}_bulk");
    migrator(&dir, &plain).up(pool).await?;
    let deferred = migrator(&dir, &bulk);
    deferred.up_deferred(pool, &DeferPolicy::default()).await?;
    assert!(
        deferred.deferred_status(pool).await?.pending > 0,
        "{schema}"
    );
    deferred
        .apply_deferred(pool, &ApplyDeferredOptions::new())
        .await?;
    assert_eq!(deferred.deferred_status(pool).await?.pending, 0, "{schema}");
    compare_catalogs(pool, schema, &plain, &bulk).await?;
    assert_eq!(
        generated_catalog(pool, &bulk).await?,
        generated_catalog(pool, &plain).await?,
        "{schema} tables and functions"
    );
    let observations = |name: &str| {
        format!(
            "SELECT id::text || ':' || coalesce(index_name, '<missing>') FROM {name}.observations"
        )
    };
    let expected = strings(pool, &observations(&plain), &[]).await?;
    assert_eq!(expected.len(), 2, "{schema} observations");
    assert!(
        expected.iter().all(|line| !line.ends_with(":<missing>")),
        "{schema} plain lookup results: {expected:?}"
    );
    assert_eq!(
        strings(pool, &observations(&bulk), &[]).await?,
        expected,
        "{schema} lookup results"
    );
    Ok(())
}

async fn generated_catalog(pool: &Pool, schema: &str) -> Result<BTreeSet<String>, Box<dyn Error>> {
    strings(
        pool,
        "SELECT 'column ' || c.relname || '.' || a.attname || ' ' || \
           pg_catalog.format_type(a.atttypid, a.atttypmod) \
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
         WHERE c.relnamespace = pg_catalog.to_regnamespace($1) AND c.relkind = 'r' \
           AND c.relname NOT LIKE 'flyway_schema_history%' AND a.attnum > 0 AND NOT a.attisdropped \
         UNION ALL \
         SELECT replace(pg_catalog.pg_get_functiondef(p.oid), $1 || '.', '') \
         FROM pg_catalog.pg_proc p WHERE p.pronamespace = pg_catalog.to_regnamespace($1)",
        &[&schema],
    )
    .await
}

fn same_catalog(schema: &str, sql: &str) -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        same_catalog_on(&pool, schema, sql).await
    })
}

async fn same_catalog_on(pool: &Pool, schema: &str, sql: &str) -> TestResult {
    let (_temp, dir) = migrations(&[("V1__review.sql", sql)])?;
    let plain = format!("{schema}_plain");
    let bulk = format!("{schema}_bulk");
    migrator(&dir, &plain).up(pool).await?;
    let deferred = migrator(&dir, &bulk);
    deferred.up_deferred(pool, &DeferPolicy::default()).await?;
    deferred
        .apply_deferred(pool, &ApplyDeferredOptions::new())
        .await?;
    compare_catalogs(pool, schema, &plain, &bulk).await
}

async fn compare_catalogs(pool: &Pool, schema: &str, plain: &str, bulk: &str) -> TestResult {
    assert_eq!(
        index_definitions(pool, bulk).await?,
        index_definitions(pool, plain).await?,
        "{schema} indexes"
    );
    assert_eq!(
        constraint_definitions(pool, bulk).await?,
        constraint_definitions(pool, plain).await?,
        "{schema} constraints"
    );
    assert_eq!(
        comment_texts(pool, bulk).await?,
        comment_texts(pool, plain).await?,
        "{schema} comments"
    );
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

fn create_pool(db_url: &str, max_size: usize) -> Result<Pool, Box<dyn Error + 'static>> {
    let mut pg_config: tokio_postgres::Config = db_url.parse()?;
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

fn sqlstate(error: &SchemalaneError) -> Option<String> {
    match error {
        SchemalaneError::MigrationExecution { source, .. } => {
            source.code().map(|code| code.code().to_owned())
        }
        _ => None,
    }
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
