//! One PostgreSQL comparison for each open review thread on deferred names.
//! Plain `up` and `up_deferred` plus `apply_deferred` must agree, or both must
//! fail the same way. An event trigger installed after deferral must reject a
//! later function.

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    ApplyDeferredOptions, DeferPolicy, SchemalaneConfig, SchemalaneError, SchemalaneMigrator,
};
use std::collections::BTreeSet;
use std::error::Error;
use std::fs;
use std::path::Path;
use tempfile::TempDir;
use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{ImageExt, runners::SyncRunner},
};
use tokio_postgres::NoTls;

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
    let node = Postgres::default().with_tag("18").start()?;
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
    let node = Postgres::default().with_tag("18").start()?;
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
    let node = Postgres::default().with_tag("18").start()?;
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
    let node = Postgres::default().with_tag("18").start()?;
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
fn plpgsql_regclass_body_leaves_index_deferred() -> TestResult {
    let node = Postgres::default().with_tag("18").start()?;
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
        assert_eq!(deferred.deferred_status(&pool).await?.pending, 1);
        let client = pool.get().await?;
        let missing: bool = client
            .query_one(
                "SELECT pg_catalog.to_regclass('plpgsql_reg.t_idx') IS NULL",
                &[],
            )
            .await?
            .get(0);
        assert!(missing);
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
fn latin1_generated_index_name_matches_plain_execution() -> TestResult {
    let node = Postgres::default().with_tag("18").start()?;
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
    let node = Postgres::default().with_tag("18").start()?;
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

fn same_catalog(schema: &str, sql: &str) -> TestResult {
    let node = Postgres::default().with_tag("18").start()?;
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
    assert_eq!(
        index_definitions(pool, &bulk).await?,
        index_definitions(pool, &plain).await?,
        "{schema} indexes"
    );
    assert_eq!(
        constraint_definitions(pool, &bulk).await?,
        constraint_definitions(pool, &plain).await?,
        "{schema} constraints"
    );
    assert_eq!(
        comment_texts(pool, &bulk).await?,
        comment_texts(pool, &plain).await?,
        "{schema} comments"
    );
    Ok(())
}

fn connection_string(
    node: &testcontainers_modules::testcontainers::core::Container<Postgres>,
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
