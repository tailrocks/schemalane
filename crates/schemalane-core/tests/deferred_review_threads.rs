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
fn plpgsql_quoted_identifier_type_matches_plain() -> TestResult {
    same_catalog(
        "plpgsql_quoted_type",
        r#"CREATE TABLE t(a int); CREATE INDEX "a""b" ON t(a);
           CREATE FUNCTION row_type() RETURNS int LANGUAGE plpgsql AS $$
           DECLARE v "a""b".a%TYPE; BEGIN RETURN 1; END $$;"#,
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn quoted_regclass_literal_matches_plain() -> TestResult {
    same_catalog(
        "quoted_regclass_literal",
        r#"CREATE TABLE t(a int); CREATE INDEX "a""b" ON t(a);
           CREATE VIEW v AS SELECT '"a""b"'::regclass;"#,
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn array_regclass_literal_matches_plain() -> TestResult {
    same_catalog(
        "array_regclass_literal",
        r"CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);
           CREATE VIEW v AS SELECT '{t\_idx}'::regclass[];",
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn inline_partitioned_foreign_key_flushes_cross_schema_key() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client
            .batch_execute(
                "CREATE SCHEMA a; CREATE SCHEMA b;
                 CREATE TABLE b.child(id int) PARTITION BY RANGE(id);
                 CREATE TABLE b.child_default PARTITION OF b.child DEFAULT;",
            )
            .await?;
        drop(client);
        let (_temp, dir) = migrations(&[(
            "V1__foreign_key.sql",
            "CREATE TABLE a.parent(id int PRIMARY KEY);
             ALTER TABLE b.child ADD FOREIGN KEY(id) REFERENCES a.parent(id);",
        )])?;
        let runner = migrator(&dir, "bulk");
        runner
            .up_deferred(&pool, &DeferPolicy::default().with_primary_keys(true))
            .await?;
        runner
            .apply_deferred(&pool, &ApplyDeferredOptions::new())
            .await?;
        let client = pool.get().await?;
        client
            .batch_execute("INSERT INTO a.parent VALUES (1); INSERT INTO b.child VALUES (1)")
            .await?;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn inline_partitioned_foreign_key_implicit_cast_matches_plain() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let (_temp, dir) = migrations(&[(
            "V1__foreign_key.sql",
            "CREATE TABLE a.probe(x int); CREATE INDEX probe_idx ON a.probe(x);
             ALTER TABLE b.child ADD FOREIGN KEY(id) REFERENCES public.parent(id);",
        )])?;
        let mut plain_definition = None;
        for defer in [false, true] {
            let client = pool.get().await?;
            client
                .batch_execute(
                    "DROP SCHEMA IF EXISTS a CASCADE;
                     DROP SCHEMA IF EXISTS b CASCADE;
                     DROP TABLE IF EXISTS public.parent CASCADE;
                     DROP TYPE IF EXISTS public.mood CASCADE;
                     CREATE SCHEMA a; CREATE SCHEMA b;
                     CREATE TYPE public.mood AS ENUM ('one');
                     CREATE FUNCTION public.mood_to_int(public.mood) RETURNS int
                     LANGUAGE sql IMMUTABLE AS $$
                     SELECT 1 / (pg_catalog.to_regclass('a.probe_idx') IS NOT NULL)::int
                     $$;
                     CREATE CAST (public.mood AS int)
                     WITH FUNCTION public.mood_to_int(public.mood) AS IMPLICIT;
                     CREATE TABLE public.parent(id int PRIMARY KEY);
                     INSERT INTO public.parent VALUES (1);
                     CREATE TABLE b.child(id public.mood) PARTITION BY RANGE(id);
                     CREATE TABLE b.child_default PARTITION OF b.child DEFAULT;
                     INSERT INTO b.child VALUES ('one');",
                )
                .await?;
            drop(client);
            let runner = migrator(&dir, if defer { "bulk" } else { "plain" });
            if defer {
                runner
                    .up_deferred(&pool, &DeferPolicy::default())
                    .await
                    .map_err(|error| format!("deferred: {}", error_sources(&error)))?;
                assert_eq!(runner.deferred_status(&pool).await?.pending, 0);
                runner
                    .apply_deferred(&pool, &ApplyDeferredOptions::new())
                    .await?;
            } else {
                runner.up(&pool).await?;
            }
            let client = pool.get().await?;
            let definition: String = client
                .query_one(
                    "SELECT pg_catalog.pg_get_constraintdef(k.oid)
                     FROM pg_catalog.pg_constraint k
                     WHERE k.conrelid = 'b.child'::pg_catalog.regclass AND k.contype = 'f'",
                    &[],
                )
                .await?
                .get(0);
            if let Some(plain) = &plain_definition {
                assert_eq!(&definition, plain);
            } else {
                plain_definition = Some(definition);
            }
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn domain_array_input_flushes_pending_index() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client
            .batch_execute(
                "CREATE FUNCTION public.check_idx(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
                 SELECT pg_catalog.to_regclass('t_idx') IS NOT NULL $$;
                 CREATE DOMAIN public.checked_int AS int CHECK (public.check_idx(VALUE));",
            )
            .await?;
        drop(client);
        let (_temp, dir) = migrations(&[(
            "V1__domain.sql",
            "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);
             CREATE VIEW v AS SELECT '{1}'::public.checked_int[];",
        )])?;
        let runner = migrator(&dir, "bulk");
        runner.up_deferred(&pool, &DeferPolicy::default()).await?;
        assert_eq!(runner.deferred_status(&pool).await?.pending, 0);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn sql_standard_domain_array_input_matches_plain() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client
            .batch_execute(
                "CREATE FUNCTION public.check_idx(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
                 SELECT pg_catalog.to_regclass('t_idx') IS NOT NULL $$;
                 CREATE DOMAIN public.checked_int AS int CHECK (public.check_idx(VALUE));",
            )
            .await?;
        drop(client);
        same_catalog_on(
            &pool,
            "sql_body_domain",
            "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);
             CREATE FUNCTION checked_return() RETURNS public.checked_int[] LANGUAGE sql
             RETURN '{1}'::public.checked_int[];
             CREATE FUNCTION checked_atomic() RETURNS public.checked_int[] LANGUAGE sql
             BEGIN ATOMIC SELECT '{1}'::public.checked_int[]; END;",
        )
        .await
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn implicit_domain_array_input_matches_plain() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client
            .batch_execute(
                "CREATE FUNCTION public.check_idx(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
                 SELECT pg_catalog.to_regclass('t_idx') IS NOT NULL $$;
                 CREATE DOMAIN public.checked_int AS int CHECK (public.check_idx(VALUE));
                 CREATE FUNCTION public.accept_checked(public.checked_int[]) RETURNS int
                 LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;",
            )
            .await?;
        drop(client);
        for (schema, definition) in [
            (
                "implicit_view_domain",
                "CREATE VIEW v AS SELECT public.accept_checked('{1}')",
            ),
            (
                "implicit_return_domain",
                "CREATE FUNCTION checked_return() RETURNS int LANGUAGE sql
                 RETURN public.accept_checked('{1}')",
            ),
            (
                "implicit_atomic_domain",
                "CREATE FUNCTION checked_atomic() RETURNS int LANGUAGE sql
                 BEGIN ATOMIC SELECT public.accept_checked('{1}'); END",
            ),
        ] {
            let sql = format!("CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a); {definition};");
            same_catalog_on(&pool, schema, &sql).await?;
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn custom_type_modifier_input_matches_plain() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client
            .batch_execute(
                "CREATE TYPE public.checked_type;
                 CREATE FUNCTION public.checked_type_in(cstring) RETURNS public.checked_type
                 AS 'int4in' LANGUAGE internal IMMUTABLE STRICT;
                 CREATE FUNCTION public.checked_type_out(public.checked_type) RETURNS cstring
                 AS 'int4out' LANGUAGE internal IMMUTABLE STRICT;
                 CREATE FUNCTION public.checked_type_typmod_in(cstring[]) RETURNS integer
                 LANGUAGE sql IMMUTABLE AS $$
                 SELECT 1 / (pg_catalog.to_regclass(current_schema() || '.t_idx') IS NOT NULL)::int
                 $$;
                 CREATE TYPE public.checked_type (
                 INPUT = public.checked_type_in,
                 OUTPUT = public.checked_type_out,
                 TYPMOD_IN = public.checked_type_typmod_in,
                 INTERNALLENGTH = 4,
                 PASSEDBYVALUE);",
            )
            .await?;
        drop(client);
        for (schema, definition) in [
            (
                "type_modifier_function",
                "CREATE FUNCTION f(x public.checked_type(1)) RETURNS int
                 LANGUAGE sql AS 'SELECT 1'",
            ),
            (
                "type_modifier_table",
                "CREATE TABLE holder(x public.checked_type(1))",
            ),
            (
                "type_modifier_view",
                "CREATE VIEW v AS SELECT '1'::public.checked_type(1)",
            ),
            (
                "type_modifier_plpgsql",
                "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$
                 DECLARE x public.checked_type(1); BEGIN RETURN 1; END $$",
            ),
        ] {
            let sql = format!("CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a); {definition};");
            same_catalog_on(&pool, schema, &sql)
                .await
                .map_err(|error| format!("{schema}: {}", error_sources(error.as_ref())))?;
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn parameter_default_domain_array_input_matches_plain() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client
            .batch_execute(
                "CREATE FUNCTION public.check_idx(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
                 SELECT pg_catalog.to_regclass('t_idx') IS NOT NULL $$;
                 CREATE DOMAIN public.checked_int AS int CHECK (public.check_idx(VALUE));",
            )
            .await?;
        drop(client);
        same_catalog_on(
            &pool,
            "parameter_default_domain",
            "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a);
             CREATE FUNCTION f(x public.checked_int[] DEFAULT '{1}') RETURNS int
             LANGUAGE sql AS 'SELECT 1';",
        )
        .await
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn implicit_operator_domain_array_input_matches_plain() -> TestResult {
    let node = postgres("18").start()?;
    let db_url = connection_string(&node)?;
    tokio::runtime::Runtime::new()?.block_on(async move {
        let pool = create_pool(&db_url, 2)?;
        let client = pool.get().await?;
        client
            .batch_execute(
                "CREATE FUNCTION public.check_idx(int) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
                 SELECT pg_catalog.to_regclass('t_idx') IS NOT NULL $$;
                 CREATE DOMAIN public.checked_int AS int CHECK (public.check_idx(VALUE));
                 CREATE TABLE public.holder(a public.checked_int[]);",
            )
            .await?;
        drop(client);
        for (schema, definition) in [
            (
                "operator_view_domain",
                "CREATE VIEW v AS SELECT a = '{1}' FROM public.holder",
            ),
            (
                "operator_return_domain",
                "CREATE FUNCTION checked_return() RETURNS boolean LANGUAGE sql
                 RETURN (SELECT a = '{1}' FROM public.holder)",
            ),
            (
                "operator_atomic_domain",
                "CREATE FUNCTION checked_atomic() RETURNS boolean LANGUAGE sql
                 BEGIN ATOMIC SELECT a = '{1}' FROM public.holder; END",
            ),
        ] {
            let sql = format!("CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a); {definition};");
            same_catalog_on(&pool, schema, &sql).await?;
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

fn error_sources(error: &dyn Error) -> String {
    let mut parts = vec![error.to_string()];
    let mut source = error.source();
    while let Some(next) = source {
        parts.push(next.to_string());
        source = next.source();
    }
    parts.join(": ")
}

#[test]
#[ignore = "requires Docker daemon"]
fn explicit_constraint_names_are_per_table() -> TestResult {
    let mut failures = Vec::new();
    for version in ["14", "18"] {
        let mut fixture = postgres(version);
        fixture.container_name = Some(format!("schemalane-review-explicit-fk-pg{version}"));
        let node = fixture.start()?;
        let db_url = connection_string(&node)?;
        if let Err(error) = tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 2)?;
            same_catalog_on(
                &pool,
                &format!("cross_fk_{version}"),
                "CREATE TABLE parent(id int PRIMARY KEY); \
                 CREATE TABLE child(parent_id int); \
                 INSERT INTO parent VALUES (1); \
                 INSERT INTO child VALUES (1); \
                 CREATE FUNCTION helper() RETURNS int LANGUAGE plpgsql AS $$ BEGIN \
                   CREATE TABLE other(x int CONSTRAINT fk CHECK (x > 0)); \
                   RETURN 1; \
                 END $$; \
                 ALTER TABLE child ADD COLUMN marker int DEFAULT helper(), \
                   ADD CONSTRAINT fk FOREIGN KEY (parent_id) REFERENCES parent (id);",
            )
            .await
        }) {
            failures.push(format!("pg{version}: {}", error_sources(error.as_ref())));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn leading_lock_preserves_later_transaction_isolation() -> TestResult {
    let mut failures = Vec::new();
    for version in ["14", "18"] {
        let mut fixture = postgres(version);
        fixture.container_name = Some(format!("schemalane-review-leading-lock-pg{version}"));
        let node = fixture.start()?;
        let db_url = connection_string(&node)?;
        let (_temp, dir) = migrations(&[
            (
                "V1__index.sql",
                "CREATE TABLE t(x int); CREATE INDEX t_x_idx ON t(x);",
            ),
            (
                "V2__lock.sql",
                "LOCK TABLE t IN ACCESS SHARE MODE; SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;",
            ),
        ])?;
        if let Err(error) = tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 2)?;
            let plain = format!("lock_plain_{version}");
            let bulk = format!("lock_bulk_{version}");
            migrator(&dir, &plain).up(&pool).await?;
            let deferred = migrator(&dir, &bulk);
            deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await?;
            assert_eq!(
                index_definitions(&pool, &bulk).await?,
                index_definitions(&pool, &plain).await?,
                "pg{version}"
            );
            Ok::<(), Box<dyn Error + 'static>>(())
        }) {
            failures.push(format!("pg{version}: {}", error_sources(error.as_ref())));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn generated_sql_ignores_shadowed_operators_and_functions() -> TestResult {
    let mut failures = Vec::new();
    for version in ["14", "18"] {
        let mut fixture = postgres(version);
        fixture.container_name = Some(format!("schemalane-review-shadow-sql-pg{version}"));
        let node = fixture.start()?;
        let db_url = connection_string(&node)?;
        let result = tokio::runtime::Runtime::new()?.block_on(async move {
            let admin = create_pool(&db_url, 1)?;
            admin
                .get()
                .await?
                .batch_execute(SHADOW_SQL)
                .await?;
            let mut config: tokio_postgres::Config = db_url.parse()?;
            config.options("-c search_path=shadow,pg_catalog");
            let pool = pool_from_config(config, 2)?;
            let schema = format!("shadow_sql_{version}");
            let (_temp, dir) = migrations(&[(
                "V1__shadow.sql",
                "SET search_path TO shadow, pg_catalog; \
                 CREATE TABLE parent(id int PRIMARY KEY); \
                 CREATE TABLE child(parent_id int); \
                 CREATE TABLE queue(id int); \
                 CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$; \
                 CREATE CONSTRAINT TRIGGER touch_trg AFTER INSERT ON queue \
                   DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION touch(); \
                 INSERT INTO queue VALUES (1); \
                 CREATE INDEX child_parent_idx ON child(parent_id); \
                 ALTER TABLE child ADD CONSTRAINT fk FOREIGN KEY (parent_id) REFERENCES parent(id);",
            )])?;
            pool.get()
                .await?
                .batch_execute("DELETE FROM shadow.hit")
                .await?;
            let deferred = migrator(&dir, &schema);
            deferred.up_deferred(&pool, &DeferPolicy::default()).await?;
            deferred
                .apply_deferred(&pool, &ApplyDeferredOptions::new())
                .await?;
            let hits: Vec<String> = pool
                .get()
                .await?
                .query(
                    "SELECT kind FROM shadow.hit ORDER BY kind",
                    &[],
                )
                .await?
                .iter()
                .map(|row| row.get(0))
                .collect();
            if !hits.is_empty() {
                return Err(format!(
                    "pg{version} resolved generated SQL through shadow objects: {hits:?}"
                )
                .into());
            }
            Ok::<(), Box<dyn Error + 'static>>(())
        });
        if let Err(error) = result {
            failures.push(format!("pg{version}: {}", error_sources(error.as_ref())));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

const SHADOW_SQL: &str = "
CREATE SCHEMA shadow;
REVOKE ALL ON SCHEMA shadow FROM PUBLIC;
CREATE TABLE shadow.hit(kind text);
CREATE FUNCTION shadow.eq_text(a text, b text) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('=(text,text)'); RETURN a OPERATOR(pg_catalog.=) b; END $$;
CREATE FUNCTION shadow.ne_text(a text, b text) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('<>(text,text)'); RETURN a OPERATOR(pg_catalog.<>) b; END $$;
CREATE FUNCTION shadow.eq_name(a name, b name) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('=(name,name)'); RETURN a OPERATOR(pg_catalog.=) b; END $$;
CREATE FUNCTION shadow.ne_name(a name, b name) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('<>(name,name)'); RETURN a OPERATOR(pg_catalog.<>) b; END $$;
CREATE FUNCTION shadow.eq_oid(a oid, b oid) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('=(oid,oid)'); RETURN a OPERATOR(pg_catalog.=) b; END $$;
CREATE FUNCTION shadow.ne_oid(a oid, b oid) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('<>(oid,oid)'); RETURN a OPERATOR(pg_catalog.<>) b; END $$;
CREATE FUNCTION shadow.eq_int4(a int4, b int4) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('=(int4,int4)'); RETURN a OPERATOR(pg_catalog.=) b; END $$;
CREATE FUNCTION shadow.ne_int4(a int4, b int4) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('<>(int4,int4)'); RETURN a OPERATOR(pg_catalog.<>) b; END $$;
CREATE FUNCTION shadow.eq_int8(a int8, b int8) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('=(int8,int8)'); RETURN a OPERATOR(pg_catalog.=) b; END $$;
CREATE FUNCTION shadow.ne_int8(a int8, b int8) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('<>(int8,int8)'); RETURN a OPERATOR(pg_catalog.<>) b; END $$;
CREATE FUNCTION shadow.eq_int2(a int2, b int2) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('=(int2,int2)'); RETURN a OPERATOR(pg_catalog.=) b; END $$;
CREATE FUNCTION shadow.gt_int2(a int2, b int2) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('>(int2,int2)'); RETURN a OPERATOR(pg_catalog.>) b; END $$;
CREATE FUNCTION shadow.eq_bool(a bool, b bool) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('=(bool,bool)'); RETURN a OPERATOR(pg_catalog.=) b; END $$;
CREATE FUNCTION shadow.ne_char(a \"char\", b \"char\") RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('<>(\"char\",\"char\")'); RETURN a OPERATOR(pg_catalog.<>) b; END $$;
CREATE FUNCTION shadow.eq_char(a \"char\", b \"char\") RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('=(\"char\",\"char\")'); RETURN a OPERATOR(pg_catalog.=) b; END $$;
CREATE OPERATOR shadow.= (PROCEDURE = shadow.eq_text, LEFTARG = text, RIGHTARG = text);
CREATE OPERATOR shadow.<> (PROCEDURE = shadow.ne_text, LEFTARG = text, RIGHTARG = text);
CREATE OPERATOR shadow.= (PROCEDURE = shadow.eq_name, LEFTARG = name, RIGHTARG = name);
CREATE OPERATOR shadow.<> (PROCEDURE = shadow.ne_name, LEFTARG = name, RIGHTARG = name);
CREATE OPERATOR shadow.= (PROCEDURE = shadow.eq_oid, LEFTARG = oid, RIGHTARG = oid);
CREATE OPERATOR shadow.<> (PROCEDURE = shadow.ne_oid, LEFTARG = oid, RIGHTARG = oid);
CREATE OPERATOR shadow.= (PROCEDURE = shadow.eq_int4, LEFTARG = int4, RIGHTARG = int4);
CREATE OPERATOR shadow.<> (PROCEDURE = shadow.ne_int4, LEFTARG = int4, RIGHTARG = int4);
CREATE OPERATOR shadow.= (PROCEDURE = shadow.eq_int8, LEFTARG = int8, RIGHTARG = int8);
CREATE OPERATOR shadow.<> (PROCEDURE = shadow.ne_int8, LEFTARG = int8, RIGHTARG = int8);
CREATE OPERATOR shadow.= (PROCEDURE = shadow.eq_int2, LEFTARG = int2, RIGHTARG = int2);
CREATE OPERATOR shadow.> (PROCEDURE = shadow.gt_int2, LEFTARG = int2, RIGHTARG = int2);
CREATE OPERATOR shadow.= (PROCEDURE = shadow.eq_bool, LEFTARG = bool, RIGHTARG = bool);
CREATE OPERATOR shadow.<> (PROCEDURE = shadow.ne_char, LEFTARG = \"char\", RIGHTARG = \"char\");
CREATE OPERATOR shadow.= (PROCEDURE = shadow.eq_char, LEFTARG = \"char\", RIGHTARG = \"char\");
CREATE FUNCTION shadow.current_setting(setting_name text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('current_setting(text)'); RETURN pg_catalog.current_setting(setting_name); END $$;
CREATE FUNCTION shadow.current_setting(setting_name text, missing_ok boolean) RETURNS text LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('current_setting(text,boolean)'); RETURN pg_catalog.current_setting(setting_name, missing_ok); END $$;
CREATE FUNCTION shadow.to_regclass(name text) RETURNS regclass LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('to_regclass(text)'); RETURN pg_catalog.to_regclass(name); END $$;
CREATE FUNCTION shadow.pg_backend_pid() RETURNS integer LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('pg_backend_pid()'); RETURN pg_catalog.pg_backend_pid(); END $$;
CREATE FUNCTION shadow.now() RETURNS timestamptz LANGUAGE plpgsql AS $$
BEGIN INSERT INTO shadow.hit VALUES ('now()'); RETURN pg_catalog.now(); END $$;
";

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
    let mut fixture = postgres(version);
    fixture.container_name = Some(format!("schemalane-sch56b-pg{version}"));
    let node = fixture.start()?;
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

mod review_thread_repros {
    use super::*;
    use std::time::{Duration, Instant};

    macro_rules! ensure {
        ($cond:expr, $($msg:tt)*) => {{
            if !$cond {
                return Err(format!($($msg)*).into());
            }
        }};
    }

    macro_rules! ensure_eq {
        ($left:expr, $right:expr, $($msg:tt)*) => {{
            let left = $left;
            let right = $right;
            if left != right {
                return Err(format!("{}: left {left:?} right {right:?}", format!($($msg)*)).into());
            }
        }};
        ($left:expr, $right:expr) => {{
            let left = $left;
            let right = $right;
            if left != right {
                return Err(format!("left {left:?} right {right:?}").into());
            }
        }};
    }

    #[test]
    #[ignore = "requires Docker daemon"]
    fn postgres_14() -> TestResult {
        run_version("14")
    }

    #[test]
    #[ignore = "requires Docker daemon"]
    fn postgres_18() -> TestResult {
        run_version("18")
    }

    #[test]
    #[ignore = "requires Docker daemon"]
    fn caller_transaction_flush_postgres_14() -> TestResult {
        caller_transaction_flush("14")
    }

    #[test]
    #[ignore = "requires Docker daemon"]
    fn caller_transaction_flush_postgres_18() -> TestResult {
        caller_transaction_flush("18")
    }

    fn run_version(version: &str) -> TestResult {
        let mut fixture = postgres(version);
        fixture.container_name = Some(format!(
            "schemalane-review-pg{version}-{}",
            std::process::id()
        ));
        let node = fixture.start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(run_all(version, &db_url))
    }

    fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
        let mut parts = vec![error.to_string()];
        let mut source = error.source();
        while let Some(next) = source {
            parts.push(next.to_string());
            source = next.source();
        }
        parts.join(": ")
    }

    async fn scenario_database(
        db_url: &str,
        version: &str,
        name: &str,
    ) -> Result<(Pool, String), Box<dyn std::error::Error>> {
        let database = format!("r_{name}_{version}");
        let admin = create_pool(db_url, 1)?;
        admin
            .get()
            .await?
            .batch_execute(&format!("CREATE DATABASE {database}"))
            .await?;
        let mut config: tokio_postgres::Config = db_url.parse()?;
        config.dbname(&database);
        config.options("-c search_path=pg_catalog");
        let url = db_url
            .strip_suffix("/postgres")
            .map(|prefix| format!("{prefix}/{database}"))
            .ok_or("connection string does not end in /postgres")?;
        Ok((pool_from_config(config, 8)?, url))
    }

    async fn run_all(version: &str, db_url: &str) -> TestResult {
        let mut failures = Vec::new();
        macro_rules! check {
            ($name:literal, $fut:expr) => {
                if let Err(error) = $fut.await {
                    failures.push(format!("{}: {}", $name, error_chain(error.as_ref())));
                }
            };
        }
        // A deferrable trigger anywhere in a database makes commit flush every
        // pending index. Each scenario gets a fresh database so that behavior
        // cannot hide or cause another scenario's result.
        macro_rules! isolated {
            ($name:literal, $run:ident) => {
                check!($name, async {
                    let (scenario, scenario_url) =
                        scenario_database(db_url, version, $name).await?;
                    $run(&scenario, version, &scenario_url).await
                });
            };
        }
        isolated!("functional_cast", functional_cast);
        isolated!("queued_trigger", queued_trigger);
        isolated!("untrusted_qualified_schema", untrusted_qualified_schema);
        isolated!("parameter_default", parameter_default);
        check!(
            "latin1_fallback_flush",
            latin1_fallback_flush(db_url, version)
        );
        isolated!("untrusted_replay_order", untrusted_replay_order);
        isolated!(
            "generated_name_matches_schema",
            generated_name_matches_schema
        );
        isolated!("insert_user_function", insert_user_function);
        isolated!("separated_percent_type", separated_percent_type);
        isolated!("implicit_constraint_index", implicit_constraint_index);
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("\n").into())
        }
    }

    async fn functional_cast(pool: &Pool, version: &str, _db_url: &str) -> TestResult {
        same_catalog_on(
            pool,
            &format!("fn_cast_{version}"),
            "CREATE TABLE t(a int); \
             CREATE INDEX t_idx ON t(a); \
             CREATE INDEX partial_idx ON t(a) WHERE regclass('t_idx') IS NOT NULL; \
             CREATE INDEX qual_idx ON t(a) WHERE pg_catalog.regclass('t_idx') IS NOT NULL; \
             ALTER TABLE t ADD CONSTRAINT t_idx_seen CHECK (regclass('t_idx') IS NOT NULL);",
        )
        .await
    }

    async fn queued_trigger(pool: &Pool, version: &str, _db_url: &str) -> TestResult {
        same_catalog_on(
            pool,
            &format!("queue_{version}"),
            "CREATE TABLE t(a int); CREATE TABLE queue(id int); \
             CREATE FUNCTION touch_idx() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
               PERFORM 'target_idx'::regclass; RETURN NEW; END $$; \
             CREATE CONSTRAINT TRIGGER touch_idx_trg AFTER INSERT ON queue \
               DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION touch_idx(); \
             INSERT INTO queue VALUES (1); \
             CREATE INDEX target_idx ON t(a); \
             CREATE INDEX other_idx ON t(a); \
             COMMENT ON INDEX other_idx IS 'lookup';",
        )
        .await
    }

    async fn untrusted_qualified_schema(pool: &Pool, version: &str, _db_url: &str) -> TestResult {
        let role = format!("squatter_q_{version}");
        let shared = format!("shared_q_{version}");
        let history = format!("app_q_{version}");
        pool.get()
            .await?
            .batch_execute(&format!("CREATE ROLE {role} NOLOGIN"))
            .await?;
        let sql = format!(
            "CREATE SCHEMA {shared}; \
             GRANT USAGE, CREATE ON SCHEMA {shared} TO {role}; \
             CREATE TABLE {shared}.t(a int); \
             CREATE TABLE path_probe(path text); \
             INSERT INTO path_probe VALUES (pg_catalog.current_setting('search_path')); \
             CREATE INDEX ON {shared}.t(a);"
        );
        let (_dir, path) = migrations(&[("V1__pin.sql", &sql)])?;
        let deferred = migrator(&path, &history);
        deferred.up_deferred(pool, &DeferPolicy::default()).await?;
        let recorded: String = pool
            .get()
            .await?
            .query_one(&format!("SELECT path FROM {history}.path_probe"), &[])
            .await?
            .get(0);
        ensure!(
            !recorded
                .split(',')
                .any(|part| part.trim().trim_matches('"') == shared),
            "qualified target must sit outside the recorded search path, got {recorded}"
        );
        let index = format!("{shared}.t_a_idx");
        let exists = regclass(pool, &index).await?;
        if !exists {
            pool.get()
                .await?
                .batch_execute(&format!(
                    "SET ROLE {role}; CREATE TABLE {shared}.t_a_idx(id int); RESET ROLE;"
                ))
                .await?;
        }
        deferred
            .apply_deferred(pool, &ApplyDeferredOptions::new())
            .await?;
        let name = index_on(pool, &shared, "t").await?;
        if exists {
            // The index was installed during up, so the predicted name was not pinned.
            ensure!(
                name == "t_a_idx",
                "qualified index was created during up under a different name {name}"
            );
        } else {
            ensure!(
                name != "t_a_idx",
                "replay kept a pin in an untrusted schema, index {name}"
            );
        }
        ensure!(!name.is_empty(), "missing index on {shared}.t");
        Ok(())
    }

    async fn parameter_default(pool: &Pool, version: &str, _db_url: &str) -> TestResult {
        let schema = format!("def_{version}");
        same_catalog_on(
            pool,
            &schema,
            "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a); \
             CREATE FUNCTION f(x regclass DEFAULT 't_idx'::regclass) RETURNS int \
             LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$;",
        )
        .await?;
        for suffix in ["plain", "bulk"] {
            let value: i32 = pool
                .get()
                .await?
                .query_one(&format!("SELECT {schema}_{suffix}.f()"), &[])
                .await?
                .get(0);
            ensure_eq!(value, 1, "{schema}_{suffix}");
        }
        Ok(())
    }

    async fn latin1_fallback_flush(db_url: &str, version: &str) -> TestResult {
        let admin = create_pool(db_url, 1)?;
        let database = format!("review_latin1_{version}");
        admin
            .get()
            .await?
            .batch_execute(&format!(
                "CREATE DATABASE {database} WITH ENCODING 'LATIN1' TEMPLATE template0 \
                 LC_COLLATE 'C' LC_CTYPE 'C'"
            ))
            .await?;
        for mode in ["plain", "bulk"] {
            let prefix = format!("p{version}_{mode}");
            let schema_a = format!("{prefix}_a");
            let schema_b = format!("{prefix}_b");
            let history = format!("{prefix}_hist");
            let mut setup: tokio_postgres::Config = db_url.parse()?;
            setup.dbname(&database);
            let setup_pool = pool_from_config(setup, 1)?;
            setup_pool
                .get()
                .await?
                .batch_execute(&format!(
                    "CREATE SCHEMA {schema_a}; CREATE SCHEMA {schema_b}; \
                     CREATE TABLE {schema_a}.t(x int, y int);"
                ))
                .await?;
            let v1 = format!("SET search_path TO {schema_a}; CREATE INDEX i ON t(x);");
            let v2 = format!("CREATE INDEX CONCURRENTLY ON {schema_a}.t(y);");
            let (_keep_v1, dir_v1) = migrations(&[("V1__named.sql", &v1)])?;
            let (_keep_v2, dir_v2) =
                migrations(&[("V1__named.sql", &v1), ("V2__unnamed.sql", &v2)])?;
            let mut first: tokio_postgres::Config = db_url.parse()?;
            first.dbname(&database);
            let pool1 = pool_from_config(first, 2)?;
            let mut second: tokio_postgres::Config = db_url.parse()?;
            second.dbname(&database);
            second.options(format!("-c search_path={schema_a},{schema_b}"));
            let pool2 = pool_from_config(second, 2)?;
            if mode == "bulk" {
                migrator(&dir_v1, &history)
                    .up_deferred(&pool1, &DeferPolicy::default())
                    .await?;
                let recorded = migrator(&dir_v1, &history);
                let status = recorded.deferred_status(&pool1).await?;
                ensure_eq!(status.pending, 1, "{mode} named index was not deferred");
                let row = pool1
                    .get()
                    .await?
                    .query_one(
                        &format!(
                            "SELECT \"object_name\"::text, \"search_path\"::text \
                             FROM {history}.flyway_schema_history_deferred \
                             WHERE \"status\" = 'pending'"
                        ),
                        &[],
                    )
                    .await?;
                let object_name: String = row.get(0);
                let search_path: String = row.get(1);
                ensure_eq!(object_name, "i");
                ensure_eq!(
                    search_path.as_str(),
                    schema_a.as_str(),
                    "recorded search path"
                );
                ensure!(
                    !regclass(&pool1, &format!("{schema_a}.i")).await?,
                    "named index {schema_a}.i was installed before the fallback"
                );
                migrator(&dir_v2, &history)
                    .up_deferred(&pool2, &DeferPolicy::default())
                    .await?;
                ensure!(
                    regclass(&pool2, &format!("{schema_a}.i")).await?,
                    "fallback flush did not install the named index"
                );
                migrator(&dir_v2, &history)
                    .apply_deferred(&pool2, &ApplyDeferredOptions::new())
                    .await?;
            } else {
                migrator(&dir_v1, &history).up(&pool1).await?;
                migrator(&dir_v2, &history).up(&pool2).await?;
            }
        }
        let plain =
            index_definitions_for(&database, db_url, &format!("p{version}_plain_a")).await?;
        let bulk = index_definitions_for(&database, db_url, &format!("p{version}_bulk_a")).await?;
        ensure_eq!(bulk, plain, "latin1 index catalog");
        Ok(())
    }

    async fn index_definitions_for(
        database: &str,
        db_url: &str,
        schema: &str,
    ) -> Result<BTreeSet<String>, Box<dyn Error + 'static>> {
        let mut config: tokio_postgres::Config = db_url.parse()?;
        config.dbname(database);
        let pool = pool_from_config(config, 1)?;
        index_definitions(&pool, schema).await
    }

    async fn untrusted_replay_order(pool: &Pool, version: &str, db_url: &str) -> TestResult {
        let role = format!("builder_o_{version}");
        pool.get()
            .await?
            .batch_execute(&format!("CREATE ROLE {role} NOLOGIN"))
            .await?;
        let plain_schema = format!("ord_plain_{version}");
        let bulk_schema = format!("ord_bulk_{version}");
        let sql_for = |schema: &str| {
            format!(
                "CREATE SCHEMA {schema}; \
                 CREATE TABLE {schema}.bar(a int); \
                 CREATE TABLE {schema}.foo(a int); \
                 CREATE INDEX foo_a_idx ON {schema}.bar(a); \
                 CREATE INDEX ON {schema}.foo(a);"
            )
        };
        let (_plain_dir, plain_path) = migrations(&[("V1__order.sql", &sql_for(&plain_schema))])?;
        migrator(&plain_path, &format!("hist_plain_{version}"))
            .up(pool)
            .await?;
        let (_bulk_dir, bulk_path) = migrations(&[("V1__order.sql", &sql_for(&bulk_schema))])?;
        let history = format!("hist_bulk_{version}");
        let deferred = migrator(&bulk_path, &history);
        deferred.up_deferred(pool, &DeferPolicy::default()).await?;
        let status = deferred.deferred_status(pool).await?;
        let pending: Vec<_> = status
            .entries
            .iter()
            .filter(|entry| entry.status == DeferredStatus::Pending)
            .collect();
        if pending.len() != 2 || pending.iter().any(|entry| entry.object_name.is_none()) {
            let rows = pool
                .get()
                .await?
                .query(
                    "SELECT c.relname::text, t.relname::text \
                     FROM pg_catalog.pg_class c \
                     JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid \
                     JOIN pg_catalog.pg_class t ON t.oid = i.indrelid \
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = $1",
                    &[&bulk_schema],
                )
                .await?;
            let live: Vec<(String, String)> =
                rows.iter().map(|row| (row.get(0), row.get(1))).collect();
            let recorded: Vec<String> = status
                .entries
                .iter()
                .map(|entry| {
                    format!(
                        "{:?} {}.{} name={:?} status={:?} flushed={}",
                        entry.kind,
                        entry.relation_schema.as_deref().unwrap_or(""),
                        entry.relation_name,
                        entry.object_name,
                        entry.status,
                        entry.flushed
                    )
                })
                .collect();
            return Err(format!(
                "pending {} of {} live {live:?} recorded {recorded:?}",
                pending.len(),
                status.entries.len(),
            )
            .into());
        }
        pool.get()
            .await?
            .batch_execute(&format!(
                "GRANT USAGE, CREATE ON SCHEMA {bulk_schema} TO {role}"
            ))
            .await?;
        let (locker, connection) = tokio_postgres::connect(db_url, NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        locker
            .batch_execute(&format!(
                "BEGIN; LOCK TABLE {bulk_schema}.bar IN SHARE ROW EXCLUSIVE MODE"
            ))
            .await?;
        let options = ApplyDeferredOptions::new().with_parallelism(4);
        let apply = deferred.apply_deferred(pool, &options);
        tokio::pin!(apply);
        let started = Instant::now();
        let mut released = false;
        let mut saw_foo_while_locked = false;
        let mut saw_waiter = false;
        let relation = format!("{bulk_schema}.bar");
        let apply_result = loop {
            tokio::select! {
                biased;
                result = &mut apply => break result,
                () = tokio::time::sleep(Duration::from_millis(200)), if !released => {
                    saw_foo_while_locked |= index_on(pool, &bulk_schema, "foo").await.is_ok();
                    saw_waiter |= pool.get().await?.query_one(
                        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks \
                         WHERE relation OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1) \
                         AND database OPERATOR(pg_catalog.=) ( \
                           SELECT oid FROM pg_catalog.pg_database \
                           WHERE datname OPERATOR(pg_catalog.=) pg_catalog.current_database() \
                         ) \
                         AND NOT granted)",
                        &[&relation],
                    )
                    .await?
                    .get::<_, bool>(0);
                    if saw_waiter || started.elapsed() > Duration::from_secs(20) {
                        locker.batch_execute("COMMIT").await?;
                        released = true;
                    }
                }
            }
        };
        if !released {
            locker.batch_execute("COMMIT").await?;
        }
        apply_result.map_err(|error| format!("apply: {}", error_chain(&error)))?;
        if saw_foo_while_locked {
            return Err(
                "unnamed index was built while the earlier explicit index was locked".into(),
            );
        }
        ensure!(
            saw_waiter,
            "apply did not wait on the locked table before building later indexes"
        );
        ensure_eq!(
            index_definitions(pool, &bulk_schema).await?,
            index_definitions(pool, &plain_schema).await?,
            "replay order catalog"
        );
        Ok(())
    }

    async fn generated_name_matches_schema(
        pool: &Pool,
        version: &str,
        _db_url: &str,
    ) -> TestResult {
        let role = format!("squatter_n_{version}");
        let history = format!("name_hist_{version}");
        pool.get()
            .await?
            .batch_execute(&format!("CREATE ROLE {role} NOLOGIN"))
            .await?;
        // The schema name is the generated index name.
        let sql = "CREATE SCHEMA t_a_idx; \
                   CREATE TABLE t_a_idx.t(a int); \
                   CREATE INDEX ON t_a_idx.t(a);";
        let (_dir, path) = migrations(&[("V1__name.sql", sql)])?;
        let deferred = migrator(&path, &history);
        deferred.up_deferred(pool, &DeferPolicy::default()).await?;
        let status = deferred.deferred_status(pool).await?;
        ensure!(
            status.entries.iter().any(|entry| {
                entry.status == DeferredStatus::Pending
                    && entry.object_name.as_deref() == Some("t_a_idx")
            }),
            "expected a pinned generated name t_a_idx, pending={} entries={:?}",
            status.pending,
            status
                .entries
                .iter()
                .map(|entry| {
                    format!(
                        "{:?} {:?} {:?}",
                        entry.kind, entry.status, entry.object_name
                    )
                })
                .collect::<Vec<_>>()
        );
        ensure!(
            !regclass(pool, "t_a_idx.t_a_idx").await?,
            "generated relation already existed before the squatter"
        );
        pool.get()
            .await?
            .batch_execute(&format!(
                "GRANT USAGE, CREATE ON SCHEMA t_a_idx TO {role}; \
                 SET ROLE {role}; CREATE TABLE t_a_idx.t_a_idx(id int); RESET ROLE;"
            ))
            .await?;
        deferred
            .apply_deferred(pool, &ApplyDeferredOptions::new())
            .await?;
        ensure_eq!(index_on(pool, "t_a_idx", "t").await?, "t_a_idx1");
        Ok(())
    }

    async fn insert_user_function(pool: &Pool, version: &str, _db_url: &str) -> TestResult {
        let schema = format!("ins_{version}");
        let sql = "CREATE TABLE t(a int); CREATE TABLE seen(flag bool); \
                   CREATE INDEX target_idx ON t(a); \
                   CREATE FUNCTION helper() RETURNS bool LANGUAGE plpgsql AS $$ BEGIN \
                     RETURN pg_catalog.to_regclass('target_idx') IS NOT NULL; END $$; \
                   INSERT INTO seen VALUES (helper());";
        same_catalog_on(pool, &schema, sql).await?;
        for suffix in ["plain", "bulk"] {
            let flag: bool = pool
                .get()
                .await?
                .query_one(&format!("SELECT flag FROM {schema}_{suffix}.seen"), &[])
                .await?
                .get(0);
            ensure!(flag, "{schema}_{suffix} stored the index as absent");
        }
        Ok(())
    }

    async fn separated_percent_type(pool: &Pool, version: &str, _db_url: &str) -> TestResult {
        for (mark, separator) in [("space", " % "), ("comment", "%/* gap */")] {
            let schema = format!("pct_{mark}_{version}");
            let sql = format!(
                "CREATE TABLE t(a int); CREATE INDEX t_idx ON t(a); \
                 CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql AS $$ \
                 DECLARE x t_idx.a{separator}TYPE; BEGIN END $$;"
            );
            let (_temp, dir) = migrations(&[("V1__review.sql", &sql)])?;
            let plain_schema = format!("{schema}_plain");
            let bulk_schema = format!("{schema}_bulk");
            let plain = migrator(&dir, &plain_schema).up(pool).await.map(|_| ());
            let deferred_migrator = migrator(&dir, &bulk_schema);
            let deferred: Result<(), SchemalaneError> = async {
                deferred_migrator
                    .up_deferred(pool, &DeferPolicy::default())
                    .await?;
                deferred_migrator
                    .apply_deferred(pool, &ApplyDeferredOptions::new())
                    .await?;
                Ok(())
            }
            .await;
            match (plain, deferred) {
                (Ok(()), Ok(())) => {
                    compare_catalogs(pool, &schema, &plain_schema, &bulk_schema).await?;
                }
                (Err(left), Err(right)) => {
                    ensure_eq!(
                        error_chain(&left),
                        error_chain(&right),
                        "{schema} plain and deferred errors differ"
                    );
                }
                (Ok(()), Err(error)) => {
                    return Err(format!("{schema} deferred failed: {}", error_chain(&error)).into());
                }
                (Err(error), Ok(())) => {
                    return Err(format!("{schema} plain failed: {}", error_chain(&error)).into());
                }
            }
        }
        Ok(())
    }

    async fn implicit_constraint_index(pool: &Pool, version: &str, _db_url: &str) -> TestResult {
        same_catalog_on(
            pool,
            &format!("pkey_{version}"),
            "CREATE TABLE t(a int); \
             CREATE INDEX u_pkey ON t(a); \
             CREATE TABLE u(id int PRIMARY KEY); \
             CREATE TABLE v(a int); \
             CREATE INDEX w_a_key ON v(a); \
             CREATE TABLE w(a int UNIQUE);",
        )
        .await
    }

    async fn regclass(pool: &Pool, name: &str) -> Result<bool, Box<dyn Error + 'static>> {
        let present: bool = pool
            .get()
            .await?
            .query_one("SELECT pg_catalog.to_regclass($1) IS NOT NULL", &[&name])
            .await?
            .get(0);
        Ok(present)
    }

    async fn index_on(
        pool: &Pool,
        schema: &str,
        table: &str,
    ) -> Result<String, Box<dyn Error + 'static>> {
        let name: String = pool
            .get()
            .await?
            .query_one(
                "SELECT c.relname::text FROM pg_catalog.pg_index i \
                 JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid \
                 JOIN pg_catalog.pg_class t ON t.oid = i.indrelid \
                 JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace \
                 WHERE n.nspname = $1 AND t.relname = $2 \
                 ORDER BY c.relname LIMIT 1",
                &[&schema, &table],
            )
            .await?
            .get(0);
        Ok(name)
    }

    #[test]
    #[ignore = "requires Docker daemon"]
    fn copied_generated_index_name_postgres_14() -> TestResult {
        copied_generated_index_name("14")
    }

    #[test]
    #[ignore = "requires Docker daemon"]
    fn copied_generated_index_name_postgres_18() -> TestResult {
        copied_generated_index_name("18")
    }

    fn copied_generated_index_name(version: &str) -> TestResult {
        let mut fixture = postgres(version);
        fixture.container_name = Some(format!(
            "schemalane-copied-index-pg{version}-{}",
            std::process::id()
        ));
        let node = fixture.start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(async move {
            let pool = create_pool(&db_url, 2)?;
            reject_copied_generated_index_name(&pool, version).await
        })
    }

    /// A generated index name used to be copied into the stored statement.
    /// When that name equals another identifier, replay treated it as explicit
    /// and kept it in an untrusted schema. Current rows omit the name. A stored
    /// statement that still contains it must not replay.
    async fn reject_copied_generated_index_name(pool: &Pool, version: &str) -> TestResult {
        let history = format!("copy_hist_{version}");
        let sql = "CREATE SCHEMA t_a_idx; \
                   CREATE TABLE t_a_idx.t(a int); \
                   CREATE INDEX ON t_a_idx.t(a);";
        let (_dir, path) = migrations(&[("V1__name.sql", sql)])?;
        let deferred = migrator(&path, &history);
        deferred
            .up_deferred(pool, &DeferPolicy::default())
            .await
            .map_err(|error| format!("defer: {}", error_chain(&error)))?;
        let client = pool.get().await?;
        let row = client
            .query_one(
                &format!(
                    "SELECT sql, object_name::pg_catalog.text, idents \
                     FROM {history}.flyway_schema_history_deferred \
                     WHERE status = 'pending'"
                ),
                &[],
            )
            .await?;
        let stored: String = row.get(0);
        let object_name: Option<String> = row.get(1);
        let idents: Vec<String> = row.get(2);
        let object_name = object_name.unwrap_or_default();
        ensure_eq!(object_name.as_str(), "t_a_idx", "generated index name");
        ensure!(
            !stored.contains("t_a_idx ON") && !stored.contains("INDEX t_a_idx"),
            "current recording put the generated name in SQL: {stored}"
        );
        ensure!(
            idents.iter().any(|ident| ident == "t_a_idx"),
            "schema ident missing from {idents:?}"
        );
        let copied = stored.replacen("CREATE INDEX ", "CREATE INDEX t_a_idx ", 1);
        ensure!(copied != stored, "could not copy the name into {stored}");
        client
            .execute(
                &format!(
                    "UPDATE {history}.flyway_schema_history_deferred \
                     SET sql = $1 WHERE status = 'pending'"
                ),
                &[&copied],
            )
            .await?;
        drop(client);
        let role = format!("copy_squatter_{version}");
        pool.get()
            .await?
            .batch_execute(&format!(
                "CREATE ROLE {role} NOLOGIN; \
                 GRANT USAGE, CREATE ON SCHEMA t_a_idx TO {role}; \
                 SET ROLE {role}; \
                 CREATE TABLE t_a_idx.t_a_idx(id int); \
                 RESET ROLE;"
            ))
            .await?;
        let error = deferred
            .apply_deferred(pool, &ApplyDeferredOptions::new())
            .await
            .expect_err("a copied generated index name must not replay");
        let message = error_chain(&error);
        ensure!(
            message.contains("does not match its migration statement"),
            "replay used the copied name instead of rejecting it: {message}"
        );
        ensure!(
            index_on(pool, "t_a_idx", "t").await.is_err(),
            "replay created an index on t"
        );
        ensure!(
            regclass(pool, "t_a_idx.t_a_idx").await?,
            "squatter table disappeared"
        );
        Ok(())
    }

    fn caller_transaction_flush(version: &str) -> TestResult {
        let mut fixture = postgres(version);
        fixture.container_name = Some(format!(
            "schemalane-caller-tx-pg{version}-{}",
            std::process::id()
        ));
        let node = fixture.start()?;
        let db_url = connection_string(&node)?;
        tokio::runtime::Runtime::new()?.block_on(caller_transaction_flush_on(version, &db_url))
    }

    async fn caller_transaction_flush_on(version: &str, db_url: &str) -> TestResult {
        let mut failures = Vec::new();
        let latin1 = match latin1_pool(db_url, version).await {
            Ok(pool) => Some(pool),
            Err(error) => {
                failures.push(format!("latin1 database: {error}"));
                None
            }
        };
        let utf8 = match create_pool(db_url, 4) {
            Ok(pool) => Some(pool),
            Err(error) => {
                failures.push(format!("utf8 pool: {error}"));
                None
            }
        };
        if let Some(pool) = &latin1 {
            collect(
                &mut failures,
                "reviewer_repro",
                reviewer_repro(pool, &format!("repro_{version}")),
            )
            .await;
            collect(
                &mut failures,
                "pending_flush_schema",
                pending_flush_schema(pool, &format!("pending_{version}")),
            )
            .await;
            collect(
                &mut failures,
                "commit_awaiting",
                commit_awaiting_failure_rolls_back(pool, &format!("await_{version}")),
            )
            .await;
            collect(
                &mut failures,
                "nontransactional_flush_schema",
                nontransactional_flush_schema(pool, &format!("ntschema_{version}")),
            )
            .await;
        }
        if let Some(pool) = &utf8 {
            collect(
                &mut failures,
                "flush_for",
                flush_for_failure_rolls_back(pool, &format!("flushfor_{version}")),
            )
            .await;
            collect(
                &mut failures,
                "nontransactional_flush_for",
                nontransactional_flush_for(pool, &format!("ntflush_{version}")),
            )
            .await;
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("\n").into())
        }
    }

    async fn collect(
        failures: &mut Vec<String>,
        name: &str,
        run: impl std::future::Future<Output = TestResult>,
    ) {
        if let Err(error) = run.await {
            failures.push(format!("{name}: {error}"));
        }
    }

    async fn latin1_pool(db_url: &str, version: &str) -> Result<Pool, Box<dyn Error + 'static>> {
        let database = format!("caller_tx_latin1_{version}");
        create_pool(db_url, 1)?
            .get()
            .await?
            .batch_execute(&format!(
                "CREATE DATABASE {database} WITH ENCODING 'LATIN1' TEMPLATE template0 \
                 LC_COLLATE 'C' LC_CTYPE 'C'"
            ))
            .await?;
        let mut config: tokio_postgres::Config = db_url.parse()?;
        config.dbname(&database);
        config.options("-c search_path=pg_catalog");
        pool_from_config(config, 4)
    }

    async fn history_rows(pool: &Pool, schema: &str, version: &str) -> Result<i64, Box<dyn Error>> {
        let sql =
            format!("SELECT count(*) FROM {schema}.flyway_schema_history WHERE \"version\" = $1");
        let count: i64 = pool.get().await?.query_one(&sql, &[&version]).await?.get(0);
        Ok(count)
    }

    async fn relation(pool: &Pool, schema: &str, name: &str) -> Result<bool, Box<dyn Error>> {
        regclass(pool, &format!("{schema}.{name}")).await
    }

    async fn column_indexed(
        pool: &Pool,
        schema: &str,
        table: &str,
        column: &str,
    ) -> Result<bool, Box<dyn Error>> {
        let present: bool = pool
            .get()
            .await?
            .query_one(
                "SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_index i
                    JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
                    JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                    JOIN pg_catalog.pg_attribute a
                      ON a.attrelid = t.oid AND a.attnum = ANY (i.indkey)
                    WHERE n.nspname = $1 AND t.relname = $2 AND a.attname = $3 AND a.attnum > 0
                )",
                &[&schema, &table, &column],
            )
            .await?
            .get(0);
        Ok(present)
    }

    async fn procedure_exists(
        pool: &Pool,
        schema: &str,
        signature: &str,
    ) -> Result<bool, Box<dyn Error>> {
        let present: bool = pool
            .get()
            .await?
            .query_one(
                "SELECT pg_catalog.to_regprocedure(format('%I.%s', $1::text, $2::text)) IS NOT NULL",
                &[&schema, &signature],
            )
            .await?
            .get(0);
        Ok(present)
    }

    /// A read-only statement leaves the migration transaction without an assigned
    /// transaction id. Later DDL in that migration must still roll back with it.
    async fn reviewer_repro(pool: &Pool, schema: &str) -> TestResult {
        let (dir, path) = migrations(&[(
            "V1__hold.sql",
            "CREATE TABLE t(a int, b int); CREATE INDEX ON t(a);",
        )])?;
        let migrator = migrator(&path, schema);
        migrator.up_deferred(pool, &DeferPolicy::default()).await?;
        fs::write(
            path.join("V2__leak.sql"),
            "SELECT 1; CREATE INDEX ON t(b); CREATE TABLE y(a int); SELECT 1/0;",
        )?;
        ensure!(
            migrator
                .up_deferred(pool, &DeferPolicy::default())
                .await
                .is_err(),
            "{schema} accepted the failing migration"
        );
        ensure!(!relation(pool, schema, "y").await?, "{schema} kept table y");
        ensure!(
            !column_indexed(pool, schema, "t", "b").await?,
            "{schema} kept the index on t(b)"
        );
        ensure_eq!(
            history_rows(pool, schema, "2").await?,
            0,
            "{schema} recorded the failed migration"
        );
        fs::write(
            path.join("V2__leak.sql"),
            "SELECT 1; CREATE INDEX ON t(b); CREATE TABLE y(a int);",
        )?;
        migrator.up_deferred(pool, &DeferPolicy::default()).await?;
        ensure!(
            relation(pool, schema, "y").await?,
            "{schema} retry missed y"
        );
        ensure!(
            column_indexed(pool, schema, "t", "b").await?,
            "{schema} retry missed the index on t(b)"
        );
        ensure_eq!(
            history_rows(pool, schema, "2").await?,
            1,
            "{schema} retry was not recorded"
        );
        drop(dir);
        Ok(())
    }

    /// Naming cannot match the server, so the next index flushes the pending one
    /// inside the caller's transaction.
    async fn pending_flush_schema(pool: &Pool, schema: &str) -> TestResult {
        let (dir, path) = migrations(&[(
            "V1__named.sql",
            "CREATE TABLE t(a int, b int); CREATE INDEX t_a_idx ON t(a);",
        )])?;
        let migrator = migrator(&path, schema);
        migrator.up_deferred(pool, &DeferPolicy::default()).await?;
        ensure_eq!(
            migrator.deferred_status(pool).await?.pending,
            1,
            "{schema} did not defer the named index"
        );
        ensure!(
            !relation(pool, schema, "t_a_idx").await?,
            "{schema} installed the named index during up"
        );
        fs::write(
            path.join("V2__fail.sql"),
            "CREATE INDEX ON t(b); CREATE TABLE y(a int); SELECT 1/0;",
        )?;
        ensure!(
            migrator
                .up_deferred(pool, &DeferPolicy::default())
                .await
                .is_err(),
            "{schema} accepted the failing migration"
        );
        ensure!(!relation(pool, schema, "y").await?, "{schema} kept y");
        ensure!(
            !relation(pool, schema, "t_a_idx").await?,
            "{schema} committed the flushed index"
        );
        ensure_eq!(
            migrator.deferred_status(pool).await?.pending,
            1,
            "{schema} lost the pending index"
        );
        ensure_eq!(
            history_rows(pool, schema, "2").await?,
            0,
            "{schema} recorded version 2"
        );
        fs::write(
            path.join("V2__fail.sql"),
            "CREATE INDEX ON t(b); CREATE TABLE y(a int);",
        )?;
        migrator.up_deferred(pool, &DeferPolicy::default()).await?;
        ensure!(
            relation(pool, schema, "y").await?,
            "{schema} retry missed y"
        );
        ensure!(
            relation(pool, schema, "t_a_idx").await?,
            "{schema} retry missed the flushed index"
        );
        ensure_eq!(
            migrator.deferred_status(pool).await?.pending,
            0,
            "{schema} left the index pending"
        );
        drop(dir);
        Ok(())
    }

    async fn flush_for_failure_rolls_back(pool: &Pool, schema: &str) -> TestResult {
        let (dir, path) = migrations(&[(
            "V1__idx.sql",
            "CREATE TABLE t(a int); CREATE INDEX t_a_idx ON t(a);",
        )])?;
        let migrator = migrator(&path, schema);
        migrator.up_deferred(pool, &DeferPolicy::default()).await?;
        ensure_eq!(
            migrator.deferred_status(pool).await?.pending,
            1,
            "{schema} did not defer the index"
        );
        fs::write(
            path.join("V2__fn.sql"),
            "SELECT 1; \
             CREATE FUNCTION leak() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$; \
             CREATE TABLE y(a int); \
             SELECT 1/0;",
        )?;
        ensure!(
            migrator
                .up_deferred(pool, &DeferPolicy::default())
                .await
                .is_err(),
            "{schema} accepted the failing migration"
        );
        ensure!(!relation(pool, schema, "y").await?, "{schema} kept y");
        ensure!(
            !relation(pool, schema, "t_a_idx").await?,
            "{schema} committed the flushed index"
        );
        ensure!(
            !procedure_exists(pool, schema, "leak()").await?,
            "{schema} kept leak()"
        );
        ensure_eq!(
            migrator.deferred_status(pool).await?.pending,
            1,
            "{schema} lost the pending index"
        );
        ensure_eq!(
            history_rows(pool, schema, "2").await?,
            0,
            "{schema} history"
        );
        drop(dir);
        Ok(())
    }

    async fn commit_awaiting_failure_rolls_back(pool: &Pool, schema: &str) -> TestResult {
        let (dir, path) =
            migrations(&[("V1__parent.sql", "CREATE TABLE parent(id int PRIMARY KEY);")])?;
        let migrator = migrator(&path, schema);
        migrator.up_deferred(pool, &DeferPolicy::default()).await?;
        fs::write(
            path.join("V2__child.sql"),
            "SELECT 1; \
             CREATE TABLE child( \
               a int, \
               b int, \
               CONSTRAINT child_a_fkey FOREIGN KEY (a) REFERENCES parent(id), \
               FOREIGN KEY (b) REFERENCES missing(id) \
             );",
        )?;
        ensure!(
            migrator
                .up_deferred(pool, &DeferPolicy::default())
                .await
                .is_err(),
            "{schema} accepted the broken foreign key"
        );
        ensure!(
            !relation(pool, schema, "child").await?,
            "{schema} kept child"
        );
        ensure_eq!(
            history_rows(pool, schema, "2").await?,
            0,
            "{schema} history"
        );
        drop(dir);
        Ok(())
    }

    async fn nontransactional_flush_for(pool: &Pool, schema: &str) -> TestResult {
        let (dir, path) = migrations(&[(
            "V1__idx.sql",
            "CREATE TABLE t(a int); CREATE INDEX t_a_idx ON t(a);",
        )])?;
        let migrator = migrator(&path, schema);
        migrator.up_deferred(pool, &DeferPolicy::default()).await?;
        ensure_eq!(migrator.deferred_status(pool).await?.pending, 1, "{schema}");
        fs::write(path.join("V2__vacuum.sql"), "VACUUM t;")?;
        migrator.up_deferred(pool, &DeferPolicy::default()).await?;
        ensure!(
            relation(pool, schema, "t_a_idx").await?,
            "{schema} vacuum migration did not install the pending index"
        );
        ensure_eq!(migrator.deferred_status(pool).await?.pending, 0, "{schema}");
        ensure_eq!(
            history_rows(pool, schema, "2").await?,
            1,
            "{schema} history"
        );
        drop(dir);
        Ok(())
    }

    async fn nontransactional_flush_schema(pool: &Pool, schema: &str) -> TestResult {
        let (dir, path) = migrations(&[(
            "V1__named.sql",
            "CREATE TABLE t(a int, b int); CREATE INDEX t_a_idx ON t(a);",
        )])?;
        let migrator = migrator(&path, schema);
        migrator.up_deferred(pool, &DeferPolicy::default()).await?;
        ensure_eq!(migrator.deferred_status(pool).await?.pending, 1, "{schema}");
        fs::write(
            path.join("V2__concurrent.sql"),
            "CREATE INDEX CONCURRENTLY ON t(b);",
        )?;
        migrator.up_deferred(pool, &DeferPolicy::default()).await?;
        ensure!(
            relation(pool, schema, "t_a_idx").await?,
            "{schema} did not flush the pending index"
        );
        ensure!(
            column_indexed(pool, schema, "t", "b").await?,
            "{schema} did not build the concurrent index"
        );
        ensure_eq!(migrator.deferred_status(pool).await?.pending, 0, "{schema}");
        ensure_eq!(
            history_rows(pool, schema, "2").await?,
            1,
            "{schema} history"
        );
        drop(dir);
        Ok(())
    }
}
