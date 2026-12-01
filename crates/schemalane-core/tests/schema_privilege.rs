//! Startup must not require CREATE once the schema and history already exist.

use std::error::Error;
use std::fs;
use std::path::Path;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{SchemalaneConfig, SchemalaneError, SchemalaneMigrator};
use tempfile::TempDir;
use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{ImageExt, runners::SyncRunner},
};
use tokio_postgres::NoTls;

const SLOW_CATALOG: &str = "\
CREATE OR REPLACE FUNCTION slow_catalog_race_fn() RETURNS event_trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    PERFORM pg_catalog.pg_sleep(0.5);
END;
$fn$;
CREATE EVENT TRIGGER slow_catalog_race ON ddl_command_start
WHEN TAG IN ('CREATE SCHEMA', 'CREATE TABLE', 'CREATE INDEX')
EXECUTE FUNCTION slow_catalog_race_fn();";

const DROP_SLOW_CATALOG: &str = "\
DROP EVENT TRIGGER IF EXISTS slow_catalog_race;
DROP FUNCTION IF EXISTS slow_catalog_race_fn();";

#[test]
#[ignore = "requires Docker daemon"]
fn unprivileged_start_checks_catalogs_before_create() -> Result<(), Box<dyn Error>> {
    for version in ["18", "19"] {
        let node = Postgres::default()
            .with_tag(version)
            .with_container_name(format!("schemalane-schema-exists-{version}"))
            .start()?;
        let host = node.get_host()?;
        let port = node.get_host_port_ipv4(5432)?;
        let admin_url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
        tokio::runtime::Runtime::new()?.block_on(scenario(&admin_url, version))?;
    }
    Ok(())
}

async fn scenario(admin_url: &str, version: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 8)?;
    admin
        .get()
        .await?
        .batch_execute("CREATE ROLE app_runner LOGIN PASSWORD 'runner'")
        .await?;
    let runner_url = admin_url.replace("postgres:postgres@", "app_runner:runner@");
    let runner = pool(&runner_url, 2)?;

    nothing_to_apply(&admin, &runner)
        .await
        .map_err(|error| postgres_error(version, error))?;
    missing_schema_requires_create(&admin, &runner)
        .await
        .map_err(|error| postgres_error(version, error))?;
    pending_migration_leaves_no_partial_state(&admin, &runner)
        .await
        .map_err(|error| postgres_error(version, error))?;
    serialized_runners_create_once(&admin)
        .await
        .map_err(|error| postgres_error(version, error))?;
    catalog_race_creates_once(&admin)
        .await
        .map_err(|error| postgres_error(version, error))?;
    Ok(())
}

fn postgres_error(version: &str, error: impl std::fmt::Display) -> Box<dyn Error> {
    std::io::Error::other(format!("postgres {version}: {error}")).into()
}

async fn nothing_to_apply(admin: &Pool, runner: &Pool) -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = configured("applied", dir.path());
    assert_eq!(migrator.up(admin).await?.applied.len(), 1);
    admin
        .get()
        .await?
        .batch_execute(
            "GRANT USAGE ON SCHEMA applied TO app_runner;
             GRANT SELECT ON TABLE applied.flyway_schema_history TO app_runner;
             GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE applied.items TO app_runner;",
        )
        .await?;
    let grants: (bool, bool, bool, bool, bool) = {
        let client = runner.get().await?;
        let row = client
            .query_one(
                "SELECT has_schema_privilege(current_user, 'applied', 'USAGE'),
                        has_schema_privilege(current_user, 'applied', 'CREATE'),
                        has_table_privilege(current_user, 'applied.flyway_schema_history', 'SELECT'),
                        has_table_privilege(current_user, 'applied.flyway_schema_history', 'INSERT'),
                        has_table_privilege(current_user, 'applied.items', 'INSERT')",
                &[],
            )
            .await?;
        (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4))
    };
    assert_eq!(grants, (true, false, true, false, true));

    let report = migrator.up(runner).await?;
    assert!(
        report.applied.is_empty(),
        "nothing to apply, applied {:?}",
        report.applied
    );
    assert_eq!(report.skipped, 1);
    let status = migrator.validate(runner).await?;
    assert_eq!(status.summary.pending, 0);
    assert_eq!(status.summary.success, 1);
    assert_eq!(status.summary.checksum_mismatch, 0);

    let drift_dir = TempDir::new()?;
    fs::write(
        drift_dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int); -- changed\n",
    )?;
    let drift = configured("applied", drift_dir.path());
    let error = drift
        .up(runner)
        .await
        .expect_err("checksum must still be checked");
    assert!(
        matches!(error, SchemalaneError::Drift(ref message) if message.contains("checksum")),
        "{error}"
    );
    assert_eq!(history_rows(admin, "applied").await?, 1);
    Ok(())
}

async fn missing_schema_requires_create(admin: &Pool, runner: &Pool) -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let privileged = configured("created", dir.path());
    assert_eq!(privileged.up(admin).await?.applied.len(), 1);
    assert!(schema_present(admin, "created").await?);
    assert!(relation_present(admin, "created.flyway_schema_history").await?);
    assert!(relation_present(admin, "created.flyway_schema_history_s_idx").await?);

    let absent = configured("absent", dir.path());
    let error = absent
        .up(runner)
        .await
        .expect_err("missing schema without CREATE");
    let text = error.to_string();
    match error {
        SchemalaneError::InsufficientPrivilege {
            privilege,
            ref object,
            ref message,
            ..
        } => {
            assert_eq!(privilege, "CREATE");
            assert!(object.contains("absent"), "{object}");
            assert!(message.contains("permission denied"), "{message}");
        }
        other => panic!("expected missing CREATE privilege, got {other}"),
    }
    assert!(text.contains("CREATE"), "{text}");
    assert!(text.contains("permission denied"), "{text}");
    assert!(!schema_present(admin, "absent").await?);
    Ok(())
}

async fn pending_migration_leaves_no_partial_state(
    admin: &Pool,
    runner: &Pool,
) -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = configured("pending", dir.path());
    assert_eq!(migrator.up(admin).await?.applied.len(), 1);
    admin
        .get()
        .await?
        .batch_execute(
            "GRANT USAGE ON SCHEMA pending TO app_runner;
             GRANT SELECT ON TABLE pending.flyway_schema_history TO app_runner;
             GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE pending.items TO app_runner;",
        )
        .await?;
    fs::write(
        dir.path().join("V2__secret.sql"),
        "CREATE TABLE secret (id int);\n",
    )?;
    let error = migrator
        .up(runner)
        .await
        .expect_err("pending migration without CREATE");
    match error {
        SchemalaneError::MigrationExecution {
            ref script,
            ref source,
        } => {
            assert!(script.contains("V2__secret.sql"), "{script}");
            let db = source.as_db_error().expect("postgres error");
            assert_eq!(
                *db.code(),
                tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE
            );
            assert!(
                db.message().contains("permission denied"),
                "{}",
                db.message()
            );
        }
        other => panic!("pending migration should fail in the migration, got {other}"),
    }
    assert!(!relation_present(admin, "pending.secret").await?);
    assert!(relation_present(admin, "pending.items").await?);
    assert_eq!(history_rows(admin, "pending").await?, 1);
    assert!(history_all_succeeded(admin, "pending").await?);
    Ok(())
}

async fn serialized_runners_create_once(admin: &Pool) -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__item.sql"),
        "CREATE TABLE raced_item (id int);\n",
    )?;
    let left = configured("serialized", dir.path());
    let right = configured("serialized", dir.path());
    let (left, right) = tokio::join!(left.up(admin), right.up(admin));
    let left = left?;
    let right = right?;
    assert_eq!(left.applied.len() + right.applied.len(), 1);
    assert_eq!(left.skipped + right.skipped, 1);
    assert_eq!(history_rows(admin, "serialized").await?, 1);
    assert!(relation_present(admin, "serialized.raced_item").await?);
    Ok(())
}

async fn catalog_race_creates_once(admin: &Pool) -> Result<(), Box<dyn Error>> {
    admin.get().await?.batch_execute(SLOW_CATALOG).await?;
    let dir = TempDir::new()?;
    let mut tasks = Vec::new();
    for id in 0..8i64 {
        let pool = admin.clone();
        let migrations = dir.path().to_path_buf();
        tasks.push(tokio::spawn(async move {
            let migrator = SchemalaneMigrator::new(
                SchemalaneConfig::new()
                    .with_schema("race")
                    .with_migrations_dir(migrations)
                    .with_advisory_lock_id(Some(id)),
            );
            migrator.up(&pool).await
        }));
    }
    let mut errors = Vec::new();
    for task in tasks {
        match task.await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => errors.push(error.to_string()),
            Err(error) => errors.push(error.to_string()),
        }
    }
    admin.get().await?.batch_execute(DROP_SLOW_CATALOG).await?;
    assert!(errors.is_empty(), "{errors:?}");
    assert!(schema_present(admin, "race").await?);
    assert!(relation_present(admin, "race.flyway_schema_history").await?);
    assert!(relation_present(admin, "race.flyway_schema_history_s_idx").await?);
    assert_eq!(history_rows(admin, "race").await?, 0);
    Ok(())
}

fn configured(schema: &str, dir: &Path) -> SchemalaneMigrator {
    SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_migrations_dir(dir),
    )
}

fn pool(url: &str, max_size: usize) -> Result<Pool, Box<dyn Error>> {
    let pg_config: tokio_postgres::Config = url.parse()?;
    let manager = deadpool_postgres::Manager::from_config(
        pg_config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    Ok(Pool::builder(manager).max_size(max_size).build()?)
}

async fn schema_present(pool: &Pool, schema: &str) -> Result<bool, Box<dyn Error>> {
    let row = pool
        .get()
        .await?
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)",
            &[&schema],
        )
        .await?;
    Ok(row.get(0))
}

async fn relation_present(pool: &Pool, qualified: &str) -> Result<bool, Box<dyn Error>> {
    let row = pool
        .get()
        .await?
        .query_one(
            "SELECT pg_catalog.to_regclass($1::text) IS NOT NULL",
            &[&qualified],
        )
        .await?;
    Ok(row.get(0))
}

async fn history_rows(pool: &Pool, schema: &str) -> Result<i64, Box<dyn Error>> {
    let sql = format!("SELECT count(*) FROM {schema}.flyway_schema_history");
    let row = pool.get().await?.query_one(&sql, &[]).await?;
    Ok(row.get(0))
}

async fn history_all_succeeded(pool: &Pool, schema: &str) -> Result<bool, Box<dyn Error>> {
    let sql = format!("SELECT bool_and(\"success\") FROM {schema}.flyway_schema_history");
    let row = pool.get().await?.query_one(&sql, &[]).await?;
    Ok(row.get::<_, Option<bool>>(0) == Some(true))
}
