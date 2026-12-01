//! Comparison of Schemalane with Flyway OSS on one SQL fixture.
//!
//! Licence. The image below is Flyway OSS Edition 13.13.0. `flyway -v`
//! prints that edition, and `/flyway/licenses/LICENSE.md` in the image is
//! the Apache License 2.0. This is `flyway/flyway`, not `redgate/flyway`.
//! The test runs the image by digest and copies no Flyway source.
//!
//! Harness. One disposable PostgreSQL server holds two databases. Both
//! tools read the same SQL directory. Flyway runs in a container that
//! shares the server network namespace. Schemalane uses
//! `SchemalaneMigrator` through the published port. The comparison covers
//! applied order and history columns `installed_rank`, `version`,
//! `description`, `type`, `script`, `checksum`, and `success`, plus the
//! user catalog (columns, indexes, and rows). `installed_by`,
//! `installed_on`, and `execution_time` stay out of the comparison.
//! Flyway's process status is its exit result. `Result` from `up` and
//! `validate` is Schemalane's.
//!
//! This file covers a clean migrate, a repeat migrate, and
//! cross-acceptance of that history. Still open: pending, failed,
//! checksum change, missing, newer than local, out of order, baseline,
//! validate-only drift, info, repeatable, and non-transactional
//! statements.

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{SchemalaneConfig, SchemalaneMigrator};
use std::error::Error;
use std::fs;
use std::path::Path;
use std::process::{Command, Output};
use tempfile::TempDir;
use testcontainers_modules::{postgres::Postgres, testcontainers::runners::SyncRunner};
use tokio_postgres::NoTls;

/// Multi-arch manifest for `flyway/flyway:13.13.0` (OSS, Apache-2.0).
const FLYWAY_IMAGE: &str =
    "flyway/flyway@sha256:53b3979ee3928ffab3019aadac89704dc939d54489e02dc3a600d86a4afb110c";

const HISTORY_SQL: &str = "SELECT \"installed_rank\", \"version\", \"description\", \"type\", \
     \"script\", \"checksum\", \"success\" \
     FROM public.flyway_schema_history ORDER BY \"installed_rank\"";

const COLUMN_SQL: &str = "SELECT table_name || '|' || column_name || '|' || data_type || '|' || is_nullable \
     FROM information_schema.columns \
     WHERE table_schema = 'public' AND table_name <> 'flyway_schema_history' \
     ORDER BY table_name, ordinal_position";

const INDEX_SQL: &str = "SELECT indexname || '|' || indexdef FROM pg_indexes \
     WHERE schemaname = 'public' AND tablename <> 'flyway_schema_history' \
     ORDER BY indexname";

const ROW_SQL: &str = "SELECT id::text || '|' || name || '|' || coalesce(note, '') \
     FROM public.item ORDER BY id";

#[derive(Debug, PartialEq, Eq)]
struct Recorded {
    rank: i32,
    version: Option<String>,
    description: String,
    kind: String,
    script: String,
    checksum: Option<i32>,
    success: bool,
}

#[test]
#[ignore = "requires Docker daemon"]
fn clean_repeat_and_cross_accept_match_flyway() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().start()?;
    let admin = admin_url(&node)?;
    let container_id = node.id().to_owned();
    let sql = TempDir::new_in("/tmp")?;
    write_fixture(sql.path())?;
    tokio::runtime::Runtime::new()?.block_on(compare(&admin, &container_id, sql.path()))
}

async fn compare(admin: &str, container_id: &str, sql_dir: &Path) -> Result<(), Box<dyn Error>> {
    create_databases(admin).await?;
    let flyway_pool = pool(&with_database(admin, "flyway_case")?)?;
    let lane_pool = pool(&with_database(admin, "schemalane_case")?)?;
    let migrator = SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(sql_dir));

    require_success(
        &flyway(container_id, sql_dir, "flyway_case", "migrate")?,
        "flyway migrate",
    )?;
    let applied = migrator.up(&lane_pool).await?;
    assert_eq!(applied.applied.len(), 2);
    assert_eq!(applied.skipped, 0);

    let flyway_history = history(&flyway_pool).await?;
    let lane_history = history(&lane_pool).await?;
    assert_eq!(flyway_history, lane_history);
    assert_clean(&flyway_history);
    let flyway_columns = text_column(&flyway_pool, COLUMN_SQL).await?;
    let lane_columns = text_column(&lane_pool, COLUMN_SQL).await?;
    assert_eq!(flyway_columns, lane_columns);
    assert_eq!(
        text_column(&flyway_pool, INDEX_SQL).await?,
        text_column(&lane_pool, INDEX_SQL).await?
    );
    let flyway_rows = text_column(&flyway_pool, ROW_SQL).await?;
    assert_eq!(flyway_rows, text_column(&lane_pool, ROW_SQL).await?);
    assert_catalog(&flyway_columns, &flyway_rows);

    require_success(
        &flyway(container_id, sql_dir, "flyway_case", "migrate")?,
        "flyway repeat",
    )?;
    let repeated = migrator.up(&lane_pool).await?;
    assert_eq!(repeated.applied.len(), 0);
    assert_eq!(repeated.skipped, 2);
    assert_eq!(history(&flyway_pool).await?, flyway_history);
    assert_eq!(history(&lane_pool).await?, lane_history);

    migrator.validate(&flyway_pool).await?;
    let from_flyway = migrator.up(&flyway_pool).await?;
    assert_eq!(from_flyway.applied.len(), 0);
    assert_eq!(from_flyway.skipped, 2);
    assert_eq!(history(&flyway_pool).await?, flyway_history);

    require_success(
        &flyway(container_id, sql_dir, "schemalane_case", "validate")?,
        "flyway validate",
    )?;
    require_success(
        &flyway(container_id, sql_dir, "schemalane_case", "migrate")?,
        "flyway accepts schemalane",
    )?;
    assert_eq!(history(&lane_pool).await?, lane_history);
    Ok(())
}

fn assert_clean(rows: &[Recorded]) {
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].rank, 1);
    assert_eq!(rows[1].rank, 2);
    assert_eq!(rows[0].version.as_deref(), Some("1"));
    assert_eq!(rows[1].version.as_deref(), Some("2"));
    assert_eq!(rows[0].description, "create item");
    assert_eq!(rows[1].description, "add note");
    assert_eq!(rows[0].kind, "SQL");
    assert_eq!(rows[1].kind, "SQL");
    assert_eq!(rows[0].script, "V1__create_item.sql");
    assert_eq!(rows[1].script, "V2__add_note.sql");
    assert!(rows[0].success);
    assert!(rows[1].success);
    assert!(rows[0].checksum.is_some());
    assert!(rows[1].checksum.is_some());
}

fn assert_catalog(columns: &[String], rows: &[String]) {
    assert!(columns.iter().any(|line| line.starts_with("item|id|")));
    assert!(columns.iter().any(|line| line.starts_with("item|note|")));
    assert_eq!(rows, ["1|alpha|first".to_owned()]);
}

fn write_fixture(dir: &Path) -> Result<(), Box<dyn Error>> {
    fs::write(
        dir.join("V1__create_item.sql"),
        "CREATE TABLE item (\n    id integer PRIMARY KEY,\n    name text NOT NULL\n);\nINSERT INTO item (id, name) VALUES (1, 'alpha');\n",
    )?;
    fs::write(
        dir.join("V2__add_note.sql"),
        "ALTER TABLE item ADD COLUMN note text;\nUPDATE item SET note = 'first' WHERE id = 1;\n",
    )?;
    Ok(())
}

fn flyway(
    container_id: &str,
    sql_dir: &Path,
    database: &str,
    command: &str,
) -> Result<Output, Box<dyn Error>> {
    let sql = sql_dir.canonicalize()?;
    let mount = format!("{}:/flyway/sql:ro", sql.display());
    let network = format!("container:{container_id}");
    let url = format!("-url=jdbc:postgresql://127.0.0.1:5432/{database}");
    Ok(Command::new("docker")
        .args([
            "run",
            "--rm",
            "--network",
            &network,
            "-v",
            &mount,
            FLYWAY_IMAGE,
            &url,
            "-user=postgres",
            "-password=postgres",
            "-locations=filesystem:/flyway/sql",
            "-schemas=public",
            "-connectRetries=5",
            "-connectRetriesInterval=1",
            command,
        ])
        .output()?)
}

fn require_success(output: &Output, action: &str) -> Result<(), Box<dyn Error>> {
    if output.status.success() {
        return Ok(());
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    Err(format!("{action} exited {}\n{stdout}\n{stderr}", output.status).into())
}

fn admin_url(
    node: &testcontainers_modules::testcontainers::core::Container<Postgres>,
) -> Result<String, Box<dyn Error>> {
    let host = node.get_host()?;
    let port = node.get_host_port_ipv4(5432)?;
    Ok(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres"
    ))
}

fn with_database(admin: &str, name: &str) -> Result<String, Box<dyn Error>> {
    let (base, _) = admin
        .rsplit_once('/')
        .ok_or("admin url has no database name")?;
    Ok(format!("{base}/{name}"))
}

fn pool(db_url: &str) -> Result<Pool, Box<dyn Error>> {
    let pg_config: tokio_postgres::Config = db_url.parse()?;
    let manager = deadpool_postgres::Manager::from_config(
        pg_config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    Ok(Pool::builder(manager).max_size(2).build()?)
}

async fn create_databases(admin: &str) -> Result<(), Box<dyn Error>> {
    let admin_pool = pool(admin)?;
    let client = admin_pool.get().await?;
    client.batch_execute("CREATE DATABASE flyway_case").await?;
    client
        .batch_execute("CREATE DATABASE schemalane_case")
        .await?;
    Ok(())
}

async fn history(target: &Pool) -> Result<Vec<Recorded>, Box<dyn Error>> {
    let client = target.get().await?;
    let rows = client.query(HISTORY_SQL, &[]).await?;
    let mut recorded = Vec::with_capacity(rows.len());
    for row in rows {
        recorded.push(Recorded {
            rank: row.get(0),
            version: row.get(1),
            description: row.get(2),
            kind: row.get(3),
            script: row.get(4),
            checksum: row.get(5),
            success: row.get(6),
        });
    }
    Ok(recorded)
}

async fn text_column(target: &Pool, sql: &str) -> Result<Vec<String>, Box<dyn Error>> {
    let client = target.get().await?;
    let rows = client.query(sql, &[]).await?;
    Ok(rows.into_iter().map(|row| row.get(0)).collect())
}
