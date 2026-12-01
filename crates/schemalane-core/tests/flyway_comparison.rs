//! Comparison of Schemalane with Flyway OSS on shared SQL fixtures.
//!
//! Licence. The image below is Flyway OSS Edition 13.13.0. `flyway -v`
//! prints that edition, and `/flyway/licenses/LICENSE.md` in the image is
//! the Apache License 2.0. This is `flyway/flyway`, not `redgate/flyway`.
//! The test runs the image by digest and copies no Flyway source.
//!
//! Harness. Each test starts one disposable PostgreSQL server and one
//! Flyway container on that server's network. Commands are `docker exec`
//! against that container. Schemalane uses `SchemalaneMigrator` through
//! the published port. Both tools read the same directory. The comparison
//! covers applied order and history columns `installed_rank`, `version`,
//! `description`, `type`, `script`, `checksum`, and `success`, plus the
//! user catalog. `installed_by`, `installed_on`, and `execution_time` stay
//! out of the comparison. Flyway's process status is its exit result.
//! `Result` from `up` and `validate` is Schemalane's.
//!
//! A difference this pinned build shows is asserted in place. The assertion
//! text starts with `known-difference`. Checksum change, a missing older
//! migration, pending `info`, a repeat migrate, mixed transactional
//! statements, a successful version newer than the local set, a version
//! below the highest applied version, a failed transactional migration, and
//! `repair` after a non-transactional failure agree. A Flyway `BASELINE` row
//! is not drift. Pending `validate`, baseline `installed_rank`, repeatable
//! migrations, and `CREATE INDEX CONCURRENTLY` under Flyway's default lock
//! do not agree.

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    MigrationState, SchemalaneConfig, SchemalaneError, SchemalaneMigrator, StatusReport,
};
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

const INDEX_VALID_SQL: &str = "SELECT i.indisvalid FROM pg_catalog.pg_index i \
     JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid \
     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname = 'public' AND c.relname = $1";

const CREATE_ITEM: &str = "CREATE TABLE item (\n    id integer PRIMARY KEY,\n    name text NOT NULL\n);\n\
     INSERT INTO item (id, name) VALUES (1, 'alpha');\n";

const ADD_NOTE: &str =
    "ALTER TABLE item ADD COLUMN note text;\nUPDATE item SET note = 'first' WHERE id = 1;\n";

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

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Noted {
    version: String,
    description: String,
    kind: String,
    state: String,
}

struct Flyway {
    name: String,
}

impl Flyway {
    fn start(postgres_id: &str, sql_dir: &Path) -> Result<Self, Box<dyn Error>> {
        let name = format!(
            "schemalane-e2b-{}",
            &postgres_id[..postgres_id.len().min(12)]
        );
        let sql = sql_dir.canonicalize()?;
        let mount = format!("{}:/flyway/sql:ro", sql.display());
        let network = format!("container:{postgres_id}");
        let output = Command::new("docker")
            .args([
                "run",
                "-d",
                "--name",
                &name,
                "--network",
                &network,
                "-v",
                &mount,
                "--entrypoint",
                "sleep",
                FLYWAY_IMAGE,
                "3600",
            ])
            .output()?;
        if !output.status.success() {
            return Err(flyway_text(&output).into());
        }
        Ok(Self { name })
    }

    fn exec(&self, database: &str, case: &str, args: &[&str]) -> Result<Output, Box<dyn Error>> {
        let url = format!("-url=jdbc:postgresql://127.0.0.1:5432/{database}");
        let location = if case.is_empty() {
            "-locations=filesystem:/flyway/sql".to_owned()
        } else {
            format!("-locations=filesystem:/flyway/sql/{case}")
        };
        let mut command = Command::new("docker");
        command.args([
            "exec",
            &self.name,
            "flyway",
            &url,
            "-user=postgres",
            "-password=postgres",
            &location,
            "-schemas=public",
            "-connectRetries=5",
            "-connectRetriesInterval=1",
        ]);
        command.args(args);
        Ok(command.output()?)
    }
}

impl Drop for Flyway {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.name])
            .output();
    }
}

#[test]
#[ignore = "requires Docker daemon"]
fn clean_repeat_and_cross_accept_match_flyway() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().start()?;
    let admin = admin_url(&node)?;
    let sql = TempDir::new_in("/tmp")?;
    write_fixture(sql.path())?;
    let flyway = Flyway::start(node.id(), sql.path())?;
    tokio::runtime::Runtime::new()?.block_on(compare_clean(&admin, &flyway, sql.path()))
}

#[test]
#[ignore = "requires Docker daemon"]
fn pending_checksum_and_missing() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().start()?;
    let admin = admin_url(&node)?;
    let sql = TempDir::new_in("/tmp")?;
    let flyway = Flyway::start(node.id(), sql.path())?;
    tokio::runtime::Runtime::new()?.block_on(async {
        create_databases(
            &admin,
            &["pend_fw", "pend_sl", "sum_fw", "sum_sl", "gap_fw", "gap_sl"],
        )
        .await?;
        compare_pending(&admin, &flyway, sql.path()).await?;
        compare_checksum(&admin, &flyway, sql.path()).await?;
        compare_missing(&admin, &flyway, sql.path()).await?;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn failed_out_of_order_and_baseline() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().start()?;
    let admin = admin_url(&node)?;
    let sql = TempDir::new_in("/tmp")?;
    let flyway = Flyway::start(node.id(), sql.path())?;
    tokio::runtime::Runtime::new()?.block_on(async {
        create_databases(
            &admin,
            &[
                "fail_fw", "fail_sl", "ooo_fw", "ooo_sl", "base_fw", "base_sl",
            ],
        )
        .await?;
        compare_failed(&admin, &flyway, sql.path()).await?;
        compare_out_of_order(&admin, &flyway, sql.path()).await?;
        compare_baseline(&admin, &flyway, sql.path()).await?;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn repeatable_and_nontransactional() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().start()?;
    let admin = admin_url(&node)?;
    let sql = TempDir::new_in("/tmp")?;
    let flyway = Flyway::start(node.id(), sql.path())?;
    tokio::runtime::Runtime::new()?.block_on(async {
        create_databases(
            &admin,
            &[
                "rep_fw",
                "lock_fw",
                "lock_sl",
                "free_fw",
                "free_sl",
                "repair_fw",
                "repair_sl",
            ],
        )
        .await?;
        compare_repeatable(&admin, &flyway, sql.path()).await?;
        compare_nontransactional(&admin, &flyway, sql.path()).await?;
        compare_repair(&admin, &flyway, sql.path()).await?;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn newer_than_local_matches_flyway() -> Result<(), Box<dyn Error>> {
    let node = Postgres::default().start()?;
    let admin = admin_url(&node)?;
    let sql = TempDir::new_in("/tmp")?;
    let flyway = Flyway::start(node.id(), sql.path())?;
    tokio::runtime::Runtime::new()?.block_on(async {
        create_databases(&admin, &["future_fw", "future_sl"]).await?;
        let dir = place(
            sql.path(),
            "future",
            &[
                ("V1__create_item.sql", CREATE_ITEM),
                ("V2__add_note.sql", ADD_NOTE),
            ],
        )?;
        require_success(
            &flyway.exec("future_fw", "future", &["migrate"])?,
            "flyway future migrate",
        )?;
        let migrator = open(&dir);
        let sl = pool(&with_database(&admin, "future_sl")?)?;
        let fw = pool(&with_database(&admin, "future_fw")?)?;
        migrator.up(&sl).await?;
        fs::remove_file(dir.join("V2__add_note.sql"))?;
        require_success(
            &flyway.exec("future_fw", "future", &["validate"])?,
            "flyway future validate",
        )?;
        require_success(
            &flyway.exec("future_fw", "future", &["migrate"])?,
            "flyway future repeat",
        )?;
        migrator.validate(&sl).await?;
        let repeated = migrator.up(&sl).await?;
        assert!(
            repeated.applied.is_empty(),
            "known-difference future should be gone"
        );
        assert_eq!(history(&fw).await?, history(&sl).await?);
        assert_eq!(history(&fw).await?.len(), 2);
        migrator.validate(&fw).await?;
        require_success(
            &flyway.exec("future_sl", "future", &["validate"])?,
            "flyway accepts future history",
        )?;
        Ok(())
    })
}

async fn compare_clean(admin: &str, flyway: &Flyway, sql_dir: &Path) -> Result<(), Box<dyn Error>> {
    create_databases(admin, &["flyway_case", "schemalane_case"]).await?;
    let flyway_pool = pool(&with_database(admin, "flyway_case")?)?;
    let lane_pool = pool(&with_database(admin, "schemalane_case")?)?;
    let migrator = open(sql_dir);

    require_success(
        &flyway.exec("flyway_case", "", &["migrate"])?,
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
        &flyway.exec("flyway_case", "", &["migrate"])?,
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
        &flyway.exec("schemalane_case", "", &["validate"])?,
        "flyway validate",
    )?;
    require_success(
        &flyway.exec("schemalane_case", "", &["migrate"])?,
        "flyway accepts schemalane",
    )?;
    assert_eq!(history(&lane_pool).await?, lane_history);
    Ok(())
}

async fn compare_pending(admin: &str, flyway: &Flyway, root: &Path) -> Result<(), Box<dyn Error>> {
    let dir = place(root, "pending", &[("V1__create_item.sql", CREATE_ITEM)])?;
    let migrator = open(&dir);
    require_success(
        &flyway.exec("pend_fw", "pending", &["migrate"])?,
        "flyway pending v1",
    )?;
    migrator
        .up(&pool(&with_database(admin, "pend_sl")?)?)
        .await?;
    fs::write(dir.join("V2__add_note.sql"), ADD_NOTE)?;

    let info = flyway.exec("pend_fw", "pending", &["info", "-outputType=json"])?;
    require_success(&info, "flyway info")?;
    let mut flyway_notes = flyway_notes(&info)?;
    let mut lane_notes = lane_notes(
        &migrator
            .status(&pool(&with_database(admin, "pend_sl")?)?)
            .await?,
    );
    flyway_notes.sort();
    lane_notes.sort();
    assert_eq!(flyway_notes, lane_notes);
    assert_eq!(
        flyway_notes,
        vec![
            noted("1", "create item", "SQL", "Success"),
            noted("2", "add note", "SQL", "Pending"),
        ]
    );

    let fw = pool(&with_database(admin, "pend_fw")?)?;
    let sl = pool(&with_database(admin, "pend_sl")?)?;
    let before_fw = history(&fw).await?;
    let before_sl = history(&sl).await?;
    let refused = flyway.exec("pend_fw", "pending", &["validate"])?;
    assert!(
        !refused.status.success(),
        "known-difference pending-validate: Flyway OSS 13.13.0 exits 1 when a resolved migration is pending\n{}",
        flyway_text(&refused)
    );
    assert_phrase(
        &refused,
        "Detected resolved migration not applied to database",
    );
    migrator.validate(&sl).await.expect(
        "known-difference pending-validate: Schemalane validate allows a pending migration",
    );
    assert_eq!(history(&fw).await?, before_fw);
    assert_eq!(history(&sl).await?, before_sl);

    let from_flyway = migrator.up(&fw).await?;
    assert_eq!(from_flyway.applied.len(), 1);
    require_success(
        &flyway.exec("pend_sl", "pending", &["migrate"])?,
        "flyway applies schemalane pending",
    )?;
    assert_eq!(history(&fw).await?, history(&sl).await?);
    assert_eq!(
        text_column(&fw, ROW_SQL).await?,
        text_column(&sl, ROW_SQL).await?
    );
    assert_eq!(history(&fw).await?.len(), 2);
    Ok(())
}

async fn compare_checksum(admin: &str, flyway: &Flyway, root: &Path) -> Result<(), Box<dyn Error>> {
    let dir = place(root, "checksum", &[("V1__create_item.sql", CREATE_ITEM)])?;
    let migrator = open(&dir);
    require_success(
        &flyway.exec("sum_fw", "checksum", &["migrate"])?,
        "flyway checksum migrate",
    )?;
    migrator
        .up(&pool(&with_database(admin, "sum_sl")?)?)
        .await?;
    fs::write(
        dir.join("V1__create_item.sql"),
        format!("{CREATE_ITEM}-- changed\n"),
    )?;

    let fw = pool(&with_database(admin, "sum_fw")?)?;
    let sl = pool(&with_database(admin, "sum_sl")?)?;
    let before_fw = history(&fw).await?;
    let before_sl = history(&sl).await?;
    let columns_fw = text_column(&fw, COLUMN_SQL).await?;
    let columns_sl = text_column(&sl, COLUMN_SQL).await?;

    let flyway_validate = flyway.exec("sum_fw", "checksum", &["validate"])?;
    assert!(
        !flyway_validate.status.success(),
        "{}",
        flyway_text(&flyway_validate)
    );
    assert_phrase(&flyway_validate, "Migration checksum mismatch");
    assert!(matches!(
        migrator.validate(&sl).await,
        Err(SchemalaneError::Drift(_))
    ));
    let flyway_up = flyway.exec("sum_fw", "checksum", &["migrate"])?;
    assert!(!flyway_up.status.success(), "{}", flyway_text(&flyway_up));
    assert!(matches!(
        migrator.up(&sl).await,
        Err(SchemalaneError::Drift(_))
    ));
    assert!(matches!(
        migrator.validate(&fw).await,
        Err(SchemalaneError::Drift(_))
    ));
    let flyway_cross = flyway.exec("sum_sl", "checksum", &["validate"])?;
    assert!(
        !flyway_cross.status.success(),
        "{}",
        flyway_text(&flyway_cross)
    );

    assert_eq!(history(&fw).await?, before_fw);
    assert_eq!(history(&sl).await?, before_sl);
    assert_eq!(text_column(&fw, COLUMN_SQL).await?, columns_fw);
    assert_eq!(text_column(&sl, COLUMN_SQL).await?, columns_sl);
    assert_eq!(before_fw, before_sl);
    Ok(())
}

async fn compare_missing(admin: &str, flyway: &Flyway, root: &Path) -> Result<(), Box<dyn Error>> {
    let dir = place(
        root,
        "missing",
        &[
            ("V1__create_item.sql", CREATE_ITEM),
            ("V2__add_note.sql", ADD_NOTE),
        ],
    )?;
    let migrator = open(&dir);
    require_success(
        &flyway.exec("gap_fw", "missing", &["migrate"])?,
        "flyway missing migrate",
    )?;
    migrator
        .up(&pool(&with_database(admin, "gap_sl")?)?)
        .await?;
    fs::remove_file(dir.join("V1__create_item.sql"))?;

    let fw = pool(&with_database(admin, "gap_fw")?)?;
    let sl = pool(&with_database(admin, "gap_sl")?)?;
    let before_fw = history(&fw).await?;
    let before_sl = history(&sl).await?;
    assert_eq!(before_fw.len(), 2);
    assert_eq!(before_fw, before_sl);

    let flyway_validate = flyway.exec("gap_fw", "missing", &["validate"])?;
    assert!(
        !flyway_validate.status.success(),
        "{}",
        flyway_text(&flyway_validate)
    );
    assert_phrase(
        &flyway_validate,
        "Detected applied migration not resolved locally",
    );
    assert!(matches!(
        migrator.validate(&sl).await,
        Err(SchemalaneError::Drift(_))
    ));
    let flyway_up = flyway.exec("gap_fw", "missing", &["migrate"])?;
    assert!(!flyway_up.status.success(), "{}", flyway_text(&flyway_up));
    assert!(matches!(
        migrator.up(&sl).await,
        Err(SchemalaneError::Drift(_))
    ));
    assert!(matches!(
        migrator.validate(&fw).await,
        Err(SchemalaneError::Drift(_))
    ));
    let flyway_cross = flyway.exec("gap_sl", "missing", &["validate"])?;
    assert!(
        !flyway_cross.status.success(),
        "{}",
        flyway_text(&flyway_cross)
    );
    assert_eq!(history(&fw).await?, before_fw);
    assert_eq!(history(&sl).await?, before_sl);
    assert_eq!(
        text_column(&fw, ROW_SQL).await?,
        text_column(&sl, ROW_SQL).await?
    );
    Ok(())
}

async fn compare_failed(admin: &str, flyway: &Flyway, root: &Path) -> Result<(), Box<dyn Error>> {
    let bad = "CREATE TABLE rolled (id integer);\nSELECT * FROM missing_table_xyz;\n";
    let dir = place(
        root,
        "failed",
        &[
            ("V1__create_item.sql", CREATE_ITEM),
            ("V2__add_rolled.sql", bad),
        ],
    )?;
    let migrator = open(&dir);
    let flyway_run = flyway.exec("fail_fw", "failed", &["migrate"])?;
    assert!(!flyway_run.status.success(), "{}", flyway_text(&flyway_run));
    assert_phrase(&flyway_run, "Changes successfully rolled back");
    assert!(matches!(
        migrator.up(&pool(&with_database(admin, "fail_sl")?)?).await,
        Err(SchemalaneError::MigrationExecution { .. })
    ));

    let fw = pool(&with_database(admin, "fail_fw")?)?;
    let sl = pool(&with_database(admin, "fail_sl")?)?;
    let flyway_history = history(&fw).await?;
    let lane_history = history(&sl).await?;
    assert_eq!(flyway_history, lane_history);
    assert_eq!(flyway_history.len(), 1);
    assert!(flyway_history[0].success);
    assert_eq!(flyway_history[0].script, "V1__create_item.sql");
    assert!(regclass(&fw, "item").await? && regclass(&sl, "item").await?);
    assert!(!regclass(&fw, "rolled").await? && !regclass(&sl, "rolled").await?);
    drop(fw);
    drop(sl);

    fs::write(
        dir.join("V2__add_rolled.sql"),
        "CREATE TABLE rolled (id integer);\n",
    )?;
    require_success(
        &flyway.exec("fail_fw", "failed", &["migrate"])?,
        "flyway retries a rolled-back migration",
    )?;
    let accepted = migrator
        .up(&pool(&with_database(admin, "fail_sl")?)?)
        .await?;
    assert_eq!(accepted.applied.len(), 1);
    let retried_fw = history(&pool(&with_database(admin, "fail_fw")?)?).await?;
    let retried_sl = history(&pool(&with_database(admin, "fail_sl")?)?).await?;
    assert_eq!(retried_fw, retried_sl);
    assert_eq!(retried_fw.len(), 2);
    assert!(retried_fw.iter().all(|row| row.success));
    assert_eq!(retried_fw[1].script, "V2__add_rolled.sql");
    assert!(regclass(&pool(&with_database(admin, "fail_fw")?)?, "rolled").await?);
    assert!(regclass(&pool(&with_database(admin, "fail_sl")?)?, "rolled").await?);
    Ok(())
}

async fn compare_repair(admin: &str, flyway: &Flyway, root: &Path) -> Result<(), Box<dyn Error>> {
    let dir = place(
        root,
        "repair",
        &[
            (
                "V1__create_item.sql",
                "CREATE TABLE item (id integer PRIMARY KEY);\n",
            ),
            (
                "V2__index.sql",
                "CREATE INDEX CONCURRENTLY idx_item ON item (id);\n\
                 CREATE INDEX CONCURRENTLY missing_idx ON no_such (id);\n",
            ),
        ],
    )?;
    let unlocked = "-postgresql.transactional.lock=false";
    let flyway_run = flyway.exec("repair_fw", "repair", &[unlocked, "migrate"])?;
    assert!(!flyway_run.status.success(), "{}", flyway_text(&flyway_run));
    let migrator = open(&dir);
    assert!(matches!(
        migrator
            .up(&pool(&with_database(admin, "repair_sl")?)?)
            .await,
        Err(SchemalaneError::MigrationExecution { .. })
    ));

    let fw = pool(&with_database(admin, "repair_fw")?)?;
    let sl = pool(&with_database(admin, "repair_sl")?)?;
    let failed_fw = history(&fw).await?;
    let failed_sl = history(&sl).await?;
    assert_eq!(failed_fw, failed_sl);
    assert_eq!(failed_fw.len(), 2);
    assert!(failed_fw[0].success);
    assert!(!failed_fw[1].success);
    assert_eq!(failed_fw[1].script, "V2__index.sql");
    assert_eq!(failed_fw[1].rank, 2);
    assert_eq!(index_valid(&fw, "idx_item").await?, Some(true));
    assert_eq!(index_valid(&sl, "idx_item").await?, Some(true));
    assert_eq!(index_valid(&fw, "missing_idx").await?, None);
    assert_eq!(index_valid(&sl, "missing_idx").await?, None);

    let flyway_blocked = flyway.exec("repair_fw", "repair", &[unlocked, "migrate"])?;
    assert!(
        !flyway_blocked.status.success(),
        "{}",
        flyway_text(&flyway_blocked)
    );
    assert!(matches!(
        migrator.up(&sl).await,
        Err(SchemalaneError::FailedHistory(_))
    ));
    assert_eq!(history(&fw).await?, failed_fw);
    assert_eq!(history(&sl).await?, failed_sl);

    require_success(
        &flyway.exec("repair_fw", "repair", &[unlocked, "repair"])?,
        "flyway repair",
    )?;
    let removed = migrator.repair(&sl).await?;
    assert_eq!(removed.failed_rows_removed.len(), 1);
    assert_eq!(removed.failed_rows_removed[0].installed_rank, 2);
    assert_eq!(removed.failed_rows_removed[0].script, "V2__index.sql");
    let repaired_fw = history(&fw).await?;
    let repaired_sl = history(&sl).await?;
    assert_eq!(repaired_fw, repaired_sl);
    assert_eq!(repaired_fw.len(), 1);
    assert_eq!(repaired_fw[0].rank, 1);
    assert!(repaired_fw[0].success);
    assert_eq!(repaired_fw[0].script, "V1__create_item.sql");
    assert_eq!(index_valid(&fw, "idx_item").await?, Some(true));
    assert_eq!(index_valid(&sl, "idx_item").await?, Some(true));
    assert_eq!(index_valid(&fw, "missing_idx").await?, None);

    fs::write(
        dir.join("V2__index.sql"),
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_item ON item (id);\n",
    )?;
    require_success(
        &flyway.exec("repair_fw", "repair", &[unlocked, "migrate"])?,
        "flyway retries after repair",
    )?;
    assert_eq!(migrator.up(&sl).await?.applied.len(), 1);
    let retried_fw = history(&fw).await?;
    let retried_sl = history(&sl).await?;
    assert_eq!(retried_fw, retried_sl);
    assert_eq!(retried_fw.len(), 2);
    assert!(retried_fw.iter().all(|row| row.success));
    assert_eq!(retried_fw[0].rank, 1);
    assert_eq!(retried_fw[1].script, "V2__index.sql");
    assert_eq!(index_valid(&fw, "idx_item").await?, Some(true));
    assert_eq!(index_valid(&sl, "idx_item").await?, Some(true));
    Ok(())
}

async fn compare_out_of_order(
    admin: &str,
    flyway: &Flyway,
    root: &Path,
) -> Result<(), Box<dyn Error>> {
    let dir = place(
        root,
        "order",
        &[
            ("V1__first.sql", "CREATE TABLE first_table (id int);\n"),
            ("V3__third.sql", "CREATE TABLE third_table (id int);\n"),
        ],
    )?;
    let migrator = open(&dir);
    require_success(
        &flyway.exec("ooo_fw", "order", &["migrate"])?,
        "flyway order migrate",
    )?;
    migrator
        .up(&pool(&with_database(admin, "ooo_sl")?)?)
        .await?;
    fs::write(
        dir.join("V2__late.sql"),
        "CREATE TABLE late_table (id int);\n",
    )?;

    let refused = flyway.exec("ooo_fw", "order", &["validate"])?;
    assert!(!refused.status.success(), "{}", flyway_text(&refused));
    assert_phrase(&refused, "outOfOrder=true");
    let refused_up = flyway.exec("ooo_fw", "order", &["migrate"])?;
    assert!(!refused_up.status.success(), "{}", flyway_text(&refused_up));
    let fw = pool(&with_database(admin, "ooo_fw")?)?;
    let sl = pool(&with_database(admin, "ooo_sl")?)?;
    let before_fw = history(&fw).await?;
    let before_sl = history(&sl).await?;
    assert_eq!(before_fw.len(), 2);
    assert_eq!(before_fw, before_sl);
    assert!(!regclass(&fw, "late_table").await?);

    let info = flyway.exec("ooo_fw", "order", &["info", "-outputType=json"])?;
    require_success(&info, "flyway order info")?;
    let mut flyway_state = flyway_notes(&info)?;
    let status = migrator.status(&sl).await?;
    let mut lane_state = lane_notes(&status);
    flyway_state.sort();
    lane_state.sort();
    assert_eq!(flyway_state, lane_state);
    assert_eq!(note_state(&flyway_state, "2"), "Ignored");

    let lane_validate = migrator.validate(&sl).await.expect_err("ignored version");
    assert_eq!(lane_validate.exit_code(), 2);
    assert!(lane_validate.to_string().contains("V2__late.sql"));
    let lane_up = migrator
        .up(&sl)
        .await
        .expect_err("up refuses ignored version");
    assert_eq!(lane_up.exit_code(), 2);
    let crossed = migrator
        .up(&fw)
        .await
        .expect_err("schemalane refuses the flyway database");
    assert_eq!(crossed.exit_code(), 2);
    let flyway_on_lane = flyway.exec("ooo_sl", "order", &["validate"])?;
    assert!(
        !flyway_on_lane.status.success(),
        "{}",
        flyway_text(&flyway_on_lane)
    );

    assert_eq!(history(&fw).await?, before_fw);
    assert_eq!(history(&sl).await?, before_sl);
    assert!(!regclass(&fw, "late_table").await?);
    assert!(!regclass(&sl, "late_table").await?);
    Ok(())
}

async fn compare_baseline(admin: &str, flyway: &Flyway, root: &Path) -> Result<(), Box<dyn Error>> {
    let dir = place(
        root,
        "baseline",
        &[
            ("V1__create_item.sql", CREATE_ITEM),
            ("V2__add_note.sql", ADD_NOTE),
        ],
    )?;
    let migrator = open(&dir);
    require_success(
        &flyway.exec("base_fw", "baseline", &["-baselineVersion=0", "baseline"])?,
        "flyway baseline",
    )?;
    require_success(
        &flyway.exec("base_fw", "baseline", &["migrate"])?,
        "flyway baseline migrate",
    )?;
    migrator
        .up(&pool(&with_database(admin, "base_sl")?)?)
        .await?;

    let fw = pool(&with_database(admin, "base_fw")?)?;
    let sl = pool(&with_database(admin, "base_sl")?)?;
    let flyway_history = history(&fw).await?;
    let lane_history = history(&sl).await?;
    assert_eq!(flyway_history.len(), 3);
    assert_eq!(lane_history.len(), 2);
    assert_eq!(flyway_history[0].rank, 1);
    assert_eq!(flyway_history[0].version.as_deref(), Some("0"));
    assert_eq!(flyway_history[0].description, "<< Flyway Baseline >>");
    assert_eq!(flyway_history[0].kind, "BASELINE");
    assert_eq!(flyway_history[0].script, "<< Flyway Baseline >>");
    assert_eq!(flyway_history[0].checksum, None);
    assert!(flyway_history[0].success);
    assert_eq!(payload(&flyway_history[1]), payload(&lane_history[0]));
    assert_eq!(payload(&flyway_history[2]), payload(&lane_history[1]));
    assert_eq!(flyway_history[1].rank, 2);
    assert_eq!(
        lane_history[0].rank, 1,
        "known-difference baseline: Schemalane has no baseline command. A Flyway baseline row shifts installed_rank and is not in the Schemalane history."
    );

    let before = flyway_history;
    let report = migrator.validate(&fw).await?;
    let baseline = report
        .migrations
        .iter()
        .find(|entry| entry.script == "<< Flyway Baseline >>")
        .expect("baseline row");
    assert_eq!(baseline.state, MigrationState::Baseline);
    assert_eq!(report.summary.missing, 0);
    assert_eq!(history(&fw).await?, before);
    require_success(
        &flyway.exec("base_sl", "baseline", &["validate"])?,
        "flyway accepts a database with no baseline row",
    )?;
    assert_eq!(
        text_column(&fw, ROW_SQL).await?,
        text_column(&sl, ROW_SQL).await?
    );
    Ok(())
}

async fn compare_repeatable(
    admin: &str,
    flyway: &Flyway,
    root: &Path,
) -> Result<(), Box<dyn Error>> {
    let first = "CREATE OR REPLACE VIEW item_count AS SELECT count(*) AS n FROM item;\n";
    let second =
        "CREATE OR REPLACE VIEW item_count AS SELECT count(*) AS n FROM item WHERE id >= 0;\n";
    let dir = place(
        root,
        "repeatable",
        &[
            ("V1__create_item.sql", CREATE_ITEM),
            ("R__item_count.sql", first),
        ],
    )?;
    require_success(
        &flyway.exec("rep_fw", "repeatable", &["migrate"])?,
        "flyway repeatable",
    )?;
    let fw = pool(&with_database(admin, "rep_fw")?)?;
    let applied = history(&fw).await?;
    assert_eq!(applied.len(), 2);
    assert_eq!(applied[1].version, None);
    assert_eq!(applied[1].description, "item count");
    assert_eq!(applied[1].kind, "SQL");
    assert_eq!(applied[1].script, "R__item_count.sql");
    assert!(applied[1].success);
    assert!(view_exists(&fw, "item_count").await?);

    fs::write(dir.join("R__item_count.sql"), second)?;
    require_success(
        &flyway.exec("rep_fw", "repeatable", &["migrate"])?,
        "flyway repeatable reapply",
    )?;
    let reapplied = history(&fw).await?;
    assert_eq!(reapplied.len(), 3);
    assert_eq!(reapplied[1].script, "R__item_count.sql");
    assert_eq!(reapplied[2].script, "R__item_count.sql");
    assert_eq!(reapplied[2].version, None);
    assert!(reapplied[1].success && reapplied[2].success);
    assert_ne!(reapplied[1].checksum, reapplied[2].checksum);
    let before = reapplied;

    let error = open(&dir).up(&fw).await;
    match error {
        Err(SchemalaneError::Validation(message)) => {
            assert!(
                message.contains("R__item_count.sql"),
                "known-difference repeatable: Schemalane rejects R__ filenames. Flyway applies them and appends a new success row when the checksum changes. {message}"
            );
        }
        other => panic!("known-difference repeatable: expected Validation, got {other:?}"),
    }
    assert_eq!(history(&fw).await?, before);
    Ok(())
}

async fn compare_nontransactional(
    admin: &str,
    flyway: &Flyway,
    root: &Path,
) -> Result<(), Box<dyn Error>> {
    let dir = place(
        root,
        "ntx",
        &[
            (
                "V1__create_item.sql",
                "CREATE TABLE item (id integer PRIMARY KEY);\n",
            ),
            (
                "V2__index.sql",
                "CREATE INDEX CONCURRENTLY idx_item ON item (id);\n",
            ),
        ],
    )?;
    set_lock_timeout(admin, "lock_fw").await?;
    let locked = flyway.exec("lock_fw", "ntx", &["migrate"])?;
    assert!(!locked.status.success(), "{}", flyway_text(&locked));
    assert_phrase(&locked, "canceling statement due to lock timeout");
    let fw_lock = pool(&with_database(admin, "lock_fw")?)?;
    assert_eq!(history(&fw_lock).await?.len(), 1);
    assert_eq!(
        index_valid(&fw_lock, "idx_item").await?,
        Some(false),
        "known-difference nontransactional-lock: Flyway's default transactional lock blocks CREATE INDEX CONCURRENTLY. With lock_timeout 3s the statement is cancelled, the index is invalid, and no history row is written."
    );

    let migrator = open(&dir);
    migrator
        .up(&pool(&with_database(admin, "lock_sl")?)?)
        .await?;
    let sl_lock = pool(&with_database(admin, "lock_sl")?)?;
    assert_eq!(history(&sl_lock).await?.len(), 2);
    assert!(history(&sl_lock).await?.iter().all(|row| row.success));
    assert_eq!(index_valid(&sl_lock, "idx_item").await?, Some(true));

    let unlocked = "-postgresql.transactional.lock=false";
    require_success(
        &flyway.exec("free_fw", "ntx", &[unlocked, "migrate"])?,
        "flyway index without transactional lock",
    )?;
    migrator
        .up(&pool(&with_database(admin, "free_sl")?)?)
        .await?;
    let free_fw = pool(&with_database(admin, "free_fw")?)?;
    let free_sl = pool(&with_database(admin, "free_sl")?)?;
    assert_eq!(history(&free_fw).await?, history(&free_sl).await?);
    assert_eq!(index_valid(&free_fw, "idx_item").await?, Some(true));
    assert_eq!(index_valid(&free_sl, "idx_item").await?, Some(true));
    migrator.validate(&free_fw).await?;
    require_success(
        &flyway.exec("free_sl", "ntx", &[unlocked, "validate"])?,
        "flyway accepts schemalane index",
    )?;

    fs::write(
        dir.join("V3__mixed.sql"),
        "CREATE INDEX CONCURRENTLY idx_item_2 ON item (id);\nINSERT INTO item (id) VALUES (1);\n",
    )?;
    let before_fw = history(&free_fw).await?;
    let before_sl = history(&free_sl).await?;
    let mixed = flyway.exec("free_fw", "ntx", &[unlocked, "migrate"])?;
    assert!(!mixed.status.success(), "{}", flyway_text(&mixed));
    assert_phrase(&mixed, "Detected both transactional and non-transactional");
    let lane_mixed = migrator.up(&free_sl).await.expect_err("mixed statements");
    assert_eq!(lane_mixed.exit_code(), 7);
    assert!(matches!(
        lane_mixed,
        SchemalaneError::MixedStatements { .. }
    ));
    assert_eq!(history(&free_fw).await?, before_fw);
    assert_eq!(history(&free_sl).await?, before_sl);
    assert_eq!(index_valid(&free_fw, "idx_item_2").await?, None);
    assert_eq!(index_valid(&free_sl, "idx_item_2").await?, None);
    Ok(())
}

fn noted(version: &str, description: &str, kind: &str, state: &str) -> Noted {
    Noted {
        version: version.to_owned(),
        description: description.to_owned(),
        kind: kind.to_owned(),
        state: state.to_owned(),
    }
}

fn note_state<'a>(notes: &'a [Noted], version: &str) -> &'a str {
    notes
        .iter()
        .find(|note| note.version == version)
        .map_or("", |note| note.state.as_str())
}

fn payload(row: &Recorded) -> (Option<&str>, &str, &str, &str, Option<i32>, bool) {
    (
        row.version.as_deref(),
        row.description.as_str(),
        row.kind.as_str(),
        row.script.as_str(),
        row.checksum,
        row.success,
    )
}

fn open(dir: &Path) -> SchemalaneMigrator {
    SchemalaneMigrator::new(SchemalaneConfig::new().with_migrations_dir(dir))
}

fn place(
    root: &Path,
    case: &str,
    files: &[(&str, &str)],
) -> Result<std::path::PathBuf, Box<dyn Error>> {
    let dir = root.join(case);
    fs::create_dir_all(&dir)?;
    for (name, body) in files {
        fs::write(dir.join(name), body)?;
    }
    Ok(dir)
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
    fs::write(dir.join("V1__create_item.sql"), CREATE_ITEM)?;
    fs::write(dir.join("V2__add_note.sql"), ADD_NOTE)?;
    Ok(())
}

fn assert_phrase(output: &Output, phrase: &str) {
    assert!(
        showed(output, phrase),
        "missing {phrase}\n{}",
        flyway_text(output)
    );
}

fn showed(output: &Output, phrase: &str) -> bool {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    stdout.contains(phrase) || stderr.contains(phrase)
}

fn flyway_text(output: &Output) -> String {
    format!(
        "exit {}\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn flyway_notes(output: &Output) -> Result<Vec<Noted>, Box<dyn Error>> {
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    if !text.contains('{') {
        text = String::from_utf8_lossy(&output.stderr).into_owned();
    }
    let start = text.find('{').ok_or_else(|| flyway_text(output))?;
    let value: serde_json::Value = serde_json::from_str(&text[start..])?;
    let items = value["migrations"]
        .as_array()
        .ok_or("flyway info has no migrations")?;
    let mut notes = Vec::with_capacity(items.len());
    for item in items {
        notes.push(Noted {
            version: item["version"].as_str().unwrap_or("").to_owned(),
            description: item["description"].as_str().unwrap_or("").to_owned(),
            kind: item["type"].as_str().unwrap_or("").to_owned(),
            state: item["state"].as_str().unwrap_or("").to_owned(),
        });
    }
    Ok(notes)
}

fn lane_notes(report: &StatusReport) -> Vec<Noted> {
    report
        .migrations
        .iter()
        .map(|entry| {
            let state = match entry.state {
                MigrationState::Success => "Success",
                MigrationState::Pending => "Pending",
                MigrationState::Failed => "Failed",
                MigrationState::Missing => "Missing",
                MigrationState::ChecksumMismatch => "ChecksumMismatch",
                MigrationState::Ignored => "Ignored",
                _ => "Other",
            };
            Noted {
                version: entry.version.clone().unwrap_or_default(),
                description: entry.description.clone(),
                kind: entry.migration_type.clone(),
                state: state.to_owned(),
            }
        })
        .collect()
}

fn require_success(output: &Output, action: &str) -> Result<(), Box<dyn Error>> {
    if output.status.success() {
        return Ok(());
    }
    Err(format!("{action}\n{}", flyway_text(output)).into())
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

async fn create_databases(admin: &str, names: &[&str]) -> Result<(), Box<dyn Error>> {
    let admin_pool = pool(admin)?;
    let client = admin_pool.get().await?;
    for name in names {
        client
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .await?;
    }
    Ok(())
}

async fn set_lock_timeout(admin: &str, database: &str) -> Result<(), Box<dyn Error>> {
    let admin_pool = pool(admin)?;
    let client = admin_pool.get().await?;
    client
        .batch_execute(&format!(
            "ALTER DATABASE {database} SET lock_timeout = '3s'"
        ))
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

async fn regclass(target: &Pool, name: &str) -> Result<bool, Box<dyn Error>> {
    let client = target.get().await?;
    let qualified = format!("public.{name}");
    let row = client
        .query_one("SELECT to_regclass($1::text) IS NOT NULL", &[&qualified])
        .await?;
    Ok(row.get(0))
}

async fn index_valid(target: &Pool, name: &str) -> Result<Option<bool>, Box<dyn Error>> {
    let client = target.get().await?;
    let rows = client.query(INDEX_VALID_SQL, &[&name]).await?;
    Ok(rows.first().map(|row| row.get(0)))
}

async fn view_exists(target: &Pool, name: &str) -> Result<bool, Box<dyn Error>> {
    let client = target.get().await?;
    let row = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'public' AND c.relname = $1 AND c.relkind = 'v')",
            &[&name],
        )
        .await?;
    Ok(row.get(0))
}
