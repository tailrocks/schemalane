//! Startup must not require CREATE once the schema and history already exist.

use std::error::Error;
use std::fs;
use std::path::Path;
use std::sync::{Mutex, mpsc};
use std::time::Duration;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{
    DeferPolicy, MigrationObserver, MigrationStarted, RunReport, RustMigrationExecutor,
    SchemalaneConfig, SchemalaneError, SchemalaneMigrator,
};
use tempfile::TempDir;
use testcontainers::core::ExecCommand;

use tokio_postgres::NoTls;
use tokio_postgres::error::SqlState;

#[path = "support/lock_probe.rs"]
mod lock_probe;
mod support;
use lock_probe::wait_for_lock;
use support::postgres;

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
        with_postgres(version, "startup", &scenario)?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn delegated_history_lock_timeout_names_blocking_pid() -> Result<(), Box<dyn Error>> {
    for version in ["14", "19"] {
        start_postgres(
            version,
            "sch69c",
            &["-c", "max_prepared_transactions=2"],
            &history_lock_timeout_names_blocking_pid,
        )?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn delegated_history_row_survives_lock_wait_after_commit() -> Result<(), Box<dyn Error>> {
    for version in ["14", "19"] {
        with_postgres(version, "sch69c-after", &post_commit_history_lock_wait)?;
    }
    Ok(())
}

/// Each case sets one server-side timeout to `value`, through the role or the session,
/// and holds the history lock `hold` seconds, longer than that timeout. The history
/// row of the migration that already committed must still be written. The cases of
/// `transaction_timeout` run only where the server has it.
macro_rules! timeout_case_tests {
    ($($name:ident: $guc:literal, $value:literal, $hold:literal, $source:ident, $failed:literal;)*) => {
        $(
            #[test]
            #[ignore = "requires Docker daemon"]
            fn $name() -> Result<(), Box<dyn Error>> {
                for version in ["14", "19"] {
                    with_postgres(
                        version,
                        concat!("sch69e-", stringify!($name)),
                        &async |url: &str| {
                            timeout_case(
                                url,
                                TimeoutCase {
                                    guc: $guc,
                                    value: $value,
                                    hold: Duration::from_secs($hold),
                                    source: TimeoutSource::$source,
                                    failed: $failed,
                                },
                            )
                            .await
                        },
                    )?;
                }
                Ok(())
            }
        )*
    };
}

timeout_case_tests! {
    row_survives_role_lock_timeout: "lock_timeout", "200ms", 1, Role, false;
    row_survives_session_lock_timeout: "lock_timeout", "200ms", 1, Session, false;
    row_survives_role_statement_timeout: "statement_timeout", "3s", 4, Role, false;
    row_survives_session_statement_timeout: "statement_timeout", "3s", 4, Session, false;
    row_survives_role_transaction_timeout: "transaction_timeout", "3s", 4, Role, false;
    row_survives_session_transaction_timeout: "transaction_timeout", "3s", 4, Session, false;
    failed_row_survives_lock_timeout: "lock_timeout", "200ms", 1, Role, true;
    failed_row_survives_statement_timeout: "statement_timeout", "3s", 4, Role, true;
    failed_row_survives_transaction_timeout: "transaction_timeout", "3s", 4, Role, true;
}

#[test]
#[ignore = "requires Docker daemon"]
fn delegated_history_write_failure_names_the_applied_migration() -> Result<(), Box<dyn Error>> {
    for version in ["14", "19"] {
        with_postgres(version, "sch69e-unrecorded", &applied_but_unrecorded)?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn split_sql_history_lock_waits_after_committed_prefix() -> Result<(), Box<dyn Error>> {
    for version in ["14", "19"] {
        with_postgres(
            version,
            "committed-prefix",
            &history_wait_after_committed_prefix,
        )?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn split_sql_history_lock_bounds_empty_or_session_only_prefixes() -> Result<(), Box<dyn Error>> {
    for version in ["14", "19"] {
        with_postgres(version, "empty-prefix", &history_wait_after_empty_prefix)?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_commit_can_succeed_without_an_acknowledgment() -> Result<(), Box<dyn Error>> {
    for version in ["14", "19"] {
        start_postgres(
            version,
            "commit-unconfirmed",
            &[
                "-c",
                "synchronous_standby_names=schemalane_absent_standby",
                "-c",
                "synchronous_commit=local",
            ],
            &unconfirmed_history_commit,
        )?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn delegated_history_with_lock_timeout_is_refused_with_defer() -> Result<(), Box<dyn Error>> {
    for version in ["14", "19"] {
        with_postgres(
            version,
            "sch69e-defer",
            &delegated_history_refused_with_defer,
        )?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn delegated_history_lock_blocks_nontransactional_run_before_effect() -> Result<(), Box<dyn Error>>
{
    for version in ["14", "19"] {
        with_postgres(
            version,
            "sch69c-before",
            &blocked_history_lock_stops_before_effect,
        )?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_lock_wait_keeps_first_snapshot_after_lock() -> Result<(), Box<dyn Error>> {
    for version in ["14", "19"] {
        with_postgres(version, "sch69-snapshot", &history_lock_wait_snapshot)?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn interrupted_history_creation_postgres_14() -> Result<(), Box<dyn Error>> {
    with_postgres(
        "14",
        "history-creation",
        &interrupted_history_creation_leaves_no_history,
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn interrupted_history_creation_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres(
        "19",
        "history-creation",
        &interrupted_history_creation_leaves_no_history,
    )
}

/// A run that stops while it creates the history must not leave a history that the read-only
/// commands refuse.
async fn interrupted_history_creation_leaves_no_history(
    admin_url: &str,
) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = configured("interrupted", dir.path());
    apply_sql(
        &admin,
        "CREATE FUNCTION public.stop_at_index() RETURNS event_trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'stopped at the history index'; END $$;
         CREATE EVENT TRIGGER stop_at_index ON ddl_command_end
         WHEN TAG IN ('CREATE INDEX') EXECUTE FUNCTION public.stop_at_index()",
    )
    .await?;
    let error = migrator
        .up(&admin)
        .await
        .expect_err("the trigger stops history creation");
    assert!(
        format!("{error:?}").contains("stopped at the history index"),
        "{error:?}"
    );
    apply_sql(&admin, "DROP EVENT TRIGGER stop_at_index").await?;

    assert_eq!(migrator.plan_up(&admin).await?.migrations.len(), 1);
    assert_eq!(migrator.up(&admin).await?.applied.len(), 1);

    // A table that an earlier release left without its index: everything but `up` refuses
    // and says to run `up`.
    apply_sql(&admin, "DROP INDEX interrupted.flyway_schema_history_s_idx").await?;
    for (operation, result) in [
        ("status", migrator.status(&admin).await.map(|_| ())),
        ("validate", migrator.validate(&admin).await.map(|_| ())),
        ("plan_up", migrator.plan_up(&admin).await.map(|_| ())),
        ("repair", migrator.repair(&admin).await.map(|_| ())),
        ("fresh", migrator.fresh(&admin, true).await.map(|_| ())),
    ] {
        let error = result.expect_err(operation);
        assert!(
            matches!(error, SchemalaneError::Validation(ref message)
                if message.contains("Run `up` as the table owner")),
            "{operation}: {}",
            error_chain(&error)
        );
    }
    assert!(relation_present(&admin, "interrupted.items").await?);
    migrator.up(&admin).await?;
    migrator.validate(&admin).await?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn interrupted_history_creation_untrusted_postgres_14() -> Result<(), Box<dyn Error>> {
    with_postgres(
        "14",
        "history-untrusted",
        &untrusted_new_history_is_rolled_back,
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn interrupted_history_creation_untrusted_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres(
        "19",
        "history-untrusted",
        &untrusted_new_history_is_rolled_back,
    )
}

/// `fresh` never reads the history before it applies migrations, so creation must refuse an
/// untrusted new table itself. `CREATE INDEX CONCURRENTLY` cannot be rolled back afterwards.
async fn untrusted_new_history_is_rolled_back(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items_index.sql"),
        "CREATE INDEX CONCURRENTLY items_id_idx ON public.items (id);\n",
    )?;
    let migrator = configured("untrusted", dir.path());
    apply_sql(
        &admin,
        "CREATE TABLE public.items (id int);
         CREATE FUNCTION public.secure_history() RETURNS event_trigger LANGUAGE plpgsql AS $$
         DECLARE command record;
         BEGIN
             FOR command IN SELECT * FROM pg_catalog.pg_event_trigger_ddl_commands()
                 WHERE command_tag = 'CREATE TABLE'
                   AND object_identity LIKE '%flyway_schema_history'
             LOOP
                 EXECUTE 'ALTER TABLE ' || command.object_identity || ' ENABLE ROW LEVEL SECURITY';
             END LOOP;
         END $$;
         CREATE EVENT TRIGGER secure_history ON ddl_command_end
         WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION public.secure_history()",
    )
    .await?;

    let error = migrator
        .fresh(&admin, true)
        .await
        .expect_err("a history table with row-level security is refused");
    assert!(
        matches!(error, SchemalaneError::Validation(ref message)
            if message.contains("disable row-level security")),
        "{}",
        error_chain(&error)
    );
    assert!(!relation_present(&admin, "public.items_id_idx").await?);
    assert!(!relation_present(&admin, "untrusted.flyway_schema_history").await?);

    apply_sql(&admin, "DROP EVENT TRIGGER secure_history").await?;
    assert_eq!(migrator.fresh(&admin, true).await?.applied.len(), 1);
    assert!(relation_present(&admin, "public.items_id_idx").await?);
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn uncommitted_index_loss_postgres_14() -> Result<(), Box<dyn Error>> {
    with_postgres("14", "index-loss", &uncommitted_index_loss_gives_no_advice)
}

#[test]
#[ignore = "requires Docker daemon"]
fn uncommitted_index_loss_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "index-loss", &uncommitted_index_loss_gives_no_advice)
}

const DROP_NEW_SUCCESS_INDEX: &str = "\
CREATE OR REPLACE FUNCTION public.drop_success_index() RETURNS event_trigger
LANGUAGE plpgsql AS $$
DECLARE command record;
BEGIN
    FOR command IN SELECT * FROM pg_catalog.pg_event_trigger_ddl_commands()
        WHERE object_identity LIKE '%flyway_schema_history_s_idx'
    LOOP
        EXECUTE 'DROP INDEX ' || command.object_identity;
    END LOOP;
END $$;
CREATE EVENT TRIGGER drop_success_index ON ddl_command_end
WHEN TAG IN ('CREATE INDEX') EXECUTE FUNCTION public.drop_success_index()";

/// `up` cannot repair a success index that its own transaction lost, so the error must not
/// tell the user to run it.
async fn uncommitted_index_loss_gives_no_advice(admin_url: &str) -> Result<(), Box<dyn Error>> {
    fn expect_no_advice(case: &str, result: Result<RunReport, SchemalaneError>) {
        let error = result.expect_err(case);
        let detail = error_chain(&error);
        assert!(
            detail.contains("does not match the Schemalane history table structure"),
            "{case}: {detail}"
        );
        assert!(!detail.contains("Run `up`"), "{case}: {detail}");
    }

    let admin = pool(admin_url, 2)?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE public.items (id int);\n",
    )?;
    let migrator = configured("index_loss", dir.path());

    apply_sql(&admin, DROP_NEW_SUCCESS_INDEX).await?;
    expect_no_advice("new table", migrator.up(&admin).await);
    assert!(!relation_present(&admin, "index_loss.flyway_schema_history").await?);
    apply_sql(&admin, "DROP EVENT TRIGGER drop_success_index").await?;
    migrator.up(&admin).await?;

    apply_sql(&admin, "DROP INDEX index_loss.flyway_schema_history_s_idx").await?;
    apply_sql(&admin, DROP_NEW_SUCCESS_INDEX).await?;
    expect_no_advice("index repair", migrator.up(&admin).await);
    apply_sql(&admin, "DROP EVENT TRIGGER drop_success_index").await?;
    migrator.up(&admin).await?;

    fs::write(
        dir.path().join("V2__drop_index.sql"),
        "DROP INDEX index_loss.flyway_schema_history_s_idx;\n",
    )?;
    expect_no_advice("history insert", migrator.up(&admin).await);
    assert!(relation_present(&admin, "index_loss.flyway_schema_history_s_idx").await?);
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn moved_new_history_postgres_14() -> Result<(), Box<dyn Error>> {
    with_postgres("14", "moved-history", &moved_new_history_is_rolled_back)
}

#[test]
#[ignore = "requires Docker daemon"]
fn moved_new_history_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "moved-history", &moved_new_history_is_rolled_back)
}

/// A new history table that is gone from its name cannot be validated, so its creation must
/// not commit.
async fn moved_new_history_is_rolled_back(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE public.items (id int);\n",
    )?;
    let migrator = configured("moved", dir.path());
    apply_sql(
        &admin,
        "CREATE SCHEMA elsewhere;
         CREATE FUNCTION public.move_history() RETURNS event_trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF pg_catalog.to_regclass('moved.flyway_schema_history') IS NOT NULL THEN
                 ALTER TABLE moved.flyway_schema_history SET SCHEMA elsewhere;
             END IF;
         END $$;
         CREATE EVENT TRIGGER move_history ON ddl_command_end
         WHEN TAG IN ('CREATE INDEX') EXECUTE FUNCTION public.move_history()",
    )
    .await?;

    let error = migrator
        .up(&admin)
        .await
        .expect_err("the new history table left its name");
    assert!(
        matches!(error, SchemalaneError::Validation(ref message)
            if message.contains("the new table is not at this name")),
        "{}",
        error_chain(&error)
    );
    assert!(!relation_present(&admin, "elsewhere.flyway_schema_history").await?);
    assert!(!relation_present(&admin, "public.items").await?);
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_trust_postgres_18() -> Result<(), Box<dyn Error>> {
    with_postgres("18", "history-trust", &history_trust)
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_trust_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "history-trust", &history_trust)
}

#[test]
#[ignore = "requires Docker daemon"]
fn exact_history_contract_postgres_18() -> Result<(), Box<dyn Error>> {
    with_postgres("18", "exact-history-contract", &exact_history_contract)
}

#[test]
#[ignore = "requires Docker daemon"]
fn exact_history_contract_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "exact-history-contract", &exact_history_contract)
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_validation_gaps_postgres_18() -> Result<(), Box<dyn Error>> {
    with_postgres("18", "validation-gaps", &history_validation_gaps)
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_validation_gaps_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "validation-gaps", &history_validation_gaps)
}

#[test]
#[ignore = "requires Docker daemon"]
fn runner_owned_public_history_postgres_14() -> Result<(), Box<dyn Error>> {
    with_postgres("14", "public-history", &runner_owned_public_history)
}

#[test]
#[ignore = "requires Docker daemon"]
fn runner_owned_public_history_postgres_16() -> Result<(), Box<dyn Error>> {
    with_postgres("16", "public-history", &runner_owned_public_history)
}

#[test]
#[ignore = "requires Docker daemon"]
fn runner_owned_public_history_postgres_18() -> Result<(), Box<dyn Error>> {
    with_postgres("18", "public-history", &runner_owned_public_history)
}

#[test]
#[ignore = "requires Docker daemon"]
fn runner_owned_public_history_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "public-history", &runner_owned_public_history)
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_read_grants_postgres_14() -> Result<(), Box<dyn Error>> {
    with_postgres("14", "read-grants", &history_read_grants)
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_read_grants_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "read-grants", &history_read_grants)
}

// The exact reason each shape change is refused for. The owner is trusted at this point, so
// a rejection for any other reason (an untrusted owner, say) would hide the case under test.
const HISTORY_REJECTION: &str =
    "\"contract\".\"flyway_schema_history\" is not a trusted migration history relation: ";
const TABLE_STRUCTURE: &str = "the table does not match the Schemalane history table structure";
const REGULAR_TABLE: &str = "use a regular table without inheritance or partitions";
const ROW_SECURITY: &str = "disable row-level security and remove FORCE ROW LEVEL SECURITY";
const FOREIGN_KEYS: &str = "remove foreign keys to or from the history table";
const EXTRA_GRANTS: &str = "revoke table and column privileges other than SELECT, including every grant option, from roles other than the owner and effective role";

const HISTORY_SHAPE_CHANGES: &[(&str, &str, &str, &str)] = &[
    (
        "default",
        "ALTER TABLE contract.flyway_schema_history ALTER installed_on SET DEFAULT '2000-01-01'",
        "ALTER TABLE contract.flyway_schema_history ALTER installed_on SET DEFAULT now()",
        TABLE_STRUCTURE,
    ),
    (
        "check",
        "ALTER TABLE contract.flyway_schema_history ADD CHECK (installed_rank >= 0)",
        "ALTER TABLE contract.flyway_schema_history DROP CONSTRAINT flyway_schema_history_installed_rank_check",
        TABLE_STRUCTURE,
    ),
    (
        "generated",
        "ALTER TABLE contract.flyway_schema_history ADD COLUMN extra_rank int GENERATED ALWAYS AS (installed_rank) STORED",
        "ALTER TABLE contract.flyway_schema_history DROP COLUMN extra_rank",
        TABLE_STRUCTURE,
    ),
    (
        "domain",
        "ALTER TABLE contract.flyway_schema_history ALTER checksum TYPE contract.rank_domain",
        "ALTER TABLE contract.flyway_schema_history ALTER checksum TYPE integer",
        TABLE_STRUCTURE,
    ),
    (
        "exclusion",
        "ALTER TABLE contract.flyway_schema_history ADD CONSTRAINT no_duplicate_rank EXCLUDE USING btree (installed_rank WITH =)",
        "ALTER TABLE contract.flyway_schema_history DROP CONSTRAINT no_duplicate_rank",
        TABLE_STRUCTURE,
    ),
    (
        "attached partition",
        "ALTER TABLE contract.history_parent ATTACH PARTITION contract.flyway_schema_history FOR VALUES FROM (0) TO (10)",
        "ALTER TABLE contract.history_parent DETACH PARTITION contract.flyway_schema_history",
        REGULAR_TABLE,
    ),
    (
        "inactive policy",
        "CREATE POLICY history_policy ON contract.flyway_schema_history USING (true)",
        "DROP POLICY history_policy ON contract.flyway_schema_history",
        TABLE_STRUCTURE,
    ),
    (
        "active policy",
        "CREATE POLICY history_policy ON contract.flyway_schema_history USING (true); ALTER TABLE contract.flyway_schema_history ENABLE ROW LEVEL SECURITY",
        "ALTER TABLE contract.flyway_schema_history DISABLE ROW LEVEL SECURITY; DROP POLICY history_policy ON contract.flyway_schema_history",
        ROW_SECURITY,
    ),
    (
        "incoming foreign key",
        "ALTER TABLE contract.link ADD FOREIGN KEY (rank) REFERENCES contract.flyway_schema_history",
        "ALTER TABLE contract.link DROP CONSTRAINT link_rank_fkey",
        FOREIGN_KEYS,
    ),
    (
        "table grant",
        "GRANT INSERT ON contract.flyway_schema_history TO other_reader",
        "REVOKE INSERT ON contract.flyway_schema_history FROM other_reader",
        EXTRA_GRANTS,
    ),
    (
        "column grant",
        "GRANT UPDATE (success) ON contract.flyway_schema_history TO other_reader",
        "REVOKE UPDATE (success) ON contract.flyway_schema_history FROM other_reader",
        EXTRA_GRANTS,
    ),
    (
        "extra index",
        "CREATE INDEX other_idx ON contract.flyway_schema_history (description)",
        "DROP INDEX contract.other_idx",
        TABLE_STRUCTURE,
    ),
    (
        "extended statistics",
        "CREATE STATISTICS contract.history_stats ON version, description FROM contract.flyway_schema_history",
        "DROP STATISTICS contract.history_stats",
        TABLE_STRUCTURE,
    ),
    (
        "view",
        "ALTER TABLE contract.flyway_schema_history RENAME TO history_saved; CREATE VIEW contract.flyway_schema_history AS SELECT * FROM contract.history_saved; GRANT SELECT ON contract.flyway_schema_history TO app_runner",
        "DROP VIEW contract.flyway_schema_history; ALTER TABLE contract.history_saved RENAME TO flyway_schema_history",
        REGULAR_TABLE,
    ),
];

async fn exact_history_contract(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let runner = create_runner(&admin, admin_url).await?;
    let dir = TempDir::new()?;
    let migrator = with_delegated_history("contract", dir.path());
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    install_history(
        &admin,
        "contract",
        "flyway_schema_history",
        "flyway_schema_history_pk",
        "flyway_schema_history_s_idx",
    )
    .await?;
    let ddl = admin.get().await?;
    set_history_reader(&admin, "contract", "flyway_schema_history", true).await?;
    ddl.batch_execute(
        "GRANT INSERT ON contract.flyway_schema_history TO app_runner;
         CREATE ROLE other_reader;
         CREATE DOMAIN contract.rank_domain AS integer;
         CREATE TABLE contract.link (rank int REFERENCES contract.flyway_schema_history);
         ALTER TABLE contract.link DROP CONSTRAINT link_rank_fkey;
         CREATE TABLE contract.history_parent
           (LIKE contract.flyway_schema_history INCLUDING ALL)
           PARTITION BY RANGE (installed_rank)",
    )
    .await?;
    migrator.up(&runner).await?;
    let mut failures = Vec::new();
    for &(case, add, remove, reason) in HISTORY_SHAPE_CHANGES {
        ddl.batch_execute(add).await?;
        let expected = format!("{HISTORY_REJECTION}{reason}");
        let results = [
            ("status", migrator.status(&runner).await.map(drop)),
            ("validate", migrator.validate(&runner).await.map(drop)),
            ("plan", migrator.plan_up(&runner).await.map(drop)),
            ("up", migrator.up(&runner).await.map(drop)),
            ("repair", migrator.repair(&runner).await.map(drop)),
        ];
        for (operation, result) in results {
            match result {
                Err(SchemalaneError::Validation(message)) if message == expected => {}
                other => failures.push(format!(
                    "{case}: {operation}: expected {expected:?}, got {other:?}"
                )),
            }
        }
        ddl.batch_execute(remove).await?;
        migrator.status(&runner).await?;
    }

    ddl.batch_execute(
        "CREATE ROLE history_owner NOLOGIN;
         ALTER ROLE app_runner NOINHERIT;
         GRANT history_owner TO app_runner WITH INHERIT FALSE;
         GRANT USAGE ON SCHEMA contract TO history_owner;
         REVOKE ALL PRIVILEGES ON contract.flyway_schema_history FROM app_runner;
         ALTER TABLE contract.flyway_schema_history OWNER TO history_owner",
    )
    .await?;
    let mut role_config = runner_config(admin_url)?;
    role_config.options("-c role=history_owner");
    let role_pool = configured_pool(role_config, 1)?;
    let identities: (String, String) = {
        let connection = role_pool.get().await?;
        let row = connection
            .query_one("SELECT session_user::text, current_user::text", &[])
            .await?;
        (row.get(0), row.get(1))
    };
    assert_eq!(
        identities,
        ("app_runner".to_owned(), "history_owner".to_owned())
    );
    let owner_migrator = configured("contract", dir.path());
    fs::write(dir.path().join("V2__start.sql"), "SELECT 1")?;
    match owner_migrator.up(&role_pool).await {
        Ok(report) => {
            assert_eq!(report.skipped, 1);
            assert_eq!(report.applied.len(), 1);
            assert_eq!(history_rows(&admin, "contract").await?, 2);
        }
        Err(error) => failures.push(format!("effective owner after SET ROLE: {error}")),
    }
    ddl.batch_execute(
        "GRANT SELECT, INSERT, MAINTAIN ON contract.flyway_schema_history TO app_runner",
    )
    .await?;
    if let Err(error) = migrator.up(&runner).await {
        failures.push(format!(
            "explicit delegation to a non-superuser owner: {error}"
        ));
    }
    ddl.batch_execute("ALTER SCHEMA contract OWNER TO app_runner")
        .await?;
    let deferred_error = migrator
        .up_deferred(&runner, &DeferPolicy::default())
        .await
        .expect_err("deferred mode requires effective history ownership");
    assert!(
        matches!(&deferred_error, SchemalaneError::Validation(message)
            if message == "\"contract\".\"flyway_schema_history\" is not a trusted migration history relation: owner \"history_owner\" differs from the effective role. Deferred operations require the effective role to own the history table"),
        "{deferred_error}"
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

async fn history_validation_gaps(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let runner = create_runner(&admin, admin_url).await?;
    owner_check_does_not_run(&admin, &runner).await?;
    substituted_table_check_does_not_run(&admin).await?;
    inbound_foreign_key_does_not_run_on_repair(&admin).await?;
    create_grant_blocks_delegated_up_and_fresh(&admin).await?;
    Ok(())
}

async fn owner_check_does_not_run(admin: &Pool, runner: &Pool) -> Result<(), Box<dyn Error>> {
    let schema = "owner_check";
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = configured(schema, dir.path());
    assert_eq!(migrator.up(admin).await?.applied.len(), 1);
    let ddl = admin.get().await?;
    ddl.batch_execute(
        "CREATE TABLE owner_check.plant_log (id int);
         CREATE FUNCTION owner_check.planted(rank integer) RETURNS boolean
           LANGUAGE plpgsql AS $$ BEGIN INSERT INTO owner_check.plant_log VALUES (rank); RETURN true; END $$;
         ALTER TABLE owner_check.flyway_schema_history OWNER TO app_runner;
         GRANT USAGE ON SCHEMA owner_check TO app_runner;
         GRANT SELECT, INSERT, DELETE, MAINTAIN ON owner_check.flyway_schema_history TO app_runner;
         GRANT INSERT ON owner_check.items TO app_runner;
         CREATE ROLE owner_planter NOLOGIN;
         GRANT app_runner TO owner_planter;
         SET ROLE owner_planter;
         ALTER TABLE owner_check.flyway_schema_history
           ADD CONSTRAINT planted CHECK (owner_check.planted(installed_rank)) NOT VALID;
         RESET ROLE;",
    )
    .await?;
    fs::write(
        dir.path().join("V2__next.sql"),
        "INSERT INTO items VALUES (2);\n",
    )?;
    for (operation, result) in [
        ("status", migrator.status(runner).await.map(|_| ())),
        ("validate", migrator.validate(runner).await.map(|_| ())),
        ("plan", migrator.plan_up(runner).await.map(|_| ())),
        ("repair", migrator.repair(runner).await.map(|_| ())),
        ("up", migrator.up(runner).await.map(|_| ())),
    ] {
        let error = result.expect_err(operation);
        assert!(
            matches!(error, SchemalaneError::Validation(ref message)
                if message.contains("\"owner_check\".\"flyway_schema_history\"")
                    && message.contains("does not match the Schemalane history table structure")),
            "{operation}: {}",
            error_chain(&error)
        );
    }
    let planted: i64 = ddl
        .query_one("SELECT count(*) FROM owner_check.plant_log", &[])
        .await?
        .get(0);
    assert_eq!(planted, 0);
    assert_eq!(history_rows(admin, schema).await?, 1);
    Ok(())
}

async fn substituted_table_check_does_not_run(admin: &Pool) -> Result<(), Box<dyn Error>> {
    let schema = "swap_hist";
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let mut migrator = configured(schema, dir.path());
    assert_eq!(migrator.up(admin).await?.applied.len(), 1);
    let original: u32 = admin
        .get()
        .await?
        .query_one(
            "SELECT c.oid FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'swap_hist' AND c.relname = 'flyway_schema_history'",
            &[],
        )
        .await?
        .get(0);
    fs::write(
        dir.path().join("V2__swap.rs"),
        "// executor swaps the history schema\n",
    )?;
    migrator.register_rust_migration(
        "V2__swap.rs",
        RustMigrationExecutor::new(|client| {
            Box::pin(async move {
                client
                    .batch_execute(
                        "CREATE TABLE public.swap_plant_log (id int);
                         ALTER SCHEMA swap_hist RENAME TO swap_hist_old;
                         CREATE SCHEMA swap_hist;
                         CREATE TABLE swap_hist.flyway_schema_history (
                           \"installed_rank\" INTEGER NOT NULL,
                           \"version\" VARCHAR(50),
                           \"description\" VARCHAR(200) NOT NULL,
                           \"type\" VARCHAR(20) NOT NULL,
                           \"script\" VARCHAR(1000) NOT NULL,
                           \"checksum\" INTEGER,
                           \"installed_by\" VARCHAR(100) NOT NULL,
                           \"installed_on\" TIMESTAMP NOT NULL DEFAULT now(),
                           \"execution_time\" INTEGER NOT NULL,
                           \"success\" BOOLEAN NOT NULL,
                           CONSTRAINT flyway_schema_history_pk PRIMARY KEY (\"installed_rank\")
                         );
                         CREATE INDEX flyway_schema_history_s_idx
                           ON swap_hist.flyway_schema_history (\"success\");
                         CREATE FUNCTION swap_hist.planted(rank integer) RETURNS boolean
                           LANGUAGE plpgsql AS $$ BEGIN INSERT INTO public.swap_plant_log VALUES (rank); RETURN true; END $$;
                         ALTER TABLE swap_hist.flyway_schema_history
                           ADD CONSTRAINT planted CHECK (swap_hist.planted(installed_rank));
                         CREATE TABLE swap_hist.items (id int);",
                    )
                    .await
            })
        }),
    );
    let error = migrator
        .up(admin)
        .await
        .expect_err("substituted history must be rejected");
    let SchemalaneError::AppliedNotRecorded { source, .. } = &error else {
        panic!("expected the applied-but-unrecorded error, got {error}");
    };
    assert!(
        matches!(&**source, SchemalaneError::Validation(message)
            if message.contains("does not match the Schemalane history table structure")),
        "{error}"
    );
    let message = error.to_string();
    assert!(message.contains("revalidate"), "{message}");
    assert!(!message.contains("INSERT INTO"), "{message}");
    let planted: i64 = admin
        .get()
        .await?
        .query_one("SELECT count(*) FROM public.swap_plant_log", &[])
        .await?
        .get(0);
    assert_eq!(planted, 0);
    let still_original: bool = admin
        .get()
        .await?
        .query_one(
            "SELECT c.oid = $1 FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = 'swap_hist_old' AND c.relname = 'flyway_schema_history'",
            &[&original],
        )
        .await?
        .get(0);
    assert!(still_original);
    assert_eq!(history_rows(admin, "swap_hist_old").await?, 1);
    let substitute_rows: i64 = admin
        .get()
        .await?
        .query_one("SELECT count(*) FROM swap_hist.flyway_schema_history", &[])
        .await?
        .get(0);
    assert_eq!(substitute_rows, 0);
    Ok(())
}

async fn inbound_foreign_key_does_not_run_on_repair(admin: &Pool) -> Result<(), Box<dyn Error>> {
    let schema = "fk_repair";
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = configured(schema, dir.path());
    assert_eq!(migrator.up(admin).await?.applied.len(), 1);
    let ddl = admin.get().await?;
    ddl.batch_execute(
        "INSERT INTO fk_repair.flyway_schema_history (
           \"installed_rank\", \"version\", \"description\", \"type\", \"script\",
           \"checksum\", \"installed_by\", \"execution_time\", \"success\"
         ) VALUES (2, '2', 'failed', 'SQL', 'V2__failed.sql', NULL, 'postgres', 0, false);
         CREATE TABLE public.fk_repair_log (id int);
         CREATE TABLE fk_repair.child (rank integer PRIMARY KEY);
         ALTER TABLE fk_repair.child
           ADD CONSTRAINT child_rank_fkey FOREIGN KEY (rank)
           REFERENCES fk_repair.flyway_schema_history (installed_rank) ON DELETE CASCADE;
         INSERT INTO fk_repair.child VALUES (2);
         CREATE FUNCTION public.fk_repair_log_fn() RETURNS trigger
           LANGUAGE plpgsql AS $$ BEGIN INSERT INTO public.fk_repair_log VALUES (OLD.rank); RETURN OLD; END $$;
         CREATE TRIGGER child_del AFTER DELETE ON fk_repair.child
           FOR EACH ROW EXECUTE FUNCTION public.fk_repair_log_fn();",
    )
    .await?;
    let error = migrator
        .repair(admin)
        .await
        .expect_err("repair must reject the foreign key");
    assert!(
        matches!(error, SchemalaneError::Validation(ref message)
            if message.contains("remove foreign keys to or from the history table")),
        "{error}"
    );
    let logged: i64 = ddl
        .query_one("SELECT count(*) FROM public.fk_repair_log", &[])
        .await?
        .get(0);
    assert_eq!(logged, 0);
    assert_eq!(history_rows(admin, schema).await?, 2);
    Ok(())
}

async fn create_grant_blocks_delegated_up_and_fresh(admin: &Pool) -> Result<(), Box<dyn Error>> {
    let schema = "create_grant";
    let dir = TempDir::new()?;
    let ddl = admin.get().await?;
    ddl.batch_execute(
        "CREATE ROLE create_other NOLOGIN;
         CREATE ROLE delegated_owner NOLOGIN;
         CREATE SCHEMA create_grant;
         CREATE TABLE create_grant.kept (id int);
         GRANT CREATE ON SCHEMA create_grant TO create_other;",
    )
    .await?;
    let migrator = with_delegated_history(schema, dir.path());
    let fresh_without_history = migrator
        .fresh(admin, true)
        .await
        .expect_err("CREATE grant must block fresh until history can be locked");
    assert!(
        matches!(fresh_without_history, SchemalaneError::Validation(ref message)
            if message.contains("\"create_grant\".\"flyway_schema_history\"")
                && message.contains("Initialize canonical history")),
        "{fresh_without_history}"
    );
    assert!(relation_present(admin, "create_grant.kept").await?);
    migrator.up(admin).await?;
    ddl.batch_execute("ALTER TABLE create_grant.flyway_schema_history OWNER TO delegated_owner")
        .await?;
    fs::write(
        dir.path().join("V1__marker.sql"),
        "CREATE TABLE applied_marker (id int);\n",
    )?;
    let up_error = migrator
        .up(admin)
        .await
        .expect_err("CREATE grant must block up");
    assert!(
        matches!(up_error, SchemalaneError::Validation(ref message)
            if message.contains("\"create_grant\".\"flyway_schema_history\"")
                && message.contains("CREATE")),
        "{up_error}"
    );
    assert!(relation_present(admin, "create_grant.kept").await?);
    assert!(!relation_present(admin, "create_grant.applied_marker").await?);
    let fresh_error = migrator
        .fresh(admin, true)
        .await
        .expect_err("CREATE grant must block fresh");
    assert!(
        matches!(fresh_error, SchemalaneError::Validation(ref message) if message.contains("CREATE")),
        "{fresh_error}"
    );
    assert!(relation_present(admin, "create_grant.kept").await?);
    assert!(!relation_present(admin, "create_grant.applied_marker").await?);
    ddl.batch_execute("ALTER TABLE create_grant.flyway_schema_history OWNER TO postgres")
        .await?;
    assert_eq!(migrator.fresh(admin, true).await?.applied.len(), 1);
    assert!(!relation_present(admin, "create_grant.kept").await?);
    assert!(relation_present(admin, "create_grant.applied_marker").await?);
    Ok(())
}

async fn runner_owned_public_history(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    create_runner(&admin, admin_url).await?;
    let mut config = runner_config(admin_url)?;
    config.options("-c search_path=public,pg_catalog");
    let runner = configured_pool(config, 1)?;
    let ddl = admin.get().await?;
    ddl.batch_execute(
        "CREATE ROLE public_creator NOLOGIN;
         CREATE ROLE public_database_owner NOLOGIN;
         ALTER DATABASE postgres OWNER TO public_database_owner;
         ALTER SCHEMA public OWNER TO pg_database_owner;
         GRANT USAGE, CREATE ON SCHEMA public TO PUBLIC;
         SET ROLE public_creator;
         CREATE TABLE public.creator_table (id integer);
         RESET ROLE;",
    )
    .await?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id integer); INSERT INTO items VALUES (1);",
    )?;
    let migrator = configured("public", dir.path());
    assert_eq!(migrator.up(&runner).await?.applied.len(), 1);
    assert_eq!(migrator.status(&runner).await?.summary.pending, 0);
    assert_eq!(migrator.validate(&runner).await?.summary.pending, 0);
    assert!(migrator.plan_up(&runner).await?.migrations.is_empty());
    assert_eq!(migrator.repair(&runner).await?.failed_rows_removed, []);
    assert!(relation_present(&admin, "public.items").await?);
    assert!(relation_present(&admin, "public.creator_table").await?);
    assert_eq!(history_rows(&admin, "public").await?, 1);
    ddl.batch_execute("ALTER SCHEMA public OWNER TO public_database_owner")
        .await?;
    assert_eq!(migrator.up(&runner).await?.skipped, 1);
    Ok(())
}

fn error_chain(error: &dyn Error) -> String {
    let mut detail = error.to_string();
    let mut current = error.source();
    while let Some(next) = current {
        detail.push_str(" | ");
        detail.push_str(&next.to_string());
        current = next.source();
    }
    detail
}

async fn history_trust(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let runner = create_runner(&admin, admin_url).await?;
    let dir = TempDir::new()?;
    let migrator = configured("history_trust", dir.path());
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int)",
    )?;
    assert_eq!(migrator.up(&admin).await?.applied.len(), 1);
    let ddl = admin.get().await?;
    ddl.batch_execute(
        "CREATE ROLE history_owner NOLOGIN;
         GRANT USAGE ON SCHEMA history_trust TO app_runner;
         GRANT SELECT, INSERT, DELETE, MAINTAIN ON history_trust.flyway_schema_history TO app_runner;
         GRANT INSERT ON history_trust.items TO app_runner;
         CREATE FUNCTION history_trust.identity_trigger() RETURNS trigger
           LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;",
    ).await?;
    fs::write(
        dir.path().join("V2__insert.sql"),
        "INSERT INTO items VALUES (2)",
    )?;

    assert_plain_mode_refusal(&migrator.up(&runner).await, NEEDS_DELEGATION);
    let plan_error = migrator
        .plan_up(&runner)
        .await
        .expect_err("dry run must check the history owner");
    assert!(
        plan_error
            .to_string()
            .contains("--allow-delegated-history-owner"),
        "{plan_error}"
    );
    let delegated = with_delegated_history("history_trust", dir.path());
    assert_eq!(delegated.up(&runner).await?.applied.len(), 1);
    ddl.batch_execute(
        "REVOKE ALL PRIVILEGES ON history_trust.flyway_schema_history FROM app_runner;
         ALTER TABLE history_trust.flyway_schema_history OWNER TO pg_database_owner",
    )
    .await?;
    ddl.batch_execute(
        "GRANT SELECT, INSERT, DELETE, MAINTAIN ON history_trust.flyway_schema_history TO app_runner",
    )
    .await?;
    assert_history_rejection(delegated.up(&runner).await, "owner \"pg_database_owner\"");
    // Plain mode refuses it too: the runner cannot assume pg_database_owner, and a superuser
    // can, which delegation alone would allow.
    assert_plain_mode_refusal(
        &migrator.up(&runner).await,
        "owner \"pg_database_owner\" is not the effective role and cannot be assumed with SET ROLE. Transfer ownership or grant SET membership",
    );
    assert_plain_mode_refusal(&migrator.up(&admin).await, NEEDS_DELEGATION);
    ddl.batch_execute(
        "GRANT history_owner TO app_runner;
         ALTER TABLE history_trust.flyway_schema_history OWNER TO history_owner;
         GRANT SELECT, INSERT, DELETE, MAINTAIN ON history_trust.flyway_schema_history TO app_runner",
    )
    .await?;
    assert_eq!(delegated.up(&runner).await?.skipped, 2);

    ddl.batch_execute("ALTER TABLE history_trust.flyway_schema_history OWNER TO history_owner")
        .await?;
    fs::write(
        dir.path().join("V3__insert.sql"),
        "INSERT INTO items VALUES (3)",
    )?;
    reject_unsafe_history_metadata(&admin, &runner, &ddl, &migrator, &delegated).await?;

    assert_plain_mode_refusal(&migrator.up(&runner).await, NEEDS_DELEGATION);
    assert_eq!(delegated.up(&runner).await?.applied.len(), 1);
    ddl.batch_execute("ALTER TABLE history_trust.flyway_schema_history OWNER TO app_runner")
        .await?;
    ddl.batch_execute("REVOKE history_owner FROM app_runner")
        .await?;
    ddl.batch_execute(
        "CREATE TABLE history_trust.commit_log (id int);
         GRANT INSERT ON history_trust.commit_log TO app_runner;
         CREATE FUNCTION history_trust.log_item() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO commit_log VALUES (NEW.id); RETURN NULL; END $$;
         CREATE CONSTRAINT TRIGGER log_item AFTER INSERT ON history_trust.items
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION history_trust.log_item()",
    )
    .await?;
    fs::write(
        dir.path().join("V4__insert.sql"),
        "INSERT INTO items VALUES (4)",
    )?;
    assert_eq!(migrator.up(&runner).await?.applied.len(), 1);
    let logged: i32 = ddl
        .query_one("SELECT id FROM history_trust.commit_log", &[])
        .await?
        .get(0);
    assert_eq!(logged, 4);
    ddl.batch_execute("ALTER SCHEMA history_trust OWNER TO history_owner")
        .await?;
    assert_history_rejection(migrator.up(&runner).await, "schema owner \"history_owner\"");
    ddl.batch_execute("ALTER SCHEMA history_trust OWNER TO postgres")
        .await?;

    let snapshot = dir.path().join("V5__snapshot.sql");
    fs::write(
        &snapshot,
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT 'fixture'",
    )?;
    let error = migrator
        .up(&runner)
        .await
        .expect_err("imported snapshots must be rejected");
    assert!(
        error
            .to_string()
            .contains("Remove SET TRANSACTION SNAPSHOT"),
        "{error}"
    );
    let plan_error = migrator
        .plan_up(&runner)
        .await
        .expect_err("dry run must reject imported snapshots");
    assert!(
        plan_error
            .to_string()
            .contains("Remove SET TRANSACTION SNAPSHOT"),
        "{plan_error}"
    );
    fs::remove_file(snapshot)?;
    drop(ddl);

    history_owner_change_is_rechecked(&admin, &runner, &dir).await?;
    failed_migration_reports_history_rejection(&admin).await?;
    history_with_explicit_transactions(&admin).await?;

    let deferred_dir = TempDir::new()?;
    fs::write(
        deferred_dir.path().join("V1__history_rls.sql"),
        "ALTER TABLE flyway_schema_history FORCE ROW LEVEL SECURITY",
    )?;
    let deferred = configured("history_trust_deferred", deferred_dir.path());
    let error = deferred
        .up_deferred(&admin, &DeferPolicy::default())
        .await
        .expect_err("deferred writes must validate changes made by the migration itself");
    assert!(
        error
            .to_string()
            .contains("remove FORCE ROW LEVEL SECURITY"),
        "{error}"
    );
    assert_eq!(history_rows(&admin, "history_trust_deferred").await?, 0);
    Ok(())
}

async fn reject_unsafe_history_metadata(
    admin: &Pool,
    runner: &Pool,
    ddl: &tokio_postgres::Client,
    migrator: &SchemalaneMigrator,
    delegated: &SchemalaneMigrator,
) -> Result<(), Box<dyn Error>> {
    for (add, remove, diagnosis) in [
        (
            "CREATE TRIGGER history_insert BEFORE INSERT ON history_trust.flyway_schema_history
               FOR EACH ROW EXECUTE FUNCTION history_trust.identity_trigger()",
            "DROP TRIGGER history_insert ON history_trust.flyway_schema_history",
            "drop user trigger \"history_insert\"",
        ),
        (
            "CREATE RULE history_insert AS ON INSERT TO history_trust.flyway_schema_history DO INSTEAD NOTHING",
            "DROP RULE history_insert ON history_trust.flyway_schema_history",
            "drop user rule \"history_insert\"",
        ),
        (
            "ALTER TABLE history_trust.flyway_schema_history FORCE ROW LEVEL SECURITY",
            "ALTER TABLE history_trust.flyway_schema_history NO FORCE ROW LEVEL SECURITY",
            "remove FORCE ROW LEVEL SECURITY",
        ),
        (
            "ALTER TABLE history_trust.flyway_schema_history ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE history_trust.flyway_schema_history DISABLE ROW LEVEL SECURITY",
            "disable row-level security",
        ),
    ] {
        ddl.batch_execute(add).await?;
        assert_plain_mode_refusal(&migrator.up(runner).await, NEEDS_DELEGATION);
        assert_plain_mode_refusal(&migrator.up(admin).await, NEEDS_DELEGATION);
        assert_history_rejection(delegated.up(runner).await, diagnosis);
        let error = delegated
            .repair(runner)
            .await
            .expect_err("repair must validate history");
        assert!(error.to_string().contains(diagnosis), "{error}");
        ddl.batch_execute(remove).await?;
        assert_eq!(history_rows(admin, "history_trust").await?, 2);
    }
    Ok(())
}

async fn history_with_explicit_transactions(admin: &Pool) -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__commit.sql"),
        "CREATE TABLE items (id int); COMMIT;",
    )?;
    fs::write(
        dir.path().join("V2__begin.sql"),
        "COMMIT; BEGIN ISOLATION LEVEL REPEATABLE READ; SAVEPOINT fixture;
         INSERT INTO items VALUES (1); ROLLBACK TO SAVEPOINT fixture; INSERT INTO items VALUES (2)",
    )?;
    fs::write(
        dir.path().join("V3__chain.sql"),
        "COMMIT AND CHAIN; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; INSERT INTO items VALUES (3)",
    )?;
    let migrator = configured("history_trust_transactions", dir.path());
    assert_eq!(migrator.up(admin).await?.applied.len(), 3);
    assert_eq!(history_rows(admin, "history_trust_transactions").await?, 3);
    let rows: Vec<i32> = admin
        .get()
        .await?
        .query(
            "SELECT id FROM history_trust_transactions.items ORDER BY id",
            &[],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(rows, [2, 3]);
    Ok(())
}

async fn failed_migration_reports_history_rejection(admin: &Pool) -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let script = "V1__failed.rs";
    fs::write(
        dir.path().join(script),
        "// executor registered in the test",
    )?;
    let mut migrator = configured("history_trust_failed", dir.path());
    migrator.register_rust_migration(
        script,
        RustMigrationExecutor::new(|client| {
            Box::pin(async {
                client
                    .batch_execute("ALTER TABLE flyway_schema_history FORCE ROW LEVEL SECURITY")
                    .await?;
                client.batch_execute("SELECT 1 / 0").await
            })
        }),
    );
    let error = migrator
        .up(admin)
        .await
        .expect_err("history diagnosis must reach the caller");
    assert!(
        matches!(error, SchemalaneError::FailedHistoryWrite { ref migration, ref history }
        if matches!(&**migration, SchemalaneError::MigrationExecution { source, .. }
            if source.code() == Some(&SqlState::DIVISION_BY_ZERO))
        && history.to_string().contains("remove FORCE ROW LEVEL SECURITY")),
        "{error}"
    );
    assert_eq!(history_rows(admin, "history_trust_failed").await?, 0);

    let mut migrator = configured("history_trust_open", dir.path());
    migrator.register_rust_migration(
        script,
        RustMigrationExecutor::new(|client| {
            Box::pin(async {
                client
                    .batch_execute("CREATE TABLE history_trust_open.committed_effect (id int)")
                    .await?;
                client
                    .batch_execute(
                        "BEGIN ISOLATION LEVEL REPEATABLE READ;
                         CREATE TABLE history_trust_open.pending_effect (id int)",
                    )
                    .await
            })
        }),
    );
    let error = migrator
        .up(admin)
        .await
        .expect_err("history needs its own transaction");
    assert!(
        matches!(&error, SchemalaneError::MigrationEffectsUnknown { version, script: name, source }
        if version == "1" && name == script && source.to_string().contains("left a transaction open")),
        "{error}"
    );
    assert!(error.to_string().contains("before rerunning"), "{error}");
    assert!(relation_present(admin, "history_trust_open.committed_effect").await?);
    assert!(!relation_present(admin, "history_trust_open.pending_effect").await?);
    assert_eq!(history_rows(admin, "history_trust_open").await?, 0);
    Ok(())
}

const NEEDS_DELEGATION: &str =
    "delegated history ownership requires --allow-delegated-history-owner";

/// Plain mode refuses with exactly this reason, naming the relation, and no other.
#[track_caller]
fn assert_plain_mode_refusal(result: &Result<RunReport, SchemalaneError>, reason: &str) {
    let expected = format!(
        "\"history_trust\".\"flyway_schema_history\" is not a trusted migration history relation: {reason}"
    );
    assert!(
        matches!(&result, Err(SchemalaneError::Validation(message)) if *message == expected),
        "expected {expected:?}, got {result:?}"
    );
}

#[track_caller]
fn assert_history_rejection(result: Result<RunReport, SchemalaneError>, diagnosis: &str) {
    let error = result.expect_err("the history table must be rejected");
    assert!(
        matches!(error, SchemalaneError::Validation(ref message)
        if message.contains("\"history_trust\".\"flyway_schema_history\"")
            && message.contains(diagnosis)),
        "{error}"
    );
}

struct PauseBeforeMigration {
    ready: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    resume: Mutex<mpsc::Receiver<()>>,
}

impl MigrationObserver for PauseBeforeMigration {
    fn on_migration_start(&self, _: &MigrationStarted) {
        if let Some(ready) = self.ready.lock().unwrap().take() {
            ready.send(()).unwrap();
            self.resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
    }
}

async fn history_owner_change_is_rechecked(
    admin: &Pool,
    runner: &Pool,
    dir: &TempDir,
) -> Result<(), Box<dyn Error>> {
    fs::write(
        dir.path().join("V5__concurrent_owner.sql"),
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; INSERT INTO items VALUES (5)",
    )?;
    let migrator = configured("history_trust", dir.path());
    let (ready, waiting) = tokio::sync::oneshot::channel();
    let (resume, paused) = mpsc::channel();
    let observer = PauseBeforeMigration {
        ready: Mutex::new(Some(ready)),
        resume: Mutex::new(paused),
    };
    let runner = runner.clone();
    let migration =
        tokio::spawn(async move { migrator.up_with_observer(&runner, &observer).await });
    tokio::time::timeout(Duration::from_secs(5), waiting).await??;

    let mut client = admin.get().await?;
    let ddl = client.transaction().await?;
    ddl.batch_execute(
        "ALTER TABLE history_trust.flyway_schema_history OWNER TO history_owner;
        GRANT SELECT, INSERT, MAINTAIN ON history_trust.flyway_schema_history TO app_runner",
    )
    .await?;
    resume.send(())?;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = ddl
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks
                 WHERE relation = 'history_trust.flyway_schema_history'::regclass
                   AND mode = 'ShareUpdateExclusiveLock' AND NOT granted)",
                    &[],
                )
                .await?
                .get(0);
            if waiting {
                break Ok::<_, tokio_postgres::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    ddl.commit().await?;
    assert_history_rejection(migration.await?, "owner \"history_owner\"");
    assert_eq!(history_rows(admin, "history_trust").await?, 4);
    let inserted: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM history_trust.items WHERE id = 5)",
            &[],
        )
        .await?
        .get(0);
    assert!(!inserted);
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn index_schema_create_postgres_18() -> Result<(), Box<dyn Error>> {
    with_postgres("18", "index-create", &index_requires_create_on_schema)
}

#[test]
#[ignore = "requires Docker daemon"]
fn index_schema_create_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "index-create", &index_requires_create_on_schema)
}

#[test]
#[ignore = "requires Docker daemon"]
fn long_identifiers_postgres_18() -> Result<(), Box<dyn Error>> {
    with_postgres("18", "long-identifiers", &long_identifiers)
}

#[test]
#[ignore = "requires Docker daemon"]
fn long_identifiers_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "long-identifiers", &long_identifiers)
}

#[test]
#[ignore = "requires Docker daemon"]
fn truncated_spelling_keeps_success_index_postgres_18() -> Result<(), Box<dyn Error>> {
    with_postgres("18", "spellings", &truncated_spelling_keeps_success_index)
}

#[test]
#[ignore = "requires Docker daemon"]
fn truncated_spelling_keeps_success_index_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "spellings", &truncated_spelling_keeps_success_index)
}

#[test]
#[ignore = "requires Docker daemon"]
fn tablespace_denial_is_not_schema_create_postgres_18() -> Result<(), Box<dyn Error>> {
    with_postgres("18", "tablespace", &tablespace_denial_is_not_schema_create)
}

#[test]
#[ignore = "requires Docker daemon"]
fn tablespace_denial_is_not_schema_create_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "tablespace", &tablespace_denial_is_not_schema_create)
}

#[test]
#[ignore = "requires Docker daemon"]
fn released_success_index_postgres_14() -> Result<(), Box<dyn Error>> {
    with_postgres("14", "upgrade", &released_success_index_is_kept)
}

#[test]
#[ignore = "requires Docker daemon"]
fn released_success_index_postgres_15() -> Result<(), Box<dyn Error>> {
    with_postgres("15", "upgrade", &released_success_index_is_kept)
}

#[test]
#[ignore = "requires Docker daemon"]
fn released_success_index_postgres_16() -> Result<(), Box<dyn Error>> {
    with_postgres("16", "upgrade", &released_success_index_is_kept)
}

#[test]
#[ignore = "requires Docker daemon"]
fn released_success_index_postgres_17() -> Result<(), Box<dyn Error>> {
    with_postgres("17", "upgrade", &released_success_index_is_kept)
}

#[test]
#[ignore = "requires Docker daemon"]
fn released_success_index_postgres_18() -> Result<(), Box<dyn Error>> {
    with_postgres("18", "upgrade", &released_success_index_is_kept)
}

#[test]
#[ignore = "requires Docker daemon"]
fn released_success_index_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres("19", "upgrade", &released_success_index_is_kept)
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_spellings_keep_one_success_index_postgres_18() -> Result<(), Box<dyn Error>> {
    with_postgres(
        "18",
        "index-lock",
        &concurrent_spellings_keep_one_success_index,
    )
}

#[test]
#[ignore = "requires Docker daemon"]
fn concurrent_spellings_keep_one_success_index_postgres_19() -> Result<(), Box<dyn Error>> {
    with_postgres(
        "19",
        "index-lock",
        &concurrent_spellings_keep_one_success_index,
    )
}

async fn history_read_grants(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let runner = create_runner(&admin, admin_url).await?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = configured("read_grants", dir.path());
    assert_eq!(migrator.up(&admin).await?.applied.len(), 1);
    apply_sql(
        &admin,
        "CREATE ROLE reporter NOLOGIN; CREATE ROLE writer NOLOGIN",
    )
    .await?;
    let version = server_version(&admin).await?;
    select_grants_allow_history_use(&admin, &migrator).await?;
    reject_other_table_privileges(&admin, &migrator, version).await?;
    reject_other_column_privileges(&admin, &migrator).await?;
    apply_sql(&admin, "GRANT CREATE ON SCHEMA read_grants TO writer").await?;
    migrator.status(&admin).await?;
    apply_sql(&admin, "REVOKE CREATE ON SCHEMA read_grants FROM writer").await?;
    default_select_grant_is_readable(&admin).await?;
    default_insert_grant_is_rejected(&admin).await?;
    let delegated = with_delegated_history("read_grants", dir.path());
    delegated_reader_allows_select(&admin, &runner, &delegated, version).await?;
    Ok(())
}

async fn select_grants_allow_history_use(
    admin: &Pool,
    migrator: &SchemalaneMigrator,
) -> Result<(), Box<dyn Error>> {
    apply_sql(
        admin,
        "GRANT SELECT ON read_grants.flyway_schema_history TO reporter, PUBLIC",
    )
    .await?;
    migrator.status(admin).await?;
    migrator.validate(admin).await?;
    assert!(migrator.plan_up(admin).await?.migrations.is_empty());
    assert_eq!(migrator.repair(admin).await?.failed_rows_removed, []);
    assert_eq!(migrator.up(admin).await?.skipped, 1);
    apply_sql(
        admin,
        "REVOKE SELECT ON read_grants.flyway_schema_history FROM reporter, PUBLIC",
    )
    .await?;
    apply_sql(
        admin,
        "GRANT SELECT (installed_rank, version) ON read_grants.flyway_schema_history TO reporter",
    )
    .await?;
    apply_sql(
        admin,
        "GRANT SELECT (description) ON read_grants.flyway_schema_history TO PUBLIC",
    )
    .await?;
    migrator.status(admin).await?;
    migrator.validate(admin).await?;
    apply_sql(
        admin,
        "REVOKE SELECT (installed_rank, version) ON read_grants.flyway_schema_history FROM reporter",
    )
    .await?;
    apply_sql(
        admin,
        "REVOKE SELECT (description) ON read_grants.flyway_schema_history FROM PUBLIC",
    )
    .await?;
    Ok(())
}

async fn reject_other_table_privileges(
    admin: &Pool,
    migrator: &SchemalaneMigrator,
    version: i32,
) -> Result<(), Box<dyn Error>> {
    for privilege in [
        "SELECT",
        "INSERT",
        "UPDATE",
        "DELETE",
        "TRUNCATE",
        "REFERENCES",
        "TRIGGER",
        "MAINTAIN",
    ] {
        if privilege == "MAINTAIN" && version < 170_000 {
            postgres_rejects(
                admin,
                "GRANT MAINTAIN ON read_grants.flyway_schema_history TO writer",
                "MAINTAIN",
            )
            .await?;
            continue;
        }
        let table = "read_grants.flyway_schema_history";
        history_grant(
            admin,
            migrator,
            &format!("GRANT {privilege} ON {table} TO writer"),
            &format!("REVOKE {privilege} ON {table} FROM writer"),
            privilege == "SELECT",
        )
        .await?;
        history_grant(
            admin,
            migrator,
            &format!("GRANT {privilege} ON {table} TO writer WITH GRANT OPTION"),
            &format!("REVOKE {privilege} ON {table} FROM writer"),
            false,
        )
        .await?;
    }
    postgres_rejects(
        admin,
        "GRANT SELECT ON read_grants.flyway_schema_history TO PUBLIC WITH GRANT OPTION",
        "grant option",
    )
    .await?;
    Ok(())
}

async fn reject_other_column_privileges(
    admin: &Pool,
    migrator: &SchemalaneMigrator,
) -> Result<(), Box<dyn Error>> {
    for (privilege, column) in [
        ("SELECT", "installed_rank"),
        ("INSERT", "installed_rank"),
        ("UPDATE", "success"),
        ("REFERENCES", "installed_rank"),
    ] {
        let table = "read_grants.flyway_schema_history";
        history_grant(
            admin,
            migrator,
            &format!("GRANT {privilege} ({column}) ON {table} TO writer"),
            &format!("REVOKE {privilege} ({column}) ON {table} FROM writer"),
            privilege == "SELECT",
        )
        .await?;
        history_grant(
            admin,
            migrator,
            &format!("GRANT {privilege} ({column}) ON {table} TO writer WITH GRANT OPTION"),
            &format!("REVOKE {privilege} ({column}) ON {table} FROM writer"),
            false,
        )
        .await?;
    }
    postgres_rejects(
        admin,
        "GRANT SELECT (installed_rank) ON read_grants.flyway_schema_history TO PUBLIC WITH GRANT OPTION",
        "grant option",
    )
    .await?;
    Ok(())
}

async fn default_select_grant_is_readable(admin: &Pool) -> Result<(), Box<dyn Error>> {
    apply_sql(
        admin,
        "CREATE SCHEMA default_select;
         ALTER DEFAULT PRIVILEGES IN SCHEMA default_select GRANT SELECT ON TABLES TO reporter",
    )
    .await?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = configured("default_select", dir.path());
    assert_eq!(migrator.up(admin).await?.applied.len(), 1);
    let granted: bool = admin
        .get()
        .await?
        .query_one(
            "SELECT pg_catalog.has_table_privilege('reporter', 'default_select.flyway_schema_history', 'SELECT')",
            &[],
        )
        .await?
        .get(0);
    assert!(granted);
    migrator.status(admin).await?;
    Ok(())
}

async fn default_insert_grant_is_rejected(admin: &Pool) -> Result<(), Box<dyn Error>> {
    apply_sql(
        admin,
        "CREATE SCHEMA default_insert;
         ALTER DEFAULT PRIVILEGES IN SCHEMA default_insert GRANT INSERT ON TABLES TO writer",
    )
    .await?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = configured("default_insert", dir.path());
    assert_grant_rejected(
        "default INSERT",
        migrator
            .up(admin)
            .await
            .expect_err("default INSERT on history"),
    );
    Ok(())
}

async fn delegated_reader_allows_select(
    admin: &Pool,
    runner: &Pool,
    migrator: &SchemalaneMigrator,
    version: i32,
) -> Result<(), Box<dyn Error>> {
    let lock_privilege = if version >= 170_000 {
        "MAINTAIN"
    } else {
        "UPDATE"
    };
    apply_sql(
        admin,
        &format!(
            "GRANT USAGE ON SCHEMA read_grants TO app_runner;
             GRANT SELECT, {lock_privilege} ON read_grants.flyway_schema_history TO app_runner;
             GRANT SELECT ON read_grants.flyway_schema_history TO reporter"
        ),
    )
    .await?;
    migrator.status(runner).await?;
    migrator.validate(runner).await?;
    apply_sql(admin, "GRANT USAGE ON SCHEMA read_grants TO reporter").await?;
    migrator.status(runner).await?;
    apply_sql(
        admin,
        "GRANT INSERT ON read_grants.flyway_schema_history TO writer",
    )
    .await?;
    assert_grant_rejected(
        "delegated INSERT",
        migrator.status(runner).await.expect_err("delegated INSERT"),
    );
    apply_sql(
        admin,
        "REVOKE INSERT ON read_grants.flyway_schema_history FROM writer",
    )
    .await?;
    migrator.status(runner).await?;
    apply_sql(admin, "GRANT CREATE ON SCHEMA read_grants TO writer").await?;
    assert_schema_change_rejected(
        migrator
            .status(runner)
            .await
            .expect_err("delegated schema CREATE"),
    );
    apply_sql(admin, "REVOKE CREATE ON SCHEMA read_grants FROM writer").await?;
    apply_sql(
        admin,
        "GRANT CREATE ON SCHEMA read_grants TO writer WITH GRANT OPTION",
    )
    .await?;
    assert_schema_change_rejected(
        migrator
            .status(runner)
            .await
            .expect_err("delegated schema CREATE WITH GRANT OPTION"),
    );
    Ok(())
}

async fn history_grant(
    admin: &Pool,
    migrator: &SchemalaneMigrator,
    grant: &str,
    revoke: &str,
    accept: bool,
) -> Result<(), Box<dyn Error>> {
    apply_sql(admin, grant).await?;
    let result = migrator.status(admin).await;
    if accept {
        result?;
    } else {
        assert_grant_rejected(grant, result.expect_err(grant));
    }
    apply_sql(admin, revoke).await?;
    migrator.status(admin).await?;
    Ok(())
}

fn assert_grant_rejected(grant: &str, error: SchemalaneError) {
    match error {
        SchemalaneError::Validation(message) => {
            assert!(
                message.contains("flyway_schema_history")
                    && message.contains("revoke")
                    && message.contains("SELECT"),
                "{grant}: {message}"
            );
        }
        other => panic!("{grant}: expected a history validation error, got {other}"),
    }
}

fn assert_schema_change_rejected(error: SchemalaneError) {
    match error {
        SchemalaneError::Validation(message) => {
            assert!(
                message.contains("CREATE") && message.contains("schema"),
                "{message}"
            );
        }
        other => panic!("expected a schema validation error, got {other}"),
    }
}

async fn postgres_rejects(admin: &Pool, sql: &str, detail: &str) -> Result<(), Box<dyn Error>> {
    let error = admin.get().await?.batch_execute(sql).await.expect_err(sql);
    let message = error
        .as_db_error()
        .map_or_else(|| error.to_string(), |db| db.message().to_owned());
    assert!(
        message
            .to_ascii_lowercase()
            .contains(&detail.to_ascii_lowercase()),
        "{sql}: {message}"
    );
    Ok(())
}

async fn apply_sql(admin: &Pool, sql: &str) -> Result<(), Box<dyn Error>> {
    admin.get().await?.batch_execute(sql).await?;
    Ok(())
}

async fn server_version(admin: &Pool) -> Result<i32, Box<dyn Error>> {
    let version = admin
        .get()
        .await?
        .query_one("SELECT current_setting('server_version_num')::integer", &[])
        .await?
        .get(0);
    Ok(version)
}

fn with_postgres(
    version: &str,
    case: &str,
    scenario: &impl AsyncFn(&str) -> Result<(), Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    start_postgres(version, case, &[], scenario)
}

fn start_postgres(
    version: &str,
    case: &str,
    server_args: &[&str],
    scenario: &impl AsyncFn(&str) -> Result<(), Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    let mut fixture = postgres(version);
    fixture
        .server_args
        .extend(server_args.iter().map(|arg| (*arg).to_owned()));
    fixture.container_name = Some(format!("schemalane-schema-owner5-{case}-{version}"));
    let node = fixture.start()?;
    if case == "tablespace" {
        let mut created = node.exec(ExecCommand::new([
            "sh",
            "-c",
            "mkdir -p /tmp/schemalane_ts && chown postgres:postgres /tmp/schemalane_ts && chmod 700 /tmp/schemalane_ts",
        ]))?;
        let stdout = String::from_utf8_lossy(&created.stdout_to_vec()?).into_owned();
        let stderr = String::from_utf8_lossy(&created.stderr_to_vec()?).into_owned();
        let code = created.exit_code()?;
        if code != Some(0) {
            return Err(std::io::Error::other(format!(
                "tablespace directory setup exited {code:?}: {stdout} {stderr}"
            ))
            .into());
        }
    }
    let host = node.get_host()?;
    let port = node.get_host_port_ipv4(5432)?;
    let admin_url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    tokio::runtime::Runtime::new()?
        .block_on(scenario(&admin_url))
        .map_err(|error| postgres_error(version, error.as_ref()))
}

async fn scenario(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 8)?;
    let runner = create_runner(&admin, admin_url).await?;

    nothing_to_apply(&admin, &runner).await?;
    missing_schema_requires_create(&admin, &runner).await?;
    pending_migration_leaves_no_partial_state(&admin, &runner).await?;
    serialized_runners_create_once(&admin).await?;
    catalog_race_creates_once(&admin).await?;
    primary_key_name_collision(&admin).await?;
    success_index_name_collision(&admin).await?;
    missing_index_requires_table_ownership(&admin, &runner).await?;
    table_requires_create_on_schema(&admin, &runner).await?;
    existing_schema_without_usage(&admin, &runner).await?;
    concurrent_creator_of_history_table(&admin).await?;
    Ok(())
}

async fn create_runner(admin: &Pool, admin_url: &str) -> Result<Pool, Box<dyn Error>> {
    admin
        .get()
        .await?
        .batch_execute("CREATE ROLE app_runner LOGIN PASSWORD 'runner'")
        .await?;
    configured_pool(runner_config(admin_url)?, 2)
}

fn runner_config(admin_url: &str) -> Result<tokio_postgres::Config, tokio_postgres::Error> {
    admin_url
        .replace("postgres:postgres@", "app_runner:runner@")
        .parse()
}

async fn index_requires_create_on_schema(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let runner = create_runner(&admin, admin_url).await?;
    let dir = TempDir::new()?;
    let migrator = configured("index_create", dir.path());
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    assert_eq!(migrator.up(&admin).await?.applied.len(), 1);
    admin
        .get()
        .await?
        .batch_execute(
            "DROP INDEX index_create.flyway_schema_history_s_idx;
             GRANT USAGE ON SCHEMA index_create TO app_runner;
             ALTER TABLE index_create.flyway_schema_history OWNER TO app_runner;",
        )
        .await?;

    let error = migrator
        .up(&runner)
        .await
        .expect_err("a table owner still needs CREATE on the schema to add the index");
    let (object, message) = expect_privilege(error, "CREATE");
    assert!(object.contains("flyway_schema_history_s_idx"), "{object}");
    assert!(
        message.contains("CREATE on the schema index_create"),
        "{message}"
    );
    assert!(
        message.contains("permission denied for schema"),
        "{message}"
    );
    assert!(!relation_present(&admin, "index_create.flyway_schema_history_s_idx").await?);
    assert_eq!(history_rows(&admin, "index_create").await?, 1);

    admin
        .get()
        .await?
        .batch_execute("GRANT CREATE ON SCHEMA index_create TO app_runner")
        .await?;
    assert_eq!(migrator.up(&runner).await?.skipped, 1);
    assert!(relation_present(&admin, "index_create.flyway_schema_history_s_idx").await?);
    Ok(())
}

async fn long_identifiers(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let runner = create_runner(&admin, admin_url).await?;
    // The next three-byte character starts at byte 62 and must be left out.
    let schema_prefix = format!("s{}", "界".repeat(20));
    let table_prefix = format!("t{}", "雪".repeat(20));
    let schema = format!("{schema_prefix}界_schema");
    let table = format!("{table_prefix}雪_history");
    let qualified = format!("\"{schema_prefix}\".\"{table_prefix}\"");
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_history_table(table)
            .with_allow_delegated_history_owner(true)
            .with_migrations_dir(dir.path()),
    );
    assert_eq!(migrator.up(&admin).await?.applied.len(), 1);
    let client = admin.get().await?;
    let success_index_count: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_index
             WHERE indrelid = pg_catalog.to_regclass($1::text)
               AND pg_catalog.pg_get_indexdef(indexrelid, 1, true) = 'success'",
            &[&qualified],
        )
        .await?
        .get(0);
    assert_eq!(success_index_count, 1);
    assert!(relation_present(&admin, &format!("\"{schema_prefix}\".items")).await?);
    client
        .batch_execute(&format!(
            "GRANT USAGE ON SCHEMA \"{schema_prefix}\" TO app_runner;
             GRANT SELECT, MAINTAIN ON TABLE {qualified} TO app_runner;"
        ))
        .await?;
    let report = migrator.up(&runner).await?;
    assert!(report.applied.is_empty());
    assert_eq!(report.skipped, 1);
    Ok(())
}

async fn truncated_spelling_keeps_success_index(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let runner = create_runner(&admin, admin_url).await?;
    // The next three-byte character starts past the stored identifier.
    let stored = format!("t{}", "雪".repeat(20));
    assert!(stored.len() + "雪".len() > 63);
    let first = format!("{stored}雪_one");
    let second = format!("{stored}雪_two");

    let dir_one = TempDir::new()?;
    fs::write(
        dir_one.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let dir_two = TempDir::new()?;
    fs::write(
        dir_two.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    history_migrator("spell_one", &first, dir_one.path())
        .up(&admin)
        .await?;
    history_migrator("spell_two", &second, dir_two.path())
        .up(&admin)
        .await?;
    let index_one = success_index_name(&admin, "spell_one", &stored).await?;
    let index_two = success_index_name(&admin, "spell_two", &stored).await?;
    assert_ne!(
        index_one, index_two,
        "each history spelling keeps the success index name stored for that spelling"
    );
    assert_eq!(success_index_count(&admin, "spell_one", &stored).await?, 1);
    assert_eq!(success_index_count(&admin, "spell_two", &stored).await?, 1);

    let shared = TempDir::new()?;
    fs::write(
        shared.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    assert_eq!(
        history_migrator("spell_shared", &first, shared.path())
            .up(&admin)
            .await?
            .applied
            .len(),
        1
    );
    assert_eq!(
        success_index_count(&admin, "spell_shared", &stored).await?,
        1
    );
    assert_eq!(
        success_index_name(&admin, "spell_shared", &stored).await?,
        index_one
    );
    admin
        .get()
        .await?
        .batch_execute(&format!(
            "GRANT USAGE ON SCHEMA spell_shared TO app_runner;
             GRANT SELECT, MAINTAIN ON TABLE spell_shared.\"{stored}\" TO app_runner;"
        ))
        .await?;
    let report = SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema("spell_shared")
            .with_history_table(&second)
            .with_migrations_dir(shared.path())
            .with_allow_delegated_history_owner(true),
    )
    .up(&runner)
    .await?;
    assert!(report.applied.is_empty());
    assert_eq!(report.skipped, 1);
    assert_eq!(
        success_index_count(&admin, "spell_shared", &stored).await?,
        1
    );
    admin
        .get()
        .await?
        .batch_execute(&format!(
            "REVOKE SELECT, MAINTAIN ON TABLE spell_shared.\"{stored}\" FROM app_runner"
        ))
        .await?;
    let again = history_migrator("spell_shared", &second, shared.path())
        .up(&admin)
        .await?;
    assert_eq!(again.skipped, 1);
    assert_eq!(
        success_index_count(&admin, "spell_shared", &stored).await?,
        1
    );
    assert_eq!(
        success_index_name(&admin, "spell_shared", &stored).await?,
        index_one
    );
    Ok(())
}

async fn tablespace_denial_is_not_schema_create(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let client = admin.get().await?;
    // CREATE TABLESPACE cannot share a multi-statement transaction.
    client
        .batch_execute("CREATE TABLESPACE schemalane_ts LOCATION '/tmp/schemalane_ts'")
        .await?;
    client
        .batch_execute(
            "CREATE ROLE app_runner LOGIN PASSWORD 'runner';
             CREATE SCHEMA ts_hist;
             GRANT USAGE, CREATE ON SCHEMA ts_hist TO app_runner;
             ALTER ROLE app_runner SET default_tablespace = 'schemalane_ts';",
        )
        .await?;
    drop(client);
    let runner_url = admin_url.replace("postgres:postgres@", "app_runner:runner@");
    let runner = pool(&runner_url, 1)?;
    let grants: (bool, bool, String) = {
        let row = runner
            .get()
            .await?
            .query_one(
                "SELECT pg_catalog.has_schema_privilege(current_user, 'ts_hist', 'CREATE'),
                        pg_catalog.has_tablespace_privilege(current_user, 'schemalane_ts', 'CREATE'),
                        pg_catalog.current_setting('default_tablespace')",
                &[],
            )
            .await?;
        (row.get(0), row.get(1), row.get(2))
    };
    assert_eq!(grants, (true, false, "schemalane_ts".to_owned()));

    let dir = TempDir::new()?;
    let error = configured("ts_hist", dir.path())
        .up(&runner)
        .await
        .expect_err("missing tablespace CREATE must stop history table creation");
    let (_object, message) = expect_privilege(error, "CREATE");
    assert!(
        message.contains("permission denied for tablespace schemalane_ts"),
        "{message}"
    );
    assert!(!message.contains("CREATE on the schema"), "{message}");
    assert!(!relation_present(&admin, "ts_hist.flyway_schema_history").await?);
    Ok(())
}

/// Signed CRC-32 of `CREATE TABLE items (id int);`, excluding the line terminator.
const ITEMS_MIGRATION_CHECKSUM: i32 = 249_159_437;

async fn released_success_index_is_kept(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 2)?;
    let runner = create_runner(&admin, admin_url).await?;
    // 64 bytes, so 0.4.0's index name and the stored-name hash differ.
    let history = "a".repeat(64);
    let stored_table = "a".repeat(63);
    let legacy = format!("{}{}", "a".repeat(48), "_89b46555_s_idx");
    let stored = format!("{}{}", "a".repeat(48), "_6824c5de_s_idx");
    let pk = format!("{}{}", "a".repeat(51), "_89b46555_pk");
    assert_eq!(legacy.len(), 63);
    assert_eq!(stored.len(), 63);
    assert_eq!(pk.len(), 63);
    assert_ne!(legacy, stored);

    install_history(&admin, "from_040", &history, &pk, &legacy).await?;
    set_history_reader(&admin, "from_040", &history, true).await?;
    let report = migrate(&runner, "from_040", &history).await?;
    assert!(report.applied.is_empty(), "{:?}", report.applied);
    assert_eq!(report.skipped, 1);
    assert_eq!(
        success_index_count(&admin, "from_040", &stored_table).await?,
        1
    );
    assert_eq!(
        success_index_name(&admin, "from_040", &stored_table).await?,
        legacy
    );
    set_history_reader(&admin, "from_040", &history, false).await?;
    let owner = migrate(&admin, "from_040", &history).await?;
    assert_eq!(owner.skipped, 1);
    assert_eq!(
        success_index_count(&admin, "from_040", &stored_table).await?,
        1
    );
    assert!(!relation_present(&admin, &format!("from_040.\"{stored}\"")).await?);

    install_history(&admin, "from_stored", &history, &pk, &stored).await?;
    let kept = migrate(&admin, "from_stored", &history).await?;
    assert_eq!(kept.skipped, 1);
    assert_eq!(
        success_index_count(&admin, "from_stored", &stored_table).await?,
        1
    );
    assert_eq!(
        success_index_name(&admin, "from_stored", &stored_table).await?,
        stored
    );
    assert!(!relation_present(&admin, &format!("from_stored.\"{legacy}\"")).await?);
    set_history_reader(&admin, "from_stored", &history, true).await?;
    let reader = migrate(&runner, "from_stored", &history).await?;
    assert!(reader.applied.is_empty(), "{:?}", reader.applied);
    assert_eq!(
        success_index_count(&admin, "from_stored", &stored_table).await?,
        1
    );

    assert_eq!(
        migrate(&admin, "from_new", &history).await?.applied.len(),
        1
    );
    assert_eq!(
        success_index_count(&admin, "from_new", &stored_table).await?,
        1
    );
    assert_eq!(
        success_index_name(&admin, "from_new", &stored_table).await?,
        legacy
    );
    assert!(!relation_present(&admin, &format!("from_new.\"{stored}\"")).await?);
    Ok(())
}

async fn install_history(
    admin: &Pool,
    schema: &str,
    history: &str,
    pk: &str,
    index: &str,
) -> Result<(), Box<dyn Error>> {
    admin
        .get()
        .await?
        .batch_execute(&format!(
            "CREATE SCHEMA {schema};
             CREATE TABLE {schema}.\"{history}\" (
               \"installed_rank\" INTEGER NOT NULL,
               \"version\" VARCHAR(50),
               \"description\" VARCHAR(200) NOT NULL,
               \"type\" VARCHAR(20) NOT NULL,
               \"script\" VARCHAR(1000) NOT NULL,
               \"checksum\" INTEGER,
               \"installed_by\" VARCHAR(100) NOT NULL,
               \"installed_on\" TIMESTAMP NOT NULL DEFAULT now(),
               \"execution_time\" INTEGER NOT NULL,
               \"success\" BOOLEAN NOT NULL,
               CONSTRAINT \"{pk}\" PRIMARY KEY (\"installed_rank\")
             );
             CREATE INDEX \"{index}\" ON {schema}.\"{history}\" (\"success\");
             INSERT INTO {schema}.\"{history}\" (
               \"installed_rank\", \"version\", \"description\", \"type\", \"script\",
               \"checksum\", \"installed_by\", \"execution_time\", \"success\"
             ) VALUES (
               1, '1', 'items', 'SQL', 'V1__items.sql', {ITEMS_MIGRATION_CHECKSUM}, 'postgres', 0, true
             );
             CREATE TABLE {schema}.items (id int);
             GRANT USAGE ON SCHEMA {schema} TO app_runner;"
        ))
        .await?;
    Ok(())
}

async fn set_history_reader(
    admin: &Pool,
    schema: &str,
    history: &str,
    grant: bool,
) -> Result<(), Box<dyn Error>> {
    let client = admin.get().await?;
    let supports_maintain: bool = client
        .query_one(
            "SELECT current_setting('server_version_num')::integer >= 170000",
            &[],
        )
        .await?
        .get(0);
    let lock_privilege = if supports_maintain {
        "MAINTAIN"
    } else {
        "UPDATE"
    };
    let sql = if grant {
        format!("GRANT SELECT, {lock_privilege} ON TABLE {schema}.\"{history}\" TO app_runner")
    } else {
        format!("REVOKE SELECT, {lock_privilege} ON TABLE {schema}.\"{history}\" FROM app_runner")
    };
    client.batch_execute(&sql).await?;
    Ok(())
}

async fn concurrent_spellings_keep_one_success_index(
    admin_url: &str,
) -> Result<(), Box<dyn Error>> {
    const INDEX_DDL_BARRIER: i64 = 9_712_505;
    let admin = pool(admin_url, 4)?;
    let stored = format!("t{}", "雪".repeat(20));
    let first = format!("{stored}雪_one");
    let second = format!("{stored}雪_two");
    let schema = format!("s{}", "界".repeat(20));
    let qualified = format!("\"{schema}\".\"{stored}\"");
    admin
        .get()
        .await?
        .batch_execute(&format!(
            "CREATE SCHEMA \"{schema}\";
             CREATE TABLE {qualified} (
               \"installed_rank\" INTEGER NOT NULL,
               \"version\" VARCHAR(50),
               \"description\" VARCHAR(200) NOT NULL,
               \"type\" VARCHAR(20) NOT NULL,
               \"script\" VARCHAR(1000) NOT NULL,
               \"checksum\" INTEGER,
               \"installed_by\" VARCHAR(100) NOT NULL,
               \"installed_on\" TIMESTAMP NOT NULL DEFAULT now(),
               \"execution_time\" INTEGER NOT NULL,
               \"success\" BOOLEAN NOT NULL,
               CONSTRAINT index_lock_hist_pk PRIMARY KEY (\"installed_rank\")
             );
             INSERT INTO {qualified} (
               \"installed_rank\", \"version\", \"description\", \"type\", \"script\",
               \"checksum\", \"installed_by\", \"execution_time\", \"success\"
             ) VALUES (
               1, '1', 'items', 'SQL', 'V1__items.sql', {ITEMS_MIGRATION_CHECKSUM}, 'postgres', 0, true
             );
             CREATE TABLE \"{schema}\".items (id int);
             CREATE OR REPLACE FUNCTION schemalane_index_lock_fn() RETURNS event_trigger
             LANGUAGE plpgsql AS $fn$
             BEGIN
                 PERFORM pg_catalog.pg_advisory_xact_lock({INDEX_DDL_BARRIER});
             END;
             $fn$;
             CREATE EVENT TRIGGER schemalane_index_lock ON ddl_command_start
             WHEN TAG IN ('CREATE INDEX')
             EXECUTE FUNCTION schemalane_index_lock_fn();"
        ))
        .await?;
    // Keep CREATE INDEX paused after its runner takes the history relation lock.
    let mut barrier_client = admin.get().await?;
    let barrier = barrier_client.transaction().await?;
    barrier
        .query_one(
            "SELECT pg_catalog.pg_advisory_xact_lock($1)",
            &[&INDEX_DDL_BARRIER],
        )
        .await?;
    let mut left_config: tokio_postgres::Config = admin_url.parse()?;
    left_config.application_name("concurrent_spellings_left");
    let mut right_config: tokio_postgres::Config = admin_url.parse()?;
    right_config.application_name("concurrent_spellings_right");
    let left = configured_pool(left_config, 1)?;
    let right = configured_pool(right_config, 1)?;
    let watcher = admin.clone();
    let left_pid: i32 = left
        .get()
        .await?
        .query_one("SELECT pg_catalog.pg_backend_pid()", &[])
        .await?
        .get(0);
    let right_pid: i32 = right
        .get()
        .await?
        .query_one("SELECT pg_catalog.pg_backend_pid()", &[])
        .await?
        .get(0);
    let left_schema = format!("{schema}界_one");
    let right_schema = format!("{schema}界_two");
    let left_task = tokio::spawn(async move {
        migrate(&left, &left_schema, &first)
            .await
            .map_err(|error| error.to_string())
    });
    let right_task = tokio::spawn(async move {
        migrate(&right, &right_schema, &second)
            .await
            .map_err(|error| error.to_string())
    });
    let wait = wait_for_history_index_lock(&watcher, &qualified, left_pid, right_pid).await;
    barrier.commit().await?;
    let (left_result, right_result) = tokio::join!(left_task, right_task);
    let left_report = left_result?.map_err(std::io::Error::other)?;
    let right_report = right_result?.map_err(std::io::Error::other)?;
    let wait = wait?;
    assert!(
        wait.saw_wait,
        "one spelling did not wait for the other's success index; left_pid={left_pid}, right_pid={right_pid}, observed={}",
        wait.evidence
    );
    assert!(left_report.applied.is_empty(), "{:?}", left_report.applied);
    assert!(
        right_report.applied.is_empty(),
        "{:?}",
        right_report.applied
    );
    assert_eq!(success_index_count(&admin, &schema, &stored).await?, 1);
    let history_rows: i64 = admin
        .get()
        .await?
        .query_one(&format!("SELECT count(*) FROM {qualified}"), &[])
        .await?
        .get(0);
    assert_eq!(history_rows, 1, "unexpected history rows for {qualified}");
    Ok(())
}

struct HistoryLockWait {
    saw_wait: bool,
    evidence: String,
}

async fn wait_for_history_index_lock(
    admin: &Pool,
    table: &str,
    left_pid: i32,
    right_pid: i32,
) -> Result<HistoryLockWait, Box<dyn Error>> {
    let started = std::time::Instant::now();
    let mut evidence = String::from("no matching blocked session observed");
    loop {
        let rows = admin
            .get()
            .await?
            .query(
                "SELECT a.pid, l.mode, l.locktype, l.relation::pg_catalog.regclass::text,
                        pg_catalog.pg_blocking_pids(a.pid), a.query, a.wait_event_type, a.wait_event
                 FROM pg_catalog.pg_locks l
                 JOIN pg_catalog.pg_stat_activity a ON a.pid = l.pid
                 WHERE l.relation = pg_catalog.to_regclass($1::text)
                   AND NOT l.granted AND a.pid IN ($2, $3)",
                &[&table, &left_pid, &right_pid],
            )
            .await?;
        for row in rows {
            let pid: i32 = row.get(0);
            let mode: String = row.get(1);
            let locktype: String = row.get(2);
            let relation: String = row.get(3);
            let blockers: Vec<i32> = row.get(4);
            let query: String = row.get(5);
            let wait_type: Option<String> = row.get(6);
            let wait_event: Option<String> = row.get(7);
            evidence = format!(
                "pid={pid} mode={mode} locktype={locktype} relation={relation} granted=false blocking_pids={blockers:?} phase/query={query:?} wait={wait_type:?}/{wait_event:?}"
            );
            let other_pid = if pid == left_pid { right_pid } else { left_pid };
            let history_lock = locktype == "relation"
                && matches!(
                    mode.as_str(),
                    "ShareUpdateExclusiveLock" | "AccessExclusiveLock"
                );
            if history_lock && blockers.contains(&other_pid) {
                return Ok(HistoryLockWait {
                    saw_wait: true,
                    evidence,
                });
            }
        }
        if started.elapsed() > std::time::Duration::from_secs(20) {
            return Ok(HistoryLockWait {
                saw_wait: false,
                evidence,
            });
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

async fn migrate(pool: &Pool, schema: &str, history: &str) -> Result<RunReport, Box<dyn Error>> {
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    Ok(history_migrator(schema, history, dir.path())
        .up(pool)
        .await?)
}

fn history_migrator(schema: &str, table: &str, dir: &Path) -> SchemalaneMigrator {
    SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_history_table(table)
            .with_allow_delegated_history_owner(true)
            .with_migrations_dir(dir),
    )
}

fn postgres_error(version: &str, error: &dyn Error) -> Box<dyn Error> {
    let mut detail = String::new();
    let mut current = Some(error);
    while let Some(next) = current {
        if !detail.is_empty() {
            detail.push_str(": ");
        }
        detail.push_str(&next.to_string());
        current = next.source();
    }
    std::io::Error::other(format!("postgres {version}: {detail}")).into()
}

async fn nothing_to_apply(admin: &Pool, runner: &Pool) -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = with_delegated_history("applied", dir.path());
    assert_eq!(migrator.up(admin).await?.applied.len(), 1);
    admin
        .get()
        .await?
        .batch_execute(
            "GRANT USAGE ON SCHEMA applied TO app_runner;
             GRANT SELECT, MAINTAIN ON TABLE applied.flyway_schema_history TO app_runner;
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
    let drift = with_delegated_history("applied", drift_dir.path());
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
    let migrator = with_delegated_history("pending", dir.path());
    assert_eq!(migrator.up(admin).await?.applied.len(), 1);
    admin
        .get()
        .await?
        .batch_execute(
            "GRANT USAGE ON SCHEMA pending TO app_runner;
             GRANT SELECT, MAINTAIN ON TABLE pending.flyway_schema_history TO app_runner;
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

async fn primary_key_name_collision(admin: &Pool) -> Result<(), Box<dyn Error>> {
    admin
        .get()
        .await?
        .batch_execute(
            "CREATE SCHEMA pk_name;
             CREATE TABLE pk_name.flyway_schema_history_pk (id int);",
        )
        .await?;
    let dir = TempDir::new()?;
    let error = configured("pk_name", dir.path())
        .up(admin)
        .await
        .expect_err("a relation that owns the primary-key name is not the history table");
    let message = expect_duplicate(error);
    assert!(message.contains("flyway_schema_history_pk"), "{message}");
    assert!(!relation_present(admin, "pk_name.flyway_schema_history").await?);
    assert!(relation_present(admin, "pk_name.flyway_schema_history_pk").await?);
    Ok(())
}

async fn success_index_name_collision(admin: &Pool) -> Result<(), Box<dyn Error>> {
    admin
        .get()
        .await?
        .batch_execute(
            "CREATE SCHEMA idx_name;
             CREATE TABLE idx_name.flyway_schema_history_s_idx (id int);",
        )
        .await?;
    let dir = TempDir::new()?;
    let error = configured("idx_name", dir.path())
        .up(admin)
        .await
        .expect_err("a relation that owns the success-index name is not that index");
    let message = expect_duplicate(error);
    assert!(message.contains("flyway_schema_history_s_idx"), "{message}");
    assert!(!relation_present(admin, "idx_name.flyway_schema_history").await?);
    assert_eq!(
        relation_kind(admin, "idx_name", "flyway_schema_history_s_idx").await?,
        Some("r".to_owned())
    );
    Ok(())
}

async fn missing_index_requires_table_ownership(
    admin: &Pool,
    runner: &Pool,
) -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let migrator = with_delegated_history("owned_table", dir.path());
    assert_eq!(migrator.up(admin).await?.applied.len(), 1);
    admin
        .get()
        .await?
        .batch_execute(
            "DROP INDEX owned_table.flyway_schema_history_s_idx;
             GRANT USAGE ON SCHEMA owned_table TO app_runner;
             GRANT SELECT, MAINTAIN ON TABLE owned_table.flyway_schema_history TO app_runner;",
        )
        .await?;
    let rows_before = history_row_snapshot(admin, "owned_table").await?;
    let error = migrator
        .up(runner)
        .await
        .expect_err("delegated history must already contain the success index");
    assert!(
        matches!(error, SchemalaneError::Validation(ref message)
            if message == "\"owned_table\".\"flyway_schema_history\" is not a trusted migration history relation: the table does not match the Schemalane history table structure: the success index is missing. Run `up` as the table owner to create it"),
        "{error}"
    );
    assert!(!relation_present(admin, "owned_table.flyway_schema_history_s_idx").await?);
    assert_eq!(
        history_row_snapshot(admin, "owned_table").await?,
        rows_before
    );
    set_history_reader(admin, "owned_table", "flyway_schema_history", false).await?;
    // The owner repairs a missing index even when nothing is pending.
    assert_eq!(migrator.up(admin).await?.skipped, 1);
    assert!(relation_present(admin, "owned_table.flyway_schema_history_s_idx").await?);
    // And again with a pending migration: the repair and the write both happen.
    fs::write(
        dir.path().join("V2__more_items.sql"),
        "CREATE TABLE more_items (id int);\n",
    )?;
    admin
        .get()
        .await?
        .batch_execute("DROP INDEX owned_table.flyway_schema_history_s_idx")
        .await?;
    assert_eq!(migrator.up(admin).await?.applied.len(), 1);
    assert!(relation_present(admin, "owned_table.flyway_schema_history_s_idx").await?);
    assert_eq!(history_rows(admin, "owned_table").await?, 2);
    Ok(())
}

async fn table_requires_create_on_schema(
    admin: &Pool,
    runner: &Pool,
) -> Result<(), Box<dyn Error>> {
    admin
        .get()
        .await?
        .batch_execute(
            "CREATE SCHEMA schema_create;
             GRANT USAGE ON SCHEMA schema_create TO app_runner;",
        )
        .await?;
    let dir = TempDir::new()?;
    let error = configured("schema_create", dir.path())
        .up(runner)
        .await
        .expect_err("a table needs CREATE on the schema");
    let (object, message) = expect_privilege(error, "CREATE");
    assert!(object.contains("schema_create"), "{object}");
    assert!(message.contains("CREATE on the schema"), "{message}");
    assert!(message.contains("schema_create"), "{message}");
    assert!(!relation_present(admin, "schema_create.flyway_schema_history").await?);
    Ok(())
}

async fn existing_schema_without_usage(admin: &Pool, runner: &Pool) -> Result<(), Box<dyn Error>> {
    admin
        .get()
        .await?
        .batch_execute("CREATE SCHEMA no_usage")
        .await?;
    let usage: bool = runner
        .get()
        .await?
        .query_one(
            "SELECT has_schema_privilege(current_user, 'no_usage', 'USAGE')",
            &[],
        )
        .await?
        .get(0);
    assert!(!usage);
    let dir = TempDir::new()?;
    let error = configured("no_usage", dir.path())
        .up(runner)
        .await
        .expect_err("an existing schema without USAGE must not look missing");
    let (object, message) = expect_privilege(error, "USAGE");
    assert!(object.contains("no_usage"), "{object}");
    assert!(message.contains("USAGE"), "{message}");
    assert!(schema_present(admin, "no_usage").await?);
    assert!(!relation_present(admin, "no_usage.flyway_schema_history").await?);
    Ok(())
}

const CONCURRENT_SLEEP: &str = "\
CREATE OR REPLACE FUNCTION schemalane_concurrent_creator_fn() RETURNS event_trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    IF current_setting('schemalane.skip_ddl_sleep', true) IS DISTINCT FROM 'on' THEN
        PERFORM pg_catalog.pg_sleep(8);
    END IF;
END;
$fn$;
CREATE EVENT TRIGGER schemalane_concurrent_creator ON ddl_command_start
WHEN TAG IN ('CREATE TABLE')
EXECUTE FUNCTION schemalane_concurrent_creator_fn();";

const DROP_CONCURRENT_SLEEP: &str = "\
DROP EVENT TRIGGER IF EXISTS schemalane_concurrent_creator;
DROP FUNCTION IF EXISTS schemalane_concurrent_creator_fn();";

const CONCURRENT_HISTORY: &str = "\
CREATE TABLE concurrent_hist.flyway_schema_history (
\"installed_rank\" INTEGER NOT NULL,
\"version\" VARCHAR(50),
\"description\" VARCHAR(200) NOT NULL,
\"type\" VARCHAR(20) NOT NULL,
\"script\" VARCHAR(1000) NOT NULL,
\"checksum\" INTEGER,
\"installed_by\" VARCHAR(100) NOT NULL,
\"installed_on\" TIMESTAMP NOT NULL DEFAULT now(),
\"execution_time\" INTEGER NOT NULL,
\"success\" BOOLEAN NOT NULL,
CONSTRAINT flyway_schema_history_pk PRIMARY KEY (\"installed_rank\")
);
CREATE INDEX flyway_schema_history_s_idx
ON concurrent_hist.flyway_schema_history (\"success\");";

async fn concurrent_creator_of_history_table(admin: &Pool) -> Result<(), Box<dyn Error>> {
    admin
        .get()
        .await?
        .batch_execute(&format!(
            "CREATE SCHEMA concurrent_hist; {CONCURRENT_SLEEP}"
        ))
        .await?;
    let dir = TempDir::new()?;
    let migrator = configured("concurrent_hist", dir.path());
    let pool = admin.clone();
    let task = tokio::spawn(async move { migrator.up(&pool).await });
    let seen = wait_for_history_create(admin).await?;
    let creator = admin.get().await?;
    creator
        .batch_execute(
            "SELECT set_config('lock_timeout', '2s', false);
             SELECT set_config('schemalane.skip_ddl_sleep', 'on', false);",
        )
        .await?;
    let created = creator.batch_execute(CONCURRENT_HISTORY).await;
    let outcome = task.await;
    admin
        .get()
        .await?
        .batch_execute(DROP_CONCURRENT_SLEEP)
        .await?;
    assert!(
        seen,
        "migrator did not reach CREATE TABLE while the trigger slept"
    );
    created?;
    let report = outcome??;
    assert!(report.applied.is_empty());
    assert_eq!(
        relation_kind(admin, "concurrent_hist", "flyway_schema_history").await?,
        Some("r".to_owned())
    );
    assert_eq!(
        relation_kind(admin, "concurrent_hist", "flyway_schema_history_s_idx").await?,
        Some("i".to_owned())
    );
    let on_history: bool = admin
        .get()
        .await?
        .query_one(
            "SELECT EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid
                JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
                WHERE n.nspname = 'concurrent_hist'
                  AND c.relname = 'flyway_schema_history_s_idx'
                  AND t.relname = 'flyway_schema_history'
            )",
            &[],
        )
        .await?
        .get(0);
    assert!(on_history);
    assert_eq!(history_rows(admin, "concurrent_hist").await?, 0);
    Ok(())
}

async fn wait_for_history_create(admin: &Pool) -> Result<bool, Box<dyn Error>> {
    let started = std::time::Instant::now();
    loop {
        let seen: bool = admin
            .get()
            .await?
            .query_one(
                "SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_stat_activity
                    WHERE pid <> pg_backend_pid()
                      AND state = 'active'
                      AND query LIKE '%concurrent_hist%'
                      AND query ILIKE '%CREATE TABLE%'
                 )",
                &[],
            )
            .await?
            .get(0);
        if seen {
            return Ok(true);
        }
        if started.elapsed() > std::time::Duration::from_secs(20) {
            return Ok(false);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

fn expect_privilege(error: SchemalaneError, privilege: &str) -> (String, String) {
    match error {
        SchemalaneError::InsufficientPrivilege {
            privilege: got,
            object,
            message,
            source,
        } => {
            assert_eq!(source.code(), Some(&SqlState::INSUFFICIENT_PRIVILEGE));
            assert_eq!(got, privilege, "{object}: {message}");
            (object, message)
        }
        other => panic!("expected insufficient privilege, got {other}"),
    }
}

fn expect_duplicate(error: SchemalaneError) -> String {
    match error {
        SchemalaneError::Db(source) => {
            let db = source.as_db_error().expect("postgres error");
            assert!(
                *db.code() == SqlState::DUPLICATE_TABLE || *db.code() == SqlState::UNIQUE_VIOLATION,
                "{} {}",
                db.code().code(),
                db.message()
            );
            db.message().to_owned()
        }
        other => panic!("expected the original database error, got {other}"),
    }
}

fn configured(schema: &str, dir: &Path) -> SchemalaneMigrator {
    SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_migrations_dir(dir),
    )
}

async fn granted_relation_pids(admin: &Pool, relation: &str) -> Result<Vec<i32>, Box<dyn Error>> {
    let rows = admin
        .get()
        .await?
        .query(
            "SELECT pid
             FROM pg_catalog.pg_locks
             WHERE relation OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)
               AND granted
               AND pid IS NOT NULL",
            &[&relation],
        )
        .await?;
    Ok(rows.into_iter().map(|row| row.get(0)).collect())
}

fn names_pid(blocked_by: &str, pid: i32) -> bool {
    blocked_by
        .split(|c: char| !c.is_ascii_digit())
        .any(|token| token == pid.to_string())
}

async fn wait_for_history_waiter(admin: &Pool, relation: &str) -> Result<(), Box<dyn Error>> {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: bool = admin
            .get()
            .await?
            .query_one(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_catalog.pg_locks
                     WHERE relation OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)
                       AND NOT granted
                 )",
                &[&relation],
            )
            .await?
            .get(0);
        if waiting {
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            return Err("timed out waiting for a history lock waiter".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn delegated_history(dir: &Path, timeout: &str) -> SchemalaneMigrator {
    SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema("hist_lock")
            .with_allow_delegated_history_owner(true)
            .with_history_lock_timeout(Some(timeout.to_owned()))
            .with_migrations_dir(dir),
    )
}

fn expect_history_lock_timeout(error: SchemalaneError) -> (String, String) {
    match error {
        SchemalaneError::HistoryLockTimeout {
            relation,
            mode,
            timeout,
            blocked_by,
            ..
        } => {
            assert!(relation.contains("flyway_schema_history"), "{relation}");
            assert_eq!(mode, "ACCESS EXCLUSIVE");
            (timeout, blocked_by)
        }
        other => panic!("expected history lock timeout, got {other}"),
    }
}

async fn history_lock_timeout_names_blocking_pid(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let admin = pool(admin_url, 4)?;
    let runner = create_runner(&admin, admin_url).await?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    let relation = "hist_lock.flyway_schema_history";
    assert_eq!(
        delegated_history(dir.path(), "3s")
            .up(&admin)
            .await?
            .applied
            .len(),
        1
    );
    admin
        .get()
        .await?
        .batch_execute(
            "REVOKE CREATE ON SCHEMA hist_lock FROM PUBLIC;
             GRANT USAGE, CREATE ON SCHEMA hist_lock TO app_runner;
             GRANT SELECT, INSERT, UPDATE ON TABLE hist_lock.flyway_schema_history TO app_runner;",
        )
        .await?;
    assert_late_holder_is_named(&admin, &runner, dir.path(), relation).await?;

    let lock_timeout: String = runner
        .get()
        .await?
        .query_one("SHOW lock_timeout", &[])
        .await?
        .get(0);
    assert_eq!(
        lock_timeout, "0",
        "history lock timeout must stay on the history transaction"
    );

    admin
        .get()
        .await?
        .batch_execute("ALTER ROLE app_runner SET lock_timeout = '2s'")
        .await?;
    let slow_runner = configured_pool(runner_config(admin_url)?, 2)?;
    fs::write(
        dir.path().join("V2__show_lock_timeout.sql"),
        "CREATE TABLE lock_timeout_seen AS SELECT pg_catalog.current_setting('lock_timeout') AS value;\n",
    )?;
    let short = delegated_history(dir.path(), "400ms");
    let report = tokio::time::timeout(Duration::from_secs(15), short.up(&slow_runner))
        .await
        .expect("uncontended delegated migration should finish")?;
    assert_eq!(report.applied.len(), 1, "{:?}", report.applied);
    let seen: String = admin
        .get()
        .await?
        .query_one("SELECT value FROM hist_lock.lock_timeout_seen", &[])
        .await?
        .get(0);
    assert_eq!(
        seen, "2s",
        "later statements in the history transaction must see the restored lock_timeout"
    );
    assert_prepared_transaction_is_named(&slow_runner, &short).await?;
    assert_eq!(history_rows(&admin, "hist_lock").await?, 2);
    Ok(())
}

async fn history_lock_wait_snapshot(admin_url: &str) -> Result<(), Box<dyn Error>> {
    // Under REPEATABLE READ the first query fixes the snapshot. A bounded wait
    // must not take it before the history lock, or a commit made while the lock
    // request waits stays invisible to the migration that then holds the lock.
    let admin = pool(admin_url, 4)?;
    let runner = create_runner(&admin, admin_url).await?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    assert_eq!(
        delegated_history(dir.path(), "10s")
            .up(&admin)
            .await?
            .applied
            .len(),
        1
    );
    admin
        .get()
        .await?
        .batch_execute(
            "REVOKE CREATE ON SCHEMA hist_lock FROM PUBLIC;
             GRANT USAGE, CREATE ON SCHEMA hist_lock TO app_runner;
             GRANT SELECT, INSERT, UPDATE ON TABLE hist_lock.flyway_schema_history TO app_runner;
             CREATE TABLE hist_lock.snapshot_marker (id int);
             GRANT SELECT ON hist_lock.snapshot_marker TO app_runner;",
        )
        .await?;
    // V2 holds the history lock while it sleeps, so the share below queues
    // behind it and is granted when V2 commits. V3 then waits on that share
    // with its isolation level already set, which is the wait under test.
    fs::write(
        dir.path().join("V2__hold.sql"),
        "SELECT pg_catalog.pg_sleep(3);\n",
    )?;
    fs::write(
        dir.path().join("V3__repeatable_read.sql"),
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;\nCREATE TABLE snapshot_seen AS SELECT count(*)::int AS n FROM snapshot_marker;\n",
    )?;
    let relation = "hist_lock.flyway_schema_history";
    let migrator = delegated_history(dir.path(), "20s");
    let runner_pool = runner.clone();
    let migrate = tokio::spawn(async move { migrator.up(&runner_pool).await });
    wait_for_active_query(&admin, "%pg_sleep(3)%").await?;
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let holder_pool = admin.clone();
    let holder = tokio::spawn(async move {
        let mut client = holder_pool.get().await?;
        let transaction = client.transaction().await?;
        transaction
            .batch_execute(&format!("LOCK TABLE {relation} IN ACCESS SHARE MODE"))
            .await?;
        let _ = released.await;
        transaction.commit().await?;
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    });
    wait_for_lock(&admin, relation, "AccessShareLock", false).await?;
    wait_for_lock(&admin, relation, "AccessShareLock", true).await?;
    wait_for_lock(&admin, relation, "AccessExclusiveLock", false).await?;
    admin
        .get()
        .await?
        .batch_execute("INSERT INTO hist_lock.snapshot_marker VALUES (1)")
        .await?;
    release.send(()).expect("holder is waiting for its release");
    holder.await?.map_err(|error| error.to_string())?;
    let report = tokio::time::timeout(Duration::from_secs(15), migrate)
        .await
        .expect("migration should finish once the holder commits")??;
    assert_eq!(report.applied.len(), 2, "{:?}", report.applied);
    let seen: i32 = admin
        .get()
        .await?
        .query_one("SELECT n FROM hist_lock.snapshot_seen", &[])
        .await?
        .get(0);
    assert_eq!(
        seen, 1,
        "a commit made while the history lock waited must be visible after the lock"
    );
    Ok(())
}

struct LockFixture {
    admin: Pool,
    runner: Pool,
    dir: TempDir,
}

async fn lock_fixture(admin_url: &str) -> Result<LockFixture, Box<dyn Error>> {
    let admin = pool(admin_url, 4)?;
    let runner = create_runner(&admin, admin_url).await?;
    let dir = TempDir::new()?;
    fs::write(
        dir.path().join("V1__items.sql"),
        "CREATE TABLE items (id int);\n",
    )?;
    assert_eq!(
        delegated_history(dir.path(), "3s")
            .up(&admin)
            .await?
            .applied
            .len(),
        1
    );
    admin
        .get()
        .await?
        .batch_execute(
            "REVOKE CREATE ON SCHEMA hist_lock FROM PUBLIC;
             GRANT USAGE, CREATE ON SCHEMA hist_lock TO app_runner;
             GRANT SELECT, INSERT, UPDATE ON TABLE hist_lock.flyway_schema_history TO app_runner;
             ALTER TABLE hist_lock.items OWNER TO app_runner;",
        )
        .await?;
    Ok(LockFixture { admin, runner, dir })
}

/// A session that holds `ACCESS SHARE` on the history table until released.
struct HistoryReader {
    pid: i32,
    release: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), Box<dyn Error + Send + Sync>>>,
}

impl HistoryReader {
    async fn start(admin: &Pool, relation: &str) -> Result<Self, Box<dyn Error>> {
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let (pid_sender, pid_receiver) = tokio::sync::oneshot::channel::<i32>();
        let pool = admin.clone();
        let relation = relation.to_owned();
        let task = tokio::spawn(async move {
            let mut client = pool.get().await?;
            let transaction = client.transaction().await?;
            let pid: i32 = transaction
                .query_one("SELECT pg_catalog.pg_backend_pid()", &[])
                .await?
                .get(0);
            transaction
                .batch_execute(&format!("LOCK TABLE {relation} IN ACCESS SHARE MODE"))
                .await?;
            let _ = pid_sender.send(pid);
            let _ = released.await;
            transaction.commit().await?;
            Ok::<(), Box<dyn Error + Send + Sync>>(())
        });
        Ok(Self {
            pid: pid_receiver.await?,
            release,
            task,
        })
    }

    async fn release(self) -> Result<(), Box<dyn Error>> {
        self.release.send(()).expect("reader waits for its release");
        self.task.await?.map_err(|error| error.to_string().into())
    }
}

const SLOW_INDEX: &str = "\
CREATE OR REPLACE FUNCTION slow_index_fn() RETURNS event_trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    PERFORM pg_catalog.pg_sleep(2);
END;
$fn$;
CREATE EVENT TRIGGER slow_index ON ddl_command_start
WHEN TAG IN ('CREATE INDEX')
EXECUTE FUNCTION slow_index_fn();";

const DROP_SLOW_INDEX: &str = "\
DROP EVENT TRIGGER IF EXISTS slow_index;
DROP FUNCTION IF EXISTS slow_index_fn();";

async fn post_commit_history_lock_wait(admin_url: &str) -> Result<(), Box<dyn Error>> {
    // A reader takes ACCESS SHARE after the non-transactional migration started.
    // The index is already committed when the history row waits, so the wait must
    // outlast history_lock_timeout instead of dropping the row.
    let LockFixture { admin, runner, dir } = lock_fixture(admin_url).await?;
    fs::write(dir.path().join("V2__index.sql"), CREATE_INDEX)?;
    let relation = "hist_lock.flyway_schema_history";
    admin.get().await?.batch_execute(SLOW_INDEX).await?;
    let migrator = delegated_history(dir.path(), "300ms");
    let runner_pool = runner.clone();
    let migrate = tokio::spawn(async move { migrator.up(&runner_pool).await });
    wait_for_active_query(&admin, "%CREATE INDEX CONCURRENTLY%").await?;
    let reader = HistoryReader::start(&admin, relation).await?;
    wait_for_history_waiter(&admin, relation).await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !migrate.is_finished(),
        "the history row of a committed migration must wait for the reader, not time out: {:?}",
        migrate.await
    );
    // Reading the history table now would queue behind the waiting request.
    assert!(relation_present(&admin, "hist_lock.items_id_idx").await?);
    reader.release().await?;
    let report = tokio::time::timeout(Duration::from_secs(15), migrate)
        .await
        .expect("migration should finish once the reader commits")??;
    assert_eq!(report.applied.len(), 1, "{:?}", report.applied);
    assert_eq!(history_rows(&admin, "hist_lock").await?, 2);
    assert!(history_all_succeeded(&admin, "hist_lock").await?);
    admin.get().await?.batch_execute(DROP_SLOW_INDEX).await?;
    let again = delegated_history(dir.path(), "300ms").up(&runner).await?;
    assert!(again.applied.is_empty(), "{:?}", again.applied);
    Ok(())
}

/// How a short timeout reaches the session that writes the history row.
#[derive(Clone, Copy)]
enum TimeoutSource {
    /// `ALTER ROLE ... SET`, applied to every new session of the role.
    Role,
    /// A `SET` inside an earlier migration, which stays on the session after it commits.
    Session,
}

#[derive(Clone, Copy)]
struct TimeoutCase {
    guc: &'static str,
    value: &'static str,
    hold: Duration,
    source: TimeoutSource,
    failed: bool,
}

/// Runs a non-transactional migration whose history row has to wait for a reader
/// longer than the timeout in force, and returns the run's result once the reader
/// leaves. The run must still be going before the release.
async fn run_past_short_timeout(
    admin_url: &str,
    fixture: &LockFixture,
    case: TimeoutCase,
    script: &str,
) -> Result<Result<RunReport, SchemalaneError>, Box<dyn Error>> {
    let LockFixture { admin, dir, .. } = fixture;
    let TimeoutCase { guc, value, .. } = case;
    match case.source {
        TimeoutSource::Role => {
            admin
                .get()
                .await?
                .batch_execute(&format!("ALTER ROLE app_runner SET {guc} = '{value}'"))
                .await?;
        }
        // Statements of one script cannot mix transaction modes, so the SET has its
        // own script. Its session setting outlives that script's transaction.
        TimeoutSource::Session => fs::write(
            dir.path().join("V2__session.sql"),
            format!("SET {guc} = '{value}';\n"),
        )?,
    }
    fs::write(dir.path().join("V3__index.sql"), script)?;
    admin.get().await?.batch_execute(SLOW_INDEX).await?;
    // A pool opened after ALTER ROLE, so its sessions carry the role setting.
    let runner = configured_pool(runner_config(admin_url)?, 2)?;
    let migrator = delegated_history(dir.path(), "300ms");
    let migrate = tokio::spawn(async move { migrator.up(&runner).await });
    wait_for_active_query(admin, "%CREATE INDEX CONCURRENTLY%").await?;
    let reader = HistoryReader::start(admin, HISTORY_RELATION).await?;
    wait_for_history_waiter(admin, HISTORY_RELATION).await?;
    tokio::time::sleep(case.hold).await;
    assert!(
        !migrate.is_finished(),
        "the history row of a committed migration must wait for the reader, not time out: {:?}",
        migrate.await
    );
    reader.release().await?;
    let result = tokio::time::timeout(Duration::from_secs(15), migrate)
        .await
        .expect("migration should finish once the reader commits")?;
    admin.get().await?.batch_execute(DROP_SLOW_INDEX).await?;
    Ok(result)
}

async fn timeout_case(admin_url: &str, case: TimeoutCase) -> Result<(), Box<dyn Error>> {
    let fixture = lock_fixture(admin_url).await?;
    let known: bool = fixture
        .admin
        .get()
        .await?
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_settings WHERE name = $1)",
            &[&case.guc],
        )
        .await?
        .get(0);
    if !known {
        return Ok(());
    }
    if case.failed {
        // The first index commits and a later statement fails. The failed row is
        // written after that, so it needs the same wait as a successful one.
        let script =
            format!("{CREATE_INDEX}CREATE INDEX CONCURRENTLY missing_idx ON missing (id);\n");
        let error = run_past_short_timeout(admin_url, &fixture, case, &script)
            .await?
            .expect_err("the second index names a missing table");
        assert!(
            matches!(error, SchemalaneError::MigrationExecution { .. }),
            "the failure must not be replaced by a lost history row: {error}"
        );
        assert_eq!(history_rows(&fixture.admin, "hist_lock").await?, 2);
        assert!(!history_all_succeeded(&fixture.admin, "hist_lock").await?);
        return Ok(());
    }
    let report = run_past_short_timeout(admin_url, &fixture, case, CREATE_INDEX).await??;
    let expected = match case.source {
        TimeoutSource::Role => 1,
        TimeoutSource::Session => 2,
    };
    assert_eq!(report.applied.len(), expected, "{:?}", report.applied);
    assert_eq!(
        history_rows(&fixture.admin, "hist_lock").await?,
        i64::try_from(1 + expected)?
    );
    assert!(history_all_succeeded(&fixture.admin, "hist_lock").await?);
    Ok(())
}

async fn history_wait_after_committed_prefix(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let LockFixture { admin, runner, dir } = lock_fixture(admin_url).await?;
    let barrier = admin.get().await?;
    barrier
        .batch_execute("SELECT pg_catalog.pg_advisory_lock(69013)")
        .await?;
    fs::write(
        dir.path().join("V2__split.sql"),
        "CREATE TABLE committed_prefix (id int);
         SELECT pg_catalog.pg_advisory_xact_lock(69013);
         COMMIT;
         BEGIN;
         SET LOCAL lock_timeout = '200ms';
         CREATE TABLE final_effect AS
             SELECT pg_catalog.current_setting('lock_timeout') AS value;",
    )?;
    let migrator = delegated_history(dir.path(), "300ms");
    let migrate = tokio::spawn(async move { migrator.up(&runner).await });
    wait_for_active_query(&admin, "%pg_advisory_xact_lock(69013)%").await?;
    assert!(!relation_present(&admin, "hist_lock.committed_prefix").await?);
    let reader = HistoryReader::start(&admin, HISTORY_RELATION).await?;
    barrier
        .batch_execute("SELECT pg_catalog.pg_advisory_unlock(69013)")
        .await?;
    wait_for_history_waiter(&admin, HISTORY_RELATION).await?;
    assert!(relation_present(&admin, "hist_lock.committed_prefix").await?);
    tokio::time::sleep(Duration::from_millis(750)).await;
    reader.release().await?;
    let report = tokio::time::timeout(Duration::from_secs(15), migrate)
        .await
        .expect("the final history lock should finish after the reader releases")??;
    assert_eq!(report.applied.len(), 1);
    assert_eq!(history_rows(&admin, "hist_lock").await?, 2);
    assert!(history_all_succeeded(&admin, "hist_lock").await?);
    let value: String = admin
        .get()
        .await?
        .query_one("SELECT value FROM hist_lock.final_effect", &[])
        .await?
        .get(0);
    assert_eq!(value, "200ms", "the script's timeout must be restored");
    Ok(())
}

async fn history_wait_after_empty_prefix(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let LockFixture { admin, runner, dir } = lock_fixture(admin_url).await?;
    for prefix in ["", "SET LOCAL statement_timeout = 0; SHOW lock_timeout;"] {
        fs::write(
            dir.path().join("V2__split.sql"),
            format!("{prefix}\nCOMMIT; BEGIN; CREATE TABLE final_effect (id int);"),
        )?;
        let migrator = delegated_history(dir.path(), "300ms");
        let (ready, waiting) = tokio::sync::oneshot::channel();
        let (resume, paused) = mpsc::channel();
        let observer = PauseBeforeMigration {
            ready: Mutex::new(Some(ready)),
            resume: Mutex::new(paused),
        };
        let runtime = tokio::runtime::Handle::current();
        let runner = runner.clone();
        let migrate = tokio::task::spawn_blocking(move || {
            runtime.block_on(migrator.up_with_observer(&runner, &observer))
        });
        tokio::time::timeout(Duration::from_secs(5), waiting).await??;
        let reader = HistoryReader::start(&admin, HISTORY_RELATION).await?;
        let reader_pid = reader.pid;
        resume.send(())?;
        let result = tokio::time::timeout(Duration::from_secs(5), migrate).await;
        reader.release().await?;
        let error = result
            .expect("the final history lock should time out while the reader holds it")?
            .expect_err("a prefix without persisted effects must keep the history lock bound");
        let (_, blocked_by) = expect_history_lock_timeout(error);
        assert!(names_pid(&blocked_by, reader_pid), "{blocked_by}");
        assert_eq!(history_rows(&admin, "hist_lock").await?, 1);
        assert!(!relation_present(&admin, "hist_lock.final_effect").await?);
    }
    Ok(())
}

async fn applied_but_unrecorded(admin_url: &str) -> Result<(), Box<dyn Error>> {
    // An operator cancels the history write after the migration committed. The error
    // says the migration is applied and reports the missing row's expected values.
    let LockFixture { admin, runner, dir } = lock_fixture(admin_url).await?;
    let original_oid: u32 = admin
        .get()
        .await?
        .query_one(
            "SELECT pg_catalog.to_regclass($1)::oid",
            &[&HISTORY_RELATION],
        )
        .await?
        .get(0);
    fs::write(dir.path().join("V2__index.sql"), CREATE_INDEX)?;
    admin.get().await?.batch_execute(SLOW_INDEX).await?;
    let migrator = delegated_history(dir.path(), "300ms");
    let runner_pool = runner.clone();
    let migrate = tokio::spawn(async move { migrator.up(&runner_pool).await });
    wait_for_active_query(&admin, "%CREATE INDEX CONCURRENTLY%").await?;
    let reader = HistoryReader::start(&admin, HISTORY_RELATION).await?;
    wait_for_history_waiter(&admin, HISTORY_RELATION).await?;
    let cancelled: bool = admin
        .get()
        .await?
        .query_one(
            "SELECT pg_catalog.pg_cancel_backend(pid) FROM pg_catalog.pg_locks \
             WHERE relation OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1) AND NOT granted",
            &[&HISTORY_RELATION],
        )
        .await?
        .get(0);
    assert!(cancelled);
    let error = tokio::time::timeout(Duration::from_secs(15), migrate)
        .await
        .expect("a cancelled history write should end the run")?
        .expect_err("the cancelled history write must fail the run");
    reader.release().await?;
    admin.get().await?.batch_execute(DROP_SLOW_INDEX).await?;
    let SchemalaneError::AppliedNotRecorded {
        relation, expected, ..
    } = &error
    else {
        panic!("expected the applied-but-unrecorded error, got {error}");
    };
    assert_eq!(
        (
            expected.installed_rank,
            expected.version.as_str(),
            expected.script.as_str()
        ),
        (2, "2", "V2__index.sql")
    );
    assert_eq!(relation, "\"hist_lock\".\"flyway_schema_history\"");
    assert!(error.to_string().contains("was applied"), "{error}");
    assert!(!error.to_string().contains("INSERT INTO"), "{error}");
    assert!(relation_present(&admin, "hist_lock.items_id_idx").await?);
    assert_eq!(history_rows(&admin, "hist_lock").await?, 1);
    let mut client = admin.get().await?;
    let transaction = client.transaction().await?;
    transaction
        .batch_execute("LOCK TABLE hist_lock.flyway_schema_history IN ACCESS EXCLUSIVE MODE")
        .await?;
    let current_oid: u32 = transaction
        .query_one(
            "SELECT pg_catalog.to_regclass($1)::oid",
            &[&HISTORY_RELATION],
        )
        .await?
        .get(0);
    assert_eq!(current_oid, original_oid);
    transaction
        .execute(
            "INSERT INTO hist_lock.flyway_schema_history
             (installed_rank, version, description, type, script, checksum, installed_by, execution_time, success)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, TRUE)",
            &[
                &expected.installed_rank,
                &expected.version,
                &expected.description,
                &expected.migration_type,
                &expected.script,
                &expected.checksum,
                &expected.installed_by,
                &expected.execution_time,
            ],
        )
        .await?;
    transaction.commit().await?;
    assert_eq!(history_rows(&admin, "hist_lock").await?, 2);
    let again = delegated_history(dir.path(), "300ms").up(&runner).await?;
    assert!(again.applied.is_empty(), "{:?}", again.applied);
    assert!(history_all_succeeded(&admin, "hist_lock").await?);
    Ok(())
}

async fn unconfirmed_history_commit(admin_url: &str) -> Result<(), Box<dyn Error>> {
    let LockFixture { admin, runner, dir } = lock_fixture(admin_url).await?;
    let script = "V2__commit_without_ack.rs";
    fs::write(
        dir.path().join(script),
        "// executor registered in the test",
    )?;
    let mut migrator = delegated_history(dir.path(), "3s");
    migrator.register_rust_migration(
        script,
        RustMigrationExecutor::new(|client| {
            Box::pin(async {
                client
                    .batch_execute("CREATE TABLE hist_lock.committed_effect (id int)")
                    .await?;
                client
                    .batch_execute(
                        "SET application_name = 'schemalane_unconfirmed_history';
                         SET synchronous_commit = on",
                    )
                    .await
            })
        }),
    );
    let migrate = tokio::spawn(async move { migrator.up(&runner).await });
    let monitor = admin.get().await?;
    // Synchronous replication waits after the local commit. Terminating that
    // backend while it waits suppresses the reply without rolling back the row.
    let terminated = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let row = monitor
                .query_opt(
                    "SELECT pg_catalog.pg_terminate_backend(pid)
                     FROM pg_catalog.pg_stat_activity
                     WHERE application_name = 'schemalane_unconfirmed_history'
                       AND query = 'COMMIT' AND wait_event = 'SyncRep'",
                    &[],
                )
                .await?;
            if let Some(row) = row {
                break Ok::<bool, tokio_postgres::Error>(row.get(0));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the history COMMIT should wait for the absent standby")?;
    assert!(terminated);
    let error = tokio::time::timeout(Duration::from_secs(15), migrate)
        .await
        .expect("terminating the waiting backend should end the run")?
        .expect_err("the client did not receive a history COMMIT acknowledgment");
    let SchemalaneError::HistoryCommitUnknown {
        relation, expected, ..
    } = &error
    else {
        panic!("expected unconfirmed history COMMIT, got {error}");
    };
    assert_eq!(expected.installed_rank, 2);
    assert_eq!(expected.version, "2");
    assert_eq!(expected.script, script);
    assert_eq!(expected.migration_type, "RUST");
    assert_eq!(relation.relation, HISTORY_RELATION);
    let message = error.to_string();
    assert!(message.contains("revalidate"), "{message}");
    assert!(!message.contains("INSERT INTO"), "{message}");

    let fresh = pool(admin_url, 1)?;
    let row = fresh
        .get()
        .await?
        .query_one(
            "SELECT c.oid, c.relnamespace, pg_catalog.pg_get_userbyid(c.relowner)::pg_catalog.text,
                    h.installed_rank, h.version, h.description, h.type, h.script,
                    h.checksum, h.installed_by, h.execution_time, h.success
             FROM pg_catalog.pg_class c CROSS JOIN hist_lock.flyway_schema_history h
             WHERE c.oid = 'hist_lock.flyway_schema_history'::pg_catalog.regclass
               AND h.installed_rank = 2",
            &[],
        )
        .await?;
    assert_eq!(row.get::<_, u32>(0), relation.oid);
    assert_eq!(row.get::<_, u32>(1), relation.namespace);
    assert_eq!(row.get::<_, String>(2), relation.owner);
    assert_eq!(row.get::<_, i32>(3), expected.installed_rank);
    assert_eq!(row.get::<_, String>(4), expected.version);
    assert_eq!(row.get::<_, String>(5), expected.description);
    assert_eq!(row.get::<_, String>(6), expected.migration_type);
    assert_eq!(row.get::<_, String>(7), expected.script);
    assert_eq!(row.get::<_, Option<i32>>(8), expected.checksum);
    assert_eq!(row.get::<_, String>(9), expected.installed_by);
    assert_eq!(row.get::<_, i32>(10), expected.execution_time);
    assert!(row.get::<_, bool>(11));
    assert!(relation_present(&fresh, "hist_lock.committed_effect").await?);
    Ok(())
}

async fn delegated_history_refused_with_defer(admin_url: &str) -> Result<(), Box<dyn Error>> {
    // Deferred commands need the history owner itself, so delegation, and with it
    // the history lock timeout, never applies to them.
    let LockFixture { admin, runner, dir } = lock_fixture(admin_url).await?;
    fs::write(
        dir.path().join("V2__index.sql"),
        "CREATE INDEX items_id_idx ON items (id);\n",
    )?;
    let error = delegated_history(dir.path(), "300ms")
        .up_deferred(&runner, &DeferPolicy::default())
        .await
        .expect_err("a delegated owner must not run deferred migrations");
    match &error {
        SchemalaneError::Validation(message) => {
            assert!(
                message.contains("not trusted for deferred metadata")
                    || message.contains("differs from the effective role"),
                "{message}"
            );
        }
        other => panic!("expected a history validation error, got {other}"),
    }
    assert_eq!(history_rows(&admin, "hist_lock").await?, 1);
    assert!(!relation_present(&admin, "hist_lock.items_id_idx").await?);
    Ok(())
}

const CREATE_INDEX: &str = "CREATE INDEX CONCURRENTLY items_id_idx ON items (id);\n";
const HOLD_HISTORY: &str = "SELECT pg_catalog.pg_sleep(2);\n";
const HISTORY_RELATION: &str = "hist_lock.flyway_schema_history";

fn migrator_with_rust_table(dir: &Path) -> SchemalaneMigrator {
    let mut migrator = delegated_history(dir, "400ms");
    migrator.register_rust_migration(
        "V5__table.rs",
        RustMigrationExecutor::new(|client| {
            Box::pin(async move {
                client
                    .batch_execute("CREATE TABLE rust_effect (id int)")
                    .await
            })
        }),
    );
    migrator
}

/// Runs `migrator` while a reader queues behind the sleeping migration, so the
/// reader holds the history lock once that migration commits and the next one starts.
async fn run_behind_late_reader(
    admin: &Pool,
    runner: &Pool,
    migrator: SchemalaneMigrator,
) -> Result<(HistoryReader, SchemalaneError), Box<dyn Error>> {
    let runner_pool = runner.clone();
    let migrate = tokio::spawn(async move { migrator.up(&runner_pool).await });
    wait_for_active_query(admin, "%pg_sleep(2)%").await?;
    let reader = HistoryReader::start(admin, HISTORY_RELATION).await?;
    let error = tokio::time::timeout(Duration::from_secs(15), migrate)
        .await
        .expect("a blocked history lock should stop the run")?
        .expect_err("ACCESS SHARE must block the delegated history lock");
    Ok((reader, error))
}

async fn blocked_history_lock_stops_before_effect(admin_url: &str) -> Result<(), Box<dyn Error>> {
    // A reader arrives while an earlier migration of the same run commits. The next
    // migration records its history afterwards, so it must stop before it runs, with
    // the holder named and no history row.
    let LockFixture { admin, runner, dir } = lock_fixture(admin_url).await?;
    fs::write(dir.path().join("V2__hold.sql"), HOLD_HISTORY)?;
    fs::write(dir.path().join("V3__index.sql"), CREATE_INDEX)?;
    let (reader, error) =
        run_behind_late_reader(&admin, &runner, migrator_with_rust_table(dir.path())).await?;
    let (timeout, blocked_by) = expect_history_lock_timeout(error);
    assert_eq!(timeout, "400ms");
    assert!(
        names_pid(&blocked_by, reader.pid),
        "blocked_by {blocked_by} should name the holder {}",
        reader.pid
    );
    assert!(!relation_present(&admin, "hist_lock.items_id_idx").await?);
    assert_eq!(history_rows(&admin, "hist_lock").await?, 2);
    reader.release().await?;
    let report = migrator_with_rust_table(dir.path()).up(&runner).await?;
    assert_eq!(report.applied.len(), 1, "{:?}", report.applied);

    // The same stop applies to a Rust migration, whatever its transaction mode.
    fs::write(dir.path().join("V4__hold.sql"), HOLD_HISTORY)?;
    fs::write(dir.path().join("V5__table.rs"), "// creates a table\n")?;
    let (reader, error) =
        run_behind_late_reader(&admin, &runner, migrator_with_rust_table(dir.path())).await?;
    let (_timeout, blocked_by) = expect_history_lock_timeout(error);
    assert!(names_pid(&blocked_by, reader.pid), "{blocked_by}");
    assert!(!relation_present(&admin, "hist_lock.rust_effect").await?);
    assert_eq!(history_rows(&admin, "hist_lock").await?, 4);
    reader.release().await?;
    assert_eq!(
        migrator_with_rust_table(dir.path())
            .up(&runner)
            .await?
            .applied
            .len(),
        1
    );
    Ok(())
}

async fn wait_for_active_query(admin: &Pool, pattern: &str) -> Result<(), Box<dyn Error>> {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let running: bool = admin
            .get()
            .await?
            .query_one(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_catalog.pg_stat_activity
                     WHERE query LIKE $1
                       AND state = 'active'
                       AND pid <> pg_catalog.pg_backend_pid()
                 )",
                &[&pattern],
            )
            .await?
            .get(0);
        if running {
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            return Err(format!("timed out waiting for a query like {pattern}").into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn assert_late_holder_is_named(
    admin: &Pool,
    runner: &Pool,
    dir: &Path,
    relation: &str,
) -> Result<(), Box<dyn Error>> {
    // A share requested after ACCESS EXCLUSIVE queues behind it and is not a holder.
    // Both shares are granted first. The early one is released once the exclusive
    // request is waiting, so only the later share holds when the wait expires.
    let mut early_client = admin.get().await?;
    let early = early_client.transaction().await?;
    let early_pid: i32 = early
        .query_one("SELECT pg_catalog.pg_backend_pid()", &[])
        .await?
        .get(0);
    early
        .batch_execute(&format!("LOCK TABLE {relation} IN ACCESS SHARE MODE"))
        .await?;
    let mut late_client = admin.get().await?;
    let late = late_client.transaction().await?;
    let late_pid: i32 = late
        .query_one("SELECT pg_catalog.pg_backend_pid()", &[])
        .await?
        .get(0);
    late.batch_execute(&format!("LOCK TABLE {relation} IN ACCESS SHARE MODE"))
        .await?;

    let runner_pool = runner.clone();
    let migrator = delegated_history(dir, "3s");
    let started = std::time::Instant::now();
    let migrate = tokio::spawn(async move { migrator.up(&runner_pool).await });
    wait_for_history_waiter(admin, relation).await?;
    early.commit().await?;
    let holders = granted_relation_pids(admin, relation).await?;
    assert!(
        holders.contains(&late_pid) && !holders.contains(&early_pid),
        "before timeout the granted holders must be {late_pid}, not {early_pid}: {holders:?}"
    );

    let error = tokio::time::timeout(Duration::from_secs(15), migrate)
        .await
        .expect("delegated history lock should stop waiting")?
        .expect_err("ACCESS SHARE must block the delegated history lock");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "wait lasted {:?}",
        started.elapsed()
    );
    let (timeout, blocked_by) = expect_history_lock_timeout(error);
    assert_eq!(timeout, "3s");
    assert!(
        names_pid(&blocked_by, late_pid),
        "blocked_by {blocked_by} should name the holder at timeout {late_pid}"
    );
    assert!(
        !names_pid(&blocked_by, early_pid),
        "blocked_by {blocked_by} still names the released holder {early_pid}"
    );
    assert_eq!(history_rows(admin, "hist_lock").await?, 1);
    late.commit().await?;
    Ok(())
}

async fn assert_prepared_transaction_is_named(
    runner: &Pool,
    migrator: &SchemalaneMigrator,
) -> Result<(), Box<dyn Error>> {
    let session = runner.get().await?;
    session
        .batch_execute(
            "BEGIN;
             LOCK TABLE hist_lock.flyway_schema_history IN ACCESS SHARE MODE;
             PREPARE TRANSACTION 'hist_lock_wait';",
        )
        .await?;
    let error = tokio::time::timeout(Duration::from_secs(15), migrator.up(runner))
        .await
        .expect("prepared transaction should stop the history lock")
        .expect_err("a prepared transaction must block the delegated history lock");
    let (_timeout, blocked_by) = expect_history_lock_timeout(error);
    assert!(
        blocked_by.contains("prepared transaction 'hist_lock_wait'"),
        "blocked_by {blocked_by}"
    );
    assert!(
        !blocked_by.contains("pid "),
        "blocked_by {blocked_by} should not invent a pid"
    );
    session
        .batch_execute("ROLLBACK PREPARED 'hist_lock_wait'")
        .await?;
    assert_prepared_gid_is_escaped(&session, migrator, runner).await?;
    let report = tokio::time::timeout(Duration::from_secs(15), migrator.up(runner))
        .await
        .expect("uncontended delegated migration should finish")?;
    assert!(report.applied.is_empty(), "{:?}", report.applied);
    assert_eq!(report.skipped, 2);
    Ok(())
}

async fn assert_prepared_gid_is_escaped(
    session: &deadpool_postgres::Client,
    migrator: &SchemalaneMigrator,
    runner: &Pool,
) -> Result<(), Box<dyn Error>> {
    // A role that can hold ACCESS SHARE chooses the gid. Control characters
    // must not reach the operator's terminal as extra lines.
    const GID: &str = r"E'gid\nforged: line\x1b[31m\\ it''s\u2028\u2029\u202e\u2067\u2069'";
    session
        .batch_execute(&format!(
            "BEGIN;
             LOCK TABLE hist_lock.flyway_schema_history IN ACCESS SHARE MODE;
             PREPARE TRANSACTION {GID};"
        ))
        .await?;
    let error = tokio::time::timeout(Duration::from_secs(15), migrator.up(runner))
        .await
        .expect("prepared transaction should stop the history lock")
        .expect_err("a prepared transaction must block the delegated history lock");
    let (_timeout, blocked_by) = expect_history_lock_timeout(error);
    assert!(
        !blocked_by.chars().any(schemalane_core::is_terminal_control),
        "blocked_by {blocked_by:?} must stay on one line without control characters"
    );
    assert!(
        blocked_by.contains(
            r"'gid\nforged: line\u{1b}[31m\\ it''s\u{2028}\u{2029}\u{202e}\u{2067}\u{2069}'"
        ),
        "blocked_by {blocked_by:?}"
    );
    session
        .batch_execute(&format!("ROLLBACK PREPARED {GID}"))
        .await?;
    Ok(())
}

fn with_delegated_history(schema: &str, dir: &Path) -> SchemalaneMigrator {
    SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_migrations_dir(dir)
            .with_allow_delegated_history_owner(true),
    )
}

fn pool(url: &str, max_size: usize) -> Result<Pool, Box<dyn Error>> {
    configured_pool(url.parse()?, max_size)
}

fn configured_pool(
    pg_config: tokio_postgres::Config,
    max_size: usize,
) -> Result<Pool, Box<dyn Error>> {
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

async fn relation_kind(
    pool: &Pool,
    schema: &str,
    name: &str,
) -> Result<Option<String>, Box<dyn Error>> {
    let row = pool
        .get()
        .await?
        .query_opt(
            "SELECT c.relkind::text
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema, &name],
        )
        .await?;
    Ok(row.map(|row| row.get(0)))
}

async fn success_index_name(
    pool: &Pool,
    schema: &str,
    table: &str,
) -> Result<String, Box<dyn Error>> {
    let row = pool
        .get()
        .await?
        .query_one(
            "SELECT c.relname
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid
             JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
             WHERE n.nspname = $1
               AND t.relname = $2
               AND pg_catalog.pg_get_indexdef(i.indexrelid, 1, true) = 'success'",
            &[&schema, &table],
        )
        .await?;
    Ok(row.get(0))
}

async fn success_index_count(
    pool: &Pool,
    schema: &str,
    table: &str,
) -> Result<i64, Box<dyn Error>> {
    let row = pool
        .get()
        .await?
        .query_one(
            "SELECT count(*)
             FROM pg_catalog.pg_index i
             JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
             JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
             WHERE n.nspname = $1
               AND t.relname = $2
               AND pg_catalog.pg_get_indexdef(i.indexrelid, 1, true) = 'success'",
            &[&schema, &table],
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

async fn history_row_snapshot(pool: &Pool, schema: &str) -> Result<Vec<String>, Box<dyn Error>> {
    let sql = format!(
        "SELECT pg_catalog.row_to_json(history)::text
         FROM {schema}.flyway_schema_history AS history
         ORDER BY installed_rank"
    );
    let rows = pool.get().await?.query(&sql, &[]).await?;
    Ok(rows.into_iter().map(|row| row.get(0)).collect())
}

async fn history_all_succeeded(pool: &Pool, schema: &str) -> Result<bool, Box<dyn Error>> {
    let sql = format!("SELECT bool_and(\"success\") FROM {schema}.flyway_schema_history");
    let row = pool.get().await?.query_one(&sql, &[]).await?;
    Ok(row.get::<_, Option<bool>>(0) == Some(true))
}
