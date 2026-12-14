use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use schemalane_core::{DeferPolicy, SchemalaneConfig, SchemalaneError, SchemalaneMigrator};
use std::error::Error;
use std::fs;
use std::path::Path;
use tempfile::TempDir;
use tokio_postgres::NoTls;

mod support;
use support::postgres;

type TestResult = Result<(), Box<dyn Error + 'static>>;

#[derive(Clone, Copy)]
enum HistoryCase {
    HostileOwner,
    RunnerOwner,
    SettableOwner,
    NoSetOwner,
    Trigger,
    Rule,
    RowSecurity,
}

impl HistoryCase {
    fn name(self) -> &'static str {
        match self {
            Self::HostileOwner => "hostile_owner",
            Self::RunnerOwner => "runner_owner",
            Self::SettableOwner => "settable_owner",
            Self::NoSetOwner => "no_set_owner",
            Self::Trigger => "trigger",
            Self::Rule => "rule",
            Self::RowSecurity => "row_security",
        }
    }

    fn owner(self) -> Option<&'static str> {
        match self {
            Self::HostileOwner => Some("hostile_history_owner"),
            Self::SettableOwner => Some("settable_history_owner"),
            Self::NoSetOwner => Some("no_set_history_owner"),
            _ => None,
        }
    }

    fn succeeds(self) -> bool {
        matches!(self, Self::RunnerOwner)
    }
}

#[test]
#[ignore = "requires Docker daemon"]
fn hostile_history_owner_is_rejected_by_plain_and_deferred_up() -> TestResult {
    run_case_on_both_versions(HistoryCase::HostileOwner)
}

#[test]
#[ignore = "requires Docker daemon"]
fn runner_owned_history_is_accepted_by_plain_and_deferred_up() -> TestResult {
    run_case_on_both_versions(HistoryCase::RunnerOwner)
}

#[test]
#[ignore = "requires Docker daemon"]
fn settable_history_owner_requires_opt_in_for_plain_and_is_rejected_by_deferred_up() -> TestResult {
    run_case_on_both_versions(HistoryCase::SettableOwner)
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_owner_without_set_membership_is_rejected_by_plain_and_deferred_up() -> TestResult {
    run_case_on_both_versions(HistoryCase::NoSetOwner)
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_user_trigger_is_rejected_by_plain_and_deferred_up() -> TestResult {
    run_case_on_both_versions(HistoryCase::Trigger)
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_rewrite_rule_is_rejected_by_plain_and_deferred_up() -> TestResult {
    run_case_on_both_versions(HistoryCase::Rule)
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_row_security_is_rejected_by_plain_and_deferred_up() -> TestResult {
    run_case_on_both_versions(HistoryCase::RowSecurity)
}

/// The append-only setup: a superuser owns the schema and the history table, and the runner
/// holds `USAGE`, `SELECT`, `INSERT` and `MAINTAIN` with no membership in the owner. The
/// runner's `search_path` puts a planted `>=` ahead of `pg_catalog`, which no query may call.
#[test]
#[ignore = "requires Docker daemon"]
fn grants_only_runner_appends_to_superuser_owned_history() -> TestResult {
    for version in ["18", "19"] {
        let node = postgres(version).start()?;
        let admin_url = connection_string(&node)?;
        let admin = create_pool(admin_url.parse()?)?;
        let mut runner_config: tokio_postgres::Config = admin_url.parse()?;
        runner_config.user("history_runner").password("runner");
        runner_config.options("-c search_path=public,pg_catalog");
        let runner = create_pool(runner_config)?;
        let temp = TempDir::new()?;
        tokio::runtime::Runtime::new()?.block_on(append_with_grants_only(
            &admin,
            &runner,
            temp.path(),
        ))?;
    }
    Ok(())
}

async fn append_with_grants_only(admin: &Pool, runner: &Pool, dir: &Path) -> TestResult {
    let schema = "append_only";
    let config = || {
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_migrations_dir(dir)
    };
    let owner_only = SchemalaneMigrator::new(config());
    let delegated = SchemalaneMigrator::new(
        config()
            .with_allow_delegated_history_owner(true)
            .with_history_lock_timeout(Some("5s".to_owned())),
    );
    let client = admin.get().await?;
    client
        .batch_execute(
            "CREATE ROLE history_runner LOGIN PASSWORD 'runner';
             CREATE SCHEMA append_only",
        )
        .await?;
    fs::write(dir.join("V1__base.sql"), "SELECT 1;")?;
    owner_only.up(admin).await?;
    client
        .batch_execute(
            "GRANT USAGE ON SCHEMA append_only TO history_runner;
             GRANT SELECT, INSERT, MAINTAIN ON append_only.flyway_schema_history TO history_runner;
             CREATE FUNCTION public.planted_ge(int4, int4) RETURNS boolean LANGUAGE plpgsql
               AS $$ BEGIN RAISE EXCEPTION 'planted operator ran'; END $$;
             CREATE OPERATOR public.>= (FUNCTION = public.planted_ge, LEFTARG = int4, RIGHTARG = int4)",
        )
        .await?;
    // One transactional file and one that records its row after it ran.
    fs::write(dir.join("V2__transactional.sql"), "SELECT 2;")?;
    fs::write(
        dir.join("V3__vacuum.sql"),
        "VACUUM append_only.flyway_schema_history;",
    )?;

    let refused = |reason: &str| {
        format!(
            "\"append_only\".\"flyway_schema_history\" is not a trusted migration history relation: {reason}"
        )
    };
    let without_opt_in = owner_only.up(runner).await;
    let expected = refused("delegated history ownership requires --allow-delegated-history-owner");
    assert!(
        matches!(&without_opt_in, Err(SchemalaneError::Validation(message)) if *message == expected),
        "expected {expected:?}, got {without_opt_in:?}"
    );
    let report = delegated.up(runner).await?;
    assert_eq!((report.applied.len(), report.skipped), (2, 1));
    delegated.validate(runner).await?;

    // Deferred mode checks schema ownership before history ownership. Give
    // the runner the schema only after proving ordinary append-only behavior.
    client
        .batch_execute("ALTER SCHEMA append_only OWNER TO history_runner")
        .await?;
    let deferred = delegated.up_deferred(runner, &DeferPolicy::default()).await;
    let expected = refused(
        "owner \"postgres\" differs from the effective role. Deferred operations require the effective role to own the history table",
    );
    assert!(
        matches!(&deferred, Err(SchemalaneError::Validation(message)) if *message == expected),
        "expected {expected:?}, got {deferred:?}"
    );

    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn history_writable_through_role_membership_is_rejected() -> TestResult {
    for version in ["14", "19"] {
        let node = postgres(version).start()?;
        let admin_url = connection_string(&node)?;
        let admin = create_pool(admin_url.parse()?)?;
        let mut runner_config: tokio_postgres::Config = admin_url.parse()?;
        runner_config.user("history_runner").password("runner");
        let runner = create_pool(runner_config)?;
        let temp = TempDir::new()?;
        fs::write(temp.path().join("V1__base.sql"), "SELECT 1;")?;
        tokio::runtime::Runtime::new()?.block_on(membership_writers(
            &admin,
            &runner,
            temp.path(),
        ))?;
    }
    Ok(())
}

async fn membership_writers(admin: &Pool, runner: &Pool, dir: &Path) -> TestResult {
    let client = admin.get().await?;
    let version: i32 = client
        .query_one("SHOW server_version_num", &[])
        .await?
        .get::<_, String>(0)
        .parse()?;
    let inherit_only = if version >= 160_000 {
        " WITH INHERIT TRUE, SET FALSE"
    } else {
        ""
    };
    client
        .batch_execute(
            "CREATE ROLE history_runner LOGIN PASSWORD 'runner';
             CREATE ROLE deployer LOGIN;
             CREATE ROLE intruder LOGIN;
             CREATE ROLE delegated_owner NOLOGIN;
             CREATE ROLE owner_group NOLOGIN;
             GRANT history_runner TO deployer;
             GRANT delegated_owner TO owner_group;
             GRANT owner_group TO history_runner;
             CREATE SCHEMA owned AUTHORIZATION history_runner;
             CREATE ROLE schema_admin SUPERUSER NOLOGIN;
             CREATE SCHEMA delegated AUTHORIZATION schema_admin;
             GRANT USAGE ON SCHEMA delegated TO history_runner",
        )
        .await?;
    let owned = SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema("owned")
            .with_migrations_dir(dir),
    );
    let delegated = migrator(dir, "delegated");
    owned.up(runner).await?;
    delegated.up(admin).await?;
    client
        .batch_execute(
            "ALTER TABLE delegated.flyway_schema_history OWNER TO delegated_owner;
             GRANT SELECT, INSERT ON delegated.flyway_schema_history TO history_runner",
        )
        .await?;
    grant_history_lock(admin.get().await?, "delegated").await?;

    let refused = |schema: &str| {
        format!(
            "\"{schema}\".\"flyway_schema_history\" is not a trusted migration history relation: login role \"intruder\" can use the owner or a role with table privileges other than SELECT through membership. Revoke that membership"
        )
    };
    let assert_refused = |result: Result<_, SchemalaneError>, schema: &str| {
        let expected = refused(schema);
        assert!(
            matches!(&result, Err(SchemalaneError::Validation(message)) if *message == expected),
            "PostgreSQL {version}: expected {expected:?}, got {result:?}"
        );
    };

    owned.up(runner).await?;
    delegated.up(runner).await?;

    client
        .batch_execute(&format!("GRANT delegated_owner TO intruder{inherit_only}"))
        .await?;
    assert_refused(delegated.up(runner).await, "delegated");
    client
        .batch_execute("REVOKE delegated_owner FROM intruder; GRANT owner_group TO intruder")
        .await?;
    assert_refused(delegated.up(runner).await, "delegated");
    client
        .batch_execute("REVOKE owner_group FROM intruder")
        .await?;
    delegated.up(runner).await?;

    client
        .batch_execute("GRANT pg_write_all_data TO intruder")
        .await?;
    assert_refused(owned.up(runner).await, "owned");
    assert_refused(delegated.up(runner).await, "delegated");
    client
        .batch_execute("REVOKE pg_write_all_data FROM intruder")
        .await?;
    owned.up(runner).await?;

    client
        .batch_execute(&format!(
            "ALTER TABLE delegated.flyway_schema_history OWNER TO postgres;
             GRANT postgres TO intruder{inherit_only}"
        ))
        .await?;
    let superuser_member = delegated.up(runner).await;
    if version >= 160_000 {
        assert_refused(superuser_member, "delegated");
    } else {
        superuser_member?;
    }
    client
        .batch_execute("REVOKE postgres FROM intruder")
        .await?;
    delegated.up(runner).await?;
    Ok(())
}

fn run_case_on_both_versions(case: HistoryCase) -> TestResult {
    for version in ["18", "19"] {
        let node = postgres(version).start()?;
        let admin_url = connection_string(&node)?;
        let admin = create_pool(admin_url.parse()?)?;
        provision_roles(&admin)?;
        let mut runner_config: tokio_postgres::Config = admin_url.parse()?;
        runner_config.user("history_runner").password("runner");
        runner_config.options("-c search_path=pg_catalog");
        let runner = create_pool(runner_config)?;
        let temp = TempDir::new()?;
        fs::write(temp.path().join("V1__base.sql"), "SELECT 1;")?;
        for deferred in [false, true] {
            run_mode(&admin, &runner, temp.path(), case, deferred)?;
        }
    }
    Ok(())
}

fn provision_roles(admin: &Pool) -> TestResult {
    tokio::runtime::Runtime::new()?.block_on(async {
        admin
            .get()
            .await?
            .batch_execute(
                "CREATE ROLE history_runner LOGIN PASSWORD 'runner';
             CREATE ROLE hostile_history_owner NOLOGIN;
             CREATE ROLE settable_history_owner NOLOGIN;
             CREATE ROLE no_set_history_owner NOLOGIN;
             GRANT settable_history_owner TO history_runner WITH SET TRUE;
             GRANT no_set_history_owner TO history_runner WITH SET FALSE;",
            )
            .await?;
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

fn run_mode(
    admin: &Pool,
    runner: &Pool,
    migrations_dir: &Path,
    case: HistoryCase,
    deferred: bool,
) -> TestResult {
    let mode = if deferred { "deferred" } else { "plain" };
    let schema = format!("history_{}_{}", case.name(), mode);
    let migrator = migrator(migrations_dir, &schema);
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        admin
            .get()
            .await?
            .batch_execute(&format!(
                "CREATE SCHEMA {schema} AUTHORIZATION history_runner"
            ))
            .await?;
        run_up(&migrator, runner, deferred).await?;
        alter_history(admin, &schema, case).await?;
        if matches!(case, HistoryCase::SettableOwner) && !deferred {
            let report = migrator.up(runner).await?;
            assert!(report.applied.is_empty());
            assert_eq!(report.skipped, 1);
            let without_opt_in = SchemalaneMigrator::new(
                SchemalaneConfig::new()
                    .with_schema(&schema)
                    .with_migrations_dir(migrations_dir),
            );
            let error = run_up(&without_opt_in, runner, false)
                .await
                .expect_err("plain mode requires explicit delegated history ownership opt-in");
            let expected = format!(
                "\"{schema}\".\"flyway_schema_history\" is not a trusted migration history relation: delegated history ownership requires --allow-delegated-history-owner"
            );
            assert!(
                matches!(&error, SchemalaneError::Validation(message) if message == &expected),
                "expected exact validation error `{expected}`, got {error}"
            );
            return Ok(());
        }
        let result = run_up(&migrator, runner, deferred).await;
        if matches!(case, HistoryCase::SettableOwner) && deferred {
            let expected = format!(
                "\"{schema}\".\"flyway_schema_history\" is not a trusted migration history relation: owner \"settable_history_owner\" differs from the effective role. Deferred operations require the effective role to own the history table"
            );
            let error = result.expect_err("deferred mode requires effective history ownership");
            assert!(
                matches!(&error, SchemalaneError::Validation(message) if message == &expected),
                "expected exact validation error `{expected}`, got {error}"
            );
            return Ok(());
        }
        assert_case_result(result, case, &schema)?;
        Ok::<(), Box<dyn Error + 'static>>(())
    })?;
    Ok(())
}

async fn alter_history(admin: &Pool, schema: &str, case: HistoryCase) -> TestResult {
    let client = admin.get().await?;
    if let Some(owner) = case.owner() {
        client
            .batch_execute(&format!(
                "ALTER TABLE {schema}.flyway_schema_history OWNER TO {owner};
                 GRANT SELECT, INSERT ON {schema}.flyway_schema_history TO history_runner"
            ))
            .await?;
        grant_history_lock(client, schema).await?;
        return Ok(());
    }
    let sql = match case {
        HistoryCase::Trigger => format!(
            "CREATE OR REPLACE FUNCTION public.history_noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
             CREATE TRIGGER history_trust_trigger BEFORE INSERT ON {schema}.flyway_schema_history
             FOR EACH ROW EXECUTE FUNCTION public.history_noop()"
        ),
        HistoryCase::Rule => format!(
            "CREATE RULE history_trust_rule AS ON UPDATE TO {schema}.flyway_schema_history DO INSTEAD NOTHING"
        ),
        HistoryCase::RowSecurity => {
            format!("ALTER TABLE {schema}.flyway_schema_history ENABLE ROW LEVEL SECURITY")
        }
        _ => return Ok(()),
    };
    client.batch_execute(&sql).await?;
    grant_history_lock(client, schema).await?;
    Ok(())
}

async fn grant_history_lock(
    client: deadpool_postgres::Client,
    schema: &str,
) -> Result<(), tokio_postgres::Error> {
    let version: i32 = client
        .query_one("SHOW server_version_num", &[])
        .await?
        .get::<_, String>(0)
        .parse()
        .expect("PostgreSQL server_version_num is numeric");
    let privilege = if version >= 170_000 {
        "MAINTAIN"
    } else {
        "DELETE"
    };
    client
        .batch_execute(&format!(
            "GRANT {privilege} ON {schema}.flyway_schema_history TO history_runner"
        ))
        .await
}

async fn run_up(
    migrator: &SchemalaneMigrator,
    runner: &Pool,
    deferred: bool,
) -> Result<(), SchemalaneError> {
    if deferred {
        migrator
            .up_deferred(runner, &DeferPolicy::default())
            .await?;
    } else {
        migrator.up(runner).await?;
    }
    Ok(())
}

fn assert_case_result(
    result: Result<(), SchemalaneError>,
    case: HistoryCase,
    schema: &str,
) -> TestResult {
    if case.succeeds() {
        result?;
        return Ok(());
    }
    let error = result.expect_err("untrusted history relation must be rejected");
    let reason = match case {
        HistoryCase::HostileOwner => {
            "owner \"hostile_history_owner\" is not the effective role and cannot be assumed with SET ROLE. Transfer ownership or grant SET membership"
        }
        HistoryCase::NoSetOwner => {
            "owner \"no_set_history_owner\" is not the effective role and cannot be assumed with SET ROLE. Transfer ownership or grant SET membership"
        }
        HistoryCase::Trigger => "drop user trigger \"history_trust_trigger\"",
        HistoryCase::Rule => "drop user rule \"history_trust_rule\"",
        HistoryCase::RowSecurity => {
            "disable row-level security and remove FORCE ROW LEVEL SECURITY"
        }
        _ => unreachable!("successful cases returned an error"),
    };
    let expected = format!(
        "\"{schema}\".\"flyway_schema_history\" is not a trusted migration history relation: {reason}"
    );
    assert!(
        matches!(&error, SchemalaneError::Validation(message) if message == &expected),
        "expected exact validation error `{expected}`, got {error}"
    );
    Ok(())
}

fn migrator(migrations_dir: &Path, schema: &str) -> SchemalaneMigrator {
    SchemalaneMigrator::new(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_allow_delegated_history_owner(true)
            .with_migrations_dir(migrations_dir),
    )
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

fn create_pool(config: tokio_postgres::Config) -> Result<Pool, Box<dyn Error + 'static>> {
    let manager = deadpool_postgres::Manager::from_config(
        config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    Ok(Pool::builder(manager).max_size(2).build()?)
}
