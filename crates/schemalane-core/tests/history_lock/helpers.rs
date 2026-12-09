use std::error::Error;
use std::fs;
use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::time::Duration;

use deadpool_postgres::{ManagerConfig, Pool, RecyclingMethod};
use futures_util::future::{Either, select};
use schemalane_core::{SchemalaneConfig, SchemalaneError, SchemalaneMigrator};
use tempfile::TempDir;
use tokio_postgres::NoTls;

use crate::lock_probe::wait_for_lock;
use crate::support::postgres;

pub(crate) type TestResult = Result<(), Box<dyn Error + 'static>>;

pub(crate) const RUNNER_APP: &str = "hl_runner";
pub(crate) const SAFETY: Duration = Duration::from_secs(30);

pub(crate) fn history(schema: &str) -> String {
    format!("{schema}.flyway_schema_history")
}

pub(crate) fn url(
    node: &testcontainers::Container<testcontainers::GenericImage>,
) -> TestResultOf<String> {
    Ok(format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        node.get_host()?,
        node.get_host_port_ipv4(5432)?
    ))
}

pub(crate) type TestResultOf<T> = Result<T, Box<dyn Error + 'static>>;

fn pool(config: tokio_postgres::Config, size: usize) -> TestResultOf<Pool> {
    let manager = deadpool_postgres::Manager::from_config(
        config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    Ok(Pool::builder(manager).max_size(size).build()?)
}

pub(crate) struct Pools {
    pub(crate) admin: Pool,
    pub(crate) runner: Pool,
}

pub(crate) fn pools(url: &str) -> TestResultOf<Pools> {
    let mut admin: tokio_postgres::Config = url.parse()?;
    admin.application_name("hl_admin");
    let mut runner: tokio_postgres::Config = url.parse()?;
    runner
        .user("history_runner")
        .password("runner")
        .application_name(RUNNER_APP)
        .options("-c search_path=pg_catalog");
    Ok(Pools {
        admin: pool(admin, 6)?,
        runner: pool(runner, 2)?,
    })
}

pub(crate) async fn provision_roles(admin: &Pool) -> TestResult {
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
    Ok(())
}

pub(crate) fn migrations(pending: bool) -> TestResultOf<TempDir> {
    let dir = TempDir::new()?;
    fs::write(dir.path().join("V1__base.sql"), "SELECT 1;")?;
    if pending {
        fs::write(dir.path().join("V2__next.sql"), "SELECT 2;")?;
    }
    Ok(dir)
}

pub(crate) fn migrator(
    schema: &str,
    dir: &Path,
    delegated: bool,
    configure: impl FnOnce(SchemalaneConfig) -> SchemalaneConfig,
) -> SchemalaneMigrator {
    SchemalaneMigrator::new(configure(
        SchemalaneConfig::new()
            .with_schema(schema)
            .with_allow_delegated_history_owner(delegated)
            .with_migrations_dir(dir),
    ))
}

/// A schema owned by the runner whose history holds `V1` only.
pub(crate) async fn runner_schema(pools: &Pools, schema: &str) -> TestResult {
    pools
        .admin
        .get()
        .await?
        .batch_execute(&format!(
            "CREATE SCHEMA {schema} AUTHORIZATION history_runner"
        ))
        .await?;
    let only_v1 = migrations(false)?;
    migrator(schema, only_v1.path(), false, |c| c)
        .up(&pools.runner)
        .await?;
    Ok(())
}

/// A session that keeps `mode` on the history relation until it is released.
pub(crate) struct Holder {
    client: deadpool_postgres::Client,
    pub(crate) pid: i32,
}

impl Holder {
    pub(crate) async fn lock(
        admin: &Pool,
        schema: &str,
        mode: &str,
        catalog_mode: &str,
    ) -> TestResultOf<Self> {
        let client = admin.get().await?;
        let pid: i32 = client
            .query_one("SELECT pg_catalog.pg_backend_pid()", &[])
            .await?
            .get(0);
        client
            .batch_execute(&format!(
                "BEGIN; LOCK TABLE ONLY {} IN {mode} MODE",
                history(schema)
            ))
            .await?;
        wait_for_lock(admin, &history(schema), catalog_mode, true).await?;
        Ok(Self { client, pid })
    }

    pub(crate) async fn release(self) -> TestResult {
        self.client.batch_execute("ROLLBACK").await?;
        Ok(())
    }
}

/// The mode the runner is waiting for on the history relation, if it waits.
async fn runner_wait(admin: &Pool, schema: &str) -> TestResultOf<Option<String>> {
    let row = admin
        .get()
        .await?
        .query_opt(
            "SELECT l.mode || ' (' || a.query || ')' FROM pg_catalog.pg_locks l
             JOIN pg_catalog.pg_stat_activity a ON a.pid OPERATOR(pg_catalog.=) l.pid
             WHERE a.application_name OPERATOR(pg_catalog.=) $1
               AND l.relation OPERATOR(pg_catalog.=) pg_catalog.to_regclass($2)
               AND NOT l.granted",
            &[&RUNNER_APP, &history(schema)],
        )
        .await?;
    Ok(row.map(|row| row.get(0)))
}

/// Runs `call` and fails at once, naming the mode, when the runner starts waiting for a
/// history lock. A call that finishes first is returned whole.
pub(crate) async fn guarded<T>(
    pools: &Pools,
    schema: &str,
    what: &str,
    call: impl Future<Output = T>,
) -> TestResultOf<T> {
    let watcher = async {
        loop {
            if let Ok(Some(mode)) = runner_wait(&pools.admin, schema).await {
                return mode;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let call = pin!(call);
    let watcher = pin!(watcher);
    match tokio::time::timeout(SAFETY, select(call, watcher)).await {
        Ok(Either::Left((value, _))) => Ok(value),
        Ok(Either::Right((mode, _))) => {
            Err(format!("{what} waits for {mode} on the history relation").into())
        }
        Err(_) => Err(format!("{what} neither finished nor waited for a lock").into()),
    }
}

pub(crate) fn ok<T>(what: &str, result: Result<T, SchemalaneError>) -> T {
    match result {
        Ok(value) => value,
        Err(error) => panic!("{what} failed: {error} ({error:?})"),
    }
}

pub(crate) fn with_node<F, Fut>(version: &str, body: F) -> TestResult
where
    F: FnOnce(Pools) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let node = postgres(version).start()?;
    let pools = pools(&url(&node)?)?;
    tokio::runtime::Runtime::new()?.block_on(async {
        provision_roles(&pools.admin).await?;
        body(pools).await
    })
}

pub(crate) async fn lock_privilege(admin: &Pool) -> TestResultOf<&'static str> {
    let version: String = admin
        .get()
        .await?
        .query_one("SHOW server_version_num", &[])
        .await?
        .get(0);
    Ok(if version.parse::<i32>()? >= 170_000 {
        "MAINTAIN"
    } else {
        "DELETE"
    })
}

pub(crate) async fn relation_exists(admin: &Pool, relation: &str) -> TestResultOf<bool> {
    Ok(admin
        .get()
        .await?
        .query_one(
            "SELECT pg_catalog.to_regclass($1) IS NOT NULL",
            &[&relation],
        )
        .await?
        .get(0))
}

/// A pending non-transactional V2 whose only effect is the index `hl_marker`.
pub(crate) async fn non_transactional_pending(
    pools: &Pools,
    schema: &str,
) -> TestResultOf<TempDir> {
    pools
        .runner
        .get()
        .await?
        .batch_execute(&format!("CREATE TABLE {schema}.a (id int)"))
        .await?;
    let dir = migrations(false)?;
    fs::write(
        dir.path().join("V2__marker.sql"),
        format!("CREATE INDEX CONCURRENTLY hl_marker ON {schema}.a (id);"),
    )?;
    Ok(dir)
}

pub(crate) async fn drop_success_index(admin: &Pool, schema: &str) -> TestResult {
    admin
        .get()
        .await?
        .batch_execute(&format!("DROP INDEX {schema}.flyway_schema_history_s_idx"))
        .await?;
    Ok(())
}

macro_rules! on_postgres {
    ($name:ident, $body:path) => {
        mod $name {
            use super::*;

            #[test]
            #[ignore = "requires Docker daemon"]
            fn postgres_18() -> TestResult {
                $body("18")
            }

            #[test]
            #[ignore = "requires Docker daemon"]
            fn postgres_19() -> TestResult {
                $body("19")
            }
        }
    };
}
pub(crate) use on_postgres;

macro_rules! on_postgres_case {
    ($name:ident, $body:path, $case:literal) => {
        mod $name {
            use super::*;

            #[test]
            #[ignore = "requires Docker daemon"]
            fn postgres_18() -> TestResult {
                $body("18", $case)
            }

            #[test]
            #[ignore = "requires Docker daemon"]
            fn postgres_19() -> TestResult {
                $body("19", $case)
            }
        }
    };
}
pub(crate) use on_postgres_case;

pub(crate) fn untrusted_owner_reason(owner: &str) -> String {
    format!(
        "owner \"{owner}\" is not the effective role and cannot be assumed with SET ROLE. Transfer ownership or grant SET membership"
    )
}

pub(crate) fn owner_refusal(schema: &str, reason: &str) -> String {
    format!(
        "\"{schema}\".\"flyway_schema_history\" is not a trusted migration history relation: {reason}"
    )
}
