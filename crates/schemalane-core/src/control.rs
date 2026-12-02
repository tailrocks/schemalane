use std::future::Future;
use std::pin::{Pin, pin};

use deadpool_postgres::Pool;
use futures_util::future::{Either, select};
use tokio_postgres::{Client, Transaction};
use tokio_util::sync::CancellationToken;

use crate::{MigrationInfo, SchemalaneError};

const CANCEL_CONNECTION_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Error type a [`MigrationHooks`] implementation returns to refuse a migration.
pub type HookError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
/// The `PostgreSQL` session that runs the migrations of one `up` call.
pub struct BackendInfo {
    /// Server process id of the migration session, as `pg_backend_pid()` reports it.
    pub pid: i32,
}

/// Caller checks that run on the migration session around each pending migration.
///
/// Every method defaults to accepting. Returning an error refuses the migration:
/// `up_with_hooks` stops with [`SchemalaneError::HookRefused`] and records nothing for it.
pub trait MigrationHooks: Send + Sync {
    /// Runs on the migration session before the migration's `BEGIN` and before its
    /// started event. The connection is idle: no migration statement of this file has run.
    ///
    /// A hook that waits should also watch its own clone of the run's [`CancellationToken`]:
    /// the run does not interrupt it, and checks the token again when it returns.
    fn before_migration(
        &self,
        _migration: &MigrationInfo,
        _backend: &BackendInfo,
        _client: &Client,
    ) -> impl Future<Output = Result<(), HookError>> + Send {
        async { Ok(()) }
    }

    /// Runs inside the migration's transaction after all its statements and its history
    /// row, immediately before `COMMIT`. An error rolls the whole migration back, including
    /// its history row. Locks the hook takes stay held until the commit, so a proof read
    /// here cannot change before the migration becomes visible.
    ///
    /// Only a transactional SQL migration that does not end its own transaction has such a
    /// point. See [`MigrationHooks::guards_commit`].
    fn before_commit(
        &self,
        _migration: &MigrationInfo,
        _transaction: &Transaction<'_>,
    ) -> impl Future<Output = Result<(), HookError>> + Send {
        async { Ok(()) }
    }

    /// Returns true when [`MigrationHooks::before_commit`] is a safety check the run must
    /// not skip. A migration with no single commit point for the hook to guard (a
    /// non-transactional SQL file, a Rust migration, or a file with its own `COMMIT`) is
    /// then refused with a validation error before it starts, instead of running unguarded.
    fn guards_commit(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, Default)]
/// Hooks that accept every migration.
pub struct NoopMigrationHooks;
impl MigrationHooks for NoopMigrationHooks {}

/// Hooks, cancellation and session identity of one run, shared by the execution path.
pub(crate) struct RunControl<'a, H> {
    pub(crate) hooks: &'a H,
    pub(crate) cancel: &'a CancellationToken,
    pub(crate) backend: BackendInfo,
    pool: &'a Pool,
}

impl<'a, H: MigrationHooks> RunControl<'a, H> {
    pub(crate) async fn new(
        pool: &'a Pool,
        session: &Client,
        hooks: &'a H,
        cancel: &'a CancellationToken,
    ) -> Result<Self, SchemalaneError> {
        let pid = session
            .query_one("SELECT pg_catalog.pg_backend_pid()", &[])
            .await?
            .get(0);
        Ok(Self {
            hooks,
            cancel,
            backend: BackendInfo { pid },
            pool,
        })
    }

    pub(crate) fn refuse_unguarded_commit(&self, script: &str) -> Result<(), SchemalaneError> {
        if self.hooks.guards_commit() {
            return Err(SchemalaneError::Validation(format!(
                "migration {script} has no single transaction commit for the commit hook to guard"
            )));
        }
        Ok(())
    }

    /// Drives `work` to its end. When the token fires first, asks the server to cancel the
    /// statement the migration session is running and keeps driving `work`: it fails with
    /// `query_canceled` and rolls back on its own path. Best effort: a cancel that arrives
    /// while the session is idle does nothing, and the run checks the token again before it
    /// starts the next migration.
    /// The caller boxes `work` so that this future holds a pointer, not a second copy.
    pub(crate) async fn until_cancelled<F: Future>(&self, mut work: Pin<Box<F>>) -> F::Output {
        match select(work.as_mut(), pin!(self.cancel.cancelled())).await {
            Either::Left((done, _)) => done,
            Either::Right(((), pending)) => {
                self.cancel_running_statement().await;
                pending.await
            }
        }
    }

    async fn cancel_running_statement(&self) {
        // The migration session keeps its pool slot for the whole run, so a pool of one
        // connection has nothing left for the cancel; stop waiting instead of hanging.
        if let Ok(Ok(other)) = tokio::time::timeout(CANCEL_CONNECTION_WAIT, self.pool.get()).await {
            let _ = other
                .execute(
                    "SELECT pg_catalog.pg_cancel_backend($1)",
                    &[&self.backend.pid],
                )
                .await;
        }
    }
}

pub(crate) fn is_query_canceled(error: &SchemalaneError) -> bool {
    let (SchemalaneError::Db(source) | SchemalaneError::MigrationExecution { source, .. }) = error
    else {
        return false;
    };
    source.code() == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED)
}
