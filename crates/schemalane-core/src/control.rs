use std::error::Error as StdError;
use std::future::Future;
use std::pin::{Pin, pin};
use std::time::Duration;

use deadpool_postgres::{Object, Pool};
use futures_util::future::{Either, select};
use tokio::sync::Mutex;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Transaction};

use crate::{CancelFailed, MigrationInfo, MigrationObserver, SchemalaneError};

/// How often a fired token repeats its cancel request while a migration statement runs.
const CANCEL_RESEND_INTERVAL: Duration = Duration::from_millis(250);

/// Error type a [`MigrationHooks`] implementation returns to refuse a migration.
pub type HookError = Box<dyn std::error::Error + Send + Sync>;

/// Signal that asks the run of
/// [`up_with_hooks`](crate::SchemalaneMigrator::up_with_hooks) to stop.
///
/// Clones share one state: cancelling any clone cancels them all, and a cancelled token
/// stays cancelled.
#[derive(Debug, Clone, Default)]
pub struct CancelToken(tokio_util::sync::CancellationToken);

impl CancelToken {
    /// Creates a token that has not fired.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Fires the token. Firing it again does nothing.
    pub fn cancel(&self) {
        self.0.cancel();
    }

    /// Returns true once any clone has fired.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }

    /// Completes when any clone fires, immediately when one already has.
    pub async fn cancelled(&self) {
        self.0.cancelled().await;
    }
}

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
///
/// The methods return `impl Future`, so the trait cannot be used as `&dyn MigrationHooks`;
/// pass a concrete type.
pub trait MigrationHooks: Send + Sync {
    /// Runs on the migration session before the migration's `BEGIN` and before its
    /// started event. The connection is idle: no migration statement of this file has run.
    ///
    /// A hook that waits should also watch its own clone of the run's [`CancelToken`]:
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
    ///
    /// A cancel that interrupts a statement of this hook surfaces as
    /// [`SchemalaneError::Cancelled`], not as a refusal.
    fn before_commit(
        &self,
        _migration: &MigrationInfo,
        _transaction: &Transaction<'_>,
    ) -> impl Future<Output = Result<(), HookError>> + Send {
        async { Ok(()) }
    }

    /// Returns true when [`MigrationHooks::before_commit`] is a safety check the run must
    /// not skip. The run then examines every pending migration before it applies any,
    /// and refuses the whole run with a validation error when one has no single commit
    /// point for the hook to guard (a non-transactional SQL file, a Rust migration, or a
    /// file with its own `COMMIT`), instead of running it unguarded. A refused run has
    /// run no hook and emitted no migration event.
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
    pub(crate) cancel: &'a CancelToken,
    pub(crate) backend: BackendInfo,
    /// Pool connection reserved for the whole run, so a cancel never waits for a pool slot.
    canceller: Option<Object>,
    /// True while a migration statement (or the commit hook) is in flight on the session.
    /// The canceller holds the lock for the whole of one request, so clearing the flag
    /// waits out a request that was sent while the flag was set.
    in_flight: Mutex<bool>,
}

/// Reserves the connection that sends the cancel request of one `up_with_hooks` run.
///
/// The migration session keeps its own pool slot for the run, so a pool that can never
/// hold a second connection is refused instead of failing to cancel later.
pub(crate) async fn reserve_canceller(pool: &Pool) -> Result<Object, SchemalaneError> {
    if pool.status().max_size < 2 {
        return Err(SchemalaneError::Validation(
            "up_with_hooks needs a pool of at least two connections: the migration session keeps one and the cancel request uses the other"
                .to_owned(),
        ));
    }
    Ok(pool.get().await?)
}

impl<'a, H: MigrationHooks> RunControl<'a, H> {
    pub(crate) async fn new(
        session: &Client,
        hooks: &'a H,
        cancel: &'a CancelToken,
        canceller: Option<Object>,
    ) -> Result<Self, SchemalaneError> {
        let pid = session
            .query_one("SELECT pg_catalog.pg_backend_pid()", &[])
            .await?
            .get(0);
        Ok(Self {
            hooks,
            cancel,
            backend: BackendInfo { pid },
            canceller,
            in_flight: Mutex::new(false),
        })
    }

    /// Runs `statement`, a migration statement or the commit hook, as the only work a cancel
    /// request may interrupt. The flag is set before the statement is sent and cleared after
    /// it returns, and the clear waits for a request in progress, so no request is sent for a
    /// bookkeeping query that follows (history rows, rollback probes, the next `BEGIN`).
    pub(crate) async fn interruptible<T>(&self, statement: impl Future<Output = T>) -> T {
        *self.in_flight.lock().await = true;
        let out = statement.await;
        *self.in_flight.lock().await = false;
        out
    }

    /// True when this run can send cancel requests, which only `up_with_hooks` can.
    pub(crate) fn can_cancel(&self) -> bool {
        self.canceller.is_some()
    }

    /// True when the run's own token fired and `error` is what it produces, so the work
    /// stopped because of the cancel and the caller knows the outcome without asking the
    /// server.
    pub(crate) fn stopped_by_cancel(&self, error: &SchemalaneError) -> bool {
        self.cancel.is_cancelled() && is_cancel_error(error)
    }

    /// Fails with [`SchemalaneError::Cancelled`] once the token has fired. Called before
    /// every statement, so a cancel that reached an idle session cannot be lost.
    /// `applied` is filled in by the run loop, which owns the count.
    pub(crate) fn ensure_not_cancelled(&self) -> Result<(), SchemalaneError> {
        if self.cancel.is_cancelled() {
            Err(SchemalaneError::Cancelled { applied: 0 })
        } else {
            Ok(())
        }
    }

    /// Drives `work` to its end. When the token fires first, asks the server to cancel the
    /// statement the migration session is running and keeps driving `work`: it fails with
    /// `query_canceled` and rolls back on its own path.
    ///
    /// A request is sent only while a migration statement is in flight (see
    /// [`RunControl::interruptible`]); between statements nothing is sent, and the check
    /// before each statement stops the run. The request repeats every 250 ms because the
    /// server drops one that reaches the session before the statement does. Every request
    /// is awaited to its end, and the end of a statement waits for it, so none can land on a
    /// bookkeeping query the run sends afterwards. When a request cannot be sent, the
    /// observer gets one [`CancelFailed`] event and the run goes on; the token still stops
    /// it at the next statement.
    /// The caller boxes `work` so that this future holds a pointer, not a second copy.
    pub(crate) async fn until_cancelled<F, O>(
        &self,
        observer: &O,
        migration: &MigrationInfo,
        mut work: Pin<Box<F>>,
    ) -> F::Output
    where
        F: Future,
        O: MigrationObserver + ?Sized,
    {
        if let Either::Left((done, _)) = select(work.as_mut(), pin!(self.cancel.cancelled())).await
        {
            return done;
        }
        let mut reported = false;
        loop {
            let mut request = pin!(self.send_cancel());
            let sent = match select(work.as_mut(), request.as_mut()).await {
                Either::Left((done, request)) => {
                    self.report_cancel_failure(observer, migration, &mut reported, request.await);
                    return done;
                }
                Either::Right((sent, _)) => sent,
            };
            self.report_cancel_failure(observer, migration, &mut reported, sent);
            if let Either::Left((done, _)) = select(
                work.as_mut(),
                pin!(tokio::time::sleep(CANCEL_RESEND_INTERVAL)),
            )
            .await
            {
                return done;
            }
        }
    }

    fn report_cancel_failure<O: MigrationObserver + ?Sized>(
        &self,
        observer: &O,
        migration: &MigrationInfo,
        reported: &mut bool,
        sent: Result<(), String>,
    ) {
        if let Err(error) = sent
            && !*reported
        {
            *reported = true;
            observer.on_cancel_failed(&CancelFailed {
                migration: migration.clone(),
                backend_pid: self.backend.pid,
                error,
            });
        }
    }

    async fn send_cancel(&self) -> Result<(), String> {
        let in_flight = self.in_flight.lock().await;
        if !*in_flight {
            return Ok(());
        }
        let Some(canceller) = &self.canceller else {
            return Err("the run holds no cancel connection".to_owned());
        };
        match canceller
            .query_one(
                "SELECT pg_catalog.pg_cancel_backend($1)",
                &[&self.backend.pid],
            )
            .await
        {
            Ok(row) if row.get::<_, bool>(0) => Ok(()),
            Ok(_) => Err(format!("backend {} no longer exists", self.backend.pid)),
            Err(error) => Err(error.to_string()),
        }
    }
}

/// Drives `work` to its end unless `cancel` fires first, which fails the run with
/// [`SchemalaneError::Cancelled`]. For work that holds no migration session yet.
pub(crate) async fn unless_cancelled<T>(
    cancel: &CancelToken,
    work: impl Future<Output = Result<T, SchemalaneError>>,
) -> Result<T, SchemalaneError> {
    match select(Box::pin(work), pin!(cancel.cancelled())).await {
        Either::Left((done, _)) => done,
        Either::Right(((), _)) => Err(SchemalaneError::Cancelled { applied: 0 }),
    }
}

/// True when `error` is what a fired token produces: the cancelled marker itself or a
/// `query_canceled` failure, including one a hook returned from its own statement.
pub(crate) fn is_cancel_error(error: &SchemalaneError) -> bool {
    match error {
        SchemalaneError::Cancelled { .. } => true,
        SchemalaneError::Db(source) | SchemalaneError::MigrationExecution { source, .. } => {
            source.code() == Some(&SqlState::QUERY_CANCELED)
        }
        SchemalaneError::HookRefused { source, .. } => chain_is_query_canceled(source.as_ref()),
        _ => false,
    }
}

fn chain_is_query_canceled(mut error: &(dyn StdError + 'static)) -> bool {
    loop {
        if let Some(pg) = error.downcast_ref::<tokio_postgres::Error>()
            && pg.code() == Some(&SqlState::QUERY_CANCELED)
        {
            return true;
        }
        match error.source() {
            Some(next) => error = next,
            None => return false,
        }
    }
}
