use crc32fast::Hasher;
use deadpool_postgres::{Object, Pool};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::Instant;
use tokio_postgres::Client;

use crate::discovery::{DiscoveredMigration, MigrationSource};

const ADVISORY_LOCK_NAMESPACE: i64 = 7_333_654_209_921_337;

/// How long a run that holds the migration session waits for its cancel connection before
/// it gives the session back and starts over.
const CANCELLER_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

/// Holds the pool permit while ensuring a stateful connection is closed on drop.
pub(crate) struct OwnedSession(Option<deadpool_postgres::Object>);

impl OwnedSession {
    pub(crate) fn new(object: deadpool_postgres::Object) -> Self {
        Self(Some(object))
    }
}

impl std::ops::Deref for OwnedSession {
    type Target = Client;
    fn deref(&self) -> &Client {
        self.0.as_ref().expect("session is present")
    }
}

impl std::ops::DerefMut for OwnedSession {
    fn deref_mut(&mut self) -> &mut Client {
        self.0.as_mut().expect("session is present")
    }
}

impl Drop for OwnedSession {
    fn drop(&mut self) {
        if let Some(object) = self.0.take() {
            drop(deadpool_postgres::Object::take(object));
        }
    }
}

/// Derives the stable, database-local advisory lock key for a migration target.
pub fn derive_advisory_lock_id(schema: &str, history_table: &str) -> i64 {
    let mut hasher = Hasher::new();
    hasher.update(schema.as_bytes());
    hasher.update(&[0]);
    hasher.update(history_table.as_bytes());
    let low = i64::from(hasher.finalize());
    (ADVISORY_LOCK_NAMESPACE & !0xFFFF_FFFFi64) | low
}

use crate::control::{
    MigrationHooks, NoopMigrationHooks, RunControl, ensure_pool_fits_canceller, is_cancel_error,
    unless_cancelled,
};
use crate::deferred::{DeferPolicy, Deferral, DeferredEntry, DeferredStatus};
use crate::execute::{
    Applied, ExecutionFailure, execute_rust_migration, execute_sql_migration,
    has_single_commit_point, millis_i32,
};
use crate::history::latest_history_by_script;
use crate::history::{CatalogObject, create_object, intended_present};
use crate::history::{HistoryRepository, HistoryRow, HistoryWrite, LockWatch};
use crate::ident::quote_ident;
use crate::report::{
    baseline_version, build_status_report, future_scripts, highest_applied_version,
    is_history_marker, is_out_of_order, row_is_future, version_is_covered_by_baseline,
};
use crate::sql_analysis::{SqlTransactionMode, parse_sql_migration, resolve_sql_transaction_mode};
use crate::{CancelToken, SchemalaneConfig, SchemalaneError};

use crate::{
    AppliedMigration, MigrationFailed, MigrationFinished, MigrationObserver, MigrationStarted,
    NoopMigrationObserver, PlannedMigration, PlannedTransactionMode, RemovedFailedMigration,
    RepairReport, RunReport, StatusReport, UpPlan,
};

#[cfg(test)]
use crate::checksum::calculate_checksum;

#[cfg(test)]
use crate::discovery::MigrationType;

#[cfg(test)]
use crate::filename::parse_sql_filename;

#[cfg(test)]
use crate::init_migration_project;

fn normalize_script_key(script: String) -> String {
    Path::new(&script)
        .file_name()
        .and_then(|name| name.to_str())
        .map(ToOwned::to_owned)
        .unwrap_or(script)
}

use crate::RustMigrationExecutor;

/// Discovers, validates, and executes migrations for one configured target.
pub struct SchemalaneMigrator {
    pub(crate) config: SchemalaneConfig,
    pub(crate) rust_migrations: HashMap<String, RustMigrationExecutor>,
}

impl SchemalaneMigrator {
    /// Creates a migrator with no registered Rust migration executors.
    pub fn new(config: SchemalaneConfig) -> Self {
        Self {
            config,
            rust_migrations: HashMap::new(),
        }
    }

    /// Returns this migrator's immutable configuration.
    pub const fn config(&self) -> &SchemalaneConfig {
        &self.config
    }

    /// Registers the executable body for a discovered Rust migration script.
    pub fn register_rust_migration<S>(&mut self, script: S, migration: RustMigrationExecutor)
    where
        S: Into<String>,
    {
        self.rust_migrations
            .insert(normalize_script_key(script.into()), migration);
    }

    /// Transactional SQL migrations commit their history row atomically with the migration.
    /// A rolled-back transactional migration, including a lock timeout, leaves no failed
    /// history row, and the next call retries it. Non-transactional SQL and Rust migrations
    /// record a failed history row after execution and therefore have at-least-once semantics;
    /// make those migrations idempotent. A pool size of one is sufficient because one detached
    /// connection owns the complete migration session.
    pub async fn up(&self, pool: &Pool) -> Result<RunReport, SchemalaneError> {
        self.up_with_observer(pool, &NoopMigrationObserver).await
    }

    /// Applies pending migrations while reporting lifecycle events.
    ///
    /// Transactional SQL and its history row commit atomically. A rollback leaves no
    /// failed history row. Non-transactional SQL and Rust migrations have at-least-once
    /// semantics and should be idempotent.
    pub async fn up_with_observer<O>(
        &self,
        pool: &Pool,
        observer: &O,
    ) -> Result<RunReport, SchemalaneError>
    where
        O: MigrationObserver + ?Sized,
    {
        self.run_up(
            pool,
            observer,
            None,
            &NoopMigrationHooks,
            &CancelToken::new(),
            false,
        )
        .await
    }

    /// Applies pending migrations with caller hooks and a [`CancelToken`].
    ///
    /// `hooks` run on the migration session around each pending migration; see
    /// [`MigrationHooks`]. A hook error stops the run with [`SchemalaneError::HookRefused`]
    /// and leaves nothing of that migration behind: a transactional migration, its history
    /// row and the work of `before_commit` commit together or not at all.
    ///
    /// `cancel` is checked while waiting for the advisory lock and for every history-table
    /// lock taken before a migration can commit (the wait runs as 200 ms `lock_timeout`
    /// slices, so a blocked lock ends within about that time and the transaction rolls back
    /// without a history row; a history write that follows committed work does not give
    /// up), before each pending migration, before every statement of a SQL migration, and before the commit. A run
    /// that has fired the token never applies another statement, so the cancel cannot be
    /// lost between statements. While a statement runs, the token also asks the server to
    /// cancel it with `pg_cancel_backend` and repeats the request until the statement
    /// ends; nothing is sent while the run does its own bookkeeping, so a cancelled
    /// transactional file leaves no history row. The request is sent on a second pool
    /// connection that the run reserves for its
    /// whole length once it holds the migration session (it gives the session back and starts
    /// over rather than wait while holding only one of the two), so a pool that cannot hold
    /// two connections is refused with [`SchemalaneError::Validation`]. The role needs to
    /// be the session's own or a member of `pg_signal_backend`; when a request cannot be
    /// sent the observer receives [`CancelFailed`](crate::CancelFailed) and the token
    /// still stops the run before its next statement. A transactional migration rolls back
    /// and the run returns [`SchemalaneError::Cancelled`], also when the cancel interrupts a
    /// statement of a hook. A non-transactional migration cancelled midway records a failed
    /// history row, like any other non-transactional failure. `Ok` means every pending
    /// migration committed, even if the token fired during the last commit.
    ///
    /// Cancelling a non-transactional `CREATE INDEX CONCURRENTLY` leaves an invalid index
    /// next to the failed history row. Find it with
    /// `SELECT indexrelid::regclass FROM pg_index WHERE NOT indisvalid`, drop it with
    /// `DROP INDEX CONCURRENTLY`, then run `repair` to clear the failed row before the next
    /// `up`.
    ///
    /// Every migration event carries the backend pid of the migration session, which the
    /// hooks receive as well, so a caller can watch that session from outside.
    pub async fn up_with_hooks<O, H>(
        &self,
        pool: &Pool,
        observer: &O,
        hooks: &H,
        cancel: &CancelToken,
    ) -> Result<RunReport, SchemalaneError>
    where
        O: MigrationObserver + ?Sized,
        H: MigrationHooks,
    {
        self.run_up(pool, observer, None, hooks, cancel, true).await
    }

    /// Shared body of `up` and `up_deferred`; `defer` selects the deferred path.
    pub(crate) async fn run_up<O, H>(
        &self,
        pool: &Pool,
        observer: &O,
        defer: Option<&DeferPolicy>,
        hooks: &H,
        cancel: &CancelToken,
        with_canceller: bool,
    ) -> Result<RunReport, SchemalaneError>
    where
        O: MigrationObserver + ?Sized,
        H: MigrationHooks,
    {
        let migrations = self.discover_migrations()?;
        self.ensure_rust_executors_registered(&migrations)?;
        let (mut session, lock_id, canceller) = self
            .acquire_run_connections(pool, cancel, with_canceller)
            .await?;
        let result = async {
            let client: &mut Client = &mut session;
            let run = RunControl::new(client, hooks, cancel, canceller).await?;
            crate::sql_analysis::ensure_lexical_settings(client).await?;
            // Only `up_with_hooks` reserves a canceller; every other entry point carries a
            // token nobody can fire, so its history lock waits need no slicing.
            let history_repository = self
                .history_repository()
                .with_lock_watch(LockWatch {
                    cancel: run.can_cancel().then(|| cancel.clone()),
                    timeout: self.config.lock_wait_timeout,
                })
                .for_deferred(defer.is_some());
            let deferred_repository = self.deferred_repository();
            self.ensure_target_schema(client).await?;
            self.set_search_path(client, &history_repository).await?;
            if defer.is_some() {
                deferred_repository.validate_namespace(client).await?;
            }
            history_repository.ensure_table(client).await?;
            let installed_by = self.resolve_installed_by(client).await?;
            let history = history_repository.load(client).await?;
            Self::ensure_no_blocking_history(&migrations, &history)?;
            let mut deferral = if let Some(policy) = defer {
                deferred_repository.ensure_table(client).await?;
                let entries = deferred_repository.load(client).await?;
                let latest = latest_history_by_script(&history);
                if entries.iter().any(|entry| entry.status == DeferredStatus::Applied && entry.flushed && !latest.contains_key(entry.script.as_str())) {
                    return Err(SchemalaneError::Validation("cannot safely replay an interrupted migration after it flushed deferred work; inspect and repair its database state".to_owned()));
                }
                let mut pending: Vec<_> = entries
                    .into_iter()
                    .filter(|entry| entry.status == DeferredStatus::Pending)
                    .collect();
                Self::ensure_pending_origins(&pending, &migrations, &history, true)?;
                let held_scripts: HashSet<String> = pending
                    .iter()
                    .filter(|entry| !latest.contains_key(entry.script.as_str()))
                    .map(|entry| entry.script.clone())
                    .collect();
                let held_entries: Vec<_> = pending
                    .iter()
                    .filter(|entry| held_scripts.contains(&entry.script))
                    .cloned()
                    .collect();
                pending.retain(|entry| !held_scripts.contains(&entry.script));
                Some(Deferral {
                    policy: *policy,
                    repository: &deferred_repository,
                    installed_by: &installed_by,
                    recording_role: client.query_one("SELECT current_user", &[]).await?.get(0),
                    pending,
                    checksum: None,
                    held_scripts,
                    held_entries,
                    awaiting: None,
                })
            } else {
                self.ensure_no_pending_deferred(client).await?;
                None
            };
            observer.on_run_planned(&build_status_report(
                &self.config.schema,
                &self.config.history_table,
                &migrations,
                &history,
            ));
            let latest = latest_history_by_script(&history);
            let applied_success: HashSet<String> = latest
                .values()
                .filter(|row| row.success)
                .map(|row| row.script.clone())
                .collect();
            let baseline = baseline_version(&history);
            let apply_set: Vec<DiscoveredMigration> = migrations
                .iter()
                .filter(|migration| {
                    applied_success.contains(&migration.script)
                        || !version_is_covered_by_baseline(&migration.version, baseline.as_ref())
                })
                .cloned()
                .collect();
            let mut next_rank = history
                .iter()
                .map(|row| row.installed_rank)
                .max()
                .unwrap_or(0)
                + 1;

            let mut report = self
                .apply_all(
                    client,
                    &apply_set,
                    &applied_success,
                    &installed_by,
                    &mut next_rank,
                    &history_repository,
                    observer,
                    &run,
                    ApplyOptions { skip_applied: true },
                    deferral.as_mut(),
                )
                .await?;
            report.future = future_scripts(&migrations, &history);
            Ok(report)
        }
        .await;
        Self::finish_locked_session(&session, lock_id, result).await
    }

    /// Compares discovered migrations with schema history without changing either.
    pub async fn status(&self, pool: &Pool) -> Result<StatusReport, SchemalaneError> {
        let mut client = pool.get().await?;
        let migrations = self.discover_migrations()?;
        let history = self.history_repository().load(&mut client).await?;

        Ok(build_status_report(
            &self.config.schema,
            &self.config.history_table,
            &migrations,
            &history,
        ))
    }

    /// Validates local migrations against schema history without changing the database.
    ///
    /// Failed history returns exit condition 4. A missing older migration or a
    /// checksum mismatch returns exit condition 3. A local version below the
    /// highest successfully applied version is ignored and validation fails.
    /// A successful versioned migration newer than every local version is future.
    /// It is allowed only when no local migration is pending; otherwise validation
    /// fails. `BASELINE`, `SCHEMA`, and `DELETED` rows are never future. Versions
    /// at or below a baseline are not pending.
    pub async fn validate(&self, pool: &Pool) -> Result<StatusReport, SchemalaneError> {
        let migrations = self.discover_migrations()?;
        let mut client = pool.get().await?;
        let history = self.history_repository().load(&mut client).await?;
        Self::ensure_no_blocking_history(&migrations, &history)?;
        Ok(build_status_report(
            &self.config.schema,
            &self.config.history_table,
            &migrations,
            &history,
        ))
    }

    /// Builds a read-only ordered plan for pending migrations.
    ///
    /// The method performs the same discovery, executor-registration, history,
    /// drift, failed-history, deferred-object, SQL parsing, and transaction-mode gates as `up`.
    /// It does not acquire the advisory lock and can become stale if another
    /// process migrates concurrently.
    pub async fn plan_up(&self, pool: &Pool) -> Result<UpPlan, SchemalaneError> {
        let migrations = self.discover_migrations()?;
        self.ensure_rust_executors_registered(&migrations)?;
        let mut client = pool.get().await?;
        crate::sql_analysis::ensure_lexical_settings(&**client).await?;
        let repository = self.history_repository();
        let history = repository.load(&mut client).await?;
        Self::ensure_no_blocking_history(&migrations, &history)?;
        self.ensure_no_pending_deferred(&client).await?;
        let latest = latest_history_by_script(&history);
        let baseline = baseline_version(&history);
        let mut planned = Vec::new();
        for migration in &migrations {
            if latest
                .get(migration.script.as_str())
                .is_some_and(|row| row.success)
                || version_is_covered_by_baseline(&migration.version, baseline.as_ref())
            {
                continue;
            }
            let (transaction_mode, statements) = match &migration.source {
                MigrationSource::SqlFile { content, .. } => {
                    let statements = parse_sql_migration(content)?;
                    let mode = resolve_sql_transaction_mode(&statements, &migration.script)?;
                    let mode = match mode {
                        SqlTransactionMode::Transactional => PlannedTransactionMode::Transactional,
                        SqlTransactionMode::NonTransactional => {
                            PlannedTransactionMode::NonTransactional
                        }
                    };
                    (
                        mode,
                        statements
                            .into_iter()
                            .map(|statement| statement.sql)
                            .collect(),
                    )
                }
                MigrationSource::RustFile(_) => (PlannedTransactionMode::Rust, Vec::new()),
            };
            planned.push(PlannedMigration {
                version: migration.version_text.clone(),
                script: migration.script.clone(),
                migration_type: migration.migration_type.as_history_type().to_owned(),
                transaction_mode,
                statements,
            });
        }
        Ok(UpPlan {
            schema: self.config.schema.clone(),
            history_table: self.config.history_table.clone(),
            migrations: planned,
            future: future_scripts(&migrations, &history),
        })
    }

    /// Transactional SQL migrations commit their history row atomically with the migration.
    /// Non-transactional SQL and Rust migrations record history after execution and therefore
    /// have at-least-once semantics; make those migrations idempotent. A pool size of one is
    /// sufficient because one detached connection owns the complete migration session.
    pub async fn fresh(&self, pool: &Pool, confirmed: bool) -> Result<RunReport, SchemalaneError> {
        self.fresh_with_observer(pool, confirmed, &NoopMigrationObserver)
            .await
    }

    /// Recreates the configured schema and reapplies all migrations with events.
    ///
    /// This destructive operation requires `confirmed == true`. Execution and
    /// history guarantees match [`Self::up_with_observer`].
    pub async fn fresh_with_observer<O>(
        &self,
        pool: &Pool,
        confirmed: bool,
        observer: &O,
    ) -> Result<RunReport, SchemalaneError>
    where
        O: MigrationObserver + ?Sized,
    {
        self.run_fresh(pool, confirmed, observer, None).await
    }

    /// Shared body of `fresh` and `fresh_deferred`; `defer` selects the deferred path.
    pub(crate) async fn run_fresh<O>(
        &self,
        pool: &Pool,
        confirmed: bool,
        observer: &O,
        defer: Option<&DeferPolicy>,
    ) -> Result<RunReport, SchemalaneError>
    where
        O: MigrationObserver + ?Sized,
    {
        if !confirmed {
            return Err(SchemalaneError::FreshRequiresConfirm);
        }

        let migrations = self.discover_migrations()?;
        self.ensure_rust_executors_registered(&migrations)?;

        let (mut session, lock_id) = self.acquire_locked_session(pool).await?;
        let result = async {
            let client: &mut Client = &mut session;
            let cancel = CancelToken::new();
            let run = RunControl::new(client, &NoopMigrationHooks, &cancel, None).await?;
            crate::sql_analysis::ensure_lexical_settings(client).await?;
            let history_repository = self.history_repository().for_deferred(defer.is_some());
            let deferred_repository = self.deferred_repository();
            history_repository.drop_schema_for_fresh(client).await?;
            self.ensure_target_schema(client).await?;
            self.set_search_path(client, &history_repository).await?;
            if defer.is_some() {
                deferred_repository.validate_namespace(client).await?;
            }
            history_repository.ensure_table(client).await?;
            observer.on_run_planned(&build_status_report(
                &self.config.schema,
                &self.config.history_table,
                &migrations,
                &[],
            ));

            let installed_by = self.resolve_installed_by(client).await?;
            let mut deferral = if let Some(policy) = defer {
                deferred_repository.ensure_table(client).await?;
                Some(Deferral {
                    policy: *policy,
                    repository: &deferred_repository,
                    installed_by: &installed_by,
                    recording_role: client.query_one("SELECT current_user", &[]).await?.get(0),
                    pending: Vec::new(),
                    checksum: None,
                    held_scripts: HashSet::new(),
                    held_entries: Vec::new(),
                    awaiting: None,
                })
            } else {
                None
            };
            let mut next_rank = 1;
            self.apply_all(
                client,
                &migrations,
                &HashSet::new(),
                &installed_by,
                &mut next_rank,
                &history_repository,
                observer,
                &run,
                ApplyOptions {
                    skip_applied: false,
                },
                deferral.as_mut(),
            )
            .await
        }
        .await;
        Self::finish_locked_session(&session, lock_id, result).await
    }

    #[allow(clippy::too_many_arguments)] // Explicit run context keeps orchestration state visible.
    async fn apply_all<O, H>(
        &self,
        client: &mut Client,
        migrations: &[DiscoveredMigration],
        applied_ok: &HashSet<String>,
        installed_by: &str,
        next_rank: &mut i32,
        history_repository: &HistoryRepository,
        observer: &O,
        run: &RunControl<'_, H>,
        options: ApplyOptions,
        mut deferral: Option<&mut Deferral<'_>>,
    ) -> Result<RunReport, SchemalaneError>
    where
        O: MigrationObserver + ?Sized,
        H: MigrationHooks,
    {
        let mut report = RunReport::default();
        let total_to_apply = migrations
            .iter()
            .filter(|migration| !options.skip_applied || !applied_ok.contains(&migration.script))
            .count();
        if run.hooks.guards_commit()
            && let Some(unguarded) = migrations.iter().find(|migration| {
                (!options.skip_applied || !applied_ok.contains(&migration.script))
                    && !has_single_commit_point(&migration.source, &migration.script)
            })
        {
            return Err(SchemalaneError::Validation(format!(
                "migration {} has no single transaction commit for the commit hook to guard",
                unguarded.script
            )));
        }
        let mut applied_index = 0usize;

        for migration in migrations {
            if options.skip_applied && applied_ok.contains(&migration.script) {
                report.skipped += 1;
                continue;
            }

            if run.cancel.is_cancelled() {
                return Err(SchemalaneError::Cancelled {
                    applied: report.applied.len(),
                });
            }

            if let Some(deferral) = deferral.as_deref_mut() {
                deferral
                    .repository
                    .check_migration(client, &migration.script, migration.checksum)
                    .await?;
                deferral.checksum = migration.checksum;
            }

            let migration_info = migration.info();
            run.hooks
                .before_migration(&migration_info, &run.backend, &*client)
                .await
                .map_err(|source| SchemalaneError::HookRefused {
                    script: migration.script.clone(),
                    source,
                })?;
            if run.cancel.is_cancelled() {
                return Err(SchemalaneError::Cancelled {
                    applied: report.applied.len(),
                });
            }

            applied_index += 1;
            observer.on_migration_start(&MigrationStarted {
                migration: migration_info.clone(),
                backend_pid: run.backend.pid,
                index: applied_index,
                total: total_to_apply,
            });

            let started = Instant::now();
            let history_write =
                Self::history_write(history_repository, migration, installed_by, *next_rank);
            let run_result = run
                .until_cancelled(
                    observer,
                    &migration_info,
                    Box::pin(self.apply_migration(
                        client,
                        migration,
                        observer,
                        run,
                        &history_write,
                        deferral.as_deref_mut(),
                    )),
                )
                .await;
            let execution_time_ms = millis_i32(started.elapsed().as_millis());

            match run_result {
                Ok(applied) => {
                    if applied == Applied::NeedsHistoryRow {
                        Self::insert_row_retrying(
                            history_repository,
                            client,
                            &history_write,
                            execution_time_ms,
                            true,
                        )
                        .await?;
                    }
                    if let Some(deferral) = deferral.as_deref_mut() {
                        deferral.release_script(client, &migration.script).await?;
                    }
                    *next_rank += 1;
                    report.applied.push(AppliedMigration {
                        version: migration.version_text.clone(),
                        description: migration.description_display.clone(),
                        migration_type: migration.migration_type.as_history_type().to_owned(),
                        script: migration.script.clone(),
                        execution_time_ms,
                    });

                    observer.on_migration_finish(&MigrationFinished {
                        migration: migration_info,
                        backend_pid: run.backend.pid,
                        index: applied_index,
                        total: total_to_apply,
                        execution_time_ms,
                    });
                }
                Err(failure) => {
                    let records_failed_row = failure.records_failed_row();
                    let mut error = match failure.error {
                        SchemalaneError::Db(source) => SchemalaneError::MigrationExecution {
                            script: migration.script.clone(),
                            source,
                        },
                        other => other,
                    };
                    if run.stopped_by_cancel(&error) {
                        error = SchemalaneError::Cancelled {
                            applied: report.applied.len(),
                        };
                    }
                    // Only a non-transactional run may have committed part of the migration.
                    // A rollback, a failure before BEGIN, and a client-side parse error leave
                    // no row, matching the retry Flyway performs for those failures.
                    if records_failed_row
                        && let Err(history) = Self::insert_row_retrying(
                            history_repository,
                            client,
                            &history_write,
                            execution_time_ms,
                            false,
                        )
                        .await
                    {
                        error = SchemalaneError::FailedHistoryWrite {
                            migration: Box::new(error),
                            history: Box::new(history),
                        };
                    }
                    observer.on_migration_failed(&MigrationFailed {
                        migration: migration_info,
                        backend_pid: run.backend.pid,
                        index: applied_index,
                        total: total_to_apply,
                        execution_time_ms,
                        error: error.to_string(),
                    });
                    return Err(error);
                }
            }
        }
        Ok(report)
    }

    /// Writes a history row; a write that a late cancel request hit (`query_canceled`) wrote
    /// nothing, so it runs once more.
    async fn insert_row_retrying(
        repository: &HistoryRepository,
        client: &mut Client,
        write: &HistoryWrite<'_>,
        execution_time_ms: i32,
        success: bool,
    ) -> Result<(), SchemalaneError> {
        match repository
            .insert_client(client, write, execution_time_ms, success)
            .await
        {
            Err(error) if is_cancel_error(&error) => {
                repository
                    .insert_client(client, write, execution_time_ms, success)
                    .await
            }
            other => other,
        }
    }

    /// Takes the migration session with the advisory lock and, when `with_canceller` is set,
    /// the second connection that sends cancel requests.
    ///
    /// The pair is never held half-way while waiting for the other half: a run that has the
    /// session and cannot get the canceller within `CANCELLER_WAIT` unlocks, gives the
    /// session back and starts over after a short random pause. Two runs on a pool of two
    /// connections, each holding one, therefore cannot wait on each other for ever.
    async fn acquire_run_connections(
        &self,
        pool: &Pool,
        cancel: &CancelToken,
        with_canceller: bool,
    ) -> Result<(OwnedSession, i64, Option<Object>), SchemalaneError> {
        if with_canceller {
            ensure_pool_fits_canceller(pool)?;
        }
        let started = std::time::Instant::now();
        loop {
            let (session, lock_id) =
                unless_cancelled(cancel, self.acquire_locked_session_since(pool, started)).await?;
            if !with_canceller {
                return Ok((session, lock_id, None));
            }
            let waited = unless_cancelled(cancel, async {
                Ok(tokio::time::timeout(CANCELLER_WAIT, pool.get()).await)
            })
            .await;
            match waited {
                Ok(Ok(canceller)) => return Ok((session, lock_id, Some(canceller?))),
                Ok(Err(_elapsed)) => {
                    let released = Self::finish_locked_session(&session, lock_id, Ok(())).await;
                    drop(session);
                    released?;
                    let pause = u64::from(
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map_or(0, |elapsed| elapsed.subsec_nanos())
                            % 80,
                    ) + 20;
                    unless_cancelled(cancel, async {
                        tokio::time::sleep(std::time::Duration::from_millis(pause)).await;
                        Ok(())
                    })
                    .await?;
                }
                Err(error) => {
                    let _ = Self::finish_locked_session(&session, lock_id, Ok(())).await;
                    return Err(error);
                }
            }
        }
    }

    pub(crate) async fn acquire_locked_session(
        &self,
        pool: &Pool,
    ) -> Result<(OwnedSession, i64), SchemalaneError> {
        self.acquire_locked_session_since(pool, std::time::Instant::now())
            .await
    }

    /// Like `acquire_locked_session`, with `lock_wait_timeout` counted from `started`.
    async fn acquire_locked_session_since(
        &self,
        pool: &Pool,
        started: std::time::Instant,
    ) -> Result<(OwnedSession, i64), SchemalaneError> {
        loop {
            if let Some(locked) = self.try_acquire_locked_session(pool).await? {
                return Ok(locked);
            }
            if let Some(timeout) = self.config.lock_wait_timeout
                && started.elapsed() >= timeout
            {
                return Err(SchemalaneError::LockWaitTimeout {
                    lock: "the migration advisory lock".to_owned(),
                    timeout,
                    blocked_by: self.advisory_lock_holders(pool).await,
                });
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Names the sessions that hold the migration advisory lock, for the timeout error.
    /// Best effort: the error is the same without the names.
    async fn advisory_lock_holders(&self, pool: &Pool) -> String {
        let lock_id = self.advisory_lock_id();
        let holders = async {
            let client = pool.get().await.ok()?;
            let rows = client
                .query(
                    "SELECT DISTINCT pid FROM pg_catalog.pg_locks
                     WHERE locktype OPERATOR(pg_catalog.=) 'advisory' AND granted
                       AND objsubid OPERATOR(pg_catalog.=) 1
                       AND ((classid::pg_catalog.int8 OPERATOR(pg_catalog.<<) 32)
                            OPERATOR(pg_catalog.|) objid::pg_catalog.int8) OPERATOR(pg_catalog.=) $1
                       AND database OPERATOR(pg_catalog.=) (
                           SELECT oid FROM pg_catalog.pg_database
                           WHERE datname OPERATOR(pg_catalog.=) pg_catalog.current_database())
                     ORDER BY pid",
                    &[&lock_id],
                )
                .await
                .ok()?;
            Some(
                rows.iter()
                    .filter_map(|row| row.get::<_, Option<i32>>(0))
                    .map(|pid| format!("backend {pid}"))
                    .collect::<Vec<_>>()
                    .join(", "),
            )
        }
        .await;
        holders
            .filter(|names| !names.is_empty())
            .unwrap_or_else(|| "an unknown session".to_owned())
    }

    fn advisory_lock_id(&self) -> i64 {
        self.config.advisory_lock_id.unwrap_or_else(|| {
            derive_advisory_lock_id(&self.config.schema, &self.config.history_table)
        })
    }

    pub(crate) async fn try_acquire_locked_session(
        &self,
        pool: &Pool,
    ) -> Result<Option<(OwnedSession, i64)>, SchemalaneError> {
        let lock_id = self.advisory_lock_id();
        let session = OwnedSession::new(pool.get().await?);
        let acquired: bool = session
            .query_one("SELECT pg_catalog.pg_try_advisory_lock($1)", &[&lock_id])
            .await?
            .get(0);
        Ok(acquired.then_some((session, lock_id)))
    }

    pub(crate) async fn finish_locked_session<T>(
        session: &Client,
        lock_id: i64,
        result: Result<T, SchemalaneError>,
    ) -> Result<T, SchemalaneError> {
        let _ = session
            .execute("SELECT pg_catalog.pg_advisory_unlock($1)", &[&lock_id])
            .await;
        result
    }

    pub(crate) fn ensure_pending_origins(
        entries: &[DeferredEntry],
        migrations: &[DiscoveredMigration],
        history: &[HistoryRow],
        allow_unrecorded: bool,
    ) -> Result<(), SchemalaneError> {
        let latest = latest_history_by_script(history);
        for entry in entries
            .iter()
            .filter(|entry| entry.status == DeferredStatus::Pending)
        {
            let migration = migrations
                .iter()
                .find(|migration| migration.script == entry.script);
            let recorded = latest.get(entry.script.as_str());
            if migration.is_none_or(|migration| migration.checksum != entry.migration_checksum)
                || !(recorded
                    .is_some_and(|row| row.success && row.checksum == entry.migration_checksum)
                    || (allow_unrecorded && recorded.is_none()))
            {
                return Err(SchemalaneError::Validation(format!(
                    "deferred entry {} has no matching successful history or its migration changed after it was recorded",
                    entry.seq
                )));
            }
            if !crate::deferred::matches_origin(entry, migration.expect("checked above"))? {
                return Err(SchemalaneError::Validation(format!(
                    "deferred entry {} does not match its migration statement",
                    entry.seq
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn ensure_no_blocking_history(
        migrations: &[DiscoveredMigration],
        history: &[HistoryRow],
    ) -> Result<(), SchemalaneError> {
        let latest = latest_history_by_script(history);
        let local_by_script: HashMap<&str, &DiscoveredMigration> =
            migrations.iter().map(|m| (m.script.as_str(), m)).collect();

        let mut failed = Vec::new();
        let mut missing = Vec::new();
        let mut checksum_mismatch = Vec::new();

        for row in latest.values() {
            if !row.success {
                failed.push(row.script.clone());
            }
            if row.success
                && !local_by_script.contains_key(row.script.as_str())
                && !is_history_marker(&row.migration_type)
                && !row_is_future(row, migrations)
            {
                missing.push(row.script.clone());
            }
        }

        for migration in migrations {
            if let Some(row) = latest.get(migration.script.as_str())
                && row.success
                && row.checksum != migration.checksum
            {
                checksum_mismatch.push(migration.script.clone());
            }
        }

        if !failed.is_empty() {
            failed.sort();
            return Err(SchemalaneError::FailedHistory(failed.join(", ")));
        }

        let mut drift_items = Vec::new();
        if !missing.is_empty() {
            drift_items.push(format!(
                "{} missing migration(s) in local crate",
                missing.len()
            ));
        }
        if !checksum_mismatch.is_empty() {
            drift_items.push(format!("{} checksum mismatch(es)", checksum_mismatch.len()));
        }

        for row in history {
            if row.success
                && row.migration_type == "BASELINE"
                && row
                    .version
                    .as_deref()
                    .and_then(|version| crate::filename::ParsedVersion::parse(version).ok())
                    .is_none()
            {
                drift_items.push(format!("baseline {} has no usable version", row.script));
            }
        }

        if !drift_items.is_empty() {
            return Err(SchemalaneError::Drift(drift_items.join(", ")));
        }

        let baseline = baseline_version(history);
        let highest = highest_applied_version(history);
        let mut ignored: Vec<&str> = migrations
            .iter()
            .filter(|migration| {
                !latest
                    .get(migration.script.as_str())
                    .is_some_and(|row| row.success)
                    && is_out_of_order(&migration.version, baseline.as_ref(), highest.as_ref())
            })
            .map(|migration| migration.script.as_str())
            .collect();
        if !ignored.is_empty() {
            ignored.sort_unstable();
            return Err(SchemalaneError::Validation(format!(
                "resolved migration not applied: {}",
                ignored.join(", ")
            )));
        }

        let future = future_scripts(migrations, history);
        if !future.is_empty() {
            let pending: Vec<&str> = migrations
                .iter()
                .filter(|migration| {
                    !latest
                        .get(migration.script.as_str())
                        .is_some_and(|row| row.success)
                        && !version_is_covered_by_baseline(&migration.version, baseline.as_ref())
                })
                .map(|migration| migration.script.as_str())
                .collect();
            if !pending.is_empty() {
                return Err(SchemalaneError::Validation(format!(
                    "resolved migration not applied: {}",
                    pending.join(", ")
                )));
            }
        }

        Ok(())
    }

    async fn apply_migration<O, H>(
        &self,
        client: &mut Client,
        migration: &DiscoveredMigration,
        observer: &O,
        run: &RunControl<'_, H>,
        history_write: &HistoryWrite<'_>,
        deferral: Option<&mut Deferral<'_>>,
    ) -> Result<Applied, ExecutionFailure>
    where
        O: MigrationObserver + ?Sized,
        H: MigrationHooks,
    {
        let migration_info = migration.info();

        match &migration.source {
            MigrationSource::SqlFile {
                path: _path,
                content,
            } => {
                execute_sql_migration(
                    client,
                    content,
                    &migration_info,
                    observer,
                    run,
                    history_write,
                    &self.deferred_repository(),
                    deferral,
                )
                .await
            }
            MigrationSource::RustFile(path) => {
                let executor = self
                    .rust_migrations
                    .get(migration.script.as_str())
                    .ok_or_else(|| {
                        ExecutionFailure::before_begin(SchemalaneError::Validation(format!(
                            "missing Rust migration executor for script {} ({})",
                            migration.script,
                            path.display()
                        )))
                    })?;
                // History is written after the run, so a blocked lock must stop it now.
                history_write
                    .repository
                    .check_lock_before_run(client, history_write.script)
                    .await
                    .map_err(ExecutionFailure::before_begin)?;
                execute_rust_migration(client, executor, run, deferral).await?;
                Ok(Applied::NeedsHistoryRow)
            }
        }
    }

    fn history_write<'a>(
        repository: &'a HistoryRepository,
        migration: &'a DiscoveredMigration,
        installed_by: &'a str,
        installed_rank: i32,
    ) -> HistoryWrite<'a> {
        HistoryWrite {
            repository,
            installed_rank,
            version: &migration.version_text,
            description: &migration.description_display,
            migration_type: migration.migration_type.as_history_type(),
            script: &migration.script,
            checksum: migration.checksum,
            installed_by,
        }
    }

    pub(crate) fn history_repository(&self) -> HistoryRepository {
        HistoryRepository::new(
            &self.config.schema,
            &self.config.history_table,
            self.config.allow_delegated_history_owner,
        )
        .with_history_lock_timeout(self.config.history_lock_timeout.clone())
    }

    /// Deletes failed history rows so a later `up` can retry them.
    ///
    /// This matches Flyway `repair` for a non-transactional failure: every
    /// `success = false` row is removed, ranks are not renumbered, and
    /// application objects are left as they are. A history table that does not
    /// exist yet is unchanged. A failed row already stored by an older
    /// Schemalane still blocks `up` until repair removes it. Successful rows
    /// stay in place.
    pub async fn repair(&self, pool: &Pool) -> Result<RepairReport, SchemalaneError> {
        let (mut session, lock_id) = self.acquire_locked_session(pool).await?;
        let result = async {
            let client: &mut Client = &mut session;
            let repository = self.history_repository();
            let removed = repository.delete_failed(client).await?;
            Ok(RepairReport {
                failed_rows_removed: removed
                    .into_iter()
                    .map(|(installed_rank, script)| RemovedFailedMigration {
                        installed_rank,
                        script,
                    })
                    .collect(),
            })
        }
        .await;
        Self::finish_locked_session(&session, lock_id, result).await
    }

    async fn ensure_no_pending_deferred(&self, client: &Client) -> Result<(), SchemalaneError> {
        match self.deferred_repository().count_pending(client).await? {
            0 => Ok(()),
            pending => Err(SchemalaneError::DeferredPending(pending)),
        }
    }

    /// Create the configured schema when `pg_namespace` has no row for it.
    ///
    /// PostgreSQL requires `CREATE` on the database before `IF NOT EXISTS` can
    /// notice that the schema is already there. Flyway reads `pg_namespace`
    /// and issues `CREATE SCHEMA` only when the row is absent. `create_object`
    /// treats a concurrent creator's catalog conflict as success.
    async fn ensure_target_schema(&self, client: &Client) -> Result<(), SchemalaneError> {
        let schema = &self.config.schema;
        let intended = CatalogObject::Schema(schema);
        if intended_present(client, intended).await? {
            return Ok(());
        }
        create_object(
            client,
            &format!("CREATE SCHEMA {}", quote_ident(schema)),
            &format!("schema {}", quote_ident(schema)),
            intended,
        )
        .await
    }

    /// Prepend the configured schema to the connection's existing `search_path`
    /// so unqualified DDL in user migrations lands there. Matches Flyway's
    /// `PostgreSQLConnection.doChangeCurrentSchemaOrSearchPathTo`, which uses
    /// `set_config('search_path', '<schema>,<original>', false)` rather than
    /// replacing the path outright. Replacing it would strip `public` (and any
    /// caller-configured paths), which silently hides extensions installed
    /// there — e.g. `citext` referenced as an unqualified type by tokio-postgres
    /// when binding parameters of `public.citext` columns.
    pub(crate) async fn set_search_path(
        &self,
        client: &Client,
        history_repository: &HistoryRepository,
    ) -> Result<(), SchemalaneError> {
        history_repository.validate_schema(client).await?;
        let original: String = client
            .query_one(
                "SELECT pg_catalog.current_setting('search_path') AS path",
                &[],
            )
            .await?
            .get("path");
        let new_path = format!("{}, {}", quote_ident(&self.config.schema), original);
        client
            .execute(
                "SELECT pg_catalog.set_config('search_path', $1, false)",
                &[&new_path],
            )
            .await?;
        Ok(())
    }

    async fn resolve_installed_by(&self, client: &Client) -> Result<String, SchemalaneError> {
        if let Some(installed_by) = &self.config.installed_by {
            return Ok(installed_by.clone());
        }

        let row = client
            .query_one("SELECT current_user AS current_user", &[])
            .await?;
        let current_user: String = row.get("current_user");
        Ok(current_user)
    }
}

#[derive(Debug, Clone, Copy)]
struct ApplyOptions {
    skip_applied: bool,
}

/// Returns the pending-migration exit condition used by CI status checks.
pub const fn should_fail_on_pending(report: &StatusReport) -> Result<(), SchemalaneError> {
    if report.summary.pending > 0 {
        Err(SchemalaneError::PendingMigrations(report.summary.pending))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::sql_analysis::{
        SqlTransactionMode, is_non_transactional, parse_sql_migration, resolve_sql_transaction_mode,
    };

    use super::{
        DiscoveredMigration, HistoryRow, MigrationSource, MigrationType, SchemalaneConfig,
        SchemalaneError, SchemalaneMigrator, build_status_report, calculate_checksum,
        derive_advisory_lock_id, init_migration_project, parse_sql_filename,
    };
    use crate::MigrationState;
    use std::fs;
    use std::path::PathBuf;
    use tempfile::TempDir;

    #[test]
    fn client_parser_rejects_statement_postgres_accepts() {
        let sql = "SELECT lag(1) IGNORE NULLS OVER ()";
        let Err(error) = parse_sql_migration(sql) else {
            panic!("pg_query accepted the statement");
        };
        let message = error.to_string();
        assert!(
            message.contains("failed to parse") || message.contains("failed to split"),
            "{message}"
        );
    }

    #[test]
    fn delegated_error_exit_code_is_forwarded_verbatim() {
        for code in [1, 2, 3, 4, 5, 6, 7, 42] {
            assert_eq!(SchemalaneError::Delegated { code }.exit_code(), code);
        }
    }

    #[test]
    fn exit_codes_match_spec_section_8() {
        use SchemalaneError as E;
        assert_eq!(E::Validation("x".into()).exit_code(), 2);
        assert_eq!(E::Config("x".into()).exit_code(), 1);
        assert_eq!(E::Internal("x".into()).exit_code(), 1);
        assert_eq!(E::Drift("x".into()).exit_code(), 3);
        assert_eq!(E::FailedHistory("x".into()).exit_code(), 4);
        assert_eq!(E::PendingMigrations(3).exit_code(), 5);
        assert_eq!(E::FreshRequiresConfirm.exit_code(), 6);
        assert_eq!(
            E::MixedStatements {
                script: "s".into(),
                line: 1,
            }
            .exit_code(),
            7
        );
        assert_eq!(E::Io(std::io::Error::other("x")).exit_code(), 1);
        // Database-backed variants wrap non-constructible driver errors and share fallback 1.
    }

    #[test]
    fn advisory_lock_key_is_stable_and_target_scoped() {
        let a = derive_advisory_lock_id("public", "flyway_schema_history");
        assert_eq!(
            a,
            derive_advisory_lock_id("public", "flyway_schema_history")
        );
        assert_ne!(
            a,
            derive_advisory_lock_id("tenant_b", "flyway_schema_history")
        );
        assert_ne!(a, derive_advisory_lock_id("public", "other_history"));
        assert_ne!(
            derive_advisory_lock_id("ab", "c"),
            derive_advisory_lock_id("a", "bc")
        );
    }

    fn discovered(script: &str, checksum: Option<i32>) -> DiscoveredMigration {
        let (version_text, version, description) = parse_sql_filename(script).expect("filename");
        DiscoveredMigration {
            version,
            version_text,
            description_display: description.replace('_', " "),
            script: script.to_owned(),
            checksum,
            migration_type: MigrationType::Sql,
            source: MigrationSource::SqlFile {
                path: PathBuf::from(script),
                content: String::new(),
            },
        }
    }

    fn history_row(script: &str, rank: i32, success: bool, checksum: Option<i32>) -> HistoryRow {
        let (version, _, description) = parse_sql_filename(script).expect("filename");
        HistoryRow {
            installed_rank: rank,
            version: Some(version),
            description: description.replace('_', " "),
            migration_type: "SQL".to_owned(),
            script: script.to_owned(),
            checksum,
            installed_on: "now".to_owned(),
            execution_time: 1,
            success,
        }
    }

    fn state_report(
        migrations: &[DiscoveredMigration],
        history: &[HistoryRow],
    ) -> super::StatusReport {
        build_status_report("public", "flyway_schema_history", migrations, history)
    }

    #[test]
    fn status_classifies_success() {
        let report = state_report(
            &[discovered("V1__a.sql", Some(1))],
            &[history_row("V1__a.sql", 1, true, Some(1))],
        );
        assert_eq!(report.migrations[0].state, MigrationState::Success);
        assert_eq!(report.summary.success, 1);
    }

    #[test]
    fn status_classifies_pending() {
        let report = state_report(&[discovered("V2__b.sql", Some(2))], &[]);
        assert_eq!(report.migrations[0].state, MigrationState::Pending);
        assert_eq!(report.migrations[0].installed_rank, None);
        assert_eq!(report.summary.pending, 1);
    }

    #[test]
    fn status_failed_precedes_checksum_comparison() {
        let report = state_report(
            &[discovered("V1__a.sql", Some(1))],
            &[history_row("V1__a.sql", 1, false, Some(1))],
        );
        assert_eq!(report.migrations[0].state, MigrationState::Failed);
        assert_eq!(report.summary.failed, 1);
        assert_eq!(report.summary.checksum_mismatch, 0);
    }

    #[test]
    fn status_classifies_checksum_mismatch() {
        let report = state_report(
            &[discovered("V1__a.sql", Some(2))],
            &[history_row("V1__a.sql", 1, true, Some(1))],
        );
        assert_eq!(report.migrations[0].state, MigrationState::ChecksumMismatch);
        assert_eq!(report.summary.checksum_mismatch, 1);
    }

    #[test]
    fn status_classifies_missing() {
        let report = state_report(
            &[discovered("V3__local.sql", Some(3))],
            &[history_row("V1__gone.sql", 1, true, Some(1))],
        );
        let missing = report
            .migrations
            .iter()
            .find(|entry| entry.script == "V1__gone.sql")
            .expect("missing row");
        assert_eq!(missing.state, MigrationState::Missing);
        assert_eq!(report.summary.missing, 1);
        assert_eq!(report.summary.future, 0);
    }

    #[test]
    fn status_classifies_newer_applied_version_as_future() {
        let report = state_report(
            &[discovered("V2__local.sql", Some(2))],
            &[
                history_row("V2__local.sql", 1, true, Some(2)),
                history_row("V4__ahead.sql", 2, true, Some(4)),
            ],
        );
        let future = report
            .migrations
            .iter()
            .find(|entry| entry.script == "V4__ahead.sql")
            .expect("future row");
        assert_eq!(future.state, MigrationState::Future);
        assert_eq!(report.summary.future, 1);
        assert_eq!(report.summary.missing, 0);
        assert_eq!(report.summary.success, 1);
    }

    #[test]
    fn status_classifies_versioned_history_as_future_when_local_is_empty() {
        let report = state_report(&[], &[history_row("V3__ahead.sql", 1, true, Some(3))]);
        assert_eq!(report.migrations[0].state, MigrationState::Future);
        assert_eq!(report.summary.future, 1);
        assert_eq!(report.summary.missing, 0);
    }

    #[test]
    fn status_latest_retry_wins() {
        let rows = [
            history_row("V1__a.sql", 1, false, Some(1)),
            history_row("V1__a.sql", 2, true, Some(1)),
        ];
        let report = state_report(&[discovered("V1__a.sql", Some(1))], &rows);
        assert_eq!(report.migrations[0].state, MigrationState::Success);
        assert_eq!(report.migrations[0].installed_rank, Some(2));
        assert_eq!(report.summary.success, 1);
    }

    #[test]
    fn status_orders_parsed_versions_with_missing_interleaved() {
        let migrations = [
            discovered("V10__ten.sql", Some(10)),
            discovered("V2__two.sql", Some(2)),
        ];
        let history = [history_row("V5__missing.sql", 1, true, Some(5))];
        let report = state_report(&migrations, &history);
        assert_eq!(
            report
                .migrations
                .iter()
                .map(|entry| entry.script.as_str())
                .collect::<Vec<_>>(),
            ["V2__two.sql", "V5__missing.sql", "V10__ten.sql"]
        );
        assert_eq!(report.summary.pending, 1);
        assert_eq!(report.summary.missing, 1);
        assert_eq!(
            report
                .migrations
                .iter()
                .find(|entry| entry.script == "V2__two.sql")
                .map(|entry| entry.state),
            Some(MigrationState::Ignored)
        );
    }

    #[test]
    fn gating_allows_clean_history() {
        assert!(
            SchemalaneMigrator::ensure_no_blocking_history(
                &[discovered("V1__a.sql", Some(1))],
                &[history_row("V1__a.sql", 1, true, Some(1))]
            )
            .is_ok()
        );
    }

    #[test]
    fn gating_rejects_failed_history_with_exit_four() {
        let err = SchemalaneMigrator::ensure_no_blocking_history(
            &[discovered("V1__a.sql", Some(1))],
            &[history_row("V1__a.sql", 1, false, Some(1))],
        )
        .expect_err("failed");
        assert!(matches!(err, SchemalaneError::FailedHistory(_)));
        assert_eq!(err.exit_code(), 4);
    }

    #[test]
    fn gating_rejects_missing_older_with_exit_three() {
        let err = SchemalaneMigrator::ensure_no_blocking_history(
            &[discovered("V3__local.sql", Some(3))],
            &[history_row("V1__gone.sql", 1, true, Some(1))],
        )
        .expect_err("drift");
        assert!(matches!(err, SchemalaneError::Drift(_)));
        assert_eq!(err.exit_code(), 3);
    }

    #[test]
    fn gating_allows_newer_than_highest_local_version() {
        assert!(
            SchemalaneMigrator::ensure_no_blocking_history(
                &[discovered("V2__local.sql", Some(2))],
                &[
                    history_row("V2__local.sql", 1, true, Some(2)),
                    history_row("V9__ahead.sql", 2, true, Some(9)),
                ],
            )
            .is_ok()
        );
    }

    #[test]
    fn gating_allows_versioned_history_when_local_is_empty() {
        assert!(
            SchemalaneMigrator::ensure_no_blocking_history(
                &[],
                &[history_row("V1__ahead.sql", 1, true, Some(1))],
            )
            .is_ok()
        );
    }

    #[test]
    fn gating_ignores_baseline_marker_and_versions_at_or_below_it() {
        let mut baseline = history_row("V5__marker.sql", 1, true, None);
        baseline.migration_type = "BASELINE".to_owned();
        baseline.version = Some("5".to_owned());
        baseline.script = "<< Baseline >>".to_owned();
        assert!(
            SchemalaneMigrator::ensure_no_blocking_history(
                &[
                    discovered("V1__old.sql", Some(1)),
                    discovered("V5__same.sql", Some(5)),
                ],
                &[baseline.clone()],
            )
            .is_ok()
        );
        let report = state_report(
            &[
                discovered("V1__old.sql", Some(1)),
                discovered("V5__same.sql", Some(5)),
            ],
            &[baseline],
        );
        assert!(report.migrations.iter().any(|entry| {
            entry.script == "<< Baseline >>" && entry.state == MigrationState::Baseline
        }));
        assert!(report.migrations.iter().all(|entry| {
            matches!(
                entry.state,
                MigrationState::BelowBaseline | MigrationState::Baseline
            )
        }));
        assert_eq!(report.summary.future, 0);
        assert_eq!(report.summary.pending, 0);
        assert_eq!(report.summary.missing, 0);
    }

    #[test]
    fn gating_rejects_pending_when_any_applied_row_is_future() {
        let err = SchemalaneMigrator::ensure_no_blocking_history(
            &[
                discovered("V1__kept.sql", Some(1)),
                discovered("V2__gap.sql", Some(2)),
                discovered("V3__gap.sql", Some(3)),
            ],
            &[
                history_row("V1__kept.sql", 1, true, Some(1)),
                history_row("V5__ahead.sql", 2, true, Some(5)),
            ],
        )
        .expect_err("future plus pending");
        assert!(matches!(err, SchemalaneError::Validation(_)));
        assert_eq!(err.exit_code(), 2);
        assert!(err.to_string().contains("resolved migration not applied"));
    }

    #[test]
    fn gating_rejects_version_below_highest_applied() {
        let migrations = [
            discovered("V1__first.sql", Some(1)),
            discovered("V2__late.sql", Some(2)),
            discovered("V3__third.sql", Some(3)),
        ];
        let history = [
            history_row("V1__first.sql", 1, true, Some(1)),
            history_row("V3__third.sql", 2, true, Some(3)),
        ];
        let err = SchemalaneMigrator::ensure_no_blocking_history(&migrations, &history)
            .expect_err("out of order");
        assert!(matches!(err, SchemalaneError::Validation(_)));
        assert_eq!(err.exit_code(), 2);
        assert!(err.to_string().contains("V2__late.sql"));
        let report = state_report(&migrations, &history);
        assert_eq!(
            report
                .migrations
                .iter()
                .find(|entry| entry.script == "V2__late.sql")
                .map(|entry| entry.state),
            Some(MigrationState::Ignored)
        );
        assert_eq!(report.summary.pending, 0);
    }

    #[test]
    fn gating_allows_pending_version_above_highest_applied() {
        assert!(
            SchemalaneMigrator::ensure_no_blocking_history(
                &[
                    discovered("V1__first.sql", Some(1)),
                    discovered("V2__next.sql", Some(2)),
                    discovered("V3__after.sql", Some(3)),
                ],
                &[history_row("V1__first.sql", 1, true, Some(1))],
            )
            .is_ok()
        );
    }

    #[test]
    fn status_does_not_classify_marker_or_repeatable_rows_as_future() {
        let mut schema = history_row("V1__schema.sql", 1, true, None);
        schema.migration_type = "SCHEMA".to_owned();
        schema.version = None;
        schema.script = "public".to_owned();
        let mut repeatable = history_row("V1__repeat.sql", 2, true, None);
        repeatable.version = None;
        repeatable.script = "R__seed.sql".to_owned();
        let report = state_report(&[], &[schema, repeatable]);
        assert_eq!(report.summary.future, 0);
        assert_eq!(report.migrations.len(), 1);
        assert_eq!(report.migrations[0].state, MigrationState::Missing);
        assert_eq!(report.migrations[0].script, "R__seed.sql");
    }

    #[test]
    fn gating_compares_dotted_versions_numerically() {
        assert!(
            SchemalaneMigrator::ensure_no_blocking_history(
                &[discovered("V1_9__local.sql", Some(1))],
                &[
                    history_row("V1_9__local.sql", 1, true, Some(1)),
                    history_row("V1_10__ahead.sql", 2, true, Some(10)),
                ],
            )
            .is_ok()
        );
        let err = SchemalaneMigrator::ensure_no_blocking_history(
            &[discovered("V1_10__local.sql", Some(10))],
            &[history_row("V1_9__gone.sql", 1, true, Some(9))],
        )
        .expect_err("older dotted version is missing");
        assert!(matches!(err, SchemalaneError::Drift(_)));
    }

    #[test]
    fn gating_rejects_failed_row_newer_than_local() {
        let err = SchemalaneMigrator::ensure_no_blocking_history(
            &[discovered("V1__local.sql", Some(1))],
            &[history_row("V4__ahead.sql", 1, false, Some(4))],
        )
        .expect_err("failed");
        assert!(matches!(err, SchemalaneError::FailedHistory(_)));
        assert_eq!(err.exit_code(), 4);
    }

    #[test]
    fn gating_rejects_checksum_change_when_a_future_row_is_present() {
        let err = SchemalaneMigrator::ensure_no_blocking_history(
            &[discovered("V1__local.sql", Some(9))],
            &[
                history_row("V1__local.sql", 1, true, Some(1)),
                history_row("V4__ahead.sql", 2, true, Some(4)),
            ],
        )
        .expect_err("checksum");
        assert!(matches!(err, SchemalaneError::Drift(_)));
        assert_eq!(err.exit_code(), 3);
    }

    #[test]
    fn gating_rejects_missing_older_when_a_future_row_is_present() {
        let err = SchemalaneMigrator::ensure_no_blocking_history(
            &[discovered("V5__local.sql", Some(5))],
            &[
                history_row("V2__gone.sql", 1, true, Some(2)),
                history_row("V9__ahead.sql", 2, true, Some(9)),
            ],
        )
        .expect_err("missing older");
        assert!(matches!(err, SchemalaneError::Drift(_)));
        assert_eq!(err.exit_code(), 3);
    }

    #[test]
    fn gating_rejects_equal_version_with_a_different_script() {
        let err = SchemalaneMigrator::ensure_no_blocking_history(
            &[discovered("V2__local.sql", Some(2))],
            &[history_row("V2__other.sql", 1, true, Some(2))],
        )
        .expect_err("same version, different script");
        assert!(matches!(err, SchemalaneError::Drift(_)));
    }

    #[test]
    fn gating_rejects_unversioned_history_absent_locally() {
        let mut row = history_row("V1__a.sql", 1, true, Some(1));
        row.version = None;
        row.script = "R__repeat.sql".to_owned();
        let err = SchemalaneMigrator::ensure_no_blocking_history(
            &[discovered("V1__local.sql", Some(1))],
            &[row],
        )
        .expect_err("unversioned");
        assert!(matches!(err, SchemalaneError::Drift(_)));
    }

    #[test]
    fn gating_rejects_checksum_mismatch_with_exit_three() {
        let err = SchemalaneMigrator::ensure_no_blocking_history(
            &[discovered("V1__a.sql", Some(2))],
            &[history_row("V1__a.sql", 1, true, Some(1))],
        )
        .expect_err("drift");
        assert!(matches!(err, SchemalaneError::Drift(_)));
        assert_eq!(err.exit_code(), 3);
    }

    #[test]
    fn gating_failed_history_precedes_drift() {
        let migrations = [discovered("V1__a.sql", Some(2))];
        let history = [
            history_row("V1__a.sql", 1, false, Some(1)),
            history_row("V2__gone.sql", 2, true, Some(2)),
        ];
        let err = SchemalaneMigrator::ensure_no_blocking_history(&migrations, &history)
            .expect_err("blocked");
        assert!(matches!(err, SchemalaneError::FailedHistory(_)));
    }

    #[test]
    fn gating_latest_success_clears_prior_failure() {
        let migrations = [discovered("V1__a.sql", Some(1))];
        let history = [
            history_row("V1__a.sql", 1, false, Some(1)),
            history_row("V1__a.sql", 2, true, Some(1)),
        ];
        assert!(SchemalaneMigrator::ensure_no_blocking_history(&migrations, &history).is_ok());
    }

    // Golden values independently computed with Python's zlib.crc32 from spec §6.3.
    #[test]
    fn checksum_golden_values() {
        let cases: &[(&str, &[u8], i32)] = &[
            ("empty.sql", b"", 0),
            ("single.sql", b"CREATE TABLE cake (id INT);", -1_600_817_622),
            (
                "single_nl.sql",
                b"CREATE TABLE cake (id INT);\n",
                -1_600_817_622,
            ),
            (
                "two_lf.sql",
                b"CREATE TABLE cake (\n    id INT\n);",
                1_160_935_991,
            ),
            (
                "utf8.sql",
                "-- caké 🍰\nSELECT 'schöne Grüße';\n".as_bytes(),
                -714_250_905,
            ),
        ];
        for (script, bytes, expected) in cases {
            assert_eq!(
                calculate_checksum(script, bytes).expect("checksum"),
                *expected,
                "golden mismatch for {script}"
            );
        }
    }

    #[test]
    fn checksum_line_endings_are_equivalent() {
        let lf = calculate_checksum("a.sql", b"line one\nline two\n").expect("checksum");
        let crlf = calculate_checksum("a.sql", b"line one\r\nline two\r\n").expect("checksum");
        assert_eq!(lf, crlf, "LF and CRLF must hash identically");
    }

    #[test]
    fn checksum_trailing_newline_is_irrelevant() {
        let with_nl = calculate_checksum("a.sql", b"SELECT 1;\n").expect("checksum");
        let without = calculate_checksum("a.sql", b"SELECT 1;").expect("checksum");
        assert_eq!(with_nl, without);
    }

    #[test]
    fn checksum_line_terminator_bytes_are_excluded() {
        let joined = calculate_checksum("a.sql", b"ab").expect("checksum");
        let split = calculate_checksum("a.sql", b"a\nb").expect("checksum");
        assert_eq!(joined, split, "line terminators must not be hashed");
        assert_eq!(
            split,
            calculate_checksum("a.sql", b"a\r\nb").expect("checksum")
        );
    }

    #[test]
    fn checksum_can_be_negative_i32() {
        let value = calculate_checksum("neg.sql", b"negative fixture 2").expect("checksum");
        assert!(value < 0, "expected negative checksum, got {value}");
        assert_eq!(value, -1_301_979_683);
    }

    #[test]
    fn checksum_rejects_non_utf8() {
        let err =
            calculate_checksum("bad.sql", &[0xff, 0xfe, b'a']).expect_err("non-UTF-8 must fail");
        assert!(err.to_string().contains("not valid UTF-8"), "got: {err}");
    }

    fn migrator_with_files(files: &[(&str, &str)]) -> (TempDir, SchemalaneMigrator) {
        let temp = TempDir::new().expect("temp dir");
        let dir = temp.path().join("migrations");
        fs::create_dir_all(&dir).expect("mkdir");
        for (name, contents) in files {
            fs::write(dir.join(name), contents).expect("write migration");
        }
        let migrator = SchemalaneMigrator::new(SchemalaneConfig {
            migrations_dir: dir,
            ..Default::default()
        });
        (temp, migrator)
    }

    #[test]
    fn rejects_semantically_duplicate_versions() {
        let (_temp, migrator) =
            migrator_with_files(&[("V1__a.sql", "SELECT 1;"), ("V1.0__b.sql", "SELECT 2;")]);

        let err = migrator
            .discover_migrations()
            .err()
            .expect("V1 and V1.0 must collide");
        let msg = err.to_string();
        assert!(msg.contains("duplicate migration version"), "got: {msg}");
        assert!(
            msg.contains("V1__a.sql") && msg.contains("V1.0__b.sql"),
            "got: {msg}"
        );
    }

    #[test]
    fn rejects_leading_zero_duplicate_versions() {
        let (_temp, migrator) =
            migrator_with_files(&[("V1__a.sql", "SELECT 1;"), ("V01__b.sql", "SELECT 2;")]);
        let err = migrator
            .discover_migrations()
            .err()
            .expect("V1 and V01 must collide");
        let msg = err.to_string();
        assert!(msg.contains("V1__a.sql") && msg.contains("V01__b.sql"));
    }

    #[test]
    fn rejects_cross_type_duplicate_versions() {
        let (_temp, migrator) = migrator_with_files(&[
            ("V1__a.sql", "SELECT 1;"),
            ("V1_0__b.rs", "pub async fn migration() {}"),
        ]);
        let err = migrator
            .discover_migrations()
            .err()
            .expect("SQL and Rust semantic versions must collide");
        let msg = err.to_string();
        assert!(msg.contains("V1__a.sql") && msg.contains("V1_0__b.rs"));
    }

    #[test]
    fn accepts_distinct_versions_with_shared_prefix() {
        let (_temp, migrator) =
            migrator_with_files(&[("V1__a.sql", "SELECT 1;"), ("V1.1__b.sql", "SELECT 2;")]);
        assert_eq!(migrator.discover_migrations().expect("distinct").len(), 2);
    }

    #[test]
    fn discovery_formats_description_for_display() {
        let (_temp, migrator) = migrator_with_files(&[("V1__add_user_table.sql", "SELECT 1;")]);
        let migrations = migrator.discover_migrations().expect("discover");
        assert_eq!(migrations[0].description_display, "add user table");
    }

    #[test]
    fn parse_sql_migration_handles_quotes_comments_and_dollar_blocks() {
        let sql = r"
CREATE TABLE ledger (
    id SERIAL PRIMARY KEY,
    note TEXT NOT NULL DEFAULT 'fee;rebate'
);

CREATE FUNCTION add_event() RETURNS trigger AS $$
BEGIN
    INSERT INTO ledger(note) VALUES ('body;semicolon');
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

INSERT INTO ledger(note) VALUES ('ok');
";

        let statements = parse_sql_migration(sql).expect("should parse");
        assert_eq!(statements.len(), 3, "expected three executable statements");
        assert!(
            statements[0].sql.to_uppercase().starts_with("CREATE TABLE"),
            "first statement should be CREATE TABLE, got: {}",
            statements[0].sql,
        );
        assert!(
            statements[1].sql.contains("body;semicolon"),
            "function body should stay intact"
        );
    }

    #[test]
    fn parse_sql_migration_ignores_empty_segments() {
        let statements = parse_sql_migration(";\n ;\nSELECT 1;;\n").expect("should parse");
        assert_eq!(statements.len(), 1);
        assert_eq!(statements[0].sql, "SELECT 1");
    }

    #[test]
    fn parse_sql_migration_reports_statement_line_numbers() {
        let sql = "SELECT 1;\n\n\nSELECT 2;\n";
        let statements = parse_sql_migration(sql).expect("parse");
        assert_eq!(statements.len(), 2);
        assert_eq!(statements[0].source_line, 1);
        assert_eq!(
            statements[1].source_line, 4,
            "second statement starts on line 4"
        );
    }

    #[test]
    fn init_scaffold_creates_expected_files() {
        let temp = TempDir::new().expect("temp dir");
        let target = temp.path().join("migration");

        let report = init_migration_project(&target, false).expect("init should succeed");
        assert!(!report.created.is_empty(), "should create scaffold files");
        assert!(
            target.join("Cargo.toml").exists(),
            "Cargo.toml should be created"
        );
        assert!(
            target.join("src/main.rs").exists(),
            "main runner should be created"
        );
        assert!(
            target.join("build.rs").exists(),
            "build.rs should be created"
        );
        let build_rs = fs::read_to_string(target.join("build.rs")).expect("read build.rs");
        assert!(build_rs.contains("cargo::rerun-if-changed=migrations"));
        assert!(
            target.join("migrations/V1__create_cake_table.sql").exists(),
            "sample SQL migration should be created"
        );
        assert!(
            target.join("migrations/V2__seed_cake_table.rs").exists(),
            "sample Rust migration should be created"
        );
        assert!(
            !target.join("src/rust_migrations/mod.rs").exists(),
            "scaffold should not require manual rust migration module lists"
        );

        let cargo_toml =
            fs::read_to_string(target.join("Cargo.toml")).expect("read generated Cargo.toml");
        assert!(
            cargo_toml.contains(
                "schemalane-core = { git = \"https://github.com/tailrocks/schemalane.git\" }"
            ),
            "scaffold should depend on schemalane-core from GitHub"
        );
        assert!(
            cargo_toml.contains(
                "schemalane-cli = { git = \"https://github.com/tailrocks/schemalane.git\" }"
            ),
            "scaffold should depend on schemalane-cli from GitHub"
        );
        assert!(
            cargo_toml.contains("tokio-postgres = \"0.7\""),
            "sample Rust migration needs its direct driver dependency"
        );

        let lib_source = fs::read_to_string(target.join("src/lib.rs")).expect("read src/lib.rs");
        assert!(
            lib_source.contains("embed_migrations!"),
            "scaffold should use embed_migrations macro"
        );
    }

    #[test]
    fn init_scaffold_requires_force_for_non_empty_directory() {
        let temp = TempDir::new().expect("temp dir");
        let target = temp.path().join("migration");
        fs::create_dir_all(&target).expect("create target");
        fs::write(target.join("existing.txt"), "existing").expect("write marker");

        let err = init_migration_project(&target, false).expect_err("expected validation failure");
        assert!(
            matches!(err, SchemalaneError::Validation(ref message) if message.contains("not empty")),
            "expected non-empty directory validation error, got: {err}"
        );

        let report = init_migration_project(&target, true).expect("force init should succeed");
        assert!(
            !report.overwritten.is_empty() || !report.created.is_empty(),
            "force init should write scaffold files"
        );
    }

    // ── Non-transactional statement detection ───────────────────────────

    /// Helper: parse a single SQL statement and check if it's non-transactional.
    fn check_non_transactional(sql: &str) -> bool {
        let stmts = parse_sql_migration(sql).expect("should parse");
        assert_eq!(stmts.len(), 1, "expected 1 statement for: {sql}");
        is_non_transactional(&stmts[0]).expect("classification should succeed")
    }

    #[test]
    fn detects_create_index_concurrently() {
        assert!(check_non_transactional(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_test ON public.t (LOWER(col));"
        ));
    }

    #[test]
    fn detects_create_unique_index_concurrently() {
        assert!(check_non_transactional(
            "CREATE UNIQUE INDEX CONCURRENTLY idx_uniq ON t (col);"
        ));
    }

    #[test]
    fn detects_drop_index_concurrently() {
        assert!(check_non_transactional(
            "DROP INDEX CONCURRENTLY IF EXISTS idx_test;"
        ));
    }

    #[test]
    fn detects_vacuum() {
        assert!(check_non_transactional("VACUUM;"));
    }

    #[test]
    fn detects_vacuum_analyze() {
        assert!(check_non_transactional("VACUUM ANALYZE public.wallets;"));
    }

    #[test]
    fn detects_create_database() {
        assert!(check_non_transactional("CREATE DATABASE test_db;"));
    }

    #[test]
    fn detects_drop_database() {
        assert!(check_non_transactional("DROP DATABASE IF EXISTS test_db;"));
    }

    #[test]
    fn detects_alter_system() {
        assert!(check_non_transactional(
            "ALTER SYSTEM SET work_mem = '256MB';"
        ));
    }

    #[test]
    fn detects_discard_all() {
        assert!(check_non_transactional("DISCARD ALL;"));
    }

    #[test]
    fn detects_reindex_database() {
        assert!(check_non_transactional("REINDEX DATABASE app_db;"));
    }

    #[test]
    fn detects_reindex_verbose_schema() {
        assert!(check_non_transactional("REINDEX (VERBOSE) SCHEMA public;"));
    }

    #[test]
    fn detects_reindex_system() {
        assert!(check_non_transactional("REINDEX SYSTEM app_db;"));
    }

    #[test]
    fn reindex_table_is_transactional() {
        assert!(!check_non_transactional("REINDEX TABLE public.wallets;"));
    }

    #[test]
    fn reindex_index_is_transactional() {
        assert!(!check_non_transactional(
            "REINDEX INDEX public.idx_wallets_address;"
        ));
    }

    #[test]
    fn discard_plans_is_transactional() {
        assert!(!check_non_transactional("DISCARD PLANS;"));
    }

    #[test]
    fn discard_sequences_is_transactional() {
        assert!(!check_non_transactional("DISCARD SEQUENCES;"));
    }

    #[test]
    fn discard_temp_is_transactional() {
        assert!(!check_non_transactional("DISCARD TEMP;"));
    }

    #[test]
    fn detects_create_tablespace() {
        assert!(check_non_transactional(
            "CREATE TABLESPACE fast_space LOCATION '/ssd';"
        ));
    }

    #[test]
    fn detects_create_subscription() {
        assert!(check_non_transactional(
            "CREATE SUBSCRIPTION sub CONNECTION 'host=h dbname=d' PUBLICATION pub;"
        ));
    }

    #[test]
    fn regular_create_index_is_transactional() {
        assert!(!check_non_transactional(
            "CREATE INDEX IF NOT EXISTS idx_test ON public.t (col);"
        ));
    }

    #[test]
    fn regular_drop_index_is_transactional() {
        assert!(!check_non_transactional("DROP INDEX IF EXISTS idx_test;"));
    }

    #[test]
    fn create_table_is_transactional() {
        assert!(!check_non_transactional(
            "CREATE TABLE t (id SERIAL PRIMARY KEY);"
        ));
    }

    #[test]
    fn insert_is_transactional() {
        assert!(!check_non_transactional("INSERT INTO t (id) VALUES (1);"));
    }

    #[test]
    fn standalone_analyze_is_transactional() {
        assert!(!check_non_transactional("ANALYZE public.ethereum_txns;"));
    }

    #[test]
    fn standalone_analyze_without_table_is_transactional() {
        assert!(!check_non_transactional("ANALYZE;"));
    }

    // ── Transaction mode resolution ─────────────────────────────────────

    #[test]
    fn resolves_all_transactional_statements() {
        let sql = "CREATE TABLE t (id SERIAL PRIMARY KEY);\nINSERT INTO t (id) VALUES (1);";
        let stmts = parse_sql_migration(sql).expect("parse");
        let mode = resolve_sql_transaction_mode(&stmts, "V1__test.sql").expect("should resolve");
        assert_eq!(mode, SqlTransactionMode::Transactional);
    }

    #[test]
    fn resolves_all_non_transactional_statements() {
        let sql = concat!(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_a ON t (LOWER(a));\n",
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_b ON t (b, LOWER(c));\n",
        );
        let stmts = parse_sql_migration(sql).expect("parse");
        let mode = resolve_sql_transaction_mode(&stmts, "V2__test.sql").expect("should resolve");
        assert_eq!(mode, SqlTransactionMode::NonTransactional);
    }

    #[test]
    fn rejects_mixed_transactional_and_non_transactional() {
        let sql = concat!(
            "CREATE TABLE t (id SERIAL PRIMARY KEY);\n",
            "CREATE INDEX CONCURRENTLY idx_a ON t (id);\n",
        );
        let stmts = parse_sql_migration(sql).expect("parse");
        let err =
            resolve_sql_transaction_mode(&stmts, "V3__mixed.sql").expect_err("should reject mixed");
        assert!(
            matches!(err, SchemalaneError::MixedStatements { ref script, .. } if script == "V3__mixed.sql"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn drop_index_with_analyze_resolves_to_transactional() {
        let sql = concat!(
            "DROP INDEX IF EXISTS public.idx_test;\n",
            "DROP EXTENSION IF EXISTS pg_trgm;\n",
            "ANALYZE public.ethereum_txns;\n",
        );
        let stmts = parse_sql_migration(sql).expect("parse");
        let mode = resolve_sql_transaction_mode(&stmts, "V12__revert.sql")
            .expect("should resolve as transactional");
        assert_eq!(mode, SqlTransactionMode::Transactional);
    }

    #[test]
    fn empty_migration_resolves_to_transactional() {
        let sql = "-- empty migration\n";
        let stmts = parse_sql_migration(sql).expect("parse");
        let mode = resolve_sql_transaction_mode(&stmts, "V4__empty.sql").expect("should resolve");
        assert_eq!(mode, SqlTransactionMode::Transactional);
    }

    // ── pg_query splitting ──────────────────────────────────────────────

    #[test]
    fn parse_sql_migration_splits_multiple_statements() {
        let stmts = parse_sql_migration("SELECT 1;\nSELECT 2;").expect("parse");
        assert_eq!(stmts.len(), 2);
    }

    #[test]
    fn parse_sql_migration_handles_dollar_quoting() {
        let stmts = parse_sql_migration(
            "CREATE FUNCTION f() RETURNS void AS $$BEGIN PERFORM 1; END;$$ LANGUAGE plpgsql;\nSELECT 2;",
        ).expect("parse");
        assert_eq!(stmts.len(), 2);
    }

    #[test]
    fn parse_sql_migration_handles_semicolons_in_strings() {
        let stmts = parse_sql_migration("INSERT INTO t VALUES ('a;b');\nSELECT 1;").expect("parse");
        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].sql.contains("'a;b'"));
    }
}
