use std::time::Instant;

use pg_query::protobuf::TransactionStmtKind;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, GenericClient, Transaction};

use crate::deferred::{
    CallerTransaction, Deferral, DeferredRepository, Prepared, has_event_triggers, set_must_flush,
    supersede_comment,
};

use crate::control::{MigrationHooks, RunControl};
use crate::discovery::MigrationSource;
use crate::history::{HistoryWrite, LockWait};
use crate::sql_analysis::{
    ParsedSqlStatement, SqlTransactionMode, ensure_lexical_settings, parse_sql_migration,
    resolve_sql_transaction_mode, transaction_is_open,
};
use crate::{
    MigrationInfo, MigrationObserver, RustMigrationExecutor, RustTransactionMode, SchemalaneError,
    SqlStatementDeferred, SqlStatementFailed, SqlStatementFinished, SqlStatementStarted,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applied {
    HistoryRecorded,
    NeedsHistoryRow,
}

/// What the execution path observed when a migration did not finish.
///
/// The history writer records `success = false` only for [`FailureKind::NonTransactional`].
/// The other kinds left no committed work from this attempt, so the next run retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureKind {
    /// `BEGIN` succeeded and `ROLLBACK` undid that same transaction.
    RolledBack,
    /// The failure happened before this migration's `BEGIN`.
    BeforeBegin,
    /// `pg_query` rejected the script before it was sent.
    ClientParse,
    /// Statements ran without a transaction this attempt still owned.
    NonTransactional,
}

#[derive(Debug)]
pub(crate) struct ExecutionFailure {
    pub(crate) error: SchemalaneError,
    kind: FailureKind,
}

impl ExecutionFailure {
    pub(crate) const fn records_failed_row(&self) -> bool {
        matches!(self.kind, FailureKind::NonTransactional)
    }

    pub(crate) fn before_begin(error: SchemalaneError) -> Self {
        execution_failed(FailureKind::BeforeBegin, error)
    }
}

fn execution_failed(kind: FailureKind, error: impl Into<SchemalaneError>) -> ExecutionFailure {
    ExecutionFailure {
        error: error.into(),
        kind,
    }
}

#[allow(clippy::too_many_arguments)] // Same run context as the transactional body.
pub(crate) async fn execute_sql_migration<O, H>(
    client: &mut Client,
    sql: &str,
    migration: &MigrationInfo,
    observer: &O,
    run: &RunControl<'_, H>,
    history_write: &HistoryWrite<'_>,
    deferred_repository: &DeferredRepository,
    deferral: Option<&mut Deferral<'_>>,
) -> Result<Applied, ExecutionFailure>
where
    O: MigrationObserver + ?Sized,
    H: MigrationHooks,
{
    let started = Instant::now();
    ensure_lexical_settings(client)
        .await
        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    let statements = parse_sql_migration(sql)
        .map_err(|error| execution_failed(FailureKind::ClientParse, error))?;
    let total_statements = statements.len();
    match resolve_sql_transaction_mode(&statements, &migration.script)
        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?
    {
        SqlTransactionMode::Transactional => {
            execute_transactional(
                client,
                &statements,
                total_statements,
                migration,
                observer,
                run,
                history_write,
                deferred_repository,
                deferral,
                started,
            )
            .await
        }
        SqlTransactionMode::NonTransactional => {
            execute_nontransactional(
                client,
                &statements,
                total_statements,
                migration,
                observer,
                run,
                history_write,
                deferral,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)] // The transaction body needs the same context the caller already holds.
async fn execute_transactional<O, H>(
    client: &mut Client,
    statements: &[ParsedSqlStatement],
    total_statements: usize,
    migration: &MigrationInfo,
    observer: &O,
    run: &RunControl<'_, H>,
    history_write: &HistoryWrite<'_>,
    deferred_repository: &DeferredRepository,
    mut deferral: Option<&mut Deferral<'_>>,
    started: Instant,
) -> Result<Applied, ExecutionFailure>
where
    O: MigrationObserver + ?Sized,
    H: MigrationHooks,
{
    // Entries here belong to earlier migrations. Materialize objects needed
    // by leading utility statements before opening this migration's transaction,
    // so their catalog work cannot take its first snapshot.
    if let Some(deferral) = deferral.as_deref_mut() {
        for statement in statements {
            let Some(node) = statement.node.as_ref().and_then(|node| node.node.as_ref()) else {
                break;
            };
            if !is_snapshot_free(node) {
                break;
            }
            if matches!(node, pg_query::NodeEnum::ConstraintsSetStmt(_))
                || matches!(node, pg_query::NodeEnum::LockStmt(_))
                || matches!(node, pg_query::NodeEnum::VariableSetStmt(stmt) if set_must_flush(stmt))
            {
                flush_pending_in_transaction(client, deferral, Some(node), true)
                    .await
                    .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
            }
        }
    }
    // The history lock is taken inside this transaction, so the catalog check runs before it.
    history_write
        .repository
        .refuse_untrusted(&*client)
        .await
        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    let transaction = client
        .transaction()
        .await
        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    let mut effects = PrefixEffects::default();
    let executed = run_open_transaction(
        &transaction,
        statements,
        total_statements,
        migration,
        observer,
        run,
        history_write,
        deferred_repository,
        deferral,
        started,
        &mut effects,
    )
    .await;
    match executed {
        Ok(applied) => match transaction.commit().await {
            Ok(()) => Ok(applied),
            Err(error) => {
                let _ = client.batch_execute("ROLLBACK").await;
                let kind = if effects.may_have_persisted {
                    FailureKind::NonTransactional
                } else {
                    FailureKind::RolledBack
                };
                Err(execution_failed(kind, error))
            }
        },
        Err(error) => {
            // A stop the run's own token caused needs no server probe: the transaction
            // never ended before this point, so the rollback below undoes the whole file.
            let kind = if !effects.may_have_persisted
                && (run.stopped_by_cancel(&error)
                    || matches!(transaction_is_open(&transaction).await, Ok(true)))
            {
                FailureKind::RolledBack
            } else {
                FailureKind::NonTransactional
            };
            let _ = transaction.rollback().await;
            Err(execution_failed(kind, error))
        }
    }
}

#[allow(clippy::too_many_arguments)] // Same context as the transactional path.
async fn execute_nontransactional<O, H>(
    client: &mut Client,
    statements: &[ParsedSqlStatement],
    total_statements: usize,
    migration: &MigrationInfo,
    observer: &O,
    run: &RunControl<'_, H>,
    history_write: &HistoryWrite<'_>,
    deferral: Option<&mut Deferral<'_>>,
) -> Result<Applied, ExecutionFailure>
where
    O: MigrationObserver + ?Sized,
    H: MigrationHooks,
{
    // History is written after the run, so a blocked lock must stop it now.
    history_write
        .repository
        .check_lock_before_run(client, history_write.script)
        .await
        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    run_without_transaction(
        client,
        statements,
        total_statements,
        migration,
        observer,
        run,
        deferral,
    )
    .await
    .map(|()| Applied::NeedsHistoryRow)
    .map_err(|error| execution_failed(FailureKind::NonTransactional, error))
}

#[allow(clippy::too_many_arguments)] // Same run context as the transactional body, minus the client owner.
async fn run_open_transaction<O, H>(
    transaction: &Transaction<'_>,
    statements: &[ParsedSqlStatement],
    total_statements: usize,
    migration: &MigrationInfo,
    observer: &O,
    run: &RunControl<'_, H>,
    history_write: &HistoryWrite<'_>,
    deferred_repository: &DeferredRepository,
    mut deferral: Option<&mut Deferral<'_>>,
    started: Instant,
    effects: &mut PrefixEffects,
) -> Result<Applied, SchemalaneError>
where
    O: MigrationObserver + ?Sized,
    H: MigrationHooks,
{
    let mut may_have_queued_triggers = false;
    let mut history_locked = false;
    let mut in_transaction = true;
    let history_segment = history_segment(statements);
    for (index, statement) in statements.iter().enumerate() {
        run.ensure_not_cancelled()?;
        ensure_lexical_settings(transaction).await?;
        let node = statement.node.as_ref().and_then(|node| node.node.as_ref());
        // Only the final transaction can contain the history write. Take its
        // lock before the first snapshot or SAVEPOINT, while allowing leading
        // SET TRANSACTION statements.
        if index >= history_segment
            && in_transaction
            && !history_locked
            && !node.is_some_and(is_snapshot_free)
        {
            history_write
                .repository
                .lock(transaction, effects.history_wait())
                .await?;
            history_locked = true;
        }
        if let Some(deferral) = deferral.as_deref_mut()
            && deferral
                .prepare_comment(transaction, migration, index, statement)
                .await?
        {
            effects.record(in_transaction);
            observe_deferred(observer, migration, statement, index, total_statements);
            continue;
        }
        if let Some(deferral) = deferral.as_deref_mut()
            && let Some(node) = node
        {
            let pending = deferral.pending.len();
            deferral
                .flush_for(transaction, Some(node), caller_transaction(in_transaction))
                .await?;
            if deferral.pending.len() != pending {
                effects.record(in_transaction);
            }
        }
        ensure_lexical_settings(transaction).await?;
        let harmless_ddl = harmless_ddl(statement);
        let event_trigger_may_run = if harmless_ddl && deferral.is_some() {
            has_event_triggers(transaction).await?
                || (matches!(
                    statement.node.as_ref().and_then(|node| node.node.as_ref()),
                    Some(pg_query::NodeEnum::CreateStmt(_))
                ) && !transaction
                    .query_one(
                        "SELECT COALESCE(pg_catalog.current_setting('default_table_access_method', true), 'heap') OPERATOR(pg_catalog.=) 'heap'",
                        &[],
                    )
                    .await?
                    .get::<_, bool>(0))
        } else {
            false
        };
        let ran = run_statement(
            transaction,
            statement,
            (index, total_statements),
            migration,
            observer,
            run,
            deferral.as_deref_mut(),
            caller_transaction(in_transaction),
        )
        .await?;
        if let Some(pg_query::NodeEnum::TransactionStmt(control)) = node {
            let kind = control.kind();
            if ends_transaction(kind) {
                if in_transaction {
                    if kind == TransactionStmtKind::TransStmtCommit && effects.pending {
                        effects.record(false);
                    } else if kind == TransactionStmtKind::TransStmtPrepare {
                        effects.may_have_persisted = true;
                    }
                }
                effects.pending = false;
                in_transaction = control.chain;
                may_have_queued_triggers = false;
            } else if kind == TransactionStmtKind::TransStmtCommitPrepared {
                effects.record(false);
            } else if matches!(
                kind,
                TransactionStmtKind::TransStmtBegin | TransactionStmtKind::TransStmtStart
            ) {
                in_transaction = true;
            }
        } else if !ran || may_persist_script_effects(node) {
            // A deferred statement records metadata instead of running its SQL.
            effects.record(in_transaction);
        }
        may_have_queued_triggers |=
            ran && (event_trigger_may_run || (!harmless_ddl && may_execute_sql(statement)));
        supersede_comment(transaction, deferred_repository, statement).await?;
        ensure_lexical_settings(transaction).await?;
    }
    if !in_transaction {
        return Ok(Applied::NeedsHistoryRow);
    }
    if !history_locked {
        // A migration containing only utility statements can reach the history
        // write without taking a snapshot or locking the history relation.
        history_write
            .repository
            .lock(transaction, effects.history_wait())
            .await?;
    }
    if let Some(deferral) = deferral
        && may_have_queued_triggers
    {
        deferral.flush_before_commit(transaction).await?;
    }
    history_write
        .repository
        .insert_transaction(
            transaction,
            history_write,
            millis_i32(started.elapsed().as_millis()),
            true,
            effects.history_wait(),
        )
        .await?;
    run.interruptible(run.hooks.before_commit(migration, transaction))
        .await
        .map_err(|source| SchemalaneError::HookRefused {
            script: migration.script.clone(),
            source,
        })?;
    // The last check before COMMIT: a token that fired during the final statement or the
    // hook rolls the migration back instead of letting it commit.
    run.ensure_not_cancelled()?;
    // PostgreSQL answers COMMIT in an aborted transaction with a successful ROLLBACK
    // command tag, so a hook that handled its own SQL error and returned Ok would make the
    // run report a migration whose changes and history row are gone.
    if let Err(error) = transaction.batch_execute("SELECT 1").await {
        return Err(
            if error.code() == Some(&SqlState::IN_FAILED_SQL_TRANSACTION) {
                SchemalaneError::HookRefused {
                    script: migration.script.clone(),
                    source: "before_commit returned Ok but left the transaction aborted".into(),
                }
            } else {
                SchemalaneError::Db(error)
            },
        );
    }
    Ok(Applied::HistoryRecorded)
}

/// Index of the first statement after the last statement that ends a transaction, or 0
/// when the file never does. Only that final segment can hold the history write.
fn history_segment(statements: &[ParsedSqlStatement]) -> usize {
    statements
        .iter()
        .rposition(|statement| {
            matches!(statement.node.as_ref().and_then(|node| node.node.as_ref()),
            Some(pg_query::NodeEnum::TransactionStmt(control)) if ends_transaction(control.kind()))
        })
        .map_or(0, |index| index + 1)
}

/// True when `before_commit` has a single commit to guard in this migration: transactional
/// SQL that never ends its own transaction. A file that does not parse or resolve returns
/// true; it fails when it runs, with its own error.
pub(crate) fn has_single_commit_point(source: &MigrationSource, script: &str) -> bool {
    let MigrationSource::SqlFile { content, .. } = source else {
        return false;
    };
    let Ok(statements) = parse_sql_migration(content) else {
        return true;
    };
    match resolve_sql_transaction_mode(&statements, script) {
        Ok(SqlTransactionMode::NonTransactional) => false,
        Ok(SqlTransactionMode::Transactional) => history_segment(&statements) == 0,
        Err(_) => true,
    }
}

#[derive(Default)]
struct PrefixEffects {
    pending: bool,
    committed: bool,
    may_have_persisted: bool,
}

impl PrefixEffects {
    fn record(&mut self, in_transaction: bool) {
        if in_transaction {
            self.pending = true;
        } else {
            self.committed = true;
            self.may_have_persisted = true;
        }
    }

    fn history_wait(&self) -> LockWait {
        if self.committed {
            LockWait::AfterCommittedPrefix
        } else {
            LockWait::Bounded
        }
    }
}

fn may_persist_script_effects(node: Option<&pg_query::NodeEnum>) -> bool {
    !matches!(
        node,
        Some(
            pg_query::NodeEnum::VariableSetStmt(_)
                | pg_query::NodeEnum::VariableShowStmt(_)
                | pg_query::NodeEnum::ConstraintsSetStmt(_)
                | pg_query::NodeEnum::LockStmt(_)
                | pg_query::NodeEnum::ListenStmt(_)
                | pg_query::NodeEnum::UnlistenStmt(_)
        )
    )
}

fn caller_transaction(open: bool) -> CallerTransaction {
    if open {
        CallerTransaction::Open
    } else {
        CallerTransaction::None
    }
}

fn ends_transaction(kind: TransactionStmtKind) -> bool {
    matches!(
        kind,
        TransactionStmtKind::TransStmtCommit
            | TransactionStmtKind::TransStmtRollback
            | TransactionStmtKind::TransStmtPrepare
    )
}

fn is_snapshot_free(node: &pg_query::NodeEnum) -> bool {
    matches!(
        node,
        pg_query::NodeEnum::ConstraintsSetStmt(_)
            | pg_query::NodeEnum::VariableSetStmt(_)
            | pg_query::NodeEnum::VariableShowStmt(_)
            | pg_query::NodeEnum::LockStmt(_)
            | pg_query::NodeEnum::ListenStmt(_)
            | pg_query::NodeEnum::NotifyStmt(_)
            | pg_query::NodeEnum::UnlistenStmt(_)
            | pg_query::NodeEnum::CheckPointStmt(_)
    )
}

async fn run_without_transaction<O, H>(
    client: &mut Client,
    statements: &[ParsedSqlStatement],
    total_statements: usize,
    migration: &MigrationInfo,
    observer: &O,
    run: &RunControl<'_, H>,
    mut deferral: Option<&mut Deferral<'_>>,
) -> Result<(), SchemalaneError>
where
    O: MigrationObserver + ?Sized,
    H: MigrationHooks,
{
    for (index, statement) in statements.iter().enumerate() {
        run.ensure_not_cancelled()?;
        ensure_lexical_settings(&*client).await?;
        if let Some(deferral) = deferral.as_deref_mut()
            && deferral
                .prepare_comment(&*client, migration, index, statement)
                .await?
        {
            observe_deferred(observer, migration, statement, index, total_statements);
            continue;
        }
        if let Some(deferral) = deferral.as_deref_mut()
            && let Some(node) = statement.node.as_ref().and_then(|node| node.node.as_ref())
        {
            flush_pending_in_transaction(client, deferral, Some(node), false).await?;
        }
        ensure_lexical_settings(&*client).await?;
        run_statement(
            &*client,
            statement,
            (index, total_statements),
            migration,
            observer,
            run,
            deferral.as_deref_mut(),
            CallerTransaction::None,
        )
        .await?;
        ensure_lexical_settings(&*client).await?;
    }
    Ok(())
}

// These forms have no expressions or extension hooks that execute user SQL.
// Event triggers are checked separately before execution.
fn harmless_ddl(statement: &ParsedSqlStatement) -> bool {
    use pg_query::NodeEnum;
    match statement.node.as_ref().and_then(|node| node.node.as_ref()) {
        Some(NodeEnum::CreateEnumStmt(_)) => true,
        Some(NodeEnum::CreateStmt(table)) => {
            table.inh_relations.is_empty()
                && table.partbound.is_none()
                && table.partspec.is_none()
                && table.of_typename.is_none()
                && table.constraints.is_empty()
                && table.nnconstraints.is_empty()
                && table.options.is_empty()
                && table.access_method.is_empty()
                && table.table_elts.iter().all(|element| {
                    let Some(NodeEnum::ColumnDef(column)) = element.node.as_ref() else {
                        return false;
                    };
                    let Some(ty) = &column.type_name else {
                        return false;
                    };
                    let names: Vec<&str> = ty
                        .names
                        .iter()
                        .filter_map(|name| match name.node.as_ref() {
                            Some(NodeEnum::String(name)) => Some(name.sval.as_str()),
                            _ => None,
                        })
                        .collect();
                    names.len() == ty.names.len()
                        && matches!(
                            names.as_slice(),
                            [
                                "pg_catalog",
                                "int2" | "int4" | "int8" | "bool" | "uuid" | "bytea"
                            ]
                        )
                        && ty.typmods.is_empty()
                        && ty.array_bounds.is_empty()
                        && column.raw_default.is_none()
                        && column.cooked_default.is_none()
                        && column.identity.is_empty()
                        && column.generated.is_empty()
                        && column.constraints.is_empty()
                        && column.coll_clause.is_none()
                        && column.fdwoptions.is_empty()
                        && column.compression.is_empty()
                })
        }
        Some(NodeEnum::CreateTrigStmt(trigger)) => {
            !trigger.replace
                && !trigger.isconstraint
                && !trigger.deferrable
                && !trigger.initdeferred
                && trigger.timing == 2
                && trigger.events == 16
                && trigger.columns.is_empty()
                && trigger.when_clause.is_none()
                && trigger.transition_rels.is_empty()
                && trigger.constrrel.is_none()
        }
        _ => false,
    }
}

/// Executes one statement, or records it in the deferred set when a deferral is active.
#[allow(clippy::too_many_arguments)] // Statement, position, run context and deferral.
async fn run_statement<E, O, H>(
    executor: &E,
    statement: &ParsedSqlStatement,
    position: (usize, usize),
    migration: &MigrationInfo,
    observer: &O,
    run: &RunControl<'_, H>,
    mut deferral: Option<&mut Deferral<'_>>,
    transaction: CallerTransaction,
) -> Result<bool, SchemalaneError>
where
    E: BatchExec + GenericClient,
    O: MigrationObserver + ?Sized,
    H: MigrationHooks,
{
    let (index, total_statements) = position;
    let sql = if let Some(deferral) = deferral.as_mut() {
        match deferral
            .prepare(executor, migration, index, statement, transaction)
            .await?
        {
            Prepared::Run(sql) => sql,
            Prepared::Deferred => {
                observe_deferred(observer, migration, statement, index, total_statements);
                return Ok(false);
            }
        }
    } else {
        statement.sql.clone()
    };
    run.interruptible(execute_statement(
        executor,
        &sql,
        statement.source_line,
        index,
        total_statements,
        migration,
        observer,
        run,
    ))
    .await?;
    if let Some(deferral) = deferral {
        deferral.commit_awaiting(executor, transaction).await?;
    }
    Ok(true)
}

// Only statements that cannot invoke user SQL or queue triggers are exempt.
// Unknown and expression-bearing statements must remain conservative.
fn may_execute_sql(statement: &ParsedSqlStatement) -> bool {
    !matches!(
        statement.node.as_ref().and_then(|node| node.node.as_ref()),
        Some(
            pg_query::NodeEnum::VariableShowStmt(_)
                | pg_query::NodeEnum::LockStmt(_)
                | pg_query::NodeEnum::ListenStmt(_)
                | pg_query::NodeEnum::NotifyStmt(_)
                | pg_query::NodeEnum::UnlistenStmt(_)
        )
    )
}

fn observe_deferred(
    observer: &(impl MigrationObserver + ?Sized),
    migration: &MigrationInfo,
    statement: &ParsedSqlStatement,
    index: usize,
    total_statements: usize,
) {
    observer.on_sql_statement_deferred(&SqlStatementDeferred {
        migration: migration.clone(),
        statement_index: index + 1,
        total_statements,
        statement: statement.sql.clone(),
        source_line: Some(statement.source_line),
    });
}

trait BatchExec {
    async fn batch(&self, sql: &str) -> Result<(), tokio_postgres::Error>;
}

impl BatchExec for Client {
    async fn batch(&self, sql: &str) -> Result<(), tokio_postgres::Error> {
        self.batch_execute(sql).await
    }
}

impl BatchExec for Transaction<'_> {
    async fn batch(&self, sql: &str) -> Result<(), tokio_postgres::Error> {
        self.batch_execute(sql).await
    }
}

#[allow(clippy::too_many_arguments)] // Statement, position and run context.
async fn execute_statement<E, O, H>(
    executor: &E,
    sql: &str,
    source_line: u64,
    index: usize,
    total_statements: usize,
    migration: &MigrationInfo,
    observer: &O,
    run: &RunControl<'_, H>,
) -> Result<(), SchemalaneError>
where
    E: BatchExec,
    O: MigrationObserver + ?Sized,
    H: MigrationHooks,
{
    let source_line = Some(source_line);
    observer.on_sql_statement_start(&SqlStatementStarted {
        migration: migration.clone(),
        statement_index: index + 1,
        total_statements,
        statement: sql.to_owned(),
        source_line,
    });
    let started = Instant::now();
    let failed = |error: String| SqlStatementFailed {
        migration: migration.clone(),
        statement_index: index + 1,
        total_statements,
        statement: sql.to_owned(),
        execution_time_ms: millis_i32(started.elapsed().as_millis()),
        error,
        source_line,
    };
    // The start callback may have fired the token, and the checks before it cannot see
    // that. The statement is not sent after the token fired; the started event still gets
    // its closing event.
    if let Err(cancelled) = run.ensure_not_cancelled() {
        observer.on_sql_statement_failed(&failed(cancelled.to_string()));
        return Err(cancelled);
    }
    match executor.batch(sql).await {
        Ok(()) => {
            observer.on_sql_statement_finish(&SqlStatementFinished {
                migration: migration.clone(),
                statement_index: index + 1,
                total_statements,
                statement: sql.to_owned(),
                execution_time_ms: millis_i32(started.elapsed().as_millis()),
                source_line,
            });
            Ok(())
        }
        Err(error) => {
            observer.on_sql_statement_failed(&failed(error.to_string()));
            Err(SchemalaneError::Db(error))
        }
    }
}

/// Rust migrations use raw BEGIN/COMMIT because their public executor future borrows `&Client`;
/// the typed transaction API requires `&mut Client` for the same lifetime. Best-effort rollback
/// is deliberate: if it fails, dropping the detached session aborts the transaction server-side.
pub(crate) async fn execute_rust_migration<H: MigrationHooks>(
    client: &mut Client,
    migration: &RustMigrationExecutor,
    run: &RunControl<'_, H>,
    deferral: Option<&mut Deferral<'_>>,
) -> Result<(), ExecutionFailure> {
    if let Some(deferral) = deferral {
        flush_pending_in_transaction(client, deferral, None, true)
            .await
            .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    }
    // The checks in the run loop come before the started event, whose observer can fire the
    // token; nothing of this migration has run yet, so it leaves no row.
    run.ensure_not_cancelled()
        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    if migration.transaction_mode() == RustTransactionMode::NoTransaction {
        return run
            .interruptible(migration.up(client))
            .await
            .map_err(|error| execution_failed(FailureKind::NonTransactional, error));
    }
    client
        .batch_execute("BEGIN")
        .await
        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    if let Err(error) = run.interruptible(migration.up(client)).await {
        let kind = rust_failure_kind(client).await;
        let _ = client.batch_execute("ROLLBACK").await;
        return Err(execution_failed(kind, error));
    }
    // PostgreSQL responds to COMMIT in an aborted transaction with a successful
    // ROLLBACK command tag, which batch_execute does not expose. Check the
    // transaction before committing so a swallowed SQL error cannot be logged
    // as a successful migration.
    if let Err(error) = run.ensure_not_cancelled() {
        // The executor may have committed its own work before it returned Ok.
        let kind = rust_failure_kind(client).await;
        let _ = client.batch_execute("ROLLBACK").await;
        return Err(execution_failed(kind, error));
    }
    if let Err(error) = client.batch_execute("SELECT 1").await {
        let _ = client.batch_execute("ROLLBACK").await;
        return Err(execution_failed(FailureKind::RolledBack, error));
    }
    if let Err(error) = client.batch_execute("COMMIT").await {
        let _ = client.batch_execute("ROLLBACK").await;
        return Err(execution_failed(FailureKind::RolledBack, error));
    }
    Ok(())
}

/// What a Rust migration that stopped inside its transaction left behind. The migration's
/// own code may have ended the transaction, so ask the server; `transaction_is_open`
/// repeats a probe that a cancel hit. An open (or aborted) transaction is rolled back
/// whole; anything else may hold committed work that a retry would repeat.
async fn rust_failure_kind(client: &Client) -> FailureKind {
    if matches!(transaction_is_open(client).await, Ok(true)) {
        FailureKind::RolledBack
    } else {
        FailureKind::NonTransactional
    }
}

async fn flush_pending_in_transaction(
    client: &mut Client,
    deferral: &mut Deferral<'_>,
    node: Option<&pg_query::NodeEnum>,
    read_write: bool,
) -> Result<(), SchemalaneError> {
    if deferral.pending.is_empty() {
        return Ok(());
    }
    let transaction = if read_write {
        client.build_transaction().read_only(false).start().await?
    } else {
        client.transaction().await?
    };
    if let Err(error) = deferral
        .flush_for(&transaction, node, CallerTransaction::Open)
        .await
    {
        let _ = transaction.rollback().await;
        return Err(error);
    }
    transaction.commit().await?;
    Ok(())
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "guarded by the preceding bounds check"
)]
pub(crate) const fn millis_i32(millis: u128) -> i32 {
    if millis > i32::MAX as u128 {
        i32::MAX
    } else {
        millis as i32
    }
}
