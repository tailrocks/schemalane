use std::time::Instant;

use tokio_postgres::{Client, GenericClient, Transaction};

use crate::deferred::{
    Deferral, DeferredRepository, Prepared, has_event_triggers, supersede_comment,
};

use crate::history::HistoryWrite;
use crate::sql_analysis::{
    ParsedSqlStatement, SqlTransactionMode, ensure_lexical_settings, parse_sql_migration,
    resolve_sql_transaction_mode,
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

pub(crate) async fn execute_sql_migration<O>(
    client: &mut Client,
    sql: &str,
    migration: &MigrationInfo,
    observer: &O,
    history_write: &HistoryWrite<'_>,
    deferred_repository: &DeferredRepository,
    deferral: Option<&mut Deferral<'_>>,
) -> Result<Applied, ExecutionFailure>
where
    O: MigrationObserver + ?Sized,
{
    let started = Instant::now();
    ensure_lexical_settings(client)
        .await
        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    let statements = parse_sql_migration(sql)
        .map_err(|error| execution_failed(FailureKind::ClientParse, error))?;
    if statements.iter().any(|statement| {
        matches!(statement.node.as_ref().and_then(|node| node.node.as_ref()),
            Some(pg_query::NodeEnum::VariableSetStmt(set)) if set.name == "TRANSACTION SNAPSHOT")
    }) {
        return Err(ExecutionFailure::before_begin(SchemalaneError::Validation(format!(
            "{} imports a transaction snapshot. Remove SET TRANSACTION SNAPSHOT so history validation can see current PostgreSQL catalog state",
            migration.script
        ))));
    }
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
                deferral,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)] // The transaction body needs the same context the caller already holds.
async fn execute_transactional<O>(
    client: &mut Client,
    statements: &[ParsedSqlStatement],
    total_statements: usize,
    migration: &MigrationInfo,
    observer: &O,
    history_write: &HistoryWrite<'_>,
    deferred_repository: &DeferredRepository,
    mut deferral: Option<&mut Deferral<'_>>,
    started: Instant,
) -> Result<Applied, ExecutionFailure>
where
    O: MigrationObserver + ?Sized,
{
    // Entries here belong to earlier migrations. Materialize constraints needed
    // by leading utility statements before opening this migration's transaction,
    // so their catalog work cannot take its first snapshot.
    if let Some(deferral) = deferral.as_deref_mut() {
        for statement in statements {
            let Some(node) = statement.node.as_ref().and_then(|node| node.node.as_ref()) else {
                break;
            };
            match node {
                pg_query::NodeEnum::ConstraintsSetStmt(_) => {
                    flush_pending_in_transaction(client, deferral, Some(node), true)
                        .await
                        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
                }
                pg_query::NodeEnum::VariableSetStmt(_)
                | pg_query::NodeEnum::VariableShowStmt(_)
                | pg_query::NodeEnum::LockStmt(_)
                | pg_query::NodeEnum::ListenStmt(_)
                | pg_query::NodeEnum::NotifyStmt(_)
                | pg_query::NodeEnum::UnlistenStmt(_)
                | pg_query::NodeEnum::CheckPointStmt(_) => {}
                _ => break,
            }
        }
    }
    let transaction = client
        .transaction()
        .await
        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    let executed = run_open_transaction(
        &transaction,
        statements,
        total_statements,
        migration,
        observer,
        history_write,
        deferred_repository,
        deferral,
        started,
    )
    .await;
    match executed {
        Ok(()) => match transaction.commit().await {
            Ok(()) => Ok(Applied::HistoryRecorded),
            Err(error) => {
                let _ = client.batch_execute("ROLLBACK").await;
                Err(execution_failed(FailureKind::RolledBack, error))
            }
        },
        Err(error) => {
            let kind = if owns_migration_transaction(&transaction).await {
                FailureKind::RolledBack
            } else {
                FailureKind::NonTransactional
            };
            let _ = transaction.rollback().await;
            Err(execution_failed(kind, error))
        }
    }
}

async fn execute_nontransactional<O>(
    client: &mut Client,
    statements: &[ParsedSqlStatement],
    total_statements: usize,
    migration: &MigrationInfo,
    observer: &O,
    deferral: Option<&mut Deferral<'_>>,
) -> Result<Applied, ExecutionFailure>
where
    O: MigrationObserver + ?Sized,
{
    run_without_transaction(
        client,
        statements,
        total_statements,
        migration,
        observer,
        deferral,
    )
    .await
    .map(|()| Applied::NeedsHistoryRow)
    .map_err(|error| execution_failed(FailureKind::NonTransactional, error))
}

#[allow(clippy::too_many_arguments)] // Same run context as the transactional body, minus the client owner.
async fn run_open_transaction<O>(
    transaction: &Transaction<'_>,
    statements: &[ParsedSqlStatement],
    total_statements: usize,
    migration: &MigrationInfo,
    observer: &O,
    history_write: &HistoryWrite<'_>,
    deferred_repository: &DeferredRepository,
    mut deferral: Option<&mut Deferral<'_>>,
    started: Instant,
) -> Result<(), SchemalaneError>
where
    O: MigrationObserver + ?Sized,
{
    let mut may_have_queued_triggers = false;
    let mut history_locked = false;
    for (index, statement) in statements.iter().enumerate() {
        ensure_lexical_settings(transaction).await?;
        // A migration may choose REPEATABLE READ or SERIALIZABLE. Lock before
        // the first snapshot so the final catalog check cannot see older DDL.
        // Leave leading utilities free to set the transaction characteristics.
        if !history_locked
            && !matches!(
                statement.node.as_ref().and_then(|node| node.node.as_ref()),
                Some(
                    pg_query::NodeEnum::ConstraintsSetStmt(_)
                        | pg_query::NodeEnum::VariableSetStmt(_)
                        | pg_query::NodeEnum::VariableShowStmt(_)
                        | pg_query::NodeEnum::LockStmt(_)
                        | pg_query::NodeEnum::ListenStmt(_)
                        | pg_query::NodeEnum::NotifyStmt(_)
                        | pg_query::NodeEnum::UnlistenStmt(_)
                        | pg_query::NodeEnum::CheckPointStmt(_)
                )
            )
        {
            history_write.repository.lock(transaction).await?;
            history_locked = true;
        }
        if let Some(deferral) = deferral.as_deref_mut()
            && deferral
                .prepare_comment(transaction, migration, index, statement)
                .await?
        {
            observe_deferred(observer, migration, statement, index, total_statements);
            continue;
        }
        if let Some(deferral) = deferral.as_deref_mut()
            && let Some(node) = statement.node.as_ref().and_then(|node| node.node.as_ref())
        {
            deferral.flush_for(transaction, Some(node)).await?;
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
                        "SELECT COALESCE(pg_catalog.current_setting('default_table_access_method', true), 'heap') = 'heap'",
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
            deferral.as_deref_mut(),
            true,
        )
        .await?;
        may_have_queued_triggers |=
            ran && (event_trigger_may_run || (!harmless_ddl && may_execute_sql(statement)));
        supersede_comment(transaction, deferred_repository, statement).await?;
        ensure_lexical_settings(transaction).await?;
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
        )
        .await?;
    Ok(())
}

async fn run_without_transaction<O>(
    client: &mut Client,
    statements: &[ParsedSqlStatement],
    total_statements: usize,
    migration: &MigrationInfo,
    observer: &O,
    mut deferral: Option<&mut Deferral<'_>>,
) -> Result<(), SchemalaneError>
where
    O: MigrationObserver + ?Sized,
{
    for (index, statement) in statements.iter().enumerate() {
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
            deferral.as_deref_mut(),
            false,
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
async fn run_statement<E, O>(
    executor: &E,
    statement: &ParsedSqlStatement,
    position: (usize, usize),
    migration: &MigrationInfo,
    observer: &O,
    deferral: Option<&mut Deferral<'_>>,
    local: bool,
) -> Result<bool, SchemalaneError>
where
    E: BatchExec + GenericClient,
    O: MigrationObserver + ?Sized,
{
    let (index, total_statements) = position;
    let sql = match deferral {
        Some(deferral) => match deferral
            .prepare(executor, migration, index, statement, local)
            .await?
        {
            Prepared::Run(sql) => sql,
            Prepared::Deferred => {
                observe_deferred(observer, migration, statement, index, total_statements);
                return Ok(false);
            }
        },
        None => statement.sql.clone(),
    };
    execute_statement(
        executor,
        &sql,
        statement.source_line,
        index,
        total_statements,
        migration,
        observer,
    )
    .await
    .map(|()| true)
    .map_err(SchemalaneError::Db)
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

async fn execute_statement<E, O>(
    executor: &E,
    sql: &str,
    source_line: u64,
    index: usize,
    total_statements: usize,
    migration: &MigrationInfo,
    observer: &O,
) -> Result<(), tokio_postgres::Error>
where
    E: BatchExec,
    O: MigrationObserver + ?Sized,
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
            observer.on_sql_statement_failed(&SqlStatementFailed {
                migration: migration.clone(),
                statement_index: index + 1,
                total_statements,
                statement: sql.to_owned(),
                execution_time_ms: millis_i32(started.elapsed().as_millis()),
                error: error.to_string(),
                source_line,
            });
            Err(error)
        }
    }
}

/// Rust migrations use raw BEGIN/COMMIT because their public executor future borrows `&Client`;
/// the typed transaction API requires `&mut Client` for the same lifetime. Best-effort rollback
/// is deliberate: if it fails, dropping the detached session aborts the transaction server-side.
pub(crate) async fn execute_rust_migration(
    client: &mut Client,
    migration: &RustMigrationExecutor,
    deferral: Option<&mut Deferral<'_>>,
) -> Result<(), ExecutionFailure> {
    if let Some(deferral) = deferral {
        flush_pending_in_transaction(client, deferral, None, true)
            .await
            .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    }
    if migration.transaction_mode() == RustTransactionMode::NoTransaction {
        return migration
            .up(client)
            .await
            .map_err(|error| execution_failed(FailureKind::NonTransactional, error));
    }
    client
        .batch_execute("BEGIN")
        .await
        .map_err(|error| execution_failed(FailureKind::BeforeBegin, error))?;
    if let Err(error) = migration.up(client).await {
        let kind = if owns_migration_transaction(&*client).await {
            FailureKind::RolledBack
        } else {
            FailureKind::NonTransactional
        };
        let _ = client.batch_execute("ROLLBACK").await;
        return Err(execution_failed(kind, error));
    }
    if let Err(error) = client.batch_execute("COMMIT").await {
        let _ = client.batch_execute("ROLLBACK").await;
        return Err(execution_failed(FailureKind::RolledBack, error));
    }
    Ok(())
}

/// True when the transaction opened for this migration is still current.
///
/// Called only after a failure. A query before the migration body would take a
/// snapshot, and `SET TRANSACTION` must be that transaction's first command.
/// An aborted transaction answers `25P02`. This uses the simple protocol: one
/// extended-protocol statement is several messages, so its timestamps differ
/// even when that statement started the transaction.
async fn owns_migration_transaction(client: &impl GenericClient) -> bool {
    match client
        .simple_query("SELECT transaction_timestamp() IS DISTINCT FROM statement_timestamp()")
        .await
    {
        Ok(messages) => messages.iter().any(|message| {
            matches!(
                message,
                tokio_postgres::SimpleQueryMessage::Row(row) if row.get(0) == Some("t")
            )
        }),
        Err(error) => {
            error.code() == Some(&tokio_postgres::error::SqlState::IN_FAILED_SQL_TRANSACTION)
        }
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
    if let Err(error) = deferral.flush_for(&transaction, node).await {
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
