use std::time::Instant;

use tokio_postgres::{Client, GenericClient, Transaction};

use crate::deferred::{Deferral, DeferredRepository, Prepared, supersede_comment};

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

pub(crate) async fn execute_sql_migration<O>(
    client: &mut Client,
    sql: &str,
    migration: &MigrationInfo,
    observer: &O,
    history_write: &HistoryWrite<'_>,
    deferred_repository: &DeferredRepository,
    mut deferral: Option<&mut Deferral<'_>>,
) -> Result<Applied, SchemalaneError>
where
    O: MigrationObserver + ?Sized,
{
    let started = Instant::now();
    ensure_lexical_settings(client).await?;
    let statements = parse_sql_migration(sql)?;
    let total_statements = statements.len();
    match resolve_sql_transaction_mode(&statements, &migration.script)? {
        SqlTransactionMode::Transactional => {
            // Entries here belong to earlier migrations. Materialize constraints needed
            // by leading utility statements before opening this migration's transaction,
            // so their catalog work cannot take its first snapshot.
            if let Some(deferral) = deferral.as_deref_mut() {
                for statement in &statements {
                    let Some(node) = statement.node.as_ref().and_then(|node| node.node.as_ref())
                    else {
                        break;
                    };
                    match node {
                        pg_query::NodeEnum::ConstraintsSetStmt(_) => {
                            flush_pending_in_transaction(client, deferral, Some(node), true)
                                .await?;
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
            let transaction = client.transaction().await?;
            let mut may_have_queued_triggers = false;
            for (index, statement) in statements.iter().enumerate() {
                ensure_lexical_settings(&transaction).await?;
                if let Some(deferral) = deferral.as_deref_mut()
                    && deferral
                        .prepare_comment(&transaction, migration, index, statement)
                        .await?
                {
                    observe_deferred(observer, migration, statement, index, total_statements);
                    continue;
                }
                if let Some(deferral) = deferral.as_deref_mut()
                    && let Some(node) = statement.node.as_ref().and_then(|node| node.node.as_ref())
                    && let Err(error) = deferral.flush_for(&transaction, Some(node)).await
                {
                    let _ = transaction.rollback().await;
                    return Err(error);
                }
                ensure_lexical_settings(&transaction).await?;
                let ran = match run_statement(
                    &transaction,
                    statement,
                    (index, total_statements),
                    migration,
                    observer,
                    deferral.as_deref_mut(),
                    true,
                )
                .await
                {
                    Ok(ran) => ran,
                    Err(error) => {
                        let _ = transaction.rollback().await;
                        return Err(error);
                    }
                };
                may_have_queued_triggers |= ran && may_execute_sql(statement);
                supersede_comment(&transaction, deferred_repository, statement).await?;
                ensure_lexical_settings(&transaction).await?;
            }
            if may_have_queued_triggers && let Some(deferral) = deferral {
                deferral.flush_before_commit(&transaction).await?;
            }
            history_write
                .repository
                .insert_transaction(
                    &transaction,
                    history_write,
                    millis_i32(started.elapsed().as_millis()),
                )
                .await?;
            transaction.commit().await?;
            Ok(Applied::HistoryRecorded)
        }
        SqlTransactionMode::NonTransactional => {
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
            Ok(Applied::NeedsHistoryRow)
        }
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
) -> Result<(), SchemalaneError> {
    if let Some(deferral) = deferral {
        flush_pending_in_transaction(client, deferral, None, true).await?;
    }
    if migration.transaction_mode() == RustTransactionMode::NoTransaction {
        return Ok(migration.up(client).await?);
    }
    client.batch_execute("BEGIN").await?;
    let result = async {
        migration.up(client).await?;
        Ok(())
    }
    .await;
    if result.is_ok() {
        client.batch_execute("COMMIT").await?;
    } else {
        let _ = client.batch_execute("ROLLBACK").await;
    }
    result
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
