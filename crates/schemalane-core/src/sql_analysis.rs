use pg_query::protobuf;

use crate::SchemalaneError;

/// Check after executing the migration body. Checking earlier can take the
/// migration's first snapshot before a leading SET TRANSACTION statement.
///
/// A probe that a cancel request hit (`query_canceled`) did nothing, so it runs once more:
/// the cancelled probe aborted an open transaction, which the second probe reports as open.
pub(crate) async fn transaction_is_open(
    client: &impl tokio_postgres::GenericClient,
) -> Result<bool, SchemalaneError> {
    use tokio_postgres::error::SqlState;
    // A single simple-protocol statement gets equal timestamps when it starts
    // its own transaction. An already aborted transaction returns 25P02.
    const PROBE: &str = "SELECT pg_catalog.transaction_timestamp() OPERATOR(pg_catalog.<>) pg_catalog.statement_timestamp()";
    let mut result = client.simple_query(PROBE).await;
    if matches!(&result, Err(error) if error.code() == Some(&SqlState::QUERY_CANCELED)) {
        result = client.simple_query(PROBE).await;
    }
    match result {
        Ok(messages) => match messages.iter().find_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0),
            _ => None,
        }) {
            Some("t") => Ok(true),
            Some("f") => Ok(false),
            _ => Err(SchemalaneError::Internal(
                "could not determine the connection's transaction state".to_owned(),
            )),
        },
        Err(error) if error.code() == Some(&SqlState::IN_FAILED_SQL_TRANSACTION) => Ok(true),
        Err(error) => Err(error.into()),
    }
}

pub(crate) async fn ensure_lexical_settings(
    client: &impl tokio_postgres::GenericClient,
) -> Result<(), SchemalaneError> {
    let messages = client
        .simple_query(
            "SHOW standard_conforming_strings; SHOW backslash_quote; SHOW client_encoding",
        )
        .await?;
    let values: Vec<_> = messages
        .iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0),
            _ => None,
        })
        .collect();
    let [strings, quote, encoding] = values.as_slice() else {
        return Err(SchemalaneError::Internal(
            "could not read SQL lexical settings".to_owned(),
        ));
    };
    if *strings != "on" || *quote != "safe_encoding" || *encoding != "UTF8" {
        return Err(SchemalaneError::Validation(format!(
            "unsupported SQL lexical settings: standard_conforming_strings={strings}, backslash_quote={quote}, client_encoding={encoding}; expected on, safe_encoding, and UTF8"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SqlTransactionMode {
    Transactional,
    NonTransactional,
}

pub(crate) struct ParsedSqlStatement {
    pub(crate) sql: String,
    pub(crate) source_line: u64,
    pub(crate) node: Option<protobuf::Node>,
}

pub(crate) fn parse_sql_migration(sql: &str) -> Result<Vec<ParsedSqlStatement>, SchemalaneError> {
    let stmts = pg_query::split_with_parser(sql).map_err(|err| {
        SchemalaneError::Validation(format!("failed to split SQL migration: {err}"))
    })?;
    let mut result = Vec::with_capacity(stmts.len());
    for stmt_sql in stmts {
        let trimmed = stmt_sql.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed = pg_query::parse(trimmed, 0).map_err(|err| {
            SchemalaneError::Validation(format!("failed to parse SQL statement: {err}"))
        })?;
        let source_line = offset_to_line(sql, trimmed);
        let node = parsed
            .protobuf
            .stmts
            .into_iter()
            .next()
            .and_then(|raw_stmt| raw_stmt.stmt.map(|node| *node));
        result.push(ParsedSqlStatement {
            sql: trimmed.to_owned(),
            source_line,
            node,
        });
    }
    Ok(result)
}

fn offset_to_line(full_sql: &str, stmt_slice: &str) -> u64 {
    let offset = stmt_slice.as_ptr() as usize - full_sql.as_ptr() as usize;
    let prefix = &full_sql[..offset.min(full_sql.len())];
    (prefix
        .chars()
        .filter(|&character| character == '\n')
        .count()
        + 1) as u64
}

fn reindex_concurrently_enabled(option: &protobuf::DefElem) -> Result<bool, SchemalaneError> {
    use protobuf::{a_const::Val, node::Node};

    if option.defname != "concurrently" {
        return Ok(false);
    }
    let Some(argument) = option.arg.as_deref() else {
        return Ok(true);
    };
    let invalid = || {
        SchemalaneError::Validation(format!(
            "invalid value for REINDEX CONCURRENTLY option: {}",
            argument
                .node
                .as_ref()
                .map_or("unknown value", |_| "unsupported value")
        ))
    };
    match argument.node.as_ref() {
        Some(Node::Boolean(value)) => Ok(value.boolval),
        Some(Node::Integer(value)) => match value.ival {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(invalid()),
        },
        Some(Node::String(value)) => match value.sval.to_ascii_lowercase().as_str() {
            "true" | "on" => Ok(true),
            "false" | "off" => Ok(false),
            _ => Err(invalid()),
        },
        Some(Node::AConst(value)) => match value.val.as_ref() {
            Some(Val::Boolval(value)) => Ok(value.boolval),
            Some(Val::Ival(value)) => match value.ival {
                0 => Ok(false),
                1 => Ok(true),
                _ => Err(invalid()),
            },
            Some(Val::Sval(value)) => match value.sval.to_ascii_lowercase().as_str() {
                "true" | "on" => Ok(true),
                "false" | "off" => Ok(false),
                _ => Err(invalid()),
            },
            _ => Err(invalid()),
        },
        _ => Err(invalid()),
    }
}

pub(crate) fn is_non_transactional(stmt: &ParsedSqlStatement) -> Result<bool, SchemalaneError> {
    use protobuf::node::Node;

    let Some(node) = &stmt.node else {
        return Ok(false);
    };
    let Some(node_inner) = &node.node else {
        return Ok(false);
    };
    Ok(match node_inner {
        Node::IndexStmt(index) => index.concurrent,
        Node::DropStmt(drop) => drop.concurrent,
        Node::VacuumStmt(vacuum) => vacuum.is_vacuumcmd,
        Node::ReindexStmt(reindex) => {
            let kind = reindex.kind;
            let mut concurrently = false;
            for param in &reindex.params {
                if let Some(Node::DefElem(option)) = param.node.as_ref()
                    && option.defname == "concurrently"
                {
                    concurrently = reindex_concurrently_enabled(option)?;
                }
            }
            if kind == protobuf::ReindexObjectType::ReindexObjectSchema as i32
                || kind == protobuf::ReindexObjectType::ReindexObjectDatabase as i32
                || kind == protobuf::ReindexObjectType::ReindexObjectSystem as i32
            {
                true
            } else {
                concurrently
            }
        }
        Node::DiscardStmt(discard) => discard.target == protobuf::DiscardMode::DiscardAll as i32,
        Node::AlterSystemStmt(_)
        | Node::CreatedbStmt(_)
        | Node::CreateTableSpaceStmt(_)
        | Node::CreateSubscriptionStmt(_)
        | Node::DropdbStmt(_)
        | Node::DropTableSpaceStmt(_)
        | Node::DropSubscriptionStmt(_) => true,
        _ => false,
    })
}

pub(crate) fn resolve_sql_transaction_mode(
    statements: &[ParsedSqlStatement],
    script: &str,
) -> Result<SqlTransactionMode, SchemalaneError> {
    let mut first_transactional_line = None;
    let mut first_non_transactional_line = None;
    for statement in statements {
        if matches!(statement.node.as_ref().and_then(|node| node.node.as_ref()),
            Some(pg_query::NodeEnum::VariableSetStmt(set)) if set.name == "TRANSACTION SNAPSHOT")
        {
            return Err(SchemalaneError::Validation(format!(
                "{script} imports a transaction snapshot. Remove SET TRANSACTION SNAPSHOT so history validation can see current PostgreSQL catalog state"
            )));
        }
        let slot = if is_non_transactional(statement)? {
            &mut first_non_transactional_line
        } else {
            &mut first_transactional_line
        };
        slot.get_or_insert(statement.source_line);
    }
    if let (Some(transactional), Some(non_transactional)) =
        (first_transactional_line, first_non_transactional_line)
    {
        return Err(SchemalaneError::MixedStatements {
            script: script.to_owned(),
            line: if transactional < non_transactional {
                non_transactional
            } else {
                transactional
            },
        });
    }
    Ok(if first_non_transactional_line.is_some() {
        SqlTransactionMode::NonTransactional
    } else {
        SqlTransactionMode::Transactional
    })
}

#[cfg(test)]
mod tests {
    use super::{SqlTransactionMode, parse_sql_migration, resolve_sql_transaction_mode};

    #[test]
    fn reindex_index_concurrently_is_non_transactional() {
        let sql = "REINDEX (CONCURRENTLY) INDEX public.idx_wallets_address;";
        let statements = parse_sql_migration(sql).expect("parse");

        assert_eq!(
            resolve_sql_transaction_mode(&statements, "V1__reindex.sql").expect("resolve"),
            SqlTransactionMode::NonTransactional
        );
    }

    #[test]
    fn reindex_index_concurrently_false_values_are_transactional() {
        for sql in [
            "REINDEX (CONCURRENTLY false) INDEX public.i;",
            "REINDEX (CONCURRENTLY off) INDEX public.i;",
            "REINDEX (CONCURRENTLY 0) INDEX public.i;",
        ] {
            assert_transaction_mode(sql, SqlTransactionMode::Transactional);
        }
    }

    #[test]
    fn reindex_index_concurrently_integer_one_is_non_transactional() {
        assert_transaction_mode(
            "REINDEX (CONCURRENTLY 1) INDEX public.i;",
            SqlTransactionMode::NonTransactional,
        );
    }

    #[test]
    fn reindex_index_concurrently_true_values_are_non_transactional() {
        for sql in [
            "REINDEX (CONCURRENTLY true) INDEX public.i;",
            "REINDEX (CONCURRENTLY on) INDEX public.i;",
        ] {
            assert_transaction_mode(sql, SqlTransactionMode::NonTransactional);
        }
    }

    #[test]
    fn reindex_index_concurrently_rejects_invalid_values() {
        for sql in [
            "REINDEX (CONCURRENTLY 2) INDEX public.i;",
            "REINDEX (CONCURRENTLY 'yes') INDEX public.i;",
        ] {
            let statements = parse_sql_migration(sql).expect("parse");
            assert!(matches!(
                resolve_sql_transaction_mode(&statements, "V1__reindex.sql"),
                Err(crate::SchemalaneError::Validation(_))
            ));
        }
    }

    #[test]
    fn reindex_index_concurrently_uses_last_option_value() {
        assert_transaction_mode(
            "REINDEX (CONCURRENTLY true, CONCURRENTLY false) INDEX public.i;",
            SqlTransactionMode::Transactional,
        );
        assert_transaction_mode(
            "REINDEX (CONCURRENTLY false, CONCURRENTLY true) INDEX public.i;",
            SqlTransactionMode::NonTransactional,
        );
    }

    #[test]
    fn reindex_index_concurrently_validates_every_option() {
        // An invalid value is rejected wherever it appears, so neither a
        // first-only nor a last-only validator passes this test.
        for sql in [
            "REINDEX (CONCURRENTLY true, CONCURRENTLY 2) INDEX public.i;",
            "REINDEX (CONCURRENTLY 2, CONCURRENTLY true) INDEX public.i;",
        ] {
            let statements = parse_sql_migration(sql).expect("parse");
            assert!(
                matches!(
                    resolve_sql_transaction_mode(&statements, "V1__reindex.sql"),
                    Err(crate::SchemalaneError::Validation(_))
                ),
                "{sql}"
            );
        }
    }

    #[test]
    fn reindex_schema_and_database_validate_concurrently_values() {
        for sql in [
            "REINDEX (CONCURRENTLY 2) SCHEMA public;",
            "REINDEX (CONCURRENTLY yes) DATABASE d;",
        ] {
            let statements = parse_sql_migration(sql).expect("parse");
            assert!(matches!(
                resolve_sql_transaction_mode(&statements, "V1__reindex.sql"),
                Err(crate::SchemalaneError::Validation(_))
            ));
        }
    }

    #[test]
    fn reindex_schema_and_database_remain_non_transactional() {
        for sql in [
            "REINDEX SCHEMA public;",
            "REINDEX (CONCURRENTLY false) SCHEMA public;",
        ] {
            assert_transaction_mode(sql, SqlTransactionMode::NonTransactional);
        }
    }

    #[test]
    fn reindex_concurrently_table_is_non_transactional() {
        assert_transaction_mode(
            "REINDEX (CONCURRENTLY) TABLE public.t;",
            SqlTransactionMode::NonTransactional,
        );
    }

    #[test]
    fn reindex_verbose_index_is_transactional() {
        assert_transaction_mode(
            "REINDEX (VERBOSE) INDEX public.i;",
            SqlTransactionMode::Transactional,
        );
    }

    #[test]
    fn reindex_verbose_table_is_transactional() {
        assert_transaction_mode(
            "REINDEX (VERBOSE) TABLE public.t;",
            SqlTransactionMode::Transactional,
        );
    }

    #[test]
    fn reindex_verbose_concurrently_index_is_non_transactional() {
        assert_transaction_mode(
            "REINDEX (VERBOSE, CONCURRENTLY) INDEX public.i;",
            SqlTransactionMode::NonTransactional,
        );
    }

    #[test]
    fn reindex_legacy_index_concurrently_is_non_transactional() {
        assert_transaction_mode(
            "REINDEX INDEX CONCURRENTLY public.i;",
            SqlTransactionMode::NonTransactional,
        );
    }

    #[test]
    fn reindex_index_without_options_is_transactional() {
        assert_transaction_mode("REINDEX INDEX public.i;", SqlTransactionMode::Transactional);
    }

    fn assert_transaction_mode(sql: &str, expected: SqlTransactionMode) {
        let statements = parse_sql_migration(sql).expect("parse");

        assert_eq!(
            resolve_sql_transaction_mode(&statements, "V1__reindex.sql").expect("resolve"),
            expected
        );
    }
}
