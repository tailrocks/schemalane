use std::borrow::Cow;

use super::scanner::{ScanError, Scanner, Token};
use super::sql_name::{LocalTable, TableTargetError, is_keyword, is_symbol, read_local_table};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MoveOperation {
    Rename,
    RenameIfExists,
    Exchange,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct TableMove<'a> {
    pub(super) operation: MoveOperation,
    pub(super) source: Cow<'a, str>,
    pub(super) destination: Cow<'a, str>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum RenameSyntaxError {
    #[error(transparent)]
    Lexical(#[from] ScanError),
    #[error(transparent)]
    Target(#[from] TableTargetError),
    #[error("invalid or unsupported RENAME or EXCHANGE clause at byte {0}")]
    Unsupported(usize),
    #[error("RENAME or EXCHANGE uses the same name on both sides at byte {0}")]
    SameTarget(usize),
}

/// Resolve ordered pairs of local names before either side is used.
/// The caller must prove both sides' catalog kind and layout whenever they exist
/// and account for the earlier pairs' name changes before sending the statement.
pub(super) fn check_rename_syntax<'a>(
    sql: &'a str,
    database: &str,
    history_table: &str,
) -> Result<Vec<TableMove<'a>>, RenameSyntaxError> {
    let mut lexer = Scanner::new(sql);
    let first = next(&mut lexer, sql.len())?;
    let kind = next(&mut lexer, sql.len())?;
    let (operation, delimiter) = if is_keyword(sql, &first, "RENAME") {
        if !is_keyword(sql, &kind, "TABLE") {
            return Err(RenameSyntaxError::Unsupported(kind.range.start));
        }
        (MoveOperation::Rename, "TO")
    } else if is_keyword(sql, &first, "EXCHANGE") {
        if !is_keyword(sql, &kind, "TABLES") {
            return Err(RenameSyntaxError::Unsupported(kind.range.start));
        }
        (MoveOperation::Exchange, "AND")
    } else {
        return Err(RenameSyntaxError::Unsupported(first.range.start));
    };

    let mut moves = Vec::new();
    loop {
        let mut source_token = next(&mut lexer, sql.len())?;
        let mut pair_operation = operation;
        if operation == MoveOperation::Rename && is_keyword(sql, &source_token, "IF") {
            let mut lookahead = lexer.clone();
            if lookahead
                .next_token()?
                .is_some_and(|token| is_keyword(sql, &token, "EXISTS"))
            {
                pair_operation = MoveOperation::RenameIfExists;
                lexer = lookahead;
                source_token = next(&mut lexer, sql.len())?;
            }
        }
        let LocalTable { name: source, tail } =
            read_local_table(sql, &mut lexer, source_token, database, history_table)?;
        let separator = tail.ok_or(RenameSyntaxError::Unsupported(sql.len()))?;
        if !is_keyword(sql, &separator, delimiter) {
            return Err(RenameSyntaxError::Unsupported(separator.range.start));
        }
        let destination_token = next(&mut lexer, sql.len())?;
        let destination_start = destination_token.range.start;
        let LocalTable {
            name: destination,
            tail,
        } = read_local_table(sql, &mut lexer, destination_token, database, history_table)?;
        if source == destination {
            return Err(RenameSyntaxError::SameTarget(destination_start));
        }
        moves.push(TableMove {
            operation: pair_operation,
            source,
            destination,
        });
        let Some(tail) = tail else {
            return Ok(moves);
        };
        if !is_symbol(sql, &tail, ",") {
            return Err(RenameSyntaxError::Unsupported(tail.range.start));
        }
    }
}

fn next(lexer: &mut Scanner<'_>, end: usize) -> Result<Token, RenameSyntaxError> {
    lexer
        .next_token()?
        .ok_or(RenameSyntaxError::Unsupported(end))
}

#[cfg(test)]
mod tests {
    use super::{MoveOperation, RenameSyntaxError, TableTargetError, check_rename_syntax};

    #[test]
    fn resolves_ordered_rename_pairs_and_each_if_exists_phrase() {
        let moves = check_rename_syntax(
            "rename table if to `hold`, IF /* optional */ EXISTS \"events-db\".live TO if, hold TO live",
            "events-db",
            "custom_history",
        )
        .unwrap();
        let pairs: Vec<_> = moves
            .iter()
            .map(|pair| {
                (
                    pair.operation,
                    pair.source.as_ref(),
                    pair.destination.as_ref(),
                )
            })
            .collect();
        assert_eq!(
            pairs,
            [
                (MoveOperation::Rename, "if", "hold"),
                (MoveOperation::RenameIfExists, "live", "if"),
                (MoveOperation::Rename, "hold", "live"),
            ]
        );
    }

    #[test]
    fn resolves_both_exchange_sides_without_collapsing_order() {
        let moves = check_rename_syntax(
            "EXCHANGE TABLES \"events-db\".`left` AND \"right\", right AND final",
            "events-db",
            "custom_history",
        )
        .unwrap();
        let pairs: Vec<_> = moves
            .iter()
            .map(|pair| {
                (
                    pair.operation,
                    pair.source.as_ref(),
                    pair.destination.as_ref(),
                )
            })
            .collect();
        assert_eq!(
            pairs,
            [
                (MoveOperation::Exchange, "left", "right"),
                (MoveOperation::Exchange, "right", "final"),
            ]
        );
    }

    #[test]
    fn checks_reserved_names_and_database_on_both_sides_of_every_pair() {
        for sql in [
            "RENAME TABLE `custom_history` TO t",
            "RENAME TABLE t TO \"events-db\".`flyway_schema_history`",
            "RENAME TABLE a TO b, t TO “__schemalane_lock”",
            "EXCHANGE TABLES a AND b, t AND custom_history",
        ] {
            assert!(matches!(
                check_rename_syntax(sql, "events-db", "custom_history"),
                Err(RenameSyntaxError::Target(TableTargetError::Reserved(_)))
            ));
        }

        for sql in [
            "RENAME TABLE outside.t TO t",
            "RENAME TABLE t TO `outside`.t",
            "EXCHANGE TABLES t AND u, \"outside\".x AND y",
        ] {
            assert!(matches!(
                check_rename_syntax(sql, "events-db", "custom_history"),
                Err(RenameSyntaxError::Target(
                    TableTargetError::OutsideDatabase(_)
                ))
            ));
        }
    }

    #[test]
    fn refuses_self_moves_after_resolving_qualified_names() {
        for sql in [
            "RENAME TABLE t TO \"events-db\".`t`",
            "EXCHANGE TABLES t AND \"events-db\".`t`",
        ] {
            assert_eq!(
                check_rename_syntax(sql, "events-db", "custom_history"),
                Err(RenameSyntaxError::SameTarget(
                    sql.find("\"events-db\"").unwrap()
                ))
            );
        }
    }

    #[test]
    fn refuses_clauses_outside_the_two_statement_forms() {
        for sql in [
            "RENAME DATABASE t TO u",
            "RENAME DICTIONARY t TO u",
            "RENAME t TO u",
            "EXCHANGE DICTIONARIES t AND u",
            "EXCHANGE TABLES IF EXISTS t AND u",
            "RENAME TABLE t AND u",
            "EXCHANGE TABLES t TO u",
            "RENAME TABLE t TO",
            "RENAME TABLE t TO u,",
            "RENAME TABLE t TO u ON CLUSTER cluster",
            "EXCHANGE TABLES t AND u SETTINGS database = 'other'",
            "RENAME TABLE t TO {name:Identifier}",
            "RENAME TABLE t TO u; DROP TABLE v",
        ] {
            assert!(
                check_rename_syntax(sql, "events-db", "custom_history").is_err(),
                "unexpected result for {sql}"
            );
        }
    }
}
