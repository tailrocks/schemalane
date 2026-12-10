use std::borrow::Cow;

use super::scanner::{ScanError, Scanner, Token};
use super::sql_name::{LocalTable, TableTargetError, is_keyword, is_symbol, read_local_table};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DropOperation {
    Table,
    View,
    Dictionary,
    TruncateTable,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct DropSyntax<'a> {
    pub(super) operation: DropOperation,
    pub(super) targets: Vec<Cow<'a, str>>,
    pub(super) if_exists: bool,
    pub(super) if_empty: bool,
    pub(super) sync: bool,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum DropSyntaxError {
    #[error(transparent)]
    Lexical(#[from] ScanError),
    #[error(transparent)]
    Target(#[from] TableTargetError),
    #[error("invalid or unsupported DROP or TRUNCATE clause at byte {0}")]
    Unsupported(usize),
}

/// Resolve every named target of a supported `DROP` or `TRUNCATE` statement.
/// Catalog inspection still needs to prove the object kinds and history layouts.
pub(super) fn check_drop_syntax<'a>(
    sql: &'a str,
    database: &str,
    history_table: &str,
) -> Result<DropSyntax<'a>, DropSyntaxError> {
    let mut lexer = Scanner::new(sql);
    let first = next(&mut lexer, sql.len())?;
    let kind = next(&mut lexer, sql.len())?;
    let operation = if is_keyword(sql, &first, "DROP") {
        if is_keyword(sql, &kind, "TABLE") {
            DropOperation::Table
        } else if is_keyword(sql, &kind, "VIEW") {
            DropOperation::View
        } else if is_keyword(sql, &kind, "DICTIONARY") {
            DropOperation::Dictionary
        } else {
            return Err(DropSyntaxError::Unsupported(kind.range.start));
        }
    } else if is_keyword(sql, &first, "TRUNCATE") && is_keyword(sql, &kind, "TABLE") {
        DropOperation::TruncateTable
    } else {
        return Err(DropSyntaxError::Unsupported(first.range.start));
    };

    let mut target = next(&mut lexer, sql.len())?;
    let mut if_exists = false;
    let mut if_empty = false;
    while is_keyword(sql, &target, "IF") {
        let option = next(&mut lexer, sql.len())?;
        if is_keyword(sql, &option, "EXISTS") && !if_exists && !if_empty {
            if_exists = true;
        } else if is_keyword(sql, &option, "EMPTY") && !if_empty {
            if_empty = true;
        } else {
            return Err(DropSyntaxError::Unsupported(option.range.start));
        }
        target = next(&mut lexer, sql.len())?;
    }

    let mut targets = Vec::new();
    let sync = loop {
        let LocalTable { name, tail } =
            read_local_table(sql, &mut lexer, target, database, history_table)?;
        targets.push(name);
        let Some(tail) = tail else {
            break false;
        };
        if is_symbol(sql, &tail, ",") && operation != DropOperation::TruncateTable {
            target = next(&mut lexer, sql.len())?;
        } else if is_keyword(sql, &tail, "SYNC") {
            if let Some(extra) = lexer.next_token()? {
                return Err(DropSyntaxError::Unsupported(extra.range.start));
            }
            break true;
        } else {
            return Err(DropSyntaxError::Unsupported(tail.range.start));
        }
    };

    Ok(DropSyntax {
        operation,
        targets,
        if_exists,
        if_empty,
        sync,
    })
}

fn next(lexer: &mut Scanner<'_>, end: usize) -> Result<Token, DropSyntaxError> {
    lexer.next_token()?.ok_or(DropSyntaxError::Unsupported(end))
}

#[cfg(test)]
mod tests {
    use super::{DropOperation, DropSyntaxError, TableTargetError, check_drop_syntax};

    #[test]
    fn resolves_all_drop_targets_and_the_closed_options() {
        let syntax = check_drop_syntax(
            "drop TABLE if EXISTS IF EMPTY `old`, \"events-db\" . `old``two` SYNC",
            "events-db",
            "custom_history",
        )
        .unwrap();
        assert_eq!(syntax.operation, DropOperation::Table);
        assert_eq!(syntax.targets, ["old", "old`two"]);
        assert!(syntax.if_exists && syntax.if_empty && syntax.sync);

        for (sql, operation) in [
            ("DROP VIEW v", DropOperation::View),
            ("DROP DICTIONARY d", DropOperation::Dictionary),
            (
                "TRUNCATE TABLE \"events-db\".old",
                DropOperation::TruncateTable,
            ),
        ] {
            let syntax = check_drop_syntax(sql, "events-db", "custom_history").unwrap();
            assert_eq!(syntax.operation, operation);
            assert_eq!(syntax.targets.len(), 1);
            assert!(!syntax.if_exists && !syntax.if_empty && !syntax.sync);
        }
    }

    #[test]
    fn refuses_a_disallowed_target_anywhere_in_the_list() {
        for table in [
            "\"custom_history\"",
            "\"events-db\".`flyway_schema_history`",
            "“__schemalane_lock”",
        ] {
            let sql = format!("DROP TABLE first, {table} SYNC");
            assert!(matches!(
                check_drop_syntax(&sql, "events-db", "custom_history"),
                Err(DropSyntaxError::Target(TableTargetError::Reserved(_)))
            ));
        }

        let sql = "DROP TABLE first, `outside`.other SYNC";
        assert_eq!(
            check_drop_syntax(sql, "events-db", "custom_history"),
            Err(DropSyntaxError::Target(TableTargetError::OutsideDatabase(
                sql.find("`outside`").unwrap()
            )))
        );
    }

    #[test]
    fn refuses_cluster_bulk_and_alternate_identity_clauses() {
        for sql in [
            "DROP DATABASE outside",
            "TRUNCATE ALL TABLES FROM outside",
            "TRUNCATE TABLE first, other",
            "DROP TABLE first ON CLUSTER cluster",
            "DROP TABLE first UUID '00000000-0000-0000-0000-000000000000'",
            "DROP TABLE first SYNC SETTINGS database = 'other'",
            "DROP TABLE IF EMPTY IF EXISTS first",
            "DROP TABLE first,",
            "DROP TABLE first; DROP TABLE other",
            "DROP TABLE first, {table:Identifier}",
        ] {
            assert!(
                check_drop_syntax(sql, "events-db", "custom_history").is_err(),
                "unexpected result for {sql}"
            );
        }
    }
}
