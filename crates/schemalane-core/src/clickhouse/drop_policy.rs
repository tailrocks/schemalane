use std::{borrow::Cow, collections::HashSet};

use super::scanner::{ScanError, Scanner, Token};
use super::sql_name::{LocalTable, TableTargetError, is_keyword, is_symbol, read_local_table};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DropOperation {
    Table,
    View,
    Dictionary,
    TruncateTable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CatalogDropKind {
    LocalStorage,
    PlainView,
    IncrementalMaterializedView,
    Dictionary,
}

impl DropOperation {
    /// Check the operation against an object that passed the local engine and layout checks.
    pub(super) fn accepts_catalog_kind(self, kind: CatalogDropKind) -> bool {
        matches!(
            (self, kind),
            (
                Self::Table,
                CatalogDropKind::LocalStorage
                    | CatalogDropKind::PlainView
                    | CatalogDropKind::IncrementalMaterializedView
            ) | (
                Self::View,
                CatalogDropKind::PlainView | CatalogDropKind::IncrementalMaterializedView
            ) | (Self::Dictionary, CatalogDropKind::Dictionary)
                | (Self::TruncateTable, CatalogDropKind::LocalStorage)
        )
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct DropSyntax<'a> {
    pub(super) operation: DropOperation,
    pub(super) targets: Vec<Cow<'a, str>>,
    pub(super) if_exists: bool,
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
    #[error("IF EMPTY cannot guarantee an empty ClickHouse DROP target at byte {0}")]
    IfEmpty(usize),
    #[error("duplicate DROP target at byte {0}")]
    DuplicateTarget(usize),
}

/// Resolve every named target of a supported `DROP` or `TRUNCATE` statement.
/// Before sending the statement, the caller must check every target against the catalog
/// for its object kind and history layout.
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
    while is_keyword(sql, &target, "IF") {
        let mut lookahead = lexer.clone();
        let Some(option) = lookahead.next_token()? else {
            break;
        };
        if is_keyword(sql, &option, "EMPTY") {
            // ClickHouse treats an unavailable row count as empty for some local engines.
            return Err(DropSyntaxError::IfEmpty(target.range.start));
        }
        if !is_keyword(sql, &option, "EXISTS") {
            break;
        }
        if if_exists {
            return Err(DropSyntaxError::Unsupported(option.range.start));
        }
        if_exists = true;
        lexer = lookahead;
        target = next(&mut lexer, sql.len())?;
    }

    let mut seen = HashSet::new();
    let mut targets = Vec::new();
    let sync = loop {
        let target_start = target.range.start;
        let LocalTable { name, tail } =
            read_local_table(sql, &mut lexer, target, database, history_table)?;
        if !seen.insert(name.clone()) {
            return Err(DropSyntaxError::DuplicateTarget(target_start));
        }
        targets.push(name);
        let Some(tail) = tail else {
            break false;
        };
        if is_symbol(sql, &tail, ",") && operation != DropOperation::TruncateTable {
            target = next(&mut lexer, sql.len())?;
            continue;
        }
        if !is_keyword(sql, &tail, "SYNC") {
            if !is_keyword(sql, &tail, "NO") {
                return Err(DropSyntaxError::Unsupported(tail.range.start));
            }
            let delay = next(&mut lexer, sql.len())?;
            if !is_keyword(sql, &delay, "DELAY") {
                return Err(DropSyntaxError::Unsupported(delay.range.start));
            }
        }
        if let Some(extra) = lexer.next_token()? {
            return Err(DropSyntaxError::Unsupported(extra.range.start));
        }
        break true;
    };

    Ok(DropSyntax {
        operation,
        targets,
        if_exists,
        sync,
    })
}

fn next(lexer: &mut Scanner<'_>, end: usize) -> Result<Token, DropSyntaxError> {
    lexer.next_token()?.ok_or(DropSyntaxError::Unsupported(end))
}

#[cfg(test)]
mod tests {
    use super::{
        CatalogDropKind, DropOperation, DropSyntaxError, TableTargetError, check_drop_syntax,
    };

    #[test]
    fn resolves_all_drop_targets_and_the_closed_options() {
        let syntax = check_drop_syntax(
            "drop TABLE if EXISTS `old`, \"events-db\" . `old``two` SYNC",
            "events-db",
            "custom_history",
        )
        .unwrap();
        assert_eq!(syntax.operation, DropOperation::Table);
        assert_eq!(syntax.targets, ["old", "old`two"]);
        assert!(syntax.if_exists && syntax.sync);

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
            assert!(!syntax.if_exists && !syntax.sync);
        }
    }

    #[test]
    fn recognizes_complete_if_phrases_and_both_sync_spellings() {
        for (sql, sync, if_exists) in [
            ("DROP TABLE if", false, false),
            ("DROP TABLE if SYNC", true, false),
            ("DROP TABLE IF EXISTS if", false, true),
            ("DROP TABLE IF EXISTS if NO DELAY", true, true),
            ("DROP TABLE if NO /* note */ DeLaY", true, false),
        ] {
            let syntax = check_drop_syntax(sql, "events-db", "custom_history").unwrap();
            assert_eq!(syntax.targets, ["if"]);
            assert_eq!(syntax.if_exists, if_exists);
            assert_eq!(syntax.sync, sync);
        }
    }

    #[test]
    fn truncate_requires_a_local_storage_target() {
        let syntax = check_drop_syntax("TRUNCATE TABLE t", "events-db", "custom_history").unwrap();
        assert!(
            syntax
                .operation
                .accepts_catalog_kind(CatalogDropKind::LocalStorage)
        );
        for kind in [
            CatalogDropKind::PlainView,
            CatalogDropKind::IncrementalMaterializedView,
            CatalogDropKind::Dictionary,
        ] {
            assert!(!syntax.operation.accepts_catalog_kind(kind));
        }
        assert!(DropOperation::Table.accepts_catalog_kind(CatalogDropKind::LocalStorage));
        assert!(DropOperation::Table.accepts_catalog_kind(CatalogDropKind::PlainView));
        assert!(
            DropOperation::Table.accepts_catalog_kind(CatalogDropKind::IncrementalMaterializedView)
        );
        assert!(!DropOperation::Table.accepts_catalog_kind(CatalogDropKind::Dictionary));
        assert!(DropOperation::View.accepts_catalog_kind(CatalogDropKind::PlainView));
        assert!(DropOperation::Dictionary.accepts_catalog_kind(CatalogDropKind::Dictionary));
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
    fn refuses_if_empty_before_catalog_inspection() {
        for sql in [
            "DROP TABLE IF EMPTY t",
            "DROP TABLE IF EXISTS IF /* note */ EMPTY t",
            "DROP VIEW IF EMPTY v",
            "DROP DICTIONARY IF EMPTY d",
            "TRUNCATE TABLE IF EMPTY t",
        ] {
            assert_eq!(
                check_drop_syntax(sql, "events-db", "custom_history"),
                Err(DropSyntaxError::IfEmpty(sql.rfind("IF").unwrap()))
            );
        }
    }

    #[test]
    fn refuses_duplicate_normalized_targets() {
        for (sql, second) in [
            ("DROP TABLE t, t", "t"),
            ("DROP VIEW `v`, \"events-db\".\"v\"", "\"events-db\""),
            ("DROP DICTIONARY `d``x`, \"d`x\"", "\"d`x\""),
        ] {
            assert_eq!(
                check_drop_syntax(sql, "events-db", "custom_history"),
                Err(DropSyntaxError::DuplicateTarget(sql.rfind(second).unwrap()))
            );
        }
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
            "DROP TABLE first NO",
            "DROP TABLE first NO SYNC",
            "DROP TABLE first NO DELAY SYNC",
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
