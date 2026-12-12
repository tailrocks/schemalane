use std::borrow::Cow;

use super::{
    marker_catalog::backquoted,
    scanner::{ScanError, Scanner, TokenKind},
    sql_name::{LocalTable, TableTargetError, is_keyword, read_local_table},
};

pub(super) struct TableComment<'sql> {
    pub(super) table: Cow<'sql, str>,
    pub(super) comment: String,
}

impl TableComment<'_> {
    pub(super) fn qualified_sql(&self, database: &str) -> String {
        format!(
            "ALTER TABLE {}.{} MODIFY COMMENT '{}'",
            backquoted(database),
            backquoted(&self.table),
            self.comment.replace('\'', "''"),
        )
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum TableCommentError {
    #[error(transparent)]
    Lexical(#[from] ScanError),
    #[error(transparent)]
    Target(#[from] TableTargetError),
    #[error("unsupported ALTER TABLE comment clause at byte {0}")]
    Unsupported(usize),
}

pub(super) fn check_table_comment<'sql>(
    sql: &'sql str,
    database: &str,
    history: &str,
) -> Result<TableComment<'sql>, TableCommentError> {
    let mut scanner = Scanner::new(sql);
    for keyword in ["ALTER", "TABLE"] {
        let word = scanner
            .next_token()?
            .ok_or(TableCommentError::Unsupported(sql.len()))?;
        if !is_keyword(sql, &word, keyword) {
            return Err(TableCommentError::Unsupported(word.range.start));
        }
    }
    let token = scanner
        .next_token()?
        .ok_or(TableCommentError::Unsupported(sql.len()))?;
    let LocalTable { name: table, tail } =
        read_local_table(sql, &mut scanner, token, database, history)?;
    let modify = tail.ok_or(TableCommentError::Unsupported(sql.len()))?;
    if !is_keyword(sql, &modify, "MODIFY") {
        return Err(TableCommentError::Unsupported(modify.range.start));
    }
    let keyword = scanner
        .next_token()?
        .ok_or(TableCommentError::Unsupported(sql.len()))?;
    if !is_keyword(sql, &keyword, "COMMENT") {
        return Err(TableCommentError::Unsupported(keyword.range.start));
    }
    let literal = scanner
        .next_token()?
        .ok_or(TableCommentError::Unsupported(sql.len()))?;
    let comment = simple_string_literal(literal.kind, &sql[literal.range.clone()])
        .ok_or(TableCommentError::Unsupported(literal.range.start))?;
    if let Some(extra) = scanner.next_token()? {
        return Err(TableCommentError::Unsupported(extra.range.start));
    }
    Ok(TableComment { table, comment })
}

fn simple_string_literal(kind: TokenKind, text: &str) -> Option<String> {
    if kind != TokenKind::StringLiteral {
        return None;
    }
    let inner = text.strip_prefix('\'')?.strip_suffix('\'')?;
    if inner.contains('\\') || inner.chars().any(char::is_control) {
        return None;
    }
    // The lexer accepts doubled quotes as a single quoted token.
    Some(inner.replace("''", "'"))
}

#[cfg(test)]
mod tests {
    use super::check_table_comment;

    #[test]
    fn only_accepts_one_scoped_literal_comment_change() {
        let statement = check_table_comment(
            "ALTER TABLE events.changes MODIFY COMMENT 'Owner''s events'",
            "events",
            "history",
        )
        .unwrap();
        assert_eq!(statement.comment, "Owner's events");
        assert_eq!(
            statement.qualified_sql("events"),
            "ALTER TABLE `events`.`changes` MODIFY COMMENT 'Owner''s events'"
        );
        for sql in [
            "ALTER TABLE changes MODIFY COMMENT concat('a', 'b')",
            "ALTER TABLE changes MODIFY COMMENT 'a\\n'",
            "ALTER TABLE changes MODIFY COMMENT 'a', DELETE WHERE true",
            "ALTER TABLE changes MODIFY COMMENT 'a' SETTINGS mutations_sync = 0",
            "ALTER TABLE changes ON CLUSTER all MODIFY COMMENT 'a'",
            "ALTER TABLE changes ADD COLUMN x UInt8",
            "ALTER TABLE history MODIFY COMMENT 'a'",
            "ALTER TABLE foreign.changes MODIFY COMMENT 'a'",
        ] {
            assert!(
                check_table_comment(sql, "events", "history").is_err(),
                "{sql}"
            );
        }
    }
}
