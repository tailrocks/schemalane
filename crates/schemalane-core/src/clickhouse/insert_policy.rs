use std::borrow::Cow;

use super::scanner::{ScanError, Scanner, Token, TokenKind};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum InsertSource {
    Values,
    Select,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct InsertPrefix<'a> {
    pub(super) table: Cow<'a, str>,
    pub(super) data: InsertSource,
    pub(super) data_offset: usize,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum InsertPrefixError {
    #[error(transparent)]
    Lexical(#[from] ScanError),
    #[error("invalid or unsupported INSERT prefix at byte {0}")]
    Unsupported(usize),
    #[error("INSERT target is outside the configured database at byte {0}")]
    OutsideDatabase(usize),
    #[error("INSERT target is reserved at byte {0}")]
    Reserved(usize),
}

/// Resolve the direct target and input introducer of a single `INSERT`.
/// Statement-body validation and catalog checks are required before execution.
pub(super) fn check_insert_prefix<'a>(
    sql: &'a str,
    database: &str,
    history_table: &str,
) -> Result<InsertPrefix<'a>, InsertPrefixError> {
    let mut lexer = Scanner::new(sql);
    for keyword in ["INSERT", "INTO"] {
        let token = next(&mut lexer, sql.len())?;
        if !is_keyword(sql, &token, keyword) {
            return Err(InsertPrefixError::Unsupported(token.range.start));
        }
    }

    let mut target = next(&mut lexer, sql.len())?;
    if is_keyword(sql, &target, "TABLE") {
        target = next(&mut lexer, sql.len())?;
    }
    if is_keyword(sql, &target, "FUNCTION") {
        return Err(InsertPrefixError::Unsupported(target.range.start));
    }

    let mut name = identifier(sql, &target)?;
    let mut tail = next(&mut lexer, sql.len())?;
    if is_symbol(sql, &tail, ".") {
        if name.as_ref() != database {
            return Err(InsertPrefixError::OutsideDatabase(target.range.start));
        }
        target = next(&mut lexer, sql.len())?;
        name = identifier(sql, &target)?;
        tail = next(&mut lexer, sql.len())?;
    }
    if ["__schemalane_lock", history_table, "flyway_schema_history"].contains(&name.as_ref()) {
        return Err(InsertPrefixError::Reserved(target.range.start));
    }

    if is_symbol(sql, &tail, "(") {
        tail = after_column_list(sql, &mut lexer)?;
    }
    let data = if is_keyword(sql, &tail, "VALUES") {
        InsertSource::Values
    } else if is_keyword(sql, &tail, "SELECT") {
        InsertSource::Select
    } else {
        return Err(InsertPrefixError::Unsupported(tail.range.start));
    };
    let payload = next(&mut lexer, sql.len())?;
    if payload.kind == TokenKind::Separator
        || data == InsertSource::Values && !is_symbol(sql, &payload, "(")
    {
        return Err(InsertPrefixError::Unsupported(payload.range.start));
    }

    Ok(InsertPrefix {
        table: name,
        data,
        data_offset: tail.range.start,
    })
}

fn next(lexer: &mut Scanner<'_>, end: usize) -> Result<Token, InsertPrefixError> {
    lexer
        .next_token()?
        .ok_or(InsertPrefixError::Unsupported(end))
}

fn after_column_list(sql: &str, lexer: &mut Scanner<'_>) -> Result<Token, InsertPrefixError> {
    loop {
        let column = next(lexer, sql.len())?;
        identifier(sql, &column)?;
        let separator = next(lexer, sql.len())?;
        if is_symbol(sql, &separator, ")") {
            return next(lexer, sql.len());
        }
        if !is_symbol(sql, &separator, ",") {
            return Err(InsertPrefixError::Unsupported(separator.range.start));
        }
    }
}

fn is_keyword(sql: &str, token: &Token, keyword: &str) -> bool {
    token.kind == TokenKind::Word && sql[token.range.clone()].eq_ignore_ascii_case(keyword)
}

fn is_symbol(sql: &str, token: &Token, symbol: &str) -> bool {
    token.kind == TokenKind::Symbol && &sql[token.range.clone()] == symbol
}

fn identifier<'a>(sql: &'a str, token: &Token) -> Result<Cow<'a, str>, InsertPrefixError> {
    let raw = &sql[token.range.clone()];
    let invalid = InsertPrefixError::Unsupported(token.range.start);
    match token.kind {
        TokenKind::Word => Ok(Cow::Borrowed(raw)),
        TokenKind::QuotedIdentifier => {
            let quote = match raw.as_bytes().first() {
                Some(b'"') => '"',
                Some(b'`') => '`',
                _ => return Err(invalid),
            };
            let inner = raw
                .strip_prefix(quote)
                .and_then(|text| text.strip_suffix(quote))
                .filter(|text| {
                    !text.is_empty() && !text.contains('\\') && !text.chars().any(char::is_control)
                })
                .ok_or(invalid)?;
            if !inner.contains(quote) {
                return Ok(Cow::Borrowed(inner));
            }
            let (escaped, decoded) = if quote == '"' {
                ("\"\"", "\"")
            } else {
                ("``", "`")
            };
            Ok(Cow::Owned(inner.replace(escaped, decoded)))
        }
        _ => Err(invalid),
    }
}

#[cfg(test)]
mod tests {
    use super::{InsertPrefixError, InsertSource, check_insert_prefix};

    #[test]
    fn resolves_a_local_qualified_target_and_input_offset() {
        let sql = "INSERT /* note */ INTO TABLE \"events-db\" . `tick``stream` (n, \"format\") VALUES (1, 'x')";
        let value = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
        assert_eq!(value.table, "tick`stream");
        assert_eq!(value.data, InsertSource::Values);
        assert_eq!(value.data_offset, sql.find("VALUES").unwrap());

        let sql = "insert into ticks select n from source";
        let select = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
        assert_eq!(select.table, "ticks");
        assert_eq!(select.data, InsertSource::Select);
        assert_eq!(&sql[select.data_offset..], "select n from source");
    }

    #[test]
    fn refuses_reserved_targets_and_other_namespaces() {
        for name in [
            "__schemalane_lock",
            "`flyway_schema_history`",
            "\"events-db\".\"custom_history\"",
        ] {
            let sql = format!("INSERT INTO {name} VALUES (1)");
            let error = check_insert_prefix(&sql, "events-db", "custom_history").unwrap_err();
            assert!(matches!(error, InsertPrefixError::Reserved(_)));
        }

        let sql = "INSERT INTO \"other-db\".`ticks` VALUES (1)";
        assert_eq!(
            check_insert_prefix(sql, "events-db", "custom_history"),
            Err(InsertPrefixError::OutsideDatabase(12))
        );
    }

    #[test]
    fn refuses_unsupported_targets_and_input_introducers() {
        for sql in [
            "INSERT INTO FUNCTION fixture(1) VALUES (1)",
            "INSERT INTO TABLE FUNCTION fixture(1) VALUES (1)",
            "INSERT INTO 'ticks' VALUES (1)",
            "INSERT INTO `tick\\s` VALUES (1)",
            "INSERT INTO ticks FORMAT JSONEachRow",
            "INSERT INTO ticks (n) FORMAT JSONEachRow",
            "INSERT INTO ticks SETTINGS max_threads = 2 VALUES (1)",
            "INSERT INTO ticks FROM INFILE 'events.json' FORMAT JSONEachRow",
            "INSERT INTO ticks VALUES",
            "INSERT INTO ticks VALUES 1",
            "INSERT INTO ticks SELECT",
        ] {
            assert!(
                matches!(
                    check_insert_prefix(sql, "events-db", "custom_history"),
                    Err(InsertPrefixError::Unsupported(_))
                ),
                "unexpected result for {sql}"
            );
        }
    }
}
