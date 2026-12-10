use std::borrow::Cow;

use super::scanner::{ScanError, Scanner, Token, TokenKind};

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum TableTargetError {
    #[error(transparent)]
    Lexical(#[from] ScanError),
    #[error("invalid or unsupported table name at byte {0}")]
    Unsupported(usize),
    #[error("table is outside the configured database at byte {0}")]
    OutsideDatabase(usize),
    #[error("table is reserved at byte {0}")]
    Reserved(usize),
}

pub(super) struct LocalTable<'a> {
    pub(super) name: Cow<'a, str>,
    pub(super) tail: Option<Token>,
}

pub(super) fn read_local_table<'a>(
    sql: &'a str,
    lexer: &mut Scanner<'_>,
    mut target: Token,
    database: &str,
    history_table: &str,
) -> Result<LocalTable<'a>, TableTargetError> {
    let mut name = identifier(sql, &target)?;
    let mut tail = lexer.next_token()?;
    if tail
        .as_ref()
        .is_some_and(|token| is_symbol(sql, token, "."))
    {
        if name.as_ref() != database {
            return Err(TableTargetError::OutsideDatabase(target.range.start));
        }
        target = lexer
            .next_token()?
            .ok_or(TableTargetError::Unsupported(sql.len()))?;
        name = identifier(sql, &target)?;
        tail = lexer.next_token()?;
    }
    if ["__schemalane_lock", history_table, "flyway_schema_history"].contains(&name.as_ref()) {
        return Err(TableTargetError::Reserved(target.range.start));
    }
    Ok(LocalTable { name, tail })
}

pub(super) fn is_keyword(sql: &str, token: &Token, keyword: &str) -> bool {
    token.kind == TokenKind::Word && sql[token.range.clone()].eq_ignore_ascii_case(keyword)
}

pub(super) fn is_symbol(sql: &str, token: &Token, symbol: &str) -> bool {
    token.kind == TokenKind::Symbol && &sql[token.range.clone()] == symbol
}

pub(super) fn identifier<'a>(
    sql: &'a str,
    token: &Token,
) -> Result<Cow<'a, str>, TableTargetError> {
    let raw = &sql[token.range.clone()];
    let invalid = TableTargetError::Unsupported(token.range.start);
    match token.kind {
        TokenKind::Word => Ok(Cow::Borrowed(raw)),
        TokenKind::QuotedIdentifier => {
            if let Some(inner) = raw
                .strip_prefix('“')
                .and_then(|text| text.strip_suffix('”'))
            {
                if inner.is_empty() || inner.chars().any(char::is_control) {
                    return Err(invalid);
                }
                return Ok(Cow::Borrowed(inner));
            }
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
