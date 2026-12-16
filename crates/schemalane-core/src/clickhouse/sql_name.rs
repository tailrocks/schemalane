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
    target: Token,
    database: &str,
    history_table: &str,
) -> Result<LocalTable<'a>, TableTargetError> {
    read_local_table_with(sql, lexer, target, database, history_table, false)
}

pub(super) fn read_catalog_table<'a>(
    sql: &'a str,
    lexer: &mut Scanner<'_>,
    target: Token,
    database: &str,
    history_table: &str,
) -> Result<LocalTable<'a>, TableTargetError> {
    read_local_table_with(sql, lexer, target, database, history_table, true)
}

fn read_local_table_with<'a>(
    sql: &'a str,
    lexer: &mut Scanner<'_>,
    mut target: Token,
    database: &str,
    history_table: &str,
    catalog: bool,
) -> Result<LocalTable<'a>, TableTargetError> {
    let mut name = if catalog {
        catalog_identifier(sql, &target)?
    } else {
        identifier(sql, &target)?
    };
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
        name = if catalog {
            catalog_identifier(sql, &target)?
        } else {
            identifier(sql, &target)?
        };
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

/// Whether a `FROM` that follows the tokens `two_back` and `one_back` is the comparison
/// `IS [NOT] DISTINCT FROM`, which compares values and starts no table expression.
pub(super) fn follows_is_distinct(two_back: &str, one_back: &str) -> bool {
    one_back.eq_ignore_ascii_case("DISTINCT")
        && ["IS", "NOT"]
            .iter()
            .any(|keyword| two_back.eq_ignore_ascii_case(keyword))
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

pub(super) fn catalog_identifier<'a>(
    sql: &'a str,
    token: &Token,
) -> Result<Cow<'a, str>, TableTargetError> {
    let raw = &sql[token.range.clone()];
    let invalid = || TableTargetError::Unsupported(token.range.start);
    match token.kind {
        TokenKind::Word => Ok(Cow::Borrowed(raw)),
        TokenKind::QuotedIdentifier => {
            let inner = raw
                .strip_prefix('`')
                .and_then(|text| text.strip_suffix('`'))
                .filter(|text| !text.is_empty() && !text.chars().any(char::is_control))
                .ok_or_else(&invalid)?;
            if !inner.contains('\\') {
                return if inner.contains('`') {
                    Err(invalid())
                } else {
                    Ok(Cow::Borrowed(inner))
                };
            }
            let mut decoded = String::with_capacity(inner.len());
            let mut chars = inner.chars();
            while let Some(character) = chars.next() {
                if character == '`' {
                    return Err(invalid());
                }
                if character != '\\' {
                    decoded.push(character);
                    continue;
                }
                match chars.next() {
                    Some(escaped @ ('\\' | '`')) => decoded.push(escaped),
                    _ => return Err(invalid()),
                }
            }
            Ok(Cow::Owned(decoded))
        }
        _ => Err(invalid()),
    }
}
