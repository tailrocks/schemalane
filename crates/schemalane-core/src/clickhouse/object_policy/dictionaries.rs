use crate::clickhouse::{
    scanner::{Scanner, Token, TokenKind},
    sql_name::{catalog_identifier, identifier, is_keyword, is_symbol},
};

pub(in crate::clickhouse) fn read_dictionary_functions(sql: &str) -> Option<Vec<String>> {
    read_dictionary_functions_with(sql, false)
}

pub(in crate::clickhouse) fn read_catalog_dictionary_functions(sql: &str) -> Option<Vec<String>> {
    read_dictionary_functions_with(sql, true)
}

fn read_dictionary_functions_with(sql: &str, catalog: bool) -> Option<Vec<String>> {
    let mut lexer = Scanner::new(sql);
    let mut names = Vec::new();
    while let Some(token) = lexer.next_token().ok()? {
        if !matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
            continue;
        }
        let function = if catalog {
            catalog_identifier(sql, &token)
        } else {
            identifier(sql, &token)
        };
        let Ok(function) = function else {
            continue;
        };
        let mut lookahead = lexer.clone();
        if !lookahead
            .next_token()
            .ok()?
            .is_some_and(|token| is_symbol(sql, &token, "("))
        {
            continue;
        }
        if !is_dictionary_function(&function) {
            if function.starts_with("dictGet") {
                return None;
            }
            continue;
        }
        lexer = lookahead;
        let name = next(&mut lexer)?;
        if name.kind != TokenKind::StringLiteral {
            return None;
        }
        names.push(read_argument(sql, &name, catalog)?);
    }
    Some(names)
}

fn is_dictionary_function(name: &str) -> bool {
    if [
        "dictGet",
        "dictGetOrDefault",
        "dictGetOrNull",
        "dictHas",
        "dictIsIn",
        "dictGetRoot",
        "dictGetDesc",
        "dictGetHierarchy",
        "dictGetChildren",
        "dictGetDescendants",
        "dictGetAll",
        "dictGetKeys",
        "dictGetValues",
    ]
    .contains(&name)
    {
        return true;
    }
    let Some(suffix) = name.strip_prefix("dictGet") else {
        return false;
    };
    let type_name = suffix.strip_suffix("OrDefault").unwrap_or(suffix);
    [
        "String", "UUID", "Date", "DateTime", "Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16",
        "UInt32", "UInt64", "Float32", "Float64", "IPv4", "IPv6",
    ]
    .contains(&type_name)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::clickhouse) struct DictionarySource {
    pub(in crate::clickhouse) database: String,
    pub(in crate::clickhouse) table: String,
    pub(in crate::clickhouse) user: Option<String>,
    pub(in crate::clickhouse) password: Option<String>,
    /// The server printed `[HIDDEN]` for the password, as it does for every dictionary in
    /// the catalog. Only the catalog parser sets it: in a statement a migration writes,
    /// `[HIDDEN]` is a literal password like any other.
    pub(in crate::clickhouse) redacted: bool,
}

/// What the server prints in place of a dictionary password.
const REDACTED_PASSWORD: &str = "[HIDDEN]";

pub(in crate::clickhouse) fn read_dictionary_source(
    sql: &str,
    database: &str,
    history: &str,
) -> Option<DictionarySource> {
    read_dictionary_source_with(sql, database, history, false)
}

pub(in crate::clickhouse) fn read_catalog_dictionary_source(
    sql: &str,
    database: &str,
    history: &str,
) -> Option<DictionarySource> {
    read_dictionary_source_with(sql, database, history, true)
}

fn read_dictionary_source_with(
    sql: &str,
    database: &str,
    history: &str,
    catalog: bool,
) -> Option<DictionarySource> {
    let mut lexer = Scanner::new(sql);
    let mut source = None;
    while let Some(token) = lexer.next_token().ok()? {
        if is_keyword(sql, &token, "EXPRESSION") {
            return None;
        }
        if is_keyword(sql, &token, "SOURCE") {
            if source.is_some() {
                return None;
            }
            source = Some(read_clickhouse_source(
                sql, &mut lexer, database, history, catalog,
            )?);
        }
    }
    source
}

fn read_clickhouse_source(
    sql: &str,
    lexer: &mut Scanner<'_>,
    database: &str,
    history: &str,
    catalog: bool,
) -> Option<DictionarySource> {
    let opening = next(lexer)?;
    if !is_symbol(sql, &opening, "(")
        || !is_keyword(sql, &next(lexer)?, "CLICKHOUSE")
        || !is_symbol(sql, &next(lexer)?, "(")
    {
        return None;
    }
    let mut source_database = None;
    let mut table = None;
    let mut user = None;
    let mut password = None;
    let mut redacted = false;
    loop {
        let argument = next(lexer)?;
        if is_symbol(sql, &argument, ")") {
            break;
        }
        if is_keyword(sql, &argument, "USER") || is_keyword(sql, &argument, "PASSWORD") {
            let value = next(lexer)?;
            if value.kind != TokenKind::StringLiteral {
                return None;
            }
            if is_keyword(sql, &argument, "USER") {
                let value = read_argument(sql, &value, catalog)?;
                if user.replace(value).is_some() {
                    return None;
                }
            } else {
                let value = read_argument_impl(sql, &value, catalog, true)?;
                let hidden = catalog && value == REDACTED_PASSWORD;
                if password.replace(value).is_some() {
                    return None;
                }
                redacted = hidden;
            }
            continue;
        }
        let database_argument = is_keyword(sql, &argument, "DB");
        if !database_argument && !is_keyword(sql, &argument, "TABLE") {
            return None;
        }
        let value = read_argument(sql, &next(lexer)?, catalog)?;
        if database_argument {
            if value != database || source_database.replace(value).is_some() {
                return None;
            }
        } else if ["__schemalane_lock", history, "flyway_schema_history"].contains(&value.as_str())
            || table.replace(value).is_some()
        {
            return None;
        }
    }
    Some(DictionarySource {
        database: source_database?,
        table: table?,
        user,
        password: if redacted { None } else { password },
        redacted,
    })
}

pub(in crate::clickhouse) fn read_argument(
    sql: &str,
    token: &Token,
    catalog: bool,
) -> Option<String> {
    read_argument_impl(sql, token, catalog, false)
}

fn read_argument_impl(
    sql: &str,
    token: &Token,
    catalog: bool,
    allow_empty: bool,
) -> Option<String> {
    match token.kind {
        TokenKind::Word | TokenKind::QuotedIdentifier => {
            let decoded = if catalog {
                catalog_identifier(sql, token).ok()?
            } else {
                identifier(sql, token).ok()?
            };
            Some(decoded.into_owned())
        }
        TokenKind::StringLiteral => {
            let raw = &sql[token.range.clone()];
            let inner = raw.strip_prefix('\'')?.strip_suffix('\'')?;
            if (!allow_empty && inner.is_empty())
                || inner.chars().any(char::is_control)
                || (!catalog && inner.contains('\\'))
            {
                return None;
            }
            let mut decoded = String::with_capacity(inner.len());
            let mut chars = inner.chars().peekable();
            while let Some(character) = chars.next() {
                if character == '\'' && chars.peek() == Some(&'\'') {
                    chars.next();
                    decoded.push('\'');
                } else if character == '\\' {
                    match chars.next() {
                        Some(escaped @ ('\\' | '\'')) => decoded.push(escaped),
                        _ => return None,
                    }
                } else {
                    decoded.push(character);
                }
            }
            (allow_empty || !decoded.is_empty()).then_some(decoded)
        }
        _ => None,
    }
}

fn next(lexer: &mut Scanner<'_>) -> Option<Token> {
    lexer.next_token().ok()?
}

#[cfg(test)]
mod tests {
    use super::{read_dictionary_functions, read_dictionary_source};

    #[test]
    fn resolves_only_builtin_dictionary_function_calls() {
        let sql = "SELECT dictGet('events', 'value', id), \
                   dictGetUInt64OrDefault('other', 'value', id, 0), \
                   dictGetOrNull('third', 'value', id), \
                   dictHas('fourth', id), \
                   dictIsIn('fifth', id, id), \
                   dictGetRoot('sixth', id), \
                   dictHasCustom('user_membership', id), \
                   `dictGet`('quoted_dictionary', 'value', id)";
        assert_eq!(
            read_dictionary_functions(sql),
            Some(vec![
                "events".to_owned(),
                "other".to_owned(),
                "third".to_owned(),
                "fourth".to_owned(),
                "fifth".to_owned(),
                "sixth".to_owned(),
                "quoted_dictionary".to_owned()
            ])
        );
        assert_eq!(
            read_dictionary_functions("SELECT dictGet(name, 'value', id)"),
            None
        );
        assert_eq!(
            read_dictionary_functions("SELECT 'dictGet(literal)'"),
            Some(Vec::new())
        );
        for sql in [
            "SELECT dictGetVersion FROM events",
            "SELECT value AS dictGetVersion FROM events",
            "SELECT dictGetVersion",
        ] {
            assert_eq!(read_dictionary_functions(sql), Some(Vec::new()), "{sql}");
        }
        for sql in [
            "SELECT dictGetUInt128('outside.secret', 'value', 1)",
            "SELECT dictGetCustom('user_function', 'value', id)",
            "SELECT `dictGetCustom`('user_function', 'value', id)",
        ] {
            assert_eq!(read_dictionary_functions(sql), None, "{sql}");
        }
        assert_eq!(
            read_dictionary_functions("SELECT dictGetUInt64('safe_dictionary', 'value', 1)"),
            Some(vec!["safe_dictionary".to_owned()])
        );
    }

    #[test]
    fn dictionary_passwords_may_be_empty_but_names_may_not() {
        let source = |arguments: &str| {
            let sql = format!(
                "CREATE DICTIONARY d (id UInt64) PRIMARY KEY id \
                 SOURCE(CLICKHOUSE({arguments})) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())"
            );
            read_dictionary_source(&sql, "default", "history")
        };
        let parsed = source("DB 'default' TABLE 'events' USER 'migration' PASSWORD ''")
            .expect("empty dictionary password");
        assert_eq!(parsed.user.as_deref(), Some("migration"));
        assert_eq!(parsed.password.as_deref(), Some(""));
        for arguments in [
            "DB '' TABLE 'events'",
            "DB 'default' TABLE ''",
            "DB 'default' TABLE 'events' USER '' PASSWORD ''",
        ] {
            assert!(source(arguments).is_none(), "{arguments}");
        }
    }
}
