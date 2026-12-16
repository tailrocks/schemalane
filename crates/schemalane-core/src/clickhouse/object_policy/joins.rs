use super::read_argument;
use crate::clickhouse::{
    scanner::{Scanner, Token, TokenKind},
    sql_name::{catalog_identifier, identifier, is_symbol},
};

pub(in crate::clickhouse) fn read_join_functions(sql: &str) -> Option<Vec<String>> {
    read_join_functions_with(sql, false)
}

pub(in crate::clickhouse) fn read_catalog_join_functions(sql: &str) -> Option<Vec<String>> {
    read_join_functions_with(sql, true)
}

fn read_join_functions_with(sql: &str, catalog: bool) -> Option<Vec<String>> {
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
        if !is_join_function(&function) {
            continue;
        }
        let mut lookahead = lexer.clone();
        if !is_symbol(sql, &next(&mut lookahead)?, "(") {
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

fn is_join_function(name: &str) -> bool {
    ["joinGet", "joinGetOrNull"].contains(&name)
}

fn next(lexer: &mut Scanner<'_>) -> Option<Token> {
    lexer.next_token().ok()?
}

#[cfg(test)]
mod tests {
    use super::{read_catalog_join_functions, read_join_functions};

    #[test]
    fn resolves_only_builtin_join_functions() {
        let sql = "SELECT joinGet('safe_join', 'value', id), \
                   joinGetOrNull('other_join', 'value', id), \
                   joinGetCustom('user_function', 'value', id), \
                   joinGetUInt64('typed_user_function', 'value', id), \
                   `joinGet`('quoted_join', 'value', id), \
                   `joinGetCustom`('ignored_user_function', 'value', id)";
        assert_eq!(
            read_join_functions(sql),
            Some(vec![
                "safe_join".to_owned(),
                "other_join".to_owned(),
                "quoted_join".to_owned()
            ])
        );
        assert_eq!(
            read_catalog_join_functions(
                "CREATE VIEW v AS SELECT joinGet('default.safe_join', 'value', 42)"
            ),
            Some(vec!["default.safe_join".to_owned()])
        );
        assert_eq!(
            read_join_functions("SELECT joinGet(name, 'value', id)"),
            None
        );
    }
}
