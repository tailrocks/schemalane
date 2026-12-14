use super::{Scanner, Token, TokenKind, is_keyword, is_symbol, read_local_table};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Expression,
    Source,
    Tables,
}

/// Collect direct reads in statement order. Catalog resolution follows stored views separately.
pub(in crate::clickhouse) fn read_sources(
    sql: &str,
    database: &str,
    history: &str,
) -> Option<Vec<String>> {
    let mut lexer = Scanner::new(sql);
    let mut sources = Vec::new();
    let mut stack = Vec::new();
    let mut position = Position::Expression;
    let mut saw_select = false;
    let mut current = lexer.next_token().ok()?;
    while let Some(token) = current {
        if token.kind == TokenKind::Separator || forbidden_clause(sql, &token) {
            return None;
        }
        let text = &sql[token.range.clone()];
        if position == Position::Source {
            position = Position::Tables;
            if is_symbol(sql, &token, "(") {
                // A parenthesized table expression could hide an unintroduced first table.
                let first = lexer.clone().next_token().ok()??;
                if !is_keyword(sql, &first, "SELECT") && !is_keyword(sql, &first, "WITH") {
                    return None;
                }
            } else {
                let table = read_local_table(sql, &mut lexer, token, database, history).ok()?;
                if table
                    .tail
                    .as_ref()
                    .is_some_and(|tail| is_symbol(sql, tail, "(") || is_symbol(sql, tail, "."))
                {
                    return None;
                }
                sources.push(table.name.into_owned());
                current = table.tail;
                continue;
            }
        }
        match text {
            "(" | "[" => {
                stack.push((text, position));
                position = Position::Expression;
            }
            ")" | "]" => {
                let (open, outer) = stack.pop()?;
                if !matches!((open, text), ("(", ")") | ("[", "]")) {
                    return None;
                }
                position = outer;
            }
            "," if position == Position::Tables => position = Position::Source,
            "{" | "}" => return None,
            _ if is_keyword(sql, &token, "FROM") || is_keyword(sql, &token, "JOIN") => {
                position = Position::Source;
            }
            _ if is_keyword(sql, &token, "SELECT") => {
                saw_select = true;
                position = Position::Expression;
            }
            _ if is_keyword(sql, &token, "IN") => {
                // IN can read a table without a FROM clause.
                if !is_symbol(sql, &lexer.clone().next_token().ok()??, "(") {
                    return None;
                }
            }
            _ if ends_tables(sql, &token) => position = Position::Expression,
            _ => {}
        }
        current = lexer.next_token().ok()?;
    }
    (saw_select && stack.is_empty() && position != Position::Source).then_some(sources)
}

fn ends_tables(sql: &str, token: &Token) -> bool {
    [
        "PREWHERE",
        "WHERE",
        "GROUP",
        "HAVING",
        "WINDOW",
        "QUALIFY",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "UNION",
        "EXCEPT",
        "INTERSECT",
    ]
    .iter()
    .any(|word| is_keyword(sql, token, word))
}

pub(super) fn forbidden_clause(sql: &str, token: &Token) -> bool {
    ["SETTINGS", "CLUSTER", "FORMAT", "OUTFILE", "INFILE"]
        .iter()
        .any(|word| is_keyword(sql, token, word))
}
