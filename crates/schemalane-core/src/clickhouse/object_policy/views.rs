use std::collections::BTreeSet;

use super::{Scanner, TokenKind, is_keyword, read_catalog_create_header, read_local_table};
use crate::clickhouse::{
    bootstrap::ProtocolUuid,
    insert_policy::{read_catalog_sources, read_sources},
    scanner::Token,
    sql_name::{identifier, is_symbol, read_catalog_table},
};

/// The tables whose inserts fire a materialized view. The server registers the view on the
/// first table expression of its query, descending into a leading subquery or the first
/// branch of a union: a table that is only joined, unioned later or read in a subquery
/// elsewhere does not fire it. A query whose first expression is not a plain table, such as
/// one with a `WITH` clause, falls back to every table it reads.
pub(in crate::clickhouse) fn read_view_triggers(
    sql: &str,
    database: &str,
    history: &str,
) -> Option<BTreeSet<String>> {
    let reads = read_sources(sql, database, history)?;
    let mut lexer = Scanner::new(sql);
    let mut tokens = Vec::new();
    while let Some(token) = lexer.next_token().ok()? {
        tokens.push(token);
    }
    let mut depth = 0usize;
    let query = tokens.iter().position(|token| {
        if is_symbol(sql, token, "(") {
            depth += 1;
        } else if is_symbol(sql, token, ")") {
            depth = depth.saturating_sub(1);
        }
        depth == 0 && is_keyword(sql, token, "AS")
    });
    let first = query.and_then(|index| first_table_expression(sql, &tokens[index + 1..], database));
    Some(first.map_or_else(
        || reads.into_iter().collect(),
        |table| BTreeSet::from([table]),
    ))
}

/// The table of the first `FROM` at the top level of the query in `tokens`.
fn first_table_expression(sql: &str, tokens: &[Token], database: &str) -> Option<String> {
    if !is_keyword(sql, tokens.first()?, "SELECT") {
        return None;
    }
    let mut depth = 0usize;
    let from = tokens.iter().position(|token| {
        if is_symbol(sql, token, "(") {
            depth += 1;
        } else if is_symbol(sql, token, ")") {
            depth = depth.saturating_sub(1);
        }
        depth == 0 && is_keyword(sql, token, "FROM")
    })?;
    let expression = &tokens[from + 1..];
    let first = expression.first()?;
    if is_symbol(sql, first, "(") {
        let mut depth = 0usize;
        let end = expression.iter().position(|token| {
            if is_symbol(sql, token, "(") {
                depth += 1;
            } else if is_symbol(sql, token, ")") {
                depth -= 1;
            }
            depth == 0
        })?;
        return first_table_expression(sql, &expression[1..end], database);
    }
    let name = |token: &Token| {
        matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
            .then(|| identifier(sql, token).ok())
            .flatten()
    };
    let table = match expression.get(1) {
        Some(dot) if is_symbol(sql, dot, ".") => {
            if name(first)? != database {
                return None;
            }
            name(expression.get(2)?)?
        }
        Some(call) if is_symbol(sql, call, "(") => return None,
        _ => name(first)?,
    };
    Some(table.into_owned())
}

pub(in crate::clickhouse) fn read_view_destination(
    sql: &str,
    database: &str,
    history: &str,
) -> Option<String> {
    let mut lexer = Scanner::new(sql);
    let (view, _) = read_catalog_create_header(
        sql,
        &mut lexer,
        "CREATE MATERIALIZED VIEW",
        database,
        history,
    )?;
    let mut tail = view.tail?;
    if is_keyword(sql, &tail, "UUID") {
        let uuid = lexer.next_token().ok()??;
        if uuid.kind != TokenKind::StringLiteral {
            return None;
        }
        ProtocolUuid::parse(sql[uuid.range].strip_prefix('\'')?.strip_suffix('\'')?).ok()?;
        tail = lexer.next_token().ok()??;
    }
    if !is_keyword(sql, &tail, "TO") {
        return None;
    }
    read_catalog_after_to(sql, lexer, database, history)
}

pub(super) fn read_after_to(
    sql: &str,
    lexer: Scanner<'_>,
    database: &str,
    history: &str,
) -> Option<String> {
    read_after_to_with(sql, lexer, database, history, false)
}

fn read_catalog_after_to(
    sql: &str,
    lexer: Scanner<'_>,
    database: &str,
    history: &str,
) -> Option<String> {
    read_after_to_with(sql, lexer, database, history, true)
}

fn read_after_to_with(
    sql: &str,
    mut lexer: Scanner<'_>,
    database: &str,
    history: &str,
    catalog: bool,
) -> Option<String> {
    let target = lexer.next_token().ok()??;
    let local = if catalog {
        read_catalog_table(sql, &mut lexer, target, database, history).ok()?
    } else {
        read_local_table(sql, &mut lexer, target, database, history).ok()?
    };
    let tail = local.tail?;
    let mut query = is_keyword(sql, &tail, "AS");
    if !query && !is_symbol(sql, &tail, "(") {
        return None;
    }
    while let Some(token) = lexer.next_token().ok()? {
        if ["POPULATE", "REFRESH", "ENGINE"]
            .iter()
            .any(|word| is_keyword(sql, &token, word))
        {
            return None;
        }
        if !query && is_keyword(sql, &token, "TO") {
            return None;
        }
        query |= is_keyword(sql, &token, "AS");
    }
    if !query {
        return None;
    }
    if catalog {
        read_catalog_sources(sql, database, history)
    } else {
        read_sources(sql, database, history)
    }?;
    Some(local.name.into_owned())
}

#[cfg(test)]
mod tests {
    use super::{read_view_destination, read_view_triggers};

    #[test]
    fn a_view_fires_on_the_first_table_expression_of_its_query() {
        let triggers = |query: &str| {
            let sql = format!("CREATE MATERIALIZED VIEW `db`.`mv` TO dest AS {query}");
            read_view_triggers(&sql, "db", "history")
                .expect(query)
                .into_iter()
                .collect::<Vec<_>>()
        };
        for (query, expected) in [
            ("SELECT id FROM a", vec!["a"]),
            ("SELECT id FROM db.a", vec!["a"]),
            ("SELECT id FROM `a` AS x", vec!["a"]),
            ("SELECT x.id FROM a AS x JOIN b ON x.id = b.id", vec!["a"]),
            ("SELECT id FROM a, b", vec!["a"]),
            (
                "SELECT id FROM (SELECT id FROM a) JOIN b USING id",
                vec!["a"],
            ),
            (
                "SELECT id FROM (SELECT id FROM (SELECT id FROM a))",
                vec!["a"],
            ),
            ("SELECT id FROM a UNION ALL SELECT id FROM b", vec!["a"]),
            (
                "SELECT (SELECT max(id) FROM b) + id AS id FROM a",
                vec!["a"],
            ),
            ("SELECT id FROM a WHERE id IN (SELECT id FROM b)", vec!["a"]),
            ("SELECT extract(YEAR FROM ts) AS y FROM a", vec!["a"]),
            // Anything else fires on every table the query reads.
            ("WITH x AS (SELECT id FROM a) SELECT id FROM x", vec!["a"]),
            (
                "WITH 1 AS one SELECT id FROM a JOIN b ON a.id = b.id",
                vec!["a", "b"],
            ),
        ] {
            assert_eq!(triggers(query), expected, "{query}");
        }
    }

    #[test]
    fn persisted_names_decode_canonical_backslash_escapes() {
        let sql = r"CREATE MATERIALIZED VIEW `default`.`mv\`tick` UUID '851b95f7-4867-40fc-8108-f8960f468233' TO `default`.`dest\\in\`tick` AS SELECT id FROM `default`.`source\`tick`";
        assert_eq!(
            read_view_destination(sql, "default", "flyway_schema_history"),
            Some("dest\\in`tick".to_owned())
        );
    }
}
