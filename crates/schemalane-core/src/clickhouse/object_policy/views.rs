use std::collections::{BTreeSet, HashMap};

use super::{Scanner, TokenKind, is_keyword, read_catalog_create_header, read_local_table};
use crate::clickhouse::{
    bootstrap::ProtocolUuid,
    insert_policy::{read_catalog_sources, read_sources},
    scanner::Token,
    sql_name::{follows_is_distinct, identifier, is_symbol, read_catalog_table},
};

/// The tables whose inserts fire a materialized view. The server registers the view on the
/// first table expression of its query, through a leading subquery, a leading `WITH` name
/// or the first branch of a union: a table that is only joined, unioned later or read in a
/// subquery elsewhere does not fire it. A query whose first expression is not a plain
/// table, such as a table function, fires on every table it reads.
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
    let levels = paren_levels(sql, &tokens);
    let query = (0..tokens.len())
        .find(|&index| levels[index] == 0 && is_keyword(sql, &tokens[index], "AS"));
    let first = query.and_then(|index| {
        Query { sql, database }.first_table(&tokens[index + 1..], &HashMap::new())
    });
    Some(first.map_or_else(
        || reads.into_iter().collect(),
        |table| BTreeSet::from([table]),
    ))
}

/// The parenthesis depth each token stands at; a closing parenthesis stands at the depth
/// of its opening one.
fn paren_levels(sql: &str, tokens: &[Token]) -> Vec<usize> {
    let mut depth = 0usize;
    tokens
        .iter()
        .map(|token| {
            if is_symbol(sql, token, ")") {
                depth = depth.saturating_sub(1);
            }
            let level = depth;
            if is_symbol(sql, token, "(") {
                depth += 1;
            }
            level
        })
        .collect()
}

/// The tokens of a `WITH` entry after its name and the optional column list, as in
/// `WITH c(x) AS (SELECT id FROM src)`.
fn skip_column_list<'t>(sql: &str, tokens: &'t [Token]) -> &'t [Token] {
    if !tokens
        .first()
        .is_some_and(|token| is_symbol(sql, token, "("))
    {
        return tokens;
    }
    let levels = paren_levels(sql, tokens);
    (1..tokens.len())
        .find(|&index| levels[index] == 0)
        .map_or(tokens, |close| &tokens[close + 1..])
}

/// What each `WITH` name resolves to: its first table, or `None` when that is not provable.
type CommonTables = HashMap<String, Option<String>>;

struct Query<'a> {
    sql: &'a str,
    database: &'a str,
}

impl Query<'_> {
    /// The table the query in `tokens` is registered on.
    fn first_table(&self, tokens: &[Token], names: &CommonTables) -> Option<String> {
        let sql = self.sql;
        let levels = paren_levels(sql, tokens);
        let at_top = |index: usize, keyword: &str| {
            levels[index] == 0 && is_keyword(sql, &tokens[index], keyword)
        };
        if is_keyword(sql, tokens.first()?, "WITH") {
            let select = (1..tokens.len()).find(|&index| at_top(index, "SELECT"))?;
            let mut names = names.clone();
            let is_recursive = tokens
                .get(1)
                .is_some_and(|token| is_keyword(sql, token, "RECURSIVE"))
                && tokens.get(2).is_some_and(|token| {
                    matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
                        && !is_keyword(sql, token, "AS")
                });
            let first = if is_recursive { 2 } else { 1 };
            let mut start = first;
            for end in first..=select {
                if end != select && !(levels[end] == 0 && is_symbol(sql, &tokens[end], ",")) {
                    continue;
                }
                if let Some((name, rest)) = tokens[start..end].split_first()
                    && let [keyword, open, body @ .., close] = skip_column_list(sql, rest)
                    && is_keyword(sql, keyword, "AS")
                    && is_symbol(sql, open, "(")
                    && is_symbol(sql, close, ")")
                {
                    let cte_name = identifier(sql, name).ok()?.into_owned();
                    let resolved = if is_recursive {
                        let mut body_names = names.clone();
                        body_names.insert(cte_name.clone(), None);
                        self.first_table(body, &body_names)
                    } else {
                        self.first_table(body, &names)
                    };
                    names.insert(cte_name, resolved);
                }
                start = end + 1;
            }
            return self.first_table(&tokens[select..], &names);
        }
        if !is_keyword(sql, tokens.first()?, "SELECT") {
            return None;
        }
        let from = (1..tokens.len())
            .take_while(|&index| {
                !["UNION", "INTERSECT", "EXCEPT"]
                    .iter()
                    .any(|keyword| at_top(index, keyword))
            })
            .find(|&index| {
                at_top(index, "FROM")
                    && !(index >= 2
                        && follows_is_distinct(
                            &sql[tokens[index - 2].range.clone()],
                            &sql[tokens[index - 1].range.clone()],
                        ))
            })?;
        let expression = &tokens[from + 1..];
        let first = expression.first()?;
        if is_symbol(sql, first, "(") {
            let levels = paren_levels(sql, expression);
            let close = (1..expression.len()).find(|&index| levels[index] == 0)?;
            return self.first_table(&expression[1..close], names);
        }
        let name = |token: &Token| {
            matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
                .then(|| identifier(sql, token).ok())
                .flatten()
        };
        match expression.get(1) {
            Some(dot) if is_symbol(sql, dot, ".") => {
                (name(first)? == self.database).then_some(())?;
                Some(name(expression.get(2)?)?.into_owned())
            }
            Some(call) if is_symbol(sql, call, "(") => None,
            _ => {
                let table = name(first)?.into_owned();
                names.get(&table).cloned().unwrap_or(Some(table))
            }
        }
    }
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
            (
                "SELECT id IS NOT DISTINCT FROM dim AS e FROM src",
                vec!["src"],
            ),
            ("SELECT id IS DISTINCT FROM dim AS e FROM src", vec!["src"]),
            ("SELECT DISTINCT id FROM a JOIN b ON a.id = b.id", vec!["a"]),
            ("WITH x AS (SELECT id FROM a) SELECT id FROM x", vec!["a"]),
            (
                "WITH 1 AS one SELECT id FROM a JOIN b ON a.id = b.id",
                vec!["a"],
            ),
            (
                "WITH x AS (SELECT id FROM c) SELECT id FROM b JOIN x ON b.id = x.id",
                vec!["b"],
            ),
            (
                "WITH x AS (SELECT id FROM a) SELECT id FROM x JOIN b ON b.id = x.id",
                vec!["a"],
            ),
            (
                "WITH x AS (SELECT id FROM a), y AS (SELECT id FROM x) SELECT id FROM y",
                vec!["a"],
            ),
            (
                "WITH x AS (SELECT id FROM a) SELECT id FROM (SELECT id FROM x)",
                vec!["a"],
            ),
            // A column list renames the columns of a `WITH` name and binds it all the same.
            (
                "WITH c(x) AS (SELECT id FROM a) SELECT id AS x FROM c",
                vec!["a"],
            ),
            (
                "WITH c(x, y) AS (SELECT id, id FROM a), d(z) AS (SELECT x FROM c) \
                 SELECT z FROM d JOIN b ON d.z = b.id",
                vec!["a"],
            ),
            (
                "WITH c(x) AS (SELECT id FROM c0) SELECT id FROM b JOIN c ON b.id = c.x",
                vec!["b"],
            ),
            // A query whose first expression is not a table fires on every table it reads.
            ("SELECT 1 AS id UNION ALL SELECT id FROM b", vec!["b"]),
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

    #[test]
    fn recursive_ctes_and_ctes_named_recursive_resolve_trigger_tables() {
        let triggers = |query: &str| {
            let sql = format!("CREATE MATERIALIZED VIEW `db`.`mv` TO dest AS {query}");
            read_view_triggers(&sql, "db", "history")
                .expect(query)
                .into_iter()
                .collect::<Vec<_>>()
        };
        for (query, expected) in [
            (
                "WITH RECURSIVE c AS (SELECT id FROM src) SELECT id FROM c",
                vec!["src"],
            ),
            (
                "WITH RECURSIVE c AS (SELECT id FROM src UNION ALL SELECT id FROM c) SELECT id FROM c",
                vec!["src"],
            ),
            (
                "WITH RECURSIVE c(x) AS (SELECT id FROM src UNION ALL SELECT x + 1 FROM c WHERE x < 3) SELECT x FROM c",
                vec!["src"],
            ),
            (
                "WITH RECURSIVE a AS (SELECT id FROM src), b AS (SELECT id FROM a) SELECT id FROM b",
                vec!["src"],
            ),
            (
                "WITH RECURSIVE c AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM c WHERE id < 3) SELECT id FROM c",
                Vec::<&str>::new(),
            ),
            (
                "WITH RECURSIVE c AS (SELECT id FROM src) SELECT x.id FROM c AS x JOIN b ON x.id = b.id",
                vec!["src"],
            ),
            (
                "WITH recursive AS (SELECT id FROM src) SELECT id FROM recursive",
                vec!["src"],
            ),
            (
                "WITH recursive(x) AS (SELECT id FROM src) SELECT x FROM recursive",
                vec!["src"],
            ),
            (
                "WITH RECURSIVE recursive AS (SELECT id FROM src) SELECT id FROM recursive",
                vec!["src"],
            ),
        ] {
            assert_eq!(triggers(query), expected, "{query}");
        }
    }
}
