use std::collections::{BTreeSet, HashSet};

use super::{
    Scanner, Token, TokenKind, is_keyword, is_symbol, read_catalog_table, read_local_table,
};
use crate::clickhouse::object_policy::{
    read_catalog_dictionary_functions, read_catalog_join_functions, read_dictionary_functions,
    read_join_functions,
};
use crate::clickhouse::sql_name::{catalog_identifier, identifier};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Expression,
    Source,
    Tables,
}

#[derive(Default)]
struct CteState {
    with_list: bool,
    awaiting_cte: bool,
    name: Option<String>,
    seen_as: bool,
    definitions: Vec<(String, usize)>,
    scopes: Vec<HashSet<String>>,
}

impl CteState {
    fn keyword(&mut self, sql: &str, token: &Token, catalog: bool) -> Option<bool> {
        if is_keyword(sql, token, "WITH") {
            self.with_list = true;
            self.awaiting_cte = true;
            self.name = None;
            self.seen_as = false;
            return Some(true);
        }
        if self.with_list && self.awaiting_cte {
            if !is_keyword(sql, token, "RECURSIVE") {
                self.name = Some(
                    if catalog {
                        catalog_identifier(sql, token).ok()?
                    } else {
                        identifier(sql, token).ok()?
                    }
                    .into_owned(),
                );
                self.awaiting_cte = false;
                self.seen_as = false;
            }
            return Some(true);
        }
        if self.with_list && is_keyword(sql, token, "AS") && self.name.is_some() {
            self.seen_as = true;
            return Some(true);
        }
        if self.with_list && !self.awaiting_cte && is_keyword(sql, token, "SELECT") {
            self.with_list = false;
        }
        if self.with_list && &sql[token.range.clone()] == "," && self.definitions.is_empty() {
            self.awaiting_cte = true;
            self.name = None;
            self.seen_as = false;
        }
        Some(false)
    }

    fn open(&mut self) -> Option<()> {
        if self.with_list && self.seen_as {
            self.definitions
                .push((self.name.take()?, self.scopes.len() - 1));
            self.seen_as = false;
        }
        self.scopes.push(HashSet::new());
        Some(())
    }

    fn close(&mut self) -> Option<()> {
        self.scopes.pop()?;
        if self
            .definitions
            .last()
            .is_some_and(|(_, depth)| depth + 1 == self.scopes.len())
        {
            let (name, depth) = self.definitions.pop()?;
            self.scopes.get_mut(depth)?.insert(name);
            self.with_list = true;
            self.awaiting_cte = false;
            self.name = None;
            self.seen_as = false;
        }
        Some(())
    }
}

/// Collect direct reads in statement order. Catalog resolution follows stored views separately.
pub(in crate::clickhouse) fn read_sources(
    sql: &str,
    database: &str,
    history: &str,
) -> Option<Vec<String>> {
    read_sources_with(sql, database, history, false)
}

pub(in crate::clickhouse) fn read_catalog_sources(
    sql: &str,
    database: &str,
    history: &str,
) -> Option<Vec<String>> {
    read_sources_with(sql, database, history, true)
}

fn read_sources_with(
    sql: &str,
    database: &str,
    history: &str,
    catalog: bool,
) -> Option<Vec<String>> {
    let has_scalar_reads = !read_function_calls(sql, catalog)?.is_empty()
        || if catalog {
            !read_catalog_dictionary_functions(sql)?.is_empty()
                || !read_catalog_join_functions(sql)?.is_empty()
        } else {
            !read_dictionary_functions(sql)?.is_empty() || !read_join_functions(sql)?.is_empty()
        };
    let mut lexer = Scanner::new(sql);
    let mut sources = Vec::new();
    let mut stack = Vec::new();
    let mut position = Position::Expression;
    let mut saw_select = false;
    let mut array_join = false;
    let mut cte = CteState::default();
    cte.scopes.push(HashSet::new());
    let mut current = lexer.next_token().ok()?;
    while let Some(token) = current {
        if token.kind == TokenKind::Separator || forbidden_clause(sql, &token) {
            return None;
        }
        let text = &sql[token.range.clone()];
        if is_keyword(sql, &token, "ARRAY")
            && lexer
                .clone()
                .next_token()
                .ok()?
                .is_some_and(|next| is_keyword(sql, &next, "JOIN"))
        {
            array_join = true;
            position = Position::Expression;
            current = lexer.next_token().ok()?;
            continue;
        }
        if position == Position::Source {
            position = Position::Tables;
            if is_symbol(sql, &token, "(") {
                // A parenthesized table expression could hide an unintroduced first table.
                let first = lexer.clone().next_token().ok()??;
                if !is_keyword(sql, &first, "SELECT") && !is_keyword(sql, &first, "WITH") {
                    return None;
                }
            } else {
                let qualified = lexer
                    .clone()
                    .next_token()
                    .ok()?
                    .is_some_and(|next| is_symbol(sql, &next, "."));
                let table = if catalog {
                    read_catalog_table(sql, &mut lexer, token, database, history).ok()?
                } else {
                    read_local_table(sql, &mut lexer, token, database, history).ok()?
                };
                if table
                    .tail
                    .as_ref()
                    .is_some_and(|tail| is_symbol(sql, tail, "(") || is_symbol(sql, tail, "."))
                {
                    return None;
                }
                if qualified
                    || !cte
                        .scopes
                        .iter()
                        .rev()
                        .any(|scope| scope.contains(table.name.as_ref()))
                {
                    sources.push(table.name.into_owned());
                }
                current = table.tail;
                continue;
            }
        }
        if cte.keyword(sql, &token, catalog)? {
            current = lexer.next_token().ok()?;
            continue;
        }
        match text {
            "(" | "[" => {
                cte.open()?;
                stack.push((text, position));
                position = Position::Expression;
            }
            ")" | "]" => {
                let (open, outer) = stack.pop()?;
                if !matches!((open, text), ("(", ")") | ("[", "]")) {
                    return None;
                }
                cte.close()?;
                position = outer;
            }
            "," if position == Position::Tables && !array_join => position = Position::Source,
            "{" | "}" => return None,
            _ if is_keyword(sql, &token, "FROM")
                || (is_keyword(sql, &token, "JOIN") && !array_join) =>
            {
                position = Position::Source;
            }
            _ if is_keyword(sql, &token, "SELECT") => {
                saw_select = true;
                position = Position::Expression;
            }
            _ if is_keyword(sql, &token, "IN") => {
                // IN can read a table without a FROM clause.
                if !is_symbol(sql, &lexer.clone().next_token().ok()??, "(") {
                    saw_select = true;
                    position = Position::Source;
                }
            }
            _ if ends_tables(sql, &token) => {
                array_join = false;
                position = Position::Expression;
            }
            _ => {}
        }
        current = lexer.next_token().ok()?;
    }
    ((saw_select || has_scalar_reads) && stack.is_empty() && position != Position::Source)
        .then_some(sources)
}

pub(in crate::clickhouse) fn read_function_calls(
    sql: &str,
    catalog: bool,
) -> Option<BTreeSet<String>> {
    let mut lexer = Scanner::new(sql);
    let mut names = BTreeSet::new();
    while let Some(token) = lexer.next_token().ok()? {
        if !matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
            continue;
        }
        if is_keyword(sql, &token, "APPLY") {
            let mut lookahead = lexer.clone();
            if is_symbol(sql, &lookahead.next_token().ok()??, "(") {
                let argument = lookahead.next_token().ok()??;
                if matches!(argument.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
                    let name = if catalog {
                        catalog_identifier(sql, &argument).ok()?
                    } else {
                        identifier(sql, &argument).ok()?
                    };
                    names.insert(name.into_owned());
                    lexer = lookahead;
                    continue;
                }
            }
        }
        let mut lookahead = lexer.clone();
        let Some(next) = lookahead.next_token().ok()? else {
            continue;
        };
        if !is_symbol(sql, &next, "(") {
            continue;
        }
        let name = if catalog {
            catalog_identifier(sql, &token).ok()?
        } else {
            identifier(sql, &token).ok()?
        };
        names.insert(name.into_owned());
    }
    Some(names)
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

#[cfg(test)]
mod tests {
    use super::{read_catalog_sources, read_function_calls, read_sources};

    #[test]
    fn array_join_expressions_do_not_become_tables() {
        for (sql, expected) in [
            (
                "SELECT id FROM source ARRAY JOIN xs AS x",
                vec!["source".to_owned()],
            ),
            ("SELECT x FROM xs ARRAY JOIN [1, 2]", vec!["xs".to_owned()]),
            (
                "SELECT x FROM xs ARRAY JOIN (SELECT id FROM source)",
                vec!["xs".to_owned(), "source".to_owned()],
            ),
        ] {
            assert_eq!(
                read_sources(sql, "default", "history"),
                Some(expected),
                "{sql}"
            );
        }
    }

    #[test]
    fn function_calls_are_collected_for_udf_checks() {
        let calls = read_function_calls(
            "SELECT toUInt64(id), dictGet('d', 'v', id), custom_read(id), `quoted_fn`(id)",
            false,
        )
        .unwrap();
        for name in ["toUInt64", "dictGet", "custom_read", "quoted_fn"] {
            assert!(calls.contains(name));
        }
        assert!(!calls.contains("id"));
        for sql in [
            "SELECT * APPLY(get_secret) FROM safe_source",
            "SELECT * APPLY(`get_secret`) FROM safe_source",
        ] {
            let calls = read_function_calls(sql, false).unwrap();
            assert!(calls.contains("get_secret"), "{sql}: {calls:?}");
        }
    }

    #[test]
    fn cte_bindings_resolve_underlying_reads_in_scope() {
        for (sql, expected) in [
            ("WITH c AS (SELECT 1 AS x) SELECT x FROM c", Vec::new()),
            (
                "WITH c AS (SELECT arrayJoin([1, 2]) AS x) SELECT x FROM c",
                Vec::new(),
            ),
            (
                "WITH c AS (SELECT (SELECT 1) AS x) SELECT x FROM c",
                Vec::new(),
            ),
            (
                "WITH c AS (SELECT (1 + 2) AS x) SELECT x FROM c",
                Vec::new(),
            ),
            (
                "WITH c AS (SELECT 1), d AS (SELECT * FROM c) SELECT * FROM d",
                Vec::new(),
            ),
            (
                "WITH c AS (WITH d AS (SELECT 1) SELECT * FROM d) SELECT * FROM c",
                Vec::new(),
            ),
            (
                "WITH c AS (WITH d AS (SELECT id FROM source) SELECT * FROM d) SELECT * FROM c",
                vec!["source".to_owned()],
            ),
            (
                "WITH c AS (SELECT id FROM source) SELECT id FROM c",
                vec!["source".to_owned()],
            ),
            (
                "INSERT INTO cte_dest WITH c AS (SELECT id FROM cte_source) SELECT id FROM c",
                vec!["cte_source".to_owned()],
            ),
            (
                "WITH c AS (SELECT id FROM c) SELECT id FROM c",
                vec!["c".to_owned()],
            ),
            ("WITH source AS (SELECT 1) SELECT * FROM source", Vec::new()),
            (
                "WITH remote_data AS (SELECT 1) SELECT secret FROM default.remote_data",
                vec!["remote_data".to_owned()],
            ),
        ] {
            assert_eq!(
                read_sources(sql, "default", "history"),
                Some(expected),
                "{sql}"
            );
        }
        assert_eq!(
            read_sources(
                "WITH c AS (SELECT installed_rank FROM history) SELECT * FROM c",
                "default",
                "history"
            ),
            None
        );
    }

    #[test]
    fn scalar_reads_do_not_require_select_or_from() {
        for sql in [
            "ALTER TABLE changes DELETE WHERE id = dictGet('lookup', 'id', 1)",
            "ALTER TABLE changes DELETE WHERE id = joinGet('lookup', 'id', 1)",
        ] {
            assert_eq!(read_sources(sql, "default", "history"), Some(Vec::new()));
        }
        assert_eq!(
            read_sources(
                "ALTER TABLE changes DELETE WHERE id = dictGetCustom('lookup', 'id', 1)",
                "default",
                "history"
            ),
            Some(Vec::new())
        );
    }

    #[test]
    fn resolves_implicit_in_table_reads() {
        assert_eq!(
            read_sources(
                "ALTER TABLE changes DELETE WHERE id IN lookup",
                "default",
                "history"
            ),
            Some(vec!["lookup".to_owned()])
        );
        for sql in [
            "ALTER TABLE changes DELETE WHERE id IN history",
            "ALTER TABLE changes DELETE WHERE id IN outside.lookup",
        ] {
            assert_eq!(read_sources(sql, "default", "history"), None);
        }
    }

    #[test]
    fn catalog_sources_decode_canonical_escapes_without_relaxing_input() {
        let persisted = r"SELECT s.id FROM `default`.`source\`tick` AS s JOIN `default`.`joined\\path` AS j ON j.id = s.id";
        assert_eq!(
            read_catalog_sources(persisted, "default", "history"),
            Some(vec!["source`tick".to_owned(), "joined\\path".to_owned()])
        );
        assert_eq!(read_sources(persisted, "default", "history"), None);
        assert_eq!(
            read_sources("SELECT id FROM `source``tick`", "default", "history"),
            Some(vec!["source`tick".to_owned()])
        );
    }
}
