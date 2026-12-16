use std::collections::{BTreeSet, HashSet};

use super::{
    Scanner, Token, TokenKind, is_keyword, is_symbol, read_catalog_table, read_local_table,
};
use crate::clickhouse::object_policy::{
    read_catalog_dictionary_functions, read_catalog_join_functions, read_dictionary_functions,
    read_join_functions,
};
use crate::clickhouse::sql_name::{catalog_identifier, follows_is_distinct, identifier};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Expression,
    Source,
    InSource,
    Tables,
}

#[derive(Default)]
enum WithClause {
    #[default]
    Outside,
    AwaitingDefinition,
    AwaitingAs(String),
    AwaitingOpen(String),
    Scalar,
    AfterDefinition,
}

#[derive(Default)]
struct CteState {
    clause: WithClause,
    /// Whether the current WITH list is `WITH RECURSIVE`: each name is bound inside its own body.
    recursive: bool,
    clauses: Vec<(WithClause, bool)>,
    definitions: Vec<(String, usize)>,
    scopes: Vec<HashSet<String>>,
}

fn consume_cte_columns(sql: &str, lexer: &mut Scanner) -> Option<()> {
    let mut depth = 1usize;
    while let Some(token) = lexer.next_token().ok()? {
        if is_symbol(sql, &token, "(") || is_symbol(sql, &token, "[") {
            depth += 1;
        } else if is_symbol(sql, &token, ")") || is_symbol(sql, &token, "]") {
            depth = depth.checked_sub(1)?;
            if depth == 0 {
                return Some(());
            }
        } else if depth == 1
            && !is_symbol(sql, &token, ",")
            && !matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
        {
            return None;
        }
    }
    None
}

impl CteState {
    fn keyword(
        &mut self,
        sql: &str,
        token: &Token,
        group_by: bool,
        lexer: &mut Scanner,
        catalog: bool,
    ) -> Option<bool> {
        if is_keyword(sql, token, "WITH") {
            if group_by {
                return Some(false);
            }
            let mut lookahead = lexer.clone();
            if is_keyword(sql, &lookahead.next_token().ok()??, "FILL")
                && lookahead
                    .next_token()
                    .ok()?
                    .is_none_or(|next| !is_keyword(sql, &next, "AS"))
            {
                return Some(false);
            }
            self.clause = WithClause::AwaitingDefinition;
            self.recursive = false;
            return Some(true);
        }
        if matches!(self.clause, WithClause::AwaitingDefinition) {
            if is_keyword(sql, token, "RECURSIVE") {
                self.recursive = true;
                return Some(true);
            }
            let mut lookahead = lexer.clone();
            let next = lookahead.next_token().ok()??;
            let definition = if is_keyword(sql, &next, "AS") {
                is_symbol(sql, &lookahead.next_token().ok()??, "(")
            } else if is_symbol(sql, &next, "(") {
                let mut depth = 1usize;
                while let Some(next) = lookahead.next_token().ok()? {
                    if is_symbol(sql, &next, "(") || is_symbol(sql, &next, "[") {
                        depth += 1;
                    } else if is_symbol(sql, &next, ")") || is_symbol(sql, &next, "]") {
                        depth = depth.checked_sub(1)?;
                        if depth == 0 {
                            break;
                        }
                    }
                }
                is_keyword(sql, &lookahead.next_token().ok()??, "AS")
                    && is_symbol(sql, &lookahead.next_token().ok()??, "(")
            } else {
                false
            };
            if definition {
                let name = if catalog {
                    catalog_identifier(sql, token).ok()?
                } else {
                    identifier(sql, token).ok()?
                }
                .into_owned();
                self.clause = WithClause::AwaitingAs(name);
                return Some(true);
            }
            self.clause = WithClause::Scalar;
        }
        match &mut self.clause {
            WithClause::Scalar => {
                if &sql[token.range.clone()] == "," {
                    self.clause = WithClause::AwaitingDefinition;
                    return Some(true);
                }
                if is_keyword(sql, token, "SELECT") {
                    self.clause = WithClause::Outside;
                }
            }
            WithClause::AwaitingAs(_) if is_symbol(sql, token, "(") => {
                consume_cte_columns(sql, lexer)?;
                return Some(true);
            }
            WithClause::AwaitingAs(name) if is_keyword(sql, token, "AS") => {
                self.clause = WithClause::AwaitingOpen(std::mem::take(name));
                return Some(true);
            }
            WithClause::AfterDefinition => {
                if is_keyword(sql, token, "SELECT") {
                    self.clause = WithClause::Outside;
                } else if &sql[token.range.clone()] == "," {
                    self.clause = WithClause::AwaitingDefinition;
                }
            }
            _ => {}
        }
        Some(false)
    }

    fn open(&mut self) {
        let definition = match &self.clause {
            WithClause::AwaitingOpen(name) => Some(name.clone()),
            _ => None,
        };
        let depth = self.scopes.len() - 1;
        self.clauses
            .push((std::mem::take(&mut self.clause), self.recursive));
        let mut body = HashSet::new();
        if let Some(name) = definition {
            if self.recursive {
                body.insert(name.clone());
            }
            self.definitions.push((name, depth));
        }
        self.scopes.push(body);
    }

    fn close(&mut self) -> Option<()> {
        self.scopes.pop()?;
        (self.clause, self.recursive) = self.clauses.pop()?;
        if self
            .definitions
            .last()
            .is_some_and(|(_, depth)| depth + 1 == self.scopes.len())
        {
            let (name, depth) = self.definitions.pop()?;
            self.scopes.get_mut(depth)?.insert(name);
            self.clause = WithClause::AfterDefinition;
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

#[allow(clippy::too_many_lines)]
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
    let (mut saw_select, mut group_by) = (false, false);
    let mut function_context = false;
    let mut pending_call = None;
    let (mut join_condition, mut qualified) = (false, false);
    let mut cte = CteState::default();
    cte.scopes.push(HashSet::new());
    let mut current = lexer.next_token().ok()?;
    let mut recent = ["", ""];
    while let Some(token) = current {
        if token.kind == TokenKind::Separator || forbidden_clause(sql, &token) {
            return None;
        }
        let text = &sql[token.range.clone()];
        let before = recent;
        recent = [recent[1], text];
        let open_call = pending_call.take();
        let qualified_keyword = std::mem::take(&mut qualified);
        if qualified_keyword && matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
        {
            // A word after `.` is a field name, never a clause keyword.
            pending_call = starts_call(sql, &token, &lexer, catalog);
            current = lexer.next_token().ok()?;
            continue;
        }
        if is_keyword(sql, &token, "ARRAY")
            && lexer
                .clone()
                .next_token()
                .ok()?
                .is_some_and(|next| is_keyword(sql, &next, "JOIN"))
        {
            position = Position::Expression;
            let join = lexer.next_token().ok()??;
            if !is_keyword(sql, &join, "JOIN") {
                return None;
            }
            current = lexer.next_token().ok()?;
            continue;
        }
        if matches!(position, Position::Source | Position::InSource) {
            position = if position == Position::InSource {
                Position::Expression
            } else {
                Position::Tables
            };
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
        if position == Position::Tables && is_keyword(sql, &token, "AS") {
            let alias = lexer.next_token().ok()??;
            if catalog {
                catalog_identifier(sql, &alias).ok()?
            } else {
                identifier(sql, &alias).ok()?
            };
            current = lexer.next_token().ok()?;
            continue;
        }
        if cte.keyword(sql, &token, group_by, &mut lexer, catalog)? {
            current = lexer.next_token().ok()?;
            continue;
        }
        match text {
            "(" | "[" => {
                cte.open();
                let expression_from = open_call.as_deref().is_some_and(|name: &str| {
                    ["EXTRACT", "SUBSTRING", "TRIM"]
                        .iter()
                        .any(|function: &&str| name.eq_ignore_ascii_case(function))
                });
                stack.push((text, position, group_by, function_context, join_condition));
                position = Position::Expression;
                group_by = false;
                function_context = expression_from || (function_context && open_call.is_none());
            }
            ")" | "]" => {
                let (open, outer, outer_group_by, outer_function, outer_join) = stack.pop()?;
                if !matches!((open, text), ("(", ")") | ("[", "]")) {
                    return None;
                }
                cte.close()?;
                position = outer;
                group_by = outer_group_by;
                function_context = outer_function;
                join_condition = outer_join;
            }
            "," if position == Position::Tables => position = Position::Source,
            "{" | "}" => return None,
            "." => qualified = true,
            _ if is_keyword(sql, &token, "ON") || is_keyword(sql, &token, "USING") => {
                join_condition = true;
            }
            _ if is_keyword(sql, &token, "FROM") && follows_is_distinct(before[0], before[1]) => {}
            _ if is_keyword(sql, &token, "FROM") || is_keyword(sql, &token, "JOIN") => {
                let from_subquery = from_starts_subquery(sql, &lexer)?;
                (position, group_by, join_condition) =
                    from_clause(function_context && !from_subquery);
            }
            _ if is_keyword(sql, &token, "SELECT") => {
                saw_select = true;
                (position, group_by, function_context, join_condition) = select_clause();
            }
            _ if function_form_in(sql, &token, &lexer, catalog)? => {
                return None;
            }
            _ if is_keyword(sql, &token, "IN") => {
                // IN can read a table without a FROM clause. Any other operand is an
                // expression, which the call and registry checks already judge.
                if in_operand_is_table_name(sql, &lexer)? {
                    saw_select = true;
                    position = Position::InSource;
                }
            }
            _ if !join_keyword_operand(sql, &token, &lexer, join_condition)?
                && ends_tables(sql, &token) =>
            {
                group_by = finish_tables(sql, &token, &mut join_condition);
                position = Position::Expression;
            }
            _ => {}
        }
        pending_call = starts_call(sql, &token, &lexer, catalog);
        current = lexer.next_token().ok()?;
    }
    let complete = saw_select || has_scalar_reads;
    (complete && stack.is_empty() && !matches!(position, Position::Source | Position::InSource))
        .then_some(sources)
}

/// Whether the operand that follows `IN` names a table: a name, or `database.name`, that is
/// not the start of a call. `IN tuple(1, 2)`, `IN [1, 2]` and `IN 1` are values.
fn in_operand_is_table_name(sql: &str, lexer: &Scanner) -> Option<bool> {
    let mut lookahead = lexer.clone();
    let is_name = |token: &Token| {
        matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
            && !["NULL", "TRUE", "FALSE"]
                .iter()
                .any(|literal| is_keyword(sql, token, literal))
    };
    let first = lookahead.next_token().ok()??;
    if !is_name(&first) {
        return Some(false);
    }
    let mut next = lookahead.next_token().ok()?;
    if next
        .as_ref()
        .is_some_and(|token| is_symbol(sql, token, "."))
    {
        let second = lookahead.next_token().ok()??;
        if !is_name(&second) {
            return Some(false);
        }
        next = lookahead.next_token().ok()?;
    }
    Some(!next.is_some_and(|token| is_symbol(sql, &token, "(")))
}

/// Every identifier in a higher-order function's first argument, unless that
/// argument is a lambda. The callback may sit behind modifiers, parentheses or an
/// alias (`f`, `(f)`, `f AS g`, `ALL f`), so no single token can be trusted to be
/// the callback: every name in the argument is checked against the registry, and an
/// identifier that cannot be decoded refuses the statement.
fn read_bare_function_arguments(sql: &str, lexer: &Scanner, catalog: bool) -> Option<Vec<String>> {
    let mut lexer = lexer.clone();
    let mut names = Vec::new();
    let mut depth = 0usize;
    while let Some(token) = lexer.next_token().ok()? {
        if is_symbol(sql, &token, "->") && depth == 0 {
            return Some(Vec::new());
        }
        if matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
            let name = if catalog {
                catalog_identifier(sql, &token).ok()?
            } else {
                identifier(sql, &token).ok()?
            };
            names.push(name.into_owned());
            continue;
        }
        match sql[token.range.clone()].chars().next() {
            Some('(' | '[' | '{') if token.kind == TokenKind::Symbol => depth += 1,
            Some(')' | ']' | '}') if token.kind == TokenKind::Symbol => {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            }
            Some(',') if token.kind == TokenKind::Symbol && depth == 0 => break,
            _ => {}
        }
    }
    Some(names)
}

/// Every name a statement can invoke, over the statement as written. A name that a
/// declaration introduces (a table, view, dictionary, index, projection or engine) is not a
/// call even when a parenthesis follows it. A declaration keyword declares only where the
/// grammar puts one (`CREATE TABLE`, `ADD INDEX`, `INSERT INTO`), so the same word used as a
/// function or a column name anywhere else stays an ordinary name and its calls are collected.
pub(in crate::clickhouse) fn read_function_calls(
    sql: &str,
    catalog: bool,
) -> Option<BTreeSet<String>> {
    let mut lexer = Scanner::new(sql);
    let mut names = BTreeSet::new();
    let mut previous: Option<&str> = None;
    let (mut depth, mut in_query) = (0usize, false);
    while let Some(token) = lexer.next_token().ok()? {
        let before = previous.take();
        let word = matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier);
        if is_symbol(sql, &token, "(") {
            depth += 1;
        } else if is_symbol(sql, &token, ")") {
            depth = depth.saturating_sub(1);
        }
        if token.kind == TokenKind::Word {
            previous = Some(&sql[token.range.clone()]);
        }
        if !word {
            continue;
        }
        in_query |= is_keyword(sql, &token, "SELECT");
        if declares(sql, &token, before, depth, in_query)
            && let Some(after) = skip_declared_name(sql, &token, &lexer)
        {
            lexer = after;
            previous = None;
            continue;
        }
        if is_keyword(sql, &token, "APPLY") {
            let mut lookahead = lexer.clone();
            let next = lookahead.next_token().ok()??;
            let parenthesized = is_symbol(sql, &next, "(");
            let argument = if parenthesized {
                lookahead.next_token().ok()??
            } else {
                next
            };
            if matches!(argument.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
                let name = if catalog {
                    catalog_identifier(sql, &argument).ok()?
                } else {
                    identifier(sql, &argument).ok()?
                };
                collect_call(&mut names, name.into_owned())?;
                if parenthesized {
                    lexer = lookahead;
                }
                continue;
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
        }
        .into_owned();
        if HIGHER_ORDER_FUNCTIONS
            .iter()
            .any(|function| name.eq_ignore_ascii_case(function))
        {
            for argument in read_bare_function_arguments(sql, &lookahead, catalog)? {
                collect_call(&mut names, argument)?;
            }
        }
        collect_call(&mut names, name)?;
    }
    Some(names)
}

/// Every name that can be invoked, as a call, an APPLY target or a bare callback,
/// enters the set here. `getClientHTTPHeader` can never be registry-checked because
/// it is an ordinary System function, so it is refused at this one place.
fn collect_call(names: &mut BTreeSet<String>, name: String) -> Option<()> {
    if name.eq_ignore_ascii_case("getClientHTTPHeader") {
        return None;
    }
    names.insert(name);
    Some(())
}

fn starts_call(sql: &str, token: &Token, lexer: &Scanner, catalog: bool) -> Option<String> {
    if !matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
        || is_keyword(sql, token, "SELECT")
        || is_keyword(sql, token, "WITH")
    {
        return None;
    }
    if !lexer
        .clone()
        .next_token()
        .ok()?
        .is_some_and(|next| is_symbol(sql, &next, "("))
    {
        return None;
    }
    let name = if catalog {
        catalog_identifier(sql, token).ok()?
    } else {
        identifier(sql, token).ok()?
    };
    Some(name.into_owned())
}

/// Whether `token` is a keyword that declares the name after it in this place of the
/// statement, given the word `before` it. The same words are also functions and columns
/// (`SELECT projection(1)`, `WHERE index = f(1)`), so a keyword outside the grammar of a
/// declaration declares nothing.
fn declares(sql: &str, token: &Token, before: Option<&str>, depth: usize, in_query: bool) -> bool {
    let after = |words: &[&str]| {
        before.is_some_and(|before| words.iter().any(|word| before.eq_ignore_ascii_case(word)))
    };
    let is = |keyword: &str| is_keyword(sql, token, keyword);
    if is("TABLE") {
        after(&["CREATE", "ALTER", "INTO", "DROP", "TRUNCATE"])
    } else if is("VIEW") {
        after(&["CREATE", "MATERIALIZED", "REPLACE", "DROP"])
    } else if is("DICTIONARY") {
        after(&["CREATE", "DROP"])
    } else if is("INTO") {
        after(&["INSERT"])
    } else if is("INDEX") || is("PROJECTION") {
        after(&["ADD", "DROP", "CLEAR", "MATERIALIZE"])
    } else if is("ENGINE") {
        depth == 0 && !in_query
    } else {
        false
    }
}

/// The lexer past the name that the declaration keyword `keyword` introduces, or `None` when
/// no name follows it. `TABLE` after `INTO`, `IF [NOT] EXISTS`, the `=` of `ENGINE =` and a
/// `db.` qualifier come first. `FUNCTION` after `INTO` is a table function, not a name.
fn skip_declared_name<'a>(sql: &str, keyword: &Token, lexer: &Scanner<'a>) -> Option<Scanner<'a>> {
    let mut lookahead = lexer.clone();
    let engine = is_keyword(sql, keyword, "ENGINE");
    let mut token = lookahead.next_token().ok()??;
    while ["TABLE", "IF", "NOT", "EXISTS"]
        .iter()
        .any(|filler| is_keyword(sql, &token, filler))
        || (engine && is_symbol(sql, &token, "="))
    {
        token = lookahead.next_token().ok()??;
    }
    loop {
        let word = matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier);
        if !word || is_keyword(sql, &token, "FUNCTION") {
            return None;
        }
        let mut after = lookahead.clone();
        if !after
            .next_token()
            .ok()?
            .is_some_and(|dot| is_symbol(sql, &dot, "."))
        {
            return Some(lookahead);
        }
        lookahead = after;
        token = lookahead.next_token().ok()??;
    }
}

// ClickHouse FunctionArrayMapped registrations and the map adapter's lambda functions.
const HIGHER_ORDER_FUNCTIONS: &[&str] = &[
    "arrayAll",
    "arrayAvg",
    "arrayBottomK",
    "arrayCompact",
    "arrayCount",
    "arrayCumSum",
    "arrayCumSumNonNegative",
    "arrayDifference",
    "arrayExists",
    "arrayFill",
    "arrayFilter",
    "arrayFirst",
    "arrayFirstIndex",
    "arrayFirstOrNull",
    "arrayFold",
    "arrayLast",
    "arrayLastIndex",
    "arrayLastOrNull",
    "arrayMap",
    "arrayMax",
    "arrayMaxIndex",
    "arrayMin",
    "arrayMinIndex",
    "arrayPackBitGroupsToFixedString",
    "arrayPackBitGroupsToString",
    "arrayPackBitGroupsToUInt64",
    "arrayPackBitsToFixedString",
    "arrayPackBitsToString",
    "arrayPackBitsToUInt64",
    "arrayPartialReverseSort",
    "arrayPartialSort",
    "arrayProduct",
    "arrayReverseFill",
    "arrayReverseSort",
    "arrayReverseSplit",
    "arraySort",
    "arraySplit",
    "arraySum",
    "arrayTopK",
    "mapAll",
    "mapApply",
    "mapExists",
    "mapFilter",
    "mapPartialReverseSort",
    "mapPartialSort",
    "mapReverseSort",
    "mapSort",
];

const TABLE_FUNCTIONS: &[&str] = &[
    "azureBlobStorage",
    "cluster",
    "clusterAllReplicas",
    "cosn",
    "deltaLake",
    "dictionary",
    "file",
    "fuzzJSON",
    "gcs",
    "generateRandom",
    "hdfs",
    "hudi",
    "iceberg",
    "input",
    "jdbc",
    "join",
    "kafka",
    "merge",
    "mongodb",
    "mysql",
    "nats",
    "numbers",
    "numbers_mt",
    "odbc",
    "oss",
    "postgresql",
    "rabbitmq",
    "redis",
    "remote",
    "remoteSecure",
    "s3",
    "s3Cluster",
    "sqlite",
    "url",
    "values",
    "zeros",
    "zeros_mt",
];

const IN_FAMILY: &[&str] = &[
    "IN",
    "NOTIN",
    "GLOBALIN",
    "GLOBALNOTIN",
    "NULLIN",
    "GLOBALNULLIN",
    "NOTNULLIN",
    "GLOBALNOTNULLIN",
    "INIGNORESET",
    "GLOBALINIGNORESET",
    "NOTINIGNORESET",
    "GLOBALNOTINIGNORESET",
    "NULLINIGNORESET",
    "GLOBALNULLINIGNORESET",
    "NOTNULLINIGNORESET",
    "GLOBALNOTNULLINIGNORESET",
];

fn function_form_in(sql: &str, token: &Token, lexer: &Scanner, catalog: bool) -> Option<bool> {
    if !matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
        return Some(false);
    }
    let name = if catalog {
        catalog_identifier(sql, token)
    } else {
        identifier(sql, token)
    };
    let Ok(name) = name else {
        return Some(false);
    };
    if !IN_FAMILY
        .iter()
        .any(|family| family.eq_ignore_ascii_case(&name))
    {
        return Some(false);
    }
    let mut lexer = lexer.clone();
    if !is_symbol(sql, &lexer.next_token().ok()??, "(") {
        return Some(false);
    }
    let first = lexer.clone().next_token().ok()??;
    if is_keyword(sql, &first, "SELECT") || is_keyword(sql, &first, "WITH") {
        return Some(false);
    }
    let mut argument = 1usize;
    loop {
        let (table, delimiter) = bare_in_operand(sql, &mut lexer, catalog)?;
        if table && (argument == 2 || (argument == 1 && is_symbol(sql, &delimiter, ")"))) {
            return Some(true);
        }
        if is_symbol(sql, &delimiter, ")") {
            return Some(false);
        }
        argument += 1;
    }
}

fn bare_in_operand(sql: &str, lexer: &mut Scanner, catalog: bool) -> Option<(bool, Token)> {
    let mut wrapped = 0usize;
    loop {
        let mut lookahead = lexer.clone();
        if !is_symbol(sql, &lookahead.next_token().ok()??, "(") {
            break;
        }
        wrapped += 1;
        *lexer = lookahead;
    }
    let candidate = lexer.next_token().ok()??;
    let mut bare = matches!(
        candidate.kind,
        TokenKind::Word | TokenKind::QuotedIdentifier
    ) && !["NULL", "TRUE", "FALSE"]
        .iter()
        .any(|literal| is_keyword(sql, &candidate, literal));
    if bare {
        if catalog {
            catalog_identifier(sql, &candidate).ok()?
        } else {
            identifier(sql, &candidate).ok()?
        };
    }
    let mut next = lexer.next_token().ok()??;
    if bare && is_symbol(sql, &next, "(") {
        let name = if catalog {
            catalog_identifier(sql, &candidate).ok()?
        } else {
            identifier(sql, &candidate).ok()?
        };
        if TABLE_FUNCTIONS
            .iter()
            .any(|function| name.eq_ignore_ascii_case(function))
        {
            return None;
        }
    }
    while is_symbol(sql, &next, ".") {
        let name = lexer.next_token().ok()??;
        if !matches!(name.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
            bare = false;
            break;
        }
        next = lexer.next_token().ok()??;
    }
    for _ in 0..wrapped {
        if !is_symbol(sql, &next, ")") {
            bare = false;
            break;
        }
        next = lexer.next_token().ok()??;
    }
    if !is_symbol(sql, &next, ",") && !is_symbol(sql, &next, ")") {
        bare = false;
    }
    let mut depth = 1 + wrapped;
    loop {
        if (is_symbol(sql, &next, ",") || is_symbol(sql, &next, ")")) && depth == 1 {
            return Some((bare, next));
        }
        if is_symbol(sql, &next, "(") || is_symbol(sql, &next, "[") {
            depth += 1;
        } else if is_symbol(sql, &next, ")") || is_symbol(sql, &next, "]") {
            depth = depth.checked_sub(1)?;
        }
        next = lexer.next_token().ok()??;
    }
}

fn finish_tables(sql: &str, token: &Token, join_condition: &mut bool) -> bool {
    *join_condition = false;
    is_keyword(sql, token, "GROUP")
}

fn from_starts_subquery(sql: &str, lexer: &Scanner) -> Option<bool> {
    let mut lexer = lexer.clone();
    let mut depth = 1usize;
    while let Some(token) = lexer.next_token().ok()? {
        if is_symbol(sql, &token, "(") || is_symbol(sql, &token, "[") {
            depth += 1;
        } else if is_symbol(sql, &token, ")") || is_symbol(sql, &token, "]") {
            if depth == 1 {
                return Some(false);
            }
            depth -= 1;
        } else if is_keyword(sql, &token, "SELECT") {
            return Some(true);
        }
    }
    Some(false)
}

fn from_clause(function_context: bool) -> (Position, bool, bool) {
    (
        if function_context {
            Position::Expression
        } else {
            Position::Source
        },
        false,
        false,
    )
}

fn select_clause() -> (Position, bool, bool, bool) {
    (Position::Expression, false, false, false)
}

fn join_keyword_operand(
    sql: &str,
    token: &Token,
    lexer: &Scanner,
    join_condition: bool,
) -> Option<bool> {
    if !join_condition || !ends_tables(sql, token) {
        return Some(false);
    }
    Some(lexer.clone().next_token().ok()?.is_some_and(|next| {
        matches!(
            &sql[next.range.clone()],
            ")" | "]" | "=" | "." | "+" | "-" | "/" | "%"
        )
    }))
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
    use super::{
        HIGHER_ORDER_FUNCTIONS, IN_FAMILY, read_catalog_sources, read_function_calls, read_sources,
    };

    #[test]
    fn in_reads_a_table_only_for_a_bare_or_qualified_name() {
        for (sql, expected) in [
            ("SELECT 1 IN (1, 2)", vec![]),
            ("SELECT 1 IN tuple(1, 2)", vec![]),
            ("SELECT 1 NOT IN tuple(1, 2)", vec![]),
            ("SELECT 1 GLOBAL IN tuple(1)", vec![]),
            ("SELECT 1 IN [1, 2]", vec![]),
            ("SELECT 1 IN array(1, 2)", vec![]),
            ("SELECT 1 IN range(3)", vec![]),
            ("SELECT 1 IN 1", vec![]),
            ("SELECT 1 IN NULL", vec![]),
            ("SELECT id FROM src WHERE id IN tuple(1, 2)", vec!["src"]),
            ("SELECT 1 IN lookup", vec!["lookup"]),
            ("SELECT 1 IN default.lookup", vec!["lookup"]),
            (
                "SELECT id FROM src WHERE id IN lookup",
                vec!["src", "lookup"],
            ),
        ] {
            assert_eq!(
                read_sources(sql, "default", "history"),
                Some(expected.into_iter().map(str::to_owned).collect()),
                "{sql}"
            );
        }
        // A table function is a call, which the registry denies wherever it appears.
        assert!(
            read_function_calls("SELECT 1 IN merge('db', '^t$')", false)
                .unwrap()
                .contains("merge")
        );
    }

    #[test]
    fn is_distinct_from_compares_values_and_reads_no_table() {
        for (sql, expected) in [
            (
                "SELECT id IS NOT DISTINCT FROM dim AS e FROM src",
                vec!["src"],
            ),
            ("SELECT id IS DISTINCT FROM dim AS e FROM src", vec!["src"]),
            (
                "SELECT id is not distinct from other_col FROM src",
                vec!["src"],
            ),
            (
                "SELECT id FROM src WHERE a IS NOT DISTINCT FROM b",
                vec!["src"],
            ),
            ("SELECT DISTINCT id FROM src", vec!["src"]),
            (
                "SELECT NOT DISTINCT_flag FROM src JOIN dim ON src.id = dim.id",
                vec!["src", "dim"],
            ),
        ] {
            assert_eq!(
                read_sources(sql, "default", "history"),
                Some(expected.into_iter().map(str::to_owned).collect()),
                "{sql}"
            );
        }
    }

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
    fn nested_array_joins_restore_outer_clause_state() {
        assert_eq!(
            read_sources(
                "INSERT INTO leak SELECT s.secret FROM (SELECT x FROM array_source ARRAY JOIN xs AS x) a JOIN outside.secrets s ON 1",
                "default",
                "history"
            ),
            None
        );
        for (sql, expected) in [
            (
                "SELECT s.secret FROM (SELECT x FROM array_source ARRAY JOIN xs AS x) a JOIN secrets s ON 1",
                vec!["array_source".to_owned(), "secrets".to_owned()],
            ),
            (
                "SELECT x FROM array_source ARRAY JOIN (SELECT j.x FROM joined j) AS x",
                vec!["array_source".to_owned(), "joined".to_owned()],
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
    fn ordinary_join_after_array_join_is_a_physical_source() {
        assert_eq!(
            read_sources(
                "SELECT s.secret FROM array_source ARRAY JOIN xs AS x JOIN outside.secrets AS s ON 1",
                "default",
                "history"
            ),
            None
        );
        assert_eq!(
            read_sources(
                "SELECT j.value FROM array_source ARRAY JOIN xs AS x JOIN joined AS j ON 1",
                "default",
                "history"
            ),
            Some(vec!["array_source".to_owned(), "joined".to_owned()])
        );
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
        let bare_apply =
            read_function_calls("SELECT * APPLY protected_udf FROM events", false).unwrap();
        assert!(bare_apply.contains("protected_udf"), "{bare_apply:?}");
        let calls = read_function_calls(
            "SELECT arrayMap((protected_udf), [1]), arrayFilter(`protected_udf`, [2]), \
             arrayFill(protected_udf, [1, 2]), arrayReverseFill(protected_udf, [1, 2]), \
             arraySplit(protected_udf, [1, 2]), arrayReverseSplit(protected_udf, [1, 2]), \
             arrayMap(toUInt64, [3]), arrayMap(x -> x + 1, [4])",
            false,
        )
        .unwrap();
        assert!(calls.contains("protected_udf"), "{calls:?}");
        assert!(calls.contains("toUInt64"), "{calls:?}");
        assert!(calls.contains("arrayMap"), "{calls:?}");
        assert!(calls.contains("arrayFilter"), "{calls:?}");
        assert!(calls.contains("arrayFill"), "{calls:?}");
        assert!(calls.contains("arrayReverseFill"), "{calls:?}");
        assert!(calls.contains("arraySplit"), "{calls:?}");
        assert!(calls.contains("arrayReverseSplit"), "{calls:?}");
        assert!(!calls.contains("x"), "{calls:?}");
        let calls = read_function_calls("SELECT if(flag, 1, 0)", false).unwrap();
        assert!(calls.contains("if"), "{calls:?}");
        assert!(!calls.contains("flag"), "{calls:?}");
        for sql in [
            "SELECT getClientHTTPHeader('Authorization')",
            "SELECT GETCLIENTHTTPHEADER('Authorization')",
            "SELECT * APPLY getClientHTTPHeader FROM events",
            "SELECT * APPLY(getClientHTTPHeader) FROM events",
            "SELECT arrayMap(getClientHTTPHeader, ['Authorization'])",
            "SELECT arrayMap((`getClientHTTPHeader`), ['Authorization'])",
            "SELECT mapApply(getClientHTTPHeader, map('a', 'b'))",
        ] {
            assert_eq!(read_function_calls(sql, false), None, "{sql}");
            assert_eq!(read_function_calls(sql, true), None, "{sql}");
        }
    }

    #[test]
    fn declared_names_are_not_calls_but_everything_else_in_a_declaration_is() {
        for sql in [
            "CREATE TABLE values (id UInt64) ENGINE = Null",
            "CREATE TABLE IF NOT EXISTS events.url (id UInt64) ENGINE = Join(ANY, LEFT, id)",
            "CREATE TABLE t (id UInt64) ENGINE = Merge(db, 'x')",
            "CREATE VIEW file (id) AS SELECT 1",
            "CREATE DICTIONARY numbers (id UInt64) PRIMARY KEY id",
            "ALTER TABLE t ADD INDEX remote (a) TYPE minmax GRANULARITY 1",
            "ALTER TABLE t ADD PROJECTION `s3` (SELECT a ORDER BY a)",
            "INSERT INTO input (a, b) SELECT 1, 2",
            "INSERT INTO TABLE db.merge (a) SELECT 1",
        ] {
            let calls = read_function_calls(sql, false).unwrap();
            for name in [
                "values", "url", "Merge", "Join", "Null", "file", "numbers", "remote", "s3",
                "input", "merge",
            ] {
                assert!(!calls.contains(name), "{sql}: {calls:?}");
            }
        }
        for (sql, name) in [
            (
                "CREATE TABLE t (a UInt64, b UInt64 TTL ts + toIntervalDay(protected_udf(1))) ENGINE = Null",
                "protected_udf",
            ),
            (
                "CREATE TABLE t (a Nullable(UInt64)) ENGINE = Null",
                "Nullable",
            ),
            (
                "CREATE TABLE t (a UInt64) ENGINE = ReplacingMergeTree(protected_udf(a))",
                "protected_udf",
            ),
            ("INSERT INTO FUNCTION s3('x') SELECT 1", "s3"),
            ("INSERT INTO t SELECT * FROM numbers(3)", "numbers"),
            ("CREATE TABLE t AS SELECT * FROM file('x')", "file"),
            ("DROP TABLE t; SELECT url('x')", "url"),
        ] {
            let calls = read_function_calls(sql, false).unwrap();
            assert!(calls.contains(name), "{sql}: {calls:?}");
        }
    }

    #[test]
    fn declaration_keywords_used_as_names_do_not_hide_a_call() {
        // The server runs a user function named like a declaration keyword, and a column may
        // carry such a name too (probed on 26.8.58.3), so a keyword outside the place its
        // declaration stands declares nothing.
        for sql in [
            "INSERT INTO out SELECT projection(1)",
            "SELECT index(1)",
            "SELECT table(1)",
            "SELECT view(SELECT 1)",
            "SELECT engine(1)",
            "SELECT into(1)",
            "SELECT dictionary(1)",
            "SELECT * FROM t WHERE index = protected_udf(1)",
            "SELECT * FROM t WHERE engine = protected_udf(1)",
            "SELECT * FROM t WHERE table = protected_udf(1)",
            "SELECT * FROM t WHERE view = protected_udf(1)",
            "SELECT 1 AS projection, protected_udf(1)",
            "SELECT * FROM (SELECT 1 AS table) WHERE table = protected_udf(1)",
            "INSERT INTO t SELECT 1 WHERE index = protected_udf(1)",
            "INSERT INTO t (a) SELECT index = protected_udf(1)",
            "INSERT INTO TABLE FUNCTION remote('x') SELECT 1",
            "CREATE VIEW v AS SELECT index = protected_udf(1)",
            "CREATE MATERIALIZED VIEW mv TO dest AS SELECT engine = protected_udf(1) FROM src",
            "ALTER TABLE t DELETE WHERE index = protected_udf(1)",
            "ALTER TABLE t UPDATE a = protected_udf(1) WHERE table = 1",
        ] {
            let calls = read_function_calls(sql, false).unwrap();
            let expected = [
                "projection",
                "index",
                "table",
                "view",
                "engine",
                "into",
                "dictionary",
                "protected_udf",
                "remote",
            ];
            assert!(
                expected.iter().any(|name| calls.contains(*name)),
                "{sql}: {calls:?}"
            );
        }
        // The word that is a call is the word itself, where it is one.
        for (sql, name) in [
            ("SELECT projection(1)", "projection"),
            ("SELECT view(SELECT 1)", "view"),
            (
                "SELECT * FROM t WHERE index = protected_udf(1)",
                "protected_udf",
            ),
            (
                "INSERT INTO t SELECT 1 WHERE engine = protected_udf(1)",
                "protected_udf",
            ),
        ] {
            assert!(
                read_function_calls(sql, false).unwrap().contains(name),
                "{sql}"
            );
        }
    }

    #[test]
    fn ordinary_declarations_collect_no_name_the_server_registry_denies() {
        // These are the registered table functions that also read as keywords, engines or
        // INSERT targets. Column types and codecs match no registry name, so they may
        // stay in the set without ever being denied.
        let denied = [
            "values",
            "numbers",
            "format",
            "null",
            "view",
            "dictionary",
            "merge",
            "input",
            "file",
            "url",
            "remote",
            "cluster",
            "s3",
            "join",
        ];
        for sql in [
            "INSERT INTO numbers (id) SELECT 1",
            "INSERT INTO db.values (id, note) SELECT 1, 'a'",
            "CREATE TABLE numbers (id UInt64, stamp DateTime64(3, 'UTC'), n Nullable(String) \
             CODEC(ZSTD(1)), t Array(LowCardinality(String)), m Map(String, UInt8), \
             d Decimal(10, 2), f FixedString(4), e Enum8('a' = 1)) ENGINE = ReplacingMergeTree \
             PARTITION BY id ORDER BY (id) PRIMARY KEY (id) SETTINGS index_granularity = 8192",
            "CREATE TABLE view (id UInt64) ENGINE = Null",
            "CREATE DICTIONARY dictionary (id UInt64, v String DEFAULT 'x') PRIMARY KEY id \
             SOURCE(CLICKHOUSE(TABLE 't')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
            "ALTER TABLE merge MODIFY COLUMN v Nullable(String) CODEC(ZSTD(1))",
        ] {
            let calls = read_function_calls(sql, false).unwrap();
            for name in denied {
                assert!(
                    !calls.iter().any(|call| call.eq_ignore_ascii_case(name)),
                    "{sql}: {calls:?}"
                );
            }
        }
    }

    #[test]
    fn ordinary_columns_nested_in_higher_order_calls_are_collected_and_pass_the_registry() {
        // `arraySum` takes `arrayMap(...)` as its first, non-lambda argument, so every
        // identifier in it is collected. None of them names a registry entry, so the
        // registry check accepts the statement.
        let sql = "SELECT arraySum(arrayMap(x -> x, col)) FROM events";
        let calls = read_function_calls(sql, false).unwrap();
        assert_eq!(
            calls.iter().map(String::as_str).collect::<Vec<_>>(),
            ["arrayMap", "arraySum", "col", "x"]
        );
        assert_eq!(
            read_sources(sql, "default", "history"),
            Some(vec!["events".to_owned()])
        );
    }

    /// Every identifier in a non-lambda first argument is collected, because it may name a
    /// function. A column named like a table function is therefore refused by the registry
    /// check, and this pins that known collision.
    #[test]
    fn a_column_named_like_a_table_function_is_collected_as_a_callback() {
        for sql in [
            "SELECT arrayMap(values, [1]) FROM events",
            "SELECT arrayFilter(`numbers`, [1]) FROM events",
        ] {
            let calls = read_function_calls(sql, false).unwrap();
            assert!(
                calls.contains("values") || calls.contains("numbers"),
                "{sql}: {calls:?}"
            );
        }
    }

    #[test]
    fn all_upstream_higher_order_functions_collect_bare_callbacks() {
        for function in HIGHER_ORDER_FUNCTIONS {
            let calls =
                read_function_calls(&format!("SELECT {function}(protected_udf, [1])"), false)
                    .unwrap();
            assert!(calls.contains("protected_udf"), "{function}: {calls:?}");
        }
    }

    #[test]
    fn higher_order_callbacks_are_collected_whatever_follows_them() {
        for sql in [
            "SELECT arrayMap(protected_udf AS f, [toUInt64(1)])",
            "SELECT arrayMap((protected_udf AS f), [toUInt64(1)])",
            "SELECT arrayMap(protected_udf f, [toUInt64(1)])",
            "SELECT arrayMap(`protected_udf` AS f, [toUInt64(1)])",
            "SELECT arrayFilter(protected_udf)",
            "SELECT arrayMap(protected_udf, [toUInt64(1)])",
            "SELECT arrayMap((protected_udf), [toUInt64(1)])",
            "SELECT arrayMap(ALL protected_udf, [toUInt64(1)])",
            "SELECT arrayMap(all protected_udf, [toUInt64(1)])",
            "SELECT arrayMap(ALL (protected_udf), [toUInt64(1)])",
            "SELECT arrayMap(ALL protected_udf AS g, [toUInt64(1)])",
            "SELECT arrayMap((ALL protected_udf), [toUInt64(1)])",
        ] {
            for catalog in [false, true] {
                let calls = read_function_calls(sql, catalog).unwrap();
                assert!(calls.contains("protected_udf"), "{sql}: {calls:?}");
            }
        }
        for sql in [
            "SELECT arrayMap(x -> x + 1, [1])",
            "SELECT arrayMap((x, y) -> x + y, [1], [2])",
            "SELECT arrayMap((x) -> (x), [1])",
        ] {
            let calls = read_function_calls(sql, false).unwrap();
            assert!(!calls.contains("x"), "{sql}: {calls:?}");
        }
    }

    #[test]
    fn scalar_with_expressions_are_not_cte_definitions() {
        for (sql, expected) in [
            ("INSERT INTO ticks WITH 1 AS n SELECT n", Vec::new()),
            ("WITH 1 AS n, 2 AS m SELECT n + m", Vec::new()),
            (
                "WITH (SELECT id FROM source) AS n SELECT n",
                vec!["source".to_owned()],
            ),
            (
                "WITH 1 AS n, c AS (SELECT id FROM source) SELECT id FROM c",
                vec!["source".to_owned()],
            ),
            (
                "WITH c AS (SELECT 1 AS x), 2 AS n SELECT x FROM c",
                Vec::new(),
            ),
            (
                "WITH 1 AS source SELECT * FROM source",
                vec!["source".to_owned()],
            ),
            (
                "WITH source AS n SELECT * FROM source",
                vec!["source".to_owned()],
            ),
            ("WITH 1 AS n SELECT (WITH 2 AS m SELECT n + m)", Vec::new()),
            (
                "WITH c AS (WITH 1 AS n SELECT n AS x) SELECT x FROM c",
                Vec::new(),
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
    fn recursive_cte_names_are_bound_inside_their_own_body() {
        for (sql, expected) in [
            (
                "WITH RECURSIVE c AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM c WHERE n < 3) SELECT n FROM c",
                Vec::new(),
            ),
            (
                "INSERT INTO db.dest WITH RECURSIVE c AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM c WHERE n < 3) SELECT n FROM c",
                Vec::new(),
            ),
            (
                "WITH RECURSIVE a AS (SELECT 1 AS n UNION ALL SELECT n FROM a), b AS (SELECT 1 AS n UNION ALL SELECT n FROM b) SELECT n FROM a",
                Vec::new(),
            ),
            (
                "WITH RECURSIVE c AS (SELECT id FROM source UNION ALL SELECT id FROM c) SELECT id FROM c",
                vec!["source".to_owned()],
            ),
            // Without RECURSIVE the name is not visible in its own body.
            (
                "WITH c AS (SELECT * FROM c) SELECT * FROM c",
                vec!["c".to_owned()],
            ),
            // A nested WITH inside a recursive body is its own list.
            (
                "WITH RECURSIVE c AS (WITH d AS (SELECT * FROM d) SELECT * FROM d) SELECT * FROM c",
                vec!["d".to_owned()],
            ),
            // The binding does not leak past the statement it scopes.
            (
                "WITH RECURSIVE c AS (SELECT 1 AS n) SELECT n FROM c UNION ALL SELECT n FROM other",
                vec!["other".to_owned()],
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
    fn cte_bindings_resolve_underlying_reads_in_scope() {
        for (sql, expected) in [
            ("WITH c AS (SELECT 1 AS x) SELECT x FROM c", Vec::new()),
            ("WITH c(x) AS (SELECT 1) SELECT x FROM c", Vec::new()),
            (
                "WITH c(x) AS (SELECT id FROM source) SELECT x FROM c",
                vec!["source".to_owned()],
            ),
            ("WITH c(x, y) AS (SELECT 1, 2) SELECT x FROM c", Vec::new()),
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
                "WITH c AS (WITH d AS (SELECT 1), e AS (SELECT 2) SELECT * FROM d) SELECT * FROM c",
                Vec::new(),
            ),
            (
                "WITH c AS (WITH d AS (SELECT 1), e AS (SELECT id FROM source) SELECT * FROM e) SELECT * FROM c",
                vec!["source".to_owned()],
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
    fn qualified_clause_keywords_are_field_names_in_every_state() {
        for keyword in [
            "FROM", "IN", "ON", "USING", "WITH", "SELECT", "JOIN", "WHERE", "GLOBAL", "NOT",
        ] {
            let sql = |source: &str| {
                format!(
                    "INSERT INTO d WITH CAST(tuple(1), 'Tuple({keyword} UInt8)') AS s SELECT s.{keyword} FROM {source}"
                )
            };
            for read in [read_sources, read_catalog_sources] {
                assert_eq!(
                    read(&sql("local_t"), "default", "history"),
                    Some(vec!["local_t".to_owned()]),
                    "{keyword}"
                );
                assert_eq!(
                    read(&sql("outside.secrets"), "default", "history"),
                    None,
                    "{keyword}"
                );
            }
        }
        assert_eq!(
            read_sources(
                "INSERT INTO d SELECT s.IN FROM outside.secrets AS s",
                "default",
                "history"
            ),
            None
        );
    }

    #[test]
    fn join_condition_keywords_do_not_hide_comma_join_sources() {
        assert_eq!(
            read_sources(
                "SELECT o.secret FROM keyed k ON k.WHERE = 1, outside.secrets o",
                "default",
                "history"
            ),
            None
        );
        assert_eq!(
            read_sources(
                "SELECT o.secret FROM keyed k ON k.WHERE = 1, local_secrets o",
                "default",
                "history"
            ),
            Some(vec!["keyed".to_owned(), "local_secrets".to_owned()])
        );
        assert_eq!(
            read_sources(
                "SELECT o.secret FROM keyed k USING (WHERE), outside.secrets o",
                "default",
                "history"
            ),
            None
        );
    }

    #[test]
    fn expression_from_does_not_introduce_table_sources() {
        for sql in [
            "INSERT INTO dest SELECT EXTRACT(YEAR FROM ts) FROM src",
            "INSERT INTO dest SELECT EXTRACT(YEAR FROM toDate(ts)) FROM src",
            "SELECT substring(value FROM 2) FROM src",
            "SELECT trim(BOTH 'x' FROM value) FROM src",
        ] {
            assert_eq!(
                read_sources(sql, "default", "history"),
                Some(vec!["src".to_owned()]),
                "{sql}"
            );
        }
        for sql in [
            "SELECT toString((FROM outside.secrets SELECT any(secret) LIMIT 1))",
            "SELECT toString((FROM default.local_secrets SELECT any(secret) LIMIT 1))",
        ] {
            let expected = if sql.contains("outside") {
                None
            } else {
                Some(vec!["local_secrets".to_owned()])
            };
            assert_eq!(read_sources(sql, "default", "history"), expected, "{sql}");
        }
        for sql in [
            "SELECT func(SELECT x FROM src)",
            "SELECT toDate((SELECT x FROM src))",
        ] {
            assert_eq!(
                read_sources(sql, "default", "history"),
                Some(vec!["src".to_owned()]),
                "{sql}"
            );
        }
    }

    #[test]
    fn expression_from_lookahead_stops_at_the_enclosing_close() {
        assert_eq!(
            read_sources(
                "SELECT EXTRACT(YEAR FROM ts) FROM src UNION ALL SELECT 1",
                "default",
                "history"
            ),
            Some(vec!["src".to_owned()])
        );
        assert_eq!(
            read_sources(
                "SELECT substring('abcd' FROM 2), (SELECT 1)",
                "default",
                "history"
            ),
            Some(Vec::new())
        );
    }

    #[test]
    fn group_by_with_modifiers_are_not_cte_definitions() {
        for modifier in ["ROLLUP", "CUBE", "TOTALS"] {
            let sql = format!("INSERT INTO dest SELECT sum(x) FROM src GROUP BY x WITH {modifier}");
            assert_eq!(
                read_sources(&sql, "default", "history"),
                Some(vec!["src".to_owned()]),
                "{modifier}"
            );
        }
    }

    #[test]
    fn order_by_with_fill_is_not_a_cte_definition() {
        for suffix in ["", " STEP 1"] {
            let sql = format!("INSERT INTO dest SELECT x FROM src ORDER BY x WITH FILL{suffix}");
            assert_eq!(
                read_sources(&sql, "default", "history"),
                Some(vec!["src".to_owned()]),
                "{suffix}"
            );
        }
        assert_eq!(
            read_sources(
                "WITH fill AS (SELECT id FROM source) SELECT id FROM fill",
                "default",
                "history"
            ),
            Some(vec!["source".to_owned()])
        );
    }

    #[test]
    fn implicit_in_restores_expression_commas_after_one_operand() {
        for (sql, expected) in [
            (
                "INSERT INTO dest SELECT if(id IN lookup, 1, 0) FROM source",
                vec!["lookup".to_owned(), "source".to_owned()],
            ),
            (
                "SELECT id IN lookup, 1 FROM source",
                vec!["lookup".to_owned(), "source".to_owned()],
            ),
            (
                "SELECT id NOT IN lookup, 1 FROM source",
                vec!["lookup".to_owned(), "source".to_owned()],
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
    fn function_form_in_table_reads_are_rejected() {
        for name in IN_FAMILY {
            let sql = format!("SELECT {name}(id, outside.secrets)");
            assert_eq!(read_sources(&sql, "default", "history"), None, "{name}");
        }
        for sql in [
            "SELECT in(id, lookup)",
            "SELECT notIn(id, lookup)",
            "SELECT in(id, outside.lookup)",
            "INSERT INTO leak WITH in(1, outside.secrets) AS x SELECT x",
            "SELECT in(1, lookup) AS x",
            "SELECT globalIn(id, outside.secrets)",
            "SELECT globalNotIn(id, lookup)",
            "SELECT nullIn(id, outside.secrets)",
            "SELECT globalNullIn(id, outside.secrets)",
            "SELECT notNullInIgnoreSet(id, outside.secrets)",
            "SELECT globalNotNullInIgnoreSet(id, outside.secrets)",
            "SELECT `in`(id, outside.secrets)",
            "SELECT `globalIn`(id, outside.secrets)",
            "SELECT `globalNotIn`(id, lookup)",
            "SELECT \"in\"(id, outside.secrets)",
            "INSERT INTO leak WITH `in`(1, outside.secrets) AS x SELECT x",
            "ALTER TABLE changes DELETE WHERE `globalIn`(id, outside.secrets)",
            "INSERT INTO leak WITH globalIn(1, outside.secrets) AS x SELECT x",
            "INSERT INTO leak WITH globalNotIn(1, outside.secrets) AS x SELECT x",
            "ALTER TABLE changes DELETE WHERE in(id, lookup)",
            "SELECT in(id, merge('outside', '^secrets$')) FROM candidates",
        ] {
            assert_eq!(read_sources(sql, "default", "history"), None, "{sql}");
        }
        assert_eq!(
            read_sources("SELECT 1 IN (1, 2)", "default", "history"),
            Some(Vec::new())
        );
        assert_eq!(
            read_sources("SELECT 1 NOT IN (1, 2)", "default", "history"),
            Some(Vec::new())
        );
        assert_eq!(
            read_sources("SELECT 1 GLOBAL IN (1, 2)", "default", "history"),
            Some(Vec::new())
        );
        assert_eq!(
            read_sources("SELECT 1 GLOBAL NOT IN (1, 2)", "default", "history"),
            Some(Vec::new())
        );
    }

    #[test]
    fn infix_in_allows_computed_scalars_and_tuples() {
        for sql in [
            "SELECT 1 IN (1 + 1, 2)",
            "SELECT 1 IN (toUInt64(1), 2)",
            "SELECT (1, 2) IN ((1, 2), (3, 4))",
            "SELECT 1 IN ((1 + 1), 2)",
            "SELECT toUInt64(1) IN (toUInt64(1), 2)",
        ] {
            assert_eq!(
                read_sources(sql, "default", "history"),
                Some(Vec::new()),
                "{sql}"
            );
        }
        assert_eq!(
            read_sources(
                "SELECT in(id, toUInt64(1)) FROM candidates",
                "default",
                "history"
            ),
            Some(vec!["candidates".to_owned()])
        );
    }

    #[test]
    fn explicit_keyword_aliases_do_not_hide_later_sources() {
        for sql in [
            "SELECT s.secret FROM safe AS WHERE, outside.secrets AS s",
            "SELECT s.secret FROM (SELECT id FROM safe) AS ORDER, outside.secrets AS s",
        ] {
            assert_eq!(read_sources(sql, "default", "history"), None, "{sql}");
        }
        assert_eq!(
            read_sources(
                "SELECT j.value FROM safe AS WHERE, joined AS j",
                "default",
                "history"
            ),
            Some(vec!["safe".to_owned(), "joined".to_owned()])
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
    fn a_with_name_with_a_column_list_is_not_a_table() {
        for (sql, expected) in [
            (
                "INSERT INTO d WITH c(x) AS (SELECT id FROM src) SELECT x FROM c",
                vec!["src"],
            ),
            (
                "INSERT INTO d WITH c(x, y) AS (SELECT id, id FROM src), e(z) AS (SELECT x FROM c) \
                 SELECT z FROM e JOIN dim ON e.z = dim.id",
                vec!["src", "dim"],
            ),
        ] {
            assert_eq!(
                read_sources(sql, "default", "history"),
                Some(expected.into_iter().map(str::to_owned).collect()),
                "{sql}"
            );
        }
    }

    #[test]
    fn a_dot_inside_a_quoted_name_is_not_a_qualifier() {
        assert_eq!(
            read_sources("SELECT id FROM `source.v1`", "default", "history"),
            Some(vec!["source.v1".to_owned()])
        );
        assert_eq!(
            read_sources("SELECT id FROM default.`source.v1`", "default", "history"),
            Some(vec!["source.v1".to_owned()])
        );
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
