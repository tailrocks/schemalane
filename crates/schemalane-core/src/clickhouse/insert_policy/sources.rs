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
            if is_keyword(sql, token, "RECURSIVE")
                && lexer.clone().next_token().ok()?.is_some_and(|next| {
                    matches!(next.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
                        && !is_keyword(sql, &next, "AS")
                })
            {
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
            _ if function_form_in(sql, &token, &lexer, catalog, before)? => {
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

/// Every name a statement can invoke, over the statement as written. The name a statement
/// declares, a table, view, dictionary, index, projection or engine, is not a call even when
/// a parenthesis follows it. A declaration stands in one place of a statement kind: after
/// `CREATE TABLE`, `INSERT INTO` or `ALTER TABLE ... ADD INDEX`, and `ENGINE` once in a
/// `CREATE TABLE`. The same words are ordinary names elsewhere, where a user function or a
/// column may carry them (`SELECT projection(1)`, `WHERE engine = udf(1)`), so there their
/// calls are collected.
pub(in crate::clickhouse) fn read_function_calls(
    sql: &str,
    catalog: bool,
) -> Option<BTreeSet<String>> {
    let mut lexer = Scanner::new(sql);
    let mut names = BTreeSet::new();
    let mut statement: Option<Statement> = None;
    while let Some(token) = lexer.next_token().ok()? {
        if token.kind == TokenKind::Separator {
            statement = None;
            continue;
        }
        let statement = statement.get_or_insert_with(|| Statement::read(sql, &token, &lexer));
        let preceding = std::mem::take(&mut statement.preceding);
        let was_after_dot = preceding == Preceding::Dot;
        let was_wildcard_ready = preceding != Preceding::Other;
        if is_symbol(sql, &token, "(") {
            statement.open_paren();
            continue;
        }
        if is_symbol(sql, &token, ")") {
            statement.close_paren();
            continue;
        }
        if is_symbol(sql, &token, "[") {
            statement.open_bracket();
            continue;
        }
        if is_symbol(sql, &token, "]") {
            statement.close_bracket();
            continue;
        }
        if is_symbol(sql, &token, ",") {
            statement.comma();
            continue;
        }
        if is_symbol(sql, &token, ".") {
            statement.dot();
            continue;
        }
        if is_symbol(sql, &token, "*") {
            statement.asterisk(was_wildcard_ready);
            continue;
        }
        if !matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
            statement.non_word(token.kind);
            continue;
        }
        if statement.declared.contains(&token.range.start) {
            statement.start_action();
            statement.clear_select_head_at_depth();
            statement.end_transformer_at_depth();
            continue;
        }
        statement.declare_after(sql, &token, &lexer);
        statement.update_select_head(sql, &token, was_after_dot, &lexer);
        if statement.consume_transformer(
            sql,
            &token,
            was_after_dot,
            &mut lexer,
            catalog,
            &mut names,
        )? {
            continue;
        }
        let mut lookahead = lexer.clone();
        let Some(next) = lookahead.next_token().ok()? else {
            continue;
        };
        if !is_symbol(sql, &next, "(") {
            continue;
        }
        if is_keyword(sql, &token, "COLUMNS") && !statement.has_transformer_at_depth() {
            statement
                .transformers
                .push(Transformer::InParens(statement.depth));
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

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Kind {
    #[default]
    Other,
    CreateTable,
    AlterTable,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SelectHead {
    WildcardPrefix(usize),
    Distinct(usize),
    DistinctOn(usize),
    DistinctOnParens(usize),
    AfterDistinctOn(usize),
    TopCount(usize),
    TopParens(usize),
    TopAfterCount(usize),
    TopWithTies(usize),
}

impl SelectHead {
    fn depth(self) -> usize {
        match self {
            Self::WildcardPrefix(depth)
            | Self::Distinct(depth)
            | Self::DistinctOn(depth)
            | Self::DistinctOnParens(depth)
            | Self::AfterDistinctOn(depth)
            | Self::TopCount(depth)
            | Self::TopParens(depth)
            | Self::TopAfterCount(depth)
            | Self::TopWithTies(depth) => depth,
        }
    }
}

fn starts_top_count(sql: &str, lexer: &Scanner<'_>) -> bool {
    let mut lookahead = lexer.clone();
    let Ok(Some(next)) = lookahead.next_token() else {
        return false;
    };
    next.kind == TokenKind::Number || is_symbol(sql, &next, "(")
}

fn next_is_keyword(sql: &str, lexer: &Scanner<'_>, keyword: &str) -> bool {
    let mut lookahead = lexer.clone();
    let Ok(Some(next)) = lookahead.next_token() else {
        return false;
    };
    next.kind == TokenKind::Word && is_keyword(sql, &next, keyword)
}

fn next_is_symbol(sql: &str, lexer: &Scanner<'_>, symbol: &str) -> bool {
    let mut lookahead = lexer.clone();
    let Ok(Some(next)) = lookahead.next_token() else {
        return false;
    };
    is_symbol(sql, &next, symbol)
}

fn ends_lambda_clause(sql: &str, token: &Token, lexer: &Scanner<'_>) -> bool {
    if is_keyword(sql, token, "FORMAT") && next_is_symbol(sql, lexer, "(") {
        return false;
    }
    [
        "FROM",
        "PREWHERE",
        "WHERE",
        "GROUP",
        "HAVING",
        "WINDOW",
        "QUALIFY",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "SETTINGS",
        "FORMAT",
        "UNION",
        "INTERSECT",
        "INTO",
    ]
    .iter()
    .any(|keyword| is_keyword(sql, token, keyword))
}

fn advance_distinct_from(
    sql: &str,
    token: &Token,
    was_after_dot: bool,
    current: DistinctFrom,
) -> DistinctFrom {
    if was_after_dot {
        return DistinctFrom::None;
    }
    if is_keyword(sql, token, "IS") {
        DistinctFrom::Is
    } else if current == DistinctFrom::Is && is_keyword(sql, token, "NOT") {
        DistinctFrom::IsNot
    } else if matches!(current, DistinctFrom::Is | DistinctFrom::IsNot)
        && is_keyword(sql, token, "DISTINCT")
    {
        DistinctFrom::Ready
    } else {
        DistinctFrom::None
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DistinctFrom {
    None,
    Is,
    IsNot,
    Ready,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Transformer {
    Ready(usize),
    InParens(usize),
    LambdaBody(usize, DistinctFrom),
    ExceptOperand(usize),
    ReplaceOperand(usize),
}

impl Transformer {
    fn depth(self) -> usize {
        match self {
            Self::Ready(depth)
            | Self::InParens(depth)
            | Self::LambdaBody(depth, _)
            | Self::ExceptOperand(depth)
            | Self::ReplaceOperand(depth) => depth,
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Preceding {
    #[default]
    Other,
    WildcardReady,
    Dot,
}

/// What `read_function_calls` knows about the statement it is in: its kind, the byte offsets
/// of the names it declares, and where it is in the statement.
#[derive(Default)]
struct Statement {
    kind: Kind,
    declared: HashSet<usize>,
    depth: usize,
    in_query: bool,
    engine_seen: bool,
    action: Action,
    preceding: Preceding,
    select_heads: Vec<SelectHead>,
    transformers: Vec<Transformer>,
}

impl Statement {
    fn has_transformer_at_depth(&self) -> bool {
        self.transformers
            .last()
            .is_some_and(|transformer| transformer.depth() == self.depth)
    }

    fn replace_top_select_head(&mut self, head: SelectHead) {
        if let Some(top) = self.select_heads.last_mut() {
            *top = head;
        }
    }

    fn replace_top_transformer(&mut self, transformer: Transformer) {
        if let Some(top) = self.transformers.last_mut() {
            *top = transformer;
        }
    }

    fn clear_select_head_at_depth(&mut self) {
        if self
            .select_heads
            .last()
            .is_some_and(|head| head.depth() == self.depth)
        {
            self.select_heads.pop();
        }
    }

    fn reset_lambda_distinct_from(&mut self) {
        if let Some(Transformer::LambdaBody(d, df)) = self.transformers.last_mut()
            && *d == self.depth
        {
            *df = DistinctFrom::None;
        }
    }

    fn end_transformer_at_depth(&mut self) {
        if self.transformers.last().is_some_and(|transformer| {
            transformer.depth() == self.depth && !matches!(transformer, Transformer::InParens(_))
        }) {
            self.transformers.pop();
        }
    }

    fn clear_transformer_at_depth(&mut self) {
        if self.transformers.last().is_some_and(|transformer| {
            transformer.depth() == self.depth
                && !matches!(
                    transformer,
                    Transformer::InParens(_) | Transformer::LambdaBody(..)
                )
        }) {
            self.transformers.pop();
        }
    }

    fn open_paren(&mut self) {
        match self.select_heads.last_mut() {
            Some(head @ SelectHead::DistinctOn(_)) if head.depth() == self.depth => {
                *head = SelectHead::DistinctOnParens(self.depth);
            }
            Some(head @ SelectHead::TopCount(_)) if head.depth() == self.depth => {
                *head = SelectHead::TopParens(self.depth);
            }
            _ => self.clear_select_head_at_depth(),
        }
        match self.transformers.last_mut() {
            Some(top @ (Transformer::ExceptOperand(_) | Transformer::ReplaceOperand(_)))
                if top.depth() == self.depth =>
            {
                *top = Transformer::InParens(self.depth);
            }
            Some(Transformer::LambdaBody(d, df)) if *d == self.depth => {
                *df = DistinctFrom::None;
            }
            Some(top @ Transformer::Ready(_)) if top.depth() == self.depth => {
                self.transformers.pop();
            }
            _ => {}
        }
        self.depth += 1;
        self.preceding = Preceding::WildcardReady;
    }

    fn close_paren(&mut self) {
        self.depth = self.depth.saturating_sub(1);
        while self
            .select_heads
            .last()
            .is_some_and(|head| head.depth() > self.depth)
        {
            self.select_heads.pop();
        }
        match self.select_heads.last_mut() {
            Some(head @ SelectHead::DistinctOnParens(_)) if head.depth() == self.depth => {
                *head = SelectHead::AfterDistinctOn(self.depth);
                self.preceding = Preceding::WildcardReady;
            }
            Some(head @ SelectHead::TopParens(_)) if head.depth() == self.depth => {
                *head = SelectHead::TopAfterCount(self.depth);
                self.preceding = Preceding::WildcardReady;
            }
            Some(head) if head.depth() == self.depth => {
                self.select_heads.pop();
            }
            _ => {}
        }
        while self
            .transformers
            .last()
            .is_some_and(|transformer| transformer.depth() > self.depth)
        {
            self.transformers.pop();
        }
        match self.transformers.last_mut() {
            Some(top @ Transformer::InParens(_)) if top.depth() == self.depth => {
                *top = Transformer::Ready(self.depth);
            }
            Some(Transformer::LambdaBody(d, df)) if *d == self.depth => {
                *df = DistinctFrom::None;
            }
            Some(top) if top.depth() == self.depth => {
                self.transformers.pop();
            }
            _ => {}
        }
    }

    fn open_bracket(&mut self) {
        self.clear_select_head_at_depth();
        self.reset_lambda_distinct_from();
        self.clear_transformer_at_depth();
        self.depth += 1;
        self.preceding = Preceding::WildcardReady;
    }

    fn close_bracket(&mut self) {
        self.depth = self.depth.saturating_sub(1);
        while self.select_heads.last().is_some_and(|head| match head {
            SelectHead::DistinctOnParens(d) | SelectHead::TopParens(d) => *d > self.depth,
            _ => head.depth() >= self.depth,
        }) {
            self.select_heads.pop();
        }
        while self
            .transformers
            .last()
            .is_some_and(|transformer| match transformer {
                Transformer::InParens(d) | Transformer::LambdaBody(d, _) => *d > self.depth,
                _ => transformer.depth() >= self.depth,
            })
        {
            self.transformers.pop();
        }
        self.reset_lambda_distinct_from();
    }

    fn comma(&mut self) {
        if self.depth == 0 {
            self.start_action();
        }
        self.clear_select_head_at_depth();
        self.end_transformer_at_depth();
        self.preceding = Preceding::WildcardReady;
    }

    fn dot(&mut self) {
        self.preceding = Preceding::Dot;
        self.clear_select_head_at_depth();
        self.reset_lambda_distinct_from();
    }

    fn asterisk(&mut self, was_wildcard_ready: bool) {
        self.clear_select_head_at_depth();
        if was_wildcard_ready {
            while self
                .transformers
                .last()
                .is_some_and(|transformer| transformer.depth() >= self.depth)
            {
                self.transformers.pop();
            }
            self.transformers.push(Transformer::Ready(self.depth));
        } else {
            self.reset_lambda_distinct_from();
            self.clear_transformer_at_depth();
        }
    }

    fn non_word(&mut self, kind: TokenKind) {
        if kind == TokenKind::Number
            && self.select_heads.last() == Some(&SelectHead::TopCount(self.depth))
        {
            self.replace_top_select_head(SelectHead::TopAfterCount(self.depth));
            self.preceding = Preceding::WildcardReady;
        } else {
            self.clear_select_head_at_depth();
        }
        if kind == TokenKind::StringLiteral
            && self.transformers.last() == Some(&Transformer::ExceptOperand(self.depth))
        {
            self.replace_top_transformer(Transformer::Ready(self.depth));
        } else {
            self.reset_lambda_distinct_from();
            self.clear_transformer_at_depth();
        }
    }

    fn update_select_head(
        &mut self,
        sql: &str,
        token: &Token,
        was_after_dot: bool,
        lexer: &Scanner<'_>,
    ) {
        if !was_after_dot && is_keyword(sql, token, "SELECT") {
            while self
                .select_heads
                .last()
                .is_some_and(|head| head.depth() >= self.depth)
            {
                self.select_heads.pop();
            }
            self.select_heads
                .push(SelectHead::WildcardPrefix(self.depth));
            self.preceding = Preceding::WildcardReady;
            return;
        }
        let Some(head) = self
            .select_heads
            .last()
            .copied()
            .filter(|head| head.depth() == self.depth)
        else {
            return;
        };
        match head {
            SelectHead::WildcardPrefix(d) => {
                if !was_after_dot && is_keyword(sql, token, "ALL") {
                    self.preceding = Preceding::WildcardReady;
                } else if !was_after_dot && is_keyword(sql, token, "DISTINCT") {
                    self.replace_top_select_head(SelectHead::Distinct(d));
                    self.preceding = Preceding::WildcardReady;
                } else if !was_after_dot
                    && is_keyword(sql, token, "TOP")
                    && starts_top_count(sql, lexer)
                {
                    self.replace_top_select_head(SelectHead::TopCount(d));
                } else {
                    self.select_heads.pop();
                }
            }
            SelectHead::Distinct(d) => {
                if !was_after_dot && is_keyword(sql, token, "ON") {
                    self.replace_top_select_head(SelectHead::DistinctOn(d));
                } else if !was_after_dot
                    && is_keyword(sql, token, "TOP")
                    && starts_top_count(sql, lexer)
                {
                    self.replace_top_select_head(SelectHead::TopCount(d));
                } else {
                    self.select_heads.pop();
                }
            }
            SelectHead::AfterDistinctOn(d) => {
                if !was_after_dot && is_keyword(sql, token, "TOP") && starts_top_count(sql, lexer) {
                    self.replace_top_select_head(SelectHead::TopCount(d));
                } else {
                    self.select_heads.pop();
                }
            }
            SelectHead::TopAfterCount(d) => {
                if !was_after_dot
                    && is_keyword(sql, token, "WITH")
                    && next_is_keyword(sql, lexer, "TIES")
                {
                    self.replace_top_select_head(SelectHead::TopWithTies(d));
                } else {
                    self.select_heads.pop();
                }
            }
            SelectHead::TopWithTies(_) => {
                self.select_heads.pop();
                if !was_after_dot && is_keyword(sql, token, "TIES") {
                    self.preceding = Preceding::WildcardReady;
                }
            }
            SelectHead::DistinctOn(_)
            | SelectHead::DistinctOnParens(_)
            | SelectHead::TopCount(_)
            | SelectHead::TopParens(_) => {
                self.select_heads.pop();
            }
        }
    }

    fn try_consume_transformer_keyword(
        &mut self,
        sql: &str,
        token: &Token,
        was_after_dot: bool,
        lexer: &mut Scanner<'_>,
        catalog: bool,
        names: &mut BTreeSet<String>,
    ) -> Option<bool> {
        if was_after_dot {
            return Some(false);
        }
        if is_keyword(sql, token, "EXCEPT") {
            self.replace_top_transformer(Transformer::ExceptOperand(self.depth));
            return Some(true);
        }
        if is_keyword(sql, token, "REPLACE") {
            self.replace_top_transformer(Transformer::ReplaceOperand(self.depth));
            return Some(true);
        }
        if !is_keyword(sql, token, "APPLY") {
            return Some(false);
        }
        let mut lookahead = lexer.clone();
        let next = lookahead.next_token().ok()??;
        if is_symbol(sql, &next, "(") {
            let mut inner = lookahead.clone();
            let arg = inner.next_token().ok()??;
            let after_arg = inner.next_token().ok()?;
            let arrow = inner.clone().next_token().ok().flatten();
            if matches!(arg.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
                && after_arg
                    .as_ref()
                    .is_some_and(|after| is_symbol(sql, after, ")"))
            {
                if arrow.as_ref().is_some_and(|tok| is_symbol(sql, tok, "->")) {
                    inner.next_token().ok()??;
                    *lexer = inner;
                    self.replace_top_transformer(Transformer::LambdaBody(
                        self.depth,
                        DistinctFrom::None,
                    ));
                } else {
                    let name = if catalog {
                        catalog_identifier(sql, &arg).ok()?
                    } else {
                        identifier(sql, &arg).ok()?
                    };
                    collect_call(names, name.into_owned())?;
                    *lexer = inner;
                    self.replace_top_transformer(Transformer::Ready(self.depth));
                }
            } else {
                self.replace_top_transformer(Transformer::InParens(self.depth));
            }
            return Some(true);
        }
        if matches!(next.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
            let mut after_arrow = lookahead.clone();
            let is_lambda = after_arrow
                .next_token()
                .ok()?
                .is_some_and(|after| is_symbol(sql, &after, "->"));
            if is_lambda {
                *lexer = after_arrow;
                self.replace_top_transformer(Transformer::LambdaBody(
                    self.depth,
                    DistinctFrom::None,
                ));
            } else {
                let name = if catalog {
                    catalog_identifier(sql, &next).ok()?
                } else {
                    identifier(sql, &next).ok()?
                };
                collect_call(names, name.into_owned())?;
                *lexer = lookahead;
                self.replace_top_transformer(Transformer::Ready(self.depth));
            }
            return Some(true);
        }
        None
    }

    fn consume_transformer(
        &mut self,
        sql: &str,
        token: &Token,
        was_after_dot: bool,
        lexer: &mut Scanner<'_>,
        catalog: bool,
        names: &mut BTreeSet<String>,
    ) -> Option<bool> {
        let Some(top) = self
            .transformers
            .last()
            .copied()
            .filter(|transformer| transformer.depth() == self.depth)
        else {
            return Some(false);
        };
        match top {
            Transformer::ExceptOperand(d) => {
                if !was_after_dot && is_keyword(sql, token, "STRICT") {
                    return Some(true);
                }
                self.replace_top_transformer(Transformer::Ready(d));
                Some(true)
            }
            Transformer::ReplaceOperand(_) => {
                if !was_after_dot && is_keyword(sql, token, "STRICT") {
                    return Some(true);
                }
                self.transformers.pop();
                Some(false)
            }
            Transformer::Ready(_) => {
                if self.try_consume_transformer_keyword(
                    sql,
                    token,
                    was_after_dot,
                    lexer,
                    catalog,
                    names,
                )? {
                    return Some(true);
                }
                self.transformers.pop();
                Some(false)
            }
            Transformer::LambdaBody(d, distinct_from) => {
                if self.try_consume_transformer_keyword(
                    sql,
                    token,
                    was_after_dot,
                    lexer,
                    catalog,
                    names,
                )? {
                    return Some(true);
                }
                if !was_after_dot
                    && distinct_from == DistinctFrom::Ready
                    && is_keyword(sql, token, "FROM")
                {
                    self.replace_top_transformer(Transformer::LambdaBody(d, DistinctFrom::None));
                    return Some(false);
                }
                if !was_after_dot && ends_lambda_clause(sql, token, lexer) {
                    self.transformers.pop();
                    return Some(false);
                }
                let next_distinct_from =
                    advance_distinct_from(sql, token, was_after_dot, distinct_from);
                self.replace_top_transformer(Transformer::LambdaBody(d, next_distinct_from));
                Some(false)
            }
            Transformer::InParens(_) => Some(false),
        }
    }
}

/// Where the word being read stands in an `ALTER TABLE` action.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Action {
    #[default]
    Inside,
    /// An action starts at this word.
    Start,
    /// The previous word was `ADD`, `DROP`, `CLEAR` or `MATERIALIZE` at the start of an action.
    AfterVerb,
}

impl Statement {
    /// The statement `first` starts: the object it creates, the table it inserts into, or the
    /// table it alters is declared by the words that follow the opening ones.
    fn read(sql: &str, first: &Token, lexer: &Scanner<'_>) -> Self {
        Self::read_head(sql, first, lexer).unwrap_or_default()
    }

    fn read_head(sql: &str, first: &Token, lexer: &Scanner<'_>) -> Option<Self> {
        let mut lookahead = lexer.clone();
        let mut statement = Self::default();
        let mut token = lookahead.next_token().ok()??;
        let is = |token: &Token, keyword: &str| is_keyword(sql, token, keyword);
        if is(first, "CREATE") {
            while [
                "OR",
                "REPLACE",
                "TEMPORARY",
                "MATERIALIZED",
                "LIVE",
                "WINDOW",
            ]
            .iter()
            .any(|word| is(&token, word))
            {
                token = lookahead.next_token().ok()??;
            }
            if is(&token, "TABLE") {
                statement.kind = Kind::CreateTable;
            } else if !is(&token, "VIEW") && !is(&token, "DICTIONARY") {
                return None;
            }
            token = lookahead.next_token().ok()??;
        } else if is(first, "INSERT") {
            if !is(&token, "INTO") {
                return None;
            }
            token = lookahead.next_token().ok()??;
            if is(&token, "TABLE") {
                token = lookahead.next_token().ok()??;
            }
        } else if is(first, "ALTER") {
            if !is(&token, "TABLE") {
                return None;
            }
            statement.kind = Kind::AlterTable;
            token = lookahead.next_token().ok()??;
        } else {
            return None;
        }
        token = skip_guard(sql, &mut lookahead, token)?;
        statement.declare_name(sql, &mut lookahead, token);
        Some(statement)
    }

    /// Declare the name that starts at `token`, with its `db.` qualifiers. `FUNCTION` after
    /// `INSERT INTO` starts a table function call, which declares nothing.
    fn declare_name(&mut self, sql: &str, lexer: &mut Scanner<'_>, mut token: Token) {
        loop {
            if !matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
                || is_keyword(sql, &token, "FUNCTION")
            {
                return;
            }
            self.declared.insert(token.range.start);
            let mut after = lexer.clone();
            match after.next_token() {
                Ok(Some(dot)) if is_symbol(sql, &dot, ".") => {}
                _ => return,
            }
            let Ok(Some(next)) = after.next_token() else {
                return;
            };
            (*lexer, token) = (after, next);
        }
    }

    /// The next word starts an `ALTER TABLE` action.
    fn start_action(&mut self) {
        if self.kind == Kind::AlterTable {
            self.action = Action::Start;
        }
    }

    /// Update the state for the word `token`, and declare the names that its place in the
    /// statement makes declared: the index or projection after an action verb, and the engine
    /// of a `CREATE TABLE`.
    fn declare_after(&mut self, sql: &str, token: &Token, lexer: &Scanner<'_>) {
        let is = |keyword: &str| is_keyword(sql, token, keyword);
        let action = std::mem::take(&mut self.action);
        self.in_query |= is("SELECT");
        if self.depth != 0 {
            return;
        }
        if action == Action::Start
            && ["ADD", "DROP", "CLEAR", "MATERIALIZE"]
                .iter()
                .any(|word| is(word))
        {
            self.action = Action::AfterVerb;
        } else if action == Action::AfterVerb && (is("INDEX") || is("PROJECTION")) {
            let mut lookahead = lexer.clone();
            if let Ok(Some(next)) = lookahead.next_token()
                && let Some(name) = skip_guard(sql, &mut lookahead, next)
            {
                self.declare_name(sql, &mut lookahead, name);
            }
        } else if self.kind == Kind::CreateTable
            && !self.in_query
            && !self.engine_seen
            && is("ENGINE")
        {
            self.engine_seen = true;
            let mut lookahead = lexer.clone();
            if let Ok(Some(mut next)) = lookahead.next_token() {
                if is_symbol(sql, &next, "=")
                    && let Ok(Some(after)) = lookahead.next_token()
                {
                    next = after;
                }
                if matches!(next.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
                    self.declared.insert(next.range.start);
                }
            }
        }
    }
}

/// `token`, or the first token after an `IF [NOT] EXISTS` guard that starts at `token`.
fn skip_guard(sql: &str, lexer: &mut Scanner<'_>, token: Token) -> Option<Token> {
    if !is_keyword(sql, &token, "IF") {
        return Some(token);
    }
    let mut token = lexer.next_token().ok()??;
    if is_keyword(sql, &token, "NOT") {
        token = lexer.next_token().ok()??;
    }
    if !is_keyword(sql, &token, "EXISTS") {
        return None;
    }
    lexer.next_token().ok()?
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

/// The words after which an expression starts. A word that is not one of them, and ends an
/// expression, makes a following `IN` the infix operator.
const EXPRESSION_STARTERS: &[&str] = &[
    "SELECT",
    "DISTINCT",
    "ALL",
    "ANY",
    "SOME",
    "WHERE",
    "PREWHERE",
    "HAVING",
    "QUALIFY",
    "ON",
    "USING",
    "AND",
    "OR",
    "XOR",
    "NOT",
    "BY",
    "WHEN",
    "THEN",
    "ELSE",
    "CASE",
    "BETWEEN",
    "LIKE",
    "ILIKE",
    "REGEXP",
    "IN",
    "IS",
    "INTERVAL",
    "LIMIT",
    "OFFSET",
    "WITH",
    "SET",
    "AS",
    "DIV",
    "MOD",
    "FROM",
    "TO",
    "STEP",
    "EXISTS",
    "UPDATE",
    "DELETE",
    "JOIN",
    "OVER",
    "RANGE",
    "ROWS",
    "UNION",
    "EXCEPT",
    "INTERSECT",
    "TOP",
    "IF",
    "TTL",
    "MODIFY",
    "ADD",
    "RETURN",
    "FILL",
];

/// Whether the plain word `IN` after `before` is the infix operator of a value, as in
/// `x IN (a, b)`, and not the function `in(a, b)`. `GLOBAL IN` is always infix, and `NOT IN`
/// is when a value precedes the `NOT`.
fn is_infix_in(sql: &str, token: &Token, before: [&str; 2]) -> bool {
    if !is_keyword(sql, token, "IN") {
        return false;
    }
    let ends_value = |text: &str| match text.chars().next() {
        Some(c) if c.is_ascii_digit() || matches!(c, '\'' | '"' | '`') => true,
        Some(')' | ']') => true,
        Some(c) if c.is_alphabetic() || c == '_' => !EXPRESSION_STARTERS
            .iter()
            .any(|word| word.eq_ignore_ascii_case(text)),
        _ => false,
    };
    if before[1].eq_ignore_ascii_case("GLOBAL") {
        true
    } else if before[1].eq_ignore_ascii_case("NOT") {
        ends_value(before[0])
    } else {
        ends_value(before[1])
    }
}

fn function_form_in(
    sql: &str,
    token: &Token,
    lexer: &Scanner,
    catalog: bool,
    before: [&str; 2],
) -> Option<bool> {
    if !matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
        || is_infix_in(sql, token, before)
    {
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
            // `engine` is a column here, and no `CREATE TABLE` declares an engine.
            "ALTER TABLE t DELETE WHERE engine = protected_udf(1)",
            "ALTER TABLE t UPDATE engine = protected_udf(1) WHERE 1",
            "INSERT INTO d WITH engine = protected_udf(1) AS x SELECT x",
            "INSERT INTO d SELECT engine = protected_udf(1) FROM t",
            // The word before `index` or `projection` is a column or an alias.
            "SELECT add, index(1)",
            "SELECT drop, projection(1)",
            "SELECT clear, index(1)",
            "SELECT materialize, projection(1)",
            "ALTER TABLE t UPDATE add = 1 WHERE index(1)",
            "ALTER TABLE t UPDATE a = 1, drop = projection(1) WHERE 1",
            "ALTER TABLE t DELETE WHERE drop AND index(1)",
            "SELECT create, table(1)",
            "SELECT insert, into(1)",
            "SELECT 1 AS replace, view(SELECT 1)",
            "SELECT truncate, table(1)",
            "SELECT materialized, view(SELECT 1)",
            // An engine word after the engine clause, or in the query, is no declaration.
            "CREATE TABLE t (a UInt8) ENGINE = Null AS SELECT engine = protected_udf(1)",
            "CREATE TABLE t AS SELECT engine = protected_udf(1)",
            "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY a PARTITION BY engine = protected_udf(1)",
            "CREATE TABLE t (engine UInt8, b UInt8 TTL engine = protected_udf(1)) ENGINE = Null",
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
        for sql in [
            "INSERT INTO dest WITH 1 AS a, 2 AS b SELECT 1 IN (a, b)",
            "SELECT x IN (a, b) FROM t",
            "SELECT x NOT IN (a, b) FROM t",
            "SELECT x GLOBAL IN (a, b) FROM t",
            "SELECT x GLOBAL NOT IN (a, b) FROM t",
            "SELECT (x) IN (a, b) FROM t",
            "SELECT f(x) IN (a, b) FROM t",
            "SELECT 'a' IN (a, b) FROM t",
            "SELECT `x` IN (a, b) FROM t",
            "SELECT x FROM t WHERE y AND x IN (a, b)",
            "SELECT x FROM t WHERE x IN (a, b) AND y NOT IN (c, d)",
        ] {
            assert!(read_sources(sql, "default", "history").is_some(), "{sql}");
        }
        // After a word that starts an expression, `in` is the function.
        for sql in [
            "SELECT in(a, lookup)",
            "SELECT 1 AND in(a, lookup)",
            "SELECT NOT in(a, lookup)",
            "SELECT 1 OR NOT in(a, lookup)",
            "SELECT x FROM t WHERE in(a, lookup)",
            "SELECT x FROM t QUALIFY in(a, lookup)",
            "SELECT x, in(a, lookup) FROM t",
            "SELECT (in(a, lookup))",
            "SELECT x = in(a, lookup)",
            "SELECT CASE WHEN in(a, lookup) THEN 1 END",
        ] {
            assert_eq!(read_sources(sql, "default", "history"), None, "{sql}");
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

    #[test]
    fn apply_aliases_and_columns_are_distinguished_from_column_transformers() {
        for sql in [
            "INSERT INTO dest SELECT 1 AS apply",
            "SELECT 1 AS apply",
            "SELECT 1 AS APPLY",
            "SELECT 1 apply FROM t",
            "SELECT apply FROM t",
            "SELECT apply values FROM t",
            "SELECT 1 * apply",
            "SELECT 1 * apply FROM t",
            "SELECT 1 + (a) * apply FROM t",
            "CREATE TABLE t (apply UInt64) ENGINE = MergeTree ORDER BY apply",
            "SELECT * EXCEPT apply FROM t",
            "SELECT * REPLACE (1 AS apply) FROM t",
            "SELECT *, 1 AS apply FROM t",
            "SELECT t.apply FROM t",
            "SELECT top * apply FROM t",
            "SELECT * APPLY x -> x, 1 AS apply FROM t",
            "SELECT * APPLY x -> x FROM t WHERE apply = 1",
        ] {
            assert_eq!(
                read_function_calls(sql, false),
                Some(std::collections::BTreeSet::new()),
                "{sql}"
            );
        }

        let paren_mul = read_function_calls("SELECT (a) * apply FROM t", false).unwrap();
        assert!(!paren_mul.contains("FROM"), "{paren_mul:?}");
        assert!(!paren_mul.contains("apply"), "{paren_mul:?}");

        let call = read_function_calls("SELECT apply(col) FROM t", false).unwrap();
        assert!(call.contains("apply"), "{call:?}");
        assert!(!call.contains("col"), "{call:?}");

        let lambda =
            read_function_calls("SELECT * APPLY(url -> toString(url)) FROM t", false).unwrap();
        assert!(lambda.contains("toString"), "{lambda:?}");
        assert!(!lambda.contains("url"), "{lambda:?}");

        let chained_bare_lambda =
            read_function_calls("SELECT * APPLY x -> x APPLY toString FROM t", false).unwrap();
        assert!(
            chained_bare_lambda.contains("toString"),
            "{chained_bare_lambda:?}"
        );
        assert!(
            !chained_bare_lambda.contains("x"),
            "{chained_bare_lambda:?}"
        );

        for sql in [
            "SELECT * APPLY protected_udf FROM t",
            "SELECT * APPLY(protected_udf) FROM t",
            "SELECT t.* APPLY protected_udf FROM t",
            "SELECT db.t.* APPLY protected_udf FROM db.t",
            "SELECT COLUMNS('a') APPLY protected_udf FROM t",
            "SELECT COLUMNS('a') APPLY(protected_udf) FROM t",
            "SELECT t.COLUMNS('a') APPLY protected_udf FROM t",
            "SELECT * EXCEPT(a) APPLY protected_udf FROM t",
            "SELECT * EXCEPT a APPLY protected_udf FROM t",
            "SELECT * EXCEPT STRICT (a) APPLY protected_udf FROM t",
            "SELECT * EXCEPT 'a' APPLY protected_udf FROM t",
            "SELECT * EXCEPT apply APPLY protected_udf FROM t",
            "SELECT * REPLACE(1 AS a) APPLY protected_udf FROM t",
            "SELECT * REPLACE STRICT (1 AS a) APPLY protected_udf FROM t",
            "SELECT * REPLACE(1 AS apply) APPLY protected_udf FROM t",
            "SELECT * APPLY toString APPLY protected_udf FROM t",
            "SELECT * APPLY(toString) APPLY(protected_udf) FROM t",
            "SELECT DISTINCT ON (a) * APPLY protected_udf FROM t",
            "SELECT tuple(* APPLY protected_udf) FROM t",
            "SELECT * APPLY(x -> protected_udf(x)) FROM t",
            "SELECT * APPLY(x -> x) APPLY(protected_udf) FROM t",
            "SELECT * APPLY x -> x APPLY protected_udf FROM t",
            "SELECT * APPLY x -> x + 1 APPLY protected_udf FROM t",
            "SELECT * APPLY x -> format('{}', x) APPLY protected_udf FROM t",
            "SELECT * APPLY x -> x APPLY y -> y APPLY protected_udf FROM t",
            "SELECT * APPLY x -> x IS DISTINCT FROM 1 APPLY protected_udf FROM t",
        ] {
            let calls = read_function_calls(sql, false).unwrap();
            assert!(calls.contains("protected_udf"), "{sql}: {calls:?}");
        }

        for sql in [
            "SELECT COLUMNS('a') APPLY getClientHTTPHeader FROM t",
            "SELECT * EXCEPT(a) APPLY getClientHTTPHeader FROM t",
            "SELECT * APPLY",
            "INSERT INTO dest SELECT * REPLACE(tuple(* APPLY toString) AS a) APPLY getClientHTTPHeader FROM t",
            "INSERT INTO dest SELECT * REPLACE((SELECT * FROM u LIMIT 1) AS a) APPLY getClientHTTPHeader FROM t",
            "INSERT INTO dest SELECT * APPLY(x -> tuple(* APPLY toString)) APPLY getClientHTTPHeader FROM t",
            "INSERT INTO dest SELECT * REPLACE(tuple(COLUMNS('a') APPLY getClientHTTPHeader) AS a) FROM t",
            "INSERT INTO dest SELECT * APPLY(x -> tuple(COLUMNS('a') APPLY getClientHTTPHeader)) FROM t",
            "INSERT INTO dest SELECT TOP 1 * APPLY getClientHTTPHeader FROM t",
            "INSERT INTO dest SELECT TOP (1) * APPLY getClientHTTPHeader FROM t",
            "INSERT INTO dest SELECT TOP 1 WITH TIES * APPLY getClientHTTPHeader FROM t ORDER BY a",
            "INSERT INTO dest SELECT DISTINCT ON (a) TOP 1 WITH TIES * APPLY getClientHTTPHeader FROM t ORDER BY a",
            "INSERT INTO dest SELECT * APPLY x -> x APPLY getClientHTTPHeader FROM t",
            "INSERT INTO dest SELECT * APPLY x -> x + 1 APPLY getClientHTTPHeader FROM t",
            "INSERT INTO dest SELECT * APPLY x -> x APPLY y -> y APPLY getClientHTTPHeader FROM t",
            "INSERT INTO dest SELECT * APPLY x -> format('{}', x) APPLY getClientHTTPHeader FROM t",
            "INSERT INTO dest SELECT * APPLY(x) -> x APPLY getClientHTTPHeader FROM t",
            "INSERT INTO dest SELECT * APPLY x -> x IS DISTINCT FROM 1 APPLY getClientHTTPHeader FROM t",
        ] {
            assert_eq!(read_function_calls(sql, false), None, "{sql}");
        }
    }

    #[test]
    fn cte_named_recursive_is_still_registered() {
        for (sql, expected) in [
            (
                "WITH recursive AS (SELECT id FROM source) SELECT id FROM recursive",
                vec!["source".to_owned()],
            ),
            (
                "WITH recursive(x) AS (SELECT id FROM source) SELECT x FROM recursive",
                vec!["source".to_owned()],
            ),
        ] {
            assert_eq!(
                read_sources(sql, "default", "history"),
                Some(expected),
                "{sql}"
            );
        }
    }
}
