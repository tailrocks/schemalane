use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

use super::scanner::TokenKind::{Number, QuotedIdentifier, Symbol, Word};
use super::{
    create_policy::read_column_type,
    history_definition::{Lexeme, LiveHistoryColumn, identifier_is, lexemes},
    insert_policy::read_function_calls,
    literal_insert_layout::{check_index_declaration, check_projection_declaration},
    marker_catalog::backquoted,
    object_policy::{read_dictionary_functions, read_join_functions},
    scanner::{ScanError, Scanner, Token, TokenKind},
    sql_name::{LocalTable, TableTargetError, is_keyword, is_symbol, read_local_table},
    storage_settings::{SettingsClause, read_settings_list},
};

pub(super) struct TableComment<'sql> {
    pub(super) table: Cow<'sql, str>,
    pub(super) comment: String,
}

impl TableComment<'_> {
    pub(super) fn qualified_sql(&self, database: &str) -> String {
        format!(
            "ALTER TABLE {}.{} MODIFY COMMENT '{}'",
            backquoted(database),
            backquoted(&self.table),
            self.comment.replace('\'', "''"),
        )
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum TableCommentError {
    #[error(transparent)]
    Lexical(#[from] ScanError),
    #[error(transparent)]
    Target(#[from] TableTargetError),
    #[error("unsupported ALTER TABLE comment clause at byte {0}")]
    Unsupported(usize),
}

pub(super) fn check_table_comment<'sql>(
    sql: &'sql str,
    database: &str,
    history: &str,
) -> Result<TableComment<'sql>, TableCommentError> {
    let mut scanner = Scanner::new(sql);
    for keyword in ["ALTER", "TABLE"] {
        let word = scanner
            .next_token()?
            .ok_or(TableCommentError::Unsupported(sql.len()))?;
        if !is_keyword(sql, &word, keyword) {
            return Err(TableCommentError::Unsupported(word.range.start));
        }
    }
    let token = scanner
        .next_token()?
        .ok_or(TableCommentError::Unsupported(sql.len()))?;
    let LocalTable { name: table, tail } =
        read_local_table(sql, &mut scanner, token, database, history)?;
    let modify = tail.ok_or(TableCommentError::Unsupported(sql.len()))?;
    if !is_keyword(sql, &modify, "MODIFY") {
        return Err(TableCommentError::Unsupported(modify.range.start));
    }
    let keyword = scanner
        .next_token()?
        .ok_or(TableCommentError::Unsupported(sql.len()))?;
    if !is_keyword(sql, &keyword, "COMMENT") {
        return Err(TableCommentError::Unsupported(keyword.range.start));
    }
    let literal = scanner
        .next_token()?
        .ok_or(TableCommentError::Unsupported(sql.len()))?;
    let comment = simple_string_literal(literal.kind, &sql[literal.range.clone()])
        .ok_or(TableCommentError::Unsupported(literal.range.start))?;
    if let Some(extra) = scanner.next_token()? {
        return Err(TableCommentError::Unsupported(extra.range.start));
    }
    Ok(TableComment { table, comment })
}

fn simple_string_literal(kind: TokenKind, text: &str) -> Option<String> {
    if kind != TokenKind::StringLiteral {
        return None;
    }
    let inner = text.strip_prefix('\'')?.strip_suffix('\'')?;
    if inner.contains('\\') || inner.chars().any(char::is_control) {
        return None;
    }
    // The lexer accepts doubled quotes as a single quoted token.
    Some(inner.replace("''", "'"))
}

pub(super) struct LocalAlter<'sql> {
    pub(super) table: Cow<'sql, str>,
    pub(super) action: &'sql str,
    pub(super) requires_merge_tree: bool,
    pub(super) reads_sources: bool,
    pub(super) column_change: Option<ColumnChange>,
    pub(super) structure: Option<StructureChange>,
    /// The value a `MODIFY SETTING` gives `number_of_free_entries_in_pool_to_execute_mutation`,
    /// which the server accepts only up to a limit its configuration sets.
    pub(super) mutation_pool_entries: Option<u64>,
}

/// A change to the secondary structures a table carries beyond its columns and key: data
/// skipping indexes, projections and a table TTL. A materialized view cannot write into a
/// table that has any of them, so the projection of a migration set follows them by name.
/// `guarded` is `IF NOT EXISTS` on an add and `IF EXISTS` on a drop. Each structure also
/// names the columns it reads, which the server refuses to drop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum StructureChange {
    AddIndex {
        name: String,
        guarded: bool,
        column: String,
    },
    DropIndex {
        name: String,
        guarded: bool,
    },
    AddProjection {
        name: String,
        guarded: bool,
        columns: BTreeSet<String>,
    },
    DropProjection {
        name: String,
        guarded: bool,
    },
    SetTtl {
        column: String,
    },
    RemoveTtl,
}

/// The secondary structures a table carries, and the columns each one reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct TableStructures {
    indexes: BTreeMap<String, String>,
    projections: BTreeMap<String, BTreeSet<String>>,
    ttl: Option<String>,
    /// The column each column `TTL` reads, by the column that carries it.
    column_ttls: BTreeMap<String, String>,
}

impl TableStructures {
    /// Apply `change` and report whether the server accepts it here: it refuses to add a
    /// structure the table has, or to drop or remove one it lacks, unless the statement is
    /// guarded.
    pub(super) fn apply(&mut self, change: &StructureChange) -> bool {
        match change {
            StructureChange::AddIndex {
                name,
                guarded,
                column,
            } => {
                if self.indexes.contains_key(name) {
                    return *guarded;
                }
                self.indexes.insert(name.clone(), column.clone());
                true
            }
            StructureChange::DropIndex { name, guarded } => {
                self.indexes.remove(name).is_some() || *guarded
            }
            StructureChange::AddProjection {
                name,
                guarded,
                columns,
            } => {
                if self.projections.contains_key(name) {
                    return *guarded;
                }
                self.projections.insert(name.clone(), columns.clone());
                true
            }
            StructureChange::DropProjection { name, guarded } => {
                self.projections.remove(name).is_some() || *guarded
            }
            StructureChange::SetTtl { column } => {
                self.ttl = Some(column.clone());
                true
            }
            StructureChange::RemoveTtl => self.ttl.take().is_some(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.indexes.is_empty() && self.projections.is_empty() && self.ttl.is_none()
    }

    /// Record the column `TTL` that `column` carries, or that it no longer carries.
    pub(super) fn set_column_ttl(&mut self, column: &str, reads: Option<&str>) {
        match reads {
            Some(reads) => self.column_ttls.insert(column.to_owned(), reads.to_owned()),
            None => self.column_ttls.remove(column),
        };
    }

    /// Drop `column`, and report whether the server accepts it: it refuses to drop a column
    /// that an index, a projection, the table `TTL` or another column's `TTL` reads (code 47).
    pub(super) fn drop_column(&mut self, column: &str) -> bool {
        self.column_ttls.remove(column);
        let read = self.indexes.values().any(|read| read == column)
            || self.projections.values().any(|read| read.contains(column))
            || self.ttl.as_deref() == Some(column)
            || self.column_ttls.values().any(|read| read == column);
        !read
    }

    /// Rename `from` to `to`, and report whether the server accepts it: it refuses when a
    /// projection reads the column (code 47) and rewrites every other reader.
    pub(super) fn rename_column(&mut self, from: &str, to: &str) -> bool {
        if self.projections.values().any(|read| read.contains(from)) {
            return false;
        }
        let rename = |name: &mut String| {
            if name == from {
                to.clone_into(name);
            }
        };
        self.indexes.values_mut().for_each(rename);
        self.ttl.iter_mut().for_each(rename);
        self.column_ttls = std::mem::take(&mut self.column_ttls)
            .into_iter()
            .map(|(mut owner, mut read)| {
                rename(&mut owner);
                rename(&mut read);
                (owner, read)
            })
            .collect();
        true
    }
}

/// The structure change an `ALTER TABLE` action makes, read from its first two words and the
/// name after them.
fn read_structure_change(
    sql: &str,
    first: &Token,
    second: &Token,
    lexer: &mut Scanner<'_>,
    start: usize,
) -> Result<Option<StructureChange>, TableCommentError> {
    let unsupported = || TableCommentError::Unsupported(start);
    if is_keyword(sql, second, "TTL") {
        return Ok(if is_keyword(sql, first, "MODIFY") {
            let reads = &sql[second.range.end..];
            let column = simple_ttl_column(&lexemes(reads)?)
                .and_then(lexeme_name)
                .ok_or(TableCommentError::Unsupported(second.range.end))?;
            Some(StructureChange::SetTtl { column })
        } else if is_keyword(sql, first, "REMOVE") {
            Some(StructureChange::RemoveTtl)
        } else {
            None
        });
    }
    let index = is_keyword(sql, second, "INDEX");
    if !(index || is_keyword(sql, second, "PROJECTION")) {
        return Ok(None);
    }
    let adding = is_keyword(sql, first, "ADD");
    if !(adding || is_keyword(sql, first, "DROP")) {
        return Ok(None);
    }
    let mut name = lexer.next_token()?.ok_or_else(unsupported)?;
    let guarded = is_keyword(sql, &name, "IF");
    if guarded {
        if adding {
            lexer.next_token()?.ok_or_else(unsupported)?;
        }
        lexer.next_token()?.ok_or_else(unsupported)?;
        name = lexer.next_token()?.ok_or_else(unsupported)?;
    }
    let name = super::sql_name::identifier(sql, &name)
        .map_err(|_| unsupported())?
        .into_owned();
    Ok(Some(match (adding, index) {
        (true, true) => {
            let read = lexer.next_token()?.ok_or_else(unsupported)?;
            let column = super::sql_name::identifier(sql, &read)
                .map_err(|_| unsupported())?
                .into_owned();
            StructureChange::AddIndex {
                name,
                guarded,
                column,
            }
        }
        (false, true) => StructureChange::DropIndex { name, guarded },
        (true, false) => StructureChange::AddProjection {
            name,
            guarded,
            columns: read_projection_columns(sql, lexer).ok_or_else(unsupported)?,
        },
        (false, false) => StructureChange::DropProjection { name, guarded },
    }))
}

/// The columns a projection `(SELECT a, b ORDER BY c)` reads, with the lexer after its name.
/// The declaration grammar allows only column names there.
fn read_projection_columns(sql: &str, lexer: &mut Scanner<'_>) -> Option<BTreeSet<String>> {
    let mut columns = BTreeSet::new();
    for keyword in ["(", "SELECT"] {
        let token = lexer.next_token().ok()??;
        if !(is_symbol(sql, &token, keyword) || is_keyword(sql, &token, keyword)) {
            return None;
        }
    }
    while let Some(token) = lexer.next_token().ok()? {
        if is_symbol(sql, &token, ")") {
            return Some(columns);
        }
        if matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
            && !is_keyword(sql, &token, "ORDER")
            && !is_keyword(sql, &token, "BY")
        {
            columns.insert(super::sql_name::identifier(sql, &token).ok()?.into_owned());
        }
    }
    None
}

/// The name a lexeme spells, without quotes.
fn lexeme_name((kind, text): Lexeme<'_>) -> Option<String> {
    let mut scanner = Scanner::new(text);
    let token = scanner.next_token().ok()??;
    (matches!(kind, Word | QuotedIdentifier) && token.range == (0..text.len()))
        .then(|| {
            super::sql_name::identifier(text, &token)
                .ok()
                .map(Cow::into_owned)
        })
        .flatten()
}

#[derive(Clone)]
pub(super) enum ColumnChange {
    Add {
        name: String,
        type_name: String,
        /// The column the new column's `TTL` reads.
        ttl: Option<String>,
    },
    Drop {
        name: String,
    },
    Rename {
        from: String,
        to: String,
    },
    Modify {
        name: String,
        type_name: String,
        /// The column the new definition's `TTL` reads. The server refuses a column `TTL` on a
        /// key column, and keeps the existing one when the definition has none.
        ttl: Option<String>,
    },
}

impl ColumnChange {
    pub(super) fn apply(&self, columns: &mut Vec<LiveHistoryColumn>) -> bool {
        match self {
            Self::Add {
                name, type_name, ..
            } => {
                if columns.iter().any(|column| column.name() == name) {
                    return false;
                }
                columns.push(LiveHistoryColumn::new(name.clone(), type_name.clone()));
                true
            }
            Self::Drop { name } => {
                let Some(index) = columns.iter().position(|column| column.name() == name) else {
                    return false;
                };
                columns.remove(index);
                true
            }
            Self::Rename { from, to } => {
                if columns.iter().any(|column| column.name() == to) {
                    return false;
                }
                let Some(column) = columns.iter_mut().find(|column| column.name() == from) else {
                    return false;
                };
                *column = LiveHistoryColumn::new(to.clone(), column.type_name().to_owned());
                true
            }
            Self::Modify {
                name, type_name, ..
            } => {
                let Some(column) = columns.iter_mut().find(|column| column.name() == name) else {
                    return false;
                };
                *column = LiveHistoryColumn::new(name.clone(), type_name.clone());
                true
            }
        }
    }
}

pub(super) fn check_column_clauses(
    tokens: &[Lexeme<'_>],
    columns: Option<&[LiveHistoryColumn]>,
) -> bool {
    let mut tokens = tokens;
    let mut has_codec = false;
    let mut has_comment = false;
    let mut has_ttl = false;
    while !tokens.is_empty() {
        if !has_codec
            && matches!(tokens.first(), Some((Word, text)) if text.eq_ignore_ascii_case("CODEC"))
        {
            let Some(rest) = consume_codec(tokens) else {
                return false;
            };
            tokens = rest;
            has_codec = true;
        } else if !has_comment
            && matches!(tokens, [(Word, comment), (TokenKind::StringLiteral, _), ..] if comment.eq_ignore_ascii_case("COMMENT"))
        {
            tokens = &tokens[2..];
            has_comment = true;
        } else if !has_ttl
            && matches!(tokens.first(), Some((Word, text)) if text.eq_ignore_ascii_case("TTL"))
        {
            let end = tokens
                .iter()
                .position(|(kind, text)| {
                    *kind == Word
                        && (text.eq_ignore_ascii_case("CODEC")
                            || text.eq_ignore_ascii_case("COMMENT"))
                })
                .unwrap_or(tokens.len());
            let Some(ttl_column) = simple_ttl_column(&tokens[1..end]) else {
                return false;
            };
            if columns.is_some_and(|columns| {
                !columns
                    .iter()
                    .any(|column| identifier_is(ttl_column, column.name()))
            }) {
                return false;
            }
            tokens = &tokens[end..];
            has_ttl = true;
        } else {
            return false;
        }
    }
    true
}

pub(super) fn consume_codec<'a, 'sql>(tokens: &'a [Lexeme<'sql>]) -> Option<&'a [Lexeme<'sql>]> {
    let [(Word, keyword), (Symbol, "("), (Word, algorithm), rest @ ..] = tokens else {
        return None;
    };
    // The server reads CODEC without case but resolves codec names exactly.
    if !keyword.eq_ignore_ascii_case("CODEC") || *algorithm != "ZSTD" {
        return None;
    }
    match rest {
        [(Symbol, ")"), tail @ ..] => Some(tail),
        [
            (Symbol, "("),
            (Number, level),
            (Symbol, ")"),
            (Symbol, ")"),
            tail @ ..,
        ] if level.parse::<u64>().is_ok() => Some(tail),
        _ => None,
    }
}

pub(super) fn simple_ttl_column<'sql>(tokens: &[Lexeme<'sql>]) -> Option<Lexeme<'sql>> {
    let (column, tail) = match tokens {
        [
            (Word, function),
            (Symbol, "("),
            column,
            (Symbol, ")"),
            rest @ ..,
        ] if function.eq_ignore_ascii_case("toDateTime") => (column, rest),
        [column, rest @ ..] => (column, rest),
        _ => return None,
    };
    if !matches!(column, (Word | QuotedIdentifier, _)) {
        return None;
    }
    let valid_interval = match tail {
        [
            (Symbol, "+"),
            (Word, interval),
            (Number, number),
            (Word, unit),
        ] => {
            interval.eq_ignore_ascii_case("INTERVAL")
                && number.parse::<u64>().is_ok()
                && valid_ttl_unit(unit)
        }
        [
            (Symbol, "+"),
            (Word, function),
            (Symbol, "("),
            (Number, number),
            (Symbol, ")"),
        ] => {
            number.parse::<u64>().is_ok()
                && function
                    .strip_prefix("toInterval")
                    .is_some_and(valid_ttl_unit)
        }
        _ => false,
    };
    valid_interval.then_some(*column)
}

fn valid_ttl_unit(unit: &str) -> bool {
    [
        "NANOSECOND",
        "MICROSECOND",
        "MILLISECOND",
        "SECOND",
        "MINUTE",
        "HOUR",
        "DAY",
        "WEEK",
        "MONTH",
        "QUARTER",
        "YEAR",
    ]
    .iter()
    .any(|allowed| unit.eq_ignore_ascii_case(allowed))
}

fn read_column_change(
    sql: &str,
    operation: &Token,
    lexer: &mut Scanner<'_>,
) -> Result<Option<ColumnChange>, TableCommentError> {
    let action = if is_keyword(sql, operation, "ADD") {
        "ADD"
    } else if is_keyword(sql, operation, "DROP") {
        "DROP"
    } else if is_keyword(sql, operation, "RENAME") {
        "RENAME"
    } else if is_keyword(sql, operation, "MODIFY") {
        "MODIFY"
    } else {
        return Ok(None);
    };
    let token = next_column_token(sql, lexer)?;
    let name = super::sql_name::identifier(sql, &token)?;
    if action == "DROP" {
        if lexer.next_token()?.is_some() {
            return Err(TableCommentError::Unsupported(token.range.start));
        }
        return Ok(Some(ColumnChange::Drop {
            name: name.into_owned(),
        }));
    }
    if action == "RENAME" {
        let to = next_column_token(sql, lexer)?;
        if !is_keyword(sql, &to, "TO") {
            return Err(TableCommentError::Unsupported(to.range.start));
        }
        let destination = next_column_token(sql, lexer)?;
        let destination_start = destination.range.start;
        let destination = super::sql_name::identifier(sql, &destination)?;
        if lexer.next_token()?.is_some() {
            return Err(TableCommentError::Unsupported(destination_start));
        }
        return Ok(Some(ColumnChange::Rename {
            from: name.into_owned(),
            to: destination.into_owned(),
        }));
    }
    let type_start = lexer
        .clone()
        .next_token()?
        .ok_or(TableCommentError::Unsupported(sql.len()))?;
    let type_name = read_column_type(sql, lexer)
        .map_err(|_| TableCommentError::Unsupported(type_start.range.start))?;
    let tail_start = lexer
        .clone()
        .next_token()?
        .map_or(sql.len(), |token| token.range.start);
    let clauses = lexemes(&sql[tail_start..])?;
    if !check_column_clauses(&clauses, None) {
        return Err(TableCommentError::Unsupported(tail_start));
    }
    let name = name.into_owned();
    let ttl = column_ttl_reads(&clauses);
    Ok(Some(if action == "ADD" {
        ColumnChange::Add {
            name,
            type_name,
            ttl,
        }
    } else {
        ColumnChange::Modify {
            name,
            type_name,
            ttl,
        }
    }))
}

/// The column that the `TTL` among column `clauses` reads.
pub(super) fn column_ttl_reads(clauses: &[Lexeme<'_>]) -> Option<String> {
    let start = clauses
        .iter()
        .position(|(kind, text)| *kind == Word && text.eq_ignore_ascii_case("TTL"))?;
    let tail = &clauses[start + 1..];
    let end = tail
        .iter()
        .position(|(kind, text)| {
            *kind == Word
                && (text.eq_ignore_ascii_case("CODEC") || text.eq_ignore_ascii_case("COMMENT"))
        })
        .unwrap_or(tail.len());
    simple_ttl_column(&tail[..end]).and_then(lexeme_name)
}

fn next_column_token(sql: &str, lexer: &mut Scanner<'_>) -> Result<Token, TableCommentError> {
    lexer
        .next_token()?
        .ok_or(TableCommentError::Unsupported(sql.len()))
}

fn alter_declaration(action: &str) -> Option<Vec<Lexeme<'_>>> {
    let mut declaration = lexemes(action).ok()?;
    declaration.remove(0);
    if matches!(declaration.get(1), Some((Word, text)) if text.eq_ignore_ascii_case("IF"))
        && matches!(declaration.get(2), Some((Word, text)) if text.eq_ignore_ascii_case("NOT"))
        && matches!(declaration.get(3), Some((Word, text)) if text.eq_ignore_ascii_case("EXISTS"))
    {
        declaration.drain(1..4);
    }
    let positioned = if matches!(declaration.last(), Some((Word, text)) if text.eq_ignore_ascii_case("FIRST"))
    {
        1
    } else if matches!(declaration.get(declaration.len().checked_sub(2)?), Some((Word, text)) if text.eq_ignore_ascii_case("AFTER"))
    {
        2
    } else {
        0
    };
    declaration.truncate(declaration.len() - positioned);
    Some(declaration)
}

pub(super) fn check_local_alter<'sql>(
    sql: &'sql str,
    database: &str,
    history: &str,
) -> Result<LocalAlter<'sql>, TableCommentError> {
    let mut lexer = Scanner::new(sql);
    for word in ["ALTER", "TABLE"] {
        let token = lexer
            .next_token()?
            .ok_or(TableCommentError::Unsupported(sql.len()))?;
        if !is_keyword(sql, &token, word) {
            return Err(TableCommentError::Unsupported(token.range.start));
        }
    }
    let target = lexer
        .next_token()?
        .ok_or(TableCommentError::Unsupported(sql.len()))?;
    let LocalTable { name: table, tail } =
        read_local_table(sql, &mut lexer, target, database, history)?;
    let first = tail.ok_or(TableCommentError::Unsupported(sql.len()))?;
    let second = lexer
        .next_token()?
        .ok_or(TableCommentError::Unsupported(sql.len()))?;
    let start = first.range.start;
    let allowed = match sql[first.range.clone()].to_ascii_uppercase().as_str() {
        "ADD" | "DROP" => &["COLUMN", "INDEX", "PROJECTION"][..],
        "MODIFY" => &["COLUMN", "TTL", "SETTING"],
        "MATERIALIZE" => &["COLUMN", "INDEX", "PROJECTION"],
        "CLEAR" => &["INDEX", "PROJECTION"],
        "RENAME" | "COMMENT" => &["COLUMN"],
        "RESET" => &["SETTING"],
        "REMOVE" => &["TTL"],
        "DELETE" => &["WHERE"],
        "UPDATE" => &[],
        _ => return Err(TableCommentError::Unsupported(start)),
    };
    if first.kind != TokenKind::Word
        || !(allowed.is_empty() || allowed.iter().any(|word| is_keyword(sql, &second, word)))
    {
        return Err(TableCommentError::Unsupported(start));
    }
    let column_change = if is_keyword(sql, &second, "COLUMN") {
        read_column_change(sql, &first, &mut lexer)?
    } else {
        None
    };
    let action = &sql[start..];
    let structure = read_structure_change(sql, &first, &second, &mut lexer.clone(), start)?;
    if is_keyword(sql, &first, "ADD")
        && (is_keyword(sql, &second, "INDEX") || is_keyword(sql, &second, "PROJECTION"))
    {
        let declaration = alter_declaration(action).ok_or(TableCommentError::Unsupported(start))?;
        let valid = if is_keyword(sql, &second, "INDEX") {
            check_index_declaration(&declaration)
        } else {
            check_projection_declaration(&declaration)
        };
        if valid.is_none() {
            return Err(TableCommentError::Unsupported(second.range.end));
        }
    }
    let has_scalar_reads = !read_function_calls(action, false)
        .ok_or(TableCommentError::Unsupported(start))?
        .is_empty()
        || !read_dictionary_functions(action)
            .ok_or(TableCommentError::Unsupported(start))?
            .is_empty()
        || !read_join_functions(action)
            .ok_or(TableCommentError::Unsupported(start))?
            .is_empty();
    let modify = is_keyword(sql, &first, "MODIFY");
    if (modify || is_keyword(sql, &first, "RESET")) && is_keyword(sql, &second, "SETTING") {
        let clause = if modify {
            SettingsClause::Modify
        } else {
            SettingsClause::Reset
        };
        let mutation_pool_entries =
            read_settings_list(sql, &mut lexer, clause).map_err(TableCommentError::Unsupported)?;
        return Ok(LocalAlter {
            table,
            action,
            requires_merge_tree: true,
            reads_sources: false,
            column_change: None,
            structure: None,
            mutation_pool_entries,
        });
    }
    let mut lexer = Scanner::new(action);
    let mut depth = 0usize;
    let mut reads_sources = has_scalar_reads;
    while let Some(token) = lexer.next_token()? {
        let text = &action[token.range.clone()];
        reads_sources |= is_keyword(action, &token, "SELECT");
        if is_keyword(action, &token, "IN") {
            reads_sources |= lexer
                .clone()
                .next_token()?
                .is_none_or(|next| !is_symbol(action, &next, "("));
        }
        let invalid = TableCommentError::Unsupported(start + token.range.start);
        if token.kind == TokenKind::Word
            && [
                "SETTINGS",
                "CLUSTER",
                "PARTITION",
                "FORMAT",
                "OUTFILE",
                "FUNCTION",
                "ATTACH",
                "DETACH",
                "DEFAULT",
                "MATERIALIZED",
                "ALIAS",
                "EPHEMERAL",
            ]
            .iter()
            .any(|word| text.eq_ignore_ascii_case(word))
        {
            return Err(invalid);
        }
        if token.kind == TokenKind::Symbol {
            match text {
                "(" | "[" => depth += 1,
                ")" | "]" => depth = depth.checked_sub(1).ok_or(invalid)?,
                "," if depth == 0 => return Err(invalid),
                "{" | "}" => return Err(invalid),
                _ => {}
            }
        }
    }
    if depth != 0 {
        return Err(TableCommentError::Unsupported(start));
    }
    Ok(LocalAlter {
        table,
        action,
        requires_merge_tree: false,
        reads_sources,
        column_change,
        structure,
        mutation_pool_entries: None,
    })
}

#[cfg(test)]
mod tests {
    use super::{check_local_alter, check_table_comment};

    #[test]
    fn scalar_dictionary_and_join_reads_are_detected() {
        for sql in [
            "ALTER TABLE changes DELETE WHERE id = dictGet('lookup', 'id', 1)",
            "ALTER TABLE changes DELETE WHERE id = dictGetOrNull('lookup', 'id', 1)",
            "ALTER TABLE changes DELETE WHERE dictHas('lookup', 1)",
            "ALTER TABLE changes DELETE WHERE dictIsIn('lookup', 1, 1)",
            "ALTER TABLE changes DELETE WHERE id = dictGetRoot('lookup', 1)",
            "ALTER TABLE changes DELETE WHERE id = joinGet('lookup', 'id', 1)",
            "ALTER TABLE changes DELETE WHERE id = joinGetOrNull('lookup', 'id', 1)",
        ] {
            let alter = check_local_alter(sql, "events", "history").unwrap();
            assert!(alter.reads_sources, "{sql}");
        }
        for sql in [
            "ALTER TABLE changes DELETE WHERE id = dictGetCustom('lookup', 'id', 1)",
            "ALTER TABLE changes DELETE WHERE dictHasCustom('lookup', 1)",
            "ALTER TABLE changes DELETE WHERE id = joinGetCustom('lookup', 'id', 1)",
            "ALTER TABLE changes DELETE WHERE id = joinGetUInt64('lookup', 'id', 1)",
        ] {
            let alter = check_local_alter(sql, "events", "history").unwrap();
            assert!(alter.reads_sources, "{sql}");
        }
    }

    #[test]
    fn column_default_expressions_are_refused_before_execution() {
        assert!(
            check_local_alter(
                "ALTER TABLE changes ADD COLUMN x UInt8",
                "events",
                "history"
            )
            .is_ok()
        );
        for sql in [
            "ALTER TABLE changes ADD COLUMN x UInt64 DEFAULT 0",
            "ALTER TABLE changes ADD COLUMN x UInt64 MATERIALIZED 0",
            "ALTER TABLE changes ADD COLUMN x UInt64 ALIAS 0",
            "ALTER TABLE changes ADD COLUMN x UInt64 EPHEMERAL 0",
        ] {
            assert!(
                check_local_alter(sql, "events", "history").is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn column_ttl_composes_with_closed_column_clauses() {
        for sql in [
            "ALTER TABLE changes MODIFY COLUMN ts DateTime TTL ts + INTERVAL 1 DAY",
            "ALTER TABLE changes MODIFY COLUMN ts DateTime COMMENT 'timestamp' CODEC(ZSTD) TTL toDateTime(ts) + toIntervalYear(100)",
        ] {
            assert!(check_local_alter(sql, "events", "history").is_ok(), "{sql}");
        }
        for sql in [
            "ALTER TABLE changes MODIFY COLUMN ts DateTime TTL toDate(ts) + INTERVAL 1 DAY",
            "ALTER TABLE changes MODIFY COLUMN ts DateTime TTL ts + toIntervalFortnight(1)",
            "ALTER TABLE changes MODIFY COLUMN ts DateTime TTL ts + INTERVAL 1 DAY TTL ts + INTERVAL 2 DAY",
        ] {
            assert!(
                check_local_alter(sql, "events", "history").is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn codecs_use_the_persisted_closed_grammar() {
        for sql in [
            "ALTER TABLE changes MODIFY COLUMN value UInt64 CODEC(ZSTD)",
            "ALTER TABLE changes MODIFY COLUMN value UInt64 CODEC(ZSTD(3))",
            "ALTER TABLE changes MODIFY COLUMN value UInt64 CODEC(ZSTD) COMMENT 'compressed'",
            "ALTER TABLE changes ADD COLUMN value UInt64 CODEC(ZSTD)",
        ] {
            assert!(check_local_alter(sql, "events", "history").is_ok(), "{sql}");
        }
        for sql in [
            "ALTER TABLE changes MODIFY COLUMN value UInt64 CODEC(LZ4)",
            "ALTER TABLE changes MODIFY COLUMN value UInt64 CODEC(ZSTD(level))",
            "ALTER TABLE changes MODIFY COLUMN value UInt64 CODEC(ZSTD) CODEC(ZSTD)",
            "ALTER TABLE changes MODIFY COLUMN value UInt64 CODEC ZSTD",
            "ALTER TABLE changes MODIFY COLUMN value UInt64 CODEC(ZSTD) COMMENT 'x' trailing",
        ] {
            assert!(
                check_local_alter(sql, "events", "history").is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn modify_ttl_uses_the_persisted_closed_grammar() {
        for sql in [
            "ALTER TABLE changes MODIFY TTL ts + INTERVAL 1 DAY",
            "ALTER TABLE changes MODIFY TTL toDateTime(ts) + interval 100 year",
            "ALTER TABLE changes MODIFY TTL toDateTime(ts) + toIntervalYear(100)",
        ] {
            assert!(check_local_alter(sql, "events", "history").is_ok(), "{sql}");
        }
        for sql in [
            "ALTER TABLE changes MODIFY TTL toDate(ts) + INTERVAL 1 DAY",
            "ALTER TABLE changes MODIFY TTL ts + toIntervalFortnight(1)",
            "ALTER TABLE changes MODIFY TTL now() + INTERVAL 1 DAY",
            "ALTER TABLE changes MODIFY TTL ts + INTERVAL 1 DAY DELETE",
            "ALTER TABLE changes MODIFY TTL ts + INTERVAL 1 DAY, ts + INTERVAL 2 DAY",
        ] {
            assert!(
                check_local_alter(sql, "events", "history").is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn added_declarations_use_the_persisted_closed_grammar() {
        for sql in [
            "ALTER TABLE changes ADD PROJECTION ids (SELECT id ORDER BY id)",
            "ALTER TABLE changes ADD INDEX id_index id TYPE minmax GRANULARITY 1",
            "ALTER TABLE changes ADD INDEX IF NOT EXISTS id_index id TYPE minmax GRANULARITY 1 FIRST",
            "ALTER TABLE changes ADD PROJECTION IF NOT EXISTS ids (SELECT id ORDER BY id) AFTER id_index",
            "ALTER TABLE changes MATERIALIZE PROJECTION ids",
        ] {
            assert!(check_local_alter(sql, "events", "history").is_ok(), "{sql}");
        }
        for sql in [
            "ALTER TABLE changes ADD PROJECTION computed (SELECT id + 1)",
            "ALTER TABLE changes ADD PROJECTION outside (SELECT dictGetUInt64('outside.secret', 'value', 1))",
            "ALTER TABLE changes ADD INDEX computed id + 1 TYPE minmax GRANULARITY 1",
            "ALTER TABLE changes ADD INDEX IF NOT EXISTS computed id + 1 TYPE minmax GRANULARITY 1 FIRST",
            "ALTER TABLE changes ADD PROJECTION IF NOT EXISTS computed (SELECT id + 1) FIRST",
        ] {
            assert!(
                check_local_alter(sql, "events", "history").is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn materialize_ttl_is_rejected_before_persisted_expression_execution() {
        assert!(
            check_local_alter("ALTER TABLE changes MATERIALIZE TTL", "events", "history").is_err()
        );
    }

    #[test]
    fn only_accepts_one_scoped_literal_comment_change() {
        let statement = check_table_comment(
            "ALTER TABLE events.changes MODIFY COMMENT 'Owner''s events'",
            "events",
            "history",
        )
        .unwrap();
        assert_eq!(statement.comment, "Owner's events");
        assert_eq!(
            statement.qualified_sql("events"),
            "ALTER TABLE `events`.`changes` MODIFY COMMENT 'Owner''s events'"
        );
        for sql in [
            "ALTER TABLE changes MODIFY COMMENT concat('a', 'b')",
            "ALTER TABLE changes MODIFY COMMENT 'a\\n'",
            "ALTER TABLE changes MODIFY COMMENT 'a', DELETE WHERE true",
            "ALTER TABLE changes MODIFY COMMENT 'a' SETTINGS mutations_sync = 0",
            "ALTER TABLE changes ON CLUSTER all MODIFY COMMENT 'a'",
            "ALTER TABLE changes ADD COLUMN x UInt8",
            "ALTER TABLE history MODIFY COMMENT 'a'",
            "ALTER TABLE foreign.changes MODIFY COMMENT 'a'",
        ] {
            assert!(
                check_table_comment(sql, "events", "history").is_err(),
                "{sql}"
            );
        }
    }
}
