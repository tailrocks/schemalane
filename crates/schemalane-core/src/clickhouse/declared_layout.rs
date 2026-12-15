//! The columns and sorting layout a migration's own `CREATE TABLE` will persist.
//!
//! The post-write verifier reads the text the server persists, in the server's spelling:
//! back-quoted names, canonical types, `ENGINE = MergeTree`, and the key clauses in one
//! fixed order with an `ORDER BY` the server filled in. A migration writes none of that
//! reliably, so fresh preflight first writes the declaration the way the server will and
//! then judges it with the verifier's own grammar.

use super::{
    column_type::canonical_type,
    history_definition::{Lexeme, LiveHistoryColumn},
    literal_insert_layout::{PlainStorageOrder, verify_declaration},
    marker_catalog::backquoted,
    scanner::{
        Scanner, TokenKind,
        TokenKind::{QuotedIdentifier, Symbol, Word},
    },
    sql_name::identifier,
};

/// The columns and sorting layout of a created table.
pub(super) struct DeclaredLayout {
    pub(super) columns: Vec<LiveHistoryColumn>,
    pub(super) order: PlainStorageOrder,
}

/// One token of a declaration being rewritten. A quoted identifier is already back-quoted
/// and keeps the name it decodes to.
#[derive(Clone)]
struct Tok {
    kind: TokenKind,
    text: String,
    name: Option<String>,
}

impl Tok {
    fn new(kind: TokenKind, text: &str) -> Self {
        Self {
            kind,
            text: text.to_owned(),
            name: None,
        }
    }

    fn is_word(&self, word: &str) -> bool {
        self.kind == Word && self.text.eq_ignore_ascii_case(word)
    }

    fn is_symbol(&self, symbol: &str) -> bool {
        self.kind == Symbol && self.text == symbol
    }

    fn lexeme(&self) -> Lexeme<'_> {
        (self.kind, self.text.as_str())
    }
}

/// Judge a table declaration as a migration writes it, `(columns) ENGINE ...`, by the
/// grammar that verifies the declaration the server persists. `engine` is the engine the
/// declaration names, or the pinned default. `None` means the post-write verifier would
/// reject the table, or that its persisted spelling cannot be derived.
pub(super) fn declared_layout(declaration: &str, engine: &str) -> Option<DeclaredLayout> {
    let (mut tokens, columns_end, named_engine) = read_tokens(declaration)?;
    let storage = tokens.split_off(columns_end + 1);
    let (mut canonical, columns) = canonical_columns(&tokens)?;
    canonical.extend(canonical_storage(storage, named_engine, engine)?);
    let lexemes: Vec<Lexeme<'_>> = canonical.iter().map(Tok::lexeme).collect();
    let order = verify_declaration(lexemes.get(1..)?, engine, &columns)?;
    Some(DeclaredLayout { columns, order })
}

/// The declaration's tokens with identifiers back-quoted and the `=` after `ENGINE`
/// supplied, the index of the parenthesis that closes the columns, and whether the
/// declaration names an engine.
fn read_tokens(declaration: &str) -> Option<(Vec<Tok>, usize, bool)> {
    let mut scanner = Scanner::new(declaration);
    let mut tokens: Vec<Tok> = Vec::new();
    let (mut depth, mut engine_pending, mut named_engine) = (0usize, false, false);
    let mut columns_end = None;
    while let Some(token) = scanner.next_token().ok()? {
        let text = &declaration[token.range.clone()];
        if std::mem::take(&mut engine_pending) && !(token.kind == Symbol && text == "=") {
            tokens.push(Tok::new(Symbol, "="));
        }
        match token.kind {
            Symbol if matches!(text, "(" | "[") => depth += 1,
            Symbol if matches!(text, ")" | "]") => {
                depth = depth.checked_sub(1)?;
                if depth == 0 && columns_end.is_none() {
                    columns_end = Some(tokens.len());
                }
            }
            Word if depth == 0 && text.eq_ignore_ascii_case("ENGINE") => {
                engine_pending = true;
                named_engine = true;
            }
            _ => {}
        }
        if token.kind == QuotedIdentifier {
            let name = identifier(declaration, &token).ok()?.into_owned();
            tokens.push(Tok {
                kind: QuotedIdentifier,
                text: backquoted(&name),
                name: Some(name),
            });
        } else {
            tokens.push(Tok::new(token.kind, text));
        }
    }
    let columns_end = columns_end?;
    tokens.first()?.is_symbol("(").then_some(())?;
    Some((tokens, columns_end, named_engine))
}

/// `( columns )` with every column type written as the server persists it, and the
/// columns themselves.
fn canonical_columns(tokens: &[Tok]) -> Option<(Vec<Tok>, Vec<LiveHistoryColumn>)> {
    let inner = tokens.get(1..tokens.len().checked_sub(1)?)?;
    let mut canonical = vec![Tok::new(Symbol, "(")];
    let mut columns = Vec::new();
    let mut level = 0usize;
    let mut start = 0;
    let mut definitions = Vec::new();
    for (index, token) in inner.iter().enumerate() {
        if token.kind == Symbol && matches!(token.text.as_str(), "(" | "[") {
            level += 1;
        } else if token.kind == Symbol && matches!(token.text.as_str(), ")" | "]") {
            level = level.checked_sub(1)?;
        } else if level == 0 && token.is_symbol(",") {
            definitions.push(&inner[start..index]);
            start = index + 1;
        }
    }
    definitions.push(&inner[start..]);
    for (position, definition) in definitions.iter().enumerate() {
        let (name, rest) = definition.split_first()?;
        if !matches!(name.kind, Word | QuotedIdentifier) {
            return None;
        }
        let mut level = 0usize;
        let type_end = rest
            .iter()
            .position(|token| {
                if token.kind == Symbol && matches!(token.text.as_str(), "(" | "[") {
                    level += 1;
                } else if token.kind == Symbol && matches!(token.text.as_str(), ")" | "]") {
                    level = level.saturating_sub(1);
                }
                level == 0
                    && ["CODEC", "COMMENT", "TTL"]
                        .iter()
                        .any(|word| token.is_word(word))
            })
            .unwrap_or(rest.len());
        let (written, clauses) = rest.split_at(type_end);
        let lexemes: Vec<Lexeme<'_>> = written.iter().map(Tok::lexeme).collect();
        if lexemes.is_empty() {
            return None;
        }
        let type_tokens = canonical_type(&lexemes)?;
        columns.push(LiveHistoryColumn::new(
            name.name.clone().unwrap_or_else(|| name.text.clone()),
            render_type(&type_tokens),
        ));
        if position > 0 {
            canonical.push(Tok::new(Symbol, ","));
        }
        canonical.push(name.clone());
        canonical.extend(type_tokens.iter().map(|(kind, text)| Tok::new(*kind, text)));
        canonical.extend(clauses.iter().cloned());
    }
    canonical.push(Tok::new(Symbol, ")"));
    Some((canonical, columns))
}

/// A key clause the server accepts in any order, and the place it prints it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum KeyClause {
    Partition,
    Primary,
    Order,
    Sample,
}

/// The `ENGINE` clause and what follows, written as the server persists it: an omitted
/// engine is `MergeTree`, the key clauses stand in the server's order, and a `MergeTree`
/// table without `ORDER BY` gets its primary key, or an empty `tuple()` when it has none.
/// The server takes `SETTINGS` and `COMMENT` only after the keys, in that order, so the
/// verifier still refuses them anywhere else.
fn canonical_storage(mut storage: Vec<Tok>, named_engine: bool, engine: &str) -> Option<Vec<Tok>> {
    if !named_engine {
        storage.splice(
            0..0,
            [
                Tok::new(Word, "ENGINE"),
                Tok::new(Symbol, "="),
                Tok::new(Word, "MergeTree"),
            ],
        );
    }
    if !engine.ends_with("MergeTree") {
        return Some(storage);
    }
    let mut head = 3;
    if storage.get(head).is_some_and(|token| token.is_symbol("("))
        && storage
            .get(head + 1)
            .is_some_and(|token| token.is_symbol(")"))
    {
        head += 2;
    }
    let mut clauses: Vec<(KeyClause, Vec<Tok>)> = Vec::new();
    let mut end = head;
    while let Some((clause, length)) = key_clause(&storage[end..]) {
        clauses.push((clause, storage[end..end + length].to_vec()));
        end += length;
    }
    if !clauses
        .iter()
        .any(|(clause, _)| *clause == KeyClause::Order)
    {
        let order = match clauses
            .iter()
            .find(|(clause, _)| *clause == KeyClause::Primary)
        {
            Some((_, primary)) => primary.get(2)?.clone(),
            None => Tok::new(Word, "tuple"),
        };
        let mut tokens = vec![Tok::new(Word, "ORDER"), Tok::new(Word, "BY"), order];
        if tokens[2].text == "tuple" {
            tokens.extend([Tok::new(Symbol, "("), Tok::new(Symbol, ")")]);
        }
        clauses.push((KeyClause::Order, tokens));
    }
    clauses.sort_by_key(|(clause, _)| *clause);
    let mut canonical = storage[..head].to_vec();
    canonical.extend(clauses.into_iter().flat_map(|(_, tokens)| tokens));
    canonical.extend(storage[end..].iter().cloned());
    Some(canonical)
}

/// The key clause that starts `tokens` and its length in tokens.
fn key_clause(tokens: &[Tok]) -> Option<(KeyClause, usize)> {
    let (clause, separator) = [
        (KeyClause::Partition, "PARTITION", "BY"),
        (KeyClause::Primary, "PRIMARY", "KEY"),
        (KeyClause::Order, "ORDER", "BY"),
        (KeyClause::Sample, "SAMPLE", "BY"),
    ]
    .into_iter()
    .find_map(|(clause, keyword, separator)| {
        tokens
            .first()?
            .is_word(keyword)
            .then_some((clause, separator))
    })?;
    tokens.get(1)?.is_word(separator).then_some(())?;
    let key = tokens.get(2)?;
    let empty = key.text == "tuple"
        && tokens.get(3).is_some_and(|token| token.is_symbol("("))
        && tokens.get(4).is_some_and(|token| token.is_symbol(")"));
    Some((clause, if empty { 5 } else { 3 }))
}

/// Write a type the way the server prints it: no space before `(`, `)` or `,`,
/// none after `(`, one everywhere else.
fn render_type(tokens: &[(TokenKind, String)]) -> String {
    let mut rendered = String::new();
    let mut previous: Option<(TokenKind, &str)> = None;
    for (kind, text) in tokens {
        let tight = *kind == Symbol && matches!(text.as_str(), "(" | ")" | ",")
            || previous == Some((Symbol, "("));
        if previous.is_some() && !tight {
            rendered.push(' ');
        }
        rendered.push_str(text);
        previous = Some((*kind, text));
    }
    rendered
}

#[cfg(test)]
mod tests {
    use super::declared_layout;
    use crate::clickhouse::literal_insert_layout::PlainStorageOrder;

    #[test]
    fn key_clauses_stand_in_the_order_the_server_persists_them() {
        for (declaration, accepted) in [
            (
                "(id UInt64) ENGINE = MergeTree ORDER BY id PARTITION BY id",
                true,
            ),
            (
                "(id UInt64) ENGINE = MergeTree PRIMARY KEY id PARTITION BY id ORDER BY id",
                true,
            ),
            (
                "(id UInt64) ENGINE = MergeTree SAMPLE BY id ORDER BY id PRIMARY KEY id",
                true,
            ),
            (
                "(id UInt64) ENGINE = MergeTree() ORDER BY tuple() PARTITION BY id \
                 SETTINGS index_granularity = 4096 COMMENT 'ids'",
                true,
            ),
            (
                "(id UInt64) ENGINE = MergeTree SAMPLE BY id PRIMARY KEY id",
                true,
            ),
            // The server takes SETTINGS and COMMENT after the keys, in that order.
            (
                "(id UInt64) ENGINE = MergeTree SETTINGS index_granularity = 4096 ORDER BY id",
                false,
            ),
            (
                "(id UInt64) ENGINE = MergeTree COMMENT 'ids' ORDER BY id",
                false,
            ),
            (
                "(id UInt64) ENGINE = MergeTree COMMENT 'ids' SETTINGS index_granularity = 4096",
                false,
            ),
            (
                "(id UInt64) ENGINE = MergeTree ORDER BY id ORDER BY id",
                false,
            ),
        ] {
            assert_eq!(
                declared_layout(declaration, "MergeTree").is_some(),
                accepted,
                "{declaration}"
            );
        }
    }

    #[test]
    fn the_layout_records_the_server_spelling_of_columns_and_keys() {
        let layout = declared_layout(
            "(`a` INT, b TEXT CODEC(ZSTD(3)), c Nullable(DATETIME)) PRIMARY KEY a",
            "MergeTree",
        )
        .unwrap();
        let columns: Vec<_> = layout
            .columns
            .iter()
            .map(|column| (column.name(), column.type_name()))
            .collect();
        assert_eq!(
            columns,
            [("a", "Int32"), ("b", "String"), ("c", "Nullable(DateTime)")]
        );
        assert!(matches!(layout.order, PlainStorageOrder::Column(column) if column == "a"));
    }
}
