//! The columns and sorting layout a migration's own `CREATE TABLE` will persist.
//!
//! The post-write verifier reads the text the server persists, in the server's spelling:
//! back-quoted names, canonical types, `ENGINE = MergeTree`, and the key clauses in one
//! fixed order with an `ORDER BY` the server filled in. A migration writes none of that
//! reliably, so fresh preflight first writes the declaration the way the server will and
//! then judges it with the verifier's own grammar.

use super::{
    alter_policy::column_ttl_reads,
    column_type::canonical_type,
    history_definition::{Lexeme, LiveHistoryColumn, identifier_is, lexemes},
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
    /// The columns of every key clause. The server refuses to rename or drop one, and to
    /// give one a `TTL`.
    pub(super) key_columns: Vec<String>,
    /// The column each column `TTL` reads, by the column that carries it. The server refuses
    /// to drop a column that a `TTL` reads.
    pub(super) column_ttls: Vec<(String, String)>,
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
    let CanonicalColumns {
        mut tokens,
        columns,
        ttl_columns,
        column_ttls,
    } = canonical_columns(&tokens)?;
    let (storage, keys) = canonical_storage(storage, named_engine, engine)?;
    tokens.extend(storage);
    let lexemes: Vec<Lexeme<'_>> = tokens.iter().map(Tok::lexeme).collect();
    let order = verify_declaration(lexemes.get(1..)?, engine, &columns)?;
    let key_columns = keys.checked_columns(&columns, &ttl_columns)?;
    Some(DeclaredLayout {
        columns,
        order,
        key_columns,
        column_ttls,
    })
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

/// `( columns )` with every column type written as the server persists it, the columns
/// themselves, the names of those with a `TTL`, and the column each such `TTL` reads.
struct CanonicalColumns {
    tokens: Vec<Tok>,
    columns: Vec<LiveHistoryColumn>,
    ttl_columns: Vec<String>,
    column_ttls: Vec<(String, String)>,
}

fn canonical_columns(tokens: &[Tok]) -> Option<CanonicalColumns> {
    let inner = tokens.get(1..tokens.len().checked_sub(1)?)?;
    let mut canonical = vec![Tok::new(Symbol, "(")];
    let mut columns = Vec::new();
    let mut ttl_columns = Vec::new();
    let mut column_ttls = Vec::new();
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
        let column_name = name.name.clone().unwrap_or_else(|| name.text.clone());
        if clauses.iter().any(|token| token.is_word("TTL")) {
            ttl_columns.push(column_name.clone());
            let clauses: Vec<Lexeme<'_>> = clauses.iter().map(Tok::lexeme).collect();
            if let Some(reads) = column_ttl_reads(&clauses) {
                column_ttls.push((column_name.clone(), reads));
            }
        }
        columns.push(LiveHistoryColumn::new(
            column_name,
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
    Some(CanonicalColumns {
        tokens: canonical,
        columns,
        ttl_columns,
        column_ttls,
    })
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
fn canonical_storage(
    mut storage: Vec<Tok>,
    named_engine: bool,
    engine: &str,
) -> Option<(Vec<Tok>, KeyColumns)> {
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
        return Some((storage, KeyColumns::default()));
    }
    let storage = empty_keys_as_tuple(&storage);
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
        // The sorting key is the primary key as written, and `tuple()` without one.
        let order = match clauses
            .iter()
            .find(|(clause, _)| *clause == KeyClause::Primary)
        {
            Some((_, primary)) => primary.get(2..)?.to_vec(),
            None => vec![
                Tok::new(Word, "tuple"),
                Tok::new(Symbol, "("),
                Tok::new(Symbol, ")"),
            ],
        };
        let mut tokens = vec![Tok::new(Word, "ORDER"), Tok::new(Word, "BY")];
        tokens.extend(order);
        clauses.push((KeyClause::Order, tokens));
    }
    clauses.sort_by_key(|(clause, _)| *clause);
    let key = |wanted: KeyClause| {
        clauses
            .iter()
            .find(|(clause, tokens)| *clause == wanted && tokens.len() == 3)
            .map(|(_, tokens)| tokens[2].clone())
    };
    let keys = KeyColumns {
        partition: key(KeyClause::Partition),
        primary: key(KeyClause::Primary),
        empty_primary: clauses
            .iter()
            .any(|(clause, tokens)| *clause == KeyClause::Primary && tokens.len() > 3),
        order: key(KeyClause::Order),
        sample: key(KeyClause::Sample),
    };
    let mut canonical = storage[..head].to_vec();
    canonical.extend(clauses.into_iter().flat_map(|(_, tokens)| tokens));
    canonical.extend(storage[end..].iter().cloned());
    Some((canonical, keys))
}

/// The server persists `PRIMARY KEY ()` and `ORDER BY ()` as `tuple()`, and `(tuple())` as it
/// was written.
fn empty_keys_as_tuple(storage: &[Tok]) -> Vec<Tok> {
    let mut rewritten = Vec::with_capacity(storage.len());
    let mut index = 0;
    while index < storage.len() {
        let after_key = index >= 2
            && (storage[index - 2].is_word("PRIMARY") && storage[index - 1].is_word("KEY")
                || storage[index - 2].is_word("ORDER") && storage[index - 1].is_word("BY"));
        if after_key
            && storage[index].is_symbol("(")
            && storage
                .get(index + 1)
                .is_some_and(|token| token.is_symbol(")"))
        {
            rewritten.extend([
                Tok::new(Word, "tuple"),
                Tok::new(Symbol, "("),
                Tok::new(Symbol, ")"),
            ]);
            index += 2;
        } else {
            rewritten.push(storage[index].clone());
            index += 1;
        }
    }
    rewritten
}

/// The columns the key clauses of a `MergeTree` declaration name.
#[derive(Default)]
struct KeyColumns {
    partition: Option<Tok>,
    primary: Option<Tok>,
    /// The primary key is written `tuple()`: the table has a sorting key but no sparse index.
    empty_primary: bool,
    order: Option<Tok>,
    sample: Option<Tok>,
}

/// The families the server refuses in a key, wherever they nest.
const UNKEYABLE: &[&str] = &[
    "Nullable",
    "AggregateFunction",
    "Variant",
    "Dynamic",
    "JSON",
    "QBit",
];

/// The families the server refuses only as the type of a sorting, primary or sampling column.
/// Nested in an `Array`, `Tuple` or `Map` they are accepted in any key, and a partition key
/// takes them bare too.
const UNKEYABLE_BARE: &[&str] = &["SimpleAggregateFunction"];

impl KeyColumns {
    /// The rules the server applies to the keys of a `CREATE TABLE` once the clauses parse,
    /// each probed on 26.8.58.3: a primary key is the sorting key or empty, a sampling
    /// expression is in the primary key and an unsigned integer, no key column is `Nullable`,
    /// an aggregate state or a `Variant`, `Dynamic` or `JSON` value, a sorting, primary or
    /// sampling column is not a bare `SimpleAggregateFunction`, a partition key is not a
    /// float, and no key column has a column `TTL`. Returns the key columns' names.
    fn checked_columns(
        &self,
        columns: &[LiveHistoryColumn],
        ttl_columns: &[String],
    ) -> Option<Vec<String>> {
        let column = |key: &Tok| {
            columns
                .iter()
                .find(|column| identifier_is(key.lexeme(), column.name()))
        };
        let sorting = self.order.as_ref().map(&column);
        let primary = match &self.primary {
            _ if self.empty_primary => None,
            Some(primary) => {
                // The sorting key is a single column or empty, so the primary key must
                // be that column.
                let primary = column(primary)?;
                (sorting? == Some(primary)).then_some(Some(primary))?
            }
            None => sorting.flatten(),
        };
        if let Some(sample) = &self.sample {
            let sample = column(sample)?;
            (primary == Some(sample)).then_some(())?;
            matches!(
                sample.type_name(),
                "UInt8" | "UInt16" | "UInt32" | "UInt64" | "Bool"
            )
            .then_some(())?;
        }
        let mut names = Vec::new();
        for (key, is_partition) in [
            (&self.order, false),
            (&self.primary, false),
            (&self.sample, false),
            (&self.partition, true),
        ] {
            let Some(key) = key else {
                continue;
            };
            let column = column(key)?;
            if ttl_columns.iter().any(|name| name == column.name()) {
                return None;
            }
            if is_partition && matches!(column.type_name(), "Float32" | "Float64" | "BFloat16") {
                return None;
            }
            let words = lexemes(column.type_name()).ok()?;
            let is_listed = |list: &[&str], text: &str| list.contains(&text);
            if words
                .iter()
                .any(|(kind, text)| *kind == Word && is_listed(UNKEYABLE, text))
            {
                return None;
            }
            if !is_partition
                && words
                    .first()
                    .is_some_and(|(kind, text)| *kind == Word && is_listed(UNKEYABLE_BARE, text))
            {
                return None;
            }
            if !names.iter().any(|name| name == column.name()) {
                names.push(column.name().to_owned());
            }
        }
        Some(names)
    }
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
    let symbols = |from: usize, texts: &[&str]| {
        texts.iter().enumerate().all(|(offset, text)| {
            tokens
                .get(from + offset)
                .is_some_and(|token| token.kind == Symbol && token.text == *text)
        })
    };
    let length = if key.is_word("tuple") && symbols(3, &["(", ")"]) {
        5
    } else if key.is_symbol("(")
        && tokens.get(3).is_some_and(|token| token.is_word("tuple"))
        && symbols(4, &["(", ")", ")"])
    {
        7
    } else {
        3
    };
    Some((clause, length))
}

/// Write a type the way the server prints it: no space before `(`, `)` or `,`,
/// none after `(`, one everywhere else.
fn render_type(tokens: &[(TokenKind, String)]) -> String {
    let mut rendered = String::new();
    let mut previous: Option<(TokenKind, &str)> = None;
    for (kind, text) in tokens {
        let tight = *kind == Symbol && matches!(text.as_str(), "(" | ")" | ",")
            || previous == Some((Symbol, "("))
            || (previous == Some((Symbol, "-")) && *kind == TokenKind::Number);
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

    /// Each row was probed on 26.8.58.3: the server accepts the table exactly when
    /// `accepted` says so.
    #[test]
    fn keys_follow_the_rules_the_server_applies() {
        for (declaration, accepted) in [
            (
                "(a UInt64, b UInt64) ORDER BY a PRIMARY KEY a SAMPLE BY a",
                true,
            ),
            ("(a UInt64) ORDER BY a SAMPLE BY a", true),
            ("(a UInt8) PRIMARY KEY a SAMPLE BY a", true),
            ("(a Bool) ORDER BY a SAMPLE BY a", true),
            ("(a UInt64, b UInt64) ORDER BY a SAMPLE BY b", false),
            (
                "(a UInt64, b UInt64) ORDER BY a PRIMARY KEY a SAMPLE BY b",
                false,
            ),
            ("(a UInt64) ORDER BY tuple() SAMPLE BY a", false),
            ("(a Int64) ORDER BY a SAMPLE BY a", false),
            ("(a UInt128) ORDER BY a SAMPLE BY a", false),
            ("(a String) ORDER BY a SAMPLE BY a", false),
            ("(a UInt64, b UInt64) ORDER BY a PRIMARY KEY a", true),
            ("(a UInt64, b UInt64) ORDER BY a PRIMARY KEY b", false),
            ("(a UInt64, b UInt64) ORDER BY tuple() PRIMARY KEY a", false),
            ("(a UInt64, b UInt64) PRIMARY KEY a PARTITION BY b", true),
            ("(a Nullable(UInt64)) ORDER BY a", false),
            (
                "(a UInt64, b Nullable(UInt64)) ORDER BY a PARTITION BY b",
                false,
            ),
            ("(a UInt64, b Nullable(UInt64)) ORDER BY a", true),
            ("(a Array(Nullable(UInt8))) ORDER BY a", false),
            ("(a LowCardinality(Nullable(String))) ORDER BY a", false),
            (
                "(a AggregateFunction(sum, UInt64)) ORDER BY tuple() PARTITION BY a",
                false,
            ),
            (
                "(a UInt64, b SimpleAggregateFunction(sum, UInt64)) ORDER BY a",
                true,
            ),
            ("(a SimpleAggregateFunction(sum, UInt64)) ORDER BY a", false),
            (
                "(a SimpleAggregateFunction(sum, UInt64), o UInt8) ORDER BY o PRIMARY KEY a",
                false,
            ),
            (
                "(a SimpleAggregateFunction(max, UInt64)) ORDER BY a SAMPLE BY a",
                false,
            ),
            (
                "(a SimpleAggregateFunction(sum, UInt64), o UInt8) ORDER BY o PARTITION BY a",
                true,
            ),
            (
                "(a SimpleAggregateFunction(sum, UInt64)) ORDER BY tuple() PARTITION BY a",
                true,
            ),
            (
                "(a Array(SimpleAggregateFunction(sum, UInt64))) ORDER BY a",
                true,
            ),
            (
                "(a Tuple(SimpleAggregateFunction(sum, UInt64), UInt8)) ORDER BY a",
                true,
            ),
            (
                "(a Map(String, SimpleAggregateFunction(sum, UInt64))) ORDER BY a",
                true,
            ),
            (
                "(a Array(SimpleAggregateFunction(sum, UInt64)), o UInt8) \
                 ORDER BY o PARTITION BY a",
                true,
            ),
            // An empty primary key keeps the sorting key and drops the sparse index.
            ("(a UInt8) ORDER BY a PRIMARY KEY tuple()", true),
            ("(a UInt8) PRIMARY KEY tuple()", true),
            ("(a UInt8) ORDER BY tuple() PRIMARY KEY tuple()", true),
            (
                "(a UInt8, b UInt8) ORDER BY a PRIMARY KEY tuple() PARTITION BY b",
                true,
            ),
            (
                "(a UInt8) ORDER BY a PRIMARY KEY tuple() SAMPLE BY a",
                false,
            ),
            ("(a UInt8) ORDER BY a PRIMARY KEY tuple", false),
            // The server reads `()` and `(tuple())` as `tuple()`, in either key clause.
            ("(a UInt8) ORDER BY a PRIMARY KEY ()", true),
            ("(a UInt8) ORDER BY a PRIMARY KEY (tuple())", true),
            ("(a UInt8) PRIMARY KEY ()", true),
            ("(a UInt8) PRIMARY KEY (tuple())", true),
            ("(a UInt8) ORDER BY ()", true),
            ("(a UInt8) ORDER BY (tuple())", true),
            ("(a UInt8) ORDER BY () PRIMARY KEY ()", true),
            ("(a UInt8, b UInt8) ORDER BY () PARTITION BY b", true),
            ("(a UInt8) ORDER BY a PRIMARY KEY () SAMPLE BY a", false),
            ("(a UInt8) ORDER BY a PRIMARY KEY (a)", false),
            ("(a UInt8) ORDER BY a PRIMARY KEY (tuple(a))", false),
            // A column may be named `tuple`, and the sorting key copies the primary key as
            // the column and not as an empty tuple.
            ("(tuple UInt64) PRIMARY KEY tuple", true),
            ("(tuple UInt64) ORDER BY tuple", true),
            ("(tuple UInt64) ORDER BY tuple PRIMARY KEY tuple", true),
            ("(`tuple` UInt64) PRIMARY KEY `tuple`", true),
            ("(tuple UInt64) ORDER BY tuple() PARTITION BY tuple", true),
            ("(tuple UInt64) PRIMARY KEY tuple() SAMPLE BY tuple", false),
            ("(a Tuple(Variant(UInt8, String))) ORDER BY a", false),
            ("(a Float64) ORDER BY a", true),
            ("(a Float64) ORDER BY tuple() PARTITION BY a", false),
            ("(a Array(Float64)) ORDER BY tuple() PARTITION BY a", true),
            ("(a Enum8('Nullable' = 1)) ORDER BY a", true),
            (
                "(a UInt64, d DateTime TTL d + INTERVAL 1 DAY) ORDER BY a",
                true,
            ),
            (
                "(a UInt64, d DateTime TTL d + INTERVAL 1 DAY) ORDER BY d",
                false,
            ),
            ("(a UInt64 CODEC(ZSTD(3)), d DateTime) ORDER BY a", true),
            (
                "(a UInt64, d DateTime TTL d + INTERVAL 1 DAY) ORDER BY a PARTITION BY d",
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
        assert_eq!(layout.key_columns, ["a"]);
    }

    #[test]
    fn the_layout_records_the_column_each_column_ttl_reads() {
        let layout = declared_layout(
            "(a UInt8, d DateTime, e DateTime, `v` UInt8 TTL d + INTERVAL 1 DAY, \
             w UInt8 TTL toDateTime(`e`) + toIntervalDay(2) COMMENT 'x') ORDER BY a",
            "MergeTree",
        )
        .unwrap();
        assert_eq!(
            layout.column_ttls,
            [
                ("v".to_owned(), "d".to_owned()),
                ("w".to_owned(), "e".to_owned())
            ]
        );
    }

    #[test]
    fn the_layout_names_every_key_column_once() {
        let layout = declared_layout(
            "(a UInt8, b UInt8, c UInt8, d UInt8) PARTITION BY b ORDER BY a PRIMARY KEY a SAMPLE BY a",
            "MergeTree",
        )
        .unwrap();
        assert_eq!(layout.key_columns, ["a", "b"]);
        let layout = declared_layout("(a UInt8) ORDER BY tuple()", "MergeTree").unwrap();
        assert_eq!(layout.key_columns, Vec::<String>::new());
    }

    #[test]
    fn signed_enum_column_types_round_trip_without_spaces() {
        let layout = declared_layout(
            "(e Enum8('error' = -1, 'ok' = 0), w Enum('a' = -200, 'b')) ENGINE = MergeTree ORDER BY tuple()",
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
            [
                ("e", "Enum8('error' = -1, 'ok' = 0)"),
                ("w", "Enum16('a' = -200, 'b' = -199)"),
            ]
        );
    }
}
