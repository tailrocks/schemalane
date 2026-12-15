use std::collections::HashSet;

use super::{
    alter_policy::{check_column_clauses, simple_ttl_column},
    bootstrap::ProtocolUuid,
    history_definition::{Lexeme, LiveHistoryColumn, identifier_is, lexemes},
    marker_catalog::backquoted,
    scanner::{
        Scanner, TokenKind,
        TokenKind::{Number, QuotedIdentifier, StringLiteral, Symbol, Word},
    },
    sql_name::identifier,
};

#[derive(Clone, PartialEq, Eq)]
pub(super) enum PlainStorageOrder {
    NoOrder,
    Empty,
    Column(String),
}

#[cfg(test)]
fn proves_plain_insert_layout(
    sql: &str,
    database: &str,
    target: &str,
    uuid: &ProtocolUuid,
    engine: &str,
    columns: &[LiveHistoryColumn],
) -> bool {
    verify_plain_storage(sql, database, target, uuid, engine, columns).is_some()
}

/// Verify the persisted object, live columns and closed storage layout for a checked write.
pub(super) fn verify_plain_storage(
    sql: &str,
    database: &str,
    target: &str,
    uuid: &ProtocolUuid,
    engine: &str,
    columns: &[LiveHistoryColumn],
) -> Option<PlainStorageOrder> {
    let tokens = lexemes(sql).ok()?;
    let [
        (Word, "CREATE"),
        (Word, "TABLE"),
        db,
        (Symbol, "."),
        name,
        (Word, "UUID"),
        (StringLiteral, encoded_uuid),
        (Symbol, "("),
        rest @ ..,
    ] = tokens.as_slice()
    else {
        return None;
    };
    let uuid_from_statement =
        ProtocolUuid::parse(encoded_uuid.strip_prefix('\'')?.strip_suffix('\'')?).ok()?;
    if !identifier_is(*db, database)
        || !identifier_is(*name, target)
        || &uuid_from_statement != uuid
    {
        return None;
    }
    verify_declaration(rest, engine, columns)
}

/// Whether `lexeme` is the keyword `word`, whatever its case. Keywords reach the
/// verifier canonical from the server and as written from a migration file.
fn is_word((kind, text): Lexeme<'_>, word: &str) -> bool {
    kind == Word && text.eq_ignore_ascii_case(word)
}

/// Verify a table declaration that follows its opening parenthesis: the live columns in
/// order with closed column clauses, then the engine and a closed storage layout. The
/// post-write verifier applies it to the persisted `SHOW CREATE` text, and fresh preflight
/// applies it to the declaration a migration writes.
pub(super) fn verify_declaration(
    rest: &[Lexeme<'_>],
    engine: &str,
    columns: &[LiveHistoryColumn],
) -> Option<PlainStorageOrder> {
    let mut tail = rest;
    let mut declared = columns.iter().peekable();
    while let Some(column) = declared.next() {
        let [declared_name, remainder @ ..] = tail else {
            return None;
        };
        if !identifier_is(*declared_name, column.name()) || column.has_expression() {
            return None;
        }
        let kind = lexemes(column.type_name()).ok()?;
        tail = remainder.strip_prefix(kind.as_slice())?;
        let (clauses, rest) = take_column_clauses(tail)?;
        if !check_column_clauses(clauses, Some(columns)) {
            return None;
        }
        tail = rest;
        if declared.peek().is_some() {
            tail = tail.strip_prefix(&[(Symbol, ",")])?;
        }
    }

    let tail = check_table_declarations(tail)?;
    let [
        (Symbol, ")"),
        engine_keyword,
        (Symbol, "="),
        declared_engine,
        storage @ ..,
    ] = tail
    else {
        return None;
    };
    if !is_word(*engine_keyword, "ENGINE") || !identifier_is(*declared_engine, engine) {
        return None;
    }
    let storage = match storage {
        [rest @ .., comment, (StringLiteral, _)] if is_word(*comment, "COMMENT") => rest,
        _ => storage,
    };
    let storage = storage
        .strip_prefix(&[(Symbol, "("), (Symbol, ")")])
        .unwrap_or(storage);
    match engine {
        "Memory" | "Null" | "Log" | "TinyLog" | "StripeLog" => {
            storage.is_empty().then_some(PlainStorageOrder::NoOrder)
        }
        engine if engine.ends_with("MergeTree") => {
            let storage = take_optional_simple_key(storage, "PARTITION", "BY", columns)?;
            let storage = take_optional_simple_key(storage, "PRIMARY", "KEY", columns)?;
            let [order_keyword, by_keyword, order @ ..] = storage else {
                return None;
            };
            if !is_word(*order_keyword, "ORDER") || !is_word(*by_keyword, "BY") {
                return None;
            }
            let (key, remaining) = match order {
                [(Word, "tuple"), (Symbol, "("), (Symbol, ")"), rest @ ..] => {
                    (PlainStorageOrder::Empty, rest)
                }
                [key, rest @ ..] => {
                    let column = columns
                        .iter()
                        .find(|column| identifier_is(*key, column.name()))?;
                    (PlainStorageOrder::Column(column.name().to_owned()), rest)
                }
                _ => return None,
            };
            let remaining = take_optional_simple_key(remaining, "PRIMARY", "KEY", columns)?;
            let remaining = take_optional_simple_key(remaining, "SAMPLE", "BY", columns)?;
            let remaining = check_storage_ttl(remaining, columns)?;
            check_storage_settings(remaining)?;
            Some(key)
        }
        _ => None,
    }
}

/// The columns and sorting layout a migration's own table declaration will persist.
pub(super) struct DeclaredLayout {
    pub(super) columns: Vec<LiveHistoryColumn>,
    pub(super) order: PlainStorageOrder,
}

/// Judge a table declaration as a migration writes it, `(columns) ENGINE ...`, by the grammar
/// that verifies the declaration the server persists. Identifiers are back-quoted and the
/// parts the server fills in are supplied first: the `=` after `ENGINE`, and for a
/// declaration without an engine the pinned default `MergeTree ORDER BY tuple()`. `engine`
/// is the engine the declaration names, or that default. `None` means the post-write
/// verifier would reject the table.
pub(super) fn declared_layout(declaration: &str, engine: &str) -> Option<DeclaredLayout> {
    let mut scanner = Scanner::new(declaration);
    let mut tokens: Vec<(TokenKind, String)> = Vec::new();
    let mut names: Vec<Option<String>> = Vec::new();
    let (mut depth, mut engine_pending, mut named_engine) = (0usize, false, false);
    let mut columns_end = None;
    while let Some(token) = scanner.next_token().ok()? {
        let text = &declaration[token.range.clone()];
        if std::mem::take(&mut engine_pending) && !(token.kind == Symbol && text == "=") {
            tokens.push((Symbol, "=".to_owned()));
            names.push(None);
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
            tokens.push((QuotedIdentifier, backquoted(&name)));
            names.push(Some(name));
        } else {
            tokens.push((token.kind, text.to_owned()));
            names.push(None);
        }
    }
    supply_defaults(&mut tokens, columns_end?, named_engine, engine)?;
    let tokens: Vec<Lexeme<'_>> = tokens
        .iter()
        .map(|(kind, text)| (*kind, text.as_str()))
        .collect();
    if tokens.first() != Some(&(Symbol, "(")) {
        return None;
    }
    let mut columns = Vec::new();
    let mut index = 1;
    loop {
        let (name_kind, name_text) = *tokens.get(index)?;
        if !matches!(name_kind, Word | QuotedIdentifier) {
            return None;
        }
        let name = names[index].clone().unwrap_or_else(|| name_text.to_owned());
        let (mut end, mut level, mut type_end) = (index + 1, 0usize, None);
        loop {
            let (kind, text) = *tokens.get(end)?;
            match (kind, text) {
                (Symbol, "(" | "[") => level += 1,
                (Symbol, ")" | "]") if level > 0 => level -= 1,
                (Symbol, "," | ")") if level == 0 => break,
                (Word, clause)
                    if level == 0
                        && type_end.is_none()
                        && ["CODEC", "COMMENT", "TTL"]
                            .iter()
                            .any(|word| clause.eq_ignore_ascii_case(word)) =>
                {
                    type_end = Some(end);
                }
                _ => {}
            }
            end += 1;
        }
        let type_tokens = &tokens[index + 1..type_end.unwrap_or(end)];
        if type_tokens.is_empty() {
            return None;
        }
        columns.push(LiveHistoryColumn::new(name, render_type(type_tokens)));
        if tokens[end] == (Symbol, ")") {
            break;
        }
        index = end + 1;
    }
    let order = verify_declaration(&tokens[1..], engine, &columns)?;
    Some(DeclaredLayout { columns, order })
}

/// Write the parts of a declaration the server fills in the way it persists them: an
/// omitted engine becomes `ENGINE = MergeTree`, and a `MergeTree` table without `ORDER BY`
/// gets its primary key, or an empty `tuple()` when it has none, after any `PARTITION BY`.
fn supply_defaults(
    tokens: &mut Vec<(TokenKind, String)>,
    columns_end: usize,
    named_engine: bool,
    engine: &str,
) -> Option<()> {
    let word = |text: &str| (Word, text.to_owned());
    let symbol = |text: &str| (Symbol, text.to_owned());
    let is_word = |token: Option<&(TokenKind, String)>, expected: &str| {
        token.is_some_and(|(kind, text)| *kind == Word && text.eq_ignore_ascii_case(expected))
    };
    let engine_at = columns_end + 1;
    if !named_engine {
        tokens.splice(
            engine_at..engine_at,
            [word("ENGINE"), symbol("="), word("MergeTree")],
        );
    }
    if !engine.ends_with("MergeTree") {
        return Some(());
    }
    let mut tail = engine_at + 3;
    if tokens.get(tail).map(|(_, text)| text.as_str()) == Some("(")
        && tokens.get(tail + 1).map(|(_, text)| text.as_str()) == Some(")")
    {
        tail += 2;
    }
    let find = |keyword: &str| {
        tokens[tail.min(tokens.len())..]
            .iter()
            .position(|(kind, text)| *kind == Word && text.eq_ignore_ascii_case(keyword))
            .map(|offset| tail + offset)
    };
    if find("ORDER").is_some() {
        return Some(());
    }
    if let Some(primary) = find("PRIMARY") {
        let key = tokens.get(primary + 2)?.clone();
        tokens.splice(primary + 3..primary + 3, [word("ORDER"), word("BY"), key]);
    } else {
        let order_at = tail
            + if is_word(tokens.get(tail), "PARTITION") {
                3
            } else {
                0
            };
        let at = order_at.min(tokens.len());
        tokens.splice(
            at..at,
            [
                word("ORDER"),
                word("BY"),
                word("tuple"),
                symbol("("),
                symbol(")"),
            ],
        );
    }
    Some(())
}

/// Write a type the way the server prints it: no space before `(`, `)` or `,`,
/// none after `(`, one everywhere else.
fn render_type(tokens: &[Lexeme<'_>]) -> String {
    let mut rendered = String::new();
    let mut previous = None;
    for &(kind, text) in tokens {
        let tight =
            kind == Symbol && matches!(text, "(" | ")" | ",") || previous == Some((Symbol, "("));
        if previous.is_some() && !tight {
            rendered.push(' ');
        }
        rendered.push_str(text);
        previous = Some((kind, text));
    }
    rendered
}

fn take_optional_simple_key<'a, 'sql>(
    tokens: &'a [Lexeme<'sql>],
    clause: &str,
    separator: &str,
    columns: &[LiveHistoryColumn],
) -> Option<&'a [Lexeme<'sql>]> {
    if !tokens.first().is_some_and(|token| is_word(*token, clause)) {
        return Some(tokens);
    }
    if !tokens
        .get(1)
        .is_some_and(|token| is_word(*token, separator))
    {
        return None;
    }
    let key = tokens.get(2)?;
    columns
        .iter()
        .any(|column| identifier_is(*key, column.name()))
        .then_some(&tokens[3..])
}

fn take_column_clauses<'a, 'sql>(
    tokens: &'a [Lexeme<'sql>],
) -> Option<(&'a [Lexeme<'sql>], &'a [Lexeme<'sql>])> {
    let mut depth = 0usize;
    for (index, (kind, text)) in tokens.iter().enumerate() {
        if *kind != Symbol {
            continue;
        }
        match *text {
            "(" | "[" => depth += 1,
            ")" | "]" if depth > 0 => depth -= 1,
            ")" | "," if depth == 0 => return Some((&tokens[..index], &tokens[index..])),
            _ => {}
        }
    }
    None
}

fn check_table_declarations<'a, 'sql>(
    mut tokens: &'a [Lexeme<'sql>],
) -> Option<&'a [Lexeme<'sql>]> {
    while tokens.first() == Some(&(Symbol, ",")) {
        let (declaration, rest) = take_table_declaration(&tokens[1..])?;
        match declaration.first() {
            Some((Word, "INDEX")) => check_index_declaration(declaration)?,
            Some((Word, "PROJECTION")) => check_projection_declaration(declaration)?,
            _ => return None,
        }
        tokens = rest;
    }
    Some(tokens)
}

fn take_table_declaration<'a, 'sql>(
    tokens: &'a [Lexeme<'sql>],
) -> Option<(&'a [Lexeme<'sql>], &'a [Lexeme<'sql>])> {
    let mut depth = 0usize;
    for (index, (kind, text)) in tokens.iter().enumerate() {
        if *kind != Symbol {
            continue;
        }
        match *text {
            "(" | "[" => depth += 1,
            ")" | "]" if depth > 0 => depth -= 1,
            ")" => return Some((&tokens[..index], &tokens[index..])),
            "," if depth == 0 => return Some((&tokens[..index], &tokens[index..])),
            _ => {}
        }
    }
    None
}

pub(super) fn check_index_declaration(declaration: &[Lexeme<'_>]) -> Option<()> {
    if !matches!(declaration.get(1), Some((Word | QuotedIdentifier, _))) {
        return None;
    }
    let mut depth = 0usize;
    let mut kind = None;
    let mut granularity = None;
    for (index, (token, text)) in declaration.iter().enumerate().skip(2) {
        match (*token, *text) {
            (Symbol, "(" | "[") => depth += 1,
            (Symbol, ")" | "]") => depth = depth.checked_sub(1)?,
            (Word, text)
                if depth == 0 && granularity.is_none() && text.eq_ignore_ascii_case("TYPE") =>
            {
                kind = Some(index);
            }
            (Word, text)
                if depth == 0
                    && kind.is_some()
                    && granularity.is_none()
                    && text.eq_ignore_ascii_case("GRANULARITY") =>
            {
                granularity = Some(index);
            }
            _ => {}
        }
    }
    let kind = kind.filter(|index| *index == 3)?;
    let granularity = granularity.filter(|index| *index > kind + 1)?;
    if depth != 0
        || granularity + 2 != declaration.len()
        || !matches!(
            declaration.get(kind + 1),
            Some((Word | QuotedIdentifier, _))
        )
        || !matches!(declaration.last(), Some((Number, value)) if value.parse::<u64>().is_ok())
    {
        return None;
    }
    let mut arguments = 0usize;
    for (token, text) in &declaration[kind + 2..granularity] {
        match (*token, *text) {
            (Symbol, "(") => arguments += 1,
            (Symbol, ")") => arguments = arguments.checked_sub(1)?,
            _ if arguments > 0 => {}
            _ => return None,
        }
    }
    (arguments == 0).then_some(())
}

pub(super) fn check_projection_declaration(declaration: &[Lexeme<'_>]) -> Option<()> {
    if declaration.len() < 6
        || !matches!(declaration.get(1), Some((Word | QuotedIdentifier, _)))
        || declaration.get(2) != Some(&(Symbol, "("))
        || !matches!(declaration.get(3), Some((Word, text)) if text.eq_ignore_ascii_case("SELECT"))
        || declaration.last() != Some(&(Symbol, ")"))
    {
        return None;
    }
    let mut depth = 0usize;
    for (token, text) in &declaration[2..] {
        match (*token, *text) {
            (Symbol, "(") => depth += 1,
            (Symbol, ")") => depth = depth.checked_sub(1)?,
            _ => {}
        }
    }
    if depth != 0 {
        return None;
    }
    let mut body = &declaration[4..declaration.len() - 1];
    if let Some((index, _)) = body
        .iter()
        .enumerate()
        .find(|(_, (kind, text))| *kind == Word && text.eq_ignore_ascii_case("ORDER"))
    {
        if index + 3 != body.len()
            || !body[index + 1].1.eq_ignore_ascii_case("BY")
            || !matches!(body[index + 2].0, Word | QuotedIdentifier)
        {
            return None;
        }
        body = &body[..index];
    }
    let mut identifier = true;
    for (kind, text) in body {
        if identifier {
            if !matches!(kind, Word | QuotedIdentifier) {
                return None;
            }
        } else if *text != "," {
            return None;
        }
        identifier = !identifier;
    }
    (!body.is_empty() && !identifier).then_some(())
}

fn check_storage_ttl<'a, 'sql>(
    tokens: &'a [Lexeme<'sql>],
    columns: &[LiveHistoryColumn],
) -> Option<&'a [Lexeme<'sql>]> {
    let Some((ttl, after)) = tokens.split_first() else {
        return Some(tokens);
    };
    if !is_word(*ttl, "TTL") {
        return Some(tokens);
    }
    let end = after
        .iter()
        .position(|token| is_word(*token, "SETTINGS"))
        .unwrap_or(after.len());
    let column = simple_ttl_column(&after[..end])?;
    if !columns
        .iter()
        .any(|candidate| identifier_is(column, candidate.name()))
    {
        return None;
    }
    Some(&after[end..])
}

fn check_storage_settings(mut tokens: &[Lexeme<'_>]) -> Option<()> {
    if tokens.is_empty() {
        return Some(());
    }
    let [settings, rest @ ..] = tokens else {
        return None;
    };
    if !is_word(*settings, "SETTINGS") {
        return None;
    }
    tokens = rest;
    let mut seen = HashSet::new();
    loop {
        let [(Word, name), (Symbol, "="), (Number, value), rest @ ..] = tokens else {
            return None;
        };
        if !matches!(
            *name,
            "index_granularity"
                | "number_of_free_entries_in_pool_to_execute_mutation"
                | "non_replicated_deduplication_window"
                | "fsync_after_insert"
                | "fsync_part_directory"
                | "min_rows_to_fsync_after_merge"
        ) || !seen.insert(*name)
            || value.parse::<u64>().ok().is_none()
        {
            return None;
        }
        if rest.is_empty() {
            return Some(());
        }
        tokens = rest.strip_prefix(&[(Symbol, ",")])?;
    }
}

#[cfg(test)]
mod tests {
    use super::{LiveHistoryColumn, ProtocolUuid, proves_plain_insert_layout};

    #[test]
    fn column_ttl_references_resolve_against_all_live_columns() {
        let uuid = ProtocolUuid::parse("851b95f7-4867-40fc-8108-f8960f468233").unwrap();
        let columns: Vec<LiveHistoryColumn> = serde_json::from_value(serde_json::json!([
            {
                "name": "ts", "type": "DateTime", "default_type": "", "default_expression": "",
                "comment": "", "codec_expression": "", "ttl_expression": "",
            },
            {
                "name": "value", "type": "UInt64", "default_type": "", "default_expression": "",
                "comment": "", "codec_expression": "", "ttl_expression": "ts + INTERVAL 1 DAY",
            },
        ]))
        .unwrap();
        for definition in [
            "(ts DateTime, value UInt64 TTL ts + INTERVAL 1 DAY)",
            "(ts DateTime, value UInt64 TTL toDateTime(ts) + toIntervalDay(1))",
            "(`ts` DateTime, `value` UInt64 TTL `ts` + INTERVAL 1 DAY)",
        ] {
            let sql = format!(
                "CREATE TABLE `events`.`changes` UUID '851b95f7-4867-40fc-8108-f8960f468233' \
                 {definition} ENGINE = MergeTree ORDER BY ts"
            );
            assert!(
                proves_plain_insert_layout(&sql, "events", "changes", &uuid, "MergeTree", &columns,),
                "{definition}"
            );
        }
        let sql = "CREATE TABLE `events`.`changes` UUID '851b95f7-4867-40fc-8108-f8960f468233' \
             (ts DateTime, value UInt64 TTL missing + INTERVAL 1 DAY) \
             ENGINE = MergeTree ORDER BY ts";
        assert!(!proves_plain_insert_layout(
            sql,
            "events",
            "changes",
            &uuid,
            "MergeTree",
            &columns,
        ));
    }

    #[test]
    fn verifies_exact_identity_and_refuses_stored_write_expressions() {
        let uuid = ProtocolUuid::parse("851b95f7-4867-40fc-8108-f8960f468233").unwrap();
        let columns: Vec<LiveHistoryColumn> = serde_json::from_value(serde_json::json!([{
            "name": "value", "type": "Int32", "default_type": "", "default_expression": "",
            "comment": "", "codec_expression": "", "ttl_expression": "",
        }]))
        .unwrap();
        let prefix = "CREATE TABLE `events`.`changes` UUID '851b95f7-4867-40fc-8108-f8960f468233'";
        let prove = |columns_and_storage| {
            let sql = format!("{prefix} {columns_and_storage}");
            proves_plain_insert_layout(&sql, "events", "changes", &uuid, "MergeTree", &columns)
        };
        assert!(prove(
            "(`value` Int32) ENGINE = MergeTree ORDER BY value SETTINGS index_granularity = 8192, non_replicated_deduplication_window = 100"
        ));
        assert!(prove(
            "(value Int32) ENGINE = MergeTree ORDER BY value SETTINGS number_of_free_entries_in_pool_to_execute_mutation = 0, fsync_after_insert = 1, fsync_part_directory = 1, min_rows_to_fsync_after_merge = 1"
        ));
        assert!(prove(
            "(value Int32) ENGINE = MergeTree ORDER BY value SETTINGS index_granularity = 8192 COMMENT 'Owner''s events'"
        ));
        assert!(prove(
            "(value Int32) ENGINE = MergeTree PARTITION BY value PRIMARY KEY value ORDER BY value SAMPLE BY value"
        ));
        assert!(prove(
            "(value Int32 COMMENT 'identifier') ENGINE = MergeTree ORDER BY value"
        ));
        assert!(prove(
            "(value Int32, INDEX value_idx value TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY value"
        ));
        assert!(prove(
            "(value Int32, INDEX value_idx value TYPE bloom_filter(0.01) GRANULARITY 1, PROJECTION extra (SELECT value ORDER BY value)) ENGINE = MergeTree ORDER BY value"
        ));
        assert!(prove(
            "(value Int32 CODEC(ZSTD)) ENGINE = MergeTree ORDER BY value TTL value + INTERVAL 1 DAY"
        ));
        assert!(prove(
            "(value Int32 COMMENT 'identifier' CODEC(ZSTD(1)) TTL toDateTime(value) + toIntervalYear(100), INDEX value_idx value TYPE minmax GRANULARITY 1, PROJECTION extra (SELECT value)) ENGINE = MergeTree ORDER BY value TTL toDateTime(value) + toIntervalYear(100) SETTINGS index_granularity = 8192 COMMENT 'Owner''s events'"
        ));
        for unsupported in [
            "(value Int32, INDEX secret_index dictGetUInt64('outside.secret', 'value', 1) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY value",
            "(value Int32, PROJECTION secret_projection (SELECT dictGetUInt64('outside.secret', 'value', 1) AS value)) ENGINE = MergeTree ORDER BY value",
            "(value Int32, CONSTRAINT check_value CHECK value > 0) ENGINE = MergeTree ORDER BY value",
            "(value Int32) ENGINE = MergeTree ORDER BY abs(value)",
            "(value Int32) ENGINE = MergeTree ORDER BY missing",
            "(value Int32) ENGINE = MergeTree ORDER BY value TTL date + INTERVAL 1 DAY",
            "(value Int32) ENGINE = MergeTree ORDER BY value TTL toDate(value) + INTERVAL 1 DAY",
            "(value Int32) ENGINE = MergeTree ORDER BY value TTL value + INTERVAL 1 DAY DELETE",
            "(value Int32) ENGINE = MergeTree ORDER BY value TTL value + INTERVAL 1 DAY, value + INTERVAL 2 DAY",
            "(value Int32 CODEC(LZ4)) ENGINE = MergeTree ORDER BY value",
            "(value Int32 CODEC(ZSTD(level))) ENGINE = MergeTree ORDER BY value",
            "(value Int32 CODEC(ZSTD) CODEC(ZSTD)) ENGINE = MergeTree ORDER BY value",
            "(value Int32 TTL other + toIntervalDay(1)) ENGINE = MergeTree ORDER BY value",
            "(value Int32 TTL toDate(value) + toIntervalDay(1)) ENGINE = MergeTree ORDER BY value",
            "(value Int32 COMMENT 'a' COMMENT 'b') ENGINE = MergeTree ORDER BY value",
            "(value Int32 CODEC ZSTD) ENGINE = MergeTree ORDER BY value",
            "(value Int32 DEFAULT 1) ENGINE = MergeTree ORDER BY value",
            "(value Int64) ENGINE = MergeTree ORDER BY value",
        ] {
            assert!(!prove(unsupported), "{unsupported}");
        }
        let memory = format!("{prefix} (value Int32) ENGINE = Memory");
        assert!(proves_plain_insert_layout(
            &memory, "events", "changes", &uuid, "Memory", &columns,
        ));
        let replacing =
            format!("{prefix} (value Int32) ENGINE = ReplacingMergeTree ORDER BY value");
        assert!(proves_plain_insert_layout(
            &replacing,
            "events",
            "changes",
            &uuid,
            "ReplacingMergeTree",
            &columns,
        ));
        let log = format!("{prefix} (value Int32) ENGINE = Log");
        assert!(proves_plain_insert_layout(
            &log, "events", "changes", &uuid, "Log", &columns,
        ));
        let quoted_null = format!("{prefix} (value Int32) ENGINE = `Null`");
        assert!(proves_plain_insert_layout(
            &quoted_null,
            "events",
            "changes",
            &uuid,
            "Null",
            &columns,
        ));
        assert!(prove(
            "(`value` Int32) ENGINE = `MergeTree` ORDER BY value SETTINGS index_granularity = 8192"
        ));
        let wrong_uuid = ProtocolUuid::parse("795d1180-e51c-4d1a-8396-eb181f34bf63").unwrap();
        let sql = format!("{prefix} (value Int32) ENGINE = MergeTree ORDER BY tuple()");
        assert!(!proves_plain_insert_layout(
            &sql,
            "events",
            "changes",
            &wrong_uuid,
            "MergeTree",
            &columns
        ));
    }
}
