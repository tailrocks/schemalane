use std::collections::HashSet;

use super::{
    alter_policy::{check_column_clauses, simple_ttl_column},
    bootstrap::ProtocolUuid,
    history_definition::{Lexeme, LiveHistoryColumn, identifier_is, lexemes},
    scanner::TokenKind::{Number, QuotedIdentifier, StringLiteral, Symbol, Word},
    storage_settings::{SettingsClause, setting_is_admitted},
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
                [(Word, "tuple"), (Symbol, "("), (Symbol, ")"), rest @ ..]
                | [
                    (Symbol, "("),
                    (Word, "tuple"),
                    (Symbol, "("),
                    (Symbol, ")"),
                    (Symbol, ")"),
                    rest @ ..,
                ] => (PlainStorageOrder::Empty, rest),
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
    // A primary key may be empty: the table keeps its sorting key and drops the sparse index.
    // The server prints `PRIMARY KEY ()` as `tuple()`, and `PRIMARY KEY (tuple())` as written.
    if clause == "PRIMARY"
        && let Some(
            [(Word, "tuple"), (Symbol, "("), (Symbol, ")"), rest @ ..]
            | [
                (Symbol, "("),
                (Word, "tuple"),
                (Symbol, "("),
                (Symbol, ")"),
                (Symbol, ")"),
                rest @ ..,
            ],
        ) = tokens.get(2..)
    {
        return Some(rest);
    }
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
        let value = value.parse::<u64>().ok()?;
        if !setting_is_admitted(name, Some(value), SettingsClause::Create) || !seen.insert(*name) {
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
    use super::{
        LiveHistoryColumn, PlainStorageOrder, ProtocolUuid, proves_plain_insert_layout,
        verify_declaration,
    };
    use crate::clickhouse::history_definition::lexemes;

    /// The server prints each of these as shown (probed on 26.8.58.3).
    #[test]
    fn the_verifier_reads_the_empty_keys_the_server_persists() {
        let columns: Vec<LiveHistoryColumn> = serde_json::from_value(serde_json::json!([{
            "name": "a", "type": "UInt8", "default_type": "", "default_expression": "",
            "comment": "", "codec_expression": "", "ttl_expression": "",
        }]))
        .unwrap();
        for (keys, accepted) in [
            ("ORDER BY tuple()", true),
            ("ORDER BY (tuple())", true),
            ("PRIMARY KEY tuple() ORDER BY tuple()", true),
            ("PRIMARY KEY (tuple()) ORDER BY (tuple())", true),
            ("PRIMARY KEY (tuple()) ORDER BY `a`", true),
            ("PRIMARY KEY tuple() ORDER BY `a`", true),
            ("ORDER BY ()", false),
            ("PRIMARY KEY () ORDER BY tuple()", false),
            ("PRIMARY KEY (tuple() ORDER BY tuple()", false),
            ("ORDER BY (tuple(a))", false),
        ] {
            let text =
                format!("`a` UInt8) ENGINE = MergeTree {keys} SETTINGS index_granularity = 8192");
            let order = verify_declaration(&lexemes(&text).unwrap(), "MergeTree", &columns);
            assert_eq!(order.is_some(), accepted, "{keys}");
            if keys == "ORDER BY (tuple())" {
                assert!(order == Some(PlainStorageOrder::Empty));
            }
        }
    }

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
