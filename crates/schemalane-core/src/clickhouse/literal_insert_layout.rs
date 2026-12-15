use std::collections::HashSet;

use super::{
    bootstrap::ProtocolUuid,
    history_definition::{Lexeme, LiveHistoryColumn, identifier_is, lexemes},
    scanner::TokenKind::{Number, StringLiteral, Symbol, Word},
};

#[derive(PartialEq, Eq)]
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
        if let [(Word, "COMMENT"), (StringLiteral, _), rest @ ..] = tail {
            tail = rest;
        }
        if declared.peek().is_some() {
            tail = tail.strip_prefix(&[(Symbol, ",")])?;
        }
    }

    let [
        (Symbol, ")"),
        (Word, "ENGINE"),
        (Symbol, "="),
        declared_engine,
        storage @ ..,
    ] = tail
    else {
        return None;
    };
    if !identifier_is(*declared_engine, engine) {
        return None;
    }
    let storage = match storage {
        [rest @ .., (Word, "COMMENT"), (StringLiteral, _)] => rest,
        _ => storage,
    };
    let storage = storage
        .strip_prefix(&[(Symbol, "("), (Symbol, ")")])
        .unwrap_or(storage);
    match engine {
        "Null" | "Log" | "TinyLog" | "StripeLog" => {
            storage.is_empty().then_some(PlainStorageOrder::NoOrder)
        }
        "MergeTree" => {
            let [(Word, "ORDER"), (Word, "BY"), order @ ..] = storage else {
                return None;
            };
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
            check_storage_settings(remaining)?;
            Some(key)
        }
        _ => None,
    }
}

fn check_storage_settings(mut tokens: &[Lexeme<'_>]) -> Option<()> {
    if tokens.is_empty() {
        return Some(());
    }
    tokens = tokens.strip_prefix(&[(Word, "SETTINGS")])?;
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
            "(value Int32 COMMENT 'identifier') ENGINE = MergeTree ORDER BY value"
        ));
        for unsupported in [
            "(value Int32, CONSTRAINT check_value CHECK value > 0) ENGINE = MergeTree ORDER BY value",
            "(value Int32, INDEX value_idx value TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY value",
            "(value Int32, PROJECTION extra (SELECT value)) ENGINE = MergeTree ORDER BY value",
            "(value Int32) ENGINE = MergeTree PARTITION BY value ORDER BY value",
            "(value Int32) ENGINE = MergeTree ORDER BY abs(value)",
            "(value Int32) ENGINE = MergeTree ORDER BY missing",
            "(value Int32) ENGINE = MergeTree ORDER BY value TTL date + INTERVAL 1 DAY",
            "(value Int32 DEFAULT 1) ENGINE = MergeTree ORDER BY value",
            "(value Int64) ENGINE = MergeTree ORDER BY value",
        ] {
            assert!(!prove(unsupported), "{unsupported}");
        }
        let memory = format!("{prefix} (value Int32) ENGINE = Memory");
        assert!(!proves_plain_insert_layout(
            &memory, "events", "changes", &uuid, "Memory", &columns,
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
