use std::collections::HashSet;

use serde::Deserialize;

use super::{
    bootstrap::ProtocolUuid,
    marker_catalog::backquoted,
    scanner::{ScanError, Scanner, TokenKind},
};

const COLUMNS: &str = "(installed_rank Int32, version Nullable(String), \
    description String, type String, script String, checksum Nullable(Int32), \
    installed_by String, installed_on DateTime64(3, 'UTC') DEFAULT now64(3), \
    execution_time Int32, success Bool)";

const COLUMN_NAMES: &[&str] = &[
    "installed_rank",
    "version",
    "description",
    "type",
    "script",
    "checksum",
    "installed_by",
    "installed_on",
    "execution_time",
    "success",
];

pub(super) fn history_column_names() -> &'static [&'static str] {
    COLUMN_NAMES
}

const COLUMN_TYPES: &[&str] = &[
    "Int32",
    "Nullable(String)",
    "String",
    "String",
    "String",
    "Nullable(Int32)",
    "String",
    "DateTime64(3, 'UTC')",
    "Int32",
    "Bool",
];

pub(super) type Lexeme<'a> = (TokenKind, &'a str);

#[derive(Debug, thiserror::Error)]
pub(super) enum HistoryDefinitionError {
    #[error("malformed ClickHouse history definition")]
    Lexical(#[from] ScanError),
    #[error("the ClickHouse history definition names a different object")]
    Target,
    #[error("the ClickHouse history definition is missing a valid table UUID")]
    Uuid,
    #[error("the ClickHouse history table has an unexpected column layout")]
    Columns,
    #[error("the ClickHouse history table requires the MergeTree engine")]
    Engine,
    #[error(
        "the ClickHouse history table requires installed_rank ordering without partitioning or sampling"
    )]
    Ordering,
    #[error("the ClickHouse history table has a table or column TTL")]
    Ttl,
    #[error("the ClickHouse history table has missing or unsupported storage settings")]
    Settings,
    #[error("the live ClickHouse history table is missing or its UUID or engine changed")]
    LiveIdentity,
}

pub(super) struct PersistedHistoryDefinition {
    comment: Option<String>,
    table_uuid: ProtocolUuid,
}

impl PersistedHistoryDefinition {
    pub(super) fn table_uuid(&self) -> &ProtocolUuid {
        &self.table_uuid
    }
}

#[derive(Deserialize)]
pub(super) struct LiveHistoryTable {
    table_uuid: String,
    engine: String,
    sorting_key: String,
    primary_key: String,
    partition_key: String,
    sampling_key: String,
}

#[derive(Clone, Deserialize, PartialEq, Eq)]
pub(super) struct LiveHistoryColumn {
    name: String,
    #[serde(rename = "type")]
    type_name: String,
    default_type: String,
    default_expression: String,
    comment: String,
    codec_expression: String,
    ttl_expression: String,
}

impl LiveHistoryColumn {
    pub(super) fn new(name: String, type_name: String) -> Self {
        Self {
            name,
            type_name,
            default_type: String::new(),
            default_expression: String::new(),
            comment: String::new(),
            codec_expression: String::new(),
            ttl_expression: String::new(),
        }
    }

    pub(super) fn name(&self) -> &str {
        &self.name
    }

    pub(super) fn type_name(&self) -> &str {
        &self.type_name
    }

    pub(super) fn has_expression(&self) -> bool {
        !self.default_type.is_empty() || !self.default_expression.is_empty()
    }
}

pub(super) struct VerifiedHistoryTable(PersistedHistoryDefinition);

pub(super) struct VerifiedHistoryLayout(ProtocolUuid, pub(super) Option<String>);

impl PersistedHistoryDefinition {
    pub(super) fn verify_live_table(
        self,
        tables: &[LiveHistoryTable],
    ) -> Result<VerifiedHistoryTable, HistoryDefinitionError> {
        let [table] = tables else {
            return Err(HistoryDefinitionError::LiveIdentity);
        };
        if table.engine != "MergeTree" || table.table_uuid != self.table_uuid().as_str() {
            return Err(HistoryDefinitionError::LiveIdentity);
        }
        if !table.partition_key.is_empty()
            || !table.sampling_key.is_empty()
            || !is_rank_key(&table.sorting_key)?
            || !is_rank_key(&table.primary_key)?
        {
            return Err(HistoryDefinitionError::Ordering);
        }
        Ok(VerifiedHistoryTable(self))
    }
}

impl VerifiedHistoryTable {
    pub(super) fn verify_columns(
        self,
        columns: &[LiveHistoryColumn],
    ) -> Result<VerifiedHistoryLayout, HistoryDefinitionError> {
        if columns.len() != COLUMN_NAMES.len() {
            return Err(HistoryDefinitionError::Columns);
        }
        for ((column, name), type_name) in columns.iter().zip(COLUMN_NAMES).zip(COLUMN_TYPES) {
            if !column.ttl_expression.is_empty() {
                return Err(HistoryDefinitionError::Ttl);
            }
            let (default_type, default_expression) = if *name == "installed_on" {
                ("DEFAULT", "now64(3)")
            } else {
                ("", "")
            };
            if column.name != *name
                || lexemes(&column.type_name)? != lexemes(type_name)?
                || column.default_type != default_type
                || lexemes(&column.default_expression)? != lexemes(default_expression)?
                || !column.comment.is_empty()
                || !column.codec_expression.is_empty()
            {
                return Err(HistoryDefinitionError::Columns);
            }
        }
        Ok(VerifiedHistoryLayout(self.0.table_uuid, self.0.comment))
    }
}

impl VerifiedHistoryLayout {
    pub(super) fn table_uuid(&self) -> &ProtocolUuid {
        &self.0
    }
}

fn is_rank_key(expression: &str) -> Result<bool, ScanError> {
    let tokens = lexemes(expression)?;
    Ok(matches!(after_rank_key(&tokens), Some([])))
}

pub(super) fn parse_history_definition(
    statement: &str,
    database: &str,
    table: &str,
) -> Result<PersistedHistoryDefinition, HistoryDefinitionError> {
    use TokenKind::{StringLiteral, Symbol, Word};

    let tokens = lexemes(statement)?;
    let [
        (Word, "CREATE"),
        (Word, "TABLE"),
        db,
        (Symbol, "."),
        name,
        rest @ ..,
    ] = tokens.as_slice()
    else {
        return Err(HistoryDefinitionError::Target);
    };
    if !identifier_is(*db, database) || !identifier_is(*name, table) {
        return Err(HistoryDefinitionError::Target);
    }
    let [(Word, "UUID"), (StringLiteral, quoted_uuid), rest @ ..] = rest else {
        return Err(HistoryDefinitionError::Uuid);
    };
    let table_uuid = quoted_uuid
        .strip_prefix('\'')
        .and_then(|text| text.strip_suffix('\''))
        .and_then(|text| ProtocolUuid::parse(text).ok())
        .ok_or(HistoryDefinitionError::Uuid)?;

    if rest
        .iter()
        .any(|(kind, text)| *kind == Word && text.eq_ignore_ascii_case("ttl"))
    {
        return Err(HistoryDefinitionError::Ttl);
    }
    let expected_columns = lexemes(COLUMNS)?;
    let rest = rest
        .split_at_checked(expected_columns.len())
        .filter(|(actual, _)| {
            actual
                .iter()
                .zip(&expected_columns)
                .all(|(actual, expected)| {
                    *actual == *expected
                        || (expected.0 == Word
                            && COLUMN_NAMES.contains(&expected.1)
                            && identifier_is(*actual, expected.1))
                })
        })
        .map(|(_, rest)| rest)
        .ok_or(HistoryDefinitionError::Columns)?;

    let [
        (Word, "ENGINE"),
        (Symbol, "="),
        (Word, "MergeTree"),
        rest @ ..,
    ] = rest
    else {
        return Err(HistoryDefinitionError::Engine);
    };
    let rest = match rest {
        [(Symbol, "("), (Symbol, ")"), tail @ ..] => tail,
        _ => rest,
    };
    let rest = if let [(Word, "PRIMARY"), (Word, "KEY"), tail @ ..] = rest {
        after_rank_key(tail).ok_or(HistoryDefinitionError::Ordering)?
    } else {
        rest
    };
    let [(Word, "ORDER"), (Word, "BY"), rest @ ..] = rest else {
        return Err(HistoryDefinitionError::Ordering);
    };
    let rest = after_rank_key(rest).ok_or(HistoryDefinitionError::Ordering)?;
    let [(Word, "SETTINGS"), rest @ ..] = rest else {
        return Err(HistoryDefinitionError::Settings);
    };
    check_settings(rest).ok_or(HistoryDefinitionError::Settings)?;
    let comment = match tokens.as_slice() {
        [.., (Word, "COMMENT"), (StringLiteral, text)] => {
            Some(text.trim_matches(char::from(39)).to_owned())
        }
        _ => None,
    };
    Ok(PersistedHistoryDefinition {
        comment,
        table_uuid,
    })
}

fn after_rank_key<'a, 'sql>(tokens: &'a [Lexeme<'sql>]) -> Option<&'a [Lexeme<'sql>]> {
    use TokenKind::{Symbol, Word};

    match tokens {
        [
            (Word, "tuple"),
            (Symbol, "("),
            rank,
            (Symbol, ")"),
            rest @ ..,
        ]
        | [(Symbol, "("), rank, (Symbol, ")"), rest @ ..]
        | [rank, rest @ ..]
            if identifier_is(*rank, "installed_rank") =>
        {
            Some(rest)
        }
        _ => None,
    }
}

fn check_settings(mut tokens: &[Lexeme<'_>]) -> Option<()> {
    use TokenKind::{Number, QuotedIdentifier, StringLiteral, Symbol, Word};

    let mut seen = HashSet::new();
    loop {
        let [(kind, name), (Symbol, "="), (value_kind, value), rest @ ..] = tokens else {
            return None;
        };
        let name = match kind {
            Word => *name,
            QuotedIdentifier => name.strip_prefix('`')?.strip_suffix('`')?,
            _ => return None,
        };
        if !seen.insert(name) {
            return None;
        }
        let valid = match name {
            "fsync_after_insert" | "fsync_part_directory" => {
                matches!(
                    (*value_kind, *value),
                    (Number, "1") | (Word, "true") | (StringLiteral, "'1'")
                ) || (*value_kind == StringLiteral && value.eq_ignore_ascii_case("'true'"))
            }
            "min_rows_to_fsync_after_merge" => matches!(
                (*value_kind, *value),
                (Number, "1") | (StringLiteral, "'1'")
            ),
            "number_of_free_entries_in_pool_to_execute_mutation" => {
                matches!(
                    (*value_kind, *value),
                    (Number, "0") | (StringLiteral, "'0'")
                )
            }
            // ClickHouse persists this immutable setting even when CREATE omits it.
            "index_granularity" => {
                *value_kind == Number && value.parse::<u64>().is_ok_and(|value| value > 0)
            }
            _ => false,
        };
        if !valid {
            return None;
        }
        match rest {
            [(Symbol, ","), rest @ ..] => tokens = rest,
            [] | [(Word, "COMMENT"), (StringLiteral, _)] => break,
            _ => return None,
        }
    }
    [
        "fsync_after_insert",
        "fsync_part_directory",
        "min_rows_to_fsync_after_merge",
        "number_of_free_entries_in_pool_to_execute_mutation",
    ]
    .iter()
    .all(|name| seen.contains(name))
    .then_some(())
}

pub(super) fn identifier_is((kind, text): Lexeme<'_>, name: &str) -> bool {
    (kind == TokenKind::Word && text == name)
        || (kind == TokenKind::QuotedIdentifier && text == backquoted(name))
}

pub(super) fn lexemes(source: &str) -> Result<Vec<Lexeme<'_>>, ScanError> {
    let mut scanner = Scanner::new(source);
    let mut tokens = Vec::new();
    while let Some(token) = scanner.next_token()? {
        tokens.push((token.kind, &source[token.range]));
    }
    Ok(tokens)
}

#[cfg(test)]
mod tests {
    use super::{COLUMNS, HistoryDefinitionError, parse_history_definition};

    fn definition() -> String {
        format!(
            "CREATE TABLE `e\\`v`.`history table` UUID '851b95f7-4867-40fc-8108-f8960f468233' \
             {COLUMNS} ENGINE = MergeTree ORDER BY installed_rank SETTINGS fsync_after_insert = 1, \
             fsync_part_directory = 1, min_rows_to_fsync_after_merge = 1, \
             number_of_free_entries_in_pool_to_execute_mutation = 0, index_granularity = 8192"
        )
    }

    #[test]
    fn verifies_exact_persisted_history_target_and_canonical_layout() {
        let sql = definition()
            .replace("description String", "`description` String")
            .replace(
                "ORDER BY installed_rank",
                "PRIMARY KEY installed_rank ORDER BY tuple(`installed_rank`)",
            );
        let table = parse_history_definition(&sql, "e`v", "history table").unwrap();
        assert_eq!(
            table.table_uuid().as_str(),
            "851b95f7-4867-40fc-8108-f8960f468233"
        );
        assert!(matches!(
            parse_history_definition(&sql, "e`v", "wrong"),
            Err(HistoryDefinitionError::Target),
        ));
        assert!(matches!(
            parse_history_definition(
                &sql.replace(
                    "851b95f7-4867-40fc-8108-f8960f468233",
                    "00000000-0000-0000-0000-000000000000"
                ),
                "e`v",
                "history table",
            ),
            Err(HistoryDefinitionError::Uuid),
        ));
    }

    #[test]
    fn accepts_quoted_true_case_variants_only_for_boolean_durability_settings() {
        let valid = definition()
            .replace("fsync_after_insert = 1", "fsync_after_insert = 'TRUE'")
            .replace("fsync_part_directory = 1", "fsync_part_directory = 'TrUe'");
        assert!(parse_history_definition(&valid, "e`v", "history table").is_ok());
        for literal in ["'trueish'", "'true '", "'FALSE'"] {
            let invalid = valid.replace("'TRUE'", literal);
            assert!(matches!(
                parse_history_definition(&invalid, "e`v", "history table"),
                Err(HistoryDefinitionError::Settings),
            ));
        }
        let invalid = valid.replace(
            "min_rows_to_fsync_after_merge = 1",
            "min_rows_to_fsync_after_merge = 'TRUE'",
        );
        assert!(matches!(
            parse_history_definition(&invalid, "e`v", "history table"),
            Err(HistoryDefinitionError::Settings),
        ));
    }

    #[test]
    fn refuses_history_variants_that_change_safety_invariants() {
        let valid = definition();
        for (from, to) in [
            ("success Bool", "success UInt8"),
            ("description String", "description String DEFAULT 'x'"),
        ] {
            assert!(matches!(
                parse_history_definition(&valid.replace(from, to), "e`v", "history table"),
                Err(HistoryDefinitionError::Columns),
            ));
        }
        for (from, to) in [
            ("description String", "description String TTL installed_on"),
            ("SETTINGS", "TTL installed_on SETTINGS"),
        ] {
            assert!(matches!(
                parse_history_definition(&valid.replace(from, to), "e`v", "history table"),
                Err(HistoryDefinitionError::Ttl),
            ));
        }
        assert!(matches!(
            parse_history_definition(
                &valid.replace("ENGINE = MergeTree", "ENGINE = ReplacingMergeTree"),
                "e`v",
                "history table",
            ),
            Err(HistoryDefinitionError::Engine),
        ));
        for (from, to) in [
            ("ORDER BY", "PARTITION BY execution_time ORDER BY"),
            ("ORDER BY", "PRIMARY KEY installed_on ORDER BY"),
            (
                "installed_rank SETTINGS",
                "installed_rank SAMPLE BY installed_rank SETTINGS",
            ),
        ] {
            assert!(
                parse_history_definition(&valid.replace(from, to), "e`v", "history table").is_err()
            );
        }
        for (from, to) in [
            ("fsync_part_directory = 1, ", ""),
            ("fsync_after_insert = 1", "fsync_after_insert = 0"),
            ("index_granularity = 8192", "fsync_after_insert = 1"),
            ("index_granularity = 8192", "storage_policy = 'other_disk'"),
        ] {
            assert!(matches!(
                parse_history_definition(&valid.replace(from, to), "e`v", "history table"),
                Err(HistoryDefinitionError::Settings),
            ));
        }
    }
}
