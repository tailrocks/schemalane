//! The storage settings a migration may name, and the values the server accepts for them.
//!
//! One list and one set of value rules serve every place a setting is written: the
//! `SETTINGS` of a generic `CREATE TABLE`, `ALTER TABLE ... MODIFY SETTING` and
//! `RESET SETTING`, and the verifier of the persisted declaration. Each rule was probed
//! on the pinned server (26.8.58.3).

use super::{
    scanner::{Scanner, TokenKind},
    sql_name::is_symbol,
};

/// Where a setting is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SettingsClause {
    /// `CREATE TABLE ... SETTINGS name = value`.
    Create,
    /// `ALTER TABLE ... MODIFY SETTING name = value`.
    Modify,
    /// `ALTER TABLE ... RESET SETTING name`.
    Reset,
}

/// The setting whose upper bound the server's configuration sets.
pub(super) const MUTATION_POOL_ENTRIES: &str = "number_of_free_entries_in_pool_to_execute_mutation";

const NAMES: [&str; 6] = [
    "index_granularity",
    MUTATION_POOL_ENTRIES,
    "non_replicated_deduplication_window",
    "fsync_after_insert",
    "fsync_part_directory",
    "min_rows_to_fsync_after_merge",
];

/// Whether `name` is a storage setting a migration may name. The server resolves setting
/// names exactly: `INDEX_GRANULARITY` is an unknown setting (code 115).
fn is_storage_setting(name: &str) -> bool {
    NAMES.contains(&name)
}

/// Whether the server accepts `value` for `name` in `clause`; `None` is a `RESET`, which
/// names no value.
///
/// - `index_granularity` is fixed when the table is created: it must be positive there, and
///   the server refuses to modify or reset it (code 472).
/// - `fsync_after_insert` and `fsync_part_directory` are booleans.
/// - `number_of_free_entries_in_pool_to_execute_mutation` is refused above the server's
///   effective merge and mutation pool size, the `BackgroundMergesAndMutationsPoolSize`
///   metric (code 36), a limit that depends on the server's configuration and memory. It is judged against the server, where
///   a statement runs, and not here: this accepts any value, and `check_mutation_pool` holds
///   the limit.
pub(super) fn setting_is_admitted(name: &str, value: Option<u64>, clause: SettingsClause) -> bool {
    let is = |known: &str| name == known;
    if !is_storage_setting(name) {
        return false;
    }
    match (clause, value) {
        (SettingsClause::Reset, None) => !is("index_granularity"),
        (SettingsClause::Reset, Some(_))
        | (SettingsClause::Create | SettingsClause::Modify, None) => false,
        (clause, Some(value)) => {
            if is("index_granularity") {
                clause == SettingsClause::Create && value > 0
            } else if is("fsync_after_insert") || is("fsync_part_directory") {
                value <= 1
            } else {
                true
            }
        }
    }
}

/// Consume a closed `name [= <number>], ...` list that runs to the end of the statement,
/// judging each entry with `setting_is_admitted`. A refusal reports the byte offset of the
/// token that caused it. The list names the value of `MUTATION_POOL_ENTRIES`, when it
/// has one, for the server-side limit check.
pub(super) fn read_settings_list(
    sql: &str,
    lexer: &mut Scanner<'_>,
    clause: SettingsClause,
) -> Result<Option<u64>, usize> {
    let end = sql.len();
    let mut pool_entries = None;
    let next = |lexer: &mut Scanner<'_>| lexer.next_token().map_err(|_| end)?.ok_or(end);
    loop {
        let setting = next(lexer)?;
        let name = &sql[setting.range.clone()];
        let value = if clause == SettingsClause::Reset {
            None
        } else {
            let equals = next(lexer)?;
            if !is_symbol(sql, &equals, "=") {
                return Err(equals.range.start);
            }
            let value = next(lexer)?;
            let number = (value.kind == TokenKind::Number)
                .then(|| sql[value.range.clone()].parse::<u64>().ok())
                .flatten();
            Some(number.ok_or(value.range.start)?)
        };
        if setting.kind != TokenKind::Word || !setting_is_admitted(name, value, clause) {
            return Err(setting.range.start);
        }
        if name == MUTATION_POOL_ENTRIES {
            pool_entries = value;
        }
        let Some(separator) = lexer.next_token().map_err(|_| end)? else {
            return Ok(pool_entries);
        };
        if !is_symbol(sql, &separator, ",") {
            return Err(separator.range.start);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{SettingsClause, read_settings_list, setting_is_admitted};
    use crate::clickhouse::scanner::Scanner;

    fn list(sql: &str, clause: SettingsClause) -> bool {
        read_settings_list(sql, &mut Scanner::new(sql), clause).is_ok()
    }

    #[test]
    fn values_follow_the_server_rules_in_each_clause() {
        use SettingsClause::{Create, Modify, Reset};
        for (sql, clause, accepted) in [
            ("index_granularity = 4096", Create, true),
            ("index_granularity = 0", Create, false),
            ("index_granularity = 4096", Modify, false),
            ("index_granularity", Reset, false),
            (
                "fsync_after_insert = 1, fsync_part_directory = 0",
                Create,
                true,
            ),
            ("fsync_after_insert = 5", Create, false),
            ("fsync_after_insert = 5", Modify, false),
            ("fsync_part_directory = 2", Modify, false),
            ("fsync_after_insert = 1", Modify, true),
            (
                "number_of_free_entries_in_pool_to_execute_mutation = 0",
                Create,
                true,
            ),
            (
                "number_of_free_entries_in_pool_to_execute_mutation = 0",
                Modify,
                true,
            ),
            (
                "number_of_free_entries_in_pool_to_execute_mutation = 5",
                Create,
                true,
            ),
            (
                "number_of_free_entries_in_pool_to_execute_mutation = 5",
                Modify,
                true,
            ),
            // The server resolves setting names exactly.
            ("INDEX_GRANULARITY = 4096", Create, false),
            ("Fsync_After_Insert = 1", Modify, false),
            ("FSYNC_AFTER_INSERT", Reset, false),
            (
                "non_replicated_deduplication_window = 18446744073709551615",
                Modify,
                true,
            ),
            (
                "min_rows_to_fsync_after_merge = 5, fsync_after_insert = 1",
                Create,
                true,
            ),
            ("fsync_after_insert, fsync_part_directory", Reset, true),
            ("fsync_after_insert = 1", Reset, false),
            ("fsync_after_insert", Modify, false),
            ("unknown = 1", Create, false),
            ("fsync_after_insert = 1,", Create, false),
            (
                "fsync_after_insert = 1 fsync_part_directory = 1",
                Create,
                false,
            ),
            ("fsync_after_insert = -1", Create, false),
            ("fsync_after_insert = 'a'", Create, false),
        ] {
            assert_eq!(list(sql, clause), accepted, "{clause:?}: {sql}");
        }
        assert!(!setting_is_admitted("FSYNC_AFTER_INSERT", Some(1), Create));
        assert!(setting_is_admitted("fsync_after_insert", Some(1), Create));
    }

    #[test]
    fn the_list_reports_the_mutation_pool_value() {
        let sql = "fsync_after_insert = 1, number_of_free_entries_in_pool_to_execute_mutation = 7";
        let read = read_settings_list(sql, &mut Scanner::new(sql), SettingsClause::Create);
        assert_eq!(read, Ok(Some(7)));
        let sql = "fsync_after_insert = 1";
        let read = read_settings_list(sql, &mut Scanner::new(sql), SettingsClause::Modify);
        assert_eq!(read, Ok(None));
    }
}
