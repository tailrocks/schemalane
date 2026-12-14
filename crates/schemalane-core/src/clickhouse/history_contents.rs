use std::collections::BTreeSet;

use schemalane_version::ParsedVersion;
use serde::Deserialize;

use super::history_definition::VerifiedHistoryLayout;

pub(super) const HISTORY_COLUMNS: &[(&str, &str)] = &[
    ("installed_rank", "Int32"),
    ("version_hex", "Nullable(String)"),
    ("description_hex", "String"),
    ("migration_type_hex", "String"),
    ("script_hex", "String"),
    ("checksum", "Nullable(Int32)"),
    ("installed_by_hex", "String"),
    ("installed_on_ms", "String"),
    ("execution_time", "Int32"),
    ("row_success", "UInt8"),
];

#[derive(Deserialize)]
pub(super) struct HistoryContentRow {
    installed_rank: i32,
    #[serde(rename = "version_hex")]
    version: Option<String>,
    #[serde(rename = "description_hex")]
    description: String,
    #[serde(rename = "migration_type_hex")]
    migration_type: String,
    #[serde(rename = "script_hex")]
    script: String,
    checksum: Option<i32>,
    #[serde(rename = "installed_by_hex")]
    installed_by: String,
    installed_on_ms: String,
    execution_time: i32,
    #[serde(rename = "row_success")]
    success: u8,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct HistoryRecord {
    pub(super) installed_rank: i32,
    pub(super) version: Option<String>,
    pub(super) description: String,
    pub(super) migration_type: String,
    pub(super) script: String,
    pub(super) checksum: Option<i32>,
    pub(super) installed_by: String,
    pub(super) installed_on_ms: i64,
    pub(super) execution_time: i32,
    pub(super) success: bool,
}

pub(super) struct MigrationHistoryEntry<'a> {
    pub(super) version: &'a str,
    pub(super) description: &'a str,
    pub(super) script: &'a str,
    pub(super) checksum: i32,
    pub(super) installed_by: &'a str,
    pub(super) installed_on_ms: i64,
}

impl HistoryRecord {
    pub(super) fn pending_insert_sql(&self, database: &str, history: &str) -> String {
        use super::marker_catalog::backquoted;

        fn text(value: &str) -> String {
            use std::fmt::Write as _;

            let mut encoded = String::with_capacity(value.len().saturating_mul(2));
            for byte in value.bytes() {
                let _ = write!(&mut encoded, "{byte:02X}");
            }
            format!("unhex('{encoded}')")
        }

        let version = self.version.as_deref().map_or_else(|| "NULL".into(), text);
        let checksum = self
            .checksum
            .map_or_else(|| "NULL".into(), |value| value.to_string());
        format!(
            "INSERT INTO {}.{} (installed_rank, version, description, type, script, checksum, \
             installed_by, installed_on, execution_time, success) SELECT {}, {}, {}, {}, {}, {}, \
             {}, fromUnixTimestamp64Milli({}, 'UTC'), 0, false FROM system.one",
            backquoted(database),
            backquoted(history),
            self.installed_rank,
            version,
            text(&self.description),
            text(&self.migration_type),
            text(&self.script),
            checksum,
            text(&self.installed_by),
            self.installed_on_ms,
        )
    }
}

pub(super) struct HistorySnapshot {
    layout: VerifiedHistoryLayout,
    rows: Vec<HistoryRecord>,
}

impl HistorySnapshot {
    pub(super) fn verify(
        layout: VerifiedHistoryLayout,
        rows: Vec<HistoryContentRow>,
    ) -> Result<Self, HistoryContentError> {
        let mut previous = None;
        let mut versions = BTreeSet::new();
        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            if row.installed_rank < 0 || previous.is_some_and(|rank| rank >= row.installed_rank) {
                return Err(HistoryContentError::Rank);
            }
            previous = Some(row.installed_rank);
            let version = row
                .version
                .map(|encoded| decode_text(&encoded))
                .transpose()?;
            if let Some(version) = &version {
                let parsed =
                    ParsedVersion::parse(version).map_err(|_| HistoryContentError::Version)?;
                if !versions.insert(parsed) {
                    return Err(HistoryContentError::DuplicateVersion);
                }
            }

            let installed_on_ms: i64 = row
                .installed_on_ms
                .parse()
                .map_err(|_| HistoryContentError::Timestamp)?;
            if installed_on_ms.to_string() != row.installed_on_ms {
                return Err(HistoryContentError::Timestamp);
            }
            if row.execution_time < 0 {
                return Err(HistoryContentError::ExecutionTime);
            }
            let success = match row.success {
                0 => false,
                1 => true,
                _ => return Err(HistoryContentError::Success),
            };
            records.push(HistoryRecord {
                installed_rank: row.installed_rank,
                version,
                description: decode_text(&row.description)?,
                migration_type: decode_text(&row.migration_type)?,
                script: decode_text(&row.script)?,
                checksum: row.checksum,
                installed_by: decode_text(&row.installed_by)?,
                installed_on_ms,
                execution_time: row.execution_time,
                success,
            });
        }
        Ok(Self {
            layout,
            rows: records,
        })
    }

    pub(super) fn next_pending(
        &self,
        entry: &MigrationHistoryEntry<'_>,
    ) -> Result<HistoryRecord, PendingRowError> {
        if self.rows.iter().any(|row| !row.success) {
            return Err(PendingRowError::UnsuccessfulHistory);
        }
        let version = ParsedVersion::parse(entry.version).map_err(|_| PendingRowError::Version)?;
        if self
            .rows
            .iter()
            .filter_map(|row| row.version.as_deref())
            .any(|prior| ParsedVersion::parse(prior).is_ok_and(|prior| prior == version))
        {
            return Err(PendingRowError::AlreadyPresent);
        }
        // Keep the value within ClickHouse DateTime64(3)'s documented UTC range.
        if !(-2_208_988_800_000..10_413_792_000_000).contains(&entry.installed_on_ms) {
            return Err(PendingRowError::Timestamp);
        }
        let rank = self.rows.last().map_or(0, |row| row.installed_rank);
        Ok(HistoryRecord {
            installed_rank: rank.checked_add(1).ok_or(PendingRowError::RankLimit)?,
            version: Some(entry.version.to_owned()),
            description: entry.description.to_owned(),
            migration_type: "SQL".to_owned(),
            script: entry.script.to_owned(),
            checksum: Some(entry.checksum),
            installed_by: entry.installed_by.to_owned(),
            installed_on_ms: entry.installed_on_ms,
            execution_time: 0,
            success: false,
        })
    }

    pub(super) fn confirms_append(&self, observed: &Self, row: &HistoryRecord) -> bool {
        self.table_uuid() == observed.table_uuid()
            && observed
                .rows
                .split_last()
                .is_some_and(|(last, previous)| last == row && previous == self.rows.as_slice())
    }

    pub(super) fn confirms_success(&self, observed: &Self, expected: &HistoryRecord) -> bool {
        self.table_uuid() == observed.table_uuid()
            && self
                .rows
                .split_last()
                .zip(observed.rows.split_last())
                .is_some_and(|((_, prior), (last, observed_prior))| {
                    last == expected && observed_prior == prior
                })
    }

    pub(super) fn sole_trailing_failure(&self) -> Option<&HistoryRecord> {
        let (last, earlier) = self.rows.split_last()?;
        (!last.success && earlier.iter().all(|row| row.success)).then_some(last)
    }

    pub(super) fn confirms_trailing_failure_removed(&self, observed: &Self) -> bool {
        self.table_uuid() == observed.table_uuid()
            && self.rows.split_last().is_some_and(|(last, earlier)| {
                !last.success && earlier.iter().all(|row| row.success) && observed.rows == earlier
            })
    }

    pub(super) fn same_contents(&self, observed: &Self) -> bool {
        self.table_uuid() == observed.table_uuid() && self.rows == observed.rows
    }

    pub(super) fn table_uuid(&self) -> &super::bootstrap::ProtocolUuid {
        self.layout.table_uuid()
    }

    pub(super) fn comment(&self) -> Option<&str> {
        self.layout.1.as_deref()
    }
    pub(super) fn rows(&self) -> &[HistoryRecord] {
        &self.rows
    }
}

fn decode_text(encoded: &str) -> Result<String, HistoryContentError> {
    fn nibble(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }

    let (pairs, remainder) = encoded.as_bytes().as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(HistoryContentError::Text);
    }
    let decoded = pairs
        .iter()
        .map(|&[high, low]| Some((nibble(high)? << 4) | nibble(low)?))
        .collect::<Option<Vec<u8>>>()
        .ok_or(HistoryContentError::Text)?;
    String::from_utf8(decoded).map_err(|_| HistoryContentError::Text)
}

#[derive(Debug, thiserror::Error)]
pub(super) enum HistoryContentError {
    #[error("ClickHouse history ranks must be nonnegative and strictly increasing")]
    Rank,
    #[error("a versioned ClickHouse history row has an invalid version")]
    Version,
    #[error("ClickHouse history contains a duplicate migration version")]
    DuplicateVersion,
    #[error("a ClickHouse history row has an invalid timestamp")]
    Timestamp,
    #[error("a ClickHouse history row has a negative execution time")]
    ExecutionTime,
    #[error("ClickHouse history returned an invalid success flag")]
    Success,
    #[error("ClickHouse history returned invalid UTF-8 or noncanonical text encoding")]
    Text,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum PendingRowError {
    #[error("ClickHouse history already contains an unsuccessful row")]
    UnsuccessfulHistory,
    #[error("the pending ClickHouse migration has an invalid version")]
    Version,
    #[error("the pending ClickHouse migration version already exists in history")]
    AlreadyPresent,
    #[error("ClickHouse history has exhausted its installed ranks")]
    RankLimit,
    #[error("the pending ClickHouse migration timestamp is outside the DateTime64 range")]
    Timestamp,
}
