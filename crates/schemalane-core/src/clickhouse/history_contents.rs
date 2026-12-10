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

    pub(super) fn table_uuid(&self) -> &super::bootstrap::ProtocolUuid {
        self.layout.table_uuid()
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

    let pairs = encoded.as_bytes().chunks_exact(2);
    if !pairs.remainder().is_empty() {
        return Err(HistoryContentError::Text);
    }
    let decoded = pairs
        .map(|pair| Some((nibble(pair[0])? << 4) | nibble(pair[1])?))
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
