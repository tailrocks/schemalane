use crate::discovery::DiscoveredMigration;
use crate::filename::ParsedVersion;
use crate::history::{HistoryRow, latest_history_by_script};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "PascalCase")]
#[non_exhaustive]
/// Reconciliation state of one migration script.
pub enum MigrationState {
    /// Local migration matches a successful history row.
    Success,
    /// Local migration has no successful history row yet.
    Pending,
    /// The latest history row records an unsuccessful execution.
    Failed,
    /// A successful history row has no local migration and is not newer than the local set.
    Missing,
    /// Local content differs from the checksum stored in history.
    ChecksumMismatch,
    /// A successful applied versioned migration whose version is newer than every local migration.
    ///
    /// With no local versioned migration, every successful versioned migration row that
    /// has a parseable version is future. `BASELINE`, `SCHEMA`, and `DELETED` rows are
    /// never future. Future migrations are allowed only when nothing local is pending,
    /// and they are not drift.
    Future,
    /// A local version at or below the applied baseline version. It is not pending.
    BelowBaseline,
    /// A local version below the highest successfully applied version.
    ///
    /// Flyway's default `outOfOrder=false` reports this state as `Ignored`.
    /// `validate` and `up` reject it. It is not pending and it is not applied.
    Ignored,
    /// A successful `BASELINE` history marker. It is not a migration and not drift.
    Baseline,
}

#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
/// One migration row in a status report.
pub struct StatusEntry {
    /// Migration version, or `None` for an unversioned history row.
    pub version: Option<String>,
    /// Human-readable migration description.
    pub description: String,
    #[serde(rename = "type")]
    /// Flyway-compatible migration type.
    pub migration_type: String,
    /// Migration filename recorded locally or in history.
    pub script: String,
    /// Local or recorded Flyway-compatible checksum, when available.
    pub checksum: Option<i32>,
    /// History insertion rank, absent for a pending local migration.
    pub installed_rank: Option<i32>,
    /// Database installation timestamp rendered as text, when applied.
    pub installed_on: Option<String>,
    /// Recorded migration execution duration in milliseconds.
    pub execution_time_ms: Option<i32>,
    /// Reconciled relationship between local migration and history.
    pub state: MigrationState,
}
impl StatusEntry {
    /// Creates a fully populated status entry.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        version: Option<String>,
        description: String,
        migration_type: String,
        script: String,
        checksum: Option<i32>,
        installed_rank: Option<i32>,
        installed_on: Option<String>,
        execution_time_ms: Option<i32>,
        state: MigrationState,
    ) -> Self {
        Self {
            version,
            description,
            migration_type,
            script,
            checksum,
            installed_rank,
            installed_on,
            execution_time_ms,
            state,
        }
    }
}

#[derive(Debug, Clone, Serialize, Default)]
#[non_exhaustive]
/// Counts status entries by reconciliation state.
pub struct StatusSummary {
    /// Number of matching successful migrations.
    pub success: usize,
    /// Number of local migrations still to apply.
    ///
    /// Versions below a baseline and versions below the highest applied
    /// version are not pending.
    pub pending: usize,
    /// Number of migrations whose latest history row failed.
    pub failed: usize,
    /// Number of history migrations missing locally, excluding future versions.
    pub missing: usize,
    /// Number of applied migrations whose local checksum changed.
    pub checksum_mismatch: usize,
    /// Number of successful applied migrations newer than the local set.
    pub future: usize,
}
impl StatusSummary {
    /// Creates summary counts in state order.
    pub const fn new(
        success: usize,
        pending: usize,
        failed: usize,
        missing: usize,
        checksum_mismatch: usize,
        future: usize,
    ) -> Self {
        Self {
            success,
            pending,
            failed,
            missing,
            checksum_mismatch,
            future,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
/// Status of a configured schema and its local migration set.
pub struct StatusReport {
    /// `PostgreSQL` schema reconciled by the report.
    pub schema: String,
    /// Unqualified schema-history table name.
    pub history_table: String,
    /// Deterministically ordered migration reconciliation entries.
    pub migrations: Vec<StatusEntry>,
    /// Counts derived from `migrations`.
    pub summary: StatusSummary,
}
impl StatusReport {
    /// Creates a status report from entries and precomputed counts.
    pub fn new(
        schema: String,
        history_table: String,
        migrations: Vec<StatusEntry>,
        summary: StatusSummary,
    ) -> Self {
        Self {
            schema,
            history_table,
            migrations,
            summary,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
/// Metadata for one migration applied during a run.
pub struct AppliedMigration {
    /// Original migration version text.
    pub version: String,
    /// Human-readable migration description.
    pub description: String,
    #[serde(rename = "type")]
    /// Flyway-compatible migration type.
    pub migration_type: String,
    /// Applied migration filename.
    pub script: String,
    /// Wall-clock application duration in milliseconds.
    pub execution_time_ms: i32,
}
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[non_exhaustive]
/// One failed history row removed by [`crate::SchemalaneMigrator::repair`].
pub struct RemovedFailedMigration {
    /// `installed_rank` of the deleted row. Later ranks are not renumbered.
    pub installed_rank: i32,
    /// `script` value stored on the deleted row.
    pub script: String,
}

#[derive(Debug, Clone, Serialize, Default, PartialEq, Eq)]
#[non_exhaustive]
/// Failed history rows removed by repair. Application objects are unchanged.
pub struct RepairReport {
    /// Failed rows deleted by this repair, ordered by `installed_rank`.
    pub failed_rows_removed: Vec<RemovedFailedMigration>,
}

#[derive(Debug, Clone, Serialize, Default)]
#[non_exhaustive]
/// Result of applying or freshly reapplying migrations.
pub struct RunReport {
    /// Migrations successfully applied during this run.
    pub applied: Vec<AppliedMigration>,
    /// Already-applied migrations skipped by this run.
    pub skipped: usize,
    /// Applied migration scripts newer than every local migration.
    ///
    /// Empty when this run did not see a future row. A failed future row does not
    /// appear here; that run returns [`crate::SchemalaneError::FailedHistory`].
    pub future: Vec<String>,
}
#[derive(Debug, Clone, Serialize, Default)]
#[non_exhaustive]
/// Files created and overwritten by project initialization.
pub struct InitReport {
    /// Root directory of the initialized migration project.
    pub root: PathBuf,
    /// Files newly created by initialization.
    pub created: Vec<PathBuf>,
    /// Existing files replaced because force mode was enabled.
    pub overwritten: Vec<PathBuf>,
}

/// Transaction behavior of one planned migration.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PlannedTransactionMode {
    /// SQL executes inside one transaction.
    Transactional,
    /// SQL executes directly on the migration session.
    NonTransactional,
    /// Rust executor owns the behavior described by `transaction_mode`.
    Rust,
}

/// One pending migration in an [`UpPlan`].
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct PlannedMigration {
    /// Original migration version text.
    pub version: String,
    /// Pending migration filename.
    pub script: String,
    #[serde(rename = "type")]
    /// Flyway-compatible migration type.
    pub migration_type: String,
    /// Transaction policy that real `up` would use.
    pub transaction_mode: PlannedTransactionMode,
    /// Raw SQL statements in execution order; empty for Rust migrations.
    pub statements: Vec<String>,
}

/// Read-only, ordered preview of what `up` would execute.
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct UpPlan {
    /// `PostgreSQL` schema against which history was reconciled.
    pub schema: String,
    /// Unqualified schema-history table name.
    pub history_table: String,
    /// Pending migrations in execution order.
    pub migrations: Vec<PlannedMigration>,
    /// Applied migration scripts newer than every local migration.
    pub future: Vec<String>,
}
pub(crate) fn is_history_marker(migration_type: &str) -> bool {
    matches!(migration_type, "BASELINE" | "SCHEMA" | "DELETED")
}

fn is_versioned_migration_type(migration_type: &str) -> bool {
    matches!(
        migration_type,
        "SQL"
            | "RUST"
            | "JDBC"
            | "SPRING_JDBC"
            | "CUSTOM"
            | "UNDO_SQL"
            | "UNDO_JDBC"
            | "UNDO_SPRING_JDBC"
    )
}

/// Highest successful `BASELINE` version. A marker whose version is missing or
/// not numeric does not contribute one.
pub(crate) fn baseline_version(history: &[HistoryRow]) -> Option<ParsedVersion> {
    history
        .iter()
        .filter(|row| row.success && row.migration_type == "BASELINE")
        .filter_map(|row| row.version.as_deref())
        .filter_map(|version| ParsedVersion::parse(version).ok())
        .max()
}

pub(crate) fn version_is_covered_by_baseline(
    version: &ParsedVersion,
    baseline: Option<&ParsedVersion>,
) -> bool {
    baseline.is_some_and(|baseline| version <= baseline)
}

/// Highest successful versioned migration already in history.
///
/// `BASELINE`, `SCHEMA`, and `DELETED` rows do not count. A failed row does
/// not count unless a later successful row for that script replaced it.
pub(crate) fn highest_applied_version(history: &[HistoryRow]) -> Option<ParsedVersion> {
    latest_history_by_script(history)
        .values()
        .filter(|row| row.success && is_versioned_migration_type(&row.migration_type))
        .filter_map(|row| row.version.as_deref())
        .filter_map(|version| ParsedVersion::parse(version).ok())
        .max()
}

/// A local version is out of order when it is below the highest applied
/// version and a baseline does not already cover it.
pub(crate) fn is_out_of_order(
    version: &ParsedVersion,
    baseline: Option<&ParsedVersion>,
    highest_applied: Option<&ParsedVersion>,
) -> bool {
    !version_is_covered_by_baseline(version, baseline)
        && highest_applied.is_some_and(|highest| version < highest)
}

/// A successful versioned migration row is future when its version is newer
/// than every local version. Markers, failed rows, and rows without a numeric
/// version are not future. An empty local set has no highest version, so every
/// such applied version is future.
pub(crate) fn row_is_future(row: &HistoryRow, migrations: &[DiscoveredMigration]) -> bool {
    if !row.success || !is_versioned_migration_type(&row.migration_type) {
        return false;
    }
    let Some(applied) = row
        .version
        .as_deref()
        .and_then(|value| ParsedVersion::parse(value).ok())
    else {
        return false;
    };
    migrations
        .iter()
        .map(|migration| &migration.version)
        .max()
        .is_none_or(|highest| applied > *highest)
}

pub(crate) fn future_scripts(
    migrations: &[DiscoveredMigration],
    history: &[HistoryRow],
) -> Vec<String> {
    let local: HashSet<&str> = migrations
        .iter()
        .map(|migration| migration.script.as_str())
        .collect();
    let mut found = Vec::new();
    for row in latest_history_by_script(history).values() {
        if local.contains(row.script.as_str()) || !row_is_future(row, migrations) {
            continue;
        }
        let version = row
            .version
            .as_deref()
            .and_then(|value| ParsedVersion::parse(value).ok());
        found.push((version, row.script.clone()));
    }
    found.sort();
    found.into_iter().map(|(_, script)| script).collect()
}

pub(crate) fn build_status_report(
    schema: &str,
    history_table: &str,
    migrations: &[DiscoveredMigration],
    history: &[HistoryRow],
) -> StatusReport {
    let latest = latest_history_by_script(history);
    let local_by_script: HashMap<&str, &DiscoveredMigration> =
        migrations.iter().map(|m| (m.script.as_str(), m)).collect();
    let baseline = baseline_version(history);
    let highest = highest_applied_version(history);

    let mut entries = Vec::new();

    for migration in migrations {
        let entry = match latest.get(migration.script.as_str()) {
            Some(row) if !row.success => StatusEntry {
                version: row.version.clone(),
                description: row.description.clone(),
                migration_type: row.migration_type.clone(),
                script: row.script.clone(),
                checksum: row.checksum,
                installed_rank: Some(row.installed_rank),
                installed_on: Some(row.installed_on.clone()),
                execution_time_ms: Some(row.execution_time),
                state: MigrationState::Failed,
            },
            Some(row) if row.checksum != migration.checksum => StatusEntry {
                version: Some(migration.version_text.clone()),
                description: migration.description_display.clone(),
                migration_type: migration.migration_type.as_history_type().to_owned(),
                script: migration.script.clone(),
                checksum: migration.checksum,
                installed_rank: Some(row.installed_rank),
                installed_on: Some(row.installed_on.clone()),
                execution_time_ms: Some(row.execution_time),
                state: MigrationState::ChecksumMismatch,
            },
            Some(row) => StatusEntry {
                version: Some(migration.version_text.clone()),
                description: migration.description_display.clone(),
                migration_type: migration.migration_type.as_history_type().to_owned(),
                script: migration.script.clone(),
                checksum: migration.checksum,
                installed_rank: Some(row.installed_rank),
                installed_on: Some(row.installed_on.clone()),
                execution_time_ms: Some(row.execution_time),
                state: MigrationState::Success,
            },
            None => StatusEntry {
                version: Some(migration.version_text.clone()),
                description: migration.description_display.clone(),
                migration_type: migration.migration_type.as_history_type().to_owned(),
                script: migration.script.clone(),
                checksum: migration.checksum,
                installed_rank: None,
                installed_on: None,
                execution_time_ms: None,
                state: if version_is_covered_by_baseline(&migration.version, baseline.as_ref()) {
                    MigrationState::BelowBaseline
                } else if is_out_of_order(&migration.version, baseline.as_ref(), highest.as_ref()) {
                    MigrationState::Ignored
                } else {
                    MigrationState::Pending
                },
            },
        };

        entries.push(entry);
    }

    for row in latest.values() {
        if local_by_script.contains_key(row.script.as_str()) {
            continue;
        }
        if !row.success {
            entries.push(StatusEntry {
                version: row.version.clone(),
                description: row.description.clone(),
                migration_type: row.migration_type.clone(),
                script: row.script.clone(),
                checksum: row.checksum,
                installed_rank: Some(row.installed_rank),
                installed_on: Some(row.installed_on.clone()),
                execution_time_ms: Some(row.execution_time),
                state: MigrationState::Failed,
            });
            continue;
        }
        if is_history_marker(&row.migration_type) {
            if row.migration_type == "BASELINE" {
                entries.push(StatusEntry {
                    version: row.version.clone(),
                    description: row.description.clone(),
                    migration_type: row.migration_type.clone(),
                    script: row.script.clone(),
                    checksum: row.checksum,
                    installed_rank: Some(row.installed_rank),
                    installed_on: Some(row.installed_on.clone()),
                    execution_time_ms: Some(row.execution_time),
                    state: MigrationState::Baseline,
                });
            }
            continue;
        }
        let state = if row_is_future(row, migrations) {
            MigrationState::Future
        } else {
            MigrationState::Missing
        };
        entries.push(StatusEntry {
            version: row.version.clone(),
            description: row.description.clone(),
            migration_type: row.migration_type.clone(),
            script: row.script.clone(),
            checksum: row.checksum,
            installed_rank: Some(row.installed_rank),
            installed_on: Some(row.installed_on.clone()),
            execution_time_ms: Some(row.execution_time),
            state,
        });
    }

    entries.sort_by(|a, b| {
        let a_version = a
            .version
            .as_ref()
            .and_then(|v| ParsedVersion::parse(v).ok());
        let b_version = b
            .version
            .as_ref()
            .and_then(|v| ParsedVersion::parse(v).ok());

        a_version
            .cmp(&b_version)
            .then_with(|| a.script.cmp(&b.script))
            .then_with(|| a.installed_rank.cmp(&b.installed_rank))
    });

    let mut summary = StatusSummary::default();
    for entry in &entries {
        match entry.state {
            MigrationState::Success => summary.success += 1,
            MigrationState::Pending => summary.pending += 1,
            MigrationState::Failed => summary.failed += 1,
            MigrationState::Missing => summary.missing += 1,
            MigrationState::ChecksumMismatch => summary.checksum_mismatch += 1,
            MigrationState::Future => summary.future += 1,
            MigrationState::BelowBaseline | MigrationState::Baseline | MigrationState::Ignored => {}
        }
    }

    StatusReport {
        schema: schema.to_owned(),
        history_table: history_table.to_owned(),
        migrations: entries,
        summary,
    }
}
