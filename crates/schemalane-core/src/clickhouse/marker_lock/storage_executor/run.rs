use std::{
    collections::{HashMap, HashSet},
    time::Instant,
};

use super::super::{
    AcquireError, CompletedReleaseError, HeldMarker, HistoryInitializationError,
    LockedHistoryError, ProtocolUuid, RecordSuccessError, ReleaseError, VerifiedMigration,
    acquire_releasable_marker,
};
use super::{MigrationHistoryEntry, PendingStorageWrites, StorageWrite, StorageWriteError};
use crate::{
    CancelToken, SchemalaneError,
    clickhouse::{
        history_contents::{HistoryRecord, HistorySnapshot},
        transport::{BoundTransport, TransportError},
    },
    discovery::{DiscoveredMigration, MigrationSource, MigrationType},
    filename::ParsedVersion,
    history::HistoryRow,
    migrator::SchemalaneMigrator,
    report::{baseline_version, version_is_covered_by_baseline},
};

#[derive(Debug, thiserror::Error)]
pub(in crate::clickhouse) enum StorageUpError {
    #[error(transparent)]
    Acquire(#[from] AcquireError),
    #[error(transparent)]
    History(#[from] LockedHistoryError),
    #[error(transparent)]
    Initialization(#[from] HistoryInitializationError),
    #[error(transparent)]
    Selection(#[from] SchemalaneError),
    #[error(transparent)]
    Migration(#[from] StorageWriteError),
    #[error(transparent)]
    Success(#[from] RecordSuccessError),
    #[error(transparent)]
    ReleaseUnused(#[from] ReleaseError),
    #[error(transparent)]
    ReleaseCompleted(#[from] CompletedReleaseError),
    #[error("{failure}. Could not confirm release of the unused ClickHouse marker")]
    CleanupUnused {
        failure: Box<Self>,
        #[source]
        cleanup: ReleaseError,
    },
    #[error("{failure}. Could not confirm release of the completed ClickHouse marker")]
    CleanupCompleted {
        failure: Box<Self>,
        #[source]
        cleanup: CompletedReleaseError,
    },
}

struct SelectedFile<'a> {
    migration: &'a DiscoveredMigration,
    source: &'a str,
    checksum: i32,
}

impl SelectedFile<'_> {
    fn history_entry<'a>(
        &'a self,
        installed_by: &'a str,
        installed_on_ms: i64,
    ) -> MigrationHistoryEntry<'a> {
        MigrationHistoryEntry {
            version: &self.migration.version_text,
            description: &self.migration.description_display,
            script: &self.migration.script,
            checksum: self.checksum,
            installed_by,
            installed_on_ms,
        }
    }
}

/// Run selected versioned SQL against the verified history table, initializing it when absent.
/// Any unsuccessful history still requires reconciliation before this path can run.
pub(in crate::clickhouse) async fn run_storage_up(
    bound: BoundTransport<'_>,
    migrations: &[DiscoveredMigration],
    history: &str,
    installed_by: &str,
    installed_on_ms: i64,
    cancel: &CancelToken,
) -> Result<usize, StorageUpError> {
    let files = local_sql_files(migrations)?;
    let mut marker = acquire_releasable_marker(bound, cancel).await?;
    let staged = stage_first_file(
        &mut marker,
        files,
        migrations,
        history,
        installed_by,
        installed_on_ms,
        cancel,
    )
    .await;
    let StagedRun {
        history: history_start,
        selected,
        statements,
    } = match staged {
        Ok(ready) => ready,
        Err(failure) => {
            return Err(release_after_read_only_failure(marker, failure, cancel).await);
        }
    };

    let (snapshot, initialized) = match history_start {
        HistoryStart::Existing(snapshot) => (snapshot, false),
        HistoryStart::Missing(uuid) => (
            marker.initialize_history(history, &uuid, cancel).await?,
            true,
        ),
    };
    let Some((first, remaining)) = selected.split_first() else {
        if initialized {
            marker.release_after_history_initialization(cancel).await?;
        } else {
            marker.release_unused(cancel).await?;
        }
        return Ok(0);
    };
    let start = Instant::now();
    let before = match marker.preflight_history_durability(history, cancel).await {
        Ok(before) => before,
        Err(error) => {
            let failure = StorageWriteError::Durability(error).into();
            if initialized {
                if cancel.is_cancelled() {
                    return Err(failure);
                }
                return match marker.release_after_history_initialization(cancel).await {
                    Ok(()) => Err(failure),
                    Err(cleanup) => Err(StorageUpError::CleanupCompleted {
                        failure: Box::new(failure),
                        cleanup,
                    }),
                };
            }
            return Err(release_after_read_only_failure(marker, failure, cancel).await);
        }
    };
    let durable = marker
        .reassert_history_durability(history, &before, cancel)
        .await
        .map_err(StorageWriteError::Durability)?;
    let pending = durable
        .record_pending_after(
            first.history_entry(installed_by, installed_on_ms),
            Some(&snapshot),
            cancel,
        )
        .await
        .map_err(StorageWriteError::Pending)?;
    let pending = PendingStorageWrites {
        pending,
        statements,
    };
    let completed = pending
        .execute(cancel)
        .await?
        .record_success(start.elapsed(), cancel)
        .await?;

    apply_remaining_files(
        completed,
        remaining,
        history,
        installed_by,
        installed_on_ms,
        cancel,
    )
    .await?;
    Ok(selected.len())
}

async fn apply_remaining_files(
    mut completed: VerifiedMigration<'_>,
    remaining: &[SelectedFile<'_>],
    history: &str,
    installed_by: &str,
    installed_on_ms: i64,
    cancel: &CancelToken,
) -> Result<(), StorageUpError> {
    for next in remaining {
        let entry = next.history_entry(installed_by, installed_on_ms);
        let statements = match completed
            .durable
            .marker
            .plan_local_storage_migration(next.source, history, &entry, cancel)
            .await
        {
            Ok(statements) => statements,
            Err(failure) => {
                let failure = StorageUpError::Migration(failure);
                if cancel.is_cancelled() {
                    return Err(failure);
                }
                return match completed.release(cancel).await {
                    Ok(()) => Err(failure),
                    Err(cleanup) => Err(StorageUpError::CleanupCompleted {
                        failure: Box::new(failure),
                        cleanup,
                    }),
                };
            }
        };
        let start = Instant::now();
        let pending = completed
            .begin_planned_next_migration(statements, entry, cancel)
            .await?;
        completed = pending
            .execute(cancel)
            .await?
            .record_success(start.elapsed(), cancel)
            .await?;
    }
    completed.release(cancel).await?;
    Ok(())
}

enum HistoryStart {
    Existing(HistorySnapshot),
    Missing(ProtocolUuid),
}

struct StagedRun<'sql> {
    history: HistoryStart,
    selected: Vec<SelectedFile<'sql>>,
    statements: Vec<StorageWrite<'sql>>,
}

async fn stage_first_file<'sql>(
    marker: &mut HeldMarker<'_>,
    files: Vec<SelectedFile<'sql>>,
    migrations: &[DiscoveredMigration],
    history: &str,
    installed_by: &str,
    installed_on_ms: i64,
    cancel: &CancelToken,
) -> Result<StagedRun<'sql>, StorageUpError> {
    let snapshot = match marker.read_history_snapshot(history, cancel).await {
        Ok(snapshot) => Some(snapshot),
        Err(LockedHistoryError::Read(TransportError::HistoryMissing)) => None,
        Err(error) => return Err(error.into()),
    };
    let rows = snapshot
        .as_ref()
        .map_or_else(|| &[][..], HistorySnapshot::rows);
    let selected = select_pending_files(files, migrations, rows)?;
    let statements = if let Some(first) = selected.first() {
        let entry = first.history_entry(installed_by, installed_on_ms);
        marker
            .plan_local_storage_migration(first.source, history, &entry, cancel)
            .await?
    } else {
        Vec::new()
    };
    let history = match snapshot {
        Some(snapshot) => HistoryStart::Existing(snapshot),
        None => HistoryStart::Missing(
            marker
                .preflight_history_initialization(history, !selected.is_empty(), cancel)
                .await?,
        ),
    };
    Ok(StagedRun {
        history,
        selected,
        statements,
    })
}

async fn release_after_read_only_failure(
    marker: HeldMarker<'_>,
    failure: StorageUpError,
    cancel: &CancelToken,
) -> StorageUpError {
    if cancel.is_cancelled() {
        return failure;
    }
    match marker.release_unused(cancel).await {
        Ok(()) => failure,
        Err(cleanup) => StorageUpError::CleanupUnused {
            failure: Box::new(failure),
            cleanup,
        },
    }
}

fn local_sql_files(
    migrations: &[DiscoveredMigration],
) -> Result<Vec<SelectedFile<'_>>, SchemalaneError> {
    if migrations
        .windows(2)
        .any(|pair| pair[0].version >= pair[1].version)
    {
        return Err(SchemalaneError::Validation(
            "ClickHouse migrations must have distinct, ordered versions".to_owned(),
        ));
    }
    migrations
        .iter()
        .map(|migration| {
            match (
                &migration.source,
                migration.migration_type,
                migration.checksum,
            ) {
                (MigrationSource::SqlFile { content, .. }, MigrationType::Sql, Some(checksum)) => {
                    Ok(SelectedFile {
                        migration,
                        source: content,
                        checksum,
                    })
                }
                _ => Err(SchemalaneError::Validation(format!(
                    "ClickHouse requires versioned SQL and a checksum for {:?}",
                    migration.script
                ))),
            }
        })
        .collect()
}

fn select_pending_files<'a>(
    files: Vec<SelectedFile<'a>>,
    migrations: &[DiscoveredMigration],
    history: &[HistoryRecord],
) -> Result<Vec<SelectedFile<'a>>, SchemalaneError> {
    let mut scripts = HashSet::new();
    for row in history {
        if !row.success {
            return Err(SchemalaneError::FailedHistory(row.script.clone()));
        }
        let known_type = match row.migration_type.as_str() {
            "SQL" => row.version.is_some() && row.checksum.is_some(),
            "BASELINE" => row.version.is_some(),
            _ => false,
        };
        if !known_type || !scripts.insert(row.script.as_str()) {
            return Err(SchemalaneError::Drift(format!(
                "ClickHouse history has an unsupported or duplicate entry for {:?}",
                row.script
            )));
        }
    }
    let rows: Vec<_> = history.iter().map(shared_history_row).collect();
    SchemalaneMigrator::ensure_no_blocking_history(migrations, &rows)?;
    let by_script: HashMap<_, _> = rows
        .iter()
        .filter(|row| row.migration_type == "SQL")
        .map(|row| (row.script.as_str(), row))
        .collect();
    let baseline = baseline_version(&rows);
    let mut pending = Vec::new();
    for file in files {
        let migration = file.migration;
        if let Some(applied) = by_script.get(migration.script.as_str()) {
            let version = applied
                .version
                .as_deref()
                .and_then(|version| ParsedVersion::parse(version).ok());
            if version.as_ref() != Some(&migration.version) {
                return Err(SchemalaneError::Drift(format!(
                    "ClickHouse applied script {:?} has a different version",
                    migration.script
                )));
            }
        } else if !version_is_covered_by_baseline(&migration.version, baseline.as_ref()) {
            pending.push(file);
        }
    }
    Ok(pending)
}

fn shared_history_row(row: &HistoryRecord) -> HistoryRow {
    HistoryRow {
        installed_rank: row.installed_rank,
        version: row.version.clone(),
        description: row.description.clone(),
        migration_type: row.migration_type.clone(),
        script: row.script.clone(),
        checksum: row.checksum,
        installed_on: row.installed_on_ms.to_string(),
        execution_time: row.execution_time,
        success: row.success,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn migration(version: &str, script: &str, checksum: i32) -> DiscoveredMigration {
        DiscoveredMigration {
            version: ParsedVersion::parse(version).unwrap(),
            version_text: version.to_owned(),
            description_display: script.to_owned(),
            script: script.to_owned(),
            checksum: Some(checksum),
            migration_type: MigrationType::Sql,
            source: MigrationSource::SqlFile {
                path: script.into(),
                content: "DROP TABLE test".to_owned(),
            },
        }
    }

    fn applied(version: &str, script: &str, checksum: i32) -> HistoryRecord {
        HistoryRecord {
            installed_rank: 1,
            version: Some(version.to_owned()),
            description: script.to_owned(),
            migration_type: "SQL".to_owned(),
            script: script.to_owned(),
            checksum: Some(checksum),
            installed_by: "tester".to_owned(),
            installed_on_ms: 0,
            execution_time: 0,
            success: true,
        }
    }

    #[test]
    fn selects_ordered_pending_files_and_skips_exact_applied_versions() {
        let files = [
            migration("1", "V1__first.sql", 10),
            migration("2", "V2__second.sql", 20),
            migration("10", "V10__third.sql", 30),
        ];
        let history = [applied("1.0", "V1__first.sql", 10)];
        let planned =
            select_pending_files(local_sql_files(&files).unwrap(), &files, &history).unwrap();
        assert_eq!(
            planned
                .iter()
                .map(|file| file.migration.version_text.as_str())
                .collect::<Vec<_>>(),
            ["2", "10"]
        );
        let reverse = [files[2].clone(), files[1].clone()];
        assert!(local_sql_files(&reverse).is_err());
    }

    #[test]
    fn blocks_failed_rows_out_of_order_files_and_drift_before_migration_planning() {
        let files = [
            migration("1", "V1__first.sql", 10),
            migration("2", "V2__second.sql", 20),
        ];
        let reconcile = |history: &[HistoryRecord]| {
            select_pending_files(local_sql_files(&files).unwrap(), &files, history)
        };
        assert!(matches!(
            reconcile(&[applied("2", "V2__second.sql", 20)]),
            Err(SchemalaneError::Validation(_))
        ));
        assert!(matches!(
            reconcile(&[applied("1", "V1__first.sql", 11)]),
            Err(SchemalaneError::Drift(_))
        ));
        assert!(matches!(
            reconcile(&[applied("0", "V1__first.sql", 10)]),
            Err(SchemalaneError::Drift(_))
        ));
        let mut row = applied("1", "V1__first.sql", 10);
        row.success = false;
        assert!(matches!(
            reconcile(&[row]),
            Err(SchemalaneError::FailedHistory(_))
        ));
    }
}
