use std::time::Instant;

use super::super::{
    AcquireError, CompletedReleaseError, HeldMarker, HistoryInitializationError,
    HistoryWriteIntent, LockedHistoryError, ProtocolUuid, RecordSuccessError, ReleaseError,
    VerifiedMigration, acquire_releasable_marker, replay::validate_repeat_safe_comment,
};
use super::{PendingStorageWrites, StorageWrite, StorageWriteError};
use crate::{
    CancelToken, SchemalaneError,
    clickhouse::{
        history_contents::HistorySnapshot,
        reconciliation::{SelectedFile, local_sql_files, select_pending_files},
        transport::{BoundTransport, StoragePrivilege, TransportError},
    },
    discovery::DiscoveredMigration,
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
    let marker = acquire_releasable_marker(bound, cancel).await?;
    apply_under_marker(
        marker,
        files,
        migrations,
        history,
        installed_by,
        installed_on_ms,
        cancel,
    )
    .await
}

pub(in crate::clickhouse::marker_lock) async fn apply_under_marker(
    mut marker: HeldMarker<'_>,
    files: Vec<SelectedFile<'_>>,
    migrations: &[DiscoveredMigration],
    history: &str,
    installed_by: &str,
    installed_on_ms: i64,
    cancel: &CancelToken,
) -> Result<usize, StorageUpError> {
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

    if selected.iter().any(SelectedFile::repeat_safe) {
        if let Err(source) = marker
            .bound
            .require_storage_write_grant(history, StoragePrivilege::AlterComment, 0)
            .await
        {
            let failure = StorageWriteError::Catalog { ordinal: 0, source }.into();
            return Err(release_after_read_only_failure(marker, failure, cancel).await);
        }
        if let HistoryStart::Existing(snapshot) = &history_start
            && let Err(failure) = validate_repeat_safe_comment(snapshot)
        {
            return Err(release_after_read_only_failure(marker, failure.into(), cancel).await);
        }
    }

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
    let before = match marker
        .preflight_history_durability(history, HistoryWriteIntent::Migration, cancel)
        .await
    {
        Ok(before) => before,
        Err(error) => {
            let failure = StorageWriteError::Durability(error).into();
            if initialized {
                if marker.cleanup_started || cancel.is_cancelled() {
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
    let mut durable = marker
        .reassert_history_durability(history, &before, cancel)
        .await
        .map_err(StorageWriteError::Durability)?;
    let pending = if snapshot.sole_trailing_failure().is_some() {
        durable.resume_file(&snapshot, first, cancel).await?
    } else {
        durable
            .stamp_file(&snapshot, first, installed_by, installed_on_ms, cancel)
            .await?;
        durable
            .record_pending_after(
                first.history_entry(installed_by, installed_on_ms),
                Some(&snapshot),
                cancel,
            )
            .await
            .map_err(StorageWriteError::Pending)?
    };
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
                if completed.durable.marker.cleanup_started || cancel.is_cancelled() {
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
        completed
            .durable
            .stamp_file(
                &completed.snapshot,
                next,
                installed_by,
                installed_on_ms,
                cancel,
            )
            .await?;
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
    let selected = if let Some(snapshot) = &snapshot
        && let Some(failed_row) = snapshot.sole_trailing_failure()
    {
        let prior = &rows[..rows.len() - 1];
        let pending = select_pending_files(files, migrations, prior)?;
        if !pending
            .first()
            .map(|file| file.can_replay(snapshot))
            .transpose()?
            .unwrap_or(false)
        {
            return Err(SchemalaneError::FailedHistory(failed_row.script.clone()).into());
        }
        pending
    } else {
        select_pending_files(files, migrations, rows)?
    };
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
    if marker.cleanup_started || cancel.is_cancelled() {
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
