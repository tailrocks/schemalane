mod history_initialization;
mod storage_executor;

#[cfg(test)]
pub(super) use history_initialization::HistoryInitializationError;
pub(super) use storage_executor::{StorageUpError, StorageWriteError, run_storage_up};

use std::pin::pin;

use futures_util::future::{Either, select};

use crate::CancelToken;

use super::{
    bootstrap::{ProtocolUuid, RequestClass},
    history_contents::{HistoryRecord, HistorySnapshot, MigrationHistoryEntry, PendingRowError},
    history_definition::VerifiedHistoryLayout,
    marker_catalog::{
        CatalogMarker, CatalogMarkerError, backquoted, inspect_marker, qualified_marker,
    },
    reconciliation::ReplayRank,
    response::ResponseError,
    transport::{BoundTransport, CheckedPost, TransportError},
};

pub(super) struct HeldMarker<'target> {
    bound: BoundTransport<'target>,
    table_uuid: ProtocolUuid,
}

/// Evidence that the live durability settings were applied under this marker.
/// Permission to run migrations also requires the history and settlement proofs.
pub(super) struct DurableHistory<'target> {
    marker: HeldMarker<'target>,
    table: String,
    layout: VerifiedHistoryLayout,
}

impl<'target> DurableHistory<'target> {
    pub(super) fn table_uuid(&self) -> &ProtocolUuid {
        self.layout.table_uuid()
    }

    pub(super) fn marker_uuid(&self) -> &ProtocolUuid {
        self.marker.table_uuid()
    }

    pub(super) fn table(&self) -> &str {
        &self.table
    }

    pub(super) fn database(&self) -> &str {
        self.marker.bound.database()
    }

    async fn resume_pending(
        mut self,
        replay: ReplayRank,
        expected: &HistorySnapshot,
        cancel: &CancelToken,
    ) -> Result<RecordedPendingHistory<'target>, ResumePendingError> {
        let snapshot = self
            .marker
            .read_history_snapshot(&self.table, cancel)
            .await
            .map_err(ResumePendingError::Read)?;
        if snapshot.table_uuid() != self.layout.table_uuid() || !snapshot.same_contents(expected) {
            return Err(ResumePendingError::Changed);
        }
        let row = snapshot
            .rows()
            .last()
            .filter(|row| !row.success && row.installed_rank == replay.installed_rank())
            .ok_or(ResumePendingError::Changed)?
            .clone();
        confirm_idle_history(&mut self.marker, cancel)
            .await
            .map_err(ResumePendingError::Settlement)?;
        Ok(RecordedPendingHistory {
            durable: self,
            row,
            snapshot,
        })
    }

    /// Record the failure-by-default row and verify it before returning the run capability.
    pub(super) async fn record_pending(
        self,
        entry: MigrationHistoryEntry<'_>,
        cancel: &CancelToken,
    ) -> Result<RecordedPendingHistory<'target>, RecordPendingError> {
        self.record_pending_after(entry, None, cancel).await
    }

    async fn record_pending_after(
        mut self,
        entry: MigrationHistoryEntry<'_>,
        previous: Option<&HistorySnapshot>,
        cancel: &CancelToken,
    ) -> Result<RecordedPendingHistory<'target>, RecordPendingError> {
        let before = self
            .marker
            .read_history_snapshot(&self.table, cancel)
            .await
            .map_err(RecordPendingError::Read)?;
        if before.table_uuid() != self.layout.table_uuid()
            || previous.is_some_and(|snapshot| !snapshot.same_contents(&before))
        {
            return Err(RecordPendingError::HistoryChanged);
        }
        let expected = before.next_pending(entry)?;
        let marker_uuid = &self.marker.table_uuid;
        let expected_uuid = self.layout.table_uuid();
        let proof = async {
            let bound = &mut self.marker.bound;
            let pending = bound
                .observe_pending_mutations(marker_uuid, 0)
                .await
                .map_err(RecordPendingError::Preflight)?;
            if !pending.is_empty() {
                return Err(RecordPendingError::Unsettled);
            }
            if !bound
                .history_has_no_triggered_views(&self.table, expected_uuid)
                .await
                .map_err(RecordPendingError::Preflight)?
            {
                return Err(RecordPendingError::Target);
            }
            Ok(())
        };
        match select(pin!(cancel.cancelled()), pin!(proof)).await {
            Either::Right((result, _)) if !cancel.is_cancelled() => result?,
            _ => return Err(RecordPendingError::Cancelled),
        }

        let sql = expected.pending_insert_sql(self.marker.bound.database(), &self.table);
        let post = self
            .marker
            .bound
            .prepare_checked(RequestClass::Work, 0)
            .map_err(RecordPendingError::Prepare)?;
        let work_id = post.query_id().to_owned();
        match send_marker_write(post, &sql, cancel).await {
            Ok(()) => {}
            Err(error @ MarkerWriteError::Response(ResponseError::QueryException { .. })) => {
                return Err(RecordPendingError::Write(error));
            }
            Err(error) => {
                self.marker
                    .bound
                    .cancel_and_observe_empty_work(&work_id, 0)
                    .await
                    .map_err(RecordPendingError::Settlement)?;
                return Err(RecordPendingError::Write(error));
            }
        }

        let after = self
            .marker
            .read_history_snapshot(&self.table, cancel)
            .await
            .map_err(RecordPendingError::Read)?;
        if !before.confirms_append(&after, &expected) {
            return Err(RecordPendingError::HistoryChanged);
        }
        Ok(RecordedPendingHistory {
            durable: self,
            row: expected,
            snapshot: after,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ResumePendingError {
    #[error("ClickHouse replay was cancelled")]
    Cancelled,
    #[error("could not inspect previous ClickHouse migration work in this database")]
    Observe(#[source] TransportError),
    #[error("an earlier ClickHouse migration request is still active in this database")]
    ActiveWork,
    #[error("could not verify the existing unsuccessful ClickHouse history row")]
    Read(#[source] LockedHistoryError),
    #[error("ClickHouse pending history changed before replay")]
    Changed,
    #[error("could not confirm settlement before ClickHouse replay")]
    Settlement(#[source] RecordSuccessError),
}

pub(super) struct RecordedPendingHistory<'target> {
    durable: DurableHistory<'target>,
    row: HistoryRecord,
    snapshot: HistorySnapshot,
}

impl<'target> RecordedPendingHistory<'target> {
    #[cfg(test)]
    pub(super) fn simulate_completed_work_for_fixture(self) -> ExecutedMigration<'target> {
        ExecutedMigration { pending: self }
    }

    pub(super) fn installed_rank(&self) -> i32 {
        self.row.installed_rank
    }

    pub(super) fn history_uuid(&self) -> &ProtocolUuid {
        self.durable.table_uuid()
    }
}

/// A completed statement sequence and its pending history row on the verified server.
/// Only the executor in this module can construct this state after execution settles.
pub(super) struct ExecutedMigration<'target> {
    pending: RecordedPendingHistory<'target>,
}

impl<'target> ExecutedMigration<'target> {
    pub(super) async fn record_success(
        self,
        elapsed: std::time::Duration,
        cancel: &CancelToken,
    ) -> Result<VerifiedMigration<'target>, RecordSuccessError> {
        let RecordedPendingHistory {
            mut durable,
            mut row,
            snapshot,
        } = self.pending;
        let elapsed_ms =
            i32::try_from(elapsed.as_millis()).map_err(|_| RecordSuccessError::ExecutionTime)?;
        let before = durable
            .marker
            .read_history_snapshot(&durable.table, cancel)
            .await
            .map_err(RecordSuccessError::Read)?;
        if !snapshot.same_contents(&before) {
            return Err(RecordSuccessError::HistoryChanged);
        }
        confirm_idle_history(&mut durable.marker, cancel).await?;

        let sql = format!(
            "ALTER TABLE {}.{} UPDATE success = true, execution_time = {} \
             WHERE installed_rank = {} AND success = false",
            backquoted(durable.marker.bound.database()),
            backquoted(&durable.table),
            elapsed_ms,
            row.installed_rank,
        );
        let post = durable
            .marker
            .bound
            .prepare_checked(RequestClass::Work, 0)
            .map_err(RecordSuccessError::Prepare)?;
        let work_id = post.query_id().to_owned();
        match send_marker_write(post, &sql, cancel).await {
            Ok(()) => {}
            Err(error @ MarkerWriteError::Response(ResponseError::QueryException { .. })) => {
                return Err(RecordSuccessError::Write(error));
            }
            Err(error) => {
                durable
                    .marker
                    .bound
                    .cancel_and_observe_empty_work(&work_id, 0)
                    .await
                    .map_err(RecordSuccessError::Cancellation)?;
                return Err(RecordSuccessError::Write(error));
            }
        }

        confirm_idle_history(&mut durable.marker, cancel).await?;
        let after = durable
            .marker
            .read_history_snapshot(&durable.table, cancel)
            .await
            .map_err(RecordSuccessError::Read)?;
        row.success = true;
        row.execution_time = elapsed_ms;
        if !before.confirms_success(&after, &row) {
            return Err(RecordSuccessError::HistoryChanged);
        }
        Ok(VerifiedMigration {
            durable,
            snapshot: after,
        })
    }
}

/// Successful history and completed work, with the database marker still held.
pub(super) struct VerifiedMigration<'target> {
    durable: DurableHistory<'target>,
    snapshot: HistorySnapshot,
}

impl VerifiedMigration<'_> {
    pub(super) fn table_uuid(&self) -> &ProtocolUuid {
        self.durable.table_uuid()
    }

    pub(super) async fn release(
        mut self,
        cancel: &CancelToken,
    ) -> Result<(), CompletedReleaseError> {
        confirm_idle_history(&mut self.durable.marker, cancel)
            .await
            .map_err(CompletedReleaseError::Settlement)?;
        self.durable
            .marker
            .release_verified_marker(cancel)
            .await
            .map_err(CompletedReleaseError::Release)
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum CompletedReleaseError {
    #[error("could not confirm that ClickHouse migration work is settled before marker release")]
    Settlement(#[source] RecordSuccessError),
    #[error("could not confirm release of the completed ClickHouse migration's marker")]
    Release(#[source] ReleaseError),
}

async fn confirm_idle_history(
    marker: &mut HeldMarker<'_>,
    cancel: &CancelToken,
) -> Result<(), RecordSuccessError> {
    let check = async {
        let pending = marker
            .bound
            .observe_pending_mutations(&marker.table_uuid, 0)
            .await
            .map_err(RecordSuccessError::Observe)?;
        if !pending.is_empty()
            || !marker
                .bound
                .observe_work_idle(0)
                .await
                .map_err(RecordSuccessError::Observe)?
        {
            return Err(RecordSuccessError::Unsettled);
        }
        Ok(())
    };
    match select(pin!(cancel.cancelled()), pin!(check)).await {
        Either::Right((result, _)) if !cancel.is_cancelled() => result,
        _ => Err(RecordSuccessError::Cancelled),
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum RecordSuccessError {
    #[error("ClickHouse history execution time does not fit Int32 milliseconds")]
    ExecutionTime,
    #[error("ClickHouse history changed or failed exact success readback")]
    HistoryChanged,
    #[error("could not read ClickHouse history around the success mutation")]
    Read(#[source] LockedHistoryError),
    #[error("ClickHouse history settlement was cancelled")]
    Cancelled,
    #[error("could not verify ClickHouse mutation or work settlement")]
    Observe(#[source] TransportError),
    #[error("ClickHouse still reports active work or pending mutations")]
    Unsettled,
    #[error("could not prepare the ClickHouse history success mutation")]
    Prepare(#[source] TransportError),
    #[error("could not confirm the ClickHouse history success mutation")]
    Write(#[source] MarkerWriteError),
    #[error("could not cancel the ClickHouse history success mutation")]
    Cancellation(#[source] TransportError),
}

#[derive(Debug, thiserror::Error)]
pub(super) enum RecordPendingError {
    #[error("ClickHouse pending history preparation was cancelled")]
    Cancelled,
    #[error("could not read ClickHouse history around the pending write")]
    Read(#[source] LockedHistoryError),
    #[error(transparent)]
    Row(#[from] PendingRowError),
    #[error("could not verify ClickHouse mutation or history target state")]
    Preflight(#[source] TransportError),
    #[error("the ClickHouse target has pending mutations")]
    Unsettled,
    #[error("the ClickHouse history is not the verified MergeTree or has triggered views")]
    Target,
    #[error("could not prepare the ClickHouse pending INSERT")]
    Prepare(#[source] TransportError),
    #[error("could not confirm the ClickHouse pending INSERT")]
    Write(#[source] MarkerWriteError),
    #[error("could not settle the ClickHouse pending INSERT")]
    Settlement(#[source] TransportError),
    #[error("ClickHouse history failed exact pending-row readback")]
    HistoryChanged,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum HistoryDurabilityError {
    #[error("ClickHouse history preparation was cancelled")]
    Cancelled,
    #[error("could not verify ClickHouse history before reasserting its durability settings")]
    Before(#[source] TransportError),
    #[error("could not verify the required ClickHouse history write and marker release grants")]
    Grants(#[source] TransportError),
    #[error("could not verify the ClickHouse marker before changing history settings")]
    Marker(#[source] CatalogMarkerError),
    #[error("the ClickHouse marker changed before history settings could be reasserted")]
    MarkerLost,
    #[error("could not prepare the ClickHouse history settings write")]
    Prepare(#[source] TransportError),
    #[error("could not confirm the ClickHouse history settings write")]
    Write(#[source] MarkerWriteError),
    #[error("could not settle the ClickHouse history settings query")]
    Settlement(#[source] TransportError),
    #[error("could not verify ClickHouse history after reasserting its durability settings")]
    After(#[source] TransportError),
    #[error("the ClickHouse history UUID changed while reasserting durability settings")]
    HistoryChanged,
}

pub(super) struct LockedHistoryRead {
    _held: (),
}

#[derive(Debug, thiserror::Error)]
pub(super) enum LockedHistoryError {
    #[error("ClickHouse history read was cancelled")]
    Cancelled,
    #[error("could not verify the ClickHouse marker before reading history")]
    Marker(#[source] CatalogMarkerError),
    #[error("the ClickHouse marker changed before the history read")]
    MarkerLost,
    #[error(transparent)]
    Read(#[from] TransportError),
}

impl<'target> HeldMarker<'target> {
    async fn preflight_replay_work(
        &mut self,
        cancel: &CancelToken,
    ) -> Result<(), ResumePendingError> {
        let read = self.bound.observe_database_replay_idle(0);
        match select(pin!(cancel.cancelled()), pin!(read)).await {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                if result.map_err(ResumePendingError::Observe)? {
                    Ok(())
                } else {
                    Err(ResumePendingError::ActiveWork)
                }
            }
            _ => Err(ResumePendingError::Cancelled),
        }
    }

    pub(super) fn table_uuid(&self) -> &ProtocolUuid {
        &self.table_uuid
    }

    /// Read under the verified marker and its exclusive schema contract.
    pub(super) async fn read_history_snapshot(
        &mut self,
        history: &str,
        cancel: &CancelToken,
    ) -> Result<HistorySnapshot, LockedHistoryError> {
        match inspect_until_cancelled(
            &mut self.bound,
            cancel,
            LockedHistoryError::Marker,
            LockedHistoryError::Cancelled,
        )
        .await?
        {
            CatalogMarker::Owned { table_uuid } if table_uuid == self.table_uuid => {}
            _ => return Err(LockedHistoryError::MarkerLost),
        }
        let proof = LockedHistoryRead { _held: () };
        match select(
            pin!(cancel.cancelled()),
            pin!(self.bound.read_history_snapshot(&proof, history, 0)),
        )
        .await
        {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                result.map_err(LockedHistoryError::Read)
            }
            _ => Err(LockedHistoryError::Cancelled),
        }
    }

    /// Verify the grants and live durability settings under this held marker.
    pub(super) async fn prepare_durable_history_for_migration(
        mut self,
        history: &str,
        cancel: &CancelToken,
    ) -> Result<DurableHistory<'target>, HistoryDurabilityError> {
        let before = self.preflight_history_durability(history, cancel).await?;
        self.reassert_history_durability(history, &before, cancel)
            .await
    }

    async fn preflight_history_durability(
        &mut self,
        history: &str,
        cancel: &CancelToken,
    ) -> Result<VerifiedHistoryLayout, HistoryDurabilityError> {
        let before = inspect_history_until_cancelled(
            &mut self.bound,
            history,
            cancel,
            HistoryDurabilityError::Before,
        )
        .await?;
        match inspect_until_cancelled(
            &mut self.bound,
            cancel,
            HistoryDurabilityError::Marker,
            HistoryDurabilityError::Cancelled,
        )
        .await?
        {
            CatalogMarker::Owned { table_uuid } if table_uuid == self.table_uuid => {}
            _ => return Err(HistoryDurabilityError::MarkerLost),
        }

        match select(
            pin!(cancel.cancelled()),
            pin!(self.bound.require_history_migration_grants(history, 0)),
        )
        .await
        {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                result.map_err(HistoryDurabilityError::Grants)?;
            }
            _ => return Err(HistoryDurabilityError::Cancelled),
        }

        Ok(before)
    }

    /// From the dispatch boundary on, uncertainty consumes the marker capability.
    async fn reassert_history_durability(
        mut self,
        history: &str,
        before: &VerifiedHistoryLayout,
        cancel: &CancelToken,
    ) -> Result<DurableHistory<'target>, HistoryDurabilityError> {
        let sql = format!(
            "ALTER TABLE {}.{} MODIFY SETTING \
             fsync_after_insert = 1, fsync_part_directory = 1, \
             min_rows_to_fsync_after_merge = 1, number_of_free_entries_in_pool_to_execute_mutation = 0",
            backquoted(self.bound.database()),
            backquoted(history),
        );
        let post = self
            .bound
            .prepare_checked(RequestClass::Work, 0)
            .map_err(HistoryDurabilityError::Prepare)?;
        let work_id = post.query_id().to_owned();
        match send_marker_write(post, &sql, cancel).await {
            Ok(()) => {}
            Err(error @ MarkerWriteError::Response(ResponseError::QueryException { .. })) => {
                return Err(HistoryDurabilityError::Write(error));
            }
            Err(error) => {
                self.bound
                    .cancel_and_observe_empty_work(&work_id, 0)
                    .await
                    .map_err(HistoryDurabilityError::Settlement)?;
                return Err(HistoryDurabilityError::Write(error));
            }
        }

        let layout = inspect_history_until_cancelled(
            &mut self.bound,
            history,
            cancel,
            HistoryDurabilityError::After,
        )
        .await?;
        if layout.table_uuid() != before.table_uuid() {
            return Err(HistoryDurabilityError::HistoryChanged);
        }
        Ok(DurableHistory {
            marker: self,
            table: history.to_owned(),
            layout,
        })
    }

    /// Release after acquisition alone. The checked sessions stay private to this
    /// token, so no migration SQL can have been submitted through the token.
    pub(super) async fn release_unused(self, cancel: &CancelToken) -> Result<(), ReleaseError> {
        self.release_verified_marker(cancel).await
    }

    async fn release_verified_marker(mut self, cancel: &CancelToken) -> Result<(), ReleaseError> {
        match inspect_until_cancelled(
            &mut self.bound,
            cancel,
            ReleaseError::Preflight,
            ReleaseError::Cancelled,
        )
        .await?
        {
            CatalogMarker::Owned { table_uuid } if table_uuid == self.table_uuid => {}
            _ => return Err(ReleaseError::Lost),
        }

        let sql = format!(
            "DROP TABLE {} SYNC",
            qualified_marker(self.bound.database())
        );
        let drop_marker = self
            .bound
            .prepare_checked(RequestClass::Work, 0)
            .map_err(ReleaseError::Prepare)?;
        let work_id = drop_marker.query_id().to_owned();
        match send_marker_write(drop_marker, &sql, cancel).await {
            Ok(()) => {}
            Err(error @ MarkerWriteError::Response(ResponseError::QueryException { .. })) => {
                return Err(ReleaseError::Unconfirmed(error));
            }
            Err(error) => {
                self.bound
                    .cancel_and_observe_empty_work(&work_id, 0)
                    .await
                    .map_err(ReleaseError::Settlement)?;
                return Err(ReleaseError::Unconfirmed(error));
            }
        }

        match inspect_until_cancelled(
            &mut self.bound,
            cancel,
            ReleaseError::Verification,
            ReleaseError::Unconfirmed(MarkerWriteError::Cancelled),
        )
        .await?
        {
            CatalogMarker::Absent => Ok(()),
            CatalogMarker::Busy { table_uuid, .. } if table_uuid != self.table_uuid => Ok(()),
            _ => Err(ReleaseError::StillPresent),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum AcquireError {
    #[error("could not verify the ClickHouse marker before acquisition")]
    Preflight(#[source] CatalogMarkerError),
    #[error("the ClickHouse marker is held by run {run_id}")]
    Busy { run_id: String },
    #[error("ClickHouse marker acquisition was cancelled")]
    Cancelled,
    #[error("could not settle the ClickHouse marker creation query")]
    Settlement(#[source] TransportError),
    #[error("the ClickHouse marker already exists for this run")]
    AlreadyOwned,
    #[error("ClickHouse queries were prepared before marker acquisition")]
    QueryBeforeAcquisition,
    #[error("could not verify the ClickHouse privilege required to release the marker")]
    ReleasePrivilege(#[source] TransportError),
    #[error("could not prepare ClickHouse marker creation")]
    Prepare(#[source] TransportError),
    #[error("ClickHouse rejected marker creation")]
    Rejected(#[source] ResponseError),
    #[error("could not confirm the ClickHouse marker after attempting creation")]
    Verification(#[source] CatalogMarkerError),
    #[error("the ClickHouse marker no longer belongs to this run after confirmed creation")]
    Lost,
    #[error("the ClickHouse marker may still be created by the outstanding request")]
    Unconfirmed(#[source] MarkerWriteError),
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ReleaseError {
    #[error("ClickHouse marker release was cancelled before the drop")]
    Cancelled,
    #[error("could not verify the ClickHouse marker before release")]
    Preflight(#[source] CatalogMarkerError),
    #[error("ClickHouse marker release refused because ownership changed")]
    Lost,
    #[error("could not prepare ClickHouse marker release")]
    Prepare(#[source] TransportError),
    #[error("could not settle the ClickHouse marker release query")]
    Settlement(#[source] TransportError),
    #[error("could not confirm the ClickHouse marker release")]
    Unconfirmed(#[source] MarkerWriteError),
    #[error("could not verify the ClickHouse marker after release")]
    Verification(#[source] CatalogMarkerError),
    #[error("the ClickHouse catalog did not confirm removal of the original marker")]
    StillPresent,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum MarkerWriteError {
    #[error("marker write was cancelled")]
    Cancelled,
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Response(#[from] ResponseError),
}

/// Acquire the database marker with one create attempt and positive identity readback.
/// Taking ownership of the sessions prevents reacquisition after an uncertain result.
/// The caller signals cancellation and awaits this future through bounded cleanup.
pub(super) async fn acquire_marker<'target>(
    bound: BoundTransport<'target>,
    cancel: &CancelToken,
) -> Result<HeldMarker<'target>, AcquireError> {
    acquire_marker_inner(bound, cancel, false).await
}

async fn acquire_releasable_marker<'target>(
    bound: BoundTransport<'target>,
    cancel: &CancelToken,
) -> Result<HeldMarker<'target>, AcquireError> {
    acquire_marker_inner(bound, cancel, true).await
}

async fn acquire_marker_inner<'target>(
    mut bound: BoundTransport<'target>,
    cancel: &CancelToken,
    require_release_grant: bool,
) -> Result<HeldMarker<'target>, AcquireError> {
    if !bound
        .verified_sessions()
        .map_err(AcquireError::Prepare)?
        .has_only_bootstrap_queries()
    {
        return Err(AcquireError::QueryBeforeAcquisition);
    }
    match inspect_until_cancelled(
        &mut bound,
        cancel,
        AcquireError::Preflight,
        AcquireError::Cancelled,
    )
    .await?
    {
        CatalogMarker::Absent => {}
        CatalogMarker::Busy { run_id, .. } => {
            return Err(AcquireError::Busy {
                run_id: run_id.as_str().to_owned(),
            });
        }
        CatalogMarker::Owned { .. } => return Err(AcquireError::AlreadyOwned),
    }

    if cancel.is_cancelled() {
        return Err(AcquireError::Cancelled);
    }

    if require_release_grant {
        require_marker_cleanup_grant(&mut bound, cancel).await?;
    }

    let sessions = bound.verified_sessions().map_err(AcquireError::Prepare)?;
    let sql = format!(
        "CREATE TABLE {} (marker UInt8) ENGINE = Null COMMENT 'schemalane:v1:{}:{}'",
        qualified_marker(bound.database()),
        sessions.run_id().as_str(),
        sessions.expected_server().as_str(),
    );
    let create = bound
        .prepare_checked(RequestClass::Work, 0)
        .map_err(AcquireError::Prepare)?;
    let work_id = create.query_id().to_owned();
    let acknowledgement = match send_marker_write(create, &sql, cancel).await {
        Err(MarkerWriteError::Response(error @ ResponseError::QueryException { .. })) => {
            return Err(AcquireError::Rejected(error));
        }
        result => result,
    };
    if acknowledgement.is_err() {
        bound
            .cancel_and_observe_empty_work(&work_id, 0)
            .await
            .map_err(AcquireError::Settlement)?;
    }
    if cancel.is_cancelled() {
        return Err(AcquireError::Cancelled);
    }

    // An ambiguous acknowledgement never authorizes a retry. If the create was
    // applied, its unique run comment and table UUID are recoverable on control.
    match inspect_until_cancelled(
        &mut bound,
        cancel,
        AcquireError::Verification,
        AcquireError::Cancelled,
    )
    .await?
    {
        CatalogMarker::Owned { table_uuid } => Ok(HeldMarker { bound, table_uuid }),
        CatalogMarker::Absent | CatalogMarker::Busy { .. } => match acknowledgement {
            Ok(()) => Err(AcquireError::Lost),
            Err(error) => Err(AcquireError::Unconfirmed(error)),
        },
    }
}

async fn send_marker_write(
    post: CheckedPost<'_, '_>,
    sql: &str,
    cancel: &CancelToken,
) -> Result<(), MarkerWriteError> {
    match select(pin!(cancel.cancelled()), pin!(post.send(sql))).await {
        Either::Left(_) => Err(MarkerWriteError::Cancelled),
        Either::Right((Ok((response, id)), _)) => {
            response.completed().acknowledge_write(&id)?;
            Ok(())
        }
        Either::Right((Err(error), _)) => Err(error.into()),
    }
}

async fn require_marker_cleanup_grant(
    bound: &mut BoundTransport<'_>,
    cancel: &CancelToken,
) -> Result<(), AcquireError> {
    match select(
        pin!(cancel.cancelled()),
        pin!(bound.require_marker_release_grant()),
    )
    .await
    {
        Either::Right((result, _)) if !cancel.is_cancelled() => {
            result.map_err(AcquireError::ReleasePrivilege)?;
        }
        _ => return Err(AcquireError::Cancelled),
    }
    Ok(())
}

async fn inspect_until_cancelled<E>(
    bound: &mut BoundTransport<'_>,
    cancel: &CancelToken,
    on_error: fn(CatalogMarkerError) -> E,
    cancelled: E,
) -> Result<CatalogMarker, E> {
    match select(pin!(cancel.cancelled()), pin!(inspect_marker(bound))).await {
        Either::Right((result, _)) if !cancel.is_cancelled() => result.map_err(on_error),
        _ => Err(cancelled),
    }
}

async fn inspect_history_until_cancelled(
    bound: &mut BoundTransport<'_>,
    history: &str,
    cancel: &CancelToken,
    on_error: fn(TransportError) -> HistoryDurabilityError,
) -> Result<VerifiedHistoryLayout, HistoryDurabilityError> {
    match select(
        pin!(cancel.cancelled()),
        pin!(bound.inspect_history_layout(history, 0)),
    )
    .await
    {
        Either::Right((result, _)) if !cancel.is_cancelled() => result.map_err(on_error),
        _ => Err(HistoryDurabilityError::Cancelled),
    }
}
