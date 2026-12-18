use std::pin::pin;

use futures_util::future::{Either, select};

use super::{
    AcquireError, BoundTransport, DurableHistory, HeldMarker, HistoryDurabilityError, HistoryWriteIntent,
    LockedHistoryError, MarkerWriteError, RecordSuccessError, ReleaseError, RequestClass,
    ResponseError, TransportError, acquire_releasable_marker, backquoted, confirm_idle_history,
    send_marker_write,
};
use crate::{
    CancelToken,
    clickhouse::{
        history_contents::{HistoryRecord, HistorySnapshot},
        history_definition::VerifiedHistoryLayout,
        policy::{FamilyError, StatementFamily, classify_families},
    },
    discovery::{DiscoveredMigration, MigrationSource, MigrationType},
    filename::ParsedVersion,
};

pub(in crate::clickhouse) struct RepairConfirmation(());

impl RepairConfirmation {
    pub(in crate::clickhouse) fn parse(value: Option<&str>) -> Result<Self, RepairError> {
        if value == Some("yes") {
            Ok(Self(()))
        } else {
            Err(RepairError::Confirmation)
        }
    }
}

pub(in crate::clickhouse) struct HistoryRepairReport {
    pub(in crate::clickhouse) removed: HistoryRecord,
    pub(in crate::clickhouse) current_file: RepairFileAudit,
}

pub(in crate::clickhouse) enum RepairFileAudit {
    Unavailable,
    Unparseable(FamilyError),
    ChecksumMatch(Vec<RepairStatement>),
}

pub(in crate::clickhouse) struct RepairStatement {
    pub(in crate::clickhouse) ordinal: usize,
    pub(in crate::clickhouse) family: StatementFamily,
    pub(in crate::clickhouse) repeat_risk: RepairRepeatRisk,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::clickhouse) enum RepairRepeatRisk {
    DataOrNameChange,
    ObjectState,
}

#[derive(Debug, thiserror::Error)]
pub(in crate::clickhouse) enum RepairError {
    #[error(
        "ClickHouse repair requires --confirm yes to confirm the applied prefix was reconciled"
    )]
    Confirmation,
    #[error(transparent)]
    Acquire(#[from] AcquireError),
    #[error(transparent)]
    History(#[from] LockedHistoryError),
    #[error("ClickHouse repair requires exactly one unsuccessful row at the highest rank")]
    NoTrailingFailure,
    #[error("ClickHouse repair was cancelled")]
    Cancelled,
    #[error("could not verify older ClickHouse migration requests")]
    ObservePreviousWork(#[source] TransportError),
    #[error("an earlier ClickHouse migration request is still active in this database")]
    PreviousWorkActive,
    #[error(transparent)]
    Durability(#[from] HistoryDurabilityError),
    #[error("could not verify that ClickHouse repair work has settled")]
    Settlement(#[source] RecordSuccessError),
    #[error("ClickHouse history changed or failed exact repair readback")]
    HistoryChanged,
    #[error("could not prepare the ClickHouse repair mutation")]
    Prepare(#[source] TransportError),
    #[error("could not confirm the ClickHouse repair mutation")]
    Write(#[source] MarkerWriteError),
    #[error("could not settle the ClickHouse repair query after cancellation or loss")]
    Cancellation(#[source] TransportError),
    #[error(transparent)]
    Release(#[from] ReleaseError),
    #[error("{failure}. Could not confirm release of the unused ClickHouse marker")]
    Cleanup {
        failure: Box<Self>,
        #[source]
        cleanup: ReleaseError,
    },
}

pub(in crate::clickhouse) async fn run_history_repair(
    bound: BoundTransport<'_>,
    history: &str,
    _: RepairConfirmation,
    migrations: &[DiscoveredMigration],
    cancel: &CancelToken,
) -> Result<HistoryRepairReport, RepairError> {
    let mut marker = acquire_releasable_marker(bound, cancel).await?;
    let ready = match marker.preflight_repair(history, cancel).await {
        Ok(ready) => ready,
        Err(failure) => {
            if cancel.is_cancelled() {
                return Err(failure);
            }
            return match marker.release_unused(cancel).await {
                Ok(()) => Err(failure),
                Err(cleanup) => Err(RepairError::Cleanup {
                    failure: Box::new(failure),
                    cleanup,
                }),
            };
        }
    };
    let durable = marker
        .reassert_history_durability(history, &ready.layout, cancel)
        .await?;
    let removed = durable
        .remove_failed_history(ready.expected, cancel)
        .await?;
    let current_file = audit_current_file(&removed, migrations);
    Ok(HistoryRepairReport {
        removed,
        current_file,
    })
}

struct RepairPreflight {
    layout: VerifiedHistoryLayout,
    expected: HistorySnapshot,
}

impl HeldMarker<'_> {
    async fn preflight_repair(
        &mut self,
        history: &str,
        cancel: &CancelToken,
    ) -> Result<RepairPreflight, RepairError> {
        let expected = self.read_history_snapshot(history, cancel).await?;
        if expected.sole_trailing_failure().is_none() {
            return Err(RepairError::NoTrailingFailure);
        }
        let previous_idle = match select(
            pin!(cancel.cancelled()),
            pin!(self.bound.observe_database_migration_work_idle(0)),
        )
        .await
        {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                result.map_err(RepairError::ObservePreviousWork)?
            }
            _ => return Err(RepairError::Cancelled),
        };
        if !previous_idle {
            return Err(RepairError::PreviousWorkActive);
        }
        confirm_idle_history(self, cancel)
            .await
            .map_err(RepairError::Settlement)?;
        let layout = self
            .preflight_history_durability(history, HistoryWriteIntent::Repair, cancel)
            .await?;
        if layout.table_uuid() != expected.table_uuid() {
            return Err(RepairError::HistoryChanged);
        }
        Ok(RepairPreflight { layout, expected })
    }
}

impl DurableHistory<'_> {
    async fn remove_failed_history(
        mut self,
        expected: HistorySnapshot,
        cancel: &CancelToken,
    ) -> Result<HistoryRecord, RepairError> {
        confirm_idle_history(&mut self.marker, cancel)
            .await
            .map_err(RepairError::Settlement)?;
        let before = self
            .marker
            .read_history_snapshot(&self.table, cancel)
            .await?;
        if before.table_uuid() != self.layout.table_uuid() || !before.same_contents(&expected) {
            return Err(RepairError::HistoryChanged);
        }
        let row = before
            .sole_trailing_failure()
            .ok_or(RepairError::HistoryChanged)?;
        let sql = format!(
            "ALTER TABLE {}.{} DELETE WHERE installed_rank = {} AND success = false",
            backquoted(self.marker.bound.database()),
            backquoted(&self.table),
            row.installed_rank,
        );
        let post = self
            .marker
            .bound
            .prepare_checked(RequestClass::Work, 0)
            .map_err(RepairError::Prepare)?;
        let query_id = post.query_id().to_owned();
        match send_marker_write(post, &sql, cancel).await {
            Ok(()) => {}
            Err(error @ MarkerWriteError::Response(ResponseError::QueryException { .. })) => {
                return Err(RepairError::Write(error));
            }
            Err(error) => {
                self.marker
                    .bound
                    .cancel_and_observe_empty_work(&query_id, 0)
                    .await
                    .map_err(RepairError::Cancellation)?;
                return Err(RepairError::Write(error));
            }
        }

        confirm_idle_history(&mut self.marker, cancel)
            .await
            .map_err(RepairError::Settlement)?;
        let after = self
            .marker
            .read_history_snapshot(&self.table, cancel)
            .await?;
        if !before.confirms_trailing_failure_removed(&after) {
            return Err(RepairError::HistoryChanged);
        }
        self.marker.release_verified_marker(cancel).await?;
        Ok(row.clone())
    }
}

fn audit_current_file(row: &HistoryRecord, migrations: &[DiscoveredMigration]) -> RepairFileAudit {
    let version = row
        .version
        .as_deref()
        .and_then(|version| ParsedVersion::parse(version).ok());
    let Some(file) = migrations.iter().find(|file| {
        file.script == row.script
            && version.as_ref() == Some(&file.version)
            && row.checksum.is_some()
            && row.checksum == file.checksum
            && row.migration_type == "SQL"
            && file.migration_type == MigrationType::Sql
    }) else {
        return RepairFileAudit::Unavailable;
    };
    let MigrationSource::SqlFile { content, .. } = &file.source else {
        return RepairFileAudit::Unavailable;
    };
    match classify_families(content) {
        Ok(statements) => RepairFileAudit::ChecksumMatch(
            statements
                .into_iter()
                .map(|classified| {
                    let repeat_risk = match classified.family {
                        StatementFamily::AlterTable
                        | StatementFamily::ExchangeTables
                        | StatementFamily::Insert
                        | StatementFamily::RenameTable
                        | StatementFamily::TruncateTable => RepairRepeatRisk::DataOrNameChange,
                        _ => RepairRepeatRisk::ObjectState,
                    };
                    RepairStatement {
                        ordinal: classified.statement.ordinal,
                        family: classified.family,
                        repeat_risk,
                    }
                })
                .collect(),
        ),
        Err(error) => RepairFileAudit::Unparseable(error),
    }
}
