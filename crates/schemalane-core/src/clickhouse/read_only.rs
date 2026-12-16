use std::pin::pin;

use futures_util::future::{Either, select};

use super::{
    bootstrap::ProtocolUuid,
    history_contents::{HistoryRecord, HistorySnapshot},
    insert_policy::{InsertPrefixError, check_insert_boundaries},
    marker_catalog::{CatalogMarker, CatalogMarkerError, inspect_marker},
    policy::{ClassifiedStatement, FamilyError, StatementFamily, classify_families},
    reconciliation::{
        SelectedFile, local_sql_files, select_pending_files, shared_history_row,
        validate_applied_versions, validate_history_shape,
    },
    transport::{BoundTransport, TransportError},
};
use crate::{
    CancelToken, SchemalaneError,
    discovery::DiscoveredMigration,
    report::{MigrationState, StatusReport, build_status_report, future_scripts},
};

pub(super) struct ReadOnlyStatus {
    pub(super) report: StatusReport,
    pub(super) marker_run: Option<ProtocolUuid>,
    pub(super) in_progress: Option<InProgressMigration>,
}

pub(super) struct InProgressMigration {
    pub(super) installed_rank: i32,
    pub(super) version: Option<String>,
    pub(super) script: String,
}

pub(super) struct DryRunFile<'sql> {
    pub(super) script: &'sql str,
    pub(super) sql: &'sql str,
    pub(super) statements: Vec<ClassifiedStatement>,
}

/// The files a run would apply, and the applied scripts newer than every local file.
pub(super) struct DryRunPlan<'sql> {
    pub(super) files: Vec<DryRunFile<'sql>>,
    pub(super) future: Vec<String>,
}

/// Catalog observations for status and validation. This conveys no write capability.
pub(super) struct ReadOnlyObservation {
    database: String,
    history_name: String,
    marker_run: Option<ProtocolUuid>,
    snapshot: Option<HistorySnapshot>,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ReadOnlyError {
    #[error("ClickHouse read-only operation was cancelled")]
    Cancelled,
    #[error("could not verify the ClickHouse marker while reading status")]
    Marker(#[source] CatalogMarkerError),
    #[error("could not read the verified ClickHouse migration history")]
    Read(#[source] TransportError),
    #[error("ClickHouse marker or history changed during the read")]
    Changed,
    #[error(
        "ClickHouse migration {script:?} may be in progress under marker {run_id}{context}",
        context = earlier_failure_context(.earlier_failures)
    )]
    InProgress {
        script: String,
        run_id: String,
        earlier_failures: Vec<String>,
    },
    #[error(transparent)]
    Validation(#[from] SchemalaneError),
    #[error("could not read ClickHouse statements in {script:?}")]
    Script {
        script: String,
        #[source]
        source: FamilyError,
    },
    #[error("invalid ClickHouse INSERT in {script:?}, statement {ordinal} at byte {offset}")]
    Insert {
        script: String,
        ordinal: usize,
        offset: usize,
        #[source]
        source: InsertPrefixError,
    },
}

pub(super) async fn observe_read_only(
    bound: BoundTransport<'_>,
    history_name: &str,
    cancel: &CancelToken,
) -> Result<ReadOnlyObservation, ReadOnlyError> {
    let mut bound = bound.into_read_only();
    let observe = async {
        let before = inspect_marker(&mut bound)
            .await
            .map_err(ReadOnlyError::Marker)?;
        let snapshot = read_without_marker(&mut bound, history_name).await?;
        let after = inspect_marker(&mut bound)
            .await
            .map_err(ReadOnlyError::Marker)?;
        if before != after {
            return Err(ReadOnlyError::Changed);
        }
        let marker_run = match after {
            CatalogMarker::Absent => None,
            CatalogMarker::Busy { run_id, .. } => Some(run_id),
            CatalogMarker::Owned { .. } => return Err(ReadOnlyError::Changed),
        };
        // A runner can complete and remove its marker between two absent observations.
        // Recheck a trailing unsuccessful row before presenting it as a stopped run.
        if marker_run.is_none()
            && let Some(snapshot) = &snapshot
            && snapshot.rows().last().is_some_and(|row| !row.success)
        {
            let reread = read_without_marker(&mut bound, history_name).await?;
            let marker = inspect_marker(&mut bound)
                .await
                .map_err(ReadOnlyError::Marker)?;
            if !matches!(marker, CatalogMarker::Absent)
                || !reread
                    .as_ref()
                    .is_some_and(|right| snapshot.same_contents(right))
            {
                return Err(ReadOnlyError::Changed);
            }
        }
        Ok(ReadOnlyObservation {
            database: bound.database().to_owned(),
            history_name: history_name.to_owned(),
            marker_run,
            snapshot,
        })
    };
    match select(pin!(cancel.cancelled()), pin!(observe)).await {
        Either::Right((result, _)) if !cancel.is_cancelled() => result,
        _ => Err(ReadOnlyError::Cancelled),
    }
}

async fn read_without_marker(
    bound: &mut BoundTransport<'_>,
    history: &str,
) -> Result<Option<HistorySnapshot>, ReadOnlyError> {
    match bound.observe_history_rows(history, 0).await {
        Ok(snapshot) => Ok(Some(snapshot)),
        Err(TransportError::HistoryMissing) => Ok(None),
        Err(error) => Err(ReadOnlyError::Read(error)),
    }
}

impl ReadOnlyObservation {
    fn rows(&self) -> &[HistoryRecord] {
        self.snapshot
            .as_ref()
            .map_or_else(|| &[][..], HistorySnapshot::rows)
    }

    fn active_row(&self) -> Option<(&HistoryRecord, &ProtocolUuid)> {
        self.rows()
            .last()
            .filter(|row| !row.success)
            .zip(self.marker_run.as_ref())
    }

    pub(super) fn status(
        &self,
        migrations: &[DiscoveredMigration],
    ) -> Result<ReadOnlyStatus, ReadOnlyError> {
        let _ = local_sql_files(migrations)?;
        validate_history_shape(self.rows())?;
        validate_applied_versions(migrations, self.rows())?;
        let history: Vec<_> = self.rows().iter().map(shared_history_row).collect();
        let mut report =
            build_status_report(&self.database, &self.history_name, migrations, &history);
        let in_progress = if let Some((row, _)) = self.active_row() {
            report.migrations.retain(|entry| {
                entry.state != MigrationState::Failed
                    || entry.installed_rank != Some(row.installed_rank)
            });
            report.summary.failed = report
                .migrations
                .iter()
                .filter(|entry| entry.state == MigrationState::Failed)
                .count();
            Some(InProgressMigration {
                installed_rank: row.installed_rank,
                version: row.version.clone(),
                script: row.script.clone(),
            })
        } else {
            None
        };
        Ok(ReadOnlyStatus {
            report,
            marker_run: self.marker_run.clone(),
            in_progress,
        })
    }

    pub(super) fn validate(&self, migrations: &[DiscoveredMigration]) -> Result<(), ReadOnlyError> {
        self.pending_files(migrations)?;
        Ok(())
    }

    /// Dry-run spans are lexical observations and do not authorize execution.
    pub(super) fn dry_run<'sql>(
        &self,
        migrations: &'sql [DiscoveredMigration],
    ) -> Result<DryRunPlan<'sql>, ReadOnlyError> {
        let pending = self.pending_files(migrations)?;
        let history: Vec<_> = self.rows().iter().map(shared_history_row).collect();
        let future = future_scripts(migrations, &history);
        let files = pending
            .into_iter()
            .map(|file| {
                let script = file.migration.script.as_str();
                let statements =
                    classify_families(file.source).map_err(|source| ReadOnlyError::Script {
                        script: script.to_owned(),
                        source,
                    })?;
                for statement in &statements {
                    if statement.family == StatementFamily::Insert {
                        let span = &statement.statement;
                        check_insert_boundaries(
                            &file.source[span.range.clone()],
                            &self.database,
                            &self.history_name,
                        )
                        .map_err(|source| ReadOnlyError::Insert {
                            script: script.to_owned(),
                            ordinal: span.ordinal,
                            offset: span.range.start,
                            source,
                        })?;
                    }
                }
                Ok(DryRunFile {
                    script,
                    sql: file.source,
                    statements,
                })
            })
            .collect::<Result<_, ReadOnlyError>>()?;
        Ok(DryRunPlan { files, future })
    }

    fn pending_files<'sql>(
        &self,
        migrations: &'sql [DiscoveredMigration],
    ) -> Result<Vec<SelectedFile<'sql>>, ReadOnlyError> {
        let files = local_sql_files(migrations)?;
        // A trailing in-progress row takes precedence in validation. Keep
        // earlier failed scripts in the error and in the status report.
        if let Some((row, run_id)) = self.active_row() {
            validate_history_shape(self.rows())?;
            return Err(ReadOnlyError::InProgress {
                script: row.script.clone(),
                run_id: run_id.as_str().to_owned(),
                earlier_failures: self
                    .rows()
                    .iter()
                    .filter(|earlier| {
                        !earlier.success && earlier.installed_rank < row.installed_rank
                    })
                    .map(|earlier| earlier.script.clone())
                    .collect(),
            });
        }
        Ok(select_pending_files(files, migrations, self.rows())?)
    }
}

fn earlier_failure_context(earlier_failures: &[String]) -> String {
    if earlier_failures.is_empty() {
        String::new()
    } else {
        format!(". Earlier failed migrations {earlier_failures:?}")
    }
}

#[cfg(test)]
mod tests {
    use super::ReadOnlyError;

    #[test]
    fn in_progress_diagnostic_escapes_and_quotes_each_failed_script() {
        let display = ReadOnlyError::InProgress {
            script: "V3__active\n.sql".to_owned(),
            run_id: "run-id".to_owned(),
            earlier_failures: vec![
                "V1__data,\t\u{1b}[31m\n.sql".to_owned(),
                "V2__previous.sql".to_owned(),
            ],
        }
        .to_string();

        assert_eq!(
            display,
            r#"ClickHouse migration "V3__active\n.sql" may be in progress under marker run-id. Earlier failed migrations ["V1__data,\t\u{1b}[31m\n.sql", "V2__previous.sql"]"#,
        );
        assert!(!display.chars().any(char::is_control));
    }
}
