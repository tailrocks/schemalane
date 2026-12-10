use std::pin::pin;

use futures_util::future::{Either, select};

use super::{
    CatalogMarker, CatalogMarkerError, CompletedReleaseError, HeldMarker, LockedHistoryError,
    MarkerWriteError, ProtocolUuid, RecordSuccessError, RequestClass, ResponseError,
    TransportError, backquoted, confirm_idle_history, inspect_until_cancelled, send_marker_write,
};
use crate::{
    CancelToken,
    clickhouse::{history_contents::HistorySnapshot, transport::random_uuid},
};

#[derive(Debug, thiserror::Error)]
pub(in crate::clickhouse) enum HistoryInitializationError {
    #[error("ClickHouse history initialization was cancelled")]
    Cancelled,
    #[error("could not verify the ClickHouse marker before history initialization")]
    Marker(#[source] CatalogMarkerError),
    #[error("the ClickHouse marker changed before history initialization")]
    MarkerLost,
    #[error("could not prove ClickHouse history initialization prerequisites")]
    Preflight(#[source] TransportError),
    #[error("could not verify ClickHouse settlement access and state before history creation")]
    PreflightSettlement(#[source] RecordSuccessError),
    #[error("could not prepare ClickHouse history creation")]
    Prepare(#[source] TransportError),
    #[error("could not confirm ClickHouse history creation")]
    Write(#[source] MarkerWriteError),
    #[error("could not settle the ClickHouse history creation query")]
    Settlement(#[source] TransportError),
    #[error("could not verify the new ClickHouse history table")]
    Read(#[source] LockedHistoryError),
    #[error("ClickHouse history creation did not produce the expected empty table and UUID")]
    UnexpectedTable,
}

impl HeldMarker<'_> {
    pub(super) async fn preflight_history_initialization(
        &mut self,
        history: &str,
        will_write_history: bool,
        cancel: &CancelToken,
    ) -> Result<ProtocolUuid, HistoryInitializationError> {
        confirm_idle_history(self, cancel)
            .await
            .map_err(HistoryInitializationError::PreflightSettlement)?;
        let preflight = async {
            self.bound.require_history_create_grants(history, 0).await?;
            self.bound.require_history_read_settings(0).await?;
            if will_write_history {
                self.bound
                    .require_history_migration_grants(history, 0)
                    .await?;
            }
            random_uuid()
        };
        match select(pin!(cancel.cancelled()), pin!(preflight)).await {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                result.map_err(HistoryInitializationError::Preflight)
            }
            _ => Err(HistoryInitializationError::Cancelled),
        }
    }

    pub(super) async fn initialize_history(
        &mut self,
        history: &str,
        uuid: &ProtocolUuid,
        cancel: &CancelToken,
    ) -> Result<HistorySnapshot, HistoryInitializationError> {
        match inspect_until_cancelled(
            &mut self.bound,
            cancel,
            HistoryInitializationError::Marker,
            HistoryInitializationError::Cancelled,
        )
        .await?
        {
            CatalogMarker::Owned { table_uuid } if table_uuid == self.table_uuid => {}
            _ => return Err(HistoryInitializationError::MarkerLost),
        }
        let sql = history_create_sql(self.bound.database(), history, uuid);
        let post = self
            .bound
            .prepare_checked(RequestClass::Work, 0)
            .map_err(HistoryInitializationError::Prepare)?;
        let query_id = post.query_id().to_owned();
        match send_marker_write(post, &sql, cancel).await {
            Ok(()) => {}
            Err(error @ MarkerWriteError::Response(ResponseError::QueryException { .. })) => {
                return Err(HistoryInitializationError::Write(error));
            }
            Err(error) => {
                self.bound
                    .cancel_and_observe_empty_work(&query_id, 0)
                    .await
                    .map_err(HistoryInitializationError::Settlement)?;
                return Err(HistoryInitializationError::Write(error));
            }
        }

        let history = self
            .read_history_snapshot(history, cancel)
            .await
            .map_err(HistoryInitializationError::Read)?;
        if history.table_uuid() != uuid || !history.rows().is_empty() {
            return Err(HistoryInitializationError::UnexpectedTable);
        }
        Ok(history)
    }

    pub(super) async fn release_after_history_initialization(
        mut self,
        cancel: &CancelToken,
    ) -> Result<(), CompletedReleaseError> {
        confirm_idle_history(&mut self, cancel)
            .await
            .map_err(CompletedReleaseError::Settlement)?;
        self.release_verified_marker(cancel)
            .await
            .map_err(CompletedReleaseError::Release)
    }
}

fn history_create_sql(database: &str, history: &str, uuid: &ProtocolUuid) -> String {
    format!(
        "CREATE TABLE {}.{} UUID '{}' (\
         installed_rank Int32, version Nullable(String), description String, type String, \
         script String, checksum Nullable(Int32), installed_by String, \
         installed_on DateTime64(3, 'UTC') DEFAULT now64(3), execution_time Int32, success Bool\
         ) ENGINE = MergeTree ORDER BY installed_rank SETTINGS fsync_after_insert = 1, \
         fsync_part_directory = 1, min_rows_to_fsync_after_merge = 1, \
         number_of_free_entries_in_pool_to_execute_mutation = 0",
        backquoted(database),
        backquoted(history),
        uuid.as_str(),
    )
}
