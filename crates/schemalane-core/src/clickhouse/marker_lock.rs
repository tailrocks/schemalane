use std::pin::pin;

use futures_util::future::{Either, select};

use crate::CancelToken;

use super::{
    bootstrap::{ProtocolUuid, RequestClass},
    marker_catalog::{CatalogMarker, CatalogMarkerError, inspect_marker, qualified_marker},
    response::ResponseError,
    transport::{BoundTransport, CheckedPost, TransportError},
};

pub(super) struct HeldMarker<'target> {
    bound: BoundTransport<'target>,
    table_uuid: ProtocolUuid,
}

impl<'target> HeldMarker<'target> {
    pub(super) fn table_uuid(&self) -> &ProtocolUuid {
        &self.table_uuid
    }

    /// Release after acquisition alone. The checked sessions stay private to this
    /// token, so no migration SQL can have been submitted through the token.
    pub(super) async fn release_unused(mut self, cancel: &CancelToken) -> Result<(), ReleaseError> {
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
    mut bound: BoundTransport<'target>,
    cancel: &CancelToken,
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
