use super::{
    bootstrap::{ProtocolUuid, RequestClass},
    marker_catalog::{CatalogMarker, CatalogMarkerError, inspect_marker, qualified_marker},
    response::ResponseError,
    transport::{BoundTransport, TransportError},
};

pub(super) struct HeldMarker<'target> {
    bound: BoundTransport<'target>,
    table_uuid: ProtocolUuid,
}

impl<'target> HeldMarker<'target> {
    pub(super) fn table_uuid(&self) -> &ProtocolUuid {
        &self.table_uuid
    }

    pub(super) fn bound(&mut self) -> &mut BoundTransport<'target> {
        &mut self.bound
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum AcquireError {
    #[error("could not verify the ClickHouse marker before acquisition")]
    Preflight(#[source] CatalogMarkerError),
    #[error("the ClickHouse marker is held by run {run_id}")]
    Busy { run_id: String },
    #[error("the ClickHouse marker already exists for this run")]
    AlreadyOwned,
    #[error("could not prepare ClickHouse marker creation")]
    Prepare(#[source] TransportError),
    #[error("ClickHouse rejected marker creation")]
    Rejected(#[source] ResponseError),
    #[error("could not confirm the ClickHouse marker after attempting creation")]
    Verification(#[source] CatalogMarkerError),
    #[error("the ClickHouse marker no longer belongs to this run after confirmed creation")]
    Lost,
    #[error("the ClickHouse marker may still be created by the outstanding request")]
    Unconfirmed(#[source] CreateError),
}

#[derive(Debug, thiserror::Error)]
pub(super) enum CreateError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Response(#[from] ResponseError),
}

/// Acquire the database marker with one create attempt and positive identity readback.
/// Taking ownership of the sessions prevents reacquisition after an uncertain result.
/// An async cancellation can leave the marker in place for operator reconciliation.
pub(super) async fn acquire_marker(
    mut bound: BoundTransport<'_>,
) -> Result<HeldMarker<'_>, AcquireError> {
    match inspect_marker(&mut bound)
        .await
        .map_err(AcquireError::Preflight)?
    {
        CatalogMarker::Absent => {}
        CatalogMarker::Busy { run_id, .. } => {
            return Err(AcquireError::Busy {
                run_id: run_id.as_str().to_owned(),
            });
        }
        CatalogMarker::Owned { .. } => return Err(AcquireError::AlreadyOwned),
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
    let acknowledgement = match create.send(&sql).await {
        Ok((response, id)) => match response.completed().acknowledge_write(&id) {
            Err(error @ ResponseError::QueryException { .. }) => {
                return Err(AcquireError::Rejected(error));
            }
            result => result.map_err(CreateError::from),
        },
        Err(error) => Err(CreateError::from(error)),
    };

    // An ambiguous acknowledgement never authorizes a retry. If the create was
    // applied, its unique run comment and table UUID are recoverable on control.
    match inspect_marker(&mut bound)
        .await
        .map_err(AcquireError::Verification)?
    {
        CatalogMarker::Owned { table_uuid } => Ok(HeldMarker { bound, table_uuid }),
        CatalogMarker::Absent | CatalogMarker::Busy { .. } => match acknowledgement {
            Ok(()) => Err(AcquireError::Lost),
            Err(error) => Err(AcquireError::Unconfirmed(error)),
        },
    }
}
