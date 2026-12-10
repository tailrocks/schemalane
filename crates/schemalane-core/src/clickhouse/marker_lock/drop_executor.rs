use std::{borrow::Cow, collections::HashSet, pin::pin};

use futures_util::future::{Either, select};

use super::{
    CatalogMarker, CatalogMarkerError, ExecutedMigration, HeldMarker, HistoryDurabilityError,
    MarkerWriteError, ProtocolUuid, RecordPendingError, RecordedPendingHistory,
    inspect_until_cancelled, send_marker_write,
};
use crate::CancelToken;
use crate::clickhouse::{
    bootstrap::RequestClass,
    drop_policy::DropOperation,
    execution_policy::{OperationShape, ShapeError, parse_known_write_shapes},
    history_contents::MigrationHistoryEntry,
    marker_catalog::backquoted,
    response::ResponseError,
    transport::{StorageObservation, TransportError},
};

pub(in crate::clickhouse) struct PendingStorageDrops<'target, 'sql> {
    pending: RecordedPendingHistory<'target>,
    statements: Vec<StorageDrop<'sql>>,
}

struct StorageDrop<'sql> {
    ordinal: u32,
    if_exists: bool,
    targets: Vec<DropTarget<'sql>>,
}

struct DropTarget<'sql> {
    name: Cow<'sql, str>,
    expected: Option<ProtocolUuid>,
}

impl<'target> HeldMarker<'target> {
    /// Stage the currently supported local-storage DROP path through the pending history write.
    /// Every target in the file is checked before any history write.
    pub(in crate::clickhouse) async fn prepare_storage_drop_migration<'sql>(
        mut self,
        source: &'sql str,
        history: &str,
        entry: MigrationHistoryEntry<'_>,
        cancel: &CancelToken,
    ) -> Result<PendingStorageDrops<'target, 'sql>, StorageDropError> {
        if !crate::checksum::calculate_checksum(entry.script, source.as_bytes())
            .is_ok_and(|checksum| checksum == entry.checksum)
        {
            return Err(StorageDropError::Checksum);
        }
        let shapes = parse_known_write_shapes(source, self.bound.database(), history)?;
        let mut names_removed = HashSet::new();
        let mut statements = Vec::with_capacity(shapes.len());
        self.require_storage_drop_marker(cancel).await?;
        for shape in shapes {
            let ordinal = u32::try_from(shape.ordinal)
                .map_err(|_| StorageDropError::Unsupported(shape.ordinal))?;
            let OperationShape::Drop(syntax) = shape.operation else {
                return Err(StorageDropError::Unsupported(shape.ordinal));
            };
            if syntax.operation != DropOperation::Table {
                return Err(StorageDropError::Unsupported(shape.ordinal));
            }
            let mut targets = Vec::with_capacity(syntax.targets.len());
            for name in syntax.targets {
                let expected = if names_removed.insert(name.clone()) {
                    let grant = self.bound.require_target_drop_grant(&name, ordinal);
                    match select(pin!(cancel.cancelled()), pin!(grant)).await {
                        Either::Right((result, _)) if !cancel.is_cancelled() => {
                            result
                                .map_err(|source| StorageDropError::Catalog { ordinal, source })?;
                        }
                        _ => return Err(StorageDropError::Cancelled),
                    }
                    self.observe_drop_target(&name, history, ordinal, cancel)
                        .await?
                } else {
                    None
                };
                if expected.is_none() && !syntax.if_exists {
                    return Err(StorageDropError::TargetChanged {
                        ordinal,
                        name: name.into_owned(),
                    });
                }
                targets.push(DropTarget { name, expected });
            }
            statements.push(StorageDrop {
                ordinal,
                if_exists: syntax.if_exists,
                targets,
            });
        }
        let durable = self
            .prepare_durable_history_for_migration(history, cancel)
            .await
            .map_err(StorageDropError::Durability)?;
        let pending = durable
            .record_pending(entry, cancel)
            .await
            .map_err(StorageDropError::Pending)?;
        Ok(PendingStorageDrops {
            pending,
            statements,
        })
    }

    async fn require_storage_drop_marker(
        &mut self,
        cancel: &CancelToken,
    ) -> Result<(), StorageDropError> {
        let state = inspect_until_cancelled(
            &mut self.bound,
            cancel,
            StorageDropError::Marker,
            StorageDropError::Cancelled,
        )
        .await?;
        if matches!(state, CatalogMarker::Owned { table_uuid } if table_uuid == self.table_uuid) {
            Ok(())
        } else {
            Err(StorageDropError::MarkerLost)
        }
    }

    async fn observe_drop_target(
        &mut self,
        name: &str,
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<Option<ProtocolUuid>, StorageDropError> {
        let observation = match select(
            pin!(cancel.cancelled()),
            pin!(self.bound.observe_storage_target(name, history, ordinal)),
        )
        .await
        {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                result.map_err(|source| StorageDropError::Catalog { ordinal, source })?
            }
            _ => return Err(StorageDropError::Cancelled),
        };
        match observation {
            StorageObservation::Vacant => Ok(None),
            StorageObservation::Local {
                uuid,
                has_triggered_views: false,
            } => Ok(Some(uuid)),
            StorageObservation::Local {
                has_triggered_views: true,
                ..
            } => Err(StorageDropError::TargetChanged {
                ordinal,
                name: name.to_owned(),
            }),
        }
    }
}

impl<'target> PendingStorageDrops<'target, '_> {
    /// Execute each planned DROP once, checking presence and UUID again before sending it.
    /// A confirmed acknowledgement must be followed by proof of every target's absence.
    pub(in crate::clickhouse) async fn execute(
        mut self,
        cancel: &CancelToken,
    ) -> Result<ExecutedMigration<'target>, StorageDropError> {
        let durable = &mut self.pending.durable;
        let marker = &mut durable.marker;
        let history = durable.table.as_str();
        for statement in self.statements {
            marker.require_storage_drop_marker(cancel).await?;
            for target in &statement.targets {
                let observed = marker
                    .observe_drop_target(&target.name, history, statement.ordinal, cancel)
                    .await?;
                if observed != target.expected {
                    return Err(StorageDropError::TargetChanged {
                        ordinal: statement.ordinal,
                        name: target.name.clone().into_owned(),
                    });
                }
            }
            let database = backquoted(marker.bound.database());
            let names = statement
                .targets
                .iter()
                .map(|target| format!("{database}.{}", backquoted(&target.name)))
                .collect::<Vec<_>>()
                .join(", ");
            let condition = if statement.if_exists {
                "IF EXISTS "
            } else {
                ""
            };
            let sql = format!("DROP TABLE {condition}{names} SYNC");
            let ordinal = statement.ordinal;
            let post = marker
                .bound
                .prepare_checked(RequestClass::Work, ordinal)
                .map_err(|source| StorageDropError::Catalog { ordinal, source })?;
            let work_id = post.query_id().to_owned();
            match send_marker_write(post, &sql, cancel).await {
                Ok(()) => {}
                Err(source @ MarkerWriteError::Response(ResponseError::QueryException { .. })) => {
                    return Err(StorageDropError::Write { ordinal, source });
                }
                Err(source) => {
                    marker
                        .bound
                        .cancel_and_observe_empty_work(&work_id, ordinal)
                        .await
                        .map_err(|source| StorageDropError::Settlement { ordinal, source })?;
                    return Err(StorageDropError::Write { ordinal, source });
                }
            }
            for target in statement.targets {
                if marker
                    .observe_drop_target(&target.name, history, ordinal, cancel)
                    .await?
                    .is_some()
                {
                    return Err(StorageDropError::TargetChanged {
                        ordinal,
                        name: target.name.into_owned(),
                    });
                }
            }
        }
        Ok(ExecutedMigration {
            pending: self.pending,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub(in crate::clickhouse) enum StorageDropError {
    #[error("the supplied ClickHouse migration checksum differs from the staged DROP file")]
    Checksum,
    #[error(transparent)]
    Shape(#[from] ShapeError),
    #[error("statement {0} is outside the staged local storage DROP path")]
    Unsupported(usize),
    #[error("ClickHouse DROP execution was cancelled")]
    Cancelled,
    #[error("could not verify the marker before a ClickHouse DROP")]
    Marker(#[source] CatalogMarkerError),
    #[error("the marker changed before a ClickHouse DROP")]
    MarkerLost,
    #[error("could not verify access or catalog state for DROP statement {ordinal}")]
    Catalog {
        ordinal: u32,
        #[source]
        source: TransportError,
    },
    #[error("DROP statement {ordinal} found an unexpected ClickHouse target {name:?}")]
    TargetChanged { ordinal: u32, name: String },
    #[error("could not prepare durable ClickHouse history before a DROP")]
    Durability(#[source] HistoryDurabilityError),
    #[error("could not record pending ClickHouse history before a DROP")]
    Pending(#[source] RecordPendingError),
    #[error("could not confirm ClickHouse DROP statement {ordinal}")]
    Write {
        ordinal: u32,
        #[source]
        source: MarkerWriteError,
    },
    #[error("could not settle ClickHouse DROP statement {ordinal}")]
    Settlement {
        ordinal: u32,
        #[source]
        source: TransportError,
    },
}
