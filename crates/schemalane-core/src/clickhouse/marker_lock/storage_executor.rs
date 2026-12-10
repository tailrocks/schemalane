use std::{borrow::Cow, collections::HashMap, pin::pin};

use futures_util::future::{Either, select};

use super::{
    CatalogMarker, CatalogMarkerError, ExecutedMigration, HeldMarker, HistoryDurabilityError,
    MarkerWriteError, ProtocolUuid, RecordPendingError, RecordedPendingHistory,
    inspect_until_cancelled, send_marker_write,
};
use crate::CancelToken;
use crate::clickhouse::{
    create_policy::PlainCreate,
    drop_policy::{DropOperation, DropSyntax},
    execution_policy::{OperationShape, ShapeError, parse_known_write_shapes},
    history_contents::MigrationHistoryEntry,
    history_definition::LiveHistoryColumn,
    insert_policy::{InsertPrefixError, LiteralInsert, LiteralTypeError},
    literal_insert_layout::PlainStorageOrder,
    marker_catalog::backquoted,
    response::ResponseError,
    transport::{StorageObservation, StoragePrivilege, TransportError},
};

pub(in crate::clickhouse) struct PendingStorageWrites<'target, 'sql> {
    pending: RecordedPendingHistory<'target>,
    statements: Vec<StorageWrite<'sql>>,
}

struct StorageWrite<'sql> {
    ordinal: u32,
    sql: String,
    targets: Vec<ExpectedStorageTarget<'sql>>,
    privilege: StoragePrivilege,
    created: Option<PlainCreate<'sql>>,
}

struct ExpectedStorageTarget<'sql> {
    name: Cow<'sql, str>,
    expected: TargetExpectation,
}

#[derive(Clone, Copy)]
enum ProjectedName {
    Vacant,
    Created { index: usize, ordinal: u32 },
}

enum TargetExpectation {
    Vacant,
    Live(StorageTargetEvidence),
    CreatedBy(u32),
}

impl TargetExpectation {
    fn matches(
        &self,
        observed: Option<&StorageTargetEvidence>,
        created: &HashMap<u32, StorageTargetEvidence>,
        privilege: StoragePrivilege,
    ) -> bool {
        match self {
            Self::Vacant => observed.is_none(),
            Self::Live(expected) => observed == Some(expected),
            Self::CreatedBy(ordinal) => {
                observed
                    .zip(created.get(ordinal))
                    .is_some_and(|(actual, expected)| {
                        actual.uuid == expected.uuid
                            && actual.columns == expected.columns
                            && (matches!(privilege, StoragePrivilege::DropTable)
                                || actual.order == expected.order)
                    })
            }
        }
    }
}

#[derive(PartialEq, Eq)]
struct StorageTargetEvidence {
    uuid: ProtocolUuid,
    columns: Vec<LiveHistoryColumn>,
    order: Option<PlainStorageOrder>,
}

impl<'target> HeldMarker<'target> {
    /// Stage supported local storage writes and verify the complete file before pending history.
    pub(in crate::clickhouse) async fn prepare_local_storage_migration<'sql>(
        mut self,
        source: &'sql str,
        history: &str,
        entry: MigrationHistoryEntry<'_>,
        cancel: &CancelToken,
    ) -> Result<PendingStorageWrites<'target, 'sql>, StorageWriteError> {
        if !crate::checksum::calculate_checksum(entry.script, source.as_bytes())
            .is_ok_and(|checksum| checksum == entry.checksum)
        {
            return Err(StorageWriteError::Checksum);
        }
        let shapes = parse_known_write_shapes(source, self.bound.database(), history)?;
        let mut projected = HashMap::new();
        let mut statements = Vec::with_capacity(shapes.len());
        self.require_storage_write_marker(cancel).await?;
        for shape in shapes {
            let ordinal = u32::try_from(shape.ordinal)
                .map_err(|_| StorageWriteError::Unsupported(shape.ordinal))?;
            let statement = match shape.operation {
                OperationShape::Drop(syntax) if syntax.operation == DropOperation::Table => {
                    self.plan_storage_drop(syntax, &mut projected, history, ordinal, cancel)
                        .await?
                }
                OperationShape::Create(create) => {
                    let privilege = StoragePrivilege::CreateTable;
                    self.require_storage_write_access(&create.table, ordinal, privilege, cancel)
                        .await?;
                    let vacant = match projected.get(&create.table) {
                        Some(ProjectedName::Vacant) => true,
                        Some(ProjectedName::Created { .. }) => false,
                        None => self
                            .observe_write_target(
                                &create.table,
                                history,
                                ordinal,
                                privilege,
                                cancel,
                            )
                            .await?
                            .is_none(),
                    };
                    if !vacant {
                        return Err(StorageWriteError::TargetChanged {
                            ordinal,
                            name: create.table.into_owned(),
                        });
                    }
                    projected.insert(
                        create.table.clone(),
                        ProjectedName::Created {
                            index: statements.len(),
                            ordinal,
                        },
                    );
                    let sql = create.qualified_sql(self.bound.database());
                    StorageWrite {
                        ordinal,
                        sql,
                        targets: vec![ExpectedStorageTarget {
                            name: create.table.clone(),
                            expected: TargetExpectation::Vacant,
                        }],
                        privilege,
                        created: Some(create),
                    }
                }
                OperationShape::Insert(insert) => {
                    let insert = insert
                        .into_literal_values()
                        .map_err(|source| StorageWriteError::LiteralValues { ordinal, source })?;
                    let projection = projected.get(&insert.table).copied();
                    self.plan_storage_insert(
                        insert,
                        projection,
                        &statements,
                        history,
                        ordinal,
                        cancel,
                    )
                    .await?
                }
                _ => return Err(StorageWriteError::Unsupported(shape.ordinal)),
            };
            statements.push(statement);
        }
        let durable = self
            .prepare_durable_history_for_migration(history, cancel)
            .await
            .map_err(StorageWriteError::Durability)?;
        let pending = durable
            .record_pending(entry, cancel)
            .await
            .map_err(StorageWriteError::Pending)?;
        Ok(PendingStorageWrites {
            pending,
            statements,
        })
    }

    async fn plan_storage_insert<'sql>(
        &mut self,
        insert: LiteralInsert<'sql>,
        projection: Option<ProjectedName>,
        statements: &[StorageWrite<'sql>],
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let privilege = StoragePrivilege::Insert;
        self.require_storage_write_access(&insert.table, ordinal, privilege, cancel)
            .await?;
        let expected = match projection {
            Some(ProjectedName::Vacant) => {
                return Err(StorageWriteError::TargetChanged {
                    ordinal,
                    name: insert.table.into_owned(),
                });
            }
            Some(ProjectedName::Created {
                index,
                ordinal: creation,
            }) => {
                let declaration = statements
                    .get(index)
                    .and_then(|statement| statement.created.as_ref())
                    .ok_or(StorageWriteError::TargetChanged {
                        ordinal,
                        name: insert.table.to_string(),
                    })?;
                insert
                    .validate_type_pairs(&declaration.column_types())
                    .map_err(|source| StorageWriteError::LiteralTypes { ordinal, source })?;
                TargetExpectation::CreatedBy(creation)
            }
            None => {
                let Some(observed) = self
                    .observe_write_target(&insert.table, history, ordinal, privilege, cancel)
                    .await?
                else {
                    return Err(StorageWriteError::TargetChanged {
                        ordinal,
                        name: insert.table.into_owned(),
                    });
                };
                insert
                    .validate_column_types(&observed.columns)
                    .map_err(|source| StorageWriteError::LiteralTypes { ordinal, source })?;
                TargetExpectation::Live(observed)
            }
        };
        Ok(StorageWrite {
            ordinal,
            sql: insert.qualified_sql(self.bound.database()),
            targets: vec![ExpectedStorageTarget {
                name: insert.table,
                expected,
            }],
            privilege,
            created: None,
        })
    }

    async fn plan_storage_drop<'sql>(
        &mut self,
        syntax: DropSyntax<'sql>,
        projected: &mut HashMap<Cow<'sql, str>, ProjectedName>,
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let mut targets = Vec::with_capacity(syntax.targets.len());
        for name in syntax.targets {
            let privilege = StoragePrivilege::DropTable;
            self.require_storage_write_access(&name, ordinal, privilege, cancel)
                .await?;
            let expected = match projected.get(&name) {
                Some(ProjectedName::Vacant) => TargetExpectation::Vacant,
                Some(ProjectedName::Created { ordinal, .. }) => {
                    TargetExpectation::CreatedBy(*ordinal)
                }
                None => self
                    .observe_write_target(&name, history, ordinal, privilege, cancel)
                    .await?
                    .map_or(TargetExpectation::Vacant, TargetExpectation::Live),
            };
            if matches!(expected, TargetExpectation::Vacant) && !syntax.if_exists {
                return Err(StorageWriteError::TargetChanged {
                    ordinal,
                    name: name.into_owned(),
                });
            }
            projected.insert(name.clone(), ProjectedName::Vacant);
            targets.push(ExpectedStorageTarget { name, expected });
        }
        let database = backquoted(self.bound.database());
        let names = targets
            .iter()
            .map(|target| format!("{database}.{}", backquoted(&target.name)))
            .collect::<Vec<_>>()
            .join(", ");
        let condition = if syntax.if_exists { "IF EXISTS " } else { "" };
        Ok(StorageWrite {
            ordinal,
            sql: format!("DROP TABLE {condition}{names} SYNC"),
            targets,
            privilege: StoragePrivilege::DropTable,
            created: None,
        })
    }

    async fn require_storage_write_access(
        &mut self,
        name: &str,
        ordinal: u32,
        privilege: StoragePrivilege,
        cancel: &CancelToken,
    ) -> Result<(), StorageWriteError> {
        let grant = self
            .bound
            .require_storage_write_grant(name, privilege, ordinal);
        match select(pin!(cancel.cancelled()), pin!(grant)).await {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                result.map_err(|source| StorageWriteError::Catalog { ordinal, source })?;
            }
            _ => return Err(StorageWriteError::Cancelled),
        }
        Ok(())
    }

    async fn require_storage_write_marker(
        &mut self,
        cancel: &CancelToken,
    ) -> Result<(), StorageWriteError> {
        let state = inspect_until_cancelled(
            &mut self.bound,
            cancel,
            StorageWriteError::Marker,
            StorageWriteError::Cancelled,
        )
        .await?;
        if matches!(state, CatalogMarker::Owned { table_uuid } if table_uuid == self.table_uuid) {
            Ok(())
        } else {
            Err(StorageWriteError::MarkerLost)
        }
    }

    async fn observe_write_target(
        &mut self,
        name: &str,
        history: &str,
        ordinal: u32,
        privilege: StoragePrivilege,
        cancel: &CancelToken,
    ) -> Result<Option<StorageTargetEvidence>, StorageWriteError> {
        let observation = match select(
            pin!(cancel.cancelled()),
            pin!(
                self.bound
                    .observe_storage_target(name, history, privilege, ordinal)
            ),
        )
        .await
        {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                result.map_err(|source| StorageWriteError::Catalog { ordinal, source })?
            }
            _ => return Err(StorageWriteError::Cancelled),
        };
        match observation {
            StorageObservation::Vacant => Ok(None),
            StorageObservation::Local {
                uuid,
                has_triggered_views: false,
                has_column_expressions,
                columns,
                order,
            } if matches!(privilege, StoragePrivilege::DropTable) || !has_column_expressions => {
                Ok(Some(StorageTargetEvidence {
                    uuid,
                    columns,
                    order,
                }))
            }
            StorageObservation::Local { .. } => Err(StorageWriteError::TargetChanged {
                ordinal,
                name: name.to_owned(),
            }),
        }
    }
}

impl<'target> PendingStorageWrites<'target, '_> {
    /// Send each verified statement once and confirm any statement-specific postconditions.
    pub(in crate::clickhouse) async fn execute(
        mut self,
        cancel: &CancelToken,
    ) -> Result<ExecutedMigration<'target>, StorageWriteError> {
        let durable = &mut self.pending.durable;
        let marker = &mut durable.marker;
        let history = durable.table.as_str();
        let mut created = HashMap::new();
        for statement in self.statements {
            marker.require_storage_write_marker(cancel).await?;
            let ordinal = statement.ordinal;
            for target in &statement.targets {
                let observed = marker
                    .observe_write_target(
                        &target.name,
                        history,
                        ordinal,
                        statement.privilege,
                        cancel,
                    )
                    .await?;
                if !target
                    .expected
                    .matches(observed.as_ref(), &created, statement.privilege)
                {
                    return Err(StorageWriteError::TargetChanged {
                        ordinal,
                        name: target.name.clone().into_owned(),
                    });
                }
            }
            let post = marker
                .bound
                .prepare_local_storage_work(statement.privilege, ordinal)
                .map_err(|source| StorageWriteError::Catalog { ordinal, source })?;
            let work_id = post.query_id().to_owned();
            match send_marker_write(post, &statement.sql, cancel).await {
                Ok(()) => {}
                Err(source @ MarkerWriteError::Response(ResponseError::QueryException { .. })) => {
                    return Err(StorageWriteError::Write { ordinal, source });
                }
                Err(source) => {
                    marker
                        .bound
                        .cancel_and_observe_empty_work(&work_id, ordinal)
                        .await
                        .map_err(|source| StorageWriteError::Settlement { ordinal, source })?;
                    return Err(StorageWriteError::Write { ordinal, source });
                }
            }
            if let Some(create) = statement.created {
                let observed = marker
                    .observe_write_target(
                        &create.table,
                        history,
                        ordinal,
                        StoragePrivilege::CreateTable,
                        cancel,
                    )
                    .await?;
                let Some(observed) = observed.filter(|target| {
                    target
                        .order
                        .as_ref()
                        .is_some_and(|order| create.confirms_layout(&target.columns, order))
                }) else {
                    return Err(StorageWriteError::TargetChanged {
                        ordinal,
                        name: create.table.into_owned(),
                    });
                };
                created.insert(ordinal, observed);
            }
            if matches!(statement.privilege, StoragePrivilege::DropTable) {
                for target in statement.targets {
                    if marker
                        .observe_write_target(
                            &target.name,
                            history,
                            ordinal,
                            statement.privilege,
                            cancel,
                        )
                        .await?
                        .is_some()
                    {
                        return Err(StorageWriteError::TargetChanged {
                            ordinal,
                            name: target.name.into_owned(),
                        });
                    }
                }
            }
        }
        Ok(ExecutedMigration {
            pending: self.pending,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub(in crate::clickhouse) enum StorageWriteError {
    #[error("the supplied ClickHouse migration checksum differs from the staged file")]
    Checksum,
    #[error(transparent)]
    Shape(#[from] ShapeError),
    #[error("statement {0} is outside the staged local storage write path")]
    Unsupported(usize),
    #[error("ClickHouse INSERT statement {ordinal} does not contain scalar literal VALUES")]
    LiteralValues {
        ordinal: u32,
        #[source]
        source: InsertPrefixError,
    },
    #[error(
        "ClickHouse INSERT statement {ordinal} has values incompatible with its verified columns"
    )]
    LiteralTypes {
        ordinal: u32,
        #[source]
        source: LiteralTypeError,
    },
    #[error("ClickHouse local storage migration was cancelled")]
    Cancelled,
    #[error("could not verify the marker before a ClickHouse migration write")]
    Marker(#[source] CatalogMarkerError),
    #[error("the marker changed before a ClickHouse migration write")]
    MarkerLost,
    #[error("could not verify access or catalog state for ClickHouse statement {ordinal}")]
    Catalog {
        ordinal: u32,
        #[source]
        source: TransportError,
    },
    #[error("ClickHouse statement {ordinal} found an unexpected target {name:?}")]
    TargetChanged { ordinal: u32, name: String },
    #[error("could not prepare durable ClickHouse history before a migration write")]
    Durability(#[source] HistoryDurabilityError),
    #[error("could not record pending ClickHouse history before a migration write")]
    Pending(#[source] RecordPendingError),
    #[error("could not confirm ClickHouse statement {ordinal}")]
    Write {
        ordinal: u32,
        #[source]
        source: MarkerWriteError,
    },
    #[error("could not settle ClickHouse statement {ordinal}")]
    Settlement {
        ordinal: u32,
        #[source]
        source: TransportError,
    },
}
