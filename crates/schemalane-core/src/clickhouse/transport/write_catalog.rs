use std::collections::HashSet;

use serde::Deserialize;
use tokio::time::timeout;

use super::{
    BoundTransport, CatalogGrant, CheckedPost, CreateDefinition, LiveHistoryColumn, TransportError,
};
use crate::clickhouse::{
    bootstrap::{ProtocolUuid, RequestClass},
    history_definition::history_column_names,
    literal_insert_layout::{PlainStorageOrder, verify_plain_storage},
    marker_catalog::backquoted,
};

pub(in crate::clickhouse) enum StorageObservation {
    Vacant,
    Local {
        uuid: ProtocolUuid,
        engine: String,
        has_triggered_views: bool,
        has_column_expressions: bool,
        columns: Vec<LiveHistoryColumn>,
        order: Option<PlainStorageOrder>,
    },
}

#[derive(Clone, Copy)]
pub(in crate::clickhouse) enum StoragePrivilege {
    Object,
    Insert,
    DropTable,
    CreateTable,
    AlterComment,
    Alter,
    Truncate,
    RenameSource,
    RenameDestination,
}

#[derive(Deserialize)]
struct StorageCatalogRow {
    table_uuid: String,
    engine: String,
    dependencies_database: Vec<String>,
    dependencies_table: Vec<String>,
}

pub(in crate::clickhouse) fn local_engine(engine: &str) -> Option<&'static str> {
    [
        "MergeTree",
        "ReplacingMergeTree",
        "SummingMergeTree",
        "AggregatingMergeTree",
        "CollapsingMergeTree",
        "VersionedCollapsingMergeTree",
        "Log",
        "TinyLog",
        "StripeLog",
        "Memory",
        "Null",
    ]
    .into_iter()
    .find(|candidate| *candidate == engine)
}
pub(in crate::clickhouse) fn is_local_storage_engine(engine: &str) -> bool {
    local_engine(engine).is_some()
}

/// Engine rules for write targets. Live observation and every static projection
/// (fresh preflight, planned creations) call these so they cannot drift.
pub(in crate::clickhouse) fn engine_accepts_insert(engine: &str) -> bool {
    engine != "Memory"
}

pub(in crate::clickhouse) fn is_merge_tree_engine(engine: &str) -> bool {
    is_local_storage_engine(engine) && engine.ends_with("MergeTree")
}

impl<'target> BoundTransport<'target> {
    /// Read a resolved name on the checked control session while schema changes are excluded.
    /// The caller must check the held marker and apply statement-specific policy to the result.
    pub(in crate::clickhouse) async fn observe_storage_target(
        &mut self,
        target: &str,
        history: &str,
        privilege: StoragePrivilege,
        ordinal: u32,
    ) -> Result<StorageObservation, TransportError> {
        if target.is_empty()
            || target.chars().any(char::is_control)
            || ["__schemalane_lock", history, "flyway_schema_history"].contains(&target)
        {
            return Err(TransportError::WriteCatalogTarget);
        }
        timeout(self.transport.request_timeout, async {
            self.require_no_system_row_policies(ordinal).await?;
            self.require_eager_atomic_database(ordinal).await?;
            let database = backquoted(self.database());
            let qualified = format!("{database}.{}", backquoted(target));
            self.require_write_catalog_grant(
                &format!("CHECK GRANT SHOW TABLES ON {database}.*"),
                ordinal,
            ).await?;
            let literal = target.replace('\\', "\\\\").replace('\'', "\\'");
            let catalog = format!(
                "SELECT toString(uuid) AS table_uuid, engine, dependencies_database, dependencies_table \
                 FROM system.tables WHERE database = currentDatabase() AND name = '{literal}' FORMAT JSON"
            );
            let (response, id) = self.prepare_checked(RequestClass::Control, ordinal)?
                .send_once(&catalog).await?;
            let rows = response.completed().read_rows::<StorageCatalogRow>(&id, &[
                ("table_uuid", "String"),
                ("engine", "String"),
                ("dependencies_database", "Array(String)"),
                ("dependencies_table", "Array(String)"),
            ])?;
            if self.has_detached_table(target, ordinal).await? {
                return Err(TransportError::WriteCatalogTarget);
            }

            let exists = format!("EXISTS TABLE {qualified} FORMAT JSON");
            let (response, id) = self.prepare_checked(RequestClass::Control, ordinal)?
                .send_once(&exists).await?;
            let exists = response.completed().read_rows::<CatalogGrant>(&id, &[("result", "UInt8")])?;
            match (rows.as_slice(), exists.as_slice()) {
                ([], [CatalogGrant { result: 0 }]) => Ok(StorageObservation::Vacant),
                ([row], [CatalogGrant { result: 1 }]) => {
                    self.prove_local_write_storage(row, target, privilege, ordinal).await
                }
                _ => Err(TransportError::WriteCatalogTarget),
            }
        }).await.map_err(|_| TransportError::Timeout)?
    }

    async fn prove_local_write_storage(
        &mut self,
        row: &StorageCatalogRow,
        target: &str,
        privilege: StoragePrivilege,
        ordinal: u32,
    ) -> Result<StorageObservation, TransportError> {
        let local_storage = is_local_storage_engine(&row.engine);
        let object_move = matches!(
            privilege,
            StoragePrivilege::RenameSource | StoragePrivilege::RenameDestination
        ) && matches!(
            row.engine.as_str(),
            "View" | "MaterializedView" | "Dictionary"
        );
        let object_drop = matches!(privilege, StoragePrivilege::DropTable)
            && matches!(row.engine.as_str(), "View" | "MaterializedView");
        if (!local_storage && !object_move && !object_drop)
            || row.dependencies_database.len() != row.dependencies_table.len()
            || row
                .dependencies_database
                .iter()
                .chain(&row.dependencies_table)
                .any(String::is_empty)
            || (object_move
                && row
                    .dependencies_database
                    .iter()
                    .any(|database| database != self.database()))
        {
            return Err(TransportError::WriteCatalogTarget);
        }
        let uuid =
            ProtocolUuid::parse(&row.table_uuid).map_err(|_| TransportError::WriteCatalogTarget)?;
        let qualified = format!("{}.{}", backquoted(self.database()), backquoted(target));
        self.require_write_catalog_grant(
            &format!("CHECK GRANT SHOW COLUMNS ON {qualified}"),
            ordinal,
        )
        .await?;
        let columns = self.describe_object(target, ordinal).await?;
        let names: HashSet<&str> = columns
            .iter()
            .map(super::super::history_definition::LiveHistoryColumn::name)
            .collect();
        if names.is_empty()
            || names.contains("")
            || names.len() != columns.len()
            || history_column_names()
                .iter()
                .all(|name| names.contains(name))
        {
            return Err(TransportError::WriteCatalogTarget);
        }
        let has_triggered_views = !row.dependencies_table.is_empty();
        let has_column_expressions = columns.iter().any(LiveHistoryColumn::has_expression);
        let order = if local_storage
            && matches!(
                privilege,
                StoragePrivilege::Insert
                    | StoragePrivilege::CreateTable
                    | StoragePrivilege::Alter
                    | StoragePrivilege::AlterComment
                    | StoragePrivilege::RenameSource
            )
            && !has_triggered_views
            && !has_column_expressions
        {
            let sql = format!("SHOW CREATE TABLE {qualified} FORMAT JSON");
            let (response, id) = self.prepare_show_create(ordinal)?.send_once(&sql).await?;
            let definitions = response
                .completed()
                .read_rows::<CreateDefinition>(&id, &[("statement", "String")])?;
            let [definition] = definitions.as_slice() else {
                return Err(TransportError::WriteCatalogTarget);
            };
            Some(
                verify_plain_storage(
                    &definition.statement,
                    self.database(),
                    target,
                    &uuid,
                    &row.engine,
                    &columns,
                )
                .ok_or(TransportError::WriteCatalogTarget)?,
            )
        } else {
            None
        };
        if !engine_accepts_insert(&row.engine) && matches!(privilege, StoragePrivilege::Insert) {
            return Err(TransportError::WriteCatalogTarget);
        }
        Ok(StorageObservation::Local {
            uuid,
            engine: row.engine.clone(),
            has_triggered_views,
            has_column_expressions,
            columns,
            order,
        })
    }

    pub(in crate::clickhouse) async fn require_storage_write_grant(
        &mut self,
        target: &str,
        privilege: StoragePrivilege,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        let qualified = format!("{}.{}", backquoted(self.database()), backquoted(target));
        let sql = match privilege {
            StoragePrivilege::Object => return Err(TransportError::WriteCatalogTarget),
            StoragePrivilege::Insert => format!("CHECK GRANT INSERT ON {qualified}"),
            StoragePrivilege::DropTable => format!("CHECK GRANT DROP TABLE ON {qualified}"),
            StoragePrivilege::RenameSource => {
                format!("CHECK GRANT SELECT, DROP TABLE ON {qualified}")
            }
            StoragePrivilege::RenameDestination => {
                format!("CHECK GRANT CREATE TABLE, INSERT, SHOW COLUMNS ON {qualified}")
            }
            StoragePrivilege::Alter => format!("CHECK GRANT ALTER TABLE ON {qualified}"),
            StoragePrivilege::Truncate => format!("CHECK GRANT TRUNCATE ON {qualified}"),
            StoragePrivilege::AlterComment => {
                format!("CHECK GRANT ALTER MODIFY COMMENT ON {qualified}")
            }
            StoragePrivilege::CreateTable => {
                format!(
                    "CHECK GRANT CREATE TABLE, SHOW COLUMNS ON {qualified}, TABLE ENGINE ON MergeTree"
                )
            }
        };
        let mut control = self.prepare_json_control(ordinal)?;
        apply_storage_write_pins(&mut control, privilege);
        verify_write_catalog_grant(control, &sql).await
    }

    pub(in crate::clickhouse) async fn confirms_table_comment(
        &mut self,
        target: &str,
        uuid: &ProtocolUuid,
        expected: &str,
        ordinal: u32,
    ) -> Result<bool, TransportError> {
        use std::fmt::Write as _;

        #[derive(Deserialize)]
        struct CommentProof {
            table_uuid: String,
            comment_matches: u8,
        }

        let mut hex = String::with_capacity(expected.len().saturating_mul(2));
        for byte in expected.bytes() {
            let _ = write!(&mut hex, "{byte:02X}");
        }
        let name = target.replace('\\', "\\\\").replace('\'', "\\'");
        let sql = format!(
            "SELECT toString(uuid) AS table_uuid, toUInt8(comment = unhex('{hex}')) AS comment_matches \
             FROM system.tables WHERE database = currentDatabase() AND name = '{name}' FORMAT JSON",
        );
        let (response, id) = self
            .prepare_checked(RequestClass::Control, ordinal)?
            .send(&sql)
            .await?;
        let rows = response.completed().read_rows::<CommentProof>(
            &id,
            &[("table_uuid", "String"), ("comment_matches", "UInt8")],
        )?;
        Ok(
            matches!(rows.as_slice(), [row] if row.table_uuid == uuid.as_str() && row.comment_matches == 1),
        )
    }

    pub(in crate::clickhouse) fn prepare_local_storage_work(
        &mut self,
        privilege: StoragePrivilege,
        ordinal: u32,
    ) -> Result<CheckedPost<'_, 'target>, TransportError> {
        let mut work = self.prepare_checked(RequestClass::Work, ordinal)?;
        apply_storage_write_pins(&mut work, privilege);
        Ok(work)
    }

    async fn require_write_catalog_grant(
        &mut self,
        sql: &str,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        verify_write_catalog_grant(self.prepare_json_control(ordinal)?, sql).await
    }
}

fn apply_storage_write_pins(post: &mut CheckedPost<'_, '_>, privilege: StoragePrivilege) {
    if matches!(
        privilege,
        StoragePrivilege::Insert | StoragePrivilege::Alter
    ) {
        post.request.request_target.push_str(concat!(
            "&input_format_values_interpret_expressions=0",
            "&input_format_values_deduce_templates_of_expressions=0",
            "&input_format_null_as_default=0",
            "&group_by_overflow_mode=throw",
            "&join_overflow_mode=throw",
            "&sort_overflow_mode=throw",
            "&distinct_overflow_mode=throw",
            "&result_overflow_mode=throw",
            "&set_overflow_mode=throw",
            "&transfer_overflow_mode=throw",
        ));
    }
}

async fn verify_write_catalog_grant(
    control: CheckedPost<'_, '_>,
    sql: &str,
) -> Result<(), TransportError> {
    let (response, id) = control.send(sql).await?;
    let grants = response
        .completed()
        .read_rows::<CatalogGrant>(&id, &[("result", "UInt8")])?;
    if matches!(grants.as_slice(), [CatalogGrant { result: 1 }]) {
        Ok(())
    } else {
        Err(TransportError::WriteCatalogVisibility)
    }
}
