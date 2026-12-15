use super::{
    HeldMarker, LockedHistoryError, ProtocolUuid, RequestClass, TransportError,
    acquire_releasable_marker, backquoted, confirm_idle_history,
    replay::validate_repeat_safe_comment,
    send_marker_write,
    storage_executor::{ensure_static_storage_execution, run::apply_under_marker},
};
use crate::{
    CancelToken, SchemalaneError,
    clickhouse::{
        ClickHouseMigrator,
        execution_policy::{OperationShape, parse_known_write_shapes},
        failed,
        insert_policy::InsertSource,
        object_policy::{ObjectChange, ObjectKind, read_view_destination},
        reconciliation::{SelectedFile, local_sql_files, select_pending_files},
        rename_policy::MoveOperation,
        scanner::{Scanner, TokenKind},
        sql_name::identifier,
        transport::{StorageObservation, StoragePrivilege, is_local_storage_engine},
    },
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
pub(super) struct Object {
    pub(super) database: String,
    pub(super) name: String,
    pub(super) engine: String,
    pub(super) identity: String,
    pub(super) definition: String,
    pub(super) dependencies_database: Vec<String>,
    pub(super) dependencies_table: Vec<String>,
    pub(super) loading_dependencies_database: Vec<String>,
    pub(super) loading_dependencies_table: Vec<String>,
}

fn unsafe_catalog() -> SchemalaneError {
    SchemalaneError::Validation("ClickHouse fresh requires a dedicated database with visible local objects and no outside dependencies".into())
}

fn inbound(definition: &str, database: &str) -> Result<bool, SchemalaneError> {
    if definition.is_empty() {
        return Err(unsafe_catalog());
    }
    let mut scanner = Scanner::new(definition);
    while let Some(token) = scanner.next_token().map_err(failed)? {
        match token.kind {
            TokenKind::Word | TokenKind::QuotedIdentifier => {
                if identifier(definition, &token).map_err(failed)? == database {
                    return Ok(true);
                }
            }
            TokenKind::StringLiteral => {
                let value = definition[token.range].trim_matches('\'');
                if value.contains('\\')
                    || value == database
                    || value
                        .strip_prefix(database)
                        .is_some_and(|suffix| suffix.starts_with('.'))
                {
                    return Ok(true);
                }
            }
            _ => {}
        }
    }
    Ok(false)
}

fn drop_order(
    objects: Vec<Object>,
    database: &str,
    history: &str,
    marker: &ProtocolUuid,
) -> Result<Vec<Object>, SchemalaneError> {
    let mut local = BTreeMap::new();
    let mut edges = BTreeSet::new();
    let mut identities = BTreeSet::new();
    let mut found_marker = false;
    for item in objects {
        if matches!(
            item.database.as_str(),
            "system" | "information_schema" | "INFORMATION_SCHEMA"
        ) {
            continue;
        }
        if item.database != database {
            if item
                .dependencies_database
                .iter()
                .chain(&item.loading_dependencies_database)
                .any(|db| db == database)
                || inbound(&item.definition, database)?
            {
                return Err(unsafe_catalog());
            }
            continue;
        }
        let uuid = ProtocolUuid::parse(&item.identity).map_err(|_| unsafe_catalog())?;
        if uuid.as_str() != item.identity
            || !identities.insert(item.identity.clone())
            || item.name.is_empty()
            || item.definition.trim().is_empty()
        {
            return Err(unsafe_catalog());
        }
        if item.name == "__schemalane_lock" {
            if &uuid != marker || item.engine != "Null" {
                return Err(unsafe_catalog());
            }
            found_marker = true;
            continue;
        }
        if !is_local_storage_engine(&item.engine)
            && !matches!(
                item.engine.as_str(),
                "View" | "Dictionary" | "MaterializedView"
            )
        {
            return Err(unsafe_catalog());
        }
        if item.dependencies_database.len() != item.dependencies_table.len()
            || item.loading_dependencies_database.len() != item.loading_dependencies_table.len()
            || item
                .dependencies_database
                .iter()
                .chain(&item.loading_dependencies_database)
                .any(|db| db != database)
        {
            return Err(unsafe_catalog());
        }
        for view in &item.dependencies_table {
            edges.insert((view.clone(), item.name.clone()));
        }
        for target in &item.loading_dependencies_table {
            edges.insert((item.name.clone(), target.clone()));
        }
        if local.insert(item.name.clone(), item).is_some() {
            return Err(unsafe_catalog());
        }
    }
    for item in local.values() {
        if item.engine == "MaterializedView" {
            let target = read_view_destination(&item.definition, database, history)
                .ok_or_else(unsafe_catalog)?;
            if !local
                .get(&target)
                .is_some_and(|table| is_local_storage_engine(&table.engine))
            {
                return Err(unsafe_catalog());
            }
            edges.insert((item.name.clone(), target));
        }
        for name in &item.dependencies_table {
            if local
                .get(name)
                .is_none_or(|view| view.engine != "MaterializedView")
            {
                return Err(unsafe_catalog());
            }
        }
    }
    if !found_marker
        || edges
            .iter()
            .any(|(from, to)| !local.contains_key(from) || !local.contains_key(to))
    {
        return Err(unsafe_catalog());
    }
    let mut result = Vec::new();
    while !local.is_empty() {
        let key = local
            .keys()
            .find(|name| {
                (name.as_str() != history || local.len() == 1)
                    && !edges.iter().any(|(_, to)| to == *name)
            })
            .ok_or_else(unsafe_catalog)?
            .clone();
        edges.retain(|(from, _)| from != &key);
        result.push(local.remove(&key).ok_or_else(unsafe_catalog)?);
    }
    Ok(result)
}

impl Object {
    fn kind(&self) -> &'static str {
        match self.engine.as_str() {
            "Dictionary" => "DICTIONARY",
            "View" | "MaterializedView" => "VIEW",
            _ => "TABLE",
        }
    }
}

impl HeldMarker<'_> {
    pub(super) async fn fresh_catalog(&mut self) -> Result<Vec<Object>, SchemalaneError> {
        self.bound
            .require_no_system_row_policies(0)
            .await
            .map_err(failed)?;
        let sql = "SELECT database, name, engine, toString(uuid) AS identity, create_table_query AS definition, dependencies_database, dependencies_table, loading_dependencies_database, loading_dependencies_table FROM system.tables FORMAT JSON";
        let (response, id) = self
            .bound
            .prepare_checked(RequestClass::Control, 0)
            .map_err(failed)?
            .send(sql)
            .await
            .map_err(failed)?;
        response
            .completed()
            .read_rows(
                &id,
                &[
                    ("database", "String"),
                    ("name", "String"),
                    ("engine", "String"),
                    ("identity", "String"),
                    ("definition", "String"),
                    ("dependencies_database", "Array(String)"),
                    ("dependencies_table", "Array(String)"),
                    ("loading_dependencies_database", "Array(String)"),
                    ("loading_dependencies_table", "Array(String)"),
                ],
            )
            .map_err(failed)
    }
    pub(super) async fn check_grant(&mut self, sql: &str) -> Result<(), SchemalaneError> {
        #[derive(Deserialize)]
        struct Grant {
            result: u8,
        }
        let (response, id) = self
            .bound
            .prepare_json_control(0)
            .map_err(failed)?
            .send(sql)
            .await
            .map_err(failed)?;
        let grants = response
            .completed()
            .read_rows::<Grant>(&id, &[("result", "UInt8")])
            .map_err(failed)?;
        if matches!(grants.as_slice(), [Grant { result: 1 }]) {
            Ok(())
        } else {
            Err(unsafe_catalog())
        }
    }
    async fn require_no_detached_tables(&mut self) -> Result<(), SchemalaneError> {
        #[derive(Deserialize)]
        struct Detached {
            database: String,
        }

        let (response, id) = self
            .bound
            .prepare_checked(RequestClass::Control, 0)
            .map_err(failed)?
            .send("SELECT database FROM system.detached_tables FORMAT JSON")
            .await
            .map_err(failed)?;
        let detached = response
            .completed()
            .read_rows::<Detached>(&id, &[("database", "String")])
            .map_err(failed)?;
        if detached
            .iter()
            .any(|item| item.database == self.bound.database())
        {
            return Err(unsafe_catalog());
        }
        Ok(())
    }

    async fn preflight_object_grant(
        &mut self,
        change: &ObjectChange,
    ) -> Result<(), SchemalaneError> {
        if let crate::clickhouse::object_policy::ObjectKind::Table(engine) = change.kind {
            self.check_grant(&format!("CHECK GRANT TABLE ENGINE ON {engine}"))
                .await?;
        }
        let action = if change.create { "CREATE" } else { "DROP" };
        self.check_grant(&format!(
            "CHECK GRANT {action} {} ON {}.{}",
            change.kind.grant(),
            backquoted(self.bound.database()),
            backquoted(&change.name)
        ))
        .await
    }

    async fn preflight_migration_grants(
        &mut self,
        config: &ClickHouseMigrator,
    ) -> Result<(), SchemalaneError> {
        for file in local_sql_files(&config.migrations)? {
            for shape in
                parse_known_write_shapes(file.source, config.target.database(), &config.history)
                    .map_err(failed)?
            {
                let ordinal = u32::try_from(shape.ordinal).map_err(failed)?;
                self.bound
                    .keep_work_session_alive(ordinal)
                    .await
                    .map_err(failed)?;
                match shape.operation {
                    OperationShape::Create(create) => {
                        self.bound
                            .require_storage_write_grant(
                                &create.table,
                                StoragePrivilege::CreateTable,
                                ordinal,
                            )
                            .await
                            .map_err(failed)?;
                    }
                    OperationShape::Insert(insert) => {
                        self.bound
                            .require_storage_write_grant(
                                &insert.table,
                                StoragePrivilege::Insert,
                                ordinal,
                            )
                            .await
                            .map_err(failed)?;
                        if insert.data == InsertSource::Select {
                            let sql = insert
                                .select_sql(config.target.database())
                                .map_err(failed)?;
                            self.preflight_read_grants(&sql, &config.history).await?;
                        }
                    }
                    OperationShape::Alter(alter) => {
                        self.bound
                            .require_storage_write_grant(
                                &alter.table,
                                StoragePrivilege::Alter,
                                ordinal,
                            )
                            .await
                            .map_err(failed)?;
                        if alter.reads_sources {
                            let sql = format!(
                                "ALTER TABLE {}.{} {}",
                                backquoted(config.target.database()),
                                backquoted(&alter.table),
                                alter.action
                            );
                            self.preflight_read_grants(&sql, &config.history).await?;
                        }
                    }
                    OperationShape::Comment(comment) => {
                        self.bound
                            .require_storage_write_grant(
                                &comment.table,
                                StoragePrivilege::AlterComment,
                                ordinal,
                            )
                            .await
                            .map_err(failed)?;
                    }
                    OperationShape::Move(moves) => {
                        let exchange = moves
                            .first()
                            .is_some_and(|movement| movement.operation == MoveOperation::Exchange);
                        for movement in moves {
                            for (name, privilege) in [
                                (&movement.source, StoragePrivilege::RenameSource),
                                (&movement.destination, StoragePrivilege::RenameDestination),
                            ] {
                                self.bound
                                    .require_storage_write_grant(name, privilege, ordinal)
                                    .await
                                    .map_err(failed)?;
                            }
                            if exchange {
                                for (name, privilege) in [
                                    (&movement.source, StoragePrivilege::RenameDestination),
                                    (&movement.destination, StoragePrivilege::RenameSource),
                                ] {
                                    self.bound
                                        .require_storage_write_grant(name, privilege, ordinal)
                                        .await
                                        .map_err(failed)?;
                                }
                            }
                        }
                    }
                    OperationShape::Object(change) => {
                        self.preflight_object_grant(&change).await?;
                        if change.create
                            && matches!(
                                change.kind,
                                ObjectKind::View
                                    | ObjectKind::MaterializedView
                                    | ObjectKind::Dictionary
                            )
                        {
                            self.preflight_read_grants(&change.sql, &config.history)
                                .await?;
                        }
                    }
                    OperationShape::Drop(syntax)
                        if matches!(
                            syntax.operation,
                            crate::clickhouse::drop_policy::DropOperation::View
                                | crate::clickhouse::drop_policy::DropOperation::Dictionary
                        ) =>
                    {
                        let change = ObjectChange::drop_object(&syntax, self.bound.database())
                            .ok_or_else(unsafe_catalog)?;
                        self.preflight_object_grant(&change).await?;
                    }
                    OperationShape::Drop(syntax) => {
                        let privilege = match syntax.operation {
                            crate::clickhouse::drop_policy::DropOperation::Table => {
                                StoragePrivilege::DropTable
                            }
                            crate::clickhouse::drop_policy::DropOperation::TruncateTable => {
                                StoragePrivilege::Truncate
                            }
                            _ => return Err(unsafe_catalog()),
                        };
                        for name in syntax.targets {
                            self.bound
                                .require_storage_write_grant(&name, privilege, ordinal)
                                .await
                                .map_err(failed)?;
                        }
                    }
                }
            }
        }
        // The last statement's grant checks ran after its keepalive, and the
        // destination checks follow: touch again so the work session never idles
        // across them.
        self.bound
            .keep_work_session_alive(0)
            .await
            .map_err(failed)?;
        Ok(())
    }

    async fn fresh_plan(
        &mut self,
        config: &ClickHouseMigrator,
        cancel: &CancelToken,
    ) -> Result<Vec<Object>, SchemalaneError> {
        let repeat_safe = local_sql_files(&config.migrations)?
            .iter()
            .any(SelectedFile::repeat_safe);
        let history_uuid = match self.read_history_snapshot(&config.history, cancel).await {
            Ok(snapshot) => {
                if repeat_safe {
                    validate_repeat_safe_comment(&snapshot)?;
                }
                select_pending_files(
                    local_sql_files(&config.migrations)?,
                    &config.migrations,
                    snapshot.rows(),
                )?;
                Some(snapshot.table_uuid().as_str().to_owned())
            }
            Err(LockedHistoryError::Read(TransportError::HistoryMissing)) => None,
            Err(error) => return Err(failed(error)),
        };
        confirm_idle_history(self, cancel).await.map_err(failed)?;
        self.check_grant("CHECK GRANT SHOW TABLES, SHOW COLUMNS ON *.*")
            .await?;
        self.require_no_detached_tables().await?;
        self.bound
            .require_history_read_settings(0)
            .await
            .map_err(failed)?;
        self.preflight_migration_grants(config).await?;
        if repeat_safe {
            self.bound
                .require_storage_write_grant(&config.history, StoragePrivilege::AlterComment, 0)
                .await
                .map_err(failed)?;
        }
        let plan = drop_order(
            self.fresh_catalog().await?,
            self.bound.database(),
            &config.history,
            &self.table_uuid,
        )?;
        let planned_history = plan.iter().find(|item| item.name == config.history);
        if planned_history.map(|item| item.identity.as_str()) != history_uuid.as_deref() {
            return Err(unsafe_catalog());
        }
        let mut destinations = BTreeSet::new();
        for view in plan.iter().filter(|item| item.engine == "MaterializedView") {
            let target = read_view_destination(&view.definition, &view.database, &config.history)
                .ok_or_else(unsafe_catalog)?;
            destinations.insert(target);
        }
        for table in plan.iter().filter(|item| destinations.contains(&item.name)) {
            let StorageObservation::Local { uuid, .. } = self
                .bound
                .observe_storage_target(&table.name, &config.history, StoragePrivilege::Alter, 0)
                .await
                .map_err(failed)?
            else {
                return Err(unsafe_catalog());
            };
            if uuid.as_str() != table.identity {
                return Err(unsafe_catalog());
            }
        }
        self.bound
            .require_history_create_grants(&config.history, 0)
            .await
            .map_err(failed)?;
        self.bound
            .require_history_migration_grants(&config.history, 0)
            .await
            .map_err(failed)?;
        for item in &plan {
            self.bound
                .keep_work_session_alive(0)
                .await
                .map_err(failed)?;
            self.check_grant(&format!(
                "CHECK GRANT DROP {} ON {}.{}",
                item.kind(),
                backquoted(self.bound.database()),
                backquoted(&item.name)
            ))
            .await?;
        }
        // The first drop is the first work write after this planning.
        self.bound
            .keep_work_session_alive(0)
            .await
            .map_err(failed)?;
        Ok(plan)
    }
    async fn remove_object(
        &mut self,
        remaining: &[Object],
        history: &str,
        cancel: &CancelToken,
    ) -> Result<(), SchemalaneError> {
        let item = remaining.first().ok_or_else(unsafe_catalog)?;
        self.require_storage_write_marker(cancel)
            .await
            .map_err(failed)?;
        let live = drop_order(
            self.fresh_catalog().await?,
            self.bound.database(),
            history,
            &self.table_uuid,
        )?;
        if live.len() != remaining.len()
            || live.iter().zip(remaining).any(|(object, expected)| {
                object.name != expected.name
                    || object.identity != expected.identity
                    || object.engine != expected.engine
                    || object.definition != expected.definition
            })
        {
            return Err(unsafe_catalog());
        }
        let sql = format!(
            "DROP {} {}.{} SYNC",
            item.kind(),
            backquoted(&item.database),
            backquoted(&item.name)
        );
        let post = self
            .bound
            .prepare_checked(RequestClass::Work, 0)
            .map_err(failed)?;
        let work = post.query_id().to_owned();
        if let Err(error) = send_marker_write(post, &sql, cancel).await {
            self.bound
                .cancel_and_observe_empty_work(&work, 0)
                .await
                .map_err(failed)?;
            return Err(failed(error));
        }
        if self.fresh_catalog().await?.iter().any(|object| {
            object.identity == item.identity
                || (object.database == item.database && object.name == item.name)
        }) {
            return Err(unsafe_catalog());
        }
        Ok(())
    }
}

pub(in crate::clickhouse) async fn run_fresh(
    config: &ClickHouseMigrator,
    now: i64,
    cancel: &CancelToken,
) -> Result<usize, SchemalaneError> {
    let files = local_sql_files(&config.migrations)?;
    ensure_static_storage_execution(
        files.iter().map(|file| file.source),
        config.target.database(),
        &config.history,
    )
    .map_err(failed)?;
    let mut marker = acquire_releasable_marker(config.connect(cancel).await?, cancel)
        .await
        .map_err(failed)?;
    let plan = match marker.fresh_plan(config, cancel).await {
        Ok(plan) => plan,
        Err(error) => {
            if !cancel.is_cancelled() {
                marker.release_unused(cancel).await.map_err(failed)?;
            }
            return Err(error);
        }
    };
    for index in 0..plan.len() {
        marker.cleanup_started = true;
        marker
            .remove_object(&plan[index..], &config.history, cancel)
            .await?;
    }
    apply_under_marker(
        marker,
        files,
        &config.migrations,
        &config.history,
        &config.installed_by,
        now,
        cancel,
    )
    .await
    .map_err(failed)
}
