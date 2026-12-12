use super::{HeldMarker, ProtocolUuid, backquoted};
use crate::{
    SchemalaneError,
    clickhouse::{
        failed,
        object_policy::{ObjectChange, read_view_destination},
        transport::{StorageObservation, StoragePrivilege},
    },
};
use std::collections::{BTreeMap, BTreeSet};

fn unsupported() -> SchemalaneError {
    SchemalaneError::Validation(
        "ClickHouse catalog could not prove local object identity and destinations".into(),
    )
}

#[derive(PartialEq, Eq)]
pub(super) struct ObjectEvidence {
    identity: Option<ProtocolUuid>,
    destinations: BTreeMap<String, String>,
}

impl HeldMarker<'_> {
    pub(super) async fn inspect_object(
        &mut self,
        change: &ObjectChange,
        history: &str,
        ordinal: u32,
        after: bool,
    ) -> Result<ObjectEvidence, SchemalaneError> {
        let database = self.bound.database().to_owned();
        let db = backquoted(&database);
        self.check_grant(&format!("CHECK GRANT SHOW TABLES, SHOW COLUMNS ON {db}.*"))
            .await?;
        if !after {
            if let crate::clickhouse::object_policy::ObjectKind::Table(engine) = change.kind {
                self.check_grant(&format!("CHECK GRANT TABLE ENGINE ON {engine}"))
                    .await?;
            }
            let action = if change.create { "CREATE" } else { "DROP" };
            self.check_grant(&format!(
                "CHECK GRANT {action} {} ON {db}.{}",
                change.kind.grant(),
                backquoted(&change.name)
            ))
            .await?;
        }
        if self
            .bound
            .has_detached_table(&change.name, ordinal)
            .await
            .map_err(failed)?
        {
            return Err(unsupported());
        }
        let mut catalog = self
            .fresh_catalog()
            .await?
            .into_iter()
            .filter(|object| object.database == database && object.name == change.name);
        let observed = catalog.next();
        if catalog.next().is_some() {
            return Err(unsupported());
        }
        let identity = if let Some(object) = observed {
            if !change.matches_engine(&object.engine)
                || (after && !change.create)
                || (!after && change.create && !change.guarded)
            {
                return Err(unsupported());
            }
            if matches!(
                change.kind,
                crate::clickhouse::object_policy::ObjectKind::Table(_)
            ) {
                self.check_destinations(&change.name, history, ordinal)
                    .await?;
            }
            if object.engine == "MaterializedView" {
                let destination = read_view_destination(&object.definition, &database, history)
                    .ok_or_else(unsupported)?;
                if change
                    .destination
                    .as_ref()
                    .is_some_and(|expected| expected != &destination)
                {
                    return Err(unsupported());
                }
                self.check_destinations(&destination, history, ordinal)
                    .await?;
            }
            Some(ProtocolUuid::parse(&object.identity).map_err(failed)?)
        } else {
            if (after && change.create) || (!after && !change.create && !change.guarded) {
                return Err(unsupported());
            }
            None
        };
        let destinations = if let Some(target) = &change.destination {
            self.check_destinations(target, history, ordinal).await?
        } else {
            BTreeMap::new()
        };
        Ok(ObjectEvidence {
            identity,
            destinations,
        })
    }

    pub(super) async fn check_destinations(
        &mut self,
        target: &str,
        history: &str,
        ordinal: u32,
    ) -> Result<BTreeMap<String, String>, SchemalaneError> {
        let database = self.bound.database().to_owned();
        self.check_grant(&format!(
            "CHECK GRANT SHOW TABLES, SHOW COLUMNS ON {}.*",
            backquoted(&database)
        ))
        .await?;
        let mut catalog = BTreeMap::new();
        for item in self
            .fresh_catalog()
            .await?
            .into_iter()
            .filter(|object| object.database == database)
        {
            if catalog.insert(item.name.clone(), item).is_some() {
                return Err(unsupported());
            }
        }
        let mut work = vec![target.to_owned()];
        let mut visited = BTreeSet::new();
        let mut result = BTreeMap::new();
        while let Some(name) = work.pop() {
            if !visited.insert(name.clone()) {
                continue;
            }
            let item = catalog.get(&name).ok_or_else(unsupported)?;
            let StorageObservation::Local { uuid, .. } = self
                .bound
                .observe_storage_target(&name, history, StoragePrivilege::Alter, ordinal)
                .await
                .map_err(failed)?
            else {
                return Err(unsupported());
            };
            if item.identity != uuid.as_str()
                || item.dependencies_database.len() != item.dependencies_table.len()
            {
                return Err(unsupported());
            }
            result.insert(name, item.identity.clone());
            for (db, view_name) in item
                .dependencies_database
                .iter()
                .zip(&item.dependencies_table)
            {
                if db != &database {
                    return Err(unsupported());
                }
                let view = catalog.get(view_name).ok_or_else(unsupported)?;
                if view.engine != "MaterializedView" {
                    return Err(unsupported());
                }
                let next = read_view_destination(&view.definition, &database, history)
                    .ok_or_else(unsupported)?;
                result.insert(view_name.clone(), view.identity.clone());
                work.push(next);
            }
        }
        Ok(result)
    }
}
