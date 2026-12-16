use super::{HeldMarker, ProtocolUuid, backquoted, fresh::Object};
use crate::{
    SchemalaneError,
    clickhouse::{
        failed,
        history_definition::lexemes,
        insert_policy::read_catalog_sources,
        object_policy::{
            ObjectChange, column_ttls_are_simple, merge_tree_keys_are_simple,
            read_catalog_dictionary_functions, read_catalog_dictionary_source,
            read_catalog_join_functions, read_view_destination,
        },
        scanner::TokenKind,
        transport::{StorageObservation, StoragePrivilege, is_merge_tree_engine},
        write_policy::{ReadRole, destination_admits, read_role_accepts_engine},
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

struct TriggeredReadGraph<'a> {
    catalog: &'a BTreeMap<String, Object>,
    destination_work: &'a mut Vec<String>,
    visited: &'a mut BTreeSet<String>,
    result: &'a mut BTreeMap<String, String>,
}

impl HeldMarker<'_> {
    pub(in crate::clickhouse::marker_lock) async fn catalog_object(
        &mut self,
        name: &str,
    ) -> Result<Option<Object>, SchemalaneError> {
        let catalog = self.fresh_catalog().await?;
        let database = self.bound.database();
        let mut matches = catalog
            .into_iter()
            .filter(|object| object.database == database && object.name == name);
        let observed = matches.next();
        if matches.next().is_some() {
            return Err(unsupported());
        }
        Ok(observed)
    }

    pub(super) async fn require_merge_tree(&mut self, name: &str) -> Result<(), SchemalaneError> {
        let object = self.catalog_object(name).await?.ok_or_else(unsupported)?;
        if !is_merge_tree_engine(&object.engine) {
            return Err(unsupported());
        }
        ProtocolUuid::parse(&object.identity).map_err(failed)?;
        Ok(())
    }

    /// Every privilege the statement needs, derived from its shape. Live planning and
    /// fresh preflight both check exactly this list.
    pub(super) async fn check_object_grants(
        &mut self,
        change: &ObjectChange,
    ) -> Result<(), SchemalaneError> {
        for grant in change.required_grants(self.bound.database()) {
            self.check_grant(&format!("CHECK GRANT {grant}")).await?;
        }
        Ok(())
    }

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
            self.check_object_grants(change).await?;
        }
        if self
            .bound
            .has_detached_table(&change.name, ordinal)
            .await
            .map_err(failed)?
        {
            return Err(unsupported());
        }
        let identity = if let Some(object) = self.catalog_object(&change.name).await? {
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
            if object.engine == "Dictionary" {
                let source = read_catalog_dictionary_source(&object.definition, &database, history)
                    .ok_or_else(unsupported)?;
                let mut comparison = source.clone();
                if change.create
                    && comparison.redacted
                    && let Some(expected) = &change.source
                {
                    comparison.password.clone_from(&expected.password);
                    comparison.redacted = false;
                }
                if change
                    .source
                    .as_ref()
                    .is_some_and(|expected| expected != &comparison)
                {
                    return Err(unsupported());
                }
                self.check_dictionary_source(&source, ordinal).await?;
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

    pub(super) async fn check_object_move(
        &mut self,
        name: &str,
        history: &str,
        ordinal: u32,
    ) -> Result<(), SchemalaneError> {
        let database = self.bound.database().to_owned();
        let object = self.catalog_object(name).await?.ok_or_else(unsupported)?;
        if object.dependencies_database.len() != object.dependencies_table.len()
            || object.loading_dependencies_database.len() != object.loading_dependencies_table.len()
            || object
                .dependencies_database
                .iter()
                .chain(&object.loading_dependencies_database)
                .any(|dependency| dependency != &database)
            || object
                .dependencies_table
                .iter()
                .chain(&object.loading_dependencies_table)
                .any(String::is_empty)
        {
            return Err(unsupported());
        }
        ProtocolUuid::parse(&object.identity).map_err(failed)?;
        match object.engine.as_str() {
            "View" => {}
            "Dictionary" => {
                let source = read_catalog_dictionary_source(&object.definition, &database, history)
                    .ok_or_else(unsupported)?;
                self.check_dictionary_source(&source, ordinal).await?;
            }
            "MaterializedView" => {
                let destination = read_view_destination(&object.definition, &database, history)
                    .ok_or_else(unsupported)?;
                self.check_destinations(&destination, history, ordinal)
                    .await?;
            }
            _ => return Err(unsupported()),
        }
        Ok(())
    }

    async fn check_triggered_reads(
        &mut self,
        definition: &str,
        database: &str,
        history: &str,
        ordinal: u32,
        graph: &mut TriggeredReadGraph<'_>,
    ) -> Result<(), SchemalaneError> {
        let sources =
            |query: &str| read_catalog_sources(query, database, history).ok_or_else(unsupported);
        self.check_user_functions(definition, true, ordinal).await?;
        let mut work = sources(definition)?;
        let mut dictionary_work =
            read_catalog_dictionary_functions(definition).ok_or_else(unsupported)?;
        let mut join_work = read_catalog_join_functions(definition).ok_or_else(unsupported)?;
        while let Some(name) = work.pop() {
            if !graph.visited.insert(name.clone()) {
                continue;
            }
            let object = graph.catalog.get(&name).ok_or_else(unsupported)?;
            let identity = ProtocolUuid::parse(&object.identity).map_err(failed)?;
            graph
                .result
                .insert(name.clone(), identity.as_str().to_owned());
            if !read_role_accepts_engine(ReadRole::Source, &object.engine) {
                return Err(unsupported());
            }
            match object.engine.as_str() {
                "View" => {
                    work.extend(sources(&object.definition)?);
                    dictionary_work.extend(
                        read_catalog_dictionary_functions(&object.definition)
                            .ok_or_else(unsupported)?,
                    );
                    join_work.extend(
                        read_catalog_join_functions(&object.definition).ok_or_else(unsupported)?,
                    );
                    self.check_user_functions(&object.definition, true, ordinal)
                        .await?;
                }
                "MaterializedView" => {
                    let target = read_view_destination(&object.definition, database, history)
                        .ok_or_else(unsupported)?;
                    graph.destination_work.push(target);
                    work.extend(sources(&object.definition)?);
                    dictionary_work.extend(
                        read_catalog_dictionary_functions(&object.definition)
                            .ok_or_else(unsupported)?,
                    );
                    join_work.extend(
                        read_catalog_join_functions(&object.definition).ok_or_else(unsupported)?,
                    );
                    self.check_user_functions(&object.definition, true, ordinal)
                        .await?;
                }
                _ => {}
            }
            self.check_read_columns(&name, ordinal).await?;
        }
        let mut dictionaries = BTreeSet::new();
        while let Some(name) = dictionary_work.pop() {
            if dictionaries.insert(name.clone()) {
                self.check_dictionary_read(&name, history, ordinal).await?;
            }
        }
        let mut joins = BTreeSet::new();
        while let Some(name) = join_work.pop() {
            if joins.insert(name.clone()) {
                self.check_join_read(&name, ordinal).await?;
            }
        }
        Ok(())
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
        let mut read_visited = BTreeSet::new();
        let mut result = BTreeMap::new();
        while let Some(name) = work.pop() {
            if !visited.insert(name.clone()) {
                continue;
            }
            let item = catalog.get(&name).ok_or_else(unsupported)?;
            column_ttls_are_simple(&item.definition, true).ok_or_else(unsupported)?;
            merge_tree_keys_are_simple(&item.definition, true).ok_or_else(unsupported)?;
            let mut has_secondary_structure = false;
            let mut depth = 0usize;
            for (kind, text) in lexemes(&item.definition).map_err(failed)? {
                if kind == TokenKind::Word
                    && (matches!(
                        text.to_ascii_uppercase().as_str(),
                        "CONSTRAINT" | "PROJECTION" | "INDEX"
                    ) || depth == 0 && text.eq_ignore_ascii_case("TTL"))
                {
                    has_secondary_structure = true;
                }
                if kind == TokenKind::Symbol {
                    match text {
                        "(" | "[" => depth += 1,
                        ")" | "]" => depth = depth.checked_sub(1).ok_or_else(unsupported)?,
                        _ => {}
                    }
                }
            }
            if !destination_admits(has_secondary_structure) {
                return Err(unsupported());
            }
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
            self.check_read_columns(&name, ordinal).await?;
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
                let identity = ProtocolUuid::parse(&view.identity).map_err(failed)?;
                result.insert(view_name.clone(), identity.as_str().to_owned());
                self.check_triggered_reads(
                    &view.definition,
                    &database,
                    history,
                    ordinal,
                    &mut TriggeredReadGraph {
                        catalog: &catalog,
                        destination_work: &mut work,
                        visited: &mut read_visited,
                        result: &mut result,
                    },
                )
                .await?;
                work.push(next);
            }
        }
        Ok(result)
    }
}
