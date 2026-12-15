use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

use super::{HeldMarker, ProtocolUuid, backquoted};
use crate::{
    SchemalaneError,
    clickhouse::{
        bootstrap::RequestClass,
        failed,
        history_definition::history_column_names,
        insert_policy::{
            ReadSource, read_catalog_qualified_sources, read_catalog_sources, read_function_calls,
            read_qualified_sources, read_sources,
        },
        object_policy::{
            DictionarySource, read_catalog_dictionary_functions, read_catalog_dictionary_source,
            read_catalog_join_functions, read_dictionary_functions, read_dictionary_source,
            read_join_functions, read_view_destination,
        },
        transport::is_local_storage_engine,
    },
};

fn unsupported() -> SchemalaneError {
    SchemalaneError::Validation(
        "ClickHouse could not verify local read sources and their column layouts".into(),
    )
}

fn has_stored_expression(default_type: &str, default_expression: &str) -> bool {
    !default_type.is_empty() || !default_expression.is_empty()
}

fn dictionary_credentials_match(
    source: &DictionarySource,
    migration: Option<&(String, String)>,
) -> bool {
    match migration {
        Some((user, password)) => {
            source.user.as_deref() == Some(user.as_str())
                && (source.password.as_deref() == Some("[HIDDEN]")
                    || source.password.as_deref() == Some(password.as_str()))
        }
        None => {
            (source.user.is_none() && source.password.is_none())
                || (source.user.as_deref() == Some("default")
                    && source.password.as_deref() == Some("[HIDDEN]"))
        }
    }
}

impl HeldMarker<'_> {
    async fn preflight_select_grant(&mut self, source: &ReadSource) -> Result<(), SchemalaneError> {
        let database = source.database.as_deref().unwrap_or(self.bound.database());
        self.check_grant(&format!(
            "CHECK GRANT SELECT ON {}.{}",
            backquoted(database),
            backquoted(&source.table)
        ))
        .await
    }

    async fn preflight_named_grant(&mut self, name: &str) -> Result<(), SchemalaneError> {
        let database = self.bound.database().to_owned();
        let table = if let Some((source_database, table)) = name.split_once('.') {
            if source_database != database {
                return Err(unsupported());
            }
            table
        } else {
            name
        };
        self.preflight_select_grant(&ReadSource {
            database: Some(database),
            table: table.to_owned(),
        })
        .await
    }

    async fn preflight_dict_get_grant(&mut self, name: &str) -> Result<(), SchemalaneError> {
        let database = self.bound.database().to_owned();
        let table = name.split_once('.').map_or(name, |(_, table)| table);
        self.check_grant(&format!(
            "CHECK GRANT dictGet ON {}.{}",
            backquoted(&database),
            backquoted(table)
        ))
        .await
    }

    pub(in crate::clickhouse::marker_lock) async fn preflight_read_grants(
        &mut self,
        sql: &str,
        history: &str,
    ) -> Result<(), SchemalaneError> {
        let database = self.bound.database().to_owned();
        self.check_user_functions(sql, false, 0).await?;
        if let Some(source) = read_dictionary_source(sql, &database, history) {
            return self.preflight_named_grant(&source.table).await;
        }
        let mut work = read_qualified_sources(sql, &database, history).ok_or_else(unsupported)?;
        let mut dictionary_work = read_dictionary_functions(sql).ok_or_else(unsupported)?;
        let mut join_work = read_join_functions(sql).ok_or_else(unsupported)?;
        if work.is_empty() && dictionary_work.is_empty() && join_work.is_empty() {
            return Ok(());
        }
        let mut catalog = BTreeMap::new();
        for object in self.fresh_catalog().await? {
            if object.database == database && catalog.insert(object.name.clone(), object).is_some()
            {
                return Err(unsupported());
            }
        }
        let sources = |query: &str| {
            read_catalog_qualified_sources(query, &database, history).ok_or_else(unsupported)
        };
        let mut visited = BTreeSet::new();
        while let Some(name) = work.pop() {
            self.preflight_select_grant(&name).await?;
            if !visited.insert(name.table.clone()) {
                continue;
            }
            let Some(object) = catalog.get(&name.table) else {
                continue;
            };
            match object.engine.as_str() {
                "View" | "MaterializedView" => {
                    work.extend(sources(&object.definition)?);
                    dictionary_work.extend(
                        read_catalog_dictionary_functions(&object.definition)
                            .ok_or_else(unsupported)?,
                    );
                    join_work.extend(
                        read_catalog_join_functions(&object.definition).ok_or_else(unsupported)?,
                    );
                }
                engine if is_local_storage_engine(engine) || engine == "Join" => {}
                _ => return Err(unsupported()),
            }
        }
        let mut dictionaries = BTreeSet::new();
        while let Some(name) = dictionary_work.pop() {
            self.preflight_dict_get_grant(&name).await?;
            if !dictionaries.insert(name.clone()) {
                continue;
            }
            let table = name
                .split_once('.')
                .map_or(name.as_str(), |(_, table)| table);
            let Some(object) = catalog.get(table) else {
                continue;
            };
            if object.engine != "Dictionary" {
                return Err(unsupported());
            }
            let source = read_catalog_dictionary_source(&object.definition, &database, history)
                .ok_or_else(unsupported)?;
            self.preflight_named_grant(&source.table).await?;
        }
        let mut joins = BTreeSet::new();
        while let Some(name) = join_work.pop() {
            self.preflight_named_grant(&name).await?;
            joins.insert(name);
        }
        Ok(())
    }

    pub(super) async fn check_read_sources(
        &mut self,
        sql: &str,
        history: &str,
        ordinal: u32,
        created: &BTreeSet<String>,
    ) -> Result<(), SchemalaneError> {
        let database = self.bound.database().to_owned();
        if let Some(source) = read_dictionary_source(sql, &database, history) {
            self.check_dictionary_source(&source, ordinal).await?;
            return Ok(());
        }
        self.check_user_functions(sql, false, ordinal).await?;
        let sources =
            |query: &str| read_catalog_sources(query, &database, history).ok_or_else(unsupported);
        let mut work = read_sources(sql, &database, history).ok_or_else(unsupported)?;
        work.retain(|name| !created.contains(name));
        let mut dictionary_work = read_dictionary_functions(sql).ok_or_else(unsupported)?;
        let mut join_work = read_join_functions(sql).ok_or_else(unsupported)?;
        if work.is_empty() && dictionary_work.is_empty() && join_work.is_empty() {
            return Ok(());
        }
        self.check_grant(&format!(
            "CHECK GRANT SHOW TABLES, SHOW COLUMNS ON {}.*",
            backquoted(&database)
        ))
        .await?;
        let mut catalog = BTreeMap::new();
        for object in self.fresh_catalog().await? {
            if object.database == database && catalog.insert(object.name.clone(), object).is_some()
            {
                return Err(unsupported());
            }
        }
        let mut visited = BTreeSet::new();
        while let Some(name) = work.pop() {
            if !visited.insert(name.clone()) {
                continue;
            }
            let object = catalog.get(&name).ok_or_else(unsupported)?;
            ProtocolUuid::parse(&object.identity).map_err(failed)?;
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
                    let target = read_view_destination(&object.definition, &database, history)
                        .ok_or_else(unsupported)?;
                    self.check_destinations(&target, history, ordinal).await?;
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
                engine if is_local_storage_engine(engine) => {}
                _ => return Err(unsupported()),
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

    pub(in crate::clickhouse::marker_lock) async fn check_user_functions(
        &mut self,
        sql: &str,
        catalog: bool,
        ordinal: u32,
    ) -> Result<(), SchemalaneError> {
        #[derive(Deserialize)]
        struct Function {
            name: String,
            origin: String,
        }

        let calls = read_function_calls(sql, catalog).ok_or_else(unsupported)?;
        if calls.is_empty() {
            return Ok(());
        }
        let (response, id) = self
            .bound
            .prepare_checked(RequestClass::Control, ordinal)
            .map_err(failed)?
            .send("SELECT name, toString(origin) AS origin FROM system.functions WHERE origin != 'System' UNION ALL SELECT name, 'TableFunction' AS origin FROM system.table_functions FORMAT JSON")
            .await
            .map_err(failed)?;
        let functions = response
            .completed()
            .read_rows::<Function>(&id, &[("name", "String"), ("origin", "String")])
            .map_err(failed)?;
        if functions
            .iter()
            .any(|function| function.origin != "System" && calls.contains(&function.name))
        {
            return Err(unsupported());
        }
        Ok(())
    }

    pub(in crate::clickhouse::marker_lock) async fn check_dictionary_read(
        &mut self,
        name: &str,
        history: &str,
        ordinal: u32,
    ) -> Result<(), SchemalaneError> {
        let object = if let Some((database, table)) = name.split_once('.') {
            if database != self.bound.database() {
                return Err(unsupported());
            }
            self.catalog_object(table).await?
        } else {
            self.catalog_object(name).await?
        };
        let object = object.ok_or_else(unsupported)?;
        if object.engine != "Dictionary" {
            return Err(unsupported());
        }
        ProtocolUuid::parse(&object.identity).map_err(failed)?;
        let database = self.bound.database().to_owned();
        let source = read_catalog_dictionary_source(&object.definition, &database, history)
            .ok_or_else(unsupported)?;
        self.check_dictionary_source(&source, ordinal).await
    }

    pub(in crate::clickhouse::marker_lock) async fn check_join_read(
        &mut self,
        name: &str,
        ordinal: u32,
    ) -> Result<(), SchemalaneError> {
        let object = if let Some((database, table)) = name.split_once('.') {
            if database != self.bound.database() {
                return Err(unsupported());
            }
            self.catalog_object(table).await?
        } else {
            self.catalog_object(name).await?
        };
        let object = object.ok_or_else(unsupported)?;
        if object.engine != "Join" {
            return Err(unsupported());
        }
        ProtocolUuid::parse(&object.identity).map_err(failed)?;
        self.check_read_columns(&object.name, ordinal).await
    }

    pub(in crate::clickhouse::marker_lock) async fn check_dictionary_source(
        &mut self,
        source: &DictionarySource,
        ordinal: u32,
    ) -> Result<(), SchemalaneError> {
        let database = self.bound.database().to_owned();
        if source.database != database
            || !dictionary_credentials_match(source, self.bound.credentials())
        {
            return Err(unsupported());
        }
        self.check_grant(&format!(
            "CHECK GRANT SHOW TABLES, SHOW COLUMNS ON {}.*",
            backquoted(&database)
        ))
        .await?;
        let object = self
            .catalog_object(&source.table)
            .await?
            .ok_or_else(unsupported)?;
        if !is_local_storage_engine(&object.engine) {
            return Err(unsupported());
        }
        ProtocolUuid::parse(&object.identity).map_err(failed)?;
        self.check_read_columns(&source.table, ordinal).await
    }

    pub(in crate::clickhouse::marker_lock) async fn check_read_columns(
        &mut self,
        name: &str,
        ordinal: u32,
    ) -> Result<(), SchemalaneError> {
        #[derive(Deserialize)]
        struct Column {
            name: String,
            #[serde(rename = "default_kind")]
            default_type: String,
            default_expression: String,
        }

        let literal = name.replace('\\', "\\\\").replace('\'', "\\'");
        let sql = format!(
            "SELECT name, default_kind, default_expression FROM system.columns \
             WHERE database = currentDatabase() AND table = '{literal}' FORMAT JSON"
        );
        let (response, id) = self
            .bound
            .prepare_checked(RequestClass::Control, ordinal)
            .map_err(failed)?
            .send(&sql)
            .await
            .map_err(failed)?;
        let columns = response
            .completed()
            .read_rows::<Column>(
                &id,
                &[
                    ("name", "String"),
                    ("default_kind", "String"),
                    ("default_expression", "String"),
                ],
            )
            .map_err(failed)?;
        let mut names = BTreeSet::new();
        for column in columns {
            if column.name.is_empty()
                || has_stored_expression(&column.default_type, &column.default_expression)
                || !names.insert(column.name)
            {
                return Err(unsupported());
            }
        }
        if names.is_empty()
            || history_column_names()
                .iter()
                .all(|name| names.contains(*name))
        {
            return Err(unsupported());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{DictionarySource, dictionary_credentials_match, has_stored_expression};

    #[test]
    fn dictionary_credentials_follow_migration_identity() {
        let source = |user: Option<&str>, password: Option<&str>| DictionarySource {
            database: "default".to_owned(),
            table: "events".to_owned(),
            user: user.map(str::to_owned),
            password: password.map(str::to_owned),
        };
        assert!(dictionary_credentials_match(&source(None, None), None));
        assert!(!dictionary_credentials_match(
            &source(Some("default"), None),
            None
        ));
        let identity = ("migration".to_owned(), "secret".to_owned());
        assert!(dictionary_credentials_match(
            &source(Some("migration"), Some("secret")),
            Some(&identity)
        ));
        assert!(!dictionary_credentials_match(
            &source(None, None),
            Some(&identity)
        ));
        assert!(!dictionary_credentials_match(
            &source(Some("other"), Some("secret")),
            Some(&identity)
        ));
        assert!(!dictionary_credentials_match(
            &source(Some("migration"), Some("other")),
            Some(&identity)
        ));
        assert!(dictionary_credentials_match(
            &source(Some("migration"), Some("[HIDDEN]")),
            Some(&identity)
        ));
        assert!(dictionary_credentials_match(
            &source(Some("default"), Some("[HIDDEN]")),
            None
        ));
        assert!(!dictionary_credentials_match(
            &source(Some("other"), Some("[HIDDEN]")),
            Some(&identity)
        ));
    }

    #[test]
    fn stored_expressions_are_detected() {
        assert!(!has_stored_expression("", ""));
        for (kind, expression) in [
            ("ALIAS", "dictGet('d', 'v', 1)"),
            ("DEFAULT", "1"),
            ("MATERIALIZED", "now()"),
            ("", "joinGet('j', 'v', 1)"),
        ] {
            assert!(has_stored_expression(kind, expression));
        }
    }
}
