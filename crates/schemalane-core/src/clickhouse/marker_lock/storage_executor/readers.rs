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
            DictionarySource, local_table_name, qualified_dictionary_name,
            read_catalog_dictionary_functions, read_catalog_dictionary_source,
            read_catalog_join_functions, read_dictionary_functions, read_dictionary_source,
            read_join_functions, read_view_destination,
        },
        transport::is_local_storage_engine,
        write_policy::{ReadRole, read_role_accepts_engine},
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

/// Whether a dictionary source reads as the migration identity. A catalog source is
/// redacted, so only its user can be checked; a source a migration writes carries its
/// password, and `[HIDDEN]` there is a wrong one.
fn dictionary_credentials_match(
    source: &DictionarySource,
    migration: Option<&(String, String)>,
) -> bool {
    match migration {
        Some((user, password)) => {
            source.user.as_deref() == Some(user.as_str())
                && (source.redacted || source.password.as_deref() == Some(password.as_str()))
        }
        None => {
            (source.user.is_none() && source.password.is_none() && !source.redacted)
                || (source.user.as_deref() == Some("default") && source.redacted)
        }
    }
}

impl HeldMarker<'_> {
    /// A dictionary may read only its own database, as the migration identity.
    /// Live reads and fresh preflight both decide through this method.
    fn dictionary_source_is_allowed(&self, source: &DictionarySource) -> bool {
        source.database == self.bound.database()
            && dictionary_credentials_match(source, self.bound.credentials())
    }

    async fn preflight_select_grant(&mut self, source: &ReadSource) -> Result<(), SchemalaneError> {
        let database = source.database.as_deref().unwrap_or(self.bound.database());
        self.check_grant(&format!(
            "CHECK GRANT SELECT ON {}.{}",
            backquoted(database),
            backquoted(&source.table)
        ))
        .await
    }

    /// A dictionary source is already decoded into its table name: the name is a
    /// table, never a `database.table` function argument.
    async fn preflight_dictionary_source_grant(
        &mut self,
        table: String,
    ) -> Result<(), SchemalaneError> {
        let database = self.bound.database().to_owned();
        self.preflight_select_grant(&ReadSource {
            database: Some(database),
            table,
        })
        .await
    }

    /// A `joinGet` argument is text the server resolves: split it like the server does.
    async fn preflight_join_grant(&mut self, name: &str) -> Result<(), SchemalaneError> {
        let database = self.bound.database().to_owned();
        let table = local_table_name(name, &database).ok_or_else(unsupported)?;
        self.preflight_select_grant(&ReadSource {
            database: Some(database.clone()),
            table: table.to_owned(),
        })
        .await
    }

    async fn preflight_dict_get_grant(&mut self, name: &str) -> Result<(), SchemalaneError> {
        let database = self.bound.database().to_owned();
        let table = qualified_dictionary_name(name, &database)?;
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
        if let Some(source) = read_dictionary_source(sql, &database, history) {
            if !self.dictionary_source_is_allowed(&source) {
                return Err(unsupported());
            }
            return self.preflight_dictionary_source_grant(source.table).await;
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
            let table = qualified_dictionary_name(&name, &database)?;
            let Some(object) = catalog.get(table) else {
                continue;
            };
            if !read_role_accepts_engine(ReadRole::DictionaryFunction, &object.engine) {
                return Err(unsupported());
            }
            let source = read_catalog_dictionary_source(&object.definition, &database, history)
                .ok_or_else(unsupported)?;
            self.preflight_dictionary_source_grant(source.table).await?;
        }
        let mut joins = BTreeSet::new();
        while let Some(name) = join_work.pop() {
            self.preflight_join_grant(&name).await?;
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

    pub(in crate::clickhouse::marker_lock) async fn check_user_functions(
        &mut self,
        sql: &str,
        catalog: bool,
        ordinal: u32,
    ) -> Result<(), SchemalaneError> {
        #[derive(Deserialize)]
        struct Function {
            name: String,
        }

        let calls: BTreeSet<String> = read_function_calls(sql, catalog)
            .ok_or_else(unsupported)?
            .into_iter()
            .map(|call| call.to_ascii_lowercase())
            .collect();
        if calls.is_empty() {
            return Ok(());
        }
        // Everything a migration may not call is derived from the server registry:
        // user-defined functions, table functions, and the AI functions with their
        // aliases. The server resolves a few table functions (`filesystem`, `format`,
        // `values`, ...) without case, and `system.table_functions` does not flag
        // them, so every name is compared without ASCII case.
        let (response, id) = self
            .bound
            .prepare_checked(RequestClass::Control, ordinal)
            .map_err(failed)?
            .send(
                "SELECT name FROM system.functions WHERE origin != 'System' \
                 OR categories = 'AI' \
                 OR alias_to IN (SELECT name FROM system.functions WHERE categories = 'AI') \
                 UNION ALL SELECT name FROM system.table_functions FORMAT JSON",
            )
            .await
            .map_err(failed)?;
        let functions = response
            .completed()
            .read_rows::<Function>(&id, &[("name", "String")])
            .map_err(failed)?;
        if functions
            .iter()
            .any(|function| calls.contains(&function.name.to_ascii_lowercase()))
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
        let table = qualified_dictionary_name(name, self.bound.database())?;
        let object = self.catalog_object(table).await?.ok_or_else(unsupported)?;
        if !read_role_accepts_engine(ReadRole::DictionaryFunction, &object.engine) {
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
        let table = local_table_name(name, self.bound.database()).ok_or_else(unsupported)?;
        let object = self.catalog_object(table).await?.ok_or_else(unsupported)?;
        if !read_role_accepts_engine(ReadRole::JoinFunction, &object.engine) {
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
        if !self.dictionary_source_is_allowed(source) {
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
        if !read_role_accepts_engine(ReadRole::DictionarySource, &object.engine) {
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
            redacted: false,
        };
        let catalog = |user: &str| DictionarySource {
            redacted: true,
            ..source(Some(user), None)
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
        // The server redacts every password in the catalog, so a catalog source matches on
        // its user alone.
        assert!(dictionary_credentials_match(
            &catalog("migration"),
            Some(&identity)
        ));
        assert!(dictionary_credentials_match(&catalog("default"), None));
        assert!(!dictionary_credentials_match(
            &catalog("other"),
            Some(&identity)
        ));
        // In a migration's own statement the sentinel is just a wrong password.
        assert!(!dictionary_credentials_match(
            &source(Some("migration"), Some("[HIDDEN]")),
            Some(&identity)
        ));
        assert!(!dictionary_credentials_match(
            &source(Some("default"), Some("[HIDDEN]")),
            None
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
