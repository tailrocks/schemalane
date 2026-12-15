use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

use super::{HeldMarker, ProtocolUuid, backquoted};
use crate::{
    SchemalaneError,
    clickhouse::{
        bootstrap::RequestClass,
        failed,
        history_definition::history_column_names,
        insert_policy::{read_catalog_sources, read_sources},
        object_policy::read_view_destination,
        transport::is_local_storage_engine,
    },
};

fn unsupported() -> SchemalaneError {
    SchemalaneError::Validation(
        "ClickHouse could not verify local read sources and their column layouts".into(),
    )
}

impl HeldMarker<'_> {
    pub(super) async fn check_read_sources(
        &mut self,
        sql: &str,
        history: &str,
        ordinal: u32,
    ) -> Result<(), SchemalaneError> {
        let database = self.bound.database().to_owned();
        let sources =
            |query: &str| read_catalog_sources(query, &database, history).ok_or_else(unsupported);
        let mut work = read_sources(sql, &database, history).ok_or_else(unsupported)?;
        if work.is_empty() {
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
                "View" => work.extend(sources(&object.definition)?),
                "MaterializedView" => {
                    let target = read_view_destination(&object.definition, &database, history)
                        .ok_or_else(unsupported)?;
                    self.check_destinations(&target, history, ordinal).await?;
                    work.extend(sources(&object.definition)?);
                }
                engine if is_local_storage_engine(engine) => {}
                _ => return Err(unsupported()),
            }
            self.check_read_columns(&name, ordinal).await?;
        }
        Ok(())
    }

    pub(in crate::clickhouse::marker_lock) async fn check_read_columns(
        &mut self,
        name: &str,
        ordinal: u32,
    ) -> Result<(), SchemalaneError> {
        #[derive(Deserialize)]
        struct Column {
            name: String,
        }

        let literal = name.replace('\\', "\\\\").replace('\'', "\\'");
        let sql = format!(
            "SELECT name FROM system.columns WHERE database = currentDatabase() \
             AND table = '{literal}' FORMAT JSON"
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
            .read_rows::<Column>(&id, &[("name", "String")])
            .map_err(failed)?;
        let mut names = BTreeSet::new();
        for column in columns {
            if column.name.is_empty() || !names.insert(column.name) {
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
