pub(crate) struct HistoryWrite<'a> {
    pub(crate) repository: &'a HistoryRepository,
    pub(crate) installed_rank: i32,
    pub(crate) version: &'a str,
    pub(crate) description: &'a str,
    pub(crate) migration_type: &'a str,
    pub(crate) script: &'a str,
    pub(crate) checksum: Option<i32>,
    pub(crate) installed_by: &'a str,
}
#[derive(Debug, Clone)]
pub(crate) struct HistoryRow {
    pub(crate) installed_rank: i32,
    pub(crate) version: Option<String>,
    pub(crate) description: String,
    pub(crate) migration_type: String,
    pub(crate) script: String,
    pub(crate) checksum: Option<i32>,
    pub(crate) installed_on: String,
    pub(crate) execution_time: i32,
    pub(crate) success: bool,
}

/// Owns every SQL statement touching the Flyway-compatible history table.
/// Its DDL and column set are the compatibility contract from spec section 6.
pub(crate) struct HistoryRepository {
    schema: String,
    qualified: String,
    history_table: String,
}

impl HistoryRepository {
    pub(crate) fn table_name(&self) -> &str {
        &self.history_table
    }

    const SELECT_COLUMNS: &'static str = "\"installed_rank\", \"version\", \"description\", \"type\", \"script\", \"checksum\", \"installed_by\", \"installed_on\"::text AS \"installed_on\", \"execution_time\", \"success\"";
    // installed_on is intentionally omitted: PostgreSQL supplies its now() default.
    const INSERT_COLUMNS: &'static str = "\"installed_rank\", \"version\", \"description\", \"type\", \"script\", \"checksum\", \"installed_by\", \"execution_time\", \"success\"";

    pub(crate) fn new(schema: &str, history_table: &str) -> Self {
        Self {
            schema: schema.to_owned(),
            qualified: qualified_table(schema, history_table),
            history_table: history_table.to_owned(),
        }
    }

    pub(crate) async fn ensure_table(&self, client: &Client) -> Result<(), SchemalaneError> {
        if !self.exists(client).await? {
            let ddl = format!(
                "\
CREATE TABLE {table} (\
\"installed_rank\" INTEGER NOT NULL,\
\"version\" VARCHAR(50),\
\"description\" VARCHAR(200) NOT NULL,\
\"type\" VARCHAR(20) NOT NULL,\
\"script\" VARCHAR(1000) NOT NULL,\
\"checksum\" INTEGER,\
\"installed_by\" VARCHAR(100) NOT NULL,\
\"installed_on\" TIMESTAMP NOT NULL DEFAULT now(),\
\"execution_time\" INTEGER NOT NULL,\
\"success\" BOOLEAN NOT NULL,\
CONSTRAINT {pk} PRIMARY KEY (\"installed_rank\")\
)",
                table = self.qualified,
                pk = quote_ident(&crate::ident::bounded_name(&self.history_table, "_pk")),
            );
            create_object(client, &ddl, &format!("history table {}", self.qualified)).await?;
        }
        let index = crate::ident::bounded_name(&self.history_table, "_s_idx");
        let qualified_index = qualified_table(&self.schema, &index);
        if !relation_exists(client, &qualified_index).await? {
            let ddl = format!(
                "CREATE INDEX {} ON {} (\"success\")",
                quote_ident(&index),
                self.qualified
            );
            create_object(client, &ddl, &format!("index {qualified_index}")).await?;
        }
        Ok(())
    }

    pub(crate) async fn exists(&self, client: &Client) -> Result<bool, SchemalaneError> {
        relation_exists(client, &self.qualified).await
    }

    pub(crate) async fn load(&self, client: &Client) -> Result<Vec<HistoryRow>, SchemalaneError> {
        let query = format!(
            "SELECT {} FROM {} ORDER BY \"installed_rank\" ASC",
            Self::SELECT_COLUMNS,
            self.qualified
        );
        let rows = client.query(&query, &[]).await?;
        Ok(rows
            .into_iter()
            .map(|row| HistoryRow {
                installed_rank: row.get("installed_rank"),
                version: row.get("version"),
                description: row.get("description"),
                migration_type: row.get("type"),
                script: row.get("script"),
                checksum: row.get("checksum"),
                installed_on: row.get("installed_on"),
                execution_time: row.get("execution_time"),
                success: row.get("success"),
            })
            .collect())
    }

    pub(crate) async fn insert_client(
        &self,
        client: &Client,
        history: &HistoryWrite<'_>,
        execution_time: i32,
        success: bool,
    ) -> Result<(), SchemalaneError> {
        let sql = format!(
            "INSERT INTO {} ({}) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            self.qualified,
            Self::INSERT_COLUMNS
        );
        let version = Some(history.version);
        let params: Vec<&(dyn ToSql + Sync)> = vec![
            &history.installed_rank,
            &version,
            &history.description,
            &history.migration_type,
            &history.script,
            &history.checksum,
            &history.installed_by,
            &execution_time,
            &success,
        ];
        client.execute(&sql, &params).await?;
        Ok(())
    }

    pub(crate) async fn insert_transaction(
        &self,
        transaction: &Transaction<'_>,
        history: &HistoryWrite<'_>,
        execution_time: i32,
    ) -> Result<(), SchemalaneError> {
        let sql = format!(
            "INSERT INTO {} ({}) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            self.qualified,
            Self::INSERT_COLUMNS
        );
        let version = Some(history.version);
        let success = true;
        let params: Vec<&(dyn ToSql + Sync)> = vec![
            &history.installed_rank,
            &version,
            &history.description,
            &history.migration_type,
            &history.script,
            &history.checksum,
            &history.installed_by,
            &execution_time,
            &success,
        ];
        transaction.execute(&sql, &params).await?;
        Ok(())
    }

    /// Deletes every failed history row. Rank gaps are left in place, and no
    /// application object is touched. Callers hold the migration advisory lock.
    pub(crate) async fn delete_failed(
        &self,
        client: &mut Client,
    ) -> Result<Vec<(i32, String)>, SchemalaneError> {
        let transaction = client.transaction().await?;
        let sql = format!(
            "DELETE FROM {} WHERE NOT \"success\" RETURNING \"installed_rank\", \"script\"",
            self.qualified
        );
        let rows = transaction.query(&sql, &[]).await?;
        let mut removed = rows
            .into_iter()
            .map(|row| (row.get("installed_rank"), row.get("script")))
            .collect::<Vec<(i32, String)>>();
        transaction.commit().await?;
        removed.sort_by_key(|row| row.0);
        Ok(removed)
    }
}
use crate::SchemalaneError;
use crate::ident::{qualified_table, quote_ident};
use std::collections::HashMap;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, GenericClient, Transaction};

/// Create `object` with `sql` when the caller has already found it missing.
///
/// PostgreSQL checks `CREATE` before `IF NOT EXISTS`, so startup must not send
/// the statement when the object is present. A concurrent session can commit
/// in the gap after that catalog read. A duplicate-object error or a catalog
/// `unique_violation` means the object is present, and startup continues.
pub(crate) async fn create_object(
    client: &impl GenericClient,
    sql: &str,
    object: &str,
) -> Result<(), SchemalaneError> {
    if let Err(error) = client.batch_execute(sql).await {
        if already_present(&error) {
            return Ok(());
        }
        if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) {
            let detail = error.as_db_error().map(|db| db.message().to_owned());
            let message = detail.unwrap_or_else(|| error.to_string());
            return Err(SchemalaneError::InsufficientPrivilege {
                privilege: "CREATE",
                object: object.to_owned(),
                message,
                source: error,
            });
        }
        return Err(error.into());
    }
    Ok(())
}

fn already_present(error: &tokio_postgres::Error) -> bool {
    let Some(db) = error.as_db_error() else {
        return false;
    };
    if matches!(
        db.code(),
        &SqlState::DUPLICATE_SCHEMA | &SqlState::DUPLICATE_TABLE | &SqlState::DUPLICATE_OBJECT
    ) {
        return true;
    }
    db.code() == &SqlState::UNIQUE_VIOLATION && db.constraint().is_some_and(catalog_name_constraint)
}

fn catalog_name_constraint(name: &str) -> bool {
    matches!(
        name,
        "pg_namespace_nspname_index"
            | "pg_class_relname_nsp_index"
            | "pg_type_typname_nsp_index"
            | "pg_constraint_conrelid_contypid_conname_index"
    )
}

async fn relation_exists(
    client: &impl GenericClient,
    qualified: &str,
) -> Result<bool, SchemalaneError> {
    let row = client
        .query_one(
            "SELECT pg_catalog.to_regclass($1::text) IS NOT NULL AS exists",
            &[&qualified],
        )
        .await?;
    Ok(row.get("exists"))
}

pub(crate) fn latest_history_by_script(history: &[HistoryRow]) -> HashMap<&str, &HistoryRow> {
    let mut latest = HashMap::new();
    for row in history {
        latest.insert(row.script.as_str(), row);
    }
    latest
}
