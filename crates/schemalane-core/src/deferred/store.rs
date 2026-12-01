//! The sidecar table that records deferred statements.

use tokio_postgres::{Client, GenericClient, Row};

use super::classify::NewEntry;
use super::{DeferredEntry, DeferredKind, DeferredStatus};
use crate::SchemalaneError;
use crate::ident::{bounded_name, qualified_table, quote_ident};

/// Owns every SQL statement touching the deferred-statement table.
pub(crate) struct DeferredRepository {
    qualified: String,
    table: String,
    schema: String,
}

impl DeferredRepository {
    const COLUMNS: &'static str = "\"seq\", \"version\", \"migration_checksum\", \"script\", \"statement_ordinal\", \"item_ordinal\", \"kind\", \"relation_schema\", \"relation_name\", \"referenced_relation\", \"object_name\", \"resolved_name\", \"sql\", \"status\", \"applied_on\"::text AS \"applied_on\", \"execution_time\", \"flushed\", \"idents\", \"staged_oid\", \"created_oid\", \"index_started\", \"index_oid\", \"search_path\", \"target_schema\", \"semantic_settings\"";

    pub(crate) fn new(schema: &str, history_table: &str) -> Self {
        let table = bounded_name(history_table, "_deferred");
        Self {
            qualified: qualified_table(schema, &table),
            table,
            schema: schema.to_owned(),
        }
    }

    pub(crate) fn table_name(&self) -> &str {
        &self.table
    }

    pub(crate) async fn ensure_table(&self, client: &mut Client) -> Result<(), SchemalaneError> {
        let transaction = client.transaction().await?;
        self.validate_namespace(&transaction).await?;
        if self.exists(&transaction).await? {
            transaction.commit().await?;
            return Ok(());
        }
        let ddl = format!(
            "\
CREATE TABLE {table} (\
\"seq\" BIGINT GENERATED ALWAYS AS IDENTITY,\
\"version\" VARCHAR(50) NOT NULL,\
\"migration_checksum\" INTEGER,\
\"script\" VARCHAR(1000) NOT NULL,\
\"statement_ordinal\" INTEGER NOT NULL,\
\"item_ordinal\" INTEGER NOT NULL,\
\"kind\" VARCHAR(20) NOT NULL,\
\"relation_schema\" VARCHAR(200),\
\"relation_name\" VARCHAR(200) NOT NULL,\
\"referenced_relation\" VARCHAR(200),\
\"object_name\" VARCHAR(200),\
\"resolved_name\" VARCHAR(200),\
\"sql\" TEXT NOT NULL,\
\"status\" VARCHAR(10) NOT NULL DEFAULT 'pending',\
\"installed_by\" VARCHAR(100) NOT NULL,\
\"created_on\" TIMESTAMP NOT NULL DEFAULT now(),\
\"applied_on\" TIMESTAMP,\
\"execution_time\" INTEGER,\
\"flushed\" BOOLEAN NOT NULL DEFAULT FALSE,\
\"idents\" TEXT[] NOT NULL DEFAULT '{{}}',\
\"staged_oid\" OID,\
\"created_oid\" OID,\
\"index_started\" BOOLEAN NOT NULL DEFAULT FALSE,\
\"index_oid\" OID,\
\"search_path\" TEXT NOT NULL,\
\"semantic_settings\" TEXT[] NOT NULL,\
\"target_schema\" TEXT NOT NULL,\
CONSTRAINT {pk} PRIMARY KEY (\"seq\"),\
CONSTRAINT {origin} UNIQUE (\"script\", \"statement_ordinal\", \"item_ordinal\")\
); COMMENT ON TABLE {table} IS 'schemalane deferred sidecar v1'",
            table = self.qualified,
            pk = quote_ident(&bounded_name(&self.table, "_pk")),
            origin = quote_ident(&bounded_name(&self.table, "_origin_uq")),
        );
        transaction.batch_execute(&ddl).await?;
        if !self.exists(&transaction).await? {
            return Err(SchemalaneError::Validation(format!(
                "{} was not created as a trusted deferred sidecar",
                self.qualified
            )));
        }
        transaction.commit().await?;
        Ok(())
    }

    pub(crate) async fn validate_namespace(
        &self,
        client: &impl GenericClient,
    ) -> Result<(), SchemalaneError> {
        let row = client.query_opt("SELECT (n.nspowner = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user) OR (n.nspowner = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = 'pg_database_owner') AND (SELECT datdba FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()) = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user))) AND NOT EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(n.nspacl, pg_catalog.acldefault('n', n.nspowner))) a WHERE a.grantee <> n.nspowner AND a.privilege_type = 'CREATE') FROM pg_catalog.pg_namespace n WHERE n.nspname = $1", &[&self.schema]).await?;
        if row.is_none_or(|row| row.get::<_, Option<bool>>(0) != Some(true)) {
            return Err(SchemalaneError::Validation(format!(
                "schema {} is not trusted for deferred metadata (check owner and CREATE privileges)",
                self.schema
            )));
        }
        Ok(())
    }

    pub(crate) async fn validate_history(
        &self,
        client: &impl GenericClient,
        history: &str,
    ) -> Result<(), SchemalaneError> {
        let name = qualified_table(&self.schema, history);
        let row = client.query_one("SELECT c.oid IS NULL OR (c.relkind = 'r' AND c.relowner = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user) AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid) AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid = c.oid AND NOT t.tgisinternal) AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class = c.oid) AND NOT EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(c.relacl, pg_catalog.acldefault('r', c.relowner))) a WHERE a.grantee <> c.relowner) AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a CROSS JOIN LATERAL pg_catalog.aclexplode(a.attacl) x WHERE a.attrelid = c.oid AND x.grantee <> c.relowner)) FROM (SELECT pg_catalog.to_regclass($1::text) AS oid) target LEFT JOIN pg_catalog.pg_class c ON c.oid = target.oid", &[&name]).await?;
        if !row.get::<_, bool>(0) {
            return Err(SchemalaneError::Validation(format!(
                "{name} is not a trusted migration history relation"
            )));
        }
        Ok(())
    }

    pub(crate) async fn exists(
        &self,
        client: &impl GenericClient,
    ) -> Result<bool, SchemalaneError> {
        self.validate_namespace(client).await?;
        let row = client
            .query_one(
                "SELECT c.oid IS NOT NULL AS exists, pg_catalog.obj_description(c.oid, 'pg_class') AS marker, \
                 COALESCE(c.relkind = 'r' AND c.relowner = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user) \
                 AND (n.nspowner = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user) OR \
                   (n.nspowner = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = 'pg_database_owner') \
                    AND (SELECT datdba FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()) = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user))) \
                 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid) AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity \
                 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid = c.oid AND NOT t.tgisinternal) \
                 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class = c.oid) \
                 AND NOT EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(n.nspacl, pg_catalog.acldefault('n', n.nspowner))) a WHERE a.grantee <> n.nspowner AND a.privilege_type = 'CREATE') \
                 AND NOT EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(c.relacl, pg_catalog.acldefault('r', c.relowner))) a WHERE a.grantee <> c.relowner) \
                 AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a \
                   JOIN pg_catalog.pg_depend d ON d.refobjid = a.attrelid AND d.refobjsubid = a.attnum AND d.deptype = 'i' \
                     AND d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass AND d.objsubid = 0 \
                   JOIN pg_catalog.pg_class s ON s.oid = d.objid \
                   WHERE a.attrelid = c.oid AND a.attname = 'seq' AND NOT a.attisdropped AND a.attidentity IN ('a', 'd') \
                   AND s.relkind = 'S' AND s.relowner = c.relowner \
                   AND NOT EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(s.relacl, pg_catalog.acldefault('S', s.relowner))) x WHERE x.grantee <> s.relowner)) \
                 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a CROSS JOIN LATERAL pg_catalog.aclexplode(a.attacl) x WHERE a.attrelid = c.oid AND x.grantee <> c.relowner), FALSE) AS trusted \
                 FROM (SELECT pg_catalog.to_regclass($1::text) AS oid) target \
                 LEFT JOIN pg_catalog.pg_class c ON c.oid = target.oid \
                 LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace",
                &[&self.qualified],
            )
            .await?;
        let exists: bool = row.get("exists");
        let marker: Option<String> = row.get("marker");
        if exists && marker.as_deref() != Some("schemalane deferred sidecar v1") {
            return Err(SchemalaneError::Validation(format!(
                "{} exists but is not a Schemalane deferred sidecar",
                self.qualified
            )));
        }
        if exists && !row.get::<_, bool>("trusted") {
            return Err(SchemalaneError::Validation(format!(
                "{} is not a trusted deferred sidecar (check owner, schema, sequence, privileges, rules, and triggers)",
                self.qualified
            )));
        }
        Ok(exists)
    }

    /// Loads every entry in execution order; an absent table means no entries.
    pub(crate) async fn load(
        &self,
        client: &impl GenericClient,
    ) -> Result<Vec<DeferredEntry>, SchemalaneError> {
        if !self.exists(client).await? {
            return Ok(Vec::new());
        }
        let query = format!(
            "SELECT {} FROM {} ORDER BY \"seq\" ASC",
            Self::COLUMNS,
            self.qualified
        );
        let rows = client.query(&query, &[]).await?;
        let entries = rows
            .iter()
            .map(entry_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        super::comments::validate_links(&entries)?;
        Ok(entries)
    }

    pub(crate) async fn count_pending(
        &self,
        client: &impl GenericClient,
    ) -> Result<usize, SchemalaneError> {
        if !self.has_marker(client).await? {
            return Ok(0);
        }
        self.exists(client).await?;
        let query = format!(
            "SELECT count(*) AS pending FROM {} WHERE \"status\" = 'pending'",
            self.qualified
        );
        let count: i64 = client.query_one(&query, &[]).await?.get("pending");
        Ok(usize::try_from(count).unwrap_or(usize::MAX))
    }

    pub(super) async fn has_marker(
        &self,
        client: &impl GenericClient,
    ) -> Result<bool, SchemalaneError> {
        let row = client.query_one("SELECT pg_catalog.obj_description(pg_catalog.to_regclass($1::text), 'pg_class') = 'schemalane deferred sidecar v1'", &[&self.qualified]).await?;
        Ok(row.get::<_, Option<bool>>(0) == Some(true))
    }

    /// Records an entry once per origin; a retried migration does not duplicate it.
    pub(crate) async fn insert(
        &self,
        client: &impl GenericClient,
        origin: &Origin<'_>,
        entry: &NewEntry,
    ) -> Result<(), SchemalaneError> {
        let sql = format!(
            "INSERT INTO {} AS existing (\"version\", \"script\", \"statement_ordinal\", \"item_ordinal\", \"kind\", \"relation_schema\", \"relation_name\", \"referenced_relation\", \"object_name\", \"sql\", \"installed_by\", \"idents\", \"search_path\", \"target_schema\", \"migration_checksum\", \"semantic_settings\") VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16) ON CONFLICT (\"script\", \"statement_ordinal\", \"item_ordinal\") DO UPDATE SET \"sql\" = existing.\"sql\" WHERE (existing.\"version\", existing.\"kind\", existing.\"relation_schema\", existing.\"relation_name\", existing.\"referenced_relation\", existing.\"object_name\", existing.\"sql\", existing.\"idents\", existing.\"search_path\", existing.\"target_schema\", existing.\"migration_checksum\", existing.\"semantic_settings\") IS NOT DISTINCT FROM (EXCLUDED.\"version\", EXCLUDED.\"kind\", EXCLUDED.\"relation_schema\", EXCLUDED.\"relation_name\", EXCLUDED.\"referenced_relation\", EXCLUDED.\"object_name\", EXCLUDED.\"sql\", EXCLUDED.\"idents\", EXCLUDED.\"search_path\", EXCLUDED.\"target_schema\", EXCLUDED.\"migration_checksum\", EXCLUDED.\"semantic_settings\") RETURNING \"seq\"",
            self.qualified
        );
        let kind = entry.kind.as_str();
        let row = client
            .query_opt(
                &sql,
                &[
                    &origin.version,
                    &origin.script,
                    &origin.statement_ordinal,
                    &origin.item_ordinal,
                    &kind,
                    &entry.relation_schema,
                    &entry.relation_name,
                    &entry.referenced_relation,
                    &entry.object_name,
                    &entry.sql,
                    &origin.installed_by,
                    &entry.idents,
                    &origin.search_path,
                    &origin.target_schema,
                    &origin.checksum,
                    &origin.semantic_settings,
                ],
            )
            .await?;
        if row.is_none() {
            return Err(SchemalaneError::Validation(format!(
                "deferred statement at {}:{}:{} changed after it was recorded",
                origin.script, origin.statement_ordinal, origin.item_ordinal
            )));
        }
        Ok(())
    }

    pub(crate) async fn check_migration(
        &self,
        client: &impl GenericClient,
        script: &str,
        checksum: Option<i32>,
    ) -> Result<(), SchemalaneError> {
        let sql = format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE \"script\" = $1 AND \"migration_checksum\" IS DISTINCT FROM $2)",
            self.qualified
        );
        let differs: bool = client.query_one(&sql, &[&script, &checksum]).await?.get(0);
        if differs {
            return Err(SchemalaneError::Validation(format!(
                "deferred statement in {script} changed after it was recorded"
            )));
        }
        Ok(())
    }

    pub(crate) async fn record_staged_foreign_key(
        &self,
        client: &impl GenericClient,
        seq: i64,
        name: &str,
        oid: u32,
    ) -> Result<(), SchemalaneError> {
        let sql = format!(
            "UPDATE {} SET \"resolved_name\" = $2, \"staged_oid\" = $3 WHERE \"seq\" = $1",
            self.qualified
        );
        client.execute(&sql, &[&seq, &name, &oid]).await?;
        Ok(())
    }

    pub(crate) async fn record_resolved_name(
        &self,
        client: &impl GenericClient,
        seq: i64,
        name: &str,
    ) -> Result<(), SchemalaneError> {
        let sql = format!(
            "UPDATE {} SET \"resolved_name\" = $2 WHERE \"seq\" = $1 AND \"resolved_name\" IS NULL",
            self.qualified
        );
        client.execute(&sql, &[&seq, &name]).await?;
        Ok(())
    }

    pub(crate) async fn record_constraint_build(
        &self,
        client: &impl GenericClient,
        seq: i64,
        name: &str,
        index_oid: u32,
    ) -> Result<(), SchemalaneError> {
        let sql = format!(
            "UPDATE {} SET \"resolved_name\" = $2, \"index_started\" = TRUE, \"index_oid\" = $3 WHERE \"seq\" = $1",
            self.qualified
        );
        client.execute(&sql, &[&seq, &name, &index_oid]).await?;
        Ok(())
    }

    pub(crate) async fn record_index_start(
        &self,
        client: &impl GenericClient,
        seq: i64,
    ) -> Result<(), SchemalaneError> {
        let sql = format!(
            "UPDATE {} SET \"index_started\" = TRUE WHERE \"seq\" = $1",
            self.qualified
        );
        client.execute(&sql, &[&seq]).await?;
        Ok(())
    }

    pub(crate) async fn record_index_oid(
        &self,
        client: &impl GenericClient,
        seq: i64,
        oid: u32,
    ) -> Result<(), SchemalaneError> {
        let sql = format!(
            "UPDATE {} SET \"index_oid\" = $2 WHERE \"seq\" = $1",
            self.qualified
        );
        client.execute(&sql, &[&seq, &oid]).await?;
        Ok(())
    }

    pub(crate) async fn reset_unstarted_index(
        &self,
        client: &impl GenericClient,
        seq: i64,
    ) -> Result<(), SchemalaneError> {
        let sql = format!(
            "UPDATE {} SET \"index_started\" = FALSE WHERE \"seq\" = $1 AND \"index_oid\" IS NULL",
            self.qualified
        );
        client.execute(&sql, &[&seq]).await?;
        Ok(())
    }

    pub(crate) async fn mark_applied(
        &self,
        client: &impl GenericClient,
        seq: i64,
        resolved_name: Option<&str>,
        execution_time_ms: i32,
        flushed: bool,
        expected_oid: Option<u32>,
    ) -> Result<DeferredEntry, SchemalaneError> {
        let lookup = format!(
            "SELECT CASE WHEN d.\"kind\" = 'FOREIGN_KEY' THEN (SELECT k.oid FROM pg_catalog.pg_constraint k WHERE k.conrelid = pg_catalog.to_regclass(pg_catalog.format('%I.%I', d.\"target_schema\", d.\"relation_name\")) AND k.conname = $2 AND k.contype = 'f' AND k.conparentid = 0) WHEN d.\"kind\" IN ('PRIMARY_KEY', 'UNIQUE_CONSTRAINT') THEN (SELECT k.oid FROM pg_catalog.pg_constraint k WHERE k.conrelid = pg_catalog.to_regclass(pg_catalog.format('%I.%I', d.\"target_schema\", d.\"relation_name\")) AND k.conname = $2 AND k.contype = CASE d.\"kind\" WHEN 'PRIMARY_KEY' THEN 'p' ELSE 'u' END AND k.conparentid = 0) ELSE (SELECT i.indexrelid FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = pg_catalog.to_regclass(pg_catalog.format('%I.%I', d.\"target_schema\", d.\"relation_name\")) AND c.relname = $2) END FROM {} d WHERE d.\"seq\" = $1",
            self.qualified
        );
        let oid: Option<u32> = client
            .query_one(&lookup, &[&seq, &resolved_name])
            .await?
            .get(0);
        let oid = oid.ok_or_else(|| {
            SchemalaneError::Validation(format!(
                "created object for deferred entry {seq} is missing"
            ))
        })?;
        if expected_oid.is_some_and(|expected| oid != expected) {
            return Err(SchemalaneError::Validation(format!(
                "created object for deferred entry {seq} was replaced"
            )));
        }
        let sql = format!(
            "UPDATE {} SET \"status\" = 'applied', \"applied_on\" = now(), \"resolved_name\" = $2, \"execution_time\" = $3, \"flushed\" = $4, \"created_oid\" = $5 WHERE \"seq\" = $1 RETURNING {}",
            self.qualified,
            Self::COLUMNS,
        );
        let row = client
            .query_one(
                &sql,
                &[&seq, &resolved_name, &execution_time_ms, &flushed, &oid],
            )
            .await?;
        entry_from_row(&row)
    }

    pub(super) async fn mark_comment_applied(
        &self,
        client: &impl GenericClient,
        seq: i64,
        parent: &DeferredEntry,
        elapsed: i32,
    ) -> Result<DeferredEntry, SchemalaneError> {
        let sql = format!(
            "UPDATE {} SET \"status\" = 'applied', \"applied_on\" = now(), \"resolved_name\" = $2, \"execution_time\" = $3, \"flushed\" = $4, \"created_oid\" = $5 WHERE \"seq\" = $1 AND \"status\" = 'pending' RETURNING {}",
            self.qualified,
            Self::COLUMNS,
        );
        let row = client
            .query_one(
                &sql,
                &[
                    &seq,
                    &parent.resolved_name,
                    &elapsed,
                    &parent.flushed,
                    &parent.created_oid,
                ],
            )
            .await?;
        entry_from_row(&row)
    }

    pub(super) async fn mark_comment_superseded(
        &self,
        client: &impl GenericClient,
        kind: DeferredKind,
        oid: u32,
    ) -> Result<(), SchemalaneError> {
        let clauses = "WHERE \"status\" = 'applied' AND \"kind\" = $1 AND \"created_oid\" = $2";
        let lookup = format!("SELECT EXISTS (SELECT 1 FROM {} {clauses})", self.qualified);
        let kind = kind.as_str();
        let found: bool = client.query_one(&lookup, &[&kind, &oid]).await?.get(0);
        if found {
            let sql = format!(
                "UPDATE {} SET \"status\" = 'superseded' {clauses}",
                self.qualified
            );
            client.execute(&sql, &[&kind, &oid]).await?;
        }
        Ok(())
    }
}

/// Where a deferred statement came from.
pub(crate) struct Origin<'a> {
    pub(crate) version: &'a str,
    pub(crate) script: &'a str,
    pub(crate) statement_ordinal: i32,
    pub(crate) item_ordinal: i32,
    pub(crate) installed_by: &'a str,
    pub(crate) search_path: &'a str,
    pub(crate) semantic_settings: &'a [String],
    pub(crate) target_schema: &'a str,
    pub(crate) checksum: Option<i32>,
}

fn entry_from_row(row: &Row) -> Result<DeferredEntry, SchemalaneError> {
    let kind: String = row.get("kind");
    let status: String = row.get("status");
    let kind = DeferredKind::parse(&kind)?;
    let status = DeferredStatus::parse(&status)?;
    if status == DeferredStatus::Superseded && !kind.is_comment() {
        return Err(SchemalaneError::Validation(
            "only deferred comments may be superseded".into(),
        ));
    }
    Ok(DeferredEntry {
        seq: row.get("seq"),
        version: row.get("version"),
        script: row.get("script"),
        statement_ordinal: row.get("statement_ordinal"),
        item_ordinal: row.get("item_ordinal"),
        kind,
        relation_schema: row.get("relation_schema"),
        relation_name: row.get("relation_name"),
        referenced_relation: row.get("referenced_relation"),
        object_name: row.get("object_name"),
        resolved_name: row.get("resolved_name"),
        sql: row.get("sql"),
        status,
        applied_on: row.get("applied_on"),
        execution_time_ms: row.get("execution_time"),
        flushed: row.get("flushed"),
        idents: row.get("idents"),
        semantic_settings: row.get("semantic_settings"),
        staged_oid: row.get("staged_oid"),
        created_oid: row.get("created_oid"),
        migration_checksum: row.get("migration_checksum"),
        index_started: row.get("index_started"),
        index_oid: row.get("index_oid"),
        search_path: row.get("search_path"),
        target_schema: row.get("target_schema"),
    })
}
