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
    allow_superuser_owner: bool,
    deferred: bool,
}

impl HistoryRepository {
    const SELECT_COLUMNS: &'static str = "\"installed_rank\", \"version\", \"description\", \"type\", \"script\", \"checksum\", \"installed_by\", \"installed_on\"::text AS \"installed_on\", \"execution_time\", \"success\"";
    // installed_on is intentionally omitted: PostgreSQL supplies its now() default.
    const INSERT_COLUMNS: &'static str = "\"installed_rank\", \"version\", \"description\", \"type\", \"script\", \"checksum\", \"installed_by\", \"execution_time\", \"success\"";

    pub(crate) fn new(schema: &str, history_table: &str, allow_superuser_owner: bool) -> Self {
        Self {
            schema: schema.to_owned(),
            qualified: qualified_table(schema, history_table),
            history_table: history_table.to_owned(),
            allow_superuser_owner,
            deferred: false,
        }
    }

    pub(crate) fn for_deferred(mut self, deferred: bool) -> Self {
        self.deferred = deferred;
        self
    }

    async fn validate_if_present(
        &self,
        transaction: &Transaction<'_>,
        lock_mode: Option<&str>,
    ) -> Result<bool, SchemalaneError> {
        // Migration SQL may have put a writable schema ahead of pg_catalog.
        transaction
            .batch_execute("SET LOCAL search_path TO pg_catalog, pg_temp")
            .await?;
        let row = transaction
            .query_opt(
                "WITH RECURSIVE actor AS (
                     SELECT oid, rolsuper FROM pg_catalog.pg_roles WHERE rolname = session_user
                 ), superuser_memberships(oid) AS (
                     -- pg_has_role would give a superuser implicit USAGE on any role.
                     SELECT oid FROM actor WHERE rolsuper
                     UNION
                     SELECT r.oid FROM actor
                     JOIN pg_catalog.pg_database d ON d.datdba = actor.oid
                     JOIN pg_catalog.pg_roles r ON r.rolname = 'pg_database_owner'
                     WHERE actor.rolsuper AND d.datname = pg_catalog.current_database()
                     UNION
                     SELECT m.roleid FROM superuser_memberships inherited
                     JOIN pg_catalog.pg_auth_members m ON m.member = inherited.oid
                     JOIN pg_catalog.pg_roles member_role ON member_role.oid = m.member
                     WHERE COALESCE((pg_catalog.to_jsonb(m)->>'inherit_option')::boolean,
                                    member_role.rolinherit)
                 ), trusted_roles AS (
                     SELECT r.oid FROM pg_catalog.pg_roles r CROSS JOIN actor
                     WHERE r.oid = actor.oid OR (NOT r.rolsuper AND CASE WHEN actor.rolsuper THEN EXISTS (
                        SELECT 1 FROM superuser_memberships m WHERE m.oid = r.oid
                     ) ELSE pg_catalog.pg_has_role(actor.oid, r.oid, 'USAGE') END)
                 )
                 SELECT c.relkind = 'r' AND NOT EXISTS (
                            SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid
                        ) AS ordinary,
                        owner.rolname::text AS owner,
                        owner.rolsuper AS superuser_owner,
                        EXISTS (SELECT 1 FROM trusted_roles r WHERE r.oid = owner.oid) AS trusted_owner,
                        ns_owner.rolname::text AS schema_owner,
                        ns_owner.rolsuper OR EXISTS (
                            SELECT 1 FROM trusted_roles r WHERE r.oid = ns_owner.oid
                        ) AS trusted_schema,
                        $3::text IS NULL OR EXISTS (
                            SELECT 1 FROM pg_catalog.pg_locks l
                            WHERE l.pid = pg_catalog.pg_backend_pid() AND l.relation = c.oid
                              AND l.mode = $3 AND l.granted
                        ) AS locked,
                        c.relrowsecurity OR c.relforcerowsecurity AS row_security,
                        (SELECT t.tgname::text FROM pg_catalog.pg_trigger t
                         WHERE t.tgrelid = c.oid AND NOT t.tgisinternal
                         ORDER BY t.tgname LIMIT 1) AS trigger,
                        (SELECT r.rulename::text FROM pg_catalog.pg_rewrite r
                         WHERE r.ev_class = c.oid AND NOT EXISTS (
                            SELECT 1 FROM pg_catalog.pg_depend d
                            WHERE d.classid = 'pg_catalog.pg_rewrite'::pg_catalog.regclass
                              AND d.objid = r.oid
                              AND d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass
                              AND d.refobjid = c.oid AND d.deptype = 'i'
                         ) ORDER BY r.rulename LIMIT 1) AS rule,
                        CASE WHEN $2 THEN EXISTS (
                            SELECT 1 FROM pg_catalog.aclexplode(c.relacl) a
                            WHERE a.grantee <> c.relowner AND a.grantee <> actor.oid
                            UNION ALL
                            SELECT 1 FROM pg_catalog.pg_attribute a
                            CROSS JOIN LATERAL pg_catalog.aclexplode(a.attacl) x
                            WHERE a.attrelid = c.oid
                              AND x.grantee <> c.relowner AND x.grantee <> actor.oid
                        ) ELSE false END AS extra_grants
                 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_roles owner ON owner.oid = c.relowner
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                 JOIN pg_catalog.pg_roles ns_role ON ns_role.oid = n.nspowner
                 JOIN pg_catalog.pg_roles ns_owner ON ns_owner.oid = CASE
                     WHEN ns_role.rolname = 'pg_database_owner' THEN (
                         SELECT d.datdba FROM pg_catalog.pg_database d
                         WHERE d.datname = pg_catalog.current_database()
                     ) ELSE ns_role.oid END
                 CROSS JOIN actor
                 WHERE c.oid = pg_catalog.to_regclass($1::text)",
                &[&self.qualified, &self.deferred, &lock_mode],
            )
            .await?;
        let Some(row) = row else { return Ok(false) };
        let reason = if !row.get::<_, bool>("locked") {
            "the relation changed while acquiring its lock. Restore the history table and retry"
                .to_owned()
        } else if !row.get::<_, bool>("ordinary") {
            "use a regular table without inheritance children".to_owned()
        } else if !(row.get::<_, bool>("trusted_owner")
            || self.allow_superuser_owner && row.get::<_, bool>("superuser_owner"))
        {
            let owner: &str = row.get("owner");
            let opt_in = if row.get::<_, bool>("superuser_owner") {
                ", or explicitly allow this superuser owner with --allow-superuser-history-owner"
            } else {
                ""
            };
            format!(
                "owner {} is not trusted. Transfer ownership to the session user or a role it inherits{opt_in}",
                quote_ident(owner)
            )
        } else if !row.get::<_, bool>("trusted_schema") {
            // LOCK TABLE pins a relation, but its containing schema can be renamed.
            let owner: &str = row.get("schema_owner");
            format!(
                "schema owner {} can change the history table's qualified name. Transfer schema ownership to a trusted role",
                quote_ident(owner)
            )
        } else if let Some(trigger) = row.get::<_, Option<&str>>("trigger") {
            format!("drop user trigger {}", quote_ident(trigger))
        } else if let Some(rule) = row.get::<_, Option<&str>>("rule") {
            format!("drop user rule {}", quote_ident(rule))
        } else if row.get::<_, bool>("row_security") {
            "disable row-level security and remove FORCE ROW LEVEL SECURITY".to_owned()
        } else if row.get::<_, bool>("extra_grants") {
            "revoke table and column grants to roles other than the owner and session user before using deferred mode".to_owned()
        } else {
            return Ok(true);
        };
        Err(SchemalaneError::Validation(format!(
            "{} is not a trusted migration history relation: {reason}",
            self.qualified
        )))
    }

    pub(crate) async fn lock(&self, transaction: &Transaction<'_>) -> Result<(), SchemalaneError> {
        // CREATE TRIGGER takes SHARE ROW EXCLUSIVE, which permits concurrent
        // INSERTs but conflicts with this lock. ONLY avoids locking children.
        let sql = format!(
            "LOCK TABLE ONLY {} IN SHARE UPDATE EXCLUSIVE MODE",
            self.qualified
        );
        if let Err(error) = transaction.batch_execute(&sql).await {
            if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) {
                return Err(SchemalaneError::InsufficientPrivilege {
                    privilege: "history write lock",
                    object: self.qualified.clone(),
                    message: "grant MAINTAIN on the history table (or UPDATE, DELETE, or TRUNCATE on PostgreSQL before 17)".to_owned(),
                    source: error,
                });
            }
            return Err(error.into());
        }
        Ok(())
    }

    async fn lock_and_validate(
        &self,
        transaction: &Transaction<'_>,
    ) -> Result<(), SchemalaneError> {
        self.lock(transaction).await?;
        self.require_valid_locked_relation(transaction, "ShareUpdateExclusiveLock")
            .await
    }

    async fn require_valid_locked_relation(
        &self,
        transaction: &Transaction<'_>,
        lock_mode: &str,
    ) -> Result<(), SchemalaneError> {
        if !self
            .validate_if_present(transaction, Some(lock_mode))
            .await?
        {
            return Err(SchemalaneError::Validation(format!(
                "{} disappeared while acquiring its lock. Restore the history table and retry",
                self.qualified
            )));
        }
        Ok(())
    }

    pub(crate) async fn ensure_table(&self, client: &mut Client) -> Result<(), SchemalaneError> {
        self.require_schema_usage(client).await?;
        let mut transaction = history_transaction(client).await?;
        if !self.validate_if_present(&transaction, None).await? {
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
\"installed_on\" TIMESTAMP NOT NULL DEFAULT pg_catalog.now(),\
\"execution_time\" INTEGER NOT NULL,\
\"success\" BOOLEAN NOT NULL,\
CONSTRAINT {pk} PRIMARY KEY (\"installed_rank\")\
)",
                table = self.qualified,
                pk = quote_ident(&crate::ident::bounded_name(&self.history_table, "_pk")),
            );
            create_in_transaction(
                &mut transaction,
                &ddl,
                &format!("history table {}", self.qualified),
                CatalogObject::Table {
                    schema: &self.schema,
                    name: &self.history_table,
                },
            )
            .await?;
        }
        // 0.4.0 stores bounded_name(the configured name). A truncated name was
        // also stored as bounded_name(the bytes PostgreSQL keeps). Create only
        // the 0.4.0 name, and only when this table has no success index yet.
        let index_present = self.success_index_present(&transaction).await?;
        transaction.commit().await?;
        if index_present {
            return Ok(());
        }
        // Lock the stored relation across the index recheck and creation. This
        // also serializes spellings that use different migration advisory locks.
        let mut transaction = history_transaction(client).await?;
        self.lock_and_validate(&transaction).await?;
        if !self.success_index_present(&transaction).await? {
            let index = crate::ident::bounded_name(&self.history_table, "_s_idx");
            let qualified_index = qualified_table(&self.schema, &index);
            let ddl = format!(
                "CREATE INDEX {} ON {} (\"success\")",
                quote_ident(&index),
                self.qualified
            );
            create_in_transaction(
                &mut transaction,
                &ddl,
                &format!("index {qualified_index}"),
                CatalogObject::Index {
                    schema: &self.schema,
                    name: &index,
                    table: &self.history_table,
                },
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    async fn success_index_present(
        &self,
        client: &impl GenericClient,
    ) -> Result<bool, SchemalaneError> {
        let index = crate::ident::bounded_name(&self.history_table, "_s_idx");
        let stored_index =
            crate::ident::bounded_name(crate::ident::postgres_name(&self.history_table), "_s_idx");
        if intended_present(
            client,
            CatalogObject::Index {
                schema: &self.schema,
                name: &index,
                table: &self.history_table,
            },
        )
        .await?
        {
            return Ok(true);
        }
        if stored_index != index
            && intended_present(
                client,
                CatalogObject::Index {
                    schema: &self.schema,
                    name: &stored_index,
                    table: &self.history_table,
                },
            )
            .await?
        {
            return Ok(true);
        }
        success_column_indexed(client, &self.schema, &self.history_table).await
    }

    /// `to_regclass` hides every relation when the role cannot see the schema.
    /// Report that before `CREATE`, which would otherwise blame a different privilege.
    async fn require_schema_usage(&self, client: &Client) -> Result<(), SchemalaneError> {
        let allowed: bool = client
            .query_one(
                "SELECT pg_catalog.has_schema_privilege(current_user, $1::pg_catalog.text::pg_catalog.name, 'USAGE')",
                &[&self.schema],
            )
            .await?
            .get(0);
        if allowed {
            return Ok(());
        }
        let probe = format!("SELECT 1 FROM {} LIMIT 0", self.qualified);
        match client.batch_execute(&probe).await {
            Err(error) if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) => {
                let detail = error
                    .as_db_error()
                    .map_or_else(|| error.to_string(), |db| db.message().to_owned());
                Err(SchemalaneError::InsufficientPrivilege {
                    privilege: "USAGE",
                    object: format!("schema {}", quote_ident(&self.schema)),
                    message: format!(
                        "schema {} exists but the role lacks USAGE: {detail}",
                        self.schema
                    ),
                    source: error,
                })
            }
            Err(error) => Err(error.into()),
            Ok(()) => Err(SchemalaneError::Internal(format!(
                "schema {} denies USAGE but a catalog probe succeeded",
                self.schema
            ))),
        }
    }

    pub(crate) async fn exists(&self, client: &Client) -> Result<bool, SchemalaneError> {
        relation_exists(client, &self.qualified).await
    }

    pub(crate) async fn load_checked(
        &self,
        client: &mut Client,
    ) -> Result<Vec<HistoryRow>, SchemalaneError> {
        let transaction = history_transaction(client).await?;
        let rows = if self.validate_if_present(&transaction, None).await? {
            transaction
                .batch_execute(&format!(
                    "LOCK TABLE ONLY {} IN ACCESS SHARE MODE",
                    self.qualified
                ))
                .await?;
            self.require_valid_locked_relation(&transaction, "AccessShareLock")
                .await?;
            self.load_rows(&transaction).await?
        } else {
            Vec::new()
        };
        transaction.commit().await?;
        Ok(rows)
    }

    pub(crate) async fn load(&self, client: &Client) -> Result<Vec<HistoryRow>, SchemalaneError> {
        self.load_rows(client).await
    }

    async fn load_rows(
        &self,
        client: &impl GenericClient,
    ) -> Result<Vec<HistoryRow>, SchemalaneError> {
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
        client: &mut Client,
        history: &HistoryWrite<'_>,
        execution_time: i32,
        success: bool,
    ) -> Result<(), SchemalaneError> {
        // A raw migration callback can leave a transaction open. PostgreSQL
        // ignores a nested BEGIN, which could keep its old catalog snapshot.
        if crate::sql_analysis::transaction_is_open(&*client).await {
            return Err(SchemalaneError::Validation(format!(
                "cannot write {} after {} left a transaction open. Finish the transaction in the migration before returning",
                self.qualified, history.script
            )));
        }
        let transaction = history_transaction(client).await?;
        self.insert_transaction(&transaction, history, execution_time, success)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    pub(crate) async fn insert_transaction(
        &self,
        transaction: &Transaction<'_>,
        history: &HistoryWrite<'_>,
        execution_time: i32,
        success: bool,
    ) -> Result<(), SchemalaneError> {
        self.lock(transaction).await?;
        let migration_path: String = transaction
            .query_one("SELECT pg_catalog.current_setting('search_path')", &[])
            .await?
            .get(0);
        self.require_valid_locked_relation(transaction, "ShareUpdateExclusiveLock")
            .await?;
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
        transaction.execute(&sql, &params).await?;
        // Application constraint triggers may still run when the migration commits.
        transaction
            .execute(
                "SELECT pg_catalog.set_config('search_path', $1, true)",
                &[&migration_path],
            )
            .await?;
        Ok(())
    }

    /// Deletes every failed history row. Rank gaps are left in place, and no
    /// application object is touched. Callers hold the migration advisory lock.
    pub(crate) async fn delete_failed(
        &self,
        client: &mut Client,
    ) -> Result<Vec<(i32, String)>, SchemalaneError> {
        let transaction = history_transaction(client).await?;
        if !self.validate_if_present(&transaction, None).await? {
            transaction.commit().await?;
            return Ok(Vec::new());
        }
        self.lock_and_validate(&transaction).await?;
        let sql = format!(
            "DELETE FROM ONLY {} WHERE NOT \"success\" RETURNING \"installed_rank\", \"script\"",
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
use tokio_postgres::{Client, GenericClient, IsolationLevel, Transaction};

async fn history_transaction(
    client: &mut Client,
) -> Result<Transaction<'_>, tokio_postgres::Error> {
    client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await
}

/// Object `create_object` must find after a catalog name conflict.
///
/// A duplicate name is success only when this object is visible and has this
/// kind. An index also has to belong to `table`.
#[derive(Clone, Copy)]
pub(crate) enum CatalogObject<'a> {
    /// A row in `pg_namespace`.
    Schema(&'a str),
    /// An ordinary table (`relkind = 'r'`).
    Table {
        /// Schema that owns the table.
        schema: &'a str,
        /// Table name.
        name: &'a str,
    },
    /// An index (`relkind = 'i'`) on `table` in `schema`.
    Index {
        /// Schema that owns the index and the table.
        schema: &'a str,
        /// Index name.
        name: &'a str,
        /// Table the index must index.
        table: &'a str,
    },
}

/// Create `object` with `sql` when the caller has already found it missing.
///
/// PostgreSQL checks `CREATE` before `IF NOT EXISTS`, so startup must not send
/// the statement when the object is present. A concurrent session can commit
/// in the gap after that catalog read. A duplicate-object error or a catalog
/// `unique_violation` is success only when `intended` then exists with the
/// right kind. A primary-key or index name owned by another relation is
/// returned unchanged.
///
/// An index requires ownership of its table and `CREATE` on its schema.
/// A table requires `CREATE` on its schema. When that privilege is present, a
/// denial is `CREATE` on another tablespace only if that privilege is missing.
/// Anything else keeps PostgreSQL's own error. A schema requires `CREATE` on the database.
pub(crate) async fn create_object(
    client: &impl GenericClient,
    sql: &str,
    object: &str,
    intended: CatalogObject<'_>,
) -> Result<(), SchemalaneError> {
    if let Err(error) = client.batch_execute(sql).await {
        return handle_create_error(client, error, object, intended).await;
    }
    Ok(())
}

async fn create_in_transaction(
    transaction: &mut Transaction<'_>,
    sql: &str,
    object: &str,
    intended: CatalogObject<'_>,
) -> Result<(), SchemalaneError> {
    // A failed CREATE aborts its transaction. Roll back only the attempt so
    // the catalog recheck and privilege diagnostics can still run.
    let attempt = transaction.transaction().await?;
    match attempt.batch_execute(sql).await {
        Ok(()) => Ok(attempt.commit().await?),
        Err(error) => {
            attempt.rollback().await?;
            handle_create_error(transaction, error, object, intended).await
        }
    }
}

async fn handle_create_error(
    client: &impl GenericClient,
    error: tokio_postgres::Error,
    object: &str,
    intended: CatalogObject<'_>,
) -> Result<(), SchemalaneError> {
    if already_present(&error) {
        if intended_present(client, intended).await? {
            return Ok(());
        }
        return Err(error.into());
    }
    if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) {
        let postgres_message = error
            .as_db_error()
            .map_or_else(|| error.to_string(), |db| db.message().to_owned());
        let (privilege, message) = match intended {
            CatalogObject::Schema(_) => ("CREATE", postgres_message),
            CatalogObject::Table { schema, .. } => {
                let Some(denial) = table_privilege_denial(client, schema, &postgres_message).await
                else {
                    return Err(error.into());
                };
                denial
            }
            CatalogObject::Index { schema, table, .. } => {
                let Some(denial) =
                    index_privilege_denial(client, schema, table, &postgres_message).await
                else {
                    return Err(error.into());
                };
                denial
            }
        };
        return Err(SchemalaneError::InsufficientPrivilege {
            privilege,
            object: object.to_owned(),
            message,
            source: error,
        });
    }
    Err(error.into())
}

async fn table_privilege_denial(
    client: &impl GenericClient,
    schema: &str,
    postgres_message: &str,
) -> Option<(&'static str, String)> {
    let schema_create: bool = client
        .query_one(
            "SELECT pg_catalog.has_schema_privilege(current_user, $1::text::name, 'CREATE')",
            &[&schema],
        )
        .await
        .ok()?
        .get(0);
    if !schema_create {
        return Some((
            "CREATE",
            format!("CREATE on the schema {schema} is required: {postgres_message}"),
        ));
    }
    // PostgreSQL skips the tablespace check when the target is the database
    // default. An empty or unknown default_tablespace means that tablespace.
    let row = client
        .query_opt(
            "SELECT ts.spcname,
                    ts.oid <> d.dattablespace AS other_tablespace,
                    pg_catalog.has_tablespace_privilege(current_user, ts.oid, 'CREATE')
             FROM pg_catalog.pg_database d
             JOIN pg_catalog.pg_tablespace ts ON ts.spcname = CASE
                 WHEN EXISTS (
                     SELECT 1 FROM pg_catalog.pg_tablespace
                     WHERE spcname = pg_catalog.current_setting('default_tablespace')
                 )
                 THEN pg_catalog.current_setting('default_tablespace')
                 ELSE (
                     SELECT t.spcname FROM pg_catalog.pg_tablespace t
                     WHERE t.oid = d.dattablespace
                 )
             END
             WHERE d.datname = pg_catalog.current_database()",
            &[],
        )
        .await
        .ok()??;
    let tablespace: String = row.get(0);
    let other_tablespace: bool = row.get(1);
    let can_create: bool = row.get(2);
    if other_tablespace && !can_create {
        return Some((
            "CREATE",
            format!("CREATE on the tablespace {tablespace} is required: {postgres_message}"),
        ));
    }
    None
}

async fn index_privilege_denial(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
    postgres_message: &str,
) -> Option<(&'static str, String)> {
    // PostgreSQL checks ownership before schema CREATE. Inspect effective
    // privileges so the classification also works with localized errors.
    let qualified = qualified_table(schema, table);
    let row = client
        .query_opt(
            "SELECT pg_catalog.pg_has_role(c.relowner, 'USAGE'),
                    pg_catalog.has_schema_privilege(c.relnamespace, 'CREATE')
             FROM pg_catalog.pg_class c
             WHERE c.oid = pg_catalog.to_regclass($1::text)",
            &[&qualified],
        )
        .await
        .ok()??;
    match (row.get::<_, bool>(0), row.get::<_, bool>(1)) {
        (false, _) => Some((
            "table ownership",
            format!("table ownership is required to create the index: {postgres_message}"),
        )),
        (true, false) => Some((
            "CREATE",
            format!("CREATE on the schema {schema} is required: {postgres_message}"),
        )),
        (true, true) => None,
    }
}

// Bind identifiers as text, then let PostgreSQL cast them to name with the
// same multibyte-safe truncation as quoted identifiers in DDL.
pub(crate) async fn intended_present(
    client: &impl GenericClient,
    intended: CatalogObject<'_>,
) -> Result<bool, SchemalaneError> {
    let row = match intended {
        CatalogObject::Schema(name) => {
            client
                .query_one(
                    "SELECT EXISTS (
                        SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1::text::name
                    ) AS present",
                    &[&name],
                )
                .await?
        }
        CatalogObject::Table { schema, name } => {
            client
                .query_one(
                    "SELECT EXISTS (
                        SELECT 1
                        FROM pg_catalog.pg_class c
                        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname = $1::text::name AND c.relname = $2::text::name
                          AND c.relkind = 'r'
                    ) AS present",
                    &[&schema, &name],
                )
                .await?
        }
        CatalogObject::Index {
            schema,
            name,
            table,
        } => {
            client
                .query_one(
                    "SELECT EXISTS (
                        SELECT 1
                        FROM pg_catalog.pg_class c
                        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                        JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid
                        JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
                        JOIN pg_catalog.pg_namespace tn ON tn.oid = t.relnamespace
                        WHERE n.nspname = $1::text::name AND c.relname = $2::text::name
                          AND c.relkind = 'i'
                          AND tn.nspname = $1::text::name AND t.relname = $3::text::name
                    ) AS present",
                    &[&schema, &name, &table],
                )
                .await?
        }
    };
    Ok(row.get("present"))
}

async fn success_column_indexed(
    client: &impl GenericClient,
    schema: &str,
    table: &str,
) -> Result<bool, SchemalaneError> {
    let present: bool = client
        .query_one(
            "SELECT EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class t
                JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                JOIN pg_catalog.pg_index i ON i.indrelid = t.oid
                WHERE n.nspname = $1::text::name
                  AND t.relname = $2::text::name
                  AND pg_catalog.pg_get_indexdef(i.indexrelid, 1, true) = 'success'
            )",
            &[&schema, &table],
        )
        .await?
        .get(0);
    Ok(present)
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
