/// Whether a history lock request honours `history_lock_timeout`.
///
/// A write that runs before the migration commits can give up: its transaction
/// rolls back and nothing is lost. A write that runs after the migration
/// committed must not, or the database changes while history does not say so.
/// `Unbounded` disables server-side timeouts for the lock wait after transaction
/// setup succeeds. Only a standalone history write may request it because the
/// local settings last until the transaction ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LockWait {
    Bounded,
    Unbounded,
    /// The script committed a prefix. Disable only `lock_timeout` around LOCK.
    AfterCommittedPrefix,
}

/// How long one slice of a watched history lock wait lasts on the server. The token is
/// checked between slices, so this is the longest a cancel waits for a blocked lock.
const LOCK_SLICE: Duration = Duration::from_millis(200);

/// What can end a history lock wait before the lock is granted: a fired token, or a
/// deadline. A watched wait runs as short `lock_timeout` slices, so no query is ever
/// interrupted from outside and a rolled-back slice leaves nothing behind.
#[derive(Debug, Clone, Default)]
pub(crate) struct LockWatch {
    pub(crate) cancel: Option<CancelToken>,
    pub(crate) timeout: Option<Duration>,
}

impl LockWatch {
    fn is_active(&self) -> bool {
        self.cancel.is_some() || self.timeout.is_some()
    }
}

/// The bound that expired, which decides the error a watched wait returns.
enum Expiry {
    History(String),
    Configured(Duration),
    Server,
}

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
    allow_delegated_owner: bool,
    history_lock_timeout: Option<String>,
    watch: LockWatch,
    deferred: bool,
    /// Who owned the history table at the last probe. A write that runs inside a migration
    /// transaction cannot probe before its lock: under REPEATABLE READ the probe would fix
    /// the snapshot before the lock wait. It follows the probe taken at the start of the run,
    /// and the revalidation under the lock catches an owner that changed since.
    owner_seen: AtomicU8,
}

impl RelationProbe {
    fn is_owner(&self) -> bool {
        matches!(self.role, HistoryOwnerRole::Effective)
    }
}

const EXTRA_GRANTS_REASON: &str = "revoke table and column privileges other than SELECT, including every grant option, from roles other than the owner and effective role";
const OWNER_UNSEEN: u8 = 0;
const OWNER_IS_RUNNER: u8 = 1;
const OWNER_IS_OTHER: u8 = 2;

/// What a locked history check asks of the success index.
#[derive(Clone, Copy)]
enum IndexCheck {
    /// The owner may lack the index, which `up` then creates. Anyone else needs it.
    OwnerMayRepair,
    /// Required by a read, `repair` or `fresh` before it changes anything. A miss is
    /// committed state, which `up` by the owner repairs.
    Committed,
    /// Required after creating the table or the index, or to record a migration. The run
    /// itself may have removed the index, so the error gives no advice.
    DuringRun,
}

struct RelationProbe {
    role: HistoryOwnerRole,
    ordinary: bool,
    extra_grants: bool,
    other_writer: Option<String>,
    owner: String,
}

fn other_writer_reason(role: &str) -> String {
    format!(
        "login role {} can use the owner or a role with table privileges other than SELECT through membership. Revoke that membership",
        quote_ident(role)
    )
}

const OTHER_WRITER: &str = "(SELECT login.rolname::pg_catalog.text
    FROM pg_catalog.pg_roles login
    WHERE login.rolcanlogin AND NOT login.rolsuper
      AND login.oid OPERATOR(pg_catalog.<>) c.relowner
      AND NOT CASE
          WHEN pg_catalog.current_setting('server_version_num')::pg_catalog.int4 OPERATOR(pg_catalog.>=) 160000
              THEN pg_catalog.pg_has_role(login.oid, actor.oid, 'USAGE')
                  OR pg_catalog.pg_has_role(login.oid, actor.oid, 'SET')
          ELSE pg_catalog.pg_has_role(login.oid, actor.oid, 'MEMBER')
      END
      AND NOT EXISTS (
          SELECT 1 FROM pg_catalog.pg_roles superuser
          WHERE superuser.rolsuper AND CASE
              WHEN pg_catalog.current_setting('server_version_num')::pg_catalog.int4 OPERATOR(pg_catalog.>=) 160000
                  THEN pg_catalog.pg_has_role(login.oid, superuser.oid, 'SET')
              ELSE pg_catalog.pg_has_role(login.oid, superuser.oid, 'MEMBER')
          END
      )
      AND EXISTS (
          SELECT 1 FROM pg_catalog.pg_roles writer
          WHERE (
              writer.oid OPERATOR(pg_catalog.=) c.relowner
              OR (NOT writer.rolsuper AND (
                  pg_catalog.has_table_privilege(writer.oid, c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, SELECT WITH GRANT OPTION')
                  OR pg_catalog.has_any_column_privilege(writer.oid, c.oid, 'INSERT, UPDATE, REFERENCES, SELECT WITH GRANT OPTION')
                  OR CASE
                      WHEN pg_catalog.current_setting('server_version_num')::pg_catalog.int4 OPERATOR(pg_catalog.>=) 170000
                          THEN pg_catalog.has_table_privilege(writer.oid, c.oid, 'MAINTAIN')
                      ELSE false
                  END
              ))
          )
          AND CASE
              WHEN pg_catalog.current_setting('server_version_num')::pg_catalog.int4 OPERATOR(pg_catalog.>=) 160000
                  THEN pg_catalog.pg_has_role(login.oid, writer.oid, 'USAGE')
                      OR pg_catalog.pg_has_role(login.oid, writer.oid, 'SET')
              ELSE pg_catalog.pg_has_role(login.oid, writer.oid, 'MEMBER')
          END
      )
    ORDER BY login.rolname
    LIMIT 1)";

/// Whether delegation may trust an `owner` other than `actor`: a superuser, which already
/// controls the database, or a role `actor` can `SET ROLE` to. A superuser-owned table lets
/// the runner hold append-only grants and no membership in the owner.
const DELEGABLE_OWNER: &str = "owner.rolsuper OR CASE
    WHEN pg_catalog.current_setting('server_version_num')::pg_catalog.int4 OPERATOR(pg_catalog.>=) 160000
        THEN pg_catalog.pg_has_role(actor.oid, owner.oid, 'SET')
    ELSE pg_catalog.pg_has_role(actor.oid, owner.oid, 'MEMBER')
END";

#[derive(Clone, Copy)]
enum HistoryOwnerRole {
    Effective,
    Delegable,
    Untrusted,
}

impl HistoryOwnerRole {
    fn from_catalog(is_owner: bool, delegable_owner: bool) -> Self {
        if is_owner {
            Self::Effective
        } else if delegable_owner {
            Self::Delegable
        } else {
            Self::Untrusted
        }
    }
}

fn history_owner_rejection(
    role: HistoryOwnerRole,
    deferred: bool,
    allow_delegated_owner: bool,
    owner: &str,
) -> Option<String> {
    if matches!(role, HistoryOwnerRole::Untrusted) {
        return Some(format!(
            "owner {} is not the effective role and cannot be assumed with SET ROLE. Transfer ownership or grant SET membership",
            quote_ident(owner)
        ));
    }
    if deferred && !matches!(role, HistoryOwnerRole::Effective) {
        return Some(format!(
            "owner {} differs from the effective role. Deferred operations require the effective role to own the history table",
            quote_ident(owner)
        ));
    }
    if matches!(role, HistoryOwnerRole::Delegable) && !allow_delegated_owner {
        return Some(
            "delegated history ownership requires --allow-delegated-history-owner".to_owned(),
        );
    }
    None
}

impl HistoryRepository {
    const PIN_SEARCH_PATH: &'static str = "SET LOCAL search_path TO pg_catalog, pg_temp";
    const OWNER_WRITE_LOCK: (&'static str, &'static str) =
        ("SHARE UPDATE EXCLUSIVE", "ShareUpdateExclusiveLock");
    const SELECT_COLUMNS: &'static str = "\"installed_rank\", \"version\", \"description\", \"type\", \"script\", \"checksum\", \"installed_by\", \"installed_on\"::text AS \"installed_on\", \"execution_time\", \"success\"";
    // installed_on is intentionally omitted: PostgreSQL supplies its now() default.
    const INSERT_COLUMNS: &'static str = "\"installed_rank\", \"version\", \"description\", \"type\", \"script\", \"checksum\", \"installed_by\", \"execution_time\", \"success\"";

    pub(crate) fn new(schema: &str, history_table: &str, allow_delegated_owner: bool) -> Self {
        Self {
            schema: schema.to_owned(),
            qualified: qualified_table(schema, history_table),
            history_table: history_table.to_owned(),
            allow_delegated_owner,
            history_lock_timeout: None,
            watch: LockWatch::default(),
            deferred: false,
            owner_seen: AtomicU8::new(OWNER_UNSEEN),
        }
    }

    pub(crate) fn with_history_lock_timeout(mut self, value: Option<String>) -> Self {
        self.history_lock_timeout = value.filter(|timeout| !timeout.is_empty());
        self
    }

    pub(crate) fn with_lock_watch(mut self, watch: LockWatch) -> Self {
        self.watch = watch;
        self
    }

    pub(crate) fn for_deferred(mut self, deferred: bool) -> Self {
        self.deferred = deferred;
        self
    }

    /// Schema trust for `up` and `fresh` before they change `search_path` or drop
    /// the schema. The same predicate runs again under the history table lock.
    pub(crate) async fn validate_schema(
        &self,
        client: &impl GenericClient,
    ) -> Result<(), SchemalaneError> {
        self.validate_schema_binding(client, false).await?;
        Ok(())
    }

    async fn validate_schema_binding(
        &self,
        client: &impl GenericClient,
        fresh_without_history: bool,
    ) -> Result<Option<u32>, SchemalaneError> {
        let sql = schema_trust_sql(
            "n.nspname OPERATOR(pg_catalog.=) $1::pg_catalog.text::pg_catalog.name",
            "$3 OR EXISTS (
                SELECT 1 FROM pg_catalog.pg_class h
                WHERE h.relnamespace OPERATOR(pg_catalog.=) n.oid
                  AND h.relname OPERATOR(pg_catalog.=) $2::pg_catalog.text::pg_catalog.name
                  AND h.relowner OPERATOR(pg_catalog.<>) actor.oid
            )",
        );
        let require_private_schema = self.deferred || fresh_without_history;
        let row = client
            .query_opt(
                &sql,
                &[&self.schema, &self.history_table, &require_private_schema],
            )
            .await?;
        row.map(|row| {
            self.reject_untrusted_schema(&row, fresh_without_history)?;
            Ok(row.get("namespace"))
        })
        .transpose()
    }

    pub(crate) async fn drop_schema_for_fresh(
        &self,
        client: &mut Client,
    ) -> Result<(), SchemalaneError> {
        let transaction = self.transaction(client, None, LockWait::Bounded).await?;
        // A missing schema only needs creation. A DROP by name could otherwise
        // target a schema created by another session after this check.
        if let Some(namespace) = self.validate_schema_binding(&transaction, false).await? {
            let probe = self.probe(&transaction).await?;
            if let Some(probe) = &probe {
                if let Some(rejection) = self.probe_rejection(probe) {
                    return Err(rejection);
                }
                self.lock_and_validate(&transaction).await?;
            }
            self.pin_schema(&transaction, namespace).await?;
            // Without a relation lock, another schema creator could fill the
            // history name between this check and DROP.
            self.validate_schema_binding(&transaction, probe.is_none())
                .await?;
            let sql = format!("DROP SCHEMA {} CASCADE", quote_ident(&self.schema));
            transaction.batch_execute(&sql).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    async fn probe(
        &self,
        client: &impl GenericClient,
    ) -> Result<Option<RelationProbe>, SchemalaneError> {
        let sql = format!(
            "SELECT c.relkind OPERATOR(pg_catalog.=) 'r' AND NOT c.relispartition AND NOT EXISTS (
                            SELECT 1 FROM pg_catalog.pg_inherits i
                            WHERE i.inhparent OPERATOR(pg_catalog.=) c.oid OR i.inhrelid OPERATOR(pg_catalog.=) c.oid
                        ) AS ordinary,
                        owner.rolname::pg_catalog.text AS owner,
                        owner.oid OPERATOR(pg_catalog.=) actor.oid AS is_owner,
                        {DELEGABLE_OWNER} AS delegable_owner,
                        EXISTS (
                            SELECT 1 FROM pg_catalog.aclexplode(c.relacl) a
                            WHERE a.grantee OPERATOR(pg_catalog.<>) c.relowner
                              AND a.grantee OPERATOR(pg_catalog.<>) actor.oid
                              AND (a.privilege_type OPERATOR(pg_catalog.<>) 'SELECT' OR a.is_grantable)
                            UNION ALL
                            SELECT 1 FROM pg_catalog.pg_attribute a
                            CROSS JOIN LATERAL pg_catalog.aclexplode(a.attacl) x
                            WHERE a.attrelid OPERATOR(pg_catalog.=) c.oid
                              AND x.grantee OPERATOR(pg_catalog.<>) c.relowner
                              AND x.grantee OPERATOR(pg_catalog.<>) actor.oid
                              AND (x.privilege_type OPERATOR(pg_catalog.<>) 'SELECT' OR x.is_grantable)
                        ) AS extra_grants,
                        {OTHER_WRITER} AS other_writer
                 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_roles owner ON owner.oid OPERATOR(pg_catalog.=) c.relowner
                 JOIN pg_catalog.pg_roles actor ON actor.rolname OPERATOR(pg_catalog.=) current_user
                 WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1::pg_catalog.text)"
        );
        let row = client.query_opt(&sql, &[&self.qualified]).await?;
        let probe = row.map(|row| RelationProbe {
            role: HistoryOwnerRole::from_catalog(row.get("is_owner"), row.get("delegable_owner")),
            ordinary: row.get("ordinary"),
            extra_grants: row.get("extra_grants"),
            other_writer: row.get("other_writer"),
            owner: row.get("owner"),
        });
        if let Some(probe) = &probe {
            let seen = if probe.is_owner() {
                OWNER_IS_RUNNER
            } else {
                OWNER_IS_OTHER
            };
            self.owner_seen.store(seen, Ordering::Relaxed);
        }
        Ok(probe)
    }

    /// One gate for every history read and write. The caller holds `lock_mode`
    /// on the table. The result's relation is that locked OID, and later
    /// statements in the transaction use it while the schema object stays locked.
    async fn validate_locked(
        &self,
        transaction: &Transaction<'_>,
        lock_mode: &str,
        index_check: IndexCheck,
    ) -> Result<HistoryRelationIdentity, SchemalaneError> {
        let sql = format!(
            "SELECT c.oid, c.relnamespace AS namespace,
                        pg_catalog.current_setting('server_version_num')::pg_catalog.int4 AS server_version,
                        c.relkind OPERATOR(pg_catalog.=) 'r' AND NOT c.relispartition AND NOT EXISTS (
                            SELECT 1 FROM pg_catalog.pg_inherits i
                            WHERE i.inhparent OPERATOR(pg_catalog.=) c.oid OR i.inhrelid OPERATOR(pg_catalog.=) c.oid
                        ) AS ordinary,
                        owner.rolname::pg_catalog.text AS owner,
                        owner.oid OPERATOR(pg_catalog.=) actor.oid AS is_owner,
                        {DELEGABLE_OWNER} AS delegable_owner,
                        EXISTS (
                            SELECT 1 FROM pg_catalog.pg_locks l
                            WHERE l.pid OPERATOR(pg_catalog.=) pg_catalog.pg_backend_pid() AND l.relation OPERATOR(pg_catalog.=) c.oid
                              AND l.mode OPERATOR(pg_catalog.=) $2 AND l.granted
                        ) AS locked,
                        c.relrowsecurity OR c.relforcerowsecurity AS row_security,
                        (SELECT t.tgname::pg_catalog.text FROM pg_catalog.pg_trigger t
                         WHERE t.tgrelid OPERATOR(pg_catalog.=) c.oid AND NOT t.tgisinternal
                         ORDER BY t.tgname LIMIT 1) AS trigger_name,
                        EXISTS (
                            SELECT 1 FROM pg_catalog.pg_constraint fk
                            WHERE fk.confrelid OPERATOR(pg_catalog.=) c.oid
                               OR (fk.conrelid OPERATOR(pg_catalog.=) c.oid AND fk.contype OPERATOR(pg_catalog.=) 'f')
                        ) AS foreign_key,
                        (SELECT r.rulename::pg_catalog.text FROM pg_catalog.pg_rewrite r
                         WHERE r.ev_class OPERATOR(pg_catalog.=) c.oid ORDER BY r.rulename LIMIT 1) AS rule,
                        EXISTS (
                            SELECT 1 FROM pg_catalog.aclexplode(c.relacl) a
                            WHERE a.grantee OPERATOR(pg_catalog.<>) c.relowner
                              AND a.grantee OPERATOR(pg_catalog.<>) actor.oid
                              AND (a.privilege_type OPERATOR(pg_catalog.<>) 'SELECT' OR a.is_grantable)
                            UNION ALL
                            SELECT 1 FROM pg_catalog.pg_attribute a
                            CROSS JOIN LATERAL pg_catalog.aclexplode(a.attacl) x
                            WHERE a.attrelid OPERATOR(pg_catalog.=) c.oid
                              AND x.grantee OPERATOR(pg_catalog.<>) c.relowner
                              AND x.grantee OPERATOR(pg_catalog.<>) actor.oid
                              AND (x.privilege_type OPERATOR(pg_catalog.<>) 'SELECT' OR x.is_grantable)
                        ) AS extra_grants,
                        {OTHER_WRITER} AS other_writer
                 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_roles owner ON owner.oid OPERATOR(pg_catalog.=) c.relowner
                 JOIN pg_catalog.pg_roles actor ON actor.rolname OPERATOR(pg_catalog.=) current_user
                 WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1::pg_catalog.text)"
        );
        let row = transaction
            .query_opt(&sql, &[&self.qualified, &lock_mode])
            .await?;
        let Some(row) = row else {
            return Err(self.untrusted(
                "the relation changed while acquiring its lock. Restore the history table and retry",
            ));
        };
        let oid: u32 = row.get("oid");
        let namespace: u32 = row.get("namespace");
        let is_owner = row.get::<_, bool>("is_owner");
        if let Some(reason) = self.relation_rejection(&row, is_owner) {
            return Err(self.untrusted(&reason));
        }
        self.pin_schema(transaction, namespace).await?;
        let pinned = transaction
            .query_one(
                "SELECT pg_catalog.format('%I.%I', n.nspname, c.relname) AS relation,
                        c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($2::pg_catalog.text) AS same_name
                 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
                 WHERE c.oid OPERATOR(pg_catalog.=) $1",
                &[&oid, &self.qualified],
            )
            .await?;
        if !pinned.get::<_, bool>("same_name") {
            return Err(self.untrusted(
                "the relation changed while acquiring its lock. Restore the history table and retry",
            ));
        }
        let trust_sql = schema_trust_sql("n.oid OPERATOR(pg_catalog.=) $1", "$2");
        let require_private_schema = self.deferred || !is_owner;
        self.reject_untrusted_schema(
            &transaction
                .query_one(&trust_sql, &[&namespace, &require_private_schema])
                .await?,
            false,
        )?;
        let server_version = row.get("server_version");
        let index_required = !is_owner || !matches!(index_check, IndexCheck::OwnerMayRepair);
        if !history_shape_matches(transaction, server_version, oid, index_required).await? {
            let repairable = index_required
                && !matches!(index_check, IndexCheck::DuringRun)
                && history_shape_matches(transaction, server_version, oid, false).await?;
            return Err(self.untrusted(if repairable {
                "the table does not match the Schemalane history table structure: the success index is missing. Run `up` as the table owner to create it"
            } else {
                "the table does not match the Schemalane history table structure"
            }));
        }
        // A migration that transfers ownership before its history write in the same
        // transaction took the owner's lock, which cannot stabilize the new owner's ACL.
        if !is_owner && lock_mode != "AccessExclusiveLock" {
            return Err(self.untrusted("ownership changed while acquiring the history lock. Retry"));
        }
        Ok(HistoryRelationIdentity {
            relation: pinned.get("relation"),
            oid,
            namespace,
            owner: row.get("owner"),
        })
    }

    async fn pin_schema(
        &self,
        transaction: &Transaction<'_>,
        namespace: u32,
    ) -> Result<(), SchemalaneError> {
        // Schema rename takes AccessExclusiveLock. FOR SHARE on pg_namespace
        // requires UPDATE. This call instead takes AccessShareLock on the schema.
        let pinned = transaction
            .query_opt(
                "SELECT (pg_catalog.pg_get_object_address(
                            'schema',
                            ARRAY[n.nspname]::pg_catalog.text[],
                            ARRAY[]::pg_catalog.text[]
                        )).objid OPERATOR(pg_catalog.=) n.oid
                 FROM pg_catalog.pg_namespace n
                 WHERE n.oid OPERATOR(pg_catalog.=) $1 AND n.nspname OPERATOR(pg_catalog.=) $2::pg_catalog.text::pg_catalog.name",
                &[&namespace, &self.schema],
            )
            .await?;
        if pinned.is_some_and(|row| row.get(0)) {
            Ok(())
        } else {
            Err(self.untrusted(
                "the relation changed while acquiring its lock. Restore the history table and retry",
            ))
        }
    }

    fn relation_rejection(&self, row: &tokio_postgres::Row, is_owner: bool) -> Option<String> {
        if !row.get::<_, bool>("locked") {
            return Some(
                "the relation changed while acquiring its lock. Restore the history table and retry"
                    .to_owned(),
            );
        }
        let owner: &str = row.get("owner");
        if let Some(rejection) = history_owner_rejection(
            HistoryOwnerRole::from_catalog(is_owner, row.get("delegable_owner")),
            self.deferred,
            self.allow_delegated_owner,
            owner,
        ) {
            return Some(rejection);
        }
        if !row.get::<_, bool>("ordinary") {
            return Some("use a regular table without inheritance or partitions".to_owned());
        }
        if row.get::<_, bool>("foreign_key") {
            return Some("remove foreign keys to or from the history table".to_owned());
        }
        if let Some(trigger) = row.get::<_, Option<&str>>("trigger_name") {
            return Some(format!("drop user trigger {}", quote_ident(trigger)));
        }
        if let Some(rule) = row.get::<_, Option<&str>>("rule") {
            return Some(format!("drop user rule {}", quote_ident(rule)));
        }
        if row.get::<_, bool>("row_security") {
            return Some(
                "disable row-level security and remove FORCE ROW LEVEL SECURITY".to_owned(),
            );
        }
        if row.get::<_, bool>("extra_grants") {
            return Some(EXTRA_GRANTS_REASON.to_owned());
        }
        row.get::<_, Option<&str>>("other_writer")
            .map(other_writer_reason)
    }

    fn reject_untrusted_schema(
        &self,
        row: &tokio_postgres::Row,
        fresh_without_history: bool,
    ) -> Result<(), SchemalaneError> {
        if !row.get::<_, bool>("owner_trusted") {
            let owner: String = row.get("schema_owner");
            return Err(self.untrusted(&format!(
                "schema owner {} can change the history table's qualified name. Use a schema owned by the effective role, a superuser, or the database owner",
                quote_ident(&owner)
            )));
        }
        if row.get::<_, bool>("other_create") {
            let reason = if self.deferred {
                "another role has CREATE on the schema. Revoke CREATE from every role except the schema owner and the effective role before using deferred metadata"
            } else if fresh_without_history {
                "another role has CREATE on the schema and no history table could be locked. Initialize canonical history as the effective role or revoke CREATE from all untrusted roles before using fresh"
            } else {
                "another role has CREATE on the schema. Run as the history table owner or revoke CREATE from all untrusted roles before using delegated history ownership"
            };
            return Err(self.untrusted(reason));
        }
        Ok(())
    }

    fn untrusted(&self, reason: &str) -> SchemalaneError {
        SchemalaneError::Validation(format!(
            "{} is not a trusted migration history relation: {reason}",
            self.qualified
        ))
    }

    /// Rejects, from the probe alone and before any lock is requested, a relation whose owner
    /// this role may not trust. A foreign owner can hold a conflicting lock, and waiting for it
    /// would delay the rejection or never reach it.
    fn probe_rejection(&self, probe: &RelationProbe) -> Option<SchemalaneError> {
        history_owner_rejection(
            probe.role,
            self.deferred,
            self.allow_delegated_owner,
            &probe.owner,
        )
        .or_else(|| {
            (!probe.ordinary)
                .then(|| "use a regular table without inheritance or partitions".to_owned())
        })
        // Read from the catalog, so it needs no relation lock. A foreign grant such as
        // TRIGGER could otherwise park a conflicting lock ahead of the write lock. This covers
        // the owner, the relation kind and the grants only; triggers, rules, row security and
        // the structure are checked under the lock. The grant and membership checks run again
        // there.
        .or_else(|| probe.extra_grants.then(|| EXTRA_GRANTS_REASON.to_owned()))
        .or_else(|| probe.other_writer.as_deref().map(other_writer_reason))
        .map(|reason| self.untrusted(&reason))
    }

    /// The write lock follows the owner seen by the last probe, not the opt-in flag. A runner that
    /// owns the table takes SHARE UPDATE EXCLUSIVE. Only a delegated owner needs ACCESS
    /// EXCLUSIVE, because GRANT takes only ACCESS SHARE and the checked ACL must stay stable.
    ///
    /// History ownership must stay with the runner in a transaction that obtained the
    /// owner's lock for the history write. A transfer in that transaction is refused
    /// under the weaker lock and rolls back.
    fn write_lock_mode(&self) -> (&'static str, &'static str) {
        let owned = match self.owner_seen.load(Ordering::Relaxed) {
            OWNER_IS_RUNNER => true,
            OWNER_IS_OTHER => false,
            _ => !self.allow_delegated_owner,
        };
        if owned {
            Self::OWNER_WRITE_LOCK
        } else {
            ("ACCESS EXCLUSIVE", "AccessExclusiveLock")
        }
    }

    /// Takes the write lock and returns the catalog name of the mode it took.
    pub(crate) async fn lock(
        &self,
        transaction: &Transaction<'_>,
        wait: LockWait,
    ) -> Result<&'static str, SchemalaneError> {
        let (mode, catalog_mode) = self.write_lock_mode();
        self.acquire_lock(transaction, mode, wait).await?;
        Ok(catalog_mode)
    }

    /// Takes and releases the history write lock before a migration whose history
    /// row is written after it ran. A holder that already blocks the lock stops the
    /// run here, before any effect, with the bounded wait and the holder named.
    pub(crate) async fn check_lock_before_run(
        &self,
        client: &mut Client,
        script: &str,
    ) -> Result<(), SchemalaneError> {
        // The check is only needed when the write lock wait can give up: a history lock
        // timeout, a configured `lock_wait_timeout`, or a token that can fire.
        if !self.watch.is_active() && self.history_lock_timeout.is_none() {
            return Ok(());
        }
        self.refuse_untrusted(&*client).await?;
        let transaction = self
            .transaction(client, Some(script), LockWait::Bounded)
            .await?;
        self.lock(&transaction, LockWait::Bounded).await?;
        transaction.rollback().await?;
        Ok(())
    }

    /// Refuses a relation this role may not trust from the catalog alone. It runs immediately
    /// before each history lock request, because a foreign owner or grantee can hold a
    /// conflicting lock, and waiting for it would delay the refusal or never reach it.
    pub(crate) async fn refuse_untrusted(
        &self,
        client: &impl GenericClient,
    ) -> Result<(), SchemalaneError> {
        match self.probe(client).await? {
            Some(probe) => self.probe_rejection(&probe).map_or(Ok(()), Err),
            None => Ok(()),
        }
    }

    /// The configured history timeout bounds history lock waits in every mode, except the
    /// write after committed effects. A bounded wait can give up.
    fn bounded_timeout(&self, wait: LockWait) -> Option<&str> {
        if wait == LockWait::Bounded {
            self.history_lock_timeout.as_deref()
        } else {
            None
        }
    }

    async fn acquire_lock(
        &self,
        transaction: &Transaction<'_>,
        mode: &'static str,
        wait: LockWait,
    ) -> Result<(), SchemalaneError> {
        // Only a wait that can still give up is watched. After a committed prefix, or for
        // a standalone history write, the row must be written whatever it takes.
        if wait == LockWait::Bounded && self.watch.is_active() {
            return self.acquire_lock_watched(transaction, mode).await;
        }
        // A lock timeout aborts the transaction. The savepoint keeps it usable
        // so the holders can be read after the wait, then the caller rolls back.
        // SET LOCAL applies only inside that savepoint and is restored afterward.
        let configured = self.bounded_timeout(wait);
        if configured.is_some() {
            transaction
                .batch_execute("SAVEPOINT schemalane_history_lock")
                .await?;
        }
        let (timeout, previous_timeout) = if let Some(configured) = configured {
            let previous = set_local_lock_timeout(transaction, configured).await?;
            let requested = lock_timeout_duration(&show_lock_timeout(transaction).await?)?;
            let server = lock_timeout_duration(&previous)?;
            if requested.is_some_and(|requested| server.is_none_or(|server| requested <= server)) {
                (Some(configured), Some(previous))
            } else {
                set_local_lock_timeout(transaction, &previous).await?;
                (None, None)
            }
        } else if wait == LockWait::AfterCommittedPrefix {
            (None, Some(set_local_lock_timeout(transaction, "0").await?))
        } else {
            (None, None)
        };
        let sql = format!("LOCK TABLE ONLY {} IN {mode} MODE", self.qualified);
        if let Err(error) = transaction.batch_execute(&sql).await {
            if let Some(timeout) = timeout
                && error.code() == Some(&SqlState::LOCK_NOT_AVAILABLE)
            {
                transaction
                    .batch_execute("ROLLBACK TO SAVEPOINT schemalane_history_lock")
                    .await?;
                let blockers = self.blocking_sessions(transaction).await?;
                return Err(SchemalaneError::HistoryLockTimeout {
                    relation: self.qualified.clone(),
                    mode,
                    timeout: timeout.to_owned(),
                    blocked_by: format_blocked_by(&blockers),
                    source: error,
                });
            }
            return Err(self.lock_error(error));
        }
        if configured.is_some() {
            transaction
                .batch_execute("RELEASE SAVEPOINT schemalane_history_lock")
                .await?;
        }
        if let Some(previous) = previous_timeout {
            set_local_lock_timeout(transaction, &previous).await?;
        }
        Ok(())
    }

    fn lock_error(&self, error: tokio_postgres::Error) -> SchemalaneError {
        if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) {
            SchemalaneError::InsufficientPrivilege {
                privilege: "history relation lock",
                object: self.qualified.clone(),
                message: "grant MAINTAIN on the history table (or UPDATE, DELETE, or TRUNCATE on PostgreSQL before 17)".to_owned(),
                source: error,
            }
        } else {
            error.into()
        }
    }

    /// Takes the lock as a series of `LOCK_SLICE` waits, each inside a savepoint, and looks
    /// at the token and the deadline between them. The server's own timeout ends a slice, so
    /// the connection is idle at every check and nothing is cancelled from another session:
    /// a cancel needs no second connection or privilege, and it cannot land on a statement
    /// that follows. The shortest of the configured wait, the history lock timeout and the
    /// server's `lock_timeout` ends the wait.
    async fn acquire_lock_watched(
        &self,
        transaction: &Transaction<'_>,
        mode: &'static str,
    ) -> Result<(), SchemalaneError> {
        let previous = show_lock_timeout(transaction).await?;
        transaction
            .batch_execute("SAVEPOINT schemalane_history_lock")
            .await?;
        let mut bounds = Vec::new();
        if let Some(text) = self.bounded_timeout(LockWait::Bounded) {
            // The server validates the text and reports it in canonical form.
            set_local_lock_timeout(transaction, text).await?;
            let canonical = show_lock_timeout(transaction).await?;
            bounds.extend(
                lock_timeout_duration(&canonical)?.map(|d| (d, Expiry::History(text.to_owned()))),
            );
        }
        bounds.extend(self.watch.timeout.map(|d| (d, Expiry::Configured(d))));
        bounds.extend(lock_timeout_duration(&previous)?.map(|d| (d, Expiry::Server)));
        let limit = bounds.into_iter().min_by_key(|(bound, _)| *bound);
        let sql = format!("LOCK TABLE ONLY {} IN {mode} MODE", self.qualified);
        let started = Instant::now();
        loop {
            if self
                .watch
                .cancel
                .as_ref()
                .is_some_and(CancelToken::is_cancelled)
            {
                return Err(SchemalaneError::Cancelled { applied: 0 });
            }
            let slice = limit
                .as_ref()
                .map_or(LOCK_SLICE, |(bound, _)| {
                    bound.saturating_sub(started.elapsed()).min(LOCK_SLICE)
                })
                .max(Duration::from_millis(1));
            set_local_lock_timeout(transaction, &format!("{}ms", slice.as_millis())).await?;
            let Err(error) = transaction.batch_execute(&sql).await else {
                break;
            };
            if error.code() != Some(&SqlState::LOCK_NOT_AVAILABLE) {
                return Err(self.lock_error(error));
            }
            transaction
                .batch_execute("ROLLBACK TO SAVEPOINT schemalane_history_lock")
                .await?;
            let Some((bound, expiry)) = &limit else {
                continue;
            };
            if started.elapsed() < *bound {
                continue;
            }
            return Err(match expiry {
                Expiry::History(timeout) => SchemalaneError::HistoryLockTimeout {
                    relation: self.qualified.clone(),
                    mode,
                    timeout: timeout.clone(),
                    blocked_by: format_blocked_by(&self.blocking_sessions(transaction).await?),
                    source: error,
                },
                Expiry::Configured(timeout) => SchemalaneError::LockWaitTimeout {
                    lock: format!("{mode} lock on {}", self.qualified),
                    timeout: *timeout,
                    blocked_by: format_blocked_by(&self.blocking_sessions(transaction).await?),
                },
                Expiry::Server => error.into(),
            });
        }
        transaction
            .batch_execute("RELEASE SAVEPOINT schemalane_history_lock")
            .await?;
        set_local_lock_timeout(transaction, &previous).await?;
        Ok(())
    }

    async fn blocking_sessions(
        &self,
        transaction: &Transaction<'_>,
    ) -> Result<Vec<HistoryBlocker>, SchemalaneError> {
        // pid is null when a prepared transaction holds the lock. The relation
        // row keeps that transaction's virtual id; the xid, and therefore the
        // gid, is on its transactionid lock.
        let rows = transaction
            .query(
                "SELECT DISTINCT l.pid, px.gid
                 FROM pg_catalog.pg_locks l
                 LEFT JOIN pg_catalog.pg_locks tx
                   ON tx.locktype OPERATOR(pg_catalog.=) 'transactionid'
                  AND tx.virtualtransaction OPERATOR(pg_catalog.=) l.virtualtransaction
                  AND tx.pid IS NULL
                  AND tx.granted
                 LEFT JOIN pg_catalog.pg_prepared_xacts px
                   ON px.transaction OPERATOR(pg_catalog.=) tx.transactionid
                 WHERE l.locktype OPERATOR(pg_catalog.=) 'relation'
                   AND l.database OPERATOR(pg_catalog.=) (
                       SELECT d.oid FROM pg_catalog.pg_database d
                       WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()
                   )
                   AND l.relation OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1::pg_catalog.text)
                   AND l.granted
                   AND l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
                 ORDER BY l.pid, px.gid",
                &[&self.qualified],
            )
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| HistoryBlocker {
                pid: row.get(0),
                prepared_gid: row.get(1),
            })
            .collect())
    }

    async fn lock_and_validate(
        &self,
        transaction: &Transaction<'_>,
    ) -> Result<HistoryRelationIdentity, SchemalaneError> {
        let catalog_mode = self.lock(transaction, LockWait::Bounded).await?;
        self.require_valid_locked_relation(transaction, catalog_mode, IndexCheck::Committed)
            .await
    }

    async fn require_valid_locked_relation(
        &self,
        transaction: &Transaction<'_>,
        lock_mode: &str,
        index_check: IndexCheck,
    ) -> Result<HistoryRelationIdentity, SchemalaneError> {
        self.validate_locked(transaction, lock_mode, index_check)
            .await
    }

    pub(crate) async fn ensure_table(&self, client: &mut Client) -> Result<(), SchemalaneError> {
        self.require_schema_usage(client).await?;
        let mut transaction = self.transaction(client, None, LockWait::Bounded).await?;
        let mut created = false;
        if self.probe(&transaction).await?.is_none() {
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
);\
CREATE INDEX {success_idx} ON {table} (\"success\")",
                table = self.qualified,
                pk = quote_ident(&crate::ident::bounded_name(&self.history_table, "_pk")),
                success_idx =
                    quote_ident(&crate::ident::bounded_name(&self.history_table, "_s_idx")),
            );
            created = create_in_transaction(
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
        let probe = self.probe(&transaction).await?;
        if created && probe.is_none() {
            return Err(self.untrusted(
                "the new table is not at this name after its creation. Check for event triggers that move, rename or drop it",
            ));
        }
        if let Some(probe) = probe {
            if let Some(rejection) = self.probe_rejection(&probe) {
                return Err(rejection);
            }
            // A new table passes the full check before it commits, so an untrusted one rolls
            // back before any migration runs. The owner of an existing table takes no lock here:
            // nothing may need repair. A delegated owner keeps its lock, since it can change the
            // ACL under the check.
            if created || !probe.is_owner() {
                let catalog_mode = self.lock(&transaction, LockWait::Bounded).await?;
                let index_check = if created {
                    IndexCheck::DuringRun
                } else {
                    IndexCheck::OwnerMayRepair
                };
                self.require_valid_locked_relation(&transaction, catalog_mode, index_check)
                    .await?;
            }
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
        // Only the owner may repair the index. Recheck ownership after locking.
        self.refuse_untrusted(&*client).await?;
        let mut transaction = self.transaction(client, None, LockWait::Bounded).await?;
        let (mode, catalog_mode) = Self::OWNER_WRITE_LOCK;
        self.acquire_lock(&transaction, mode, LockWait::Bounded)
            .await?;
        let locked = self
            .require_valid_locked_relation(&transaction, catalog_mode, IndexCheck::OwnerMayRepair)
            .await?;
        if !self.success_index_present(&transaction).await? {
            let index = crate::ident::bounded_name(&self.history_table, "_s_idx");
            let qualified_index = qualified_table(&self.schema, &index);
            let ddl = format!(
                "CREATE INDEX {} ON {} (\"success\")",
                quote_ident(&index),
                locked.relation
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
        self.require_valid_locked_relation(&transaction, catalog_mode, IndexCheck::DuringRun)
            .await?;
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
        match client
            .query_one("SELECT pg_catalog.to_regclass($1)", &[&self.qualified])
            .await
        {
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
            // USAGE may have been granted after the first catalog query.
            Ok(_) => Ok(()),
        }
    }

    pub(crate) async fn load(
        &self,
        client: &mut Client,
    ) -> Result<Vec<HistoryRow>, SchemalaneError> {
        let transaction = self.transaction(client, None, LockWait::Bounded).await?;
        let rows = match self.probe(&transaction).await? {
            None => Vec::new(),
            Some(probe) => {
                // Reject a foreign owner before waiting on any lock it may hold.
                if let Some(rejection) = self.probe_rejection(&probe) {
                    return Err(rejection);
                }
                // A read needs no more than ACCESS SHARE, the only lock a hot standby
                // allows beside ROW SHARE and ROW EXCLUSIVE. A delegated owner may change
                // the ACL under it, so that read keeps ACCESS EXCLUSIVE.
                let locked = if probe.is_owner() {
                    self.acquire_lock(&transaction, "ACCESS SHARE", LockWait::Bounded)
                        .await?;
                    self.require_valid_locked_relation(
                        &transaction,
                        "AccessShareLock",
                        IndexCheck::Committed,
                    )
                    .await?
                } else {
                    self.lock_and_validate(&transaction).await?
                };
                self.load_rows(&transaction, &locked.relation).await?
            }
        };
        transaction.commit().await?;
        Ok(rows)
    }

    async fn load_rows(
        &self,
        client: &impl GenericClient,
        relation: &str,
    ) -> Result<Vec<HistoryRow>, SchemalaneError> {
        let query = format!(
            "SELECT {} FROM ONLY {relation} ORDER BY \"installed_rank\" ASC",
            Self::SELECT_COLUMNS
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
        self.ensure_no_open_transaction(client, Some(history.script))
            .await
            .map_err(|error| {
                if success {
                    SchemalaneError::MigrationEffectsUnknown {
                        version: history.version.to_owned(),
                        script: history.script.to_owned(),
                        source: Box::new(error),
                    }
                } else {
                    error
                }
            })?;
        let expected = || {
            Box::new(ExpectedHistoryRow {
                installed_rank: history.installed_rank,
                version: history.version.to_owned(),
                description: history.description.to_owned(),
                migration_type: history.migration_type.to_owned(),
                script: history.script.to_owned(),
                checksum: history.checksum,
                installed_by: history.installed_by.to_owned(),
                execution_time,
            })
        };
        let not_recorded = |error: SchemalaneError| {
            if success {
                SchemalaneError::AppliedNotRecorded {
                    relation: self.qualified.clone(),
                    expected: expected(),
                    source: Box::new(error),
                }
            } else {
                error
            }
        };
        let transaction = self
            .begin(client, LockWait::Unbounded)
            .await
            .map_err(not_recorded)?;
        // Inside the transaction, so no inherited timeout can cancel the probe.
        self.refuse_untrusted(&transaction)
            .await
            .map_err(not_recorded)?;
        let relation = self
            .insert_transaction(
                &transaction,
                history,
                execution_time,
                success,
                LockWait::Unbounded,
            )
            .await
            .map_err(not_recorded)?;
        match transaction.commit().await {
            Ok(()) => Ok(()),
            Err(source) if success => Err(SchemalaneError::HistoryCommitUnknown {
                relation,
                expected: expected(),
                source,
            }),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) async fn insert_transaction(
        &self,
        transaction: &Transaction<'_>,
        history: &HistoryWrite<'_>,
        execution_time: i32,
        success: bool,
        wait: LockWait,
    ) -> Result<HistoryRelationIdentity, SchemalaneError> {
        let migration_path: String = transaction
            .query_one("SELECT pg_catalog.current_setting('search_path')", &[])
            .await?
            .get(0);
        transaction.batch_execute(Self::PIN_SEARCH_PATH).await?;
        let catalog_mode = self.lock(transaction, wait).await?;
        let locked = self
            .require_valid_locked_relation(transaction, catalog_mode, IndexCheck::DuringRun)
            .await?;
        let sql = format!(
            "INSERT INTO {} ({}) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            locked.relation,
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
        Ok(locked)
    }

    /// Deletes every failed history row. Rank gaps are left in place, and no
    /// application object is touched. Callers hold the migration advisory lock.
    pub(crate) async fn delete_failed(
        &self,
        client: &mut Client,
    ) -> Result<Vec<(i32, String)>, SchemalaneError> {
        let transaction = self.transaction(client, None, LockWait::Bounded).await?;
        let Some(probe) = self.probe(&transaction).await? else {
            transaction.commit().await?;
            return Ok(Vec::new());
        };
        if let Some(rejection) = self.probe_rejection(&probe) {
            return Err(rejection);
        }
        let locked = self.lock_and_validate(&transaction).await?;
        let sql = format!(
            "DELETE FROM ONLY {} WHERE NOT \"success\" RETURNING \"installed_rank\", \"script\"",
            locked.relation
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

    async fn transaction<'a>(
        &self,
        client: &'a mut Client,
        migration: Option<&str>,
        wait: LockWait,
    ) -> Result<Transaction<'a>, SchemalaneError> {
        self.ensure_no_open_transaction(client, migration).await?;
        self.begin(client, wait).await
    }

    async fn ensure_no_open_transaction(
        &self,
        client: &Client,
        migration: Option<&str>,
    ) -> Result<(), SchemalaneError> {
        // PostgreSQL ignores a nested BEGIN, which could keep an old catalog
        // snapshot. Every standalone history operation needs a fresh one.
        if crate::sql_analysis::transaction_is_open(client).await? {
            let reason = if let Some(script) = migration {
                format!("after {script} left a transaction open")
            } else {
                "while the connection already has an open transaction. Finish the transaction before using history".to_owned()
            };
            return Err(SchemalaneError::Validation(format!(
                "cannot use {} {reason}",
                self.qualified
            )));
        }
        Ok(())
    }

    async fn begin<'a>(
        &self,
        client: &'a mut Client,
        wait: LockWait,
    ) -> Result<Transaction<'a>, SchemalaneError> {
        let transaction = client
            .build_transaction()
            .isolation_level(IsolationLevel::ReadCommitted)
            .start()
            .await?;
        if wait == LockWait::Unbounded {
            suspend_timeouts(&transaction).await?;
        }
        transaction.batch_execute(Self::PIN_SEARCH_PATH).await?;
        Ok(transaction)
    }
}

#[cfg(test)]
mod owner_trust_tests {
    use super::{HistoryOwnerRole, history_owner_rejection};

    #[test]
    fn history_owner_requires_effective_or_delegable_role() {
        assert!(matches!(
            HistoryOwnerRole::from_catalog(true, false),
            HistoryOwnerRole::Effective
        ));
        assert!(matches!(
            HistoryOwnerRole::from_catalog(false, true),
            HistoryOwnerRole::Delegable
        ));
        assert!(matches!(
            HistoryOwnerRole::from_catalog(false, false),
            HistoryOwnerRole::Untrusted
        ));
    }

    #[test]
    fn deferred_history_requires_effective_role_ownership() {
        let rejection =
            history_owner_rejection(HistoryOwnerRole::Delegable, true, true, "history_owner")
                .expect("deferred operation must reject a delegable non-owner");
        assert!(rejection.contains("\"history_owner\""));
        assert!(
            rejection.contains(
                "Deferred operations require the effective role to own the history table"
            )
        );
    }

    #[test]
    fn delegated_history_opt_in_remains_available_outside_deferred_mode() {
        assert_eq!(
            history_owner_rejection(HistoryOwnerRole::Delegable, false, false, "history_owner"),
            Some("delegated history ownership requires --allow-delegated-history-owner".to_owned())
        );
        assert_eq!(
            history_owner_rejection(HistoryOwnerRole::Delegable, false, true, "history_owner"),
            None
        );
    }
}
use crate::ident::{qualified_table, quote_ident};
use crate::{CancelToken, ExpectedHistoryRow, HistoryRelationIdentity, SchemalaneError};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, GenericClient, IsolationLevel, Transaction};

/// Switches off every server-side timeout that can cancel the rest of the transaction.
///
/// A role, database or session can set these, and any of them would cancel the
/// history write of a migration that already committed. `transaction_timeout`
/// exists from PostgreSQL 17, so `pg_settings` says whether to set it.
/// `idle_session_timeout` applies only outside a transaction. Inherited
/// timeouts can still fire before these settings take effect.
async fn suspend_timeouts(transaction: &Transaction<'_>) -> Result<(), SchemalaneError> {
    transaction
        .batch_execute(
            "SET LOCAL statement_timeout = 0; SET LOCAL lock_timeout = 0; \
             SET LOCAL idle_in_transaction_session_timeout = 0",
        )
        .await?;
    let has_transaction_timeout = transaction
        .simple_query(
            "SELECT 1 FROM pg_catalog.pg_settings WHERE name OPERATOR(pg_catalog.=) 'transaction_timeout'",
        )
        .await?
        .iter()
        .any(|message| matches!(message, tokio_postgres::SimpleQueryMessage::Row(_)));
    if has_transaction_timeout {
        transaction
            .batch_execute("SET LOCAL transaction_timeout = 0")
            .await?;
    }
    Ok(())
}

async fn show_lock_timeout(transaction: &Transaction<'_>) -> Result<String, SchemalaneError> {
    transaction
        .simple_query("SHOW lock_timeout")
        .await?
        .into_iter()
        .find_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
            _ => None,
        })
        .ok_or_else(|| SchemalaneError::Internal("could not read lock_timeout".to_owned()))
}

/// Reads `SHOW lock_timeout` output, which PostgreSQL prints as an integer with a unit
/// (`0`, `250ms`, `5s`, `2min`). `None` means no timeout.
fn lock_timeout_duration(shown: &str) -> Result<Option<Duration>, SchemalaneError> {
    let shown = shown.trim();
    let split = shown
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(shown.len());
    let (number, unit) = shown.split_at(split);
    let number: u64 = number.parse().map_err(|_| {
        SchemalaneError::Internal(format!("could not read lock_timeout value {shown:?}"))
    })?;
    let duration = match unit {
        "" | "ms" => Duration::from_millis(number),
        "us" => Duration::from_micros(number),
        "s" => Duration::from_secs(number),
        "min" => Duration::from_secs(number.saturating_mul(60)),
        "h" => Duration::from_secs(number.saturating_mul(3600)),
        "d" => Duration::from_secs(number.saturating_mul(86400)),
        _ => {
            return Err(SchemalaneError::Internal(format!(
                "could not read lock_timeout value {shown:?}"
            )));
        }
    };
    Ok((!duration.is_zero()).then_some(duration))
}

/// Sets `lock_timeout` for the rest of the transaction and returns the old value.
///
/// SHOW and SET take no snapshot. A query here would fix a REPEATABLE READ or
/// SERIALIZABLE snapshot before the history lock, and a commit made while the
/// lock request waits would then stay invisible to the migration.
async fn set_local_lock_timeout(
    transaction: &Transaction<'_>,
    value: &str,
) -> Result<String, SchemalaneError> {
    let previous = show_lock_timeout(transaction).await?;
    // E'' with doubled backslashes and quotes is exact whatever
    // standard_conforming_strings says.
    let literal = format!("E'{}'", value.replace('\\', "\\\\").replace('\'', "''"));
    transaction
        .batch_execute(&format!("SET LOCAL lock_timeout = {literal}"))
        .await
        .map_err(|error| {
            if error.code() == Some(&SqlState::INVALID_PARAMETER_VALUE) {
                SchemalaneError::Config(format!(
                    "history lock timeout {value} is not a PostgreSQL lock_timeout value: {error}"
                ))
            } else {
                SchemalaneError::Db(error)
            }
        })?;
    Ok(previous)
}

struct HistoryBlocker {
    pid: Option<i32>,
    prepared_gid: Option<String>,
}

fn format_blocked_by(blockers: &[HistoryBlocker]) -> String {
    let mut pids = Vec::new();
    let mut prepared = Vec::new();
    let mut unnamed_prepared = false;
    for blocker in blockers {
        match (blocker.pid, blocker.prepared_gid.as_deref()) {
            (Some(pid), _) => pids.push(pid),
            (None, Some(gid)) => prepared.push(gid),
            (None, None) => unnamed_prepared = true,
        }
    }
    let mut parts = Vec::new();
    if let Some(pids) = format_pids(&pids) {
        parts.push(pids);
    }
    if !prepared.is_empty() {
        let label = if prepared.len() == 1 {
            "prepared transaction"
        } else {
            "prepared transactions"
        };
        let list = prepared
            .iter()
            .map(|gid| display_gid(gid))
            .collect::<Vec<_>>()
            .join(", ");
        parts.push(format!("{label} {list}"));
    }
    if unnamed_prepared {
        parts.push("a prepared transaction".to_owned());
    }
    if parts.is_empty() {
        "an unknown session".to_owned()
    } else {
        parts.join(", ")
    }
}

fn format_pids(pids: &[i32]) -> Option<String> {
    match pids {
        [] => None,
        [pid] => Some(format!("pid {pid}")),
        many => {
            let list = many
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            Some(format!("pids {list}"))
        }
    }
}

/// Escape a caller-supplied gid so the error stays on one line and reads in order.
fn display_gid(gid: &str) -> String {
    let mut out = String::from("'");
    for character in gid.chars() {
        match character {
            '\'' => out.push_str("''"),
            '\\' => out.push_str("\\\\"),
            c if crate::is_terminal_control(c) => out.extend(c.escape_default()),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

fn schema_trust_sql(predicate: &str, check_create_grants: &str) -> String {
    // Startup calls this outside the pinned history transaction.
    format!(
        "SELECT n.oid AS namespace, owner_role.rolname::pg_catalog.text AS schema_owner,
                (owner_resolved.rolsuper
                 OR owner_resolved.oid OPERATOR(pg_catalog.=) actor.oid
                 OR owner_resolved.oid OPERATOR(pg_catalog.=) db.datdba) AS owner_trusted,
                CASE WHEN {check_create_grants} THEN EXISTS (
                    SELECT 1
                    FROM pg_catalog.aclexplode(COALESCE(n.nspacl, pg_catalog.acldefault('n', n.nspowner))) AS grant_row
                    WHERE grant_row.privilege_type OPERATOR(pg_catalog.=) 'CREATE'
                      AND grant_row.grantee OPERATOR(pg_catalog.<>) n.nspowner
                      AND grant_row.grantee OPERATOR(pg_catalog.<>) owner_resolved.oid
                      AND grant_row.grantee OPERATOR(pg_catalog.<>) actor.oid
                      AND NOT EXISTS (
                          SELECT 1 FROM pg_catalog.pg_roles grantee WHERE
                            grantee.oid OPERATOR(pg_catalog.=) grant_row.grantee AND grantee.rolsuper
                      )
                ) OR EXISTS (
                    SELECT 1
                    FROM pg_catalog.pg_roles role
                    WHERE NOT role.rolsuper
                      AND role.oid OPERATOR(pg_catalog.<>) n.nspowner
                      AND role.oid OPERATOR(pg_catalog.<>) owner_resolved.oid
                      AND role.oid OPERATOR(pg_catalog.<>) actor.oid
                      AND role.rolname OPERATOR(pg_catalog.<>) 'pg_database_owner'
                      AND (
                          pg_catalog.has_schema_privilege(role.oid, n.oid, 'CREATE')
                          OR pg_catalog.has_schema_privilege(role.oid, n.oid, 'CREATE WITH GRANT OPTION')
                      )
                ) ELSE FALSE END AS other_create
         FROM pg_catalog.pg_namespace n
         JOIN pg_catalog.pg_database db ON db.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()
         JOIN pg_catalog.pg_roles owner_role ON owner_role.oid OPERATOR(pg_catalog.=) n.nspowner
         JOIN pg_catalog.pg_roles owner_resolved ON owner_resolved.oid OPERATOR(pg_catalog.=) CASE
             WHEN owner_role.rolname OPERATOR(pg_catalog.=) 'pg_database_owner'
             THEN db.datdba ELSE owner_role.oid END
         JOIN pg_catalog.pg_roles actor ON actor.rolname OPERATOR(pg_catalog.=) current_user
         WHERE {predicate}"
    )
}

fn history_shape_query(server_version: i32) -> Cow<'static, str> {
    // Refer to catalog fields directly. Serializing a whole catalog row can
    // invoke type output functions (e.g. pg_attribute.attmissingval).
    let query = include_str!("history_shape.sql");
    if server_version >= 180_000 {
        return Cow::Borrowed(query);
    }
    let mut query = query.replace("k.conenforced", "true");
    if server_version < 150_000 {
        query = query.replace("i.indnullsnotdistinct", "false");
    }
    if server_version < 120_000 {
        query = query.replace("a.attgenerated OPERATOR(pg_catalog.=) ''", "true");
    }
    Cow::Owned(query)
}

async fn history_shape_matches(
    transaction: &Transaction<'_>,
    server_version: i32,
    oid: u32,
    require_success_index: bool,
) -> Result<bool, SchemalaneError> {
    let row = transaction
        .query_one(
            history_shape_query(server_version).as_ref(),
            &[&oid, &require_success_index],
        )
        .await?;
    Ok(row.get::<_, Option<bool>>(0) == Some(true))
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

/// `create_object` inside `transaction`. Returns whether this call created the object.
async fn create_in_transaction(
    transaction: &mut Transaction<'_>,
    sql: &str,
    object: &str,
    intended: CatalogObject<'_>,
) -> Result<bool, SchemalaneError> {
    // A failed CREATE aborts its transaction. Roll back only the attempt so
    // the catalog recheck and privilege diagnostics can still run.
    let attempt = transaction.transaction().await?;
    match attempt.batch_execute(sql).await {
        Ok(()) => {
            attempt.commit().await?;
            Ok(true)
        }
        Err(error) => {
            attempt.rollback().await?;
            handle_create_error(transaction, error, object, intended).await?;
            Ok(false)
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
            "SELECT pg_catalog.has_schema_privilege(current_user, $1::pg_catalog.text::pg_catalog.name, 'CREATE')",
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
                    ts.oid OPERATOR(pg_catalog.<>) d.dattablespace AS other_tablespace,
                    pg_catalog.has_tablespace_privilege(current_user, ts.oid, 'CREATE')
             FROM pg_catalog.pg_database d
             JOIN pg_catalog.pg_tablespace ts ON ts.spcname OPERATOR(pg_catalog.=) CASE
                 WHEN EXISTS (
                     SELECT 1 FROM pg_catalog.pg_tablespace
                     WHERE spcname OPERATOR(pg_catalog.=) pg_catalog.current_setting('default_tablespace')
                 )
                 THEN pg_catalog.current_setting('default_tablespace')
                 ELSE (
                     SELECT t.spcname FROM pg_catalog.pg_tablespace t
                     WHERE t.oid OPERATOR(pg_catalog.=) d.dattablespace
                 )
             END
             WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()",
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
             WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1::pg_catalog.text)",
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
                        SELECT 1 FROM pg_catalog.pg_namespace
                        WHERE nspname OPERATOR(pg_catalog.=) $1::pg_catalog.text::pg_catalog.name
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
                        JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
                        WHERE n.nspname OPERATOR(pg_catalog.=) $1::pg_catalog.text::pg_catalog.name
                          AND c.relname OPERATOR(pg_catalog.=) $2::pg_catalog.text::pg_catalog.name
                          AND c.relkind OPERATOR(pg_catalog.=) 'r'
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
                        JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
                        JOIN pg_catalog.pg_index i ON i.indexrelid OPERATOR(pg_catalog.=) c.oid
                        JOIN pg_catalog.pg_class t ON t.oid OPERATOR(pg_catalog.=) i.indrelid
                        JOIN pg_catalog.pg_namespace tn ON tn.oid OPERATOR(pg_catalog.=) t.relnamespace
                        WHERE n.nspname OPERATOR(pg_catalog.=) $1::pg_catalog.text::pg_catalog.name
                          AND c.relname OPERATOR(pg_catalog.=) $2::pg_catalog.text::pg_catalog.name
                          AND c.relkind OPERATOR(pg_catalog.=) 'i'
                          AND tn.nspname OPERATOR(pg_catalog.=) $1::pg_catalog.text::pg_catalog.name
                          AND t.relname OPERATOR(pg_catalog.=) $3::pg_catalog.text::pg_catalog.name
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
                JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) t.relnamespace
                JOIN pg_catalog.pg_index i ON i.indrelid OPERATOR(pg_catalog.=) t.oid
                JOIN pg_catalog.pg_attribute a ON a.attrelid OPERATOR(pg_catalog.=) t.oid
                  AND a.attnum OPERATOR(pg_catalog.=) i.indkey[0]
                WHERE n.nspname OPERATOR(pg_catalog.=) $1::pg_catalog.text::pg_catalog.name
                  AND t.relname OPERATOR(pg_catalog.=) $2::pg_catalog.text::pg_catalog.name
                  AND a.attname OPERATOR(pg_catalog.=) 'success' AND NOT a.attisdropped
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

pub(crate) fn latest_history_by_script(history: &[HistoryRow]) -> HashMap<&str, &HistoryRow> {
    let mut latest = HashMap::new();
    for row in history {
        latest.insert(row.script.as_str(), row);
    }
    latest
}
