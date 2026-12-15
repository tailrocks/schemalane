//! Execution of deferred statements and the per-migration deferral state.

use pg_query::NodeEnum;
use pg_query::protobuf::{
    ColumnDef, ConstrType, Constraint, CreateStmt, IndexElem, IndexStmt, Node,
};
use std::collections::HashSet;
use tokio_postgres::{GenericClient, Transaction};

use super::classify::{
    Classified, NewEntry, alter_is_deferred_foreign_key_only, classify, defers_index,
    defined_columns, defined_key_column_type, function_language, generated_table_key,
    not_null_columns, plain_create_table, simple_index_syntax, stated_constraint_names,
};
use super::comments::{
    Work, attached_comments, classify_comment, finish_work, is_existing_unrelated_constraint,
};
use super::names::{
    IndexNameColumn, NameDecision, Namespace, generated_names_match_server, index_column_names,
};
use super::store::{DeferredRepository, Origin};
use super::{DeferPolicy, DeferredEntry, DeferredKind, DeferredStatus, entries_to_flush};
use crate::SchemalaneError;
use crate::ident::quote_ident;
use crate::observer::MigrationInfo;
use crate::sql_analysis::ParsedSqlStatement;

/// What to do with one statement of a migration.
pub(crate) enum Prepared {
    /// Execute this SQL now.
    Run(String),
    /// The whole statement was moved into the deferred set.
    Deferred,
}

pub(super) fn index_target_names<'a>(
    entries: impl IntoIterator<Item = &'a DeferredEntry>,
) -> Vec<String> {
    entries
        .into_iter()
        .filter(|entry| entry.kind.is_index())
        .map(|entry| crate::ident::qualified_table(&entry.target_schema, &entry.relation_name))
        .collect()
}

pub(super) async fn has_partitioned_index_target(
    client: &impl GenericClient,
    targets: &[String],
) -> Result<bool, SchemalaneError> {
    if targets.is_empty() {
        return Ok(false);
    }
    Ok(client.query_one(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.unnest($1::pg_catalog.text[]) AS target(name) \
         JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass(target.name) \
         WHERE c.relkind OPERATOR(pg_catalog.=) 'p')",
        &[&targets],
    ).await?.get(0))
}

pub(crate) async fn has_event_triggers(
    client: &impl GenericClient,
) -> Result<bool, SchemalaneError> {
    Ok(client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_event_trigger)",
            &[],
        )
        .await?
        .get(0))
}

async fn eligible_index(
    client: &impl GenericClient,
    index: &pg_query::protobuf::IndexStmt,
    policy: DeferPolicy,
) -> Result<bool, SchemalaneError> {
    if !defers_index(index, policy) {
        return Ok(false);
    }
    Ok(builtin_index_schema(client, index, "btree")
        .await?
        .is_some())
}

async fn builtin_index_schema(
    client: &impl GenericClient,
    index: &pg_query::protobuf::IndexStmt,
    method: &str,
) -> Result<Option<String>, SchemalaneError> {
    let Some(relation) = &index.relation else {
        return Ok(None);
    };
    let name = if relation.schemaname.is_empty() {
        quote_ident(&relation.relname)
    } else {
        crate::ident::qualified_table(&relation.schemaname, &relation.relname)
    };
    let columns: Vec<&str> = index
        .index_params
        .iter()
        .chain(&index.index_including_params)
        .filter_map(|node| match node.node.as_ref() {
            Some(NodeEnum::IndexElem(column)) => Some(column.name.as_str()),
            _ => None,
        })
        .collect();
    if columns.len() != index.index_params.len() + index.index_including_params.len() {
        return Ok(None);
    }
    // Ordinary heaps have no table AM OID before PostgreSQL 12 and use OID 2 afterwards.
    let row = client
        .query_opt(
            "SELECT n.nspname::pg_catalog.text
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
             WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)
             AND c.relkind OPERATOR(pg_catalog.=) 'r'
             AND c.relam OPERATOR(pg_catalog.=) ANY (ARRAY[0, 2]::pg_catalog.oid[])
             AND (NOT $3 OR pg_catalog.current_setting('server_version_num')::pg_catalog.int4
                  OPERATOR(pg_catalog.>=) 150000)
             AND NOT EXISTS (
                 SELECT 1 FROM pg_catalog.unnest($2::pg_catalog.text[]) AS k(name)
                 WHERE NOT EXISTS (
                     SELECT 1 FROM pg_catalog.pg_attribute a
                     JOIN pg_catalog.pg_opclass oc ON oc.opcintype OPERATOR(pg_catalog.=) a.atttypid
                     JOIN pg_catalog.pg_namespace ns ON ns.oid OPERATOR(pg_catalog.=) oc.opcnamespace
                     JOIN pg_catalog.pg_am am ON am.oid OPERATOR(pg_catalog.=) oc.opcmethod
                     JOIN (VALUES
                         ('pg_catalog.int2'::pg_catalog.regtype, 'int2_ops', 'int2_minmax_ops'),
                         ('pg_catalog.int4'::pg_catalog.regtype, 'int4_ops', 'int4_minmax_ops'),
                         ('pg_catalog.int8'::pg_catalog.regtype, 'int8_ops', 'int8_minmax_ops'),
                         ('pg_catalog.bool'::pg_catalog.regtype, 'bool_ops', NULL),
                         ('pg_catalog.uuid'::pg_catalog.regtype, 'uuid_ops', NULL),
                         ('pg_catalog.bytea'::pg_catalog.regtype, 'bytea_ops', NULL)
                     ) AS expected(type_oid, btree, brin)
                       ON expected.type_oid::pg_catalog.oid OPERATOR(pg_catalog.=) a.atttypid
                     WHERE a.attrelid OPERATOR(pg_catalog.=) c.oid
                     AND a.attname::pg_catalog.text OPERATOR(pg_catalog.=) k.name
                     AND a.attnum OPERATOR(pg_catalog.>) 0 AND NOT a.attisdropped
                     AND a.attcollation OPERATOR(pg_catalog.=) 0
                     AND COALESCE(pg_catalog.to_jsonb(a) OPERATOR(pg_catalog.->>) 'attgenerated', '')
                         OPERATOR(pg_catalog.=) ''
                     AND ns.nspname OPERATOR(pg_catalog.=) 'pg_catalog'
                     AND am.amname::pg_catalog.text OPERATOR(pg_catalog.=) $4 AND oc.opcdefault
                     AND oc.oid OPERATOR(pg_catalog.<) 16384
                     AND oc.opcname::pg_catalog.text OPERATOR(pg_catalog.=)
                         CASE WHEN $4 OPERATOR(pg_catalog.=) 'brin' THEN expected.brin
                              ELSE expected.btree END
                 )
             )",
            &[&name, &columns, &index.unique, &method],
        )
        .await?;
    Ok(row.map(|row| row.get(0)))
}

pub(crate) async fn validate_index_replay(
    client: &impl GenericClient,
    entry: &DeferredEntry,
) -> Result<(), SchemalaneError> {
    let NodeEnum::IndexStmt(index) = parse_statement(&entry.sql)? else {
        return Err(SchemalaneError::Validation(format!(
            "deferred entry {} is not an index statement",
            entry.seq
        )));
    };
    let matches_target = index.relation.as_ref().is_some_and(|relation| {
        relation.schemaname == entry.target_schema && relation.relname == entry.relation_name
    });
    if !matches_target
        || !eligible_index(
            client,
            &index,
            DeferPolicy::default().with_unique_indexes(true),
        )
        .await?
    {
        return Err(SchemalaneError::Validation(format!(
            "deferred index {} is no longer eligible for deferred execution",
            entry.seq
        )));
    }
    Ok(())
}

async fn stable_builtin_brin(
    client: &impl GenericClient,
    index: &pg_query::protobuf::IndexStmt,
    pending: &[DeferredEntry],
) -> Result<bool, SchemalaneError> {
    if index.access_method != "brin"
        || index.unique
        || !index.index_including_params.is_empty()
        || !simple_index_syntax(index)
    {
        return Ok(false);
    }
    let Some(schema) = builtin_index_schema(client, index, "brin").await? else {
        return Ok(false);
    };
    if !index.idxname.is_empty() {
        return Ok(true);
    }
    if !utf8_server(client).await? || !schema_trusted_for_pinning(client, &schema).await? {
        return Ok(false);
    }
    let (Some(relation), Some(columns)) = (&index.relation, index_columns(index)) else {
        return Ok(false);
    };
    let mut live = load_namespace(client, &schema, &[], None).await?;
    let mut with_pending = live.clone();
    reserve_pending_names(&mut with_pending, &schema, pending, None);
    let live = live.allocate_index(&relation.relname, &columns);
    let with_pending = with_pending.allocate_index(&relation.relname, &columns);
    Ok(matches!(live, NameDecision::Assigned(_)) && live == with_pending)
}

async fn stable_table_names(
    client: &impl GenericClient,
    create: &pg_query::protobuf::CreateStmt,
    pending: &[DeferredEntry],
) -> Result<bool, SchemalaneError> {
    let Some(relation) = &create.relation else {
        return Ok(false);
    };
    let Ok(key) = generated_table_key(create) else {
        return Ok(false);
    };
    let stated_schema = (!relation.schemaname.is_empty()).then_some(relation.schemaname.as_str());
    let row = client
        .query_one(
            "SELECT COALESCE($1::pg_catalog.text, pg_catalog.current_schema()::pg_catalog.text), \
                    COALESCE(pg_catalog.current_setting('default_table_access_method', true), 'heap') \
                        OPERATOR(pg_catalog.=) 'heap' \
                    AND pg_catalog.current_setting('max_identifier_length') OPERATOR(pg_catalog.=) '63' \
                    AND pg_catalog.current_setting('server_encoding') OPERATOR(pg_catalog.=) 'UTF8', \
                    pg_catalog.current_setting('server_version_num')::pg_catalog.int4 \
                        OPERATOR(pg_catalog.>=) 180000",
            &[&stated_schema],
        )
        .await?;
    let schema: Option<String> = row.get(0);
    let usual_naming: bool = row.get(1);
    let named_not_null: bool = row.get(2);
    let Some(schema) = schema else {
        return Ok(false);
    };
    if !usual_naming
        || schema.starts_with("pg_temp")
        // NOT NULL can allocate a catalog constraint independently of the key.
        || named_not_null
            && pending.iter().any(|entry| {
                entry.kind == DeferredKind::ForeignKey && entry.target_schema == schema
            })
    {
        return Ok(false);
    }
    if named_not_null && !stable_not_null_names(client, create, &schema, pending).await? {
        return Ok(false);
    }
    let Some(key) = key else {
        return Ok(true);
    };
    if !schema_trusted_for_pinning(client, &schema).await? {
        return Ok(false);
    }
    let mut live = load_namespace(client, &schema, &[], None).await?;
    live.reserve_relation(&relation.relname);
    let mut with_pending = live.clone();
    reserve_pending_names(&mut with_pending, &schema, pending, None);
    let live = live.allocate_key(&relation.relname, key.primary, &key.columns);
    let with_pending = with_pending.allocate_key(&relation.relname, key.primary, &key.columns);
    Ok(matches!(live, NameDecision::Assigned(_)) && live == with_pending)
}

/// PostgreSQL 18 draws each `NOT NULL` constraint name from the schema's constraint
/// names. A pending constraint is not in the catalog yet, and a pending primary key
/// names the `NOT NULL` constraints of its columns only when it is built.
async fn stable_not_null_names(
    client: &impl GenericClient,
    create: &CreateStmt,
    schema: &str,
    pending: &[DeferredEntry],
) -> Result<bool, SchemalaneError> {
    let Some(relation) = &create.relation else {
        return Ok(false);
    };
    let mut live = load_namespace(client, schema, &[], None).await?;
    let mut with_pending = live.clone();
    reserve_pending_names(&mut with_pending, schema, pending, None);
    let mut built_later = Vec::new();
    for entry in pending
        .iter()
        .filter(|entry| entry.kind == DeferredKind::PrimaryKey && entry.target_schema == schema)
    {
        for column in constraint_of(&entry.sql)?.keys.iter().filter_map(key_name) {
            let NameDecision::Assigned(name) =
                with_pending.allocate_not_null(&entry.relation_name, column)
            else {
                return Ok(false);
            };
            built_later.push(name);
        }
    }
    if stated_constraint_names(create)
        .iter()
        .any(|name| built_later.contains(name))
    {
        return Ok(false);
    }
    Ok(not_null_columns(create).into_iter().all(|column| {
        let plain = live.allocate_not_null(&relation.relname, column);
        matches!(plain, NameDecision::Assigned(_))
            && plain == with_pending.allocate_not_null(&relation.relname, column)
    }))
}

async fn builtin_language_validator(
    client: &impl GenericClient,
    language: Option<&str>,
) -> Result<bool, SchemalaneError> {
    let Some(language) = language else {
        return Ok(false);
    };
    Ok(client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_language l \
             JOIN pg_catalog.pg_proc v ON v.oid OPERATOR(pg_catalog.=) l.lanvalidator \
             JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) v.pronamespace \
             WHERE l.lanname OPERATOR(pg_catalog.=) $1::pg_catalog.text::pg_catalog.name \
               AND n.nspname OPERATOR(pg_catalog.=) 'pg_catalog' \
               AND ((l.lanname OPERATOR(pg_catalog.=) 'sql' \
                     AND v.prosrc OPERATOR(pg_catalog.=) 'fmgr_sql_validator') \
                 OR (l.lanname OPERATOR(pg_catalog.=) 'plpgsql' \
                     AND v.prosrc OPERATOR(pg_catalog.=) 'plpgsql_validator' \
                     AND v.probin OPERATOR(pg_catalog.=) '$libdir/plpgsql')))",
            &[&language],
        )
        .await?
        .get(0))
}

// A regular BEFORE UPDATE trigger cannot observe an INSERT or constraint installation.
// Keep every other trigger form on the conservative flush path.
async fn harmless_update_trigger(
    client: &impl GenericClient,
    trigger: &pg_query::protobuf::CreateTrigStmt,
) -> Result<bool, SchemalaneError> {
    if trigger.replace
        || trigger.isconstraint
        || trigger.deferrable
        || trigger.initdeferred
        || trigger.timing != 2
        || trigger.events != 16
        || !trigger.columns.is_empty()
        || trigger.when_clause.is_some()
        || !trigger.transition_rels.is_empty()
        || trigger.constrrel.is_some()
        || trigger.trigname.starts_with("RI_ConstraintTrigger_")
    {
        return Ok(false);
    }
    let Some(relation) = &trigger.relation else {
        return Ok(false);
    };
    let name = if relation.schemaname.is_empty() {
        quote_ident(&relation.relname)
    } else {
        crate::ident::qualified_table(&relation.schemaname, &relation.relname)
    };
    Ok(client.query_one(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c \
         WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1) \
         AND c.relkind OPERATOR(pg_catalog.=) 'r' AND NOT c.relispartition \
         AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i \
         WHERE i.inhparent OPERATOR(pg_catalog.=) c.oid OR i.inhrelid OPERATOR(pg_catalog.=) c.oid))",
        &[&name],
    ).await?.get(0))
}

/// Whether the caller already owns a transaction on this session.
///
/// A flush must not start or finish a transaction the caller owns. A
/// transaction id is not this fact: PostgreSQL assigns one only after the
/// transaction writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CallerTransaction {
    Open,
    None,
}

impl CallerTransaction {
    const fn local_settings(self) -> bool {
        matches!(self, Self::Open)
    }
}

/// Deferral state of one `up_deferred` run.
pub(crate) struct Deferral<'a> {
    pub(crate) policy: DeferPolicy,
    pub(crate) repository: &'a DeferredRepository,
    pub(crate) installed_by: &'a str,
    pub(crate) recording_role: String,
    pub(crate) pending: Vec<DeferredEntry>,
    pub(crate) checksum: Option<i32>,
    pub(crate) held_scripts: HashSet<String>,
    pub(crate) held_entries: Vec<DeferredEntry>,
    /// Entries whose names can be chosen only after the statement's immediate SQL runs.
    pub(crate) awaiting: Option<Awaiting>,
}

pub(crate) struct Awaiting {
    version: String,
    script: String,
    statement_ordinal: i32,
    installed_by: String,
    search_path: String,
    semantic_settings: Vec<String>,
    target_schema: String,
    checksum: Option<i32>,
    creating_table: bool,
    entries: Vec<NewEntry>,
}

struct RecordSite<'a> {
    migration: &'a crate::observer::MigrationInfo,
    statement_sql: &'a str,
    transaction: CallerTransaction,
    held_here: bool,
    statement_ordinal: i32,
    creating_table: bool,
    target_schema: String,
    search_path: String,
    settings: Vec<String>,
}

impl Deferral<'_> {
    pub(crate) async fn release_script(
        &mut self,
        client: &impl GenericClient,
        script: &str,
    ) -> Result<(), SchemalaneError> {
        if self.held_scripts.remove(script) {
            self.held_entries.retain(|entry| entry.script != script);
            self.pending = self
                .repository
                .load(client)
                .await?
                .into_iter()
                .filter(|entry| {
                    entry.status == DeferredStatus::Pending
                        && !self.held_scripts.contains(&entry.script)
                })
                .collect();
        }
        Ok(())
    }

    async fn entries_due(
        &self,
        client: &impl GenericClient,
        node: Option<&NodeEnum>,
    ) -> Result<Vec<DeferredEntry>, SchemalaneError> {
        if self.pending.is_empty() {
            return Ok(Vec::new());
        }
        let unnamed_index = self
            .pending
            .iter()
            .any(|entry| entry.kind.is_index() && entry.created_name().is_none());
        let safe_index = match node {
            Some(NodeEnum::IndexStmt(index)) if !unnamed_index => {
                eligible_index(client, index, self.policy).await?
                    || stable_builtin_brin(client, index, &self.pending).await?
            }
            _ => false,
        };
        let safe_table = match node {
            Some(NodeEnum::CreateStmt(create)) if !unnamed_index && plain_create_table(create) => {
                stable_table_names(client, create, &self.pending).await?
            }
            _ => false,
        };
        let harmless_trigger = match node {
            Some(NodeEnum::CreateTrigStmt(trigger))
                if !unnamed_index
                    && trigger.relation.as_ref().is_some_and(|relation| {
                        !self.pending.iter().any(|entry| {
                            entry.kind.is_index() && entry.created_name() == Some(&relation.relname)
                        })
                    }) =>
            {
                harmless_update_trigger(client, trigger).await?
            }
            _ => false,
        };
        let harmless_comment = if let Some(node @ NodeEnum::CommentStmt(_)) = node {
            !unnamed_index && is_existing_unrelated_constraint(client, node, &self.pending).await?
        } else {
            false
        };
        let builtin_language = match node {
            Some(NodeEnum::CreateFunctionStmt(function)) => {
                builtin_language_validator(client, function_language(function)).await?
            }
            _ => true,
        };
        let selected = match node {
            _ if harmless_trigger || harmless_comment => Vec::new(),
            Some(NodeEnum::CreateFunctionStmt(_)) if !builtin_language => {
                self.pending.iter().collect()
            }
            Some(NodeEnum::IndexStmt(_)) if !safe_index => self.pending.iter().collect(),
            Some(NodeEnum::CreateStmt(_)) if !safe_table => self.pending.iter().collect(),
            Some(NodeEnum::CommentStmt(_) | NodeEnum::DropStmt(_)) if unnamed_index => {
                self.pending.iter().collect()
            }
            Some(NodeEnum::ConstraintsSetStmt(stmt)) if !stmt.deferred => {
                // IMMEDIATE can execute queued user triggers.
                self.pending.iter().collect()
            }
            Some(NodeEnum::AlterTableStmt(alter))
                if !self.policy.foreign_keys && alter_is_deferred_foreign_key_only(alter) =>
            {
                self.pending.iter().collect()
            }
            Some(node) => entries_to_flush(node, &self.pending),
            None => self.pending.iter().collect(),
        };
        let mut due: Vec<_> = selected
            .into_iter()
            .filter(|entry| !entry.kind.is_comment())
            .cloned()
            .collect();
        // Older deferrals can contain partitioned index builds whose child names are not
        // recorded. A name-based shortcut must materialize those builds first.
        if matches!(
            node,
            Some(
                NodeEnum::IndexStmt(_)
                    | NodeEnum::CreateStmt(_)
                    | NodeEnum::CommentStmt(_)
                    | NodeEnum::CreateTrigStmt(_)
                    | NodeEnum::CreateFunctionStmt(_)
                    | NodeEnum::ViewStmt(_)
                    | NodeEnum::DropStmt(_)
            )
        ) && has_partitioned_index_target(client, &index_target_names(&self.pending)).await?
            || due.iter().any(|entry| entry.kind.is_build())
        {
            due.extend(
                self.pending
                    .iter()
                    .filter(|entry| entry.kind.is_build())
                    .cloned(),
            );
        }
        due.sort_unstable_by_key(|entry| entry.seq);
        due.dedup_by_key(|entry| entry.seq);
        Ok(due)
    }

    pub(crate) async fn flush_for(
        &mut self,
        client: &Transaction<'_>,
        node: Option<&NodeEnum>,
        transaction: CallerTransaction,
    ) -> Result<(), SchemalaneError> {
        let due = self.entries_due(client, node).await?;
        // Event triggers can run SQL during migration DDL even if that DDL does
        // not otherwise require a flush, and during the DDL used to flush work.
        // Skip the catalog query for unrelated utility statements so SET TRANSACTION
        // can still run before the transaction acquires a snapshot.
        let migration_ddl = matches!(
            node,
            Some(
                NodeEnum::CreateStmt(_)
                    | NodeEnum::CreateEnumStmt(_)
                    | NodeEnum::CreateFunctionStmt(_)
                    | NodeEnum::ViewStmt(_)
                    | NodeEnum::IndexStmt(_)
                    | NodeEnum::AlterTableStmt(_)
                    | NodeEnum::CommentStmt(_)
                    | NodeEnum::CreateTrigStmt(_)
                    | NodeEnum::RenameStmt(_)
                    | NodeEnum::AlterObjectSchemaStmt(_)
                    | NodeEnum::DropStmt(_)
            )
        );
        self.apply_due_with_transaction(client, due, migration_ddl, transaction)
            .await
    }

    async fn apply_due(
        &mut self,
        client: &impl GenericClient,
        due: Vec<DeferredEntry>,
        migration_ddl: bool,
    ) -> Result<(), SchemalaneError> {
        if !self.pending.is_empty()
            && (!due.is_empty() || migration_ddl)
            && has_event_triggers(client).await?
        {
            return Err(SchemalaneError::Validation(
                "cannot continue deferred migrations while event triggers exist and deferred work is pending".to_owned(),
            ));
        }
        if due.is_empty() {
            return Ok(());
        }
        crate::sql_analysis::ensure_lexical_settings(client).await?;
        let original_path: String = client
            .query_one("SELECT pg_catalog.current_setting('search_path')", &[])
            .await?
            .get(0);
        let original_settings = semantic_settings(client).await?;
        for entry in due {
            if attached_comments(&entry, &self.held_entries).any(|comment| {
                !self
                    .pending
                    .iter()
                    .any(|pending| pending.seq == comment.seq)
            }) {
                return Err(SchemalaneError::Validation(format!(
                    "cannot flush deferred entry {} before replaying its recorded comments",
                    entry.seq
                )));
            }
            validate_lexical_settings(&entry.semantic_settings)?;
            set_semantic_settings(client, &entry.semantic_settings, true).await?;
            set_search_path(client, &entry.search_path, true).await?;
            validate_search_path(client, Some(&entry.search_path), true).await?;
            let started = std::time::Instant::now();
            let resolved = if entry.kind.is_index() {
                if entry.index_started {
                    return Err(SchemalaneError::Validation(format!(
                        "deferred index {} has an unfinished concurrent build; resume apply-deferred before continuing migrations",
                        entry.seq
                    )));
                }
                create_index(client, &entry, false).await?
            } else if entry.kind.is_key_constraint() {
                if entry.index_started {
                    return Err(SchemalaneError::Validation(format!(
                        "deferred constraint {} has an unfinished unique index build; resume apply-deferred before continuing migrations",
                        entry.seq
                    )));
                }
                let name = recorded_key_name(&entry)?.to_owned();
                create_key_index(client, &entry, &name, false).await?;
                promote_key(client, &entry, &name).await?;
                name
            } else if let Some(name) = &entry.resolved_name {
                validate_foreign_key(client, &entry, name).await?;
                name.clone()
            } else {
                create_foreign_key(client, &entry, &entry.sql).await?
            };
            crate::sql_analysis::ensure_lexical_settings(client).await?;
            let elapsed = crate::execute::millis_i32(started.elapsed().as_millis());
            let staged_oid = entry.staged_oid;
            let applied = finish_work(
                client,
                self.repository,
                &Work::new(entry, &self.pending),
                &resolved,
                elapsed,
                true,
                staged_oid,
            )
            .await?;
            self.pending
                .retain(|pending| !applied.iter().any(|entry| entry.seq == pending.seq));
        }
        set_semantic_settings(client, &original_settings, true).await?;
        set_search_path(client, &original_path, true).await?;
        Ok(())
    }

    pub(crate) async fn flush_before_commit(
        &mut self,
        client: &Transaction<'_>,
    ) -> Result<(), SchemalaneError> {
        // A user deferrable trigger already queued for this commit can read any
        // pending index or foreign key. A comment is not required.
        let queued: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger \
                 WHERE tgdeferrable AND NOT tgisinternal AND tgenabled OPERATOR(pg_catalog.<>) 'D')",
                &[],
            )
            .await?
            .get(0);
        if !queued {
            return Ok(());
        }
        let mut due: Vec<_> = self
            .pending
            .iter()
            .filter(|entry| entry.kind.is_build() || entry.kind == DeferredKind::ForeignKey)
            .cloned()
            .collect();
        due.sort_unstable_by_key(|entry| entry.seq);
        due.dedup_by_key(|entry| entry.seq);
        self.apply_due(client, due, false).await
    }

    pub(crate) async fn prepare_comment(
        &mut self,
        client: &impl GenericClient,
        migration: &MigrationInfo,
        statement_index: usize,
        statement: &ParsedSqlStatement,
    ) -> Result<bool, SchemalaneError> {
        if !matches!(
            statement.node.as_ref().and_then(|node| node.node.as_ref()),
            Some(NodeEnum::CommentStmt(_))
        ) {
            return Ok(false);
        }
        let ordinal = i32::try_from(statement_index + 1).unwrap_or(i32::MAX);
        let held: Vec<_> = self
            .held_entries
            .iter()
            .filter(|entry| entry.script == migration.script && entry.statement_ordinal == ordinal)
            .collect();
        let attached =
            classify_comment(client, statement, &migration.script, ordinal, &self.pending).await?;
        if !held.is_empty()
            && (held.len() != 1
                || attached
                    .as_ref()
                    .is_none_or(|(parent, _)| parent.statement_ordinal != held[0].item_ordinal))
        {
            return Err(SchemalaneError::Validation(format!(
                "interrupted deferred comment target changed for {}",
                migration.script
            )));
        }
        let Some((parent, entry)) = attached else {
            return Ok(false);
        };
        if has_event_triggers(client).await? {
            return Err(SchemalaneError::Validation(
                "cannot continue deferred migrations while event triggers exist and deferred work is pending".to_owned(),
            ));
        }
        let origin = Origin {
            version: &migration.version,
            script: &migration.script,
            statement_ordinal: ordinal,
            item_ordinal: parent.statement_ordinal,
            installed_by: self.installed_by,
            search_path: &parent.search_path,
            semantic_settings: &parent.semantic_settings,
            target_schema: &parent.target_schema,
            checksum: self.checksum,
        };
        self.repository.insert(client, &origin, &entry).await?;
        self.refresh_pending(client, &migration.script, ordinal)
            .await?;
        Ok(true)
    }

    async fn refresh_pending(
        &mut self,
        client: &impl GenericClient,
        script: &str,
        statement_ordinal: i32,
    ) -> Result<(), SchemalaneError> {
        self.pending = self
            .repository
            .load(client)
            .await?
            .into_iter()
            .filter(|entry| {
                entry.status == DeferredStatus::Pending
                    && (!self.held_scripts.contains(&entry.script)
                        || (entry.script == script && entry.statement_ordinal <= statement_ordinal))
            })
            .collect();
        Ok(())
    }

    pub(crate) async fn prepare(
        &mut self,
        client: &impl GenericClient,
        migration: &MigrationInfo,
        statement_index: usize,
        statement: &ParsedSqlStatement,
        transaction: CallerTransaction,
    ) -> Result<Prepared, SchemalaneError> {
        self.awaiting = None;
        let node = statement.node.as_ref().and_then(|node| node.node.as_ref());
        let mut classified = classify(statement, self.policy)?;
        let statement_ordinal = i32::try_from(statement_index + 1).unwrap_or(i32::MAX);
        let held_here = self.held_entries.iter().any(|entry| {
            entry.script == migration.script && entry.statement_ordinal == statement_ordinal
        });
        if let Some(NodeEnum::IndexStmt(index)) = node
            && !eligible_index(client, index, self.policy).await?
        {
            if held_here {
                return Err(SchemalaneError::Validation(format!(
                    "interrupted deferred index target changed for {}",
                    migration.script
                )));
            }
            return Ok(Prepared::Run(statement.sql.clone()));
        }
        if classified
            .deferred
            .iter()
            .any(|entry| entry.kind.is_key_constraint())
        {
            let first = &classified.deferred[0];
            let relation = first.relation_schema.as_ref().map_or_else(
                || quote_ident(&first.relation_name),
                |schema| crate::ident::qualified_table(schema, &first.relation_name),
            );
            let target = KeyTarget {
                existing: (!matches!(node, Some(NodeEnum::CreateStmt(_))))
                    .then_some(relation.as_str()),
                defined: node.map_or_default(defined_columns),
            };
            if !keys_still_eligible(client, &classified, target).await? {
                let mut policy = self.policy;
                policy.primary_keys = false;
                policy.unique_constraints = false;
                classified = classify(statement, policy)?;
            }
        }
        if classified.deferred.is_empty() {
            if held_here {
                return Err(SchemalaneError::Validation(format!(
                    "deferral policy changed for interrupted migration {}",
                    migration.script
                )));
            }
            return Ok(Prepared::Run(statement.sql.clone()));
        }
        let recording_role_active: bool = client
            .query_one(
                "SELECT current_user::pg_catalog.text OPERATOR(pg_catalog.=) $1",
                &[&self.recording_role],
            )
            .await?
            .get(0);
        if !recording_role_active || has_event_triggers(client).await? {
            if held_here {
                return Err(SchemalaneError::Validation(format!(
                    "the current role or event triggers prevent resuming deferred migration {}",
                    migration.script
                )));
            }
            return Ok(Prepared::Run(statement.sql.clone()));
        }
        let is_create_table = matches!(node, Some(NodeEnum::CreateStmt(_)));
        let first = &classified.deferred[0];
        let relation = first.relation_schema.as_ref().map_or_else(
            || quote_ident(&first.relation_name),
            |schema| crate::ident::qualified_table(schema, &first.relation_name),
        );
        validate_search_path(client, None, transaction.local_settings()).await?;
        let context = client
            .query_one(
                "SELECT CASE WHEN $3 THEN COALESCE($2, pg_catalog.current_schema()::pg_catalog.text) ELSE \
                 (SELECT n.nspname::pg_catalog.text FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace \
                 WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)) END, \
                 pg_catalog.array_to_string(ARRAY(SELECT pg_catalog.quote_ident(visible_schema) \
                 FROM pg_catalog.unnest(pg_catalog.current_schemas(false)) AS visible_schema), ', '), \
                 (SELECT c.relkind::pg_catalog.text FROM pg_catalog.pg_class c WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1))",
                &[&relation, &first.relation_schema, &is_create_table],
            )
            .await?;
        let target_schema: Option<String> = context.get(0);
        let relation_kind: Option<String> = context.get(2);
        let partitioned_only_index = matches!(node, Some(NodeEnum::IndexStmt(index)) if index.relation.as_ref().is_some_and(|relation| !relation.inh))
            && relation_kind.as_deref() == Some("p");
        // An ONLY index on a partitioned parent can remain invalid until child
        // indexes are attached, so it must execute in migration order.
        if first.kind.is_index()
            && (relation_kind.as_deref() == Some("m") || partitioned_only_index)
        {
            if held_here {
                return Err(SchemalaneError::Validation(format!(
                    "interrupted deferred index target changed for {}",
                    migration.script
                )));
            }
            return Ok(Prepared::Run(statement.sql.clone()));
        }
        let Some(target_schema) = target_schema.filter(|schema| !schema.starts_with("pg_temp_"))
        else {
            if held_here {
                return Err(SchemalaneError::Validation(format!(
                    "interrupted deferred target changed for {}",
                    migration.script
                )));
            }
            return Ok(Prepared::Run(statement.sql.clone()));
        };
        let search_path: String = context.get(1);
        validate_search_path(client, Some(&search_path), transaction.local_settings()).await?;
        // A key that plain PostgreSQL would reject is executed now, inside this
        // migration. Deferring it would commit the earlier statements and fail
        // only when the key is built.
        if key_conflicts_with_catalog(client, &classified, &target_schema).await? {
            if held_here {
                return Err(SchemalaneError::Validation(format!(
                    "interrupted deferred key target changed for {}",
                    migration.script
                )));
            }
            return Ok(Prepared::Run(statement.sql.clone()));
        }
        let settings = semantic_settings(client).await?;
        self.record_deferred(
            client,
            classified,
            RecordSite {
                migration,
                statement_sql: &statement.sql,
                transaction,
                held_here,
                statement_ordinal,
                creating_table: is_create_table,
                target_schema,
                search_path,
                settings,
            },
        )
        .await
    }

    async fn record_deferred(
        &mut self,
        client: &impl GenericClient,
        mut classified: Classified,
        site: RecordSite<'_>,
    ) -> Result<Prepared, SchemalaneError> {
        let skip = (site.migration.script.as_str(), site.statement_ordinal);
        if classified.run.is_some() {
            if site.transaction == CallerTransaction::None {
                if site.held_here {
                    return Err(interrupted(site.migration));
                }
                return Ok(Prepared::Run(site.statement_sql.to_owned()));
            }
            let namespace =
                load_namespace(client, &site.target_schema, &self.pending, Some(skip)).await?;
            if explicit_name_taken(&classified.deferred, &namespace) {
                return Ok(Prepared::Run(site.statement_sql.to_owned()));
            }
            // Bind references before the immediate SQL can change search_path.
            // Name allocation still happens after that SQL, in commit_awaiting.
            for entry in &mut classified.deferred {
                if !bind_entry_relations(client, entry, &site.target_schema, site.creating_table)
                    .await?
                {
                    if site.held_here {
                        return Err(interrupted(site.migration));
                    }
                    return Ok(Prepared::Run(site.statement_sql.to_owned()));
                }
            }
            let Some(sql) = classified.run else {
                return Ok(Prepared::Run(site.statement_sql.to_owned()));
            };
            self.awaiting = Some(Awaiting {
                version: site.migration.version.clone(),
                script: site.migration.script.clone(),
                statement_ordinal: site.statement_ordinal,
                installed_by: self.installed_by.to_owned(),
                search_path: site.search_path,
                semantic_settings: site.settings,
                target_schema: site.target_schema,
                checksum: self.checksum,
                creating_table: site.creating_table,
                entries: classified.deferred,
            });
            return Ok(Prepared::Run(sql));
        }
        if !self
            .name_and_bind(
                client,
                &mut classified.deferred,
                &site.target_schema,
                skip,
                site.held_here,
                site.migration,
                site.transaction,
            )
            .await?
        {
            return Ok(Prepared::Run(site.statement_sql.to_owned()));
        }
        for (item, entry) in classified.deferred.iter().enumerate() {
            let origin = Origin {
                version: &site.migration.version,
                script: &site.migration.script,
                statement_ordinal: site.statement_ordinal,
                item_ordinal: i32::try_from(item).unwrap_or(i32::MAX),
                installed_by: self.installed_by,
                search_path: &site.search_path,
                semantic_settings: &site.settings,
                target_schema: &site.target_schema,
                checksum: self.checksum,
            };
            self.repository.insert(client, &origin, entry).await?;
        }
        self.refresh_pending(client, &site.migration.script, site.statement_ordinal)
            .await?;
        Ok(Prepared::Deferred)
    }

    /// Names deferred entries, then binds relations and writes the name into SQL.
    ///
    /// Returns false when the statement must run unchanged.
    #[allow(clippy::too_many_arguments)] // Transaction ownership travels with the naming arguments.
    async fn name_and_bind(
        &mut self,
        client: &impl GenericClient,
        entries: &mut [NewEntry],
        target_schema: &str,
        skip: (&str, i32),
        held_here: bool,
        migration: &crate::observer::MigrationInfo,
        transaction: CallerTransaction,
    ) -> Result<bool, SchemalaneError> {
        if unnamed_pending(&self.pending, target_schema, skip) {
            if held_here {
                return Err(interrupted(migration));
            }
            self.flush_inline_fallback(client, transaction).await?;
            return Ok(false);
        }
        let mut namespace =
            load_namespace(client, target_schema, &self.pending, Some(skip)).await?;
        for entry in entries.iter_mut() {
            match name_entry(client, &mut namespace, target_schema, entry).await? {
                NameOutcome::Named => {}
                NameOutcome::Collision | NameOutcome::Unknown => {
                    if held_here {
                        return Err(interrupted(migration));
                    }
                    self.flush_inline_fallback(client, transaction).await?;
                    return Ok(false);
                }
            }
        }
        for entry in entries.iter_mut() {
            if !bind_entry_relations(client, entry, target_schema, false).await? {
                if held_here {
                    return Err(interrupted(migration));
                }
                self.flush_inline_fallback(client, transaction).await?;
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn flush_inline_fallback(
        &mut self,
        client: &impl GenericClient,
        transaction: CallerTransaction,
    ) -> Result<(), SchemalaneError> {
        let due = self
            .pending
            .iter()
            .filter(|entry| entry.kind.is_build() || entry.kind == DeferredKind::ForeignKey)
            .cloned()
            .collect();
        self.apply_due_with_transaction(client, due, true, transaction)
            .await
    }

    async fn flush_schema(
        &mut self,
        client: &impl GenericClient,
        schema: &str,
        transaction: CallerTransaction,
    ) -> Result<(), SchemalaneError> {
        let due = self
            .pending
            .iter()
            .filter(|entry| {
                entry.target_schema == schema
                    && (entry.kind.is_build() || entry.kind == DeferredKind::ForeignKey)
            })
            .cloned()
            .collect();
        // Restoring an entry uses transaction-local settings. When the caller
        // owns no transaction, open one for that restore and for the flush.
        self.apply_due_with_transaction(client, due, true, transaction)
            .await
    }

    async fn apply_due_with_transaction(
        &mut self,
        client: &impl GenericClient,
        due: Vec<DeferredEntry>,
        migration_ddl: bool,
        transaction: CallerTransaction,
    ) -> Result<(), SchemalaneError> {
        if transaction == CallerTransaction::Open || due.is_empty() {
            return self.apply_due(client, due, migration_ddl).await;
        }
        client.batch_execute("BEGIN").await?;
        let result = self.apply_due(client, due, migration_ddl).await;
        if result.is_ok() {
            client.batch_execute("COMMIT").await?;
        } else {
            client.batch_execute("ROLLBACK").await?;
        }
        result
    }

    pub(crate) async fn commit_awaiting(
        &mut self,
        client: &impl GenericClient,
        transaction: CallerTransaction,
    ) -> Result<(), SchemalaneError> {
        let Some(awaiting) = self.awaiting.take() else {
            return Ok(());
        };
        let skip = (awaiting.script.as_str(), awaiting.statement_ordinal);
        if unnamed_pending(&self.pending, &awaiting.target_schema, skip) {
            self.flush_schema(client, &awaiting.target_schema, transaction)
                .await?;
        }
        let mut namespace =
            load_namespace(client, &awaiting.target_schema, &self.pending, Some(skip)).await?;
        let mut recorded = Vec::new();
        for (item, mut entry) in awaiting.entries.into_iter().enumerate() {
            let outcome =
                name_entry(client, &mut namespace, &awaiting.target_schema, &mut entry).await?;
            if outcome != NameOutcome::Named {
                if !recorded.is_empty() {
                    self.refresh_pending(client, &awaiting.script, awaiting.statement_ordinal)
                        .await?;
                    let due: Vec<_> = self
                        .pending
                        .iter()
                        .filter(|pending| {
                            pending.script == awaiting.script
                                && pending.statement_ordinal == awaiting.statement_ordinal
                                && (pending.kind.is_build()
                                    || pending.kind == DeferredKind::ForeignKey)
                        })
                        .cloned()
                        .collect();
                    self.apply_due_with_transaction(client, due, true, transaction)
                        .await?;
                    recorded.clear();
                }
                let sql = entry.sql.clone();
                client.batch_execute(&sql).await?;
                if outcome == NameOutcome::Collision {
                    return Err(SchemalaneError::Internal(
                        "a deferred name collision was accepted by the database".into(),
                    ));
                }
                namespace =
                    load_namespace(client, &awaiting.target_schema, &self.pending, Some(skip))
                        .await?;
                for saved in &recorded {
                    reserve_entry(&mut namespace, saved);
                }
                continue;
            }
            if !bind_entry_relations(
                client,
                &mut entry,
                &awaiting.target_schema,
                awaiting.creating_table,
            )
            .await?
            {
                client.batch_execute(&entry.sql).await?;
                return Err(SchemalaneError::Internal(
                    "an unresolved deferred reference was accepted by the database".into(),
                ));
            }
            let origin = Origin {
                version: &awaiting.version,
                script: &awaiting.script,
                statement_ordinal: awaiting.statement_ordinal,
                item_ordinal: i32::try_from(item).unwrap_or(i32::MAX),
                installed_by: &awaiting.installed_by,
                search_path: &awaiting.search_path,
                semantic_settings: &awaiting.semantic_settings,
                target_schema: &awaiting.target_schema,
                checksum: awaiting.checksum,
            };
            self.repository.insert(client, &origin, &entry).await?;
            recorded.push(entry);
        }
        self.refresh_pending(client, &awaiting.script, awaiting.statement_ordinal)
            .await
    }
}

// Bind relation names while the migration's original search path still describes
// the same namespace. A later schema creation must not redirect deferred DDL.
async fn bind_entry_relations(
    client: &impl GenericClient,
    entry: &mut super::classify::NewEntry,
    target_schema: &str,
    creating_table: bool,
) -> Result<bool, SchemalaneError> {
    let mut node = parse_statement(&entry.sql)?;
    match &mut node {
        NodeEnum::IndexStmt(index) => {
            if let Some(relation) = index.relation.as_mut() {
                target_schema.clone_into(&mut relation.schemaname);
            }
        }
        NodeEnum::AlterTableStmt(alter) => {
            if let Some(relation) = alter.relation.as_mut() {
                target_schema.clone_into(&mut relation.schemaname);
            }
            for cmd in &mut alter.cmds {
                let Some(NodeEnum::AlterTableCmd(cmd)) = cmd.node.as_mut() else {
                    continue;
                };
                let Some(NodeEnum::Constraint(constraint)) =
                    cmd.def.as_mut().and_then(|node| node.node.as_mut())
                else {
                    continue;
                };
                let Some(reference) = constraint.pktable.as_mut() else {
                    continue;
                };
                let relation = if reference.schemaname.is_empty() {
                    quote_ident(&reference.relname)
                } else {
                    crate::ident::qualified_table(&reference.schemaname, &reference.relname)
                };
                let self_reference = creating_table
                    && reference.relname == entry.relation_name
                    && (reference.schemaname.is_empty() || reference.schemaname == target_schema);
                let row = client.query_opt(
                    "SELECT n.nspname::pg_catalog.text FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)",
                    &[&relation],
                ).await?;
                let resolved = row.map(|row| row.get::<_, String>(0));
                let schema = if self_reference && !reference.schemaname.is_empty() {
                    target_schema.to_owned()
                } else if self_reference {
                    let path: Vec<String> = client
                        .query_one(
                            "SELECT pg_catalog.current_schemas(true)::pg_catalog.text[]",
                            &[],
                        )
                        .await?
                        .get(0);
                    let target_pos = path.iter().position(|schema| schema == target_schema);
                    let resolved_pos = resolved
                        .as_ref()
                        .and_then(|schema| path.iter().position(|candidate| candidate == schema));
                    if target_pos
                        .is_some_and(|target| resolved_pos.is_none_or(|existing| target < existing))
                    {
                        target_schema.to_owned()
                    } else if let Some(schema) = resolved {
                        schema
                    } else {
                        return Ok(false);
                    }
                } else if let Some(schema) = resolved {
                    schema
                } else {
                    return Ok(false);
                };
                reference.schemaname = schema;
            }
        }
        _ => {
            return Err(SchemalaneError::Internal(
                "unexpected deferred statement".to_owned(),
            ));
        }
    }
    // A generated index name stays in `object_name` only. Writing it into the
    // stored statement makes that name look explicit when it equals another
    // identifier from the statement, such as the schema.
    if !matches!(node, NodeEnum::IndexStmt(_)) {
        apply_recorded_name(&mut node, entry.object_name.as_deref());
    }
    entry.sql = deparse(&node)?;
    Ok(true)
}

fn apply_recorded_name(node: &mut NodeEnum, name: Option<&str>) {
    let Some(name) = name else {
        return;
    };
    match node {
        NodeEnum::IndexStmt(index) if index.idxname.is_empty() => {
            name.clone_into(&mut index.idxname);
        }
        NodeEnum::AlterTableStmt(alter) => {
            for cmd in &mut alter.cmds {
                if let Some(NodeEnum::AlterTableCmd(cmd)) = cmd.node.as_mut()
                    && let Some(NodeEnum::Constraint(constraint)) =
                        cmd.def.as_mut().and_then(|node| node.node.as_mut())
                    && constraint.conname.is_empty()
                {
                    name.clone_into(&mut constraint.conname);
                }
            }
        }
        _ => {}
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NameOutcome {
    Named,
    Collision,
    Unknown,
}

fn interrupted(migration: &crate::observer::MigrationInfo) -> SchemalaneError {
    SchemalaneError::Validation(format!(
        "interrupted deferred reference changed for {}",
        migration.script
    ))
}

async fn utf8_server(client: &impl GenericClient) -> Result<bool, SchemalaneError> {
    let row = client
        .query_one(
            "SELECT pg_catalog.current_setting('server_encoding'), \
             pg_catalog.current_setting('max_identifier_length') OPERATOR(pg_catalog.=) '63'",
            &[],
        )
        .await?;
    let encoding: &str = row.get(0);
    let standard_name_length: bool = row.get(1);
    Ok(standard_name_length && generated_names_match_server(encoding))
}

fn unnamed_pending(pending: &[DeferredEntry], schema: &str, skip: (&str, i32)) -> bool {
    pending.iter().any(|entry| {
        entry.target_schema == schema
            && entry.object_name.is_none()
            && (entry.kind.is_build() || entry.kind == DeferredKind::ForeignKey)
            && !(entry.script == skip.0 && entry.statement_ordinal == skip.1)
    })
}

fn explicit_name_taken(entries: &[NewEntry], namespace: &Namespace) -> bool {
    entries.iter().any(|entry| {
        entry.object_name.as_deref().is_some_and(|name| {
            if entry.kind.is_index() {
                namespace.has_relation(name)
            } else if entry.kind.is_key_constraint() {
                namespace.has_relation(name) || namespace.has_constraint(&entry.relation_name, name)
            } else {
                entry.kind == DeferredKind::ForeignKey
                    && namespace.has_constraint(&entry.relation_name, name)
            }
        })
    })
}

fn reserve_entry(namespace: &mut Namespace, entry: &NewEntry) {
    let Some(name) = entry.object_name.as_deref() else {
        return;
    };
    reserve_name(namespace, entry.kind, &entry.relation_name, name);
}

/// A key's backing index is a relation, and the key is a constraint of its table.
fn reserve_name(namespace: &mut Namespace, kind: DeferredKind, relation: &str, name: &str) {
    if kind.is_index() || kind.is_key_constraint() {
        namespace.reserve_relation(name);
    }
    if kind == DeferredKind::ForeignKey || kind.is_key_constraint() {
        namespace.reserve_constraint(Some(relation), name);
    }
}

async fn load_namespace(
    client: &impl GenericClient,
    schema: &str,
    pending: &[DeferredEntry],
    skip: Option<(&str, i32)>,
) -> Result<Namespace, SchemalaneError> {
    let mut namespace = Namespace::default();
    for row in client
        .query(
            "SELECT c.relname::pg_catalog.text FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace \
             WHERE n.nspname OPERATOR(pg_catalog.=) $1",
            &[&schema],
        )
        .await?
    {
        namespace.reserve_relation(&row.get::<_, String>(0));
    }
    for row in client
        .query(
            "SELECT k.conname::pg_catalog.text, c.relname::pg_catalog.text \
             FROM pg_catalog.pg_constraint k \
             JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) k.connamespace \
             LEFT JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) k.conrelid \
             WHERE n.nspname OPERATOR(pg_catalog.=) $1",
            &[&schema],
        )
        .await?
    {
        let relation: Option<String> = row.get(1);
        namespace.reserve_constraint(relation.as_deref(), &row.get::<_, String>(0));
    }
    reserve_pending_names(&mut namespace, schema, pending, skip);
    Ok(namespace)
}

fn reserve_pending_names(
    namespace: &mut Namespace,
    schema: &str,
    pending: &[DeferredEntry],
    skip: Option<(&str, i32)>,
) {
    for entry in pending {
        if entry.target_schema != schema {
            continue;
        }
        if skip.is_some_and(|(script, ordinal)| {
            entry.script == script && entry.statement_ordinal == ordinal
        }) {
            continue;
        }
        let Some(name) = entry.created_name() else {
            continue;
        };
        reserve_name(namespace, entry.kind, &entry.relation_name, name);
    }
}

fn index_columns(index: &pg_query::protobuf::IndexStmt) -> Option<Vec<String>> {
    let mut columns = Vec::new();
    for node in index
        .index_params
        .iter()
        .chain(&index.index_including_params)
    {
        let NodeEnum::IndexElem(column) = node.node.as_ref()? else {
            return None;
        };
        columns.push(IndexNameColumn {
            indexcolname: &column.indexcolname,
            name: &column.name,
        });
    }
    index_column_names(&columns)
}

fn index_columns_from_sql(sql: &str) -> Result<Option<Vec<String>>, SchemalaneError> {
    let NodeEnum::IndexStmt(index) = parse_statement(sql)? else {
        return Ok(None);
    };
    Ok(index_columns(&index))
}

fn fk_columns(sql: &str) -> Result<Option<Vec<String>>, SchemalaneError> {
    let NodeEnum::AlterTableStmt(alter) = parse_statement(sql)? else {
        return Ok(None);
    };
    for cmd in alter.cmds {
        let Some(NodeEnum::AlterTableCmd(cmd)) = cmd.node else {
            continue;
        };
        let Some(NodeEnum::Constraint(constraint)) = cmd.def.and_then(|node| node.node) else {
            continue;
        };
        if constraint.contype != ConstrType::ConstrForeign as i32 {
            continue;
        }
        let mut columns = Vec::new();
        for attr in constraint.fk_attrs {
            let Some(NodeEnum::String(value)) = attr.node else {
                return Ok(None);
            };
            if value.sval.is_empty() {
                return Ok(None);
            }
            columns.push(value.sval);
        }
        if columns.is_empty() {
            return Ok(None);
        }
        return Ok(Some(columns));
    }
    Ok(None)
}

async fn name_entry(
    client: &impl GenericClient,
    namespace: &mut Namespace,
    schema: &str,
    entry: &mut NewEntry,
) -> Result<NameOutcome, SchemalaneError> {
    if let Some(name) = entry.object_name.clone() {
        let decision = if entry.kind.is_index() {
            namespace.claim_relation(&name)
        } else if entry.kind == DeferredKind::ForeignKey {
            namespace.claim_constraint(&entry.relation_name, &name)
        } else if entry.kind.is_key_constraint() {
            namespace.claim_key(&entry.relation_name, &name)
        } else {
            NameDecision::Unknown
        };
        return Ok(match decision {
            NameDecision::Assigned(_) => NameOutcome::Named,
            NameDecision::Taken => NameOutcome::Collision,
            NameDecision::Unknown => NameOutcome::Unknown,
        });
    }
    // Another role that can CREATE in this schema can take the predicted name
    // before replay. Run the original statement instead of recording a pin.
    if !schema_trusted_for_pinning(client, schema).await? {
        return Ok(NameOutcome::Unknown);
    }
    if !utf8_server(client).await? {
        return Ok(NameOutcome::Unknown);
    }
    if entry.kind.is_index() {
        let Some(columns) = index_columns_from_sql(&entry.sql)? else {
            return Ok(NameOutcome::Unknown);
        };
        return Ok(assign(
            namespace.allocate_index(&entry.relation_name, &columns),
            entry,
        ));
    }
    if entry.kind != DeferredKind::ForeignKey && !entry.kind.is_key_constraint() {
        return Ok(NameOutcome::Unknown);
    }
    let ordinary = client
        .query_opt(
            "SELECT c.relkind::pg_catalog.text OPERATOR(pg_catalog.=) 'r' AND NOT c.relispartition \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace \
             WHERE n.nspname OPERATOR(pg_catalog.=) $1 AND c.relname OPERATOR(pg_catalog.=) $2",
            &[&schema, &entry.relation_name],
        )
        .await?;
    if !ordinary.is_some_and(|row| row.get::<_, bool>(0)) {
        return Ok(NameOutcome::Unknown);
    }
    if entry.kind.is_key_constraint() {
        // PostgreSQL names a key from the table and its index column labels, INCLUDE
        // columns last. A primary key ignores the column list.
        let primary = entry.kind == DeferredKind::PrimaryKey;
        let columns = if primary {
            Vec::new()
        } else {
            let constraint = constraint_of(&entry.sql)?;
            let Some(columns) = constraint
                .keys
                .iter()
                .chain(&constraint.including)
                .map(|node| {
                    key_name(node).map(|name| IndexNameColumn {
                        indexcolname: "",
                        name,
                    })
                })
                .collect::<Option<Vec<_>>>()
                .and_then(|columns| index_column_names(&columns))
            else {
                return Ok(NameOutcome::Unknown);
            };
            columns
        };
        return Ok(assign(
            namespace.allocate_key(&entry.relation_name, primary, &columns),
            entry,
        ));
    }
    let Some(columns) = fk_columns(&entry.sql)? else {
        return Ok(NameOutcome::Unknown);
    };
    Ok(assign(
        namespace.allocate_foreign_key(&entry.relation_name, &columns),
        entry,
    ))
}

fn assign(decision: NameDecision, entry: &mut NewEntry) -> NameOutcome {
    match decision {
        NameDecision::Assigned(name) => {
            entry.object_name = Some(name);
            NameOutcome::Named
        }
        NameDecision::Taken => NameOutcome::Collision,
        NameDecision::Unknown => NameOutcome::Unknown,
    }
}

fn relation_expression(entry: &DeferredEntry) -> String {
    crate::ident::qualified_table(&entry.target_schema, &entry.relation_name)
}

const SEMANTIC_SETTINGS: &[&str] = &[
    "DateStyle",
    "IntervalStyle",
    "TimeZone",
    "standard_conforming_strings",
    "backslash_quote",
    "default_text_search_config",
    "xmloption",
];

fn validate_lexical_settings(settings: &[String]) -> Result<(), SchemalaneError> {
    if settings.len() != SEMANTIC_SETTINGS.len()
        || settings[3] != "on"
        || settings[4] != "safe_encoding"
    {
        return Err(SchemalaneError::Validation(
            "unsupported deferred SQL lexical settings".to_owned(),
        ));
    }
    Ok(())
}

async fn semantic_settings(client: &impl GenericClient) -> Result<Vec<String>, SchemalaneError> {
    let mut settings = Vec::with_capacity(SEMANTIC_SETTINGS.len());
    for name in SEMANTIC_SETTINGS {
        settings.push(
            client
                .query_one("SELECT pg_catalog.current_setting($1)", &[name])
                .await?
                .get(0),
        );
    }
    Ok(settings)
}

async fn set_semantic_settings(
    client: &impl GenericClient,
    settings: &[String],
    local: bool,
) -> Result<(), SchemalaneError> {
    if settings.len() != SEMANTIC_SETTINGS.len() {
        return Err(SchemalaneError::Validation(
            "invalid deferred semantic settings".to_owned(),
        ));
    }
    for (name, value) in SEMANTIC_SETTINGS.iter().zip(settings) {
        client
            .execute(
                "SELECT pg_catalog.set_config($1, $2, $3)",
                &[name, value, &local],
            )
            .await?;
    }
    Ok(())
}

pub(crate) async fn use_entry_context(
    client: &impl GenericClient,
    entry: &DeferredEntry,
) -> Result<(), SchemalaneError> {
    crate::sql_analysis::ensure_lexical_settings(client).await?;
    validate_lexical_settings(&entry.semantic_settings)?;
    set_semantic_settings(client, &entry.semantic_settings, false).await?;
    set_search_path(client, &entry.search_path, false).await?;
    validate_search_path(client, Some(&entry.search_path), false).await
}

/// Owner is acceptable and no other non-superuser role can CREATE in `schema`.
///
/// The privilege test matches [`validate_search_path`]. A missing schema, or a
/// temporary schema other than this session's, is not trusted.
async fn schema_trusted_for_pinning(
    client: &impl GenericClient,
    schema: &str,
) -> Result<bool, SchemalaneError> {
    let trusted: Option<bool> = client
        .query_opt(
            "SELECT NOT (n.nspname::pg_catalog.text OPERATOR(pg_catalog.~~) 'pg_temp%'
                         AND n.oid OPERATOR(pg_catalog.<>) pg_catalog.pg_my_temp_schema())
             AND (owner_role.rolsuper OR n.nspowner OPERATOR(pg_catalog.=) runner.oid
                 OR (owner_role.rolname OPERATOR(pg_catalog.=) 'pg_database_owner'
                     AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_database d
                         JOIN pg_catalog.pg_roles db_owner
                           ON db_owner.oid OPERATOR(pg_catalog.=) d.datdba
                         WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database()
                         AND (db_owner.oid OPERATOR(pg_catalog.=) runner.oid OR db_owner.rolsuper)
                     )))
             AND NOT EXISTS (
                 SELECT 1 FROM pg_catalog.aclexplode(
                     COALESCE(n.nspacl, pg_catalog.acldefault('n', n.nspowner))
                 ) a
                 WHERE a.privilege_type OPERATOR(pg_catalog.=) 'CREATE'
                 AND a.grantee OPERATOR(pg_catalog.<>) n.nspowner
                 AND a.grantee OPERATOR(pg_catalog.<>) runner.oid
                 AND NOT EXISTS (
                     SELECT 1 FROM pg_catalog.pg_roles grantee
                     WHERE grantee.oid OPERATOR(pg_catalog.=) a.grantee AND grantee.rolsuper
                 )
             )
             AND NOT EXISTS (
                 SELECT 1 FROM pg_catalog.pg_roles r WHERE NOT r.rolsuper
                 AND r.oid OPERATOR(pg_catalog.<>) n.nspowner
                 AND r.oid OPERATOR(pg_catalog.<>) runner.oid
                 AND (pg_catalog.has_schema_privilege(r.oid, n.oid, 'CREATE')
                      OR pg_catalog.has_schema_privilege(r.oid, n.oid, 'CREATE WITH GRANT OPTION'))
             )
             FROM pg_catalog.pg_namespace n
             JOIN pg_catalog.pg_roles owner_role ON owner_role.oid OPERATOR(pg_catalog.=) n.nspowner
             JOIN pg_catalog.pg_roles runner ON runner.rolname OPERATOR(pg_catalog.=) current_user
             WHERE n.nspname OPERATOR(pg_catalog.=) $1",
            &[&schema],
        )
        .await?
        .map(|row| row.get(0));
    Ok(trusted == Some(true))
}

async fn validate_search_path(
    client: &impl GenericClient,
    expected: Option<&str>,
    local: bool,
) -> Result<(), SchemalaneError> {
    // Capture both visibility lists before switching paths; recomputing them
    // afterwards would validate the catalog path instead of the candidate.
    let context = client.query_one(
        "SELECT pg_catalog.current_setting('search_path'), pg_catalog.current_schemas(false)::pg_catalog.text[], pg_catalog.current_schemas(true)::pg_catalog.text[]",
        &[],
    ).await?;
    let path: String = context.get(0);
    let explicit: Vec<String> = context.get(1);
    let visible: Vec<String> = context.get(2);
    set_search_path(client, "pg_catalog, pg_temp", local).await?;
    let result = client.query_one(
        "SELECT pg_catalog.array_to_string(ARRAY(SELECT pg_catalog.quote_ident(s) FROM pg_catalog.unnest($1::pg_catalog.text[]) s), ', '), \
         (SELECT n.nspname::pg_catalog.text FROM pg_catalog.unnest($2::pg_catalog.text[]) p(name) \
          JOIN pg_catalog.pg_namespace n ON n.nspname OPERATOR(pg_catalog.=) p.name \
          JOIN pg_catalog.pg_roles owner_role ON owner_role.oid OPERATOR(pg_catalog.=) n.nspowner \
          WHERE n.oid OPERATOR(pg_catalog.<>) pg_catalog.pg_my_temp_schema() AND ( \
            NOT (owner_role.rolsuper OR n.nspowner OPERATOR(pg_catalog.=) (SELECT oid FROM pg_catalog.pg_roles WHERE rolname OPERATOR(pg_catalog.=) current_user) \
              OR (owner_role.rolname OPERATOR(pg_catalog.=) 'pg_database_owner' AND EXISTS (SELECT 1 FROM pg_catalog.pg_database d JOIN pg_catalog.pg_roles db_owner ON db_owner.oid OPERATOR(pg_catalog.=) d.datdba WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database() AND (db_owner.rolname OPERATOR(pg_catalog.=) current_user OR db_owner.rolsuper)))) \
            OR EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(n.nspacl, pg_catalog.acldefault('n', n.nspowner))) a \
              WHERE a.privilege_type OPERATOR(pg_catalog.=) 'CREATE' AND a.grantee OPERATOR(pg_catalog.<>) n.nspowner \
              AND a.grantee OPERATOR(pg_catalog.<>) (SELECT oid FROM pg_catalog.pg_roles WHERE rolname OPERATOR(pg_catalog.=) current_user) \
              AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles grantee WHERE grantee.oid OPERATOR(pg_catalog.=) a.grantee AND grantee.rolsuper)) \
            OR EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE NOT r.rolsuper AND r.oid OPERATOR(pg_catalog.<>) n.nspowner \
              AND r.rolname OPERATOR(pg_catalog.<>) current_user AND (pg_catalog.has_schema_privilege(r.oid, n.oid, 'CREATE') \
                OR pg_catalog.has_schema_privilege(r.oid, n.oid, 'CREATE WITH GRANT OPTION')))) LIMIT 1)",
        &[&explicit, &visible],
    ).await;
    set_search_path(client, &path, local).await?;
    let row = result?;
    let actual: String = row.get(0);
    if expected.is_some_and(|expected| expected != actual) {
        return Err(SchemalaneError::Validation(
            "deferred search path no longer resolves to the recorded schemas".to_owned(),
        ));
    }
    if let Some(schema) = row.get::<_, Option<String>>(1) {
        return Err(SchemalaneError::Validation(format!(
            "schema {schema} is not trusted for deferred search path (check owner and CREATE privileges)"
        )));
    }
    Ok(())
}

async fn set_search_path(
    client: &impl GenericClient,
    path: &str,
    local: bool,
) -> Result<(), SchemalaneError> {
    client
        .execute(
            "SELECT pg_catalog.set_config('search_path', $1, $2)",
            &[&path, &local],
        )
        .await?;
    Ok(())
}

fn parse_statement(sql: &str) -> Result<NodeEnum, SchemalaneError> {
    let parsed = pg_query::parse(sql, 0).map_err(|error| {
        SchemalaneError::Internal(format!("deferred statement does not parse: {error}"))
    })?;
    if parsed.protobuf.stmts.len() != 1 {
        return Err(SchemalaneError::Validation(
            "deferred SQL must contain exactly one statement".to_owned(),
        ));
    }
    parsed
        .protobuf
        .stmts
        .into_iter()
        .next()
        .and_then(|raw| raw.stmt)
        .and_then(|node| node.node)
        .ok_or_else(|| SchemalaneError::Internal("deferred statement is empty".to_owned()))
}

fn deparse(node: &NodeEnum) -> Result<String, SchemalaneError> {
    node.deparse(pg_query::DeparseOptions::default())
        .map_err(|error| {
            SchemalaneError::Internal(format!("failed to deparse a deferred statement: {error}"))
        })
}

/// Check a persisted entry against its migration, allowing only the schema
/// qualification added when it was recorded.
pub(crate) fn matches_origin(
    entry: &DeferredEntry,
    migration: &crate::discovery::DiscoveredMigration,
) -> Result<bool, SchemalaneError> {
    validate_lexical_settings(&entry.semantic_settings)?;
    let crate::discovery::MigrationSource::SqlFile { content, .. } = &migration.source else {
        return Ok(false);
    };
    let Some(statement_index) = entry
        .statement_ordinal
        .checked_sub(1)
        .and_then(|n| usize::try_from(n).ok())
    else {
        return Ok(false);
    };
    let Some(item_index) = usize::try_from(entry.item_ordinal).ok() else {
        return Ok(false);
    };
    let statements = crate::sql_analysis::parse_sql_migration(content)?;
    let Some(statement) = statements.get(statement_index) else {
        return Ok(false);
    };
    if entry.kind.is_comment() {
        return Ok(entry.version == migration.version_text
            && super::comments::matches_source(entry, statement));
    }
    // Historical sidecars were recorded without primary-key or unique-constraint deferral.
    // Trying that policy first keeps their item ordinals. A sidecar recorded with those
    // flags matches only the wider policy. If both match, they must describe one entry.
    let historical = DeferPolicy::default().with_unique_indexes(true);
    let widest = historical
        .with_primary_keys(true)
        .with_unique_constraints(true);
    let historical_match = recorded_origin_matches(
        entry,
        statement,
        historical,
        item_index,
        &migration.version_text,
    )?;
    let widest_match = recorded_origin_matches(
        entry,
        statement,
        widest,
        item_index,
        &migration.version_text,
    )?;
    if historical_match && widest_match {
        return Ok(origin_fingerprint(statement, historical, item_index)?
            == origin_fingerprint(statement, widest, item_index)?);
    }
    Ok(historical_match || widest_match)
}

fn origin_fingerprint(
    statement: &ParsedSqlStatement,
    policy: DeferPolicy,
    item_index: usize,
) -> Result<Option<String>, SchemalaneError> {
    let classified = classify(statement, policy)?;
    let Some(expected) = classified.deferred.get(item_index) else {
        return Ok(None);
    };
    Ok(Some(format!(
        "{:?}|{}|{}|{}|{}",
        expected.kind,
        expected.relation_name,
        expected.object_name.as_deref().unwrap_or(""),
        expected.referenced_relation.as_deref().unwrap_or(""),
        expected.sql
    )))
}

fn recorded_origin_matches(
    entry: &DeferredEntry,
    statement: &ParsedSqlStatement,
    policy: DeferPolicy,
    item_index: usize,
    version: &str,
) -> Result<bool, SchemalaneError> {
    let classified = classify(statement, policy)?;
    let Some(expected) = classified.deferred.get(item_index) else {
        return Ok(false);
    };
    // An omitted name is filled in at record time. An explicit name must still match.
    let generated = if expected.object_name.is_none() {
        match entry.object_name.as_deref() {
            Some(name) if !name.is_empty() => Some(name.to_owned()),
            _ => return Ok(false),
        }
    } else if entry.object_name != expected.object_name {
        return Ok(false);
    } else {
        None
    };
    if entry.version != version
        || entry.kind != expected.kind
        || entry.relation_schema != expected.relation_schema
        || entry.relation_name != expected.relation_name
        || entry.referenced_relation != expected.referenced_relation
        || entry.idents != expected.idents
    {
        return Ok(false);
    }
    let mut expected_node = parse_statement(&expected.sql)?;
    let actual_node = parse_statement(&entry.sql)?;
    match (&mut expected_node, &actual_node) {
        (NodeEnum::IndexStmt(expected), NodeEnum::IndexStmt(actual)) => {
            let (Some(expected), Some(actual)) = (&mut expected.relation, &actual.relation) else {
                return Ok(false);
            };
            if actual.schemaname != entry.target_schema
                || (!expected.schemaname.is_empty() && expected.schemaname != actual.schemaname)
            {
                return Ok(false);
            }
            expected.schemaname.clone_from(&actual.schemaname);
        }
        (NodeEnum::AlterTableStmt(expected), NodeEnum::AlterTableStmt(actual)) => {
            let (Some(expected_relation), Some(actual_relation)) =
                (&mut expected.relation, &actual.relation)
            else {
                return Ok(false);
            };
            if actual_relation.schemaname != entry.target_schema
                || (!expected_relation.schemaname.is_empty()
                    && expected_relation.schemaname != actual_relation.schemaname)
            {
                return Ok(false);
            }
            expected_relation
                .schemaname
                .clone_from(&actual_relation.schemaname);
            for (expected_cmd, actual_cmd) in expected.cmds.iter_mut().zip(&actual.cmds) {
                if let (
                    Some(NodeEnum::AlterTableCmd(expected_cmd)),
                    Some(NodeEnum::AlterTableCmd(actual_cmd)),
                ) = (&mut expected_cmd.node, &actual_cmd.node)
                    && let (
                        Some(NodeEnum::Constraint(expected_fk)),
                        Some(NodeEnum::Constraint(actual_fk)),
                    ) = (
                        expected_cmd.def.as_mut().and_then(|n| n.node.as_mut()),
                        actual_cmd.def.as_ref().and_then(|n| n.node.as_ref()),
                    )
                    && let (Some(expected_ref), Some(actual_ref)) =
                        (&mut expected_fk.pktable, &actual_fk.pktable)
                {
                    if actual_ref.schemaname.is_empty()
                        || (!expected_ref.schemaname.is_empty()
                            && expected_ref.schemaname != actual_ref.schemaname)
                    {
                        return Ok(false);
                    }
                    expected_ref.schemaname.clone_from(&actual_ref.schemaname);
                }
            }
        }
        _ => return Ok(false),
    }
    let actual_sql = deparse(&actual_node)?;
    let unnamed = deparse(&expected_node)?;
    // A generated index name stays in `object_name`. The stored statement keeps
    // the migration's own name, so a copied generated name does not match.
    if matches!(actual_node, NodeEnum::IndexStmt(_)) {
        return Ok(actual_sql == unnamed);
    }
    apply_recorded_name(&mut expected_node, generated.as_deref());
    let named = deparse(&expected_node)?;
    Ok(actual_sql == named || actual_sql == unnamed)
}

pub(crate) fn foreign_key_reference(sql: &str) -> Result<String, SchemalaneError> {
    let NodeEnum::AlterTableStmt(alter) = parse_statement(sql)? else {
        return Err(SchemalaneError::Internal(
            "deferred foreign-key entry is not ALTER TABLE".to_owned(),
        ));
    };
    for cmd in alter.cmds {
        if let Some(NodeEnum::AlterTableCmd(cmd)) = cmd.node
            && let Some(NodeEnum::Constraint(constraint)) = cmd.def.and_then(|node| node.node)
            && let Some(reference) = constraint.pktable
            && !reference.schemaname.is_empty()
        {
            return Ok(crate::ident::qualified_table(
                &reference.schemaname,
                &reference.relname,
            ));
        }
    }
    Err(SchemalaneError::Internal(
        "deferred foreign key has no bound referenced relation".to_owned(),
    ))
}

fn pins_generated_name(entry: &DeferredEntry) -> bool {
    entry
        .object_name
        .as_ref()
        .is_some_and(|name| !entry.idents.iter().any(|ident| ident == name))
}

/// Whether replay must treat `entry`'s index name as generated.
///
/// An empty index name was generated. The name lives in `object_name` and is
/// written back only while the target schema is trusted. A name in the stored
/// statement is the name the migration wrote.
fn generated_index_pin(entry: &DeferredEntry) -> Result<bool, SchemalaneError> {
    let NodeEnum::IndexStmt(index) = parse_statement(&entry.sql)? else {
        return Err(SchemalaneError::Internal(format!(
            "deferred index entry {} is not CREATE INDEX",
            entry.seq
        )));
    };
    if !index.idxname.is_empty() {
        return Ok(false);
    }
    Ok(entry.object_name.is_some())
}

pub(crate) struct IndexReplay {
    pub(crate) sql: String,
    pub(crate) recorded_name: Option<String>,
}

/// Keeps a recorded generated name only when the target schema is still trusted.
///
/// `index_sql` runs first so `CONCURRENTLY` survives clearing the name.
/// A generated name that was not stored in SQL is written here when it is kept.
pub(crate) async fn prepare_index_replay(
    client: &impl GenericClient,
    entry: &DeferredEntry,
    concurrently: bool,
) -> Result<IndexReplay, SchemalaneError> {
    let generated = generated_index_pin(entry)?;
    let keep_recorded =
        !generated || schema_trusted_for_pinning(client, &entry.target_schema).await?;
    let mut sql = index_sql(&entry.sql, concurrently)?;
    if generated && keep_recorded {
        let mut node = parse_statement(&sql)?;
        apply_recorded_name(&mut node, entry.object_name.as_deref());
        sql = deparse(&node)?;
    } else if !keep_recorded {
        sql = clear_index_name(&sql)?;
    }
    let recorded_name = keep_recorded.then(|| entry.object_name.clone()).flatten();
    Ok(IndexReplay { sql, recorded_name })
}

fn clear_index_name(sql: &str) -> Result<String, SchemalaneError> {
    let NodeEnum::IndexStmt(mut index) = parse_statement(sql)? else {
        return Err(SchemalaneError::Internal(
            "deferred index entry is not CREATE INDEX".to_owned(),
        ));
    };
    index.idxname.clear();
    deparse(&NodeEnum::IndexStmt(index))
}

fn clear_constraint_name(sql: &str) -> Result<String, SchemalaneError> {
    let NodeEnum::AlterTableStmt(mut alter) = parse_statement(sql)? else {
        return Err(SchemalaneError::Internal(
            "deferred foreign-key entry is not ALTER TABLE".to_owned(),
        ));
    };
    let mut cleared = false;
    for cmd in &mut alter.cmds {
        let Some(NodeEnum::AlterTableCmd(cmd)) = cmd.node.as_mut() else {
            continue;
        };
        let Some(NodeEnum::Constraint(constraint)) =
            cmd.def.as_mut().and_then(|def| def.node.as_mut())
        else {
            continue;
        };
        constraint.conname.clear();
        cleared = true;
    }
    if !cleared {
        return Err(SchemalaneError::Internal(
            "deferred foreign-key entry has no constraint".to_owned(),
        ));
    }
    deparse(&NodeEnum::AlterTableStmt(alter))
}

/// Returns `sql` with `CONCURRENTLY` set as requested; the original text when it already is.
pub(crate) fn index_sql(sql: &str, concurrently: bool) -> Result<String, SchemalaneError> {
    let NodeEnum::IndexStmt(mut index) = parse_statement(sql)? else {
        return Err(SchemalaneError::Internal(
            "deferred index entry is not CREATE INDEX".to_owned(),
        ));
    };
    if index.concurrent == concurrently {
        return Ok(sql.to_owned());
    }
    index.concurrent = concurrently;
    deparse(&NodeEnum::IndexStmt(index))
}

/// Returns the `NOT VALID` form of a foreign-key statement and whether it was already so.
pub(crate) fn fk_not_valid_sql(sql: &str) -> Result<(String, bool), SchemalaneError> {
    let NodeEnum::AlterTableStmt(mut alter) = parse_statement(sql)? else {
        return Err(SchemalaneError::Internal(
            "deferred foreign-key entry is not ALTER TABLE".to_owned(),
        ));
    };
    let mut was_not_valid = false;
    for cmd in &mut alter.cmds {
        let Some(NodeEnum::AlterTableCmd(cmd)) = cmd.node.as_mut() else {
            continue;
        };
        let Some(NodeEnum::Constraint(constraint)) =
            cmd.def.as_mut().and_then(|def| def.node.as_mut())
        else {
            continue;
        };
        was_not_valid |= constraint.skip_validation;
        constraint.skip_validation = true;
    }
    Ok((deparse(&NodeEnum::AlterTableStmt(alter))?, was_not_valid))
}

pub(crate) struct IndexState {
    pub(crate) oid: u32,
    pub(crate) name: String,
    pub(crate) valid: bool,
}

pub(crate) async fn index_catalog(
    client: &impl GenericClient,
    entry: &DeferredEntry,
) -> Result<Vec<IndexState>, SchemalaneError> {
    let rows = client
        .query(
            "SELECT c.oid, c.relname::pg_catalog.text AS name, \
             (i.indisvalid AND i.indisready) AS valid \
             FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) i.indexrelid \
             WHERE i.indrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)",
            &[&relation_expression(entry)],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| IndexState {
            oid: row.get("oid"),
            name: row.get("name"),
            valid: row.get("valid"),
        })
        .collect())
}

fn find_created_index<'a>(
    entry: &DeferredEntry,
    indexes: &'a [IndexState],
    baseline: &[u32],
) -> Result<Option<&'a IndexState>, SchemalaneError> {
    let mut candidates = indexes.iter().filter(|index| {
        !baseline.contains(&index.oid)
            && entry
                .object_name
                .as_ref()
                .is_none_or(|name| *name == index.name)
    });
    let found = candidates.next();
    if candidates.next().is_some() {
        return Err(SchemalaneError::Validation(format!(
            "multiple new indexes on {} since deferred entry {} started",
            relation_expression(entry),
            entry.seq,
        )));
    }
    Ok(found)
}

pub(crate) async fn create_index(
    client: &impl GenericClient,
    entry: &DeferredEntry,
    concurrently: bool,
) -> Result<String, SchemalaneError> {
    if concurrently {
        return Err(SchemalaneError::Validation(
            "concurrent deferred index builds cannot establish object ownership safely".to_owned(),
        ));
    }
    validate_index_replay(client, entry).await?;
    let replay = prepare_index_replay(client, entry, concurrently).await?;
    if replay.recorded_name.is_none() {
        lock_relation(client, entry).await?;
    }
    let indexes = index_catalog(client, entry).await?;
    let baseline = indexes.iter().map(|index| index.oid).collect::<Vec<_>>();
    client.batch_execute(&replay.sql).await?;
    let indexes = index_catalog(client, entry).await?;
    let created = if let Some(name) = replay.recorded_name.as_deref() {
        indexes.iter().find(|index| index.name == name)
    } else {
        let mut unnamed = entry.clone();
        unnamed.object_name = None;
        find_created_index(&unnamed, &indexes, &baseline)?
    };
    created
        .filter(|index| index.valid)
        .map(|index| index.name.clone())
        .ok_or_else(|| {
            SchemalaneError::Validation(format!(
                "deferred entry {} did not create a valid index on {}",
                entry.seq,
                relation_expression(entry),
            ))
        })
}

async fn foreign_key_catalog(
    client: &impl GenericClient,
    entry: &DeferredEntry,
) -> Result<Vec<(u32, String)>, SchemalaneError> {
    let rows = client
        .query(
            "SELECT oid, conname::pg_catalog.text AS name FROM pg_catalog.pg_constraint \
             WHERE conrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1) AND contype OPERATOR(pg_catalog.=) 'f' AND conparentid OPERATOR(pg_catalog.=) 0",
            &[&relation_expression(entry)],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.get("oid"), row.get("name")))
        .collect())
}

pub(crate) async fn create_foreign_key(
    client: &impl GenericClient,
    entry: &DeferredEntry,
    sql: &str,
) -> Result<String, SchemalaneError> {
    let keep_pin = !pins_generated_name(entry)
        || schema_trusted_for_pinning(client, &entry.target_schema).await?;
    if keep_pin && let Some(name) = &entry.object_name {
        client.batch_execute(sql).await?;
        return Ok(name.clone());
    }
    let sql = if keep_pin {
        sql.to_owned()
    } else {
        clear_constraint_name(sql)?
    };
    lock_relation(client, entry).await?;
    let before = foreign_key_catalog(client, entry).await?;
    client.batch_execute(&sql).await?;
    let after = foreign_key_catalog(client, entry).await?;
    let mut created = after
        .into_iter()
        .filter(|(oid, _)| !before.iter().any(|(previous, _)| previous == oid));
    if let (Some((_, name)), None) = (created.next(), created.next()) {
        Ok(name)
    } else {
        Err(SchemalaneError::Validation(format!(
            "deferred entry {} did not create exactly one foreign key on {}",
            entry.seq,
            relation_expression(entry),
        )))
    }
}

async fn lock_relation(
    client: &impl GenericClient,
    entry: &DeferredEntry,
) -> Result<(), SchemalaneError> {
    let relation = relation_expression(entry);
    client
        .batch_execute(&format!(
            "LOCK TABLE {relation} IN SHARE ROW EXCLUSIVE MODE"
        ))
        .await?;
    Ok(())
}

pub(crate) async fn validate_foreign_key(
    client: &impl GenericClient,
    entry: &DeferredEntry,
    name: &str,
) -> Result<(), SchemalaneError> {
    client
        .batch_execute(&format!(
            "LOCK TABLE {} IN SHARE UPDATE EXCLUSIVE MODE",
            relation_expression(entry)
        ))
        .await?;
    let oid = foreign_key_oid(client, entry, name).await?;
    if Some(oid) != entry.staged_oid {
        return Err(SchemalaneError::Validation(format!(
            "staged foreign key {name} for deferred entry {} was replaced",
            entry.seq
        )));
    }
    let relation = relation_expression(entry);
    client
        .batch_execute(&format!(
            "ALTER TABLE {relation} VALIDATE CONSTRAINT {}",
            quote_ident(name)
        ))
        .await?;
    Ok(())
}

pub(crate) async fn foreign_key_oid(
    client: &impl GenericClient,
    entry: &DeferredEntry,
    name: &str,
) -> Result<u32, SchemalaneError> {
    let row = client.query_opt("SELECT oid FROM pg_catalog.pg_constraint WHERE conrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1) AND conname OPERATOR(pg_catalog.=) $2 AND contype OPERATOR(pg_catalog.=) 'f' AND conparentid OPERATOR(pg_catalog.=) 0", &[&relation_expression(entry), &name]).await?;
    row.map(|row| row.get(0))
        .ok_or_else(|| SchemalaneError::Validation(format!("staged foreign key {name} is missing")))
}

fn constraint_of(sql: &str) -> Result<Constraint, SchemalaneError> {
    let NodeEnum::AlterTableStmt(alter) = parse_statement(sql)? else {
        return Err(SchemalaneError::Internal(
            "deferred key entry is not ALTER TABLE".to_owned(),
        ));
    };
    for cmd in alter.cmds {
        if let Some(NodeEnum::AlterTableCmd(cmd)) = cmd.node
            && let Some(NodeEnum::Constraint(constraint)) = cmd.def.and_then(|node| node.node)
        {
            return Ok(*constraint);
        }
    }
    Err(SchemalaneError::Internal(
        "deferred key entry has no constraint".to_owned(),
    ))
}

fn key_name(node: &Node) -> Option<&str> {
    match node.node.as_ref() {
        Some(NodeEnum::String(value)) if !value.sval.is_empty() => Some(value.sval.as_str()),
        Some(NodeEnum::IndexElem(column)) if !column.name.is_empty() => Some(column.name.as_str()),
        _ => None,
    }
}

fn index_elem(node: &Node) -> Result<Node, SchemalaneError> {
    match node.node.as_ref() {
        Some(NodeEnum::IndexElem(_)) => Ok(node.clone()),
        Some(NodeEnum::String(value)) if !value.sval.is_empty() => Ok(Node {
            node: Some(NodeEnum::IndexElem(Box::new(IndexElem {
                name: value.sval.clone(),
                ordering: pg_query::protobuf::SortByDir::SortbyDefault as i32,
                nulls_ordering: pg_query::protobuf::SortByNulls::SortbyNullsDefault as i32,
                ..IndexElem::default()
            }))),
        }),
        _ => Err(SchemalaneError::Internal(
            "deferred key column is not a plain name".to_owned(),
        )),
    }
}

pub(crate) fn key_index_sql(
    sql: &str,
    name: &str,
    concurrently: bool,
) -> Result<String, SchemalaneError> {
    let constraint = constraint_of(sql)?;
    let NodeEnum::AlterTableStmt(alter) = parse_statement(sql)? else {
        return Err(SchemalaneError::Internal(
            "deferred key entry is not ALTER TABLE".to_owned(),
        ));
    };
    let Some(relation) = alter.relation else {
        return Err(SchemalaneError::Internal(
            "deferred key entry has no relation".to_owned(),
        ));
    };
    let mut params = Vec::with_capacity(constraint.keys.len());
    for key in &constraint.keys {
        params.push(index_elem(key)?);
    }
    let mut including = Vec::with_capacity(constraint.including.len());
    for column in &constraint.including {
        including.push(index_elem(column)?);
    }
    deparse(&NodeEnum::IndexStmt(Box::new(IndexStmt {
        idxname: name.to_owned(),
        relation: Some(relation),
        access_method: if constraint.access_method.is_empty() {
            "btree".to_owned()
        } else {
            constraint.access_method
        },
        index_params: params,
        index_including_params: including,
        unique: true,
        nulls_not_distinct: constraint.nulls_not_distinct,
        concurrent: concurrently,
        ..IndexStmt::default()
    })))
}

/// The constraint is added with `USING INDEX`; the index carries the constraint's name.
pub(crate) fn key_promote_sql(sql: &str, name: &str) -> Result<String, SchemalaneError> {
    let NodeEnum::AlterTableStmt(mut alter) = parse_statement(sql)? else {
        return Err(SchemalaneError::Internal(
            "deferred key entry is not ALTER TABLE".to_owned(),
        ));
    };
    for cmd in &mut alter.cmds {
        let Some(NodeEnum::AlterTableCmd(cmd)) = cmd.node.as_mut() else {
            continue;
        };
        let Some(NodeEnum::Constraint(constraint)) =
            cmd.def.as_mut().and_then(|def| def.node.as_mut())
        else {
            continue;
        };
        name.clone_into(&mut constraint.conname);
        name.clone_into(&mut constraint.indexname);
        constraint.keys.clear();
        constraint.including.clear();
        // The unique index already carries NULLS NOT DISTINCT. Repeating it
        // beside USING INDEX is a syntax error.
        constraint.nulls_not_distinct = false;
    }
    deparse(&NodeEnum::AlterTableStmt(alter))
}

async fn server_version_num(client: &impl GenericClient) -> Result<u32, SchemalaneError> {
    let version: String = client
        .query_one("SHOW server_version_num", &[])
        .await?
        .get(0);
    Ok(version.parse().unwrap_or(0))
}

/// A second primary key fails in plain PostgreSQL. Run it now so it fails inside its migration.
async fn key_conflicts_with_catalog(
    client: &impl GenericClient,
    classified: &super::classify::Classified,
    schema: &str,
) -> Result<bool, SchemalaneError> {
    for entry in classified
        .deferred
        .iter()
        .filter(|entry| entry.kind == super::DeferredKind::PrimaryKey)
    {
        let relation = crate::ident::qualified_table(schema, &entry.relation_name);
        let exists: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k \
                 WHERE k.conrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1) \
                   AND k.contype OPERATOR(pg_catalog.=) 'p' \
                   AND k.conparentid OPERATOR(pg_catalog.=) 0)",
                &[&relation],
            )
            .await?
            .get(0);
        if exists {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Where the columns of a deferred key come from: the definitions of a statement
/// that has not run yet, and otherwise the table in the catalog.
struct KeyTarget<'a> {
    /// `None` when the statement creates the table.
    existing: Option<&'a str>,
    defined: Vec<&'a ColumnDef>,
}

async fn keys_still_eligible(
    client: &impl GenericClient,
    classified: &super::classify::Classified,
    target: KeyTarget<'_>,
) -> Result<bool, SchemalaneError> {
    if classified
        .deferred
        .iter()
        .filter(|entry| entry.kind == DeferredKind::PrimaryKey)
        .nth(1)
        .is_some()
    {
        return Ok(false);
    }
    let version = server_version_num(client).await?;
    let mut defined_types = Vec::new();
    let mut existing_columns = Vec::new();
    let explicit_not_null_name = version >= 180_000
        && classified.deferred.iter().any(|entry| {
            entry
                .object_name
                .as_deref()
                .is_some_and(super::names::may_be_not_null_name)
        });
    for entry in classified
        .deferred
        .iter()
        .filter(|entry| entry.kind.is_key_constraint())
    {
        let constraint = constraint_of(&entry.sql)?;
        if constraint.nulls_not_distinct && version < 150_000 {
            return Ok(false);
        }
        for node in constraint.keys.iter().chain(&constraint.including) {
            let Some(name) = key_name(node) else {
                return Ok(false);
            };
            if let Some(column) = target.defined.iter().find(|column| column.colname == name) {
                // A native PK can allocate a named NOT NULL on the new column
                // before checking key names. Preserve that check inside the DDL.
                if explicit_not_null_name && entry.kind == DeferredKind::PrimaryKey {
                    return Ok(false);
                }
                let Some(type_name) = defined_key_column_type(column) else {
                    return Ok(false);
                };
                defined_types.push(type_name);
            } else if target.existing.is_some() {
                existing_columns.push(name.to_owned());
            } else {
                return Ok(false);
            }
        }
    }
    if let Some(relation) = target.existing
        && !ordinary_table(client, relation).await?
    {
        return Ok(false);
    }
    if defined_types.is_empty() && existing_columns.is_empty() {
        return Ok(false);
    }
    Ok(
        (defined_types.is_empty() || ordinary_key_columns(client, None, &defined_types).await?)
            && (existing_columns.is_empty()
                || ordinary_key_columns(client, target.existing, &existing_columns).await?),
    )
}

/// A plain table that is not a partition.
async fn ordinary_table(
    client: &impl GenericClient,
    relation: &str,
) -> Result<bool, SchemalaneError> {
    Ok(client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c \
             WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1) \
             AND c.relkind OPERATOR(pg_catalog.=) 'r' AND NOT c.relispartition)",
            &[&relation],
        )
        .await?
        .get(0))
}

async fn ordinary_key_columns(
    client: &impl GenericClient,
    relation: Option<&str>,
    column_or_type_names: &[String],
) -> Result<bool, SchemalaneError> {
    Ok(client
        .query_one(
            "SELECT NOT EXISTS (SELECT 1 FROM pg_catalog.unnest($2::pg_catalog.text[]) AS k(name) \
             WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_opclass oc \
             JOIN pg_catalog.pg_namespace ns ON ns.oid OPERATOR(pg_catalog.=) oc.opcnamespace \
             JOIN pg_catalog.pg_am am ON am.oid OPERATOR(pg_catalog.=) oc.opcmethod \
             WHERE ns.nspname OPERATOR(pg_catalog.=) 'pg_catalog' \
             AND am.amname::pg_catalog.text OPERATOR(pg_catalog.=) 'btree' AND oc.opcdefault \
             AND oc.oid OPERATOR(pg_catalog.<) 16384 \
             AND oc.opcintype OPERATOR(pg_catalog.=) CASE WHEN $1::pg_catalog.text IS NULL \
                 THEN pg_catalog.to_regtype(k.name)::pg_catalog.oid \
                 ELSE (SELECT a.atttypid FROM pg_catalog.pg_class c \
                     JOIN pg_catalog.pg_attribute a ON a.attrelid OPERATOR(pg_catalog.=) c.oid \
                     WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1) \
                     AND c.relkind OPERATOR(pg_catalog.=) 'r' AND NOT c.relispartition \
                     AND a.attname::pg_catalog.text OPERATOR(pg_catalog.=) k.name \
                     AND a.attnum OPERATOR(pg_catalog.>) 0 AND NOT a.attisdropped \
                     AND a.attcollation OPERATOR(pg_catalog.=) 0 \
                     AND COALESCE(pg_catalog.to_jsonb(a) OPERATOR(pg_catalog.->>) 'attgenerated', '') \
                         OPERATOR(pg_catalog.=) '') END \
             AND oc.opcname::pg_catalog.text OPERATOR(pg_catalog.=) CASE oc.opcintype \
             WHEN 'pg_catalog.int2'::pg_catalog.regtype THEN 'int2_ops' \
             WHEN 'pg_catalog.int4'::pg_catalog.regtype THEN 'int4_ops' \
             WHEN 'pg_catalog.int8'::pg_catalog.regtype THEN 'int8_ops' \
             WHEN 'pg_catalog.bool'::pg_catalog.regtype THEN 'bool_ops' \
             WHEN 'pg_catalog.uuid'::pg_catalog.regtype THEN 'uuid_ops' \
             WHEN 'pg_catalog.bytea'::pg_catalog.regtype THEN 'bytea_ops' END))",
            &[&relation, &column_or_type_names],
        )
        .await?
        .get(0))
}

pub(crate) async fn validate_key_replay(
    client: &impl GenericClient,
    entry: &DeferredEntry,
) -> Result<(), SchemalaneError> {
    if !entry.kind.is_key_constraint() {
        return Err(SchemalaneError::Validation(format!(
            "deferred entry {} is not a key constraint",
            entry.seq
        )));
    }
    let NodeEnum::AlterTableStmt(alter) = parse_statement(&entry.sql)? else {
        return Err(SchemalaneError::Validation(format!(
            "deferred entry {} is not an ALTER TABLE statement",
            entry.seq
        )));
    };
    let matches_target = alter.relation.as_ref().is_some_and(|relation| {
        relation.schemaname == entry.target_schema && relation.relname == entry.relation_name
    });
    let classified = super::classify::Classified {
        run: None,
        deferred: vec![super::classify::NewEntry {
            kind: entry.kind,
            relation_schema: entry.relation_schema.clone(),
            relation_name: entry.relation_name.clone(),
            referenced_relation: None,
            object_name: entry.object_name.clone(),
            sql: entry.sql.clone(),
            idents: entry.idents.clone(),
        }],
    };
    if !matches_target
        || !keys_still_eligible(
            client,
            &classified,
            KeyTarget {
                existing: Some(&relation_expression(entry)),
                defined: Vec::new(),
            },
        )
        .await?
    {
        return Err(SchemalaneError::Validation(format!(
            "deferred constraint {} is no longer eligible for deferred execution",
            entry.seq
        )));
    }
    Ok(())
}

pub(crate) async fn create_key_index(
    client: &impl GenericClient,
    entry: &DeferredEntry,
    name: &str,
    concurrently: bool,
) -> Result<(), SchemalaneError> {
    validate_key_replay(client, entry).await?;
    client
        .batch_execute(&key_index_sql(&entry.sql, name, concurrently)?)
        .await?;
    Ok(())
}

pub(crate) async fn promote_key(
    client: &impl GenericClient,
    entry: &DeferredEntry,
    name: &str,
) -> Result<(), SchemalaneError> {
    let contype = entry.kind.constraint_type().unwrap_or('p').to_string();
    let exists: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint \
             WHERE conrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1) \
             AND conname OPERATOR(pg_catalog.=) $2 \
             AND contype::pg_catalog.text OPERATOR(pg_catalog.=) $3 \
             AND conparentid OPERATOR(pg_catalog.=) 0)",
            &[&relation_expression(entry), &name, &contype],
        )
        .await?
        .get(0);
    if exists {
        return Ok(());
    }
    client
        .batch_execute(&key_promote_sql(&entry.sql, name)?)
        .await?;
    Ok(())
}

/// The name PostgreSQL gave the constraint, and its backing index, when it was deferred.
pub(crate) fn recorded_key_name(entry: &DeferredEntry) -> Result<&str, SchemalaneError> {
    entry.object_name.as_deref().ok_or_else(|| {
        SchemalaneError::Validation(format!(
            "deferred constraint {} has no recorded name",
            entry.seq
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clearing_a_generated_index_name_keeps_concurrently() {
        let concurrent = index_sql("CREATE INDEX t_a_idx ON shared.t (a)", true).expect("sql");
        let cleared = clear_index_name(&concurrent).expect("clear");
        assert!(cleared.contains("CONCURRENTLY"), "{cleared}");
        assert!(!cleared.contains("t_a_idx"), "{cleared}");
        assert!(cleared.contains("shared"), "{cleared}");
    }

    #[test]
    fn index_sql_toggles_concurrently_and_keeps_matching_text() {
        let plain = "CREATE INDEX idx ON t (a)";
        assert_eq!(index_sql(plain, false).expect("sql"), plain);
        let concurrent = index_sql(plain, true).expect("sql");
        assert!(concurrent.contains("CONCURRENTLY"), "{concurrent}");
        let back = index_sql(&concurrent, false).expect("sql");
        assert!(!back.contains("CONCURRENTLY"), "{back}");
    }

    #[test]
    fn key_build_uses_unique_index_then_using_index() {
        let sql = "ALTER TABLE ledger ADD CONSTRAINT ledger_pk PRIMARY KEY (id)";
        let index = key_index_sql(sql, "ledger_pk", false).expect("index");
        assert!(index.contains("CREATE UNIQUE INDEX"), "{index}");
        assert!(index.contains("ledger_pk"), "{index}");
        assert!(index.contains("(id)"), "{index}");
        assert!(!index.contains("CONCURRENTLY"), "{index}");
        let concurrent = key_index_sql(sql, "ledger_pk", true).expect("concurrent");
        assert!(concurrent.contains("CONCURRENTLY"), "{concurrent}");
        let promote = key_promote_sql(sql, "ledger_pk").expect("promote");
        assert!(promote.contains("USING INDEX"), "{promote}");
        assert!(promote.contains("PRIMARY KEY"), "{promote}");
        assert!(promote.contains("ledger_pk"), "{promote}");
    }

    #[test]
    fn promote_omits_nulls_not_distinct_already_stored_on_the_index() {
        let sql = "ALTER TABLE t ADD CONSTRAINT t_a_key UNIQUE NULLS NOT DISTINCT (a)";
        let index = key_index_sql(sql, "t_a_key", false).expect("index");
        assert!(index.contains("NULLS NOT DISTINCT"), "{index}");
        assert!(index.contains("t_a_key"), "{index}");
        let promote = key_promote_sql(sql, "t_a_key").expect("promote");
        assert!(promote.contains("USING INDEX"), "{promote}");
        assert!(promote.contains("t_a_key"), "{promote}");
        assert!(
            !promote.to_ascii_uppercase().contains("NULLS NOT DISTINCT"),
            "{promote}"
        );
    }

    #[test]
    fn fk_not_valid_sql_marks_the_constraint() {
        let sql = "ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (p) REFERENCES t (id)";
        let (not_valid, was) = fk_not_valid_sql(sql).expect("sql");
        assert!(!was);
        assert!(not_valid.contains("NOT VALID"), "{not_valid}");
        let (_, was) = fk_not_valid_sql(&not_valid).expect("sql");
        assert!(was);
    }
}
