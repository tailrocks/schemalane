//! Execution of deferred statements and the per-migration deferral state.

use pg_query::NodeEnum;
use std::collections::HashSet;
use tokio_postgres::{GenericClient, Transaction};

use super::classify::{classify, defers_index};
use super::comments::{
    Work, attached_comments, classify_comment, commented_parents, finish_work,
    is_existing_unrelated_constraint,
};
use super::store::{DeferredRepository, Origin};
use super::{DeferPolicy, DeferredEntry, DeferredStatus, entries_to_flush};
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
    Ok(client.query_one("SELECT EXISTS (SELECT 1 FROM pg_catalog.unnest($1::text[]) AS target(name) JOIN pg_catalog.pg_class c ON c.oid = pg_catalog.to_regclass(target.name) WHERE c.relkind = 'p')", &[&targets]).await?.get(0))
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
    let Some(relation) = &index.relation else {
        return Ok(false);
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
        return Ok(false);
    }
    Ok(client.query_one(
        "SELECT (NOT $3 OR pg_catalog.current_setting('server_version_num')::integer >= 150000) \
         AND EXISTS (SELECT 1 FROM pg_catalog.pg_class c \
         WHERE c.oid = pg_catalog.to_regclass($1) AND c.relkind = 'r' \
         AND NOT EXISTS (SELECT 1 FROM pg_catalog.unnest($2::text[]) AS k(name) \
         WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a \
         WHERE a.attrelid = c.oid AND a.attname = k.name AND a.attnum > 0 \
         AND NOT a.attisdropped AND a.attcollation = 0 \
         AND COALESCE(pg_catalog.to_jsonb(a)->>'attgenerated', '') = '' \
         AND a.atttypid IN ('pg_catalog.int2'::pg_catalog.regtype, 'pg_catalog.int4'::pg_catalog.regtype, \
         'pg_catalog.int8'::pg_catalog.regtype, 'pg_catalog.bool'::pg_catalog.regtype, \
         'pg_catalog.uuid'::pg_catalog.regtype, 'pg_catalog.bytea'::pg_catalog.regtype) \
         AND EXISTS (SELECT 1 FROM pg_catalog.pg_opclass oc \
         JOIN pg_catalog.pg_namespace ns ON ns.oid = oc.opcnamespace \
         JOIN pg_catalog.pg_am am ON am.oid = oc.opcmethod \
         WHERE ns.nspname = 'pg_catalog' AND am.amname = 'btree' AND oc.opcdefault \
         AND oc.opcintype = a.atttypid AND oc.opcname = CASE a.atttypid \
         WHEN 'pg_catalog.int2'::pg_catalog.regtype THEN 'int2_ops' \
         WHEN 'pg_catalog.int4'::pg_catalog.regtype THEN 'int4_ops' \
         WHEN 'pg_catalog.int8'::pg_catalog.regtype THEN 'int8_ops' \
         WHEN 'pg_catalog.bool'::pg_catalog.regtype THEN 'bool_ops' \
         WHEN 'pg_catalog.uuid'::pg_catalog.regtype THEN 'uuid_ops' \
         WHEN 'pg_catalog.bytea'::pg_catalog.regtype THEN 'bytea_ops' END))))",
        &[&name, &columns, &index.unique],
    ).await?.get(0))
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
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c WHERE c.oid = pg_catalog.to_regclass($1) AND c.relkind = 'r' AND NOT c.relispartition AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid OR i.inhrelid = c.oid))",
        &[&name],
    ).await?.get(0))
}

/// Deferral state of one `up_deferred` run.
pub(crate) struct Deferral<'a> {
    pub(crate) policy: DeferPolicy,
    pub(crate) repository: &'a DeferredRepository,
    pub(crate) installed_by: &'a str,
    pub(crate) pending: Vec<DeferredEntry>,
    pub(crate) checksum: Option<i32>,
    pub(crate) held_scripts: HashSet<String>,
    pub(crate) held_entries: Vec<DeferredEntry>,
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
        let harmless_trigger = match node {
            Some(NodeEnum::CreateTrigStmt(trigger)) => {
                harmless_update_trigger(client, trigger).await?
            }
            _ => false,
        };
        let harmless_comment = if let Some(node @ NodeEnum::CommentStmt(_)) = node {
            is_existing_unrelated_constraint(client, node, &self.pending).await?
        } else {
            false
        };
        let mut due: Vec<DeferredEntry> = node
            .map_or_else(
                || self.pending.iter().collect(),
                |node| {
                    if harmless_trigger || harmless_comment {
                        Vec::new()
                    } else {
                        entries_to_flush(node, &self.pending)
                    }
                },
            )
            .into_iter()
            .filter(|entry| !entry.kind.is_comment())
            .cloned()
            .collect();
        // Partitioned indexes allocate child names that are absent from their SQL.
        // An index-targeting statement may refer to one of those names.
        if matches!(
            node,
            Some(
                NodeEnum::IndexStmt(_)
                    | NodeEnum::CommentStmt(_)
                    | NodeEnum::CreateTrigStmt(_)
                    | NodeEnum::RenameStmt(_)
                    | NodeEnum::AlterTableStmt(_)
                    | NodeEnum::AlterObjectSchemaStmt(_)
                    | NodeEnum::DropStmt(_)
            )
        ) && has_partitioned_index_target(client, &index_target_names(&self.pending)).await?
        {
            due.extend(
                self.pending
                    .iter()
                    .filter(|entry| entry.kind.is_index())
                    .cloned(),
            );
        }
        // A later partial or BRIN index is built in place. It does not need an
        // earlier eligible index, or that index's foreign key, to exist yet.
        if let Some(NodeEnum::IndexStmt(index)) = node
            && index.where_clause.is_none()
            && !index.access_method.eq_ignore_ascii_case("brin")
            && !eligible_index(client, index, self.policy).await?
        {
            due.extend(
                self.pending
                    .iter()
                    .filter(|entry| entry.kind.is_index())
                    .cloned(),
            );
        }
        let cascading_write = matches!(
            node,
            Some(NodeEnum::DeleteStmt(_) | NodeEnum::UpdateStmt(_) | NodeEnum::MergeStmt(_))
        ) || matches!(node, Some(NodeEnum::InsertStmt(insert)) if insert.on_conflict_clause.is_some());
        let writes_rows = matches!(node, Some(NodeEnum::InsertStmt(_) | NodeEnum::CopyStmt(_)));
        if writes_rows {
            due.extend(
                self.pending
                    .iter()
                    .filter(|entry| {
                        entry.kind == super::DeferredKind::ForeignKey
                            || entry.kind == super::DeferredKind::UniqueIndex
                    })
                    .cloned(),
            );
        }
        // Defaults and triggers can read comments anywhere in the catalog.
        let runs_queued_triggers =
            matches!(node, Some(NodeEnum::ConstraintsSetStmt(stmt)) if !stmt.deferred);
        if writes_rows || runs_queued_triggers {
            due.extend(commented_parents(&self.pending).cloned());
        }
        if cascading_write
            || matches!(
                node,
                Some(
                    NodeEnum::CreateStmt(_)
                        | NodeEnum::AlterTableStmt(_)
                        | NodeEnum::RenameStmt(_)
                        | NodeEnum::AlterObjectSchemaStmt(_)
                )
            )
            || due.iter().any(|entry| entry.kind.is_index())
        {
            due.extend(
                self.pending
                    .iter()
                    .filter(|entry| entry.kind.is_index())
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
                    | NodeEnum::IndexStmt(_)
                    | NodeEnum::AlterTableStmt(_)
                    | NodeEnum::CommentStmt(_)
                    | NodeEnum::CreateTrigStmt(_)
                    | NodeEnum::RenameStmt(_)
                    | NodeEnum::AlterObjectSchemaStmt(_)
                    | NodeEnum::DropStmt(_)
            )
        );
        self.apply_due(client, due, migration_ddl).await
    }

    async fn apply_due(
        &mut self,
        client: &Transaction<'_>,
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
        if !self.pending.iter().any(|entry| entry.kind.is_comment()) {
            return Ok(());
        }
        // Ordinary DDL records a deferred comment and must leave its index and
        // foreign key pending. A user deferrable constraint trigger fires at
        // commit and can read that comment, so only then is the commented
        // object installed. Uncommented partners stay pending.
        let observes_comments: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger \
                 WHERE tgdeferrable AND NOT tgisinternal AND tgenabled <> 'D')",
                &[],
            )
            .await?
            .get(0);
        if !observes_comments {
            return Ok(());
        }
        let mut due: Vec<_> = commented_parents(&self.pending).cloned().collect();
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
        local: bool,
    ) -> Result<Prepared, SchemalaneError> {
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
        if classified.deferred.is_empty() {
            if held_here {
                return Err(SchemalaneError::Validation(format!(
                    "deferral policy changed for interrupted migration {}",
                    migration.script
                )));
            }
            return Ok(Prepared::Run(statement.sql.clone()));
        }
        if has_event_triggers(client).await? {
            if held_here {
                return Err(SchemalaneError::Validation(format!(
                    "event triggers prevent resuming deferred migration {}",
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
        validate_search_path(client, None, local).await?;
        let context = client
            .query_one(
                "SELECT CASE WHEN $3 THEN COALESCE($2, pg_catalog.current_schema()::text) ELSE \
                 (SELECT n.nspname::text FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.oid = pg_catalog.to_regclass($1)) END, \
                 pg_catalog.array_to_string(ARRAY(SELECT pg_catalog.quote_ident(visible_schema) \
                 FROM pg_catalog.unnest(pg_catalog.current_schemas(false)) AS visible_schema), ', '), \
                 (SELECT c.relkind::text FROM pg_catalog.pg_class c WHERE c.oid = pg_catalog.to_regclass($1))",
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
        validate_search_path(client, Some(&search_path), local).await?;
        let settings = semantic_settings(client).await?;
        for entry in &mut classified.deferred {
            if !bind_entry_relations(client, entry, &target_schema, is_create_table).await? {
                if held_here {
                    return Err(SchemalaneError::Validation(format!(
                        "interrupted deferred reference changed for {}",
                        migration.script
                    )));
                }
                return Ok(Prepared::Run(statement.sql.clone()));
            }
        }
        for (item, entry) in classified.deferred.iter().enumerate() {
            let origin = Origin {
                version: &migration.version,
                script: &migration.script,
                statement_ordinal,
                item_ordinal: i32::try_from(item).unwrap_or(i32::MAX),
                installed_by: self.installed_by,
                search_path: &search_path,
                semantic_settings: &settings,
                target_schema: &target_schema,
                checksum: self.checksum,
            };
            self.repository.insert(client, &origin, entry).await?;
        }
        self.refresh_pending(client, &migration.script, statement_ordinal)
            .await?;
        Ok(classified.run.map_or(Prepared::Deferred, Prepared::Run))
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
                    "SELECT n.nspname::text FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = pg_catalog.to_regclass($1)",
                    &[&relation],
                ).await?;
                let resolved = row.map(|row| row.get::<_, String>(0));
                let schema = if self_reference && !reference.schemaname.is_empty() {
                    target_schema.to_owned()
                } else if self_reference {
                    let path: Vec<String> = client
                        .query_one("SELECT pg_catalog.current_schemas(true)::text[]", &[])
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
    entry.sql = deparse(&node)?;
    Ok(true)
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

async fn validate_search_path(
    client: &impl GenericClient,
    expected: Option<&str>,
    local: bool,
) -> Result<(), SchemalaneError> {
    // These calls contain no candidate-resolved operators or types. Capture both
    // visibility lists before switching paths; recomputing them afterwards would
    // validate the catalog path instead of the candidate.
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
         (SELECT n.nspname::text FROM pg_catalog.unnest($2::pg_catalog.text[]) p(name) \
          JOIN pg_catalog.pg_namespace n ON n.nspname = p.name \
          JOIN pg_catalog.pg_roles owner_role ON owner_role.oid = n.nspowner \
          WHERE n.oid <> pg_catalog.pg_my_temp_schema() AND ( \
            NOT (owner_role.rolsuper OR n.nspowner = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user) \
              OR (owner_role.rolname = 'pg_database_owner' AND EXISTS (SELECT 1 FROM pg_catalog.pg_database d JOIN pg_catalog.pg_roles db_owner ON db_owner.oid = d.datdba WHERE d.datname = pg_catalog.current_database() AND (db_owner.rolname = current_user OR db_owner.rolsuper)))) \
            OR EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(n.nspacl, pg_catalog.acldefault('n', n.nspowner))) a \
              WHERE a.privilege_type = 'CREATE' AND a.grantee <> n.nspowner \
              AND a.grantee <> (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user) \
              AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles grantee WHERE grantee.oid = a.grantee AND grantee.rolsuper)) \
            OR EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE NOT r.rolsuper AND r.oid <> n.nspowner \
              AND r.rolname <> current_user AND (pg_catalog.has_schema_privilege(r.oid, n.oid, 'CREATE') \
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
    let classified = classify(statement, DeferPolicy::default().with_unique_indexes(true))?;
    let Some(expected) = classified.deferred.get(item_index) else {
        return Ok(false);
    };
    if entry.version != migration.version_text
        || entry.kind != expected.kind
        || entry.relation_schema != expected.relation_schema
        || entry.relation_name != expected.relation_name
        || entry.referenced_relation != expected.referenced_relation
        || entry.object_name != expected.object_name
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
    Ok(deparse(&expected_node)? == deparse(&actual_node)?)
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
            "SELECT c.oid, c.relname::text AS name, \
             (i.indisvalid AND i.indisready) AS valid \
             FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid \
             WHERE i.indrelid = pg_catalog.to_regclass($1)",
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
    if entry.object_name.is_none() {
        lock_relation(client, entry).await?;
    }
    let indexes = index_catalog(client, entry).await?;
    let baseline = indexes.iter().map(|index| index.oid).collect::<Vec<_>>();
    client
        .batch_execute(&index_sql(&entry.sql, concurrently)?)
        .await?;
    let indexes = index_catalog(client, entry).await?;
    let created = if let Some(name) = &entry.object_name {
        indexes.iter().find(|index| index.name == *name)
    } else {
        find_created_index(entry, &indexes, &baseline)?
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
            "SELECT oid, conname::text AS name FROM pg_catalog.pg_constraint \
             WHERE conrelid = pg_catalog.to_regclass($1) AND contype = 'f' AND conparentid = 0",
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
    if let Some(name) = &entry.object_name {
        client.batch_execute(sql).await?;
        return Ok(name.clone());
    }
    lock_relation(client, entry).await?;
    let before = foreign_key_catalog(client, entry).await?;
    client.batch_execute(sql).await?;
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
    let row = client.query_opt("SELECT oid FROM pg_catalog.pg_constraint WHERE conrelid = pg_catalog.to_regclass($1) AND conname = $2 AND contype = 'f' AND conparentid = 0", &[&relation_expression(entry), &name]).await?;
    row.map(|row| row.get(0))
        .ok_or_else(|| SchemalaneError::Validation(format!("staged foreign key {name} is missing")))
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn fk_not_valid_sql_marks_the_constraint() {
        let sql = "ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (p) REFERENCES t (id)";
        let (not_valid, was) = fk_not_valid_sql(sql).expect("sql");
        assert!(!was);
        assert!(not_valid.contains("NOT VALID"), "{not_valid}");
        let (_, was) = fk_not_valid_sql(&not_valid).expect("sql");
        assert!(was);
    }
}
