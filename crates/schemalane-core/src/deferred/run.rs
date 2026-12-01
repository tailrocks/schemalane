//! Execution of deferred statements and the per-migration deferral state.

use pg_query::NodeEnum;
use pg_query::protobuf::{Constraint, IndexElem, IndexStmt, Node};
use std::collections::HashSet;
use tokio_postgres::{GenericClient, Transaction};

use super::classify::{classify, defers_index, immediate_referenced_tables};
use super::comments::{Work, attached_comments, classify_comment, commented_parents, finish_work};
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
        let mut due: Vec<DeferredEntry> = node
            .map_or_else(
                || self.pending.iter().collect(),
                |node| {
                    if harmless_trigger {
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
        if let Some(NodeEnum::IndexStmt(index)) = node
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
                            || entry.kind.is_key_constraint()
                    })
                    .cloned(),
            );
        }
        let pending_key = self
            .pending
            .iter()
            .any(|entry| entry.kind.is_key_constraint());
        if pending_key && let Some(statement) = node {
            let referenced = immediate_referenced_tables(statement, self.policy)?;
            if !referenced.is_empty() {
                due.extend(
                    self.pending
                        .iter()
                        .filter(|entry| {
                            entry.kind.is_key_constraint()
                                && referenced.iter().any(|name| name == &entry.relation_name)
                        })
                        .cloned(),
                );
            }
        }
        // Defaults and triggers can read comments anywhere in the catalog.
        let runs_queued_triggers =
            matches!(node, Some(NodeEnum::ConstraintsSetStmt(stmt)) if !stmt.deferred);
        if writes_rows || runs_queued_triggers {
            due.extend(commented_parents(&self.pending).cloned());
        }
        // With no deferred primary key or unique constraint, every schema change still
        // builds pending indexes, which is the historical flush. When a key is pending,
        // indexes that sort after it stay pending so apply builds them in statement order.
        let blanket = cascading_write
            || matches!(
                node,
                Some(
                    NodeEnum::CreateStmt(_)
                        | NodeEnum::AlterTableStmt(_)
                        | NodeEnum::RenameStmt(_)
                        | NodeEnum::AlterObjectSchemaStmt(_)
                )
            )
            || due.iter().any(|entry| entry.kind.is_index());
        if pending_key {
            self.order_builds_around_keys(
                client,
                node,
                &mut due,
                writes_rows,
                cascading_write,
                blanket,
            )
            .await?;
        } else if blanket {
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

    /// Keeps a pending primary key or unique constraint ahead of later indexes.
    async fn order_builds_around_keys(
        &self,
        client: &impl GenericClient,
        node: Option<&NodeEnum>,
        due: &mut Vec<DeferredEntry>,
        writes_rows: bool,
        cascading_write: bool,
        blanket: bool,
    ) -> Result<(), SchemalaneError> {
        let earliest = self
            .pending
            .iter()
            .filter(|entry| entry.kind.is_key_constraint())
            .map(|entry| entry.seq)
            .min()
            .unwrap_or(i64::MAX);
        let runs_index_now = match node {
            Some(NodeEnum::IndexStmt(index)) => !eligible_index(client, index, self.policy).await?,
            _ => false,
        };
        let force = writes_rows
            || cascading_write
            || runs_index_now
            || due.iter().any(|entry| {
                entry.kind.is_build() || entry.kind == super::DeferredKind::ForeignKey
            });
        if force {
            due.extend(
                self.pending
                    .iter()
                    .filter(|entry| entry.kind.is_key_constraint())
                    .cloned(),
            );
        } else if blanket {
            due.retain(|entry| !entry.kind.is_index() || entry.seq < earliest);
            due.extend(
                self.pending
                    .iter()
                    .filter(|entry| entry.kind.is_index() && entry.seq < earliest)
                    .cloned(),
            );
        }
        Ok(())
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
                let name = if let Some(name) = &entry.resolved_name {
                    name.clone()
                } else {
                    choose_constraint_name(client, &entry).await?
                };
                create_key_index(client, &entry, &name, false).await?;
                promote_key(client, &entry, &name, &name).await?;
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
        if self.pending.iter().any(|entry| entry.kind.is_comment()) {
            // Earlier SQL may have queued a trigger that observes these objects at commit.
            self.flush_for(client, None).await?;
        }
        Ok(())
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
            && (index_name_taken(client, index).await?
                || !eligible_index(client, index, self.policy).await?)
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
            let creating = matches!(node, Some(NodeEnum::CreateStmt(_)));
            let first = &classified.deferred[0];
            let relation = first.relation_schema.as_ref().map_or_else(
                || quote_ident(&first.relation_name),
                |schema| crate::ident::qualified_table(schema, &first.relation_name),
            );
            if !keys_still_eligible(client, &classified, creating, &relation).await? {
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
    if entry.version != version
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

pub(crate) fn key_promote_sql(
    sql: &str,
    name: &str,
    index_name: &str,
) -> Result<String, SchemalaneError> {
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
        index_name.clone_into(&mut constraint.indexname);
        constraint.keys.clear();
        constraint.including.clear();
        // The unique index already carries NULLS NOT DISTINCT. Repeating it
        // beside USING INDEX is a syntax error.
        constraint.nulls_not_distinct = false;
    }
    deparse(&NodeEnum::AlterTableStmt(alter))
}

fn make_object_name(name1: &str, name2: Option<&str>, label: &str) -> String {
    let mut overhead = label.len() + 1;
    if name2.is_some() {
        overhead += 1;
    }
    let avail = 63usize.saturating_sub(overhead);
    let mut n1 = name1.len();
    let mut n2 = name2.map_or(0, str::len);
    while n1 + n2 > avail {
        if n1 > n2 {
            n1 = n1.saturating_sub(1);
        } else {
            n2 = n2.saturating_sub(1);
        }
    }
    while n1 > 0 && !name1.is_char_boundary(n1) {
        n1 -= 1;
    }
    let name2 = name2.unwrap_or("");
    while n2 > 0 && !name2.is_char_boundary(n2) {
        n2 -= 1;
    }
    if name2.is_empty() {
        format!("{}_{label}", &name1[..n1])
    } else {
        format!("{}_{}_{label}", &name1[..n1], &name2[..n2])
    }
}

pub(crate) async fn choose_constraint_name(
    client: &impl GenericClient,
    entry: &DeferredEntry,
) -> Result<String, SchemalaneError> {
    if let Some(name) = &entry.object_name {
        return Ok(name.clone());
    }
    let constraint = constraint_of(&entry.sql)?;
    // PostgreSQL's implicit unique names include INCLUDE columns: t(a) INCLUDE (b)
    // becomes t_a_b_key. Primary keys ignore the column list and use table_pkey.
    let columns: Vec<&str> = constraint
        .keys
        .iter()
        .chain(&constraint.including)
        .filter_map(key_name)
        .collect();
    let addition = if entry.kind == super::DeferredKind::PrimaryKey {
        None
    } else {
        Some(columns.join("_"))
    };
    let label = if entry.kind == super::DeferredKind::PrimaryKey {
        "pkey"
    } else {
        "key"
    };
    lock_relation(client, entry).await?;
    for pass in 0..1000 {
        let modified = if pass == 0 {
            label.to_owned()
        } else {
            format!("{label}{pass}")
        };
        let candidate = make_object_name(&entry.relation_name, addition.as_deref(), &modified);
        let taken: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2) \
                 OR EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k \
                 JOIN pg_catalog.pg_class r ON r.oid = k.conrelid \
                 JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace \
                 WHERE n.nspname = $1 AND k.conname = $2)",
                &[&entry.target_schema, &candidate],
            )
            .await?
            .get(0);
        if !taken {
            return Ok(candidate);
        }
    }
    Err(SchemalaneError::Internal(format!(
        "could not choose a constraint name for deferred entry {}",
        entry.seq
    )))
}

async fn server_version_num(client: &impl GenericClient) -> Result<u32, SchemalaneError> {
    let version: String = client
        .query_one("SHOW server_version_num", &[])
        .await?
        .get(0);
    Ok(version.parse().unwrap_or(0))
}

async fn index_name_taken(
    client: &impl GenericClient,
    index: &IndexStmt,
) -> Result<bool, SchemalaneError> {
    if index.idxname.is_empty() {
        return Ok(false);
    }
    let Some(relation) = index.relation.as_ref() else {
        return Ok(false);
    };
    let table = if relation.schemaname.is_empty() {
        quote_ident(&relation.relname)
    } else {
        crate::ident::qualified_table(&relation.schemaname, &relation.relname)
    };
    // The index is created in the table's schema. A pending key flushed ahead of
    // this statement already owns that name, so plain PostgreSQL rejects it.
    let taken: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class existing \
             WHERE existing.relname = $2 AND existing.relnamespace = ( \
               SELECT c.relnamespace FROM pg_catalog.pg_class c \
               WHERE c.oid = pg_catalog.to_regclass($1))) \
             OR EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k \
             JOIN pg_catalog.pg_class r ON r.oid = k.conrelid \
             WHERE k.conname = $2 AND r.relnamespace = ( \
               SELECT c.relnamespace FROM pg_catalog.pg_class c \
               WHERE c.oid = pg_catalog.to_regclass($1)))",
            &[&table, &index.idxname],
        )
        .await?
        .get(0);
    Ok(taken)
}

async fn key_conflicts_with_catalog(
    client: &impl GenericClient,
    classified: &super::classify::Classified,
    schema: &str,
) -> Result<bool, SchemalaneError> {
    for entry in classified
        .deferred
        .iter()
        .filter(|entry| entry.kind.is_key_constraint())
    {
        let relation = crate::ident::qualified_table(schema, &entry.relation_name);
        if entry.kind == super::DeferredKind::PrimaryKey {
            let exists: bool = client
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k \
                     WHERE k.conrelid = pg_catalog.to_regclass($1) \
                       AND k.contype = 'p' AND k.conparentid = 0)",
                    &[&relation],
                )
                .await?
                .get(0);
            if exists {
                return Ok(true);
            }
        }
        let Some(name) = entry.object_name.as_deref() else {
            continue;
        };
        let taken: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2) \
                 OR EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k \
                 JOIN pg_catalog.pg_class r ON r.oid = k.conrelid \
                 JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace \
                 WHERE n.nspname = $1 AND k.conname = $2)",
                &[&schema, &name],
            )
            .await?
            .get(0);
        if taken {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn keys_still_eligible(
    client: &impl GenericClient,
    classified: &super::classify::Classified,
    creating: bool,
    relation: &str,
) -> Result<bool, SchemalaneError> {
    let version = server_version_num(client).await?;
    let mut columns = Vec::new();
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
            columns.push(name.to_owned());
        }
    }
    if creating {
        return Ok(true);
    }
    ordinary_key_columns(client, relation, &columns).await
}

async fn ordinary_key_columns(
    client: &impl GenericClient,
    relation: &str,
    columns: &[String],
) -> Result<bool, SchemalaneError> {
    if columns.is_empty() {
        return Ok(false);
    }
    Ok(client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c \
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
            &[&relation, &columns],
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
        || !keys_still_eligible(client, &classified, false, &relation_expression(entry)).await?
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
    index_name: &str,
) -> Result<(), SchemalaneError> {
    let contype = entry.kind.constraint_type().unwrap_or('p').to_string();
    let exists: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint \
             WHERE conrelid = pg_catalog.to_regclass($1) AND conname = $2 \
             AND contype::text = $3 AND conparentid = 0)",
            &[&relation_expression(entry), &name, &contype],
        )
        .await?
        .get(0);
    if exists {
        return Ok(());
    }
    client
        .batch_execute(&key_promote_sql(&entry.sql, name, index_name)?)
        .await?;
    Ok(())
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
    fn key_build_uses_unique_index_then_using_index() {
        let sql = "ALTER TABLE ledger ADD CONSTRAINT ledger_pk PRIMARY KEY (id)";
        let index = key_index_sql(sql, "ledger_pk", false).expect("index");
        assert!(index.contains("CREATE UNIQUE INDEX"), "{index}");
        assert!(index.contains("ledger_pk"), "{index}");
        assert!(index.contains("(id)"), "{index}");
        assert!(!index.contains("CONCURRENTLY"), "{index}");
        let concurrent = key_index_sql(sql, "ledger_pk", true).expect("concurrent");
        assert!(concurrent.contains("CONCURRENTLY"), "{concurrent}");
        let promote = key_promote_sql(sql, "ledger_pk", "ledger_pk").expect("promote");
        assert!(promote.contains("USING INDEX"), "{promote}");
        assert!(promote.contains("PRIMARY KEY"), "{promote}");
        assert!(promote.contains("ledger_pk"), "{promote}");
    }

    #[test]
    fn promote_omits_nulls_not_distinct_already_stored_on_the_index() {
        let sql = "ALTER TABLE t ADD CONSTRAINT t_a_key UNIQUE NULLS NOT DISTINCT (a)";
        let index = key_index_sql(sql, "__schemalane_key_abc", false).expect("index");
        assert!(index.contains("NULLS NOT DISTINCT"), "{index}");
        assert!(index.contains("__schemalane_key_abc"), "{index}");
        let promote = key_promote_sql(sql, "t_a_key", "__schemalane_key_abc").expect("promote");
        assert!(promote.contains("USING INDEX"), "{promote}");
        assert!(promote.contains("t_a_key"), "{promote}");
        assert!(promote.contains("__schemalane_key_abc"), "{promote}");
        assert!(
            !promote.to_ascii_uppercase().contains("NULLS NOT DISTINCT"),
            "{promote}"
        );
    }

    #[test]
    fn generated_constraint_names_follow_table_and_columns() {
        assert_eq!(make_object_name("ledger", None, "pkey"), "ledger_pkey");
        assert_eq!(
            make_object_name("ledger", Some("code"), "key"),
            "ledger_code_key"
        );
        assert_eq!(make_object_name("ledger", None, "pkey1"), "ledger_pkey1");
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
