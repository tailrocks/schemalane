//! Deferred comments are attached to a named object in the same migration.

use pg_query::NodeEnum;
use pg_query::protobuf::ObjectType;
use std::collections::HashSet;
use std::time::Instant;
use tokio_postgres::{GenericClient, Transaction};

use super::classify::{NewEntry, idents_in};
use super::{DeferredEntry, DeferredKind, DeferredRepository, DeferredStatus};
use crate::SchemalaneError;
use crate::execute::millis_i32;
use crate::ident::{qualified_table, quote_ident};
use crate::sql_analysis::{ParsedSqlStatement, parse_sql_migration};

pub(super) struct Work {
    pub(super) entry: DeferredEntry,
    comments: Vec<DeferredEntry>,
}

impl Work {
    pub(super) fn new(entry: DeferredEntry, entries: &[DeferredEntry]) -> Self {
        let mut comments: Vec<_> = attached_comments(&entry, entries).cloned().collect();
        comments.sort_unstable_by_key(|comment| comment.statement_ordinal);
        Self { entry, comments }
    }

    pub(super) fn pending(entries: Vec<DeferredEntry>) -> Vec<Self> {
        let mut work: Vec<Self> = Vec::new();
        for entry in entries
            .into_iter()
            .filter(|entry| entry.status == DeferredStatus::Pending)
        {
            if entry.kind.is_comment() {
                let parent = work
                    .iter_mut()
                    .find(|parent| is_child(&parent.entry, &entry))
                    .expect(
                        "the sidecar loader verifies each comment has an earlier pending parent",
                    );
                parent.comments.push(entry);
            } else {
                work.push(Self {
                    entry,
                    comments: Vec::new(),
                });
            }
        }
        for parent in &mut work {
            parent
                .comments
                .sort_unstable_by_key(|comment| comment.statement_ordinal);
        }
        work
    }
}

struct Target<'a> {
    kind: DeferredKind,
    schema: Option<&'a str>,
    table: Option<&'a str>,
    name: &'a str,
    value: Option<&'a str>,
}

impl<'a> Target<'a> {
    fn parse(node: &'a NodeEnum) -> Option<Self> {
        let NodeEnum::CommentStmt(comment) = node else {
            return None;
        };
        let Some(NodeEnum::List(object)) = comment.object.as_ref()?.node.as_ref() else {
            return None;
        };
        let parts: Vec<_> = object
            .items
            .iter()
            .map(|node| match node.node.as_ref() {
                Some(NodeEnum::String(value)) => Some(value.sval.as_str()),
                _ => None,
            })
            .collect::<Option<_>>()?;
        let (kind, schema, table, name) = match (
            ObjectType::try_from(comment.objtype).ok()?,
            parts.as_slice(),
        ) {
            (ObjectType::ObjectIndex, [name]) => (DeferredKind::IndexComment, None, None, *name),
            (ObjectType::ObjectIndex, [schema, name]) => {
                (DeferredKind::IndexComment, Some(*schema), None, *name)
            }
            (ObjectType::ObjectTabconstraint, [table, name]) => {
                (DeferredKind::ForeignKeyComment, None, Some(*table), *name)
            }
            (ObjectType::ObjectTabconstraint, [schema, table, name]) => (
                DeferredKind::ForeignKeyComment,
                Some(*schema),
                Some(*table),
                *name,
            ),
            _ => return None,
        };
        Some(Self {
            kind,
            schema,
            table,
            name,
            // PostgreSQL treats both NULL and an empty string as removing a comment.
            value: (!comment.comment.is_empty()).then_some(comment.comment.as_str()),
        })
    }

    fn matches(&self, entry: &DeferredEntry) -> bool {
        entry.object_name.as_deref() == Some(self.name)
            && self
                .schema
                .is_none_or(|schema| schema == entry.target_schema)
            && self.table.is_none_or(|table| table == entry.relation_name)
    }

    fn matches_parent_kind(&self, parent: &DeferredEntry) -> bool {
        if self.kind == DeferredKind::IndexComment {
            parent.kind.is_index()
        } else {
            parent.kind == DeferredKind::ForeignKey || parent.kind.is_key_constraint()
        }
    }

    async fn binding_schemas(
        &self,
        client: &impl GenericClient,
    ) -> Result<Vec<String>, SchemalaneError> {
        if let Some(table) = self.table {
            let relation = self.schema.map_or_else(
                || quote_ident(table),
                |schema| qualified_table(schema, table),
            );
            let row = client.query_opt(
                "SELECT n.nspname::pg_catalog.text FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
                 WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)
                   AND c.relkind OPERATOR(pg_catalog.=) 'r'
                   AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid OPERATOR(pg_catalog.=) c.oid)
                   AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k
                                   WHERE k.conrelid OPERATOR(pg_catalog.=) c.oid AND k.conname OPERATOR(pg_catalog.=) $2)",
                &[&relation, &self.name],
            ).await?;
            return Ok(row.map_or_else(Vec::new, |row| vec![row.get(0)]));
        }

        let index = self.schema.map_or_else(
            || quote_ident(self.name),
            |schema| qualified_table(schema, self.name),
        );
        let row = client.query_one(
            "SELECT pg_catalog.to_regclass($1) IS NOT NULL, pg_catalog.current_schemas(true)::pg_catalog.text[]",
            &[&index],
        ).await?;
        // If another object already resolves under this name, let the normal flush
        // and PostgreSQL's name resolution run in the original migration context.
        if row.get::<_, bool>(0) {
            return Ok(Vec::new());
        }
        Ok(self
            .schema
            .map_or_else(|| row.get(1), |schema| vec![schema.to_owned()]))
    }
}

/// Existing primary, unique and check constraints are not pending foreign keys.
pub(super) async fn is_existing_unrelated_constraint(
    client: &impl GenericClient,
    node: &NodeEnum,
    pending: &[DeferredEntry],
) -> Result<bool, SchemalaneError> {
    let Some(target) = Target::parse(node) else {
        return Ok(false);
    };
    let Some(table) = target.table else {
        return Ok(false);
    };
    if pending.iter().any(|entry| {
        (target.matches_parent_kind(entry)
            && entry.relation_name == table
            && entry.object_name.as_deref() == Some(target.name))
            || (entry.kind.is_index() && entry.created_name() == Some(table))
    }) {
        return Ok(false);
    }
    let relation = target.schema.map_or_else(
        || quote_ident(table),
        |schema| qualified_table(schema, table),
    );
    Ok(client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k \
             WHERE k.conrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1) \
             AND k.conname OPERATOR(pg_catalog.=) $2 \
             AND k.contype::pg_catalog.text OPERATOR(pg_catalog.=) ANY (ARRAY['p', 'u', 'c']))",
            &[&relation, &target.name],
        )
        .await?
        .get(0))
}

/// Classifies comments only after their exact target is known.
pub(super) async fn classify_comment<'a>(
    client: &impl GenericClient,
    statement: &ParsedSqlStatement,
    script: &str,
    ordinal: i32,
    pending: &'a [DeferredEntry],
) -> Result<Option<(&'a DeferredEntry, NewEntry)>, SchemalaneError> {
    let Some(node) = statement.node.as_ref().and_then(|node| node.node.as_ref()) else {
        return Ok(None);
    };
    let Some(target) = Target::parse(node) else {
        return Ok(None);
    };
    if target.table.is_some_and(|table| {
        pending.iter().any(|entry| {
            entry.kind.is_index() && entry.created_name().is_none_or(|name| name == table)
        })
    }) {
        return Ok(None);
    }
    let schemas = target.binding_schemas(client).await?;
    let mut candidates = pending.iter().filter(|entry| {
        target.matches_parent_kind(entry)
            && target.matches(entry)
            && schemas.contains(&entry.target_schema)
    });
    let Some(parent) = candidates.next() else {
        return Ok(None);
    };
    // Get the candidate before checking its source, so a competing name from a
    // previous migration also prevents binding.
    if candidates.next().is_some()
        || parent.script != script
        || parent.statement_ordinal >= ordinal
        || parent.index_started
        || parent.staged_oid.is_some()
        || (parent.kind.is_index()
            && (pending.iter().any(|entry| {
                entry.kind.is_index()
                    && entry.object_name.is_none()
                    && schemas.contains(&entry.target_schema)
            }) || super::run::has_partitioned_index_target(
                client,
                &super::run::index_target_names(pending),
            )
            .await?))
    {
        return Ok(None);
    }

    Ok(Some((
        parent,
        NewEntry {
            kind: match parent.kind {
                DeferredKind::PrimaryKey => DeferredKind::PrimaryKeyComment,
                DeferredKind::UniqueConstraint => DeferredKind::UniqueConstraintComment,
                DeferredKind::ForeignKey => DeferredKind::ForeignKeyComment,
                _ if parent.kind.is_index() => DeferredKind::IndexComment,
                _ => target.kind,
            },
            relation_schema: parent.relation_schema.clone(),
            relation_name: parent.relation_name.clone(),
            referenced_relation: None,
            object_name: parent.object_name.clone(),
            sql: statement.sql.clone(),
            idents: idents_in(node),
        },
    )))
}

fn same_comment_target(target: DeferredKind, entry: DeferredKind) -> bool {
    target == entry
        || (target == DeferredKind::ForeignKeyComment
            && matches!(
                entry,
                DeferredKind::ForeignKeyComment
                    | DeferredKind::PrimaryKeyComment
                    | DeferredKind::UniqueConstraintComment
            ))
}

pub(super) fn matches_source(entry: &DeferredEntry, statement: &ParsedSqlStatement) -> bool {
    let Some(node) = statement.node.as_ref().and_then(|node| node.node.as_ref()) else {
        return false;
    };
    Target::parse(node).is_some_and(|target| {
        same_comment_target(target.kind, entry.kind)
            && target.matches(entry)
            && entry.idents == idents_in(node)
    }) && entry.sql == statement.sql
}

/// Record replacement by a SQL COMMENT that already ran in this transaction.
pub(crate) async fn supersede_comment(
    transaction: &Transaction<'_>,
    repository: &DeferredRepository,
    statement: &ParsedSqlStatement,
) -> Result<(), SchemalaneError> {
    let Some(target) = statement
        .node
        .as_ref()
        .and_then(|node| node.node.as_ref())
        .and_then(Target::parse)
    else {
        return Ok(());
    };
    if !repository.has_marker(transaction).await? {
        return Ok(());
    }
    repository.exists(transaction).await?;
    let relation = target.table.unwrap_or(target.name);
    let qualified = target.schema.map_or_else(
        || quote_ident(relation),
        |schema| qualified_table(schema, relation),
    );
    let row = if target.kind == DeferredKind::IndexComment {
        transaction
            .query_opt(
                "SELECT indexrelid FROM pg_catalog.pg_index
             WHERE indexrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)",
                &[&qualified],
            )
            .await?
    } else {
        transaction
            .query_opt(
                "SELECT oid, contype::pg_catalog.text FROM pg_catalog.pg_constraint
             WHERE conrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)
               AND conname OPERATOR(pg_catalog.=) $2
               AND contype::pg_catalog.text OPERATOR(pg_catalog.=) ANY (ARRAY['f', 'p', 'u'])
               AND conparentid OPERATOR(pg_catalog.=) 0",
                &[&qualified, &target.name],
            )
            .await?
    };
    if let Some(row) = row {
        let kind = if target.kind == DeferredKind::IndexComment {
            target.kind
        } else {
            match row.get::<_, String>(1).as_str() {
                "p" => DeferredKind::PrimaryKeyComment,
                "u" => DeferredKind::UniqueConstraintComment,
                _ => DeferredKind::ForeignKeyComment,
            }
        };
        repository
            .mark_comment_superseded(transaction, kind, row.get(0))
            .await?;
    }
    Ok(())
}

fn is_child(parent: &DeferredEntry, comment: &DeferredEntry) -> bool {
    let kind_matches = match comment.kind {
        DeferredKind::IndexComment => parent.kind.is_index(),
        DeferredKind::ForeignKeyComment => parent.kind == DeferredKind::ForeignKey,
        DeferredKind::PrimaryKeyComment => parent.kind == DeferredKind::PrimaryKey,
        DeferredKind::UniqueConstraintComment => parent.kind == DeferredKind::UniqueConstraint,
        _ => false,
    };
    kind_matches
        && parent.script == comment.script
        && parent.statement_ordinal == comment.item_ordinal
        && parent.statement_ordinal < comment.statement_ordinal
        && parent.seq < comment.seq
        && parent.target_schema == comment.target_schema
        && parent.relation_name == comment.relation_name
        && parent.object_name.is_some()
        && parent.object_name == comment.object_name
}

pub(super) fn attached_comments<'a>(
    parent: &'a DeferredEntry,
    entries: &'a [DeferredEntry],
) -> impl Iterator<Item = &'a DeferredEntry> {
    entries.iter().filter(|comment| is_child(parent, comment))
}

pub(super) fn validate_links(entries: &[DeferredEntry]) -> Result<(), SchemalaneError> {
    let mut origins = HashSet::new();
    for comment in entries.iter().filter(|entry| entry.kind.is_comment()) {
        let mut parents = entries.iter().filter(|parent| is_child(parent, comment));
        if parents.next().is_none_or(|parent| {
            parent.version != comment.version
                || parent.migration_checksum != comment.migration_checksum
                || parent.relation_schema != comment.relation_schema
                || !(parent.status == comment.status
                    || (parent.status == DeferredStatus::Applied
                        && comment.status == DeferredStatus::Superseded))
                || parent.flushed != comment.flushed
                || parent.created_oid != comment.created_oid
                || (parent.status == DeferredStatus::Applied
                    && parent.resolved_name != comment.resolved_name)
                || parent.search_path != comment.search_path
                || parent.semantic_settings != comment.semantic_settings
        }) || parents.next().is_some()
            || comment.referenced_relation.is_some()
            || comment.staged_oid.is_some()
            || comment.index_started
            || comment.index_oid.is_some()
            || (comment.status == DeferredStatus::Pending && comment.resolved_name.is_some())
            || !origins.insert((comment.script.as_str(), comment.statement_ordinal))
        {
            return Err(SchemalaneError::Validation(format!(
                "deferred comment {} has no unique matching parent",
                comment.seq
            )));
        }
    }
    Ok(())
}

fn value(entry: &DeferredEntry) -> Result<Option<String>, SchemalaneError> {
    let statements = parse_sql_migration(&entry.sql)?;
    if let [statement] = statements.as_slice()
        && let Some(node) = statement.node.as_ref().and_then(|node| node.node.as_ref())
        && let Some(target) = Target::parse(node)
        && same_comment_target(target.kind, entry.kind)
        && target.matches(entry)
    {
        return Ok(target.value.map(str::to_owned));
    }
    Err(SchemalaneError::Validation(format!(
        "invalid SQL for deferred comment {}",
        entry.seq
    )))
}

/// The caller must keep finalizing the parent and its comments in one transaction.
pub(super) async fn finish_work(
    client: &impl GenericClient,
    repository: &DeferredRepository,
    work: &Work,
    name: &str,
    elapsed: i32,
    flushed: bool,
    expected_oid: Option<u32>,
) -> Result<Vec<DeferredEntry>, SchemalaneError> {
    let parent = &work.entry;
    let applied = repository
        .mark_applied(
            client,
            parent.seq,
            Some(name),
            elapsed,
            flushed,
            expected_oid,
        )
        .await?;
    let mut entries = Vec::with_capacity(work.comments.len() + 1);
    for comment in &work.comments {
        let started = Instant::now();
        if comment.object_name.as_deref() != Some(name) {
            return Err(SchemalaneError::Validation(format!(
                "deferred comment {} target changed",
                comment.seq
            )));
        }
        let expected = value(comment)?;
        let literal: String = client
            .query_one(
                "SELECT pg_catalog.quote_nullable($1::pg_catalog.text)",
                &[&expected],
            )
            .await?
            .get(0);
        let sql = if parent.kind.is_index() {
            format!(
                "COMMENT ON INDEX {} IS {literal}",
                qualified_table(&parent.target_schema, name)
            )
        } else {
            format!(
                "COMMENT ON CONSTRAINT {} ON {} IS {literal}",
                quote_ident(name),
                qualified_table(&parent.target_schema, &parent.relation_name)
            )
        };
        client.batch_execute(&sql).await?;
        let (exists, matches) = check_catalog(client, &applied, expected.as_deref()).await?;
        if !exists || !matches {
            return Err(SchemalaneError::Validation(format!(
                "deferred comment {} did not attach to its recorded object",
                comment.seq
            )));
        }
        entries.push(
            repository
                .mark_comment_applied(
                    client,
                    comment.seq,
                    &applied,
                    millis_i32(started.elapsed().as_millis()),
                )
                .await?,
        );
    }
    entries.insert(0, applied);
    Ok(entries)
}

pub(super) async fn verify_comment(
    client: &impl GenericClient,
    entry: &DeferredEntry,
    entries: &[DeferredEntry],
) -> Result<(bool, bool, bool), SchemalaneError> {
    let parent = entries
        .iter()
        .find(|parent| is_child(parent, entry))
        .expect("validated by sidecar loader");
    let latest = entry.status != DeferredStatus::Superseded
        && attached_comments(parent, entries)
            .all(|other| other.statement_ordinal <= entry.statement_ordinal);
    if entry.status == DeferredStatus::Pending {
        return Ok((false, false, latest));
    }
    let (exists, matches) = check_catalog(client, parent, value(entry)?.as_deref()).await?;
    Ok((exists, matches, latest))
}

async fn check_catalog(
    client: &impl GenericClient,
    parent: &DeferredEntry,
    expected: Option<&str>,
) -> Result<(bool, bool), SchemalaneError> {
    let table = qualified_table(&parent.target_schema, &parent.relation_name);
    let name = parent.created_name();
    let row = if parent.kind.is_index() {
        let index = name.map(|name| qualified_table(&parent.target_schema, name));
        client.query_opt(
            "SELECT pg_catalog.obj_description(i.indexrelid, 'pg_class') FROM pg_catalog.pg_index i
             WHERE i.indrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)
               AND i.indexrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($2)
               AND i.indexrelid OPERATOR(pg_catalog.=) $3",
            &[&table, &index, &parent.created_oid],
        ).await?
    } else {
        client.query_opt(
            "SELECT pg_catalog.obj_description(k.oid, 'pg_constraint') FROM pg_catalog.pg_constraint k
             WHERE k.conrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)
               AND k.conname OPERATOR(pg_catalog.=) $2 AND k.oid OPERATOR(pg_catalog.=) $3
               AND k.contype::pg_catalog.text OPERATOR(pg_catalog.=) $4 AND k.conparentid OPERATOR(pg_catalog.=) 0",
            &[
                &table,
                &name,
                &parent.created_oid,
                &parent.kind.constraint_type().unwrap_or('f').to_string(),
            ],
        ).await?
    };
    Ok(row.map_or((false, false), |row| {
        (true, row.get::<_, Option<&str>>(0) == expected)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_qualified_targets_and_comment_text() {
        let statements = parse_sql_migration(
            r#"COMMENT ON INDEX "Other"."Index" IS E'a\\b';
               COMMENT ON CONSTRAINT "Key" ON "Other"."Table" IS 'it''s intact';
               COMMENT ON INDEX "Index" IS NULL;
               COMMENT ON CONSTRAINT "Key" ON "Table" IS '';
               COMMENT ON TABLE "Other"."Table" IS 'unsupported';"#,
        )
        .expect("parse comments");
        let parsed: Vec<_> = statements
            .iter()
            .map(|statement| {
                Target::parse(
                    statement
                        .node
                        .as_ref()
                        .and_then(|node| node.node.as_ref())
                        .expect("node"),
                )
                .map(|target| {
                    (
                        target.kind,
                        target.schema,
                        target.table,
                        target.name,
                        target.value,
                    )
                })
            })
            .collect();
        assert_eq!(
            parsed,
            [
                Some((
                    DeferredKind::IndexComment,
                    Some("Other"),
                    None,
                    "Index",
                    Some(r"a\b")
                )),
                Some((
                    DeferredKind::ForeignKeyComment,
                    Some("Other"),
                    Some("Table"),
                    "Key",
                    Some("it's intact")
                )),
                Some((DeferredKind::IndexComment, None, None, "Index", None)),
                Some((
                    DeferredKind::ForeignKeyComment,
                    None,
                    Some("Table"),
                    "Key",
                    None
                )),
                None,
            ]
        );
    }
}
