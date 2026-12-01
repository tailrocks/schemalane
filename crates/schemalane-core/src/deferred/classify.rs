//! Statement classification for deferral: which statements of a migration are moved into the
//! deferred set, and which later statements force deferred entries to be applied early.

use pg_query::NodeEnum;
use pg_query::protobuf::{
    AlterTableCmd, AlterTableStmt, AlterTableType, ColumnDef, ConstrType, Constraint, CreateStmt,
    DropBehavior, IndexStmt, Node, ObjectType, RangeVar, SortByDir, SortByNulls,
};

use super::{DeferPolicy, DeferredEntry, DeferredKind};
use crate::SchemalaneError;
use crate::sql_analysis::ParsedSqlStatement;

/// One statement to store in the deferred set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NewEntry {
    pub(crate) kind: DeferredKind,
    pub(crate) relation_schema: Option<String>,
    pub(crate) relation_name: String,
    pub(crate) referenced_relation: Option<String>,
    pub(crate) object_name: Option<String>,
    pub(crate) sql: String,
    pub(crate) idents: Vec<String>,
}

/// Result of classifying one migration statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Classified {
    /// SQL still to execute now, or `None` when the whole statement is deferred.
    pub(crate) run: Option<String>,
    /// Statements moved into the deferred set, in execution order.
    pub(crate) deferred: Vec<NewEntry>,
}

impl Classified {
    fn passthrough(statement: &ParsedSqlStatement) -> Self {
        Self {
            run: Some(statement.sql.clone()),
            deferred: Vec::new(),
        }
    }
}

fn internal(error: &pg_query::Error) -> SchemalaneError {
    SchemalaneError::Internal(format!("failed to deparse a deferred statement: {error}"))
}

fn deparse(node: &NodeEnum) -> Result<String, SchemalaneError> {
    node.deparse(pg_query::DeparseOptions::default())
        .map_err(|error| internal(&error))
}

fn wrap(node: NodeEnum) -> Node {
    Node { node: Some(node) }
}

fn relation_parts(relation: &RangeVar) -> (Option<String>, String) {
    let schema = (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone());
    (schema, relation.relname.clone())
}

fn non_empty(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_owned())
}

/// Classifies one parsed migration statement under `policy`.
pub(crate) fn classify(
    statement: &ParsedSqlStatement,
    policy: DeferPolicy,
) -> Result<Classified, SchemalaneError> {
    match statement.node.as_ref().and_then(|node| node.node.as_ref()) {
        Some(NodeEnum::IndexStmt(index)) => Ok(classify_index(statement, index, policy)),
        Some(NodeEnum::AlterTableStmt(alter)) => classify_alter_table(statement, alter, policy),
        Some(NodeEnum::CreateStmt(create)) => classify_create_table(statement, create, policy),
        _ => Ok(Classified::passthrough(statement)),
    }
}

fn classify_index(
    statement: &ParsedSqlStatement,
    index: &IndexStmt,
    policy: DeferPolicy,
) -> Classified {
    if !defers_index(index, policy) {
        return Classified::passthrough(statement);
    }
    let Some(relation) = index.relation.as_ref() else {
        return Classified::passthrough(statement);
    };
    let (relation_schema, relation_name) = relation_parts(relation);
    Classified {
        run: None,
        deferred: vec![NewEntry {
            kind: if index.unique {
                DeferredKind::UniqueIndex
            } else {
                DeferredKind::Index
            },
            relation_schema,
            relation_name,
            referenced_relation: None,
            object_name: non_empty(&index.idxname),
            sql: statement.sql.clone(),
            idents: idents_in(&NodeEnum::IndexStmt(Box::new(index.clone()))),
        }],
    }
}

pub(crate) fn defers_index(index: &IndexStmt, policy: DeferPolicy) -> bool {
    let wanted = if index.unique {
        policy.unique_indexes
    } else {
        policy.secondary_indexes
    };
    // Restrict the syntax eligible for deferral. Expressions, predicates, explicit operator
    // classes and similar forms run at their original position. This syntax check cannot establish
    // the trustworthiness of a column's implicit type, operator class or collation dependencies.
    wanted
        && !index.primary
        && !index.isconstraint
        && !index.if_not_exists
        && !index.nulls_not_distinct
        && matches!(index.access_method.as_str(), "" | "btree")
        && index.table_space.is_empty()
        && index.options.is_empty()
        && index.where_clause.is_none()
        && index.exclude_op_names.is_empty()
        && index.idxcomment.is_empty()
        && index.index_oid == 0
        && index.old_number == 0
        && index.old_create_subid == 0
        && index.old_first_relfilelocator_subid == 0
        && !index.iswithoutoverlaps
        && !index.deferrable
        && !index.initdeferred
        && !index.transformed
        && !index.reset_default_tblspc
        && !index.index_params.is_empty()
        && index.index_params.iter().all(plain_index_column)
        && index.index_including_params.iter().all(plain_index_column)
        && index
            .relation
            .as_ref()
            .is_some_and(|relation| relation.relpersistence != "t")
}

fn plain_index_column(node: &Node) -> bool {
    let Some(NodeEnum::IndexElem(column)) = node.node.as_ref() else {
        return false;
    };
    !column.name.is_empty()
        && column.expr.is_none()
        && column.indexcolname.is_empty()
        && column.collation.is_empty()
        && column.opclass.is_empty()
        && column.opclassopts.is_empty()
        && matches!(
            SortByDir::try_from(column.ordering),
            Ok(SortByDir::SortbyDefault | SortByDir::SortbyAsc | SortByDir::SortbyDesc)
        )
        && matches!(
            SortByNulls::try_from(column.nulls_ordering),
            Ok(SortByNulls::SortbyNullsDefault
                | SortByNulls::SortbyNullsFirst
                | SortByNulls::SortbyNullsLast)
        )
}

fn foreign_key(node: &Node) -> Option<&Constraint> {
    match node.node.as_ref()? {
        NodeEnum::Constraint(constraint)
            if constraint.contype == ConstrType::ConstrForeign as i32 =>
        {
            Some(constraint)
        }
        _ => None,
    }
}

fn add_constraint_cmd(constraint: Constraint) -> Node {
    wrap(NodeEnum::AlterTableCmd(Box::new(AlterTableCmd {
        subtype: AlterTableType::AtAddConstraint as i32,
        behavior: DropBehavior::DropRestrict as i32,
        def: Some(Box::new(wrap(NodeEnum::Constraint(Box::new(constraint))))),
        ..AlterTableCmd::default()
    })))
}

fn alter_table_sql(
    relation: &RangeVar,
    cmds: Vec<Node>,
    missing_ok: bool,
) -> Result<String, SchemalaneError> {
    deparse(&NodeEnum::AlterTableStmt(AlterTableStmt {
        relation: Some(relation.clone()),
        cmds,
        objtype: ObjectType::ObjectTable as i32,
        missing_ok,
    }))
}

fn fk_entry(
    relation: &RangeVar,
    constraint: &Constraint,
    cmd: Node,
    missing_ok: bool,
) -> Result<NewEntry, SchemalaneError> {
    let (relation_schema, relation_name) = relation_parts(relation);
    Ok(NewEntry {
        kind: DeferredKind::ForeignKey,
        relation_schema,
        relation_name,
        referenced_relation: constraint
            .pktable
            .as_ref()
            .map(|pktable| pktable.relname.clone()),
        object_name: non_empty(&constraint.conname),
        idents: idents_in(&NodeEnum::Constraint(Box::new(constraint.clone()))),
        sql: alter_table_sql(relation, vec![cmd], missing_ok)?,
    })
}

/// Removes foreign-key column constraints from `column` and returns them as table-level
/// constraints that name the column.
fn take_column_foreign_keys(column: &mut ColumnDef) -> Vec<Constraint> {
    // The column grammar emits these as separate nodes attached by PostgreSQL during
    // analysis. Keep the original column intact so no attribute can change owners.
    if column.constraints.iter().any(|node| {
        matches!(node.node.as_ref(), Some(NodeEnum::Constraint(constraint)) if matches!(
            ConstrType::try_from(constraint.contype),
            Ok(ConstrType::ConstrAttrDeferrable
                | ConstrType::ConstrAttrNotDeferrable
                | ConstrType::ConstrAttrDeferred
                | ConstrType::ConstrAttrImmediate
                | ConstrType::ConstrAttrEnforced
                | ConstrType::ConstrAttrNotEnforced)
        ))
    }) {
        return Vec::new();
    }
    let mut taken = Vec::new();
    let mut kept = Vec::new();
    for node in std::mem::take(&mut column.constraints) {
        if let Some(constraint) = foreign_key(&node) {
            let mut constraint = constraint.clone();
            constraint.fk_attrs = vec![wrap(NodeEnum::String(pg_query::protobuf::String {
                sval: column.colname.clone(),
            }))];
            taken.push(constraint);
        } else {
            kept.push(node);
        }
    }
    column.constraints = kept;
    taken
}

fn classify_alter_table(
    statement: &ParsedSqlStatement,
    alter: &AlterTableStmt,
    policy: DeferPolicy,
) -> Result<Classified, SchemalaneError> {
    let Some(relation) = alter.relation.as_ref() else {
        return Ok(Classified::passthrough(statement));
    };
    if !policy.foreign_keys
        || alter.objtype != ObjectType::ObjectTable as i32
        || alter.missing_ok
        || relation.relpersistence == "t"
        || !alter.cmds.iter().all(|cmd| {
            matches!(cmd.node.as_ref(), Some(NodeEnum::AlterTableCmd(cmd))
                if !cmd.missing_ok && is_additive_alter_cmd(cmd.subtype))
        })
    {
        return Ok(Classified::passthrough(statement));
    }
    let mut kept = Vec::new();
    let mut deferred = Vec::new();
    for cmd_node in &alter.cmds {
        let Some(NodeEnum::AlterTableCmd(cmd)) = cmd_node.node.as_ref() else {
            kept.push(cmd_node.clone());
            continue;
        };
        let def = cmd.def.as_deref().and_then(|def| def.node.as_ref());
        if cmd.subtype == AlterTableType::AtAddConstraint as i32
            && let Some(constraint) = cmd.def.as_deref().and_then(foreign_key)
        {
            deferred.push(fk_entry(
                relation,
                constraint,
                cmd_node.clone(),
                alter.missing_ok,
            )?);
        } else if cmd.subtype == AlterTableType::AtAddColumn as i32
            && let Some(NodeEnum::ColumnDef(column)) = def
        {
            let mut column = (**column).clone();
            let foreign_keys = take_column_foreign_keys(&mut column);
            if foreign_keys.is_empty() {
                if column
                    .constraints
                    .iter()
                    .any(|node| foreign_key(node).is_some())
                {
                    return Ok(Classified::passthrough(statement));
                }
                kept.push(cmd_node.clone());
                continue;
            }
            let mut stripped = (**cmd).clone();
            stripped.def = Some(Box::new(wrap(NodeEnum::ColumnDef(Box::new(column)))));
            kept.push(wrap(NodeEnum::AlterTableCmd(Box::new(stripped))));
            for constraint in foreign_keys {
                let cmd = add_constraint_cmd(constraint.clone());
                deferred.push(fk_entry(relation, &constraint, cmd, alter.missing_ok)?);
            }
        } else {
            kept.push(cmd_node.clone());
        }
    }
    if deferred.is_empty() {
        return Ok(Classified::passthrough(statement));
    }
    let run = if kept.is_empty() {
        None
    } else {
        Some(alter_table_sql(relation, kept, alter.missing_ok)?)
    };
    Ok(Classified { run, deferred })
}

fn classify_create_table(
    statement: &ParsedSqlStatement,
    create: &CreateStmt,
    policy: DeferPolicy,
) -> Result<Classified, SchemalaneError> {
    let Some(relation) = create.relation.as_ref() else {
        return Ok(Classified::passthrough(statement));
    };
    // `IF NOT EXISTS` may skip the whole definition, temporary tables vanish with the session,
    // and partitions inherit their foreign keys from the parent.
    if !policy.foreign_keys
        || create.if_not_exists
        || create.partbound.is_some()
        || relation.relpersistence == "t"
    {
        return Ok(Classified::passthrough(statement));
    }
    let mut stripped = create.clone();
    let mut constraints = Vec::new();
    let mut elements = Vec::with_capacity(stripped.table_elts.len());
    for element in std::mem::take(&mut stripped.table_elts) {
        match element.node.as_ref() {
            Some(NodeEnum::ColumnDef(column)) => {
                let mut column = (**column).clone();
                let foreign_keys = take_column_foreign_keys(&mut column);
                if column
                    .constraints
                    .iter()
                    .any(|node| foreign_key(node).is_some())
                {
                    return Ok(Classified::passthrough(statement));
                }
                constraints.extend(foreign_keys);
                elements.push(wrap(NodeEnum::ColumnDef(Box::new(column))));
            }
            _ => {
                if let Some(constraint) = foreign_key(&element) {
                    constraints.push(constraint.clone());
                } else {
                    elements.push(element);
                }
            }
        }
    }
    if constraints.is_empty() {
        return Ok(Classified::passthrough(statement));
    }
    stripped.table_elts = elements;
    let mut deferred = Vec::with_capacity(constraints.len());
    for constraint in constraints {
        let cmd = add_constraint_cmd(constraint.clone());
        deferred.push(fk_entry(relation, &constraint, cmd, false)?);
    }
    Ok(Classified {
        run: Some(deparse(&NodeEnum::CreateStmt(stripped))?),
        deferred,
    })
}

fn is_additive_alter_cmd(subtype: i32) -> bool {
    [
        AlterTableType::AtAddColumn,
        AlterTableType::AtColumnDefault,
        AlterTableType::AtAddConstraint,
        AlterTableType::AtSetNotNull,
        AlterTableType::AtDropNotNull,
        AlterTableType::AtSetStatistics,
    ]
    .iter()
    .any(|kind| *kind as i32 == subtype)
}

/// Collects every identifier mentioned anywhere in a statement: relation, column, index and
/// constraint names (`DROP`, `ALTER ... RENAME`, `COMMENT ON`, column lists, ...). The result
/// is a superset; it is only used to decide whether two statements may interact.
pub(crate) fn idents_in(node: &NodeEnum) -> Vec<String> {
    const KEYS: [&str; 8] = [
        "sval",
        "relname",
        "name",
        "colname",
        "idxname",
        "conname",
        "indexname",
        "schemaname",
    ];
    fn walk(value: &serde_json::Value, names: &mut Vec<String>) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, child) in map {
                    match child {
                        serde_json::Value::String(name)
                            if KEYS.contains(&key.as_str()) && !name.is_empty() =>
                        {
                            names.push(name.clone());
                        }
                        _ => walk(child, names),
                    }
                }
            }
            serde_json::Value::Array(items) => items.iter().for_each(|item| walk(item, names)),
            _ => {}
        }
    }
    let mut names = Vec::new();
    if let Ok(value) = serde_json::to_value(node) {
        walk(&value, &mut names);
    }
    names.sort();
    names.dedup();
    names
}

fn dml_target(node: &NodeEnum) -> Option<&str> {
    let relation = match node {
        NodeEnum::DeleteStmt(stmt) if stmt.with_clause.is_none() => stmt.relation.as_ref(),
        NodeEnum::UpdateStmt(stmt) if stmt.with_clause.is_none() => stmt.relation.as_ref(),
        NodeEnum::InsertStmt(stmt) if stmt.with_clause.is_none() => stmt.relation.as_ref(),
        NodeEnum::MergeStmt(stmt) if stmt.with_clause.is_none() => stmt.relation.as_ref(),
        NodeEnum::CopyStmt(stmt) if stmt.is_from => stmt.relation.as_ref(),
        _ => None,
    };
    relation.map(|relation| relation.relname.as_str())
}

/// Returns the pending entries that must be applied before `node` executes so that it sees
/// the same schema it would see after a plain migration.
///
/// Every pending object is flushed unless `node` matches an allowlisted shape. Each shape is
/// one PostgreSQL statement form that cannot observe a pending index or foreign key, except
/// for the objects the shape resolves by name.
pub(crate) fn entries_to_flush<'a>(
    node: &NodeEnum,
    pending: &'a [DeferredEntry],
) -> Vec<&'a DeferredEntry> {
    if pending.is_empty() {
        return Vec::new();
    }
    let mut due = match observed(node, pending) {
        Observed::All => pending.iter().collect(),
        Observed::Only(due) => due,
    };
    for foreign_key in due
        .clone()
        .into_iter()
        .filter(|entry| entry.kind == DeferredKind::ForeignKey)
    {
        due.extend(pending.iter().filter(|index| {
            index.kind == DeferredKind::UniqueIndex
                && index.seq < foreign_key.seq
                && foreign_key.referenced_relation.as_deref() == Some(index.relation_name.as_str())
        }));
    }
    due.sort_unstable_by_key(|entry| entry.seq);
    due.dedup_by_key(|entry| entry.seq);
    due
}

enum Observed<'a> {
    All,
    Only(Vec<&'a DeferredEntry>),
}

fn observed<'a>(node: &NodeEnum, pending: &'a [DeferredEntry]) -> Observed<'a> {
    match node {
        // ALL DEFERRED sets a transaction flag. It does not look up constraints, and the flag
        // applies to foreign keys installed later in the same transaction.
        NodeEnum::ConstraintsSetStmt(stmt) if stmt.constraints.is_empty() && stmt.deferred => {
            Observed::Only(Vec::new())
        }
        // Any other SET CONSTRAINTS resolves constraint names, including generated names that
        // are not written in the statement. It reads pg_constraint, not non-constraint indexes.
        NodeEnum::ConstraintsSetStmt(_) => Observed::Only(
            pending
                .iter()
                .filter(|entry| entry.kind == DeferredKind::ForeignKey)
                .collect(),
        ),
        // INSERT, UPDATE, DELETE, MERGE, and COPY check the foreign keys and unique indexes of
        // the tables they write. A non-unique index is not consulted. Triggers, rules, and
        // policies are a separate catalog check in the migration runner.
        _ if let Some(target) = dml_target(node) => {
            Observed::Only(flush_for_dml(node, target, pending))
        }
        // ALTER TABLE is allowlisted per command. A reg* cast or a mentioned pending name can
        // see every deferred index and foreign key, which the plain command would also see.
        NodeEnum::AlterTableStmt(alter) if alter.objtype == ObjectType::ObjectTable as i32 => {
            let mut due = flush_for_alter_table(alter, pending);
            if depends_on_pending(node, pending) {
                due.extend(catalog_dependencies(pending));
            }
            Observed::Only(due)
        }
        // A plain CREATE TABLE resolves type names, the new relation name, constraint names,
        // and the unique index a foreign key references. It has no default, check, LIKE, or
        // inheritance expression that could call a function.
        NodeEnum::CreateStmt(create) if plain_create_table(create) => {
            Observed::Only(plain_table_observations(create, pending))
        }
        // A plain index build scans the named table's heap. With no expression and no
        // predicate, PostgreSQL does not call user code that could read another index. It does
        // resolve the new index name and the target table in pg_class.
        NodeEnum::IndexStmt(index) if plain_index_build(index) => {
            Observed::Only(index_name_hits(index, pending))
        }
        // These shapes do not resolve a pending index or foreign key. See `observes_nothing`.
        node if observes_nothing(node) => Observed::Only(Vec::new()),
        // A comment resolves one named object. PostgreSQL does not read a different pending
        // index. The named object is flushed so "missing" and "wrong relation kind" stay distinct.
        NodeEnum::CommentStmt(_) => Observed::Only(flush_for_comment(node, pending)),
        // A schema rename can move every pending object. A column rename propagates to
        // descendants whose names are absent from this statement.
        NodeEnum::RenameStmt(rename)
            if matches!(
                ObjectType::try_from(rename.rename_type),
                Ok(ObjectType::ObjectSchema | ObjectType::ObjectColumn)
            ) =>
        {
            Observed::All
        }
        NodeEnum::AlterTableStmt(_)
        | NodeEnum::RenameStmt(_)
        | NodeEnum::AlterObjectSchemaStmt(_) => {
            Observed::Only(flush_for_named_objects(node, pending))
        }
        // Dropping a parent can affect descendants absent from the parsed names.
        NodeEnum::DropStmt(drop) if drop.remove_type == ObjectType::ObjectTable as i32 => {
            Observed::All
        }
        NodeEnum::DropStmt(drop) if drop.remove_type == ObjectType::ObjectIndex as i32 => {
            let mut due = flush_for_named_objects(node, pending);
            due.extend(
                pending
                    .iter()
                    .filter(|entry| entry.kind == DeferredKind::ForeignKey),
            );
            Observed::Only(due)
        }
        // Not allowlisted: expressions, predicates, SQL bodies, %TYPE, LOCK, DO, views used as
        // the comment target of a pending index are handled above only when the name matches.
        // Every other statement can observe a pending object, so all of them are flushed.
        _ => Observed::All,
    }
}

/// Shapes whose execution cannot read a pending index or foreign key.
///
/// A plain plpgsql function stores its body as text. The built-in validator parses
/// that text and resolves `%TYPE`, which this shape excludes, and it does not execute
/// the body or call another validator. `CREATE TYPE ... AS ENUM` writes `pg_type` and
/// `pg_enum`. `SET`, `SHOW`, `LISTEN`, `NOTIFY`, `UNLISTEN`, and `CHECKPOINT` do not
/// resolve relations.
fn observes_nothing(node: &NodeEnum) -> bool {
    match node {
        NodeEnum::CreateFunctionStmt(function) => plain_plpgsql(function),
        NodeEnum::CreateEnumStmt(_)
        | NodeEnum::VariableSetStmt(_)
        | NodeEnum::VariableShowStmt(_)
        | NodeEnum::ListenStmt(_)
        | NodeEnum::NotifyStmt(_)
        | NodeEnum::UnlistenStmt(_)
        | NodeEnum::CheckPointStmt(_) => true,
        _ => false,
    }
}

fn plain_index_build(index: &IndexStmt) -> bool {
    index.where_clause.is_none()
        && index.exclude_op_names.is_empty()
        && !index.index_params.is_empty()
        && index
            .index_params
            .iter()
            .chain(&index.index_including_params)
            .all(plain_index_column)
}

fn index_name_hits<'a>(index: &IndexStmt, pending: &'a [DeferredEntry]) -> Vec<&'a DeferredEntry> {
    let mut names = Vec::new();
    if !index.idxname.is_empty() {
        names.push(index.idxname.as_str());
    }
    if let Some(relation) = &index.relation {
        names.push(relation.relname.as_str());
    }
    pending
        .iter()
        .filter(|entry| {
            entry.kind.is_index()
                && entry
                    .created_name()
                    .is_some_and(|name| names.contains(&name))
        })
        .collect()
}

fn plain_create_table(create: &CreateStmt) -> bool {
    create.inh_relations.is_empty()
        && create.partbound.is_none()
        && create.partspec.is_none()
        && create.of_typename.is_none()
        && create.options.is_empty()
        && create.tablespacename.is_empty()
        && create.access_method.is_empty()
        && !create.if_not_exists
        // The parser stores ONCOMMIT_NOOP for a table with no ON COMMIT clause.
        // PRESERVE, DELETE, and DROP belong to temporary tables.
        && create.oncommit == pg_query::protobuf::OnCommitAction::OncommitNoop as i32
        && create.relation.as_ref().is_some_and(|relation| {
            matches!(relation.relpersistence.as_str(), "" | "p")
        })
        && create.table_elts.iter().all(plain_table_element)
        && create.constraints.iter().all(plain_key_constraint)
        && create.nnconstraints.iter().all(plain_key_constraint)
}

fn plain_table_element(node: &Node) -> bool {
    match node.node.as_ref() {
        Some(NodeEnum::ColumnDef(column)) => plain_column(column),
        Some(NodeEnum::Constraint(_)) => plain_key_constraint(node),
        _ => false,
    }
}

fn plain_column(column: &ColumnDef) -> bool {
    let Some(ty) = &column.type_name else {
        return false;
    };
    !ty.pct_type
        && !ty.names.is_empty()
        && column.raw_default.is_none()
        && column.cooked_default.is_none()
        && column.identity.is_empty()
        && column.generated.is_empty()
        && column.coll_clause.is_none()
        && column.fdwoptions.is_empty()
        && column.constraints.iter().all(plain_key_constraint)
}

fn plain_key_constraint(node: &Node) -> bool {
    let Some(NodeEnum::Constraint(constraint)) = node.node.as_ref() else {
        return false;
    };
    let Ok(kind) = ConstrType::try_from(constraint.contype) else {
        return false;
    };
    matches!(
        kind,
        ConstrType::ConstrNull
            | ConstrType::ConstrNotnull
            | ConstrType::ConstrPrimary
            | ConstrType::ConstrUnique
            | ConstrType::ConstrForeign
            | ConstrType::ConstrAttrDeferrable
            | ConstrType::ConstrAttrNotDeferrable
            | ConstrType::ConstrAttrDeferred
            | ConstrType::ConstrAttrImmediate
            | ConstrType::ConstrAttrEnforced
            | ConstrType::ConstrAttrNotEnforced
    ) && constraint.raw_expr.is_none()
        && constraint.where_clause.is_none()
        && constraint.exclusions.is_empty()
        && constraint.options.is_empty()
        && constraint.indexname.is_empty()
        && constraint.indexspace.is_empty()
        && constraint.access_method.is_empty()
        && constraint.cooked_expr.is_empty()
        && constraint.generated_when.is_empty()
        && constraint.generated_kind.is_empty()
}

fn plain_table_observations<'a>(
    create: &CreateStmt,
    pending: &'a [DeferredEntry],
) -> Vec<&'a DeferredEntry> {
    let constraint_names = stated_constraint_names(create);
    let table_name = create.relation.as_ref().map(|rel| rel.relname.as_str());
    pending
        .iter()
        .filter(|entry| {
            table_name
                .is_some_and(|name| entry.kind.is_index() && entry.created_name() == Some(name))
                || create
                    .table_elts
                    .iter()
                    .chain(&create.constraints)
                    .any(|elt| references_unique_index(elt, entry))
                || constraint_names
                    .iter()
                    .any(|name| entry.created_name() == Some(name.as_str()))
        })
        .collect()
}

fn plain_plpgsql(function: &pg_query::protobuf::CreateFunctionStmt) -> bool {
    if function.is_procedure || function.sql_body.is_some() {
        return false;
    }
    let Some(language) = option_text(&function.options, "language") else {
        return false;
    };
    if !language.eq_ignore_ascii_case("plpgsql") {
        return false;
    }
    if !function.options.iter().all(|option| {
        let Some(NodeEnum::DefElem(elem)) = option.node.as_ref() else {
            return false;
        };
        matches!(
            elem.defname.to_ascii_lowercase().as_str(),
            "language" | "as"
        )
    }) {
        return false;
    }
    let Some(body) = as_body(&function.options) else {
        return false;
    };
    let body = body.to_ascii_lowercase();
    if body.contains("%type") || body.contains("%rowtype") {
        return false;
    }
    if function.return_type.as_ref().is_some_and(|ty| ty.pct_type) {
        return false;
    }
    function.parameters.iter().all(|param| {
        let Some(NodeEnum::FunctionParameter(param)) = param.node.as_ref() else {
            return false;
        };
        param.defexpr.is_none() && param.arg_type.as_ref().is_none_or(|ty| !ty.pct_type)
    })
}

fn catalog_dependencies(pending: &[DeferredEntry]) -> Vec<&DeferredEntry> {
    pending
        .iter()
        .filter(|entry| entry.kind.is_index() || entry.kind == DeferredKind::ForeignKey)
        .collect()
}

/// A reg* cast cannot be proved independent of pending indexes, and neither can a
/// statement that names one of those indexes or foreign keys.
fn depends_on_pending(node: &NodeEnum, pending: &[DeferredEntry]) -> bool {
    contains_reg_literal(node) || mentions_pending_object(node, pending)
}

/// True when `node` names a pending index or foreign key.
///
/// The index's own name is not a dependency: `CREATE INDEX idx_t_a ON other (a)`
/// collides with `idx_t_a` and must not install every other pending index.
fn mentions_pending_object(node: &NodeEnum, pending: &[DeferredEntry]) -> bool {
    let idents = idents_in(node);
    let own_name = match node {
        NodeEnum::IndexStmt(index) if !index.idxname.is_empty() => Some(index.idxname.as_str()),
        _ => None,
    };
    pending.iter().any(|entry| {
        if !(entry.kind.is_index() || entry.kind == DeferredKind::ForeignKey) {
            return false;
        }
        let Some(name) = entry.created_name() else {
            return false;
        };
        if own_name == Some(name) {
            return false;
        }
        idents.iter().any(|ident| ident == name)
    })
}

/// True when the statement binds a reg* value, including `regclass('name')`.
///
/// A failure to inspect the statement is treated as a literal: the caller flushes.
fn contains_reg_literal(node: &NodeEnum) -> bool {
    let Ok(value) = serde_json::to_value(node) else {
        return true;
    };
    reg_literal_value(&value)
}

fn reg_literal_value(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(map) => {
            cast_is_reg(map) || call_is_reg(map) || map.values().any(reg_literal_value)
        }
        serde_json::Value::Array(items) => items.iter().any(reg_literal_value),
        serde_json::Value::String(text) => text_has_reg_cast(text),
        _ => false,
    }
}

fn text_has_reg_cast(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.match_indices("::").any(|(index, _)| {
        let rest = &lower[index + 2..];
        let end = rest
            .find(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
            .unwrap_or(rest.len());
        is_reg_type(&rest[..end])
    })
}

fn option_text(options: &[Node], name: &str) -> Option<String> {
    let arg = option_arg(options, name)?;
    node_text(arg).map(str::to_owned)
}

fn as_body(options: &[Node]) -> Option<String> {
    let arg = option_arg(options, "as")?;
    match arg.node.as_ref()? {
        NodeEnum::List(list) => {
            let mut parts = Vec::new();
            for item in &list.items {
                parts.push(node_text(item)?);
            }
            (parts.len() == 1).then(|| parts[0].to_owned())
        }
        NodeEnum::String(value) => Some(value.sval.clone()),
        _ => None,
    }
}

fn option_arg<'a>(options: &'a [Node], name: &str) -> Option<&'a Node> {
    options.iter().find_map(|option| {
        let NodeEnum::DefElem(elem) = option.node.as_ref()? else {
            return None;
        };
        elem.defname
            .eq_ignore_ascii_case(name)
            .then_some(elem.arg.as_deref())
            .flatten()
    })
}

fn node_text(node: &Node) -> Option<&str> {
    match node.node.as_ref()? {
        NodeEnum::String(value) => Some(value.sval.as_str()),
        _ => None,
    }
}

fn cast_is_reg(map: &serde_json::Map<String, serde_json::Value>) -> bool {
    let Some(cast) = json_field(map, &["typeCast", "TypeCast", "type_cast"])
        .and_then(serde_json::Value::as_object)
    else {
        return false;
    };
    let Some(type_name) = json_field(cast, &["typeName", "type_name", "TypeName"]) else {
        return true;
    };
    let names = json_strings(type_name);
    names.is_empty() || names.iter().any(|name| is_reg_type(name))
}

fn call_is_reg(map: &serde_json::Map<String, serde_json::Value>) -> bool {
    let Some(call) = json_field(map, &["funcCall", "FuncCall", "func_call"])
        .and_then(serde_json::Value::as_object)
    else {
        return false;
    };
    let Some(func_name) = json_field(call, &["funcname", "funcName", "func_name"]) else {
        return true;
    };
    let names = json_strings(func_name);
    names.is_empty() || names.last().is_some_and(|name| is_reg_type(name))
}

fn json_field<'a>(
    map: &'a serde_json::Map<String, serde_json::Value>,
    names: &[&str],
) -> Option<&'a serde_json::Value> {
    map.iter()
        .find(|(key, _)| names.iter().any(|name| key.eq_ignore_ascii_case(name)))
        .map(|(_, value)| value)
}

fn json_strings(value: &serde_json::Value) -> Vec<String> {
    let mut names = Vec::new();
    collect_strings(value, &mut names);
    names
}

fn collect_strings(value: &serde_json::Value, names: &mut Vec<String>) {
    match value {
        serde_json::Value::String(text) => names.push(text.clone()),
        serde_json::Value::Array(items) => {
            for item in items {
                collect_strings(item, names);
            }
        }
        serde_json::Value::Object(map) => {
            for child in map.values() {
                collect_strings(child, names);
            }
        }
        _ => {}
    }
}

fn is_reg_type(name: &str) -> bool {
    const REG_TYPES: &[&str] = &[
        "regclass",
        "regcollation",
        "regconfig",
        "regdictionary",
        "regnamespace",
        "regoper",
        "regoperator",
        "regproc",
        "regprocedure",
        "regrole",
        "regtype",
    ];
    REG_TYPES.iter().any(|reg| name.eq_ignore_ascii_case(reg))
}

/// Flushes the deferred object a comment resolves, not every object on its table.
///
/// A relation comment looks the name up in `pg_class`. A constraint comment looks the
/// constraint name up in `pg_constraint`. Either lookup can see only that name.
fn flush_for_comment<'a>(node: &NodeEnum, pending: &'a [DeferredEntry]) -> Vec<&'a DeferredEntry> {
    let Some((kind, parts)) = comment_target(node) else {
        return pending.iter().collect();
    };
    match (kind, parts.as_slice()) {
        (ObjectType::ObjectIndex, [name] | [_, name])
        | (ObjectType::ObjectTabconstraint, [_, name] | [_, _, name]) => pending
            .iter()
            .filter(|entry| {
                entry.object_name.as_deref() == Some(*name)
                    || entry.resolved_name.as_deref() == Some(*name)
            })
            .collect(),
        (
            ObjectType::ObjectTable
            | ObjectType::ObjectView
            | ObjectType::ObjectMatview
            | ObjectType::ObjectSequence,
            [name] | [_, name],
        )
        | (ObjectType::ObjectColumn, [name, _] | [_, name, _]) => pending
            .iter()
            .filter(|entry| entry.kind.is_index() && entry.created_name() == Some(*name))
            .collect(),
        _ => pending.iter().collect(),
    }
}

fn comment_target(node: &NodeEnum) -> Option<(ObjectType, Vec<&str>)> {
    let NodeEnum::CommentStmt(comment) = node else {
        return None;
    };
    let NodeEnum::List(object) = comment.object.as_ref()?.node.as_ref()? else {
        return None;
    };
    let parts = object
        .items
        .iter()
        .map(|item| match item.node.as_ref() {
            Some(NodeEnum::String(value)) => Some(value.sval.as_str()),
            _ => None,
        })
        .collect::<Option<_>>()?;
    Some((ObjectType::try_from(comment.objtype).ok()?, parts))
}

fn flush_for_named_objects<'a>(
    node: &NodeEnum,
    pending: &'a [DeferredEntry],
) -> Vec<&'a DeferredEntry> {
    let names = idents_in(node);
    pending
        .iter()
        .filter(|entry| {
            entry_names(entry).any(|name| names.iter().any(|n| n == name))
                || (entry.created_name().is_none() && entry.kind.is_index())
        })
        .collect()
}

/// An immediate foreign key may rely on a previously deferred unique index.
fn references_unique_index(node: &Node, entry: &DeferredEntry) -> bool {
    if entry.kind != DeferredKind::UniqueIndex {
        return false;
    }
    if let Some(NodeEnum::ColumnDef(column)) = node.node.as_ref() {
        return column
            .constraints
            .iter()
            .any(|node| references_unique_index(node, entry));
    }
    foreign_key(node)
        .and_then(|constraint| constraint.pktable.as_ref())
        .is_some_and(|relation| relation.relname == entry.relation_name)
}

fn stated_constraint_names(create: &CreateStmt) -> Vec<String> {
    let mut names = Vec::new();
    collect_constraint_names(&create.table_elts, &mut names);
    collect_constraint_names(&create.constraints, &mut names);
    names
}

fn collect_constraint_names(nodes: &[Node], names: &mut Vec<String>) {
    for node in nodes {
        match node.node.as_ref() {
            Some(NodeEnum::Constraint(constraint)) if !constraint.conname.is_empty() => {
                names.push(constraint.conname.clone());
            }
            Some(NodeEnum::ColumnDef(column)) => {
                collect_constraint_names(&column.constraints, names);
            }
            _ => {}
        }
    }
}

/// Pending objects whose recorded name is an explicit constraint name in `node`.
fn explicit_constraint_entries<'a>(
    node: &Node,
    pending: &'a [DeferredEntry],
) -> Vec<&'a DeferredEntry> {
    let mut names = Vec::new();
    collect_constraint_names(std::slice::from_ref(node), &mut names);
    pending
        .iter()
        .filter(|entry| {
            names
                .iter()
                .any(|name| entry.created_name() == Some(name.as_str()))
                && (entry.kind == DeferredKind::ForeignKey || entry.kind.is_index())
        })
        .collect()
}

/// `ALTER TABLE` commands that propagate to descendants flush all entries.
fn flush_for_alter_table<'a>(
    alter: &AlterTableStmt,
    pending: &'a [DeferredEntry],
) -> Vec<&'a DeferredEntry> {
    let Some(relation) = alter
        .relation
        .as_ref()
        .map(|relation| relation.relname.as_str())
    else {
        return pending.iter().collect();
    };
    let mut due: Vec<&DeferredEntry> = Vec::new();
    for cmd in &alter.cmds {
        let Some(NodeEnum::AlterTableCmd(cmd)) = cmd.node.as_ref() else {
            return pending.iter().collect();
        };
        if cmd.subtype == AlterTableType::AtAddColumn as i32
            || cmd.subtype == AlterTableType::AtAlterColumnType as i32
            || cmd.subtype == AlterTableType::AtValidateConstraint as i32
            || matches!(cmd.def.as_ref().and_then(|def| def.node.as_ref()),
                Some(NodeEnum::Constraint(constraint)) if constraint.contype == ConstrType::ConstrCheck as i32)
        {
            due.extend(pending.iter().filter(|entry| {
                entry.kind == DeferredKind::ForeignKey || entry.kind == DeferredKind::UniqueIndex
            }));
        }
        if is_additive_alter_cmd(cmd.subtype) {
            if let Some(def) = cmd.def.as_ref() {
                due.extend(pending.iter().filter(|entry| {
                    references_unique_index(def, entry)
                        || matches!(def.node.as_ref(), Some(NodeEnum::Constraint(constraint))
                            if !constraint.indexname.is_empty() && entry.kind.is_index()
                                && entry.relation_name == relation
                                && entry.created_name().is_none_or(|name| name == constraint.indexname))
                }));
                due.extend(explicit_constraint_entries(def, pending));
            }
            continue;
        }
        let is = |kind: AlterTableType| kind as i32 == cmd.subtype;
        let matched: Vec<&DeferredEntry> = if is(AlterTableType::AtAttachPartition)
            || is(AlterTableType::AtDetachPartition)
            || is(AlterTableType::AtDetachPartitionFinalize)
        {
            // Partition changes can affect constraints and indexes on either side,
            // including descendants whose names are not present in this statement.
            pending.iter().collect()
        } else if is(AlterTableType::AtDropColumn)
            || is(AlterTableType::AtAlterColumnType)
            || is(AlterTableType::AtSetExpression)
            || is(AlterTableType::AtDropExpression)
        {
            // These changes can propagate to descendants and their dependencies.
            pending.iter().collect()
        } else if is(AlterTableType::AtDropConstraint) || is(AlterTableType::AtAlterConstraint) {
            // A parent constraint can own indexes on descendants referenced by FKs.
            pending
                .iter()
                .filter(|entry| entry.kind == DeferredKind::ForeignKey)
                .collect()
        } else if is(AlterTableType::AtValidateConstraint) {
            pending
                .iter()
                .filter(|entry| {
                    entry.kind == DeferredKind::ForeignKey
                        && (entry.relation_name == relation
                            && entry.created_name().is_none_or(|name| name == cmd.name))
                })
                .collect()
        } else {
            pending
                .iter()
                .filter(|entry| {
                    entry.relation_name == relation
                        || entry.referenced_relation.as_deref() == Some(relation)
                })
                .collect()
        };
        due.extend(matched);
    }
    due
}

fn entry_names(entry: &DeferredEntry) -> impl Iterator<Item = &str> {
    [
        Some(entry.relation_name.as_str()),
        entry.referenced_relation.as_deref(),
        entry.object_name.as_deref(),
        entry.resolved_name.as_deref(),
        entry.relation_schema.as_deref(),
    ]
    .into_iter()
    .flatten()
}

/// Table writes can check foreign keys or uniqueness, even without `ON CONFLICT`.
fn flush_for_dml<'a>(
    node: &NodeEnum,
    target: &str,
    pending: &'a [DeferredEntry],
) -> Vec<&'a DeferredEntry> {
    // Referential actions can recursively write any table in the FK graph. Installing
    // all pending foreign keys before an update or delete preserves that graph.
    let cascading_write = matches!(
        node,
        NodeEnum::DeleteStmt(_) | NodeEnum::UpdateStmt(_) | NodeEnum::MergeStmt(_)
    ) || matches!(node, NodeEnum::InsertStmt(insert) if insert.on_conflict_clause.is_some());
    let mutates_referenced_rows = matches!(
        node,
        NodeEnum::DeleteStmt(_) | NodeEnum::UpdateStmt(_) | NodeEnum::MergeStmt(_)
    ) || matches!(node, NodeEnum::InsertStmt(insert) if insert.on_conflict_clause.is_some());
    let writes_values = !matches!(node, NodeEnum::DeleteStmt(_));
    pending
        .iter()
        .filter(|entry| match entry.kind {
            DeferredKind::ForeignKey => {
                cascading_write
                    || writes_values && entry.relation_name == target
                    || mutates_referenced_rows
                        && entry.referenced_relation.as_deref() == Some(target)
            }
            DeferredKind::UniqueIndex => writes_values && entry.relation_name == target,
            DeferredKind::Index | DeferredKind::IndexComment | DeferredKind::ForeignKeyComment => {
                false
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deferred::DeferredStatus;
    use crate::sql_analysis::parse_sql_migration;

    fn classify_sql(sql: &str, policy: DeferPolicy) -> Classified {
        let statements = parse_sql_migration(sql).expect("parse");
        assert_eq!(statements.len(), 1);
        classify(&statements[0], policy).expect("classify")
    }

    fn default_policy() -> DeferPolicy {
        DeferPolicy::secondary_indexes_and_foreign_keys()
    }

    fn pending_entry(kind: DeferredKind, relation: &str, object: Option<&str>) -> DeferredEntry {
        DeferredEntry {
            seq: 1,
            version: "1".into(),
            script: "V1__x.sql".into(),
            statement_ordinal: 1,
            item_ordinal: 0,
            kind,
            relation_schema: None,
            relation_name: relation.into(),
            referenced_relation: None,
            object_name: object.map(ToOwned::to_owned),
            resolved_name: None,
            sql: String::new(),
            status: DeferredStatus::Pending,
            applied_on: None,
            execution_time_ms: None,
            flushed: false,
            idents: vec![relation.to_owned(), "a".to_owned()],
            staged_oid: None,
            created_oid: None,
            migration_checksum: None,
            index_started: false,
            semantic_settings: Vec::new(),
            index_oid: None,
            search_path: String::new(),
            target_schema: String::new(),
        }
    }

    fn node_of(sql: &str) -> NodeEnum {
        let statements = parse_sql_migration(sql).expect("parse");
        statements[0]
            .node
            .as_ref()
            .and_then(|node| node.node.clone())
            .expect("node")
    }

    #[test]
    fn dropping_an_unrelated_index_does_not_flush_a_named_index() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("good_idx"))];
        let due = entries_to_flush(&node_of("DROP INDEX CONCURRENTLY missing_idx"), &pending);
        assert_eq!(due.len(), 0);
    }

    #[test]
    fn partition_attachment_and_parent_constraint_drop_flush_foreign_keys() {
        let foreign_key = pending_entry(DeferredKind::ForeignKey, "child", Some("fk"));
        for sql in [
            "ALTER TABLE parent ATTACH PARTITION child FOR VALUES FROM (0) TO (10)",
            "ALTER TABLE parent DETACH PARTITION child",
            "ALTER TABLE parent DETACH PARTITION child FINALIZE",
            "ALTER TABLE parent DROP CONSTRAINT parent_pkey CASCADE",
            "ALTER TABLE parent ALTER CONSTRAINT fk DEFERRABLE",
        ] {
            assert_eq!(
                entries_to_flush(&node_of(sql), std::slice::from_ref(&foreign_key)).len(),
                1,
                "{sql}"
            );
        }
    }

    #[test]
    fn constraint_mode_flushes_foreign_keys_and_support_without_unrelated_indexes() {
        let mut foreign_key = pending_entry(DeferredKind::ForeignKey, "child", Some("fk"));
        foreign_key.seq = 3;
        foreign_key.referenced_relation = Some("parent".into());
        let mut unique = pending_entry(DeferredKind::UniqueIndex, "parent", Some("parent_u"));
        unique.seq = 2;
        let pending = [
            pending_entry(DeferredKind::Index, "other", Some("idx")),
            unique,
            foreign_key,
        ];
        for sql in [
            "SET CONSTRAINTS child_generated_fk DEFERRED",
            "SET CONSTRAINTS fk DEFERRED",
            "SET CONSTRAINTS ALL IMMEDIATE",
        ] {
            let due = entries_to_flush(&node_of(sql), &pending);
            assert_eq!(due.len(), 2, "{sql}");
            assert_eq!(due[0].kind, DeferredKind::UniqueIndex);
            assert_eq!(due[1].kind, DeferredKind::ForeignKey);
        }
    }

    #[test]
    fn retained_inline_foreign_key_preserves_generated_name_order() {
        for sql in [
            "CREATE TABLE c (FOREIGN KEY(id) REFERENCES p, id int REFERENCES q DEFERRABLE)",
            "ALTER TABLE c ADD FOREIGN KEY(id) REFERENCES p, ADD COLUMN other int REFERENCES q DEFERRABLE",
        ] {
            let classified = classify_sql(sql, default_policy());
            assert_eq!(classified.run.as_deref(), Some(sql));
            assert_eq!(classified.deferred, []);
        }
    }

    #[test]
    fn defers_secondary_index_verbatim() {
        let sql = "CREATE INDEX idx_a ON t (a)";
        let classified = classify_sql(sql, default_policy());
        assert_eq!(classified.run, None);
        assert_eq!(classified.deferred.len(), 1);
        let entry = &classified.deferred[0];
        assert_eq!(entry.kind, DeferredKind::Index);
        assert_eq!(entry.relation_name, "t");
        assert_eq!(entry.object_name.as_deref(), Some("idx_a"));
        assert_eq!(entry.sql, sql);
    }

    #[test]
    fn defers_only_recognized_plain_index_syntax() {
        for sql in [
            "CREATE INDEX idx ON t (lower(a))",
            "CREATE INDEX idx ON t (a) WHERE a IS NOT NULL",
            "CREATE INDEX idx ON t (a COLLATE \"C\")",
            "CREATE INDEX idx ON t (a text_pattern_ops)",
            "CREATE INDEX idx ON t USING hash (a)",
            "CREATE INDEX idx ON t (a) TABLESPACE other_space",
            "CREATE INDEX idx ON t (a) WITH (fillfactor = 80)",
            "CREATE UNIQUE INDEX idx ON t (a) NULLS NOT DISTINCT",
        ] {
            let classified = classify_sql(sql, default_policy().with_unique_indexes(true));
            assert_eq!(classified.run.as_deref(), Some(sql), "{sql}");
            assert_eq!(classified.deferred, [], "{sql}");
        }
        for sql in [
            "CREATE INDEX idx ON t USING btree (a DESC NULLS FIRST, b) INCLUDE (c)",
            "CREATE UNIQUE INDEX idx ON t (a)",
        ] {
            let classified = classify_sql(sql, default_policy().with_unique_indexes(true));
            assert_eq!(classified.run, None, "{sql}");
            assert_eq!(classified.deferred.len(), 1, "{sql}");
        }
    }

    #[test]
    fn only_index_is_classified_before_target_is_known() {
        let sql = "CREATE INDEX p_idx ON ONLY p (a)";
        let classified = classify_sql(sql, default_policy());
        assert_eq!(classified.run, None);
        assert_eq!(classified.deferred.len(), 1);
    }

    #[test]
    fn unique_index_is_kept_unless_policy_asks() {
        let sql = "CREATE UNIQUE INDEX u ON t (a)";
        let kept = classify_sql(sql, default_policy());
        assert_eq!(kept.run.as_deref(), Some(sql));
        assert_eq!(kept.deferred.len(), 0);
        let policy = default_policy().with_unique_indexes(true);
        let deferred = classify_sql(sql, policy);
        assert_eq!(deferred.deferred[0].kind, DeferredKind::UniqueIndex);
    }

    #[test]
    fn plain_statements_pass_through() {
        for sql in [
            "CREATE TABLE t (id int PRIMARY KEY, a int UNIQUE)",
            "INSERT INTO t VALUES (1)",
            "ALTER TABLE t ADD COLUMN b int",
            "ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0)",
        ] {
            let classified = classify_sql(sql, default_policy());
            assert_eq!(classified.run.as_deref(), Some(sql), "{sql}");
            assert!(classified.deferred.is_empty(), "{sql}");
        }
    }

    #[test]
    fn defers_alter_table_foreign_key() {
        let classified = classify_sql(
            "ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent (id) ON DELETE CASCADE",
            default_policy(),
        );
        assert_eq!(classified.run, None);
        let entry = &classified.deferred[0];
        assert_eq!(entry.kind, DeferredKind::ForeignKey);
        assert_eq!(entry.relation_name, "child");
        assert_eq!(entry.referenced_relation.as_deref(), Some("parent"));
        assert_eq!(entry.object_name.as_deref(), Some("child_parent_fk"));
        assert!(entry.sql.contains("FOREIGN KEY"), "{}", entry.sql);
        assert!(entry.sql.contains("ON DELETE CASCADE"), "{}", entry.sql);
    }

    #[test]
    fn alter_table_keeps_non_foreign_key_commands() {
        let classified = classify_sql(
            "ALTER TABLE child ADD COLUMN note text, ADD FOREIGN KEY (parent_id) REFERENCES parent (id)",
            default_policy(),
        );
        let run = classified.run.expect("remaining command runs");
        assert!(run.contains("ADD COLUMN note"), "{run}");
        assert!(!run.contains("FOREIGN KEY"), "{run}");
        assert_eq!(classified.deferred.len(), 1);
    }

    #[test]
    fn strips_inline_foreign_keys_from_create_table() {
        let classified = classify_sql(
            "CREATE TABLE child (id int PRIMARY KEY, parent_id int REFERENCES parent (id), other_id int, FOREIGN KEY (other_id) REFERENCES other (id))",
            default_policy(),
        );
        let run = classified.run.expect("table is still created");
        assert!(run.contains("PRIMARY KEY"), "{run}");
        assert!(!run.contains("REFERENCES"), "{run}");
        assert_eq!(classified.deferred.len(), 2);
        let first = &classified.deferred[0];
        assert!(
            first.sql.contains("FOREIGN KEY (parent_id)"),
            "{}",
            first.sql
        );
        assert_eq!(first.referenced_relation.as_deref(), Some("parent"));
        assert_eq!(
            classified.deferred[1].referenced_relation.as_deref(),
            Some("other")
        );
    }

    #[test]
    fn strips_add_column_foreign_key() {
        let classified = classify_sql(
            "ALTER TABLE child ADD COLUMN parent_id int REFERENCES parent (id)",
            default_policy(),
        );
        let run = classified.run.expect("column is still added");
        assert!(run.contains("ADD COLUMN parent_id"), "{run}");
        assert!(!run.contains("REFERENCES"), "{run}");
        assert!(
            classified.deferred[0]
                .sql
                .contains("FOREIGN KEY (parent_id)")
        );
    }

    #[test]
    fn create_table_if_not_exists_and_temp_tables_are_kept() {
        for sql in [
            "CREATE TABLE IF NOT EXISTS c (p int REFERENCES parent (id))",
            "CREATE TEMP TABLE c (p int REFERENCES parent (id))",
            "CREATE TABLE c (p int REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED)",
            "ALTER TABLE IF EXISTS c ADD CONSTRAINT fk FOREIGN KEY (p) REFERENCES p (id)",
            "ALTER TABLE c ADD COLUMN IF NOT EXISTS p int REFERENCES parent (id)",
            "ALTER TABLE c ADD COLUMN p int REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED",
            "ALTER TABLE c DROP COLUMN p, ADD COLUMN p int REFERENCES parent (id)",
            "CREATE INDEX IF NOT EXISTS i ON t (a)",
        ] {
            let classified = classify_sql(sql, default_policy());
            assert_eq!(classified.run.as_deref(), Some(sql));
            assert_eq!(classified.deferred.len(), 0);
        }
    }

    #[test]
    fn disabled_kinds_are_not_deferred() {
        let policy = DeferPolicy::none();
        for sql in [
            "CREATE INDEX i ON t (a)",
            "ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES parent (id)",
        ] {
            let classified = classify_sql(sql, policy);
            assert_eq!(classified.run.as_deref(), Some(sql));
            assert_eq!(classified.deferred.len(), 0);
        }
    }

    #[test]
    fn destructive_statements_flush_matching_entries() {
        let mut other = pending_entry(DeferredKind::Index, "other", Some("idx_other"));
        other.seq = 2;
        let pending = vec![
            pending_entry(DeferredKind::Index, "t", Some("idx_t_a")),
            other,
        ];
        let flush = |sql: &str| {
            entries_to_flush(&node_of(sql), &pending)
                .into_iter()
                .map(|entry| entry.relation_name.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(flush("DROP INDEX idx_t_a"), ["t"]);
        assert_eq!(flush("COMMENT ON INDEX idx_t_a IS 'x'"), ["t"]);
        assert_eq!(flush("CREATE INDEX idx_t_a ON other (a)"), ["t"]);
        assert_eq!(flush("ALTER INDEX idx_other RENAME TO idx_o2"), ["other"]);
        assert_eq!(flush("ALTER TABLE t DROP COLUMN a"), ["t", "other"]);
        assert_eq!(flush("ALTER TABLE t DROP COLUMN unrelated").len(), 2);
        assert_eq!(flush("ALTER TABLE t RENAME COLUMN a TO b"), ["t", "other"]);
        assert_eq!(flush("ALTER TABLE t RENAME COLUMN z TO y"), ["t", "other"]);
        assert_eq!(flush("ALTER TABLE t OWNER TO someone"), ["t"]);
        assert_eq!(
            flush("ALTER TABLE t ALTER COLUMN a TYPE bigint"),
            ["t", "other"]
        );
        assert_eq!(flush("DROP TABLE t"), ["t", "other"]);
        assert_eq!(flush("ALTER TABLE t RENAME TO t2"), ["t"]);
        assert_eq!(flush("DROP TABLE unrelated").len(), 2);
        assert_eq!(flush("DO $$ BEGIN PERFORM 1; END $$").len(), 2);
    }

    #[test]
    fn sql_standard_bodies_and_reg_literals_flush_pending_objects() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("t_idx"))];
        let flush = |sql: &str| entries_to_flush(&node_of(sql), &pending).len();
        for sql in [
            "CREATE FUNCTION child_noop() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
            "CREATE FUNCTION child_noop() RETURNS integer LANGUAGE sql RETURN 1",
            "CREATE FUNCTION idx_oid() RETURNS regclass LANGUAGE sql RETURN 't_idx'::regclass",
            "CREATE FUNCTION cast_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT CAST('other' AS regclass) $$",
            "CREATE FUNCTION qualified_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT 'other'::pg_catalog.regclass $$",
            "CREATE FUNCTION typed_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT regclass 'other' $$",
            "CREATE FUNCTION spaced_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT 'other' :: regclass $$",
            "CREATE FUNCTION call_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT regclass('t_idx') $$",
            "CREATE FUNCTION named_idx() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM t_idx $$",
            "CREATE FUNCTION idx_oid() RETURNS regclass LANGUAGE sql AS 'SELECT NULL'",
            "CREATE FUNCTION plain_idx() RETURNS int LANGUAGE sql AS $$ SELECT CAST(1 AS int) $$",
            "CREATE FUNCTION from_table() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM t $$",
            "DO $$ BEGIN PERFORM 't_idx'::regclass; END $$",
            "DO $$ BEGIN PERFORM 1; END $$",
            "CREATE INDEX partial_idx ON t (a) WHERE a IS NOT NULL AND 't_idx'::regclass IS NOT NULL",
            "CREATE INDEX partial_idx ON t (a) WHERE regclass('t_idx') IS NOT NULL",
            "CREATE INDEX partial_idx ON t (a) WHERE pg_catalog.regclass('t_idx') IS NOT NULL",
            "CREATE INDEX partial_idx ON t (a) WHERE regclass('other') IS NOT NULL",
            "CREATE INDEX partial_idx ON t (a) WHERE to_regclass('t_idx') IS NOT NULL",
            "CREATE INDEX partial_idx ON t (a) WHERE a IS NOT NULL",
            "CREATE INDEX call_idx ON t ((regclass('t_idx')))",
            "ALTER TABLE t ADD CONSTRAINT t_idx_seen CHECK (regclass('t_idx') IS NOT NULL)",
            "ALTER TABLE t ALTER COLUMN a SET DEFAULT (regclass('t_idx'))::int",
            "CREATE TABLE u (a int DEFAULT (regclass('t_idx'))::int)",
            "CREATE VIEW v AS SELECT 1 FROM t_idx",
            "LOCK TABLE t_idx IN ACCESS SHARE MODE",
        ] {
            assert_eq!(flush(sql), 1, "{sql}");
        }
        for sql in [
            "CREATE FUNCTION idx_oid() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 't_idx'::regclass; END $$",
            "CREATE FUNCTION cast_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN CAST('t_idx' AS regclass); END $$",
            "CREATE FUNCTION qualified_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 't_idx'::pg_catalog.regclass; END $$",
            "CREATE FUNCTION typed_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN regclass 't_idx'; END $$",
            "CREATE FUNCTION spaced_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 't_idx' :: regclass; END $$",
            "CREATE FUNCTION child_noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
            "CREATE FUNCTION call_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN regclass('t_idx'); END $$",
        ] {
            assert_eq!(flush(sql), 0, "{sql}");
        }
    }

    #[test]
    fn allowlisted_shapes_keep_three_indexes_and_foreign_key() {
        let mut second = pending_entry(DeferredKind::Index, "child", Some("child_extra"));
        second.seq = 2;
        let mut third = pending_entry(DeferredKind::Index, "parent", Some("parent_extra"));
        third.seq = 3;
        let mut foreign_key = pending_entry(DeferredKind::ForeignKey, "child", Some("child_fk"));
        foreign_key.seq = 4;
        let pending = vec![
            pending_entry(DeferredKind::Index, "child", Some("child_parent")),
            second,
            third,
            foreign_key,
        ];
        let flush = |sql: &str| entries_to_flush(&node_of(sql), &pending).len();
        for sql in [
            "CREATE FUNCTION child_noop() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 'child_parent'::regclass; END $$",
            "CREATE INDEX child_parent_brin ON child USING brin (parent_id)",
            "COMMENT ON TABLE child IS 'child rows'",
            "COMMENT ON COLUMN child.parent_id IS 'parent'",
            "CREATE TABLE notes (id bigint PRIMARY KEY, body bigint NOT NULL)",
            "CREATE INDEX notes_body ON notes (body)",
            "CREATE FUNCTION notes_touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
            "CREATE TYPE mood AS ENUM ('calm', 'busy')",
        ] {
            assert_eq!(flush(sql), 0, "{sql}");
        }
        // SQL bodies and predicates are planned or executed at creation. A trigger is
        // flushed here; the migration runner separately keeps a catalog-checked
        // BEFORE UPDATE trigger on an ordinary table.
        for sql in [
            "CREATE FUNCTION child_const() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$",
            "CREATE INDEX child_parent_open ON child (parent_id) WHERE parent_id > 0",
            "CREATE TRIGGER notes_touch BEFORE UPDATE ON notes FOR EACH ROW EXECUTE FUNCTION notes_touch()",
            "LOCK TABLE child IN ACCESS SHARE MODE",
            "CREATE FUNCTION input_type(child_parent.a%TYPE) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN $1; END $$",
        ] {
            assert_eq!(flush(sql), 4, "{sql}");
        }
    }

    #[test]
    fn additive_and_plain_dml_statements_do_not_flush() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("idx_t_a"))];
        for sql in [
            "ALTER TABLE t ADD COLUMN b int",
            "CREATE INDEX idx_b ON t (b)",
            "CREATE TYPE mood AS ENUM ('calm', 'busy')",
            "COMMENT ON TABLE t IS 'x'",
            "LISTEN migration_events",
            "NOTIFY migration_events",
            "UNLISTEN migration_events",
            "CHECKPOINT",
            "SET CONSTRAINTS ALL DEFERRED",
            "SET CONSTRAINTS ALL IMMEDIATE",
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET a = 1",
            "DELETE FROM t",
        ] {
            assert!(
                entries_to_flush(&node_of(sql), &pending).is_empty(),
                "{sql}"
            );
        }
        assert_eq!(
            entries_to_flush(&node_of("SELECT 1 FROM t"), &pending).len(),
            1
        );
        assert_eq!(
            entries_to_flush(
                &node_of("CREATE DOMAIN positive_int AS int CHECK (VALUE > 0)"),
                &pending
            )
            .len(),
            1
        );
    }

    #[test]
    fn dml_flushes_only_semantic_entries() {
        let mut foreign_key = pending_entry(DeferredKind::ForeignKey, "child", None);
        foreign_key.referenced_relation = Some("parent".into());
        let mut unique = pending_entry(DeferredKind::UniqueIndex, "t", Some("u"));
        unique.seq = 2;
        let pending = vec![foreign_key, unique];
        let count = |sql: &str| entries_to_flush(&node_of(sql), &pending).len();
        assert_eq!(count("DELETE FROM parent WHERE id = 1"), 1);
        assert_eq!(count("DELETE FROM child WHERE id = 1"), 1);
        assert_eq!(count("INSERT INTO child VALUES (1)"), 1);
        assert_eq!(count("COPY child FROM '/input'"), 1);
        assert_eq!(count("UPDATE child SET a = 1"), 1);
        assert_eq!(count("INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING"), 2);
        assert_eq!(count("INSERT INTO t VALUES (1)"), 1);
        assert_eq!(
            count("WITH written AS (INSERT INTO t VALUES (1)) SELECT 1"),
            2
        );
    }

    #[test]
    fn primary_key_comment_does_not_flush_index_or_foreign_key() {
        let mut foreign_key = pending_entry(DeferredKind::ForeignKey, "child", None);
        foreign_key.seq = 2;
        foreign_key.referenced_relation = Some("parent".into());
        let pending = vec![
            pending_entry(DeferredKind::Index, "child", Some("child_parent")),
            foreign_key,
        ];
        let due = entries_to_flush(
            &node_of("COMMENT ON CONSTRAINT child_pkey ON child IS 'primary key'"),
            &pending,
        );
        assert!(due.is_empty(), "{due:?}");
    }

    #[test]
    fn foreign_key_flush_includes_supporting_unique_index() {
        let mut foreign_key = pending_entry(DeferredKind::ForeignKey, "child", Some("fk"));
        foreign_key.seq = 2;
        foreign_key.referenced_relation = Some("parent".into());
        let unique = pending_entry(DeferredKind::UniqueIndex, "parent", Some("u"));
        let pending = vec![unique, foreign_key];
        assert_eq!(
            entries_to_flush(&node_of("INSERT INTO child VALUES (1)"), &pending)
                .iter()
                .map(|entry| entry.seq)
                .collect::<Vec<_>>(),
            [1, 2]
        );
        for sql in [
            "CREATE TABLE another (p int REFERENCES parent (a))",
            "ALTER TABLE another ADD FOREIGN KEY (p) REFERENCES parent (a)",
        ] {
            let due = entries_to_flush(&node_of(sql), &pending);
            assert_eq!(due.len(), 1, "{sql}");
            assert_eq!(due[0].seq, 1, "{sql}");
        }
        let due = entries_to_flush(
            &node_of("ALTER TABLE another ADD COLUMN p int REFERENCES parent (a)"),
            &pending,
        );
        assert_eq!(
            due.iter().map(|entry| entry.seq).collect::<Vec<_>>(),
            [1, 2]
        );
    }

    #[test]
    fn parent_column_changes_flush_foreign_keys_with_implicit_references() {
        let mut foreign_key = pending_entry(DeferredKind::ForeignKey, "child", Some("fk"));
        foreign_key.referenced_relation = Some("parent".into());
        let node = node_of("ALTER TABLE parent DROP COLUMN id");

        foreign_key.sql = "ALTER TABLE child ADD FOREIGN KEY (p) REFERENCES parent (other)".into();
        assert_eq!(
            entries_to_flush(&node, std::slice::from_ref(&foreign_key)).len(),
            1
        );
        foreign_key.sql = "ALTER TABLE child ADD FOREIGN KEY (p) REFERENCES parent".into();
        assert_eq!(entries_to_flush(&node, &[foreign_key]).len(), 1);
    }
}
