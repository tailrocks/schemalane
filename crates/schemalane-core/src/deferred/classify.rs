//! Statement classification for deferral: which statements of a migration are moved into the
//! deferred set, and which later statements force deferred entries to be applied early.

use pg_query::NodeEnum;
use pg_query::protobuf::{
    AlterTableCmd, AlterTableStmt, AlterTableType, ColumnDef, ConstrType, Constraint,
    CreateFunctionStmt, CreateStmt, DropBehavior, IndexElem, IndexStmt, Node, ObjectType, RangeVar,
    SortByDir, SortByNulls, TypeName,
};
use std::collections::HashSet;

use super::{DeferPolicy, DeferredEntry, DeferredKind};
use crate::SchemalaneError;
use crate::ident::{qualified_table, quote_ident};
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
    /// Statements moved into the deferred set, in dependency order: every key
    /// precedes every foreign key, whatever their order in the statement text.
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
///
/// Two primary keys in one statement stay in the statement, so PostgreSQL rejects it
/// inside its migration. PostgreSQL builds a statement's keys before its foreign keys,
/// and a foreign key may reference a key of the same statement. Replay follows record
/// order, so the keys are recorded first.
pub(crate) fn classify(
    statement: &ParsedSqlStatement,
    policy: DeferPolicy,
) -> Result<Classified, SchemalaneError> {
    let mut classified = match statement.node.as_ref().and_then(|node| node.node.as_ref()) {
        Some(NodeEnum::IndexStmt(index)) => Ok(classify_index(statement, index, policy)),
        Some(NodeEnum::AlterTableStmt(alter)) => classify_alter_table(statement, alter, policy),
        Some(NodeEnum::CreateStmt(create)) => classify_create_table(statement, create, policy),
        _ => Ok(Classified::passthrough(statement)),
    }?;
    let primary_keys = classified
        .deferred
        .iter()
        .filter(|entry| entry.kind == DeferredKind::PrimaryKey)
        .count();
    if primary_keys > 1 {
        return Ok(Classified::passthrough(statement));
    }
    classified.deferred.sort_by_key(|entry| match entry.kind {
        DeferredKind::PrimaryKey => 0,
        DeferredKind::UniqueConstraint => 1,
        DeferredKind::UniqueIndex => 2,
        DeferredKind::Index => 3,
        DeferredKind::ForeignKey => 4,
        DeferredKind::IndexComment
        | DeferredKind::ForeignKeyComment
        | DeferredKind::PrimaryKeyComment
        | DeferredKind::UniqueConstraintComment => 5,
    });
    Ok(classified)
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
    wanted && matches!(index.access_method.as_str(), "" | "btree") && simple_index_syntax(index)
}

pub(super) fn simple_index_syntax(index: &IndexStmt) -> bool {
    !index.primary
        && !index.isconstraint
        && !index.if_not_exists
        && !index.nulls_not_distinct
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

fn key_constraint(node: &Node) -> Option<&Constraint> {
    match node.node.as_ref()? {
        NodeEnum::Constraint(constraint) if key_kind(constraint).is_some() => Some(constraint),
        _ => None,
    }
}

fn key_kind(constraint: &Constraint) -> Option<DeferredKind> {
    match ConstrType::try_from(constraint.contype) {
        Ok(ConstrType::ConstrPrimary) => Some(DeferredKind::PrimaryKey),
        Ok(ConstrType::ConstrUnique) => Some(DeferredKind::UniqueConstraint),
        _ => None,
    }
}

fn policy_wants_key(kind: DeferredKind, policy: DeferPolicy) -> bool {
    match kind {
        DeferredKind::PrimaryKey => policy.primary_keys,
        DeferredKind::UniqueConstraint => policy.unique_constraints,
        _ => false,
    }
}

/// `USING INDEX` promotion keeps default btree sort. `DESC` and `NULLS FIRST` stay inline.
fn plain_key_item(node: &Node) -> Option<&str> {
    match node.node.as_ref()? {
        NodeEnum::String(value) if !value.sval.is_empty() => Some(value.sval.as_str()),
        NodeEnum::IndexElem(column) if default_sort_column(column) => Some(column.name.as_str()),
        _ => None,
    }
}

fn default_sort_column(column: &IndexElem) -> bool {
    !column.name.is_empty()
        && column.expr.is_none()
        && column.indexcolname.is_empty()
        && column.collation.is_empty()
        && column.opclass.is_empty()
        && column.opclassopts.is_empty()
        && matches!(
            SortByDir::try_from(column.ordering),
            Ok(SortByDir::SortbyDefault | SortByDir::SortbyAsc)
        )
        && matches!(
            SortByNulls::try_from(column.nulls_ordering),
            Ok(SortByNulls::SortbyNullsDefault | SortByNulls::SortbyNullsLast)
        )
}

fn key_form_ok(constraint: &Constraint) -> bool {
    !constraint.skip_validation
        && !constraint.is_no_inherit
        && !constraint.without_overlaps
        && constraint.exclusions.is_empty()
        && constraint.options.is_empty()
        && constraint.indexname.is_empty()
        && constraint.indexspace.is_empty()
        && constraint.where_clause.is_none()
        && matches!(constraint.access_method.as_str(), "" | "btree")
        && !constraint.reset_default_tblspc
        && constraint.raw_expr.is_none()
        && constraint.cooked_expr.is_empty()
        && constraint
            .including
            .iter()
            .all(|node| plain_key_item(node).is_some())
}

fn key_type_name(type_name: &TypeName) -> Option<String> {
    if type_name.setof
        || type_name.pct_type
        || !type_name.typmods.is_empty()
        || !type_name.array_bounds.is_empty()
    {
        return None;
    }
    let names: Vec<&str> = type_name
        .names
        .iter()
        .map(|node| match node.node.as_ref() {
            Some(NodeEnum::String(value)) => Some(value.sval.as_str()),
            _ => None,
        })
        .collect::<Option<_>>()?;
    match names.as_slice() {
        // PostgreSQL's column grammar treats these unqualified names as pseudo-types.
        ["smallserial" | "serial2"] => Some(qualified_table("pg_catalog", "int2")),
        ["serial" | "serial4"] => Some(qualified_table("pg_catalog", "int4")),
        ["bigserial" | "serial8"] => Some(qualified_table("pg_catalog", "int8")),
        [name] if supported_key_type(name) => Some(quote_ident(name)),
        ["pg_catalog", name] if supported_key_type(name) => {
            Some(qualified_table("pg_catalog", name))
        }
        _ => None,
    }
}

fn supported_key_type(name: &str) -> bool {
    matches!(name, "int2" | "int4" | "int8" | "bool" | "uuid" | "bytea")
}

fn column_has(column: &ColumnDef, wanted: impl Fn(ConstrType) -> bool) -> bool {
    column.constraints.iter().any(|node| {
        matches!(node.node.as_ref(), Some(NodeEnum::Constraint(constraint))
            if ConstrType::try_from(constraint.contype).is_ok_and(&wanted))
    })
}

/// The column grammar emits `DEFERRABLE`, `ENFORCED` and their opposites as separate
/// nodes that PostgreSQL attaches to the constraint before them. Removing a constraint
/// from such a column could hand its attribute to another one.
fn has_constraint_attribute(column: &ColumnDef) -> bool {
    column_has(column, |kind| {
        matches!(
            kind,
            ConstrType::ConstrAttrDeferrable
                | ConstrType::ConstrAttrNotDeferrable
                | ConstrType::ConstrAttrDeferred
                | ConstrType::ConstrAttrImmediate
                | ConstrType::ConstrAttrEnforced
                | ConstrType::ConstrAttrNotEnforced
        )
    })
}

fn column_key_blocked(column: &ColumnDef) -> bool {
    has_constraint_attribute(column)
        || column_has(column, |kind| kind == ConstrType::ConstrGenerated)
        || column.constraints.iter().any(|node| {
            matches!(node.node.as_ref(), Some(NodeEnum::Constraint(constraint))
                if constraint.contype == ConstrType::ConstrNotnull as i32 && constraint.is_no_inherit)
        })
}

fn column_key_type(column: &ColumnDef) -> Option<String> {
    if !column.generated.is_empty() || column.coll_clause.is_some() {
        return None;
    }
    key_type_name(column.type_name.as_ref()?)
}

fn column_key_ok(column: &ColumnDef, constraint: &Constraint) -> bool {
    key_form_ok(constraint)
        && constraint.keys.is_empty()
        && column_key_type(column).is_some()
        && !column_key_blocked(column)
}

fn named_column<'a>(create: &'a CreateStmt, name: &str) -> Option<&'a ColumnDef> {
    create
        .table_elts
        .iter()
        .find_map(|element| match element.node.as_ref() {
            Some(NodeEnum::ColumnDef(column)) if column.colname == name => Some(column.as_ref()),
            _ => None,
        })
}

/// The type of a key column taken from its definition, when a key on it is eligible.
pub(super) fn defined_key_column_type(column: &ColumnDef) -> Option<String> {
    if column_key_blocked(column) {
        return None;
    }
    column_key_type(column)
}

/// Columns that `node` defines and the catalog therefore cannot describe yet.
pub(super) fn defined_columns(node: &NodeEnum) -> Vec<&ColumnDef> {
    fn column(node: &Node) -> Option<&ColumnDef> {
        match node.node.as_ref() {
            Some(NodeEnum::ColumnDef(column)) => Some(column.as_ref()),
            _ => None,
        }
    }
    match node {
        NodeEnum::CreateStmt(create) => create.table_elts.iter().filter_map(column).collect(),
        NodeEnum::AlterTableStmt(alter) => alter
            .cmds
            .iter()
            .filter_map(|cmd| match cmd.node.as_ref() {
                Some(NodeEnum::AlterTableCmd(cmd))
                    if cmd.subtype == AlterTableType::AtAddColumn as i32 =>
                {
                    cmd.def.as_deref()
                }
                _ => None,
            })
            .filter_map(column)
            .collect(),
        _ => Vec::new(),
    }
}

fn explicit_key_columns(constraint: &Constraint) -> Option<Vec<&str>> {
    if !key_form_ok(constraint) || constraint.keys.is_empty() {
        return None;
    }
    let columns: Vec<&str> = constraint
        .keys
        .iter()
        .map(plain_key_item)
        .collect::<Option<_>>()?;
    // PostgreSQL rejects a repeated key column. `INCLUDE` may repeat one.
    let mut seen = HashSet::new();
    columns
        .iter()
        .all(|column| seen.insert(*column))
        .then_some(columns)
}

/// `NULL` beside a column's `PRIMARY KEY` is a conflict only PostgreSQL may judge:
/// stripping the key would leave a valid nullable column behind.
fn null_primary_key(column: &ColumnDef, constraint: &Constraint) -> bool {
    constraint.contype == ConstrType::ConstrPrimary as i32
        && column.constraints.iter().any(|node| {
            matches!(node.node.as_ref(), Some(NodeEnum::Constraint(other))
                if other.contype == ConstrType::ConstrNull as i32)
        })
}

/// Every key constraint of one column definition is eligible and new to `keys`.
fn column_keys_deferrable<'a>(
    column: &'a ColumnDef,
    policy: DeferPolicy,
    keys: &mut HashSet<Vec<&'a str>>,
) -> bool {
    column.constraints.iter().all(|node| {
        key_constraint(node).is_none_or(|constraint| {
            key_kind(constraint).is_some_and(|kind| {
                policy_wants_key(kind, policy)
                    && column_key_ok(column, constraint)
                    && !null_primary_key(column, constraint)
            }) && keys.insert(vec![column.colname.as_str()])
        })
    })
}

/// Keep all keys inline if one is ineligible or PostgreSQL could coalesce the keys.
fn create_keys_deferrable(create: &CreateStmt, policy: DeferPolicy) -> bool {
    if create.partspec.is_some() {
        return false;
    }
    let mut keys = HashSet::new();
    for element in &create.table_elts {
        match element.node.as_ref() {
            Some(NodeEnum::ColumnDef(column)) => {
                if !column_keys_deferrable(column, policy, &mut keys) {
                    return false;
                }
            }
            Some(NodeEnum::Constraint(constraint)) => {
                if let Some(kind) = key_kind(constraint) {
                    let Some(columns) = explicit_key_columns(constraint) else {
                        return false;
                    };
                    if !policy_wants_key(kind, policy)
                        || !columns.iter().all(|name| {
                            named_column(create, name)
                                .and_then(defined_key_column_type)
                                .is_some()
                        })
                        || !keys.insert(columns)
                    {
                        return false;
                    }
                }
            }
            // Copied indexes can interact with explicit primary and unique constraints.
            // CREATE_TABLE_LIKE_INDEXES is bit 6 in PostgreSQL's TableLikeClause.options.
            Some(NodeEnum::TableLikeClause(like)) if like.options & (1 << 6) != 0 => {
                return false;
            }
            _ => {}
        }
    }
    !keys.is_empty()
}

fn alter_keys_deferrable(alter: &AlterTableStmt, policy: DeferPolicy) -> bool {
    let mut keys = HashSet::new();
    for cmd_node in &alter.cmds {
        let Some(NodeEnum::AlterTableCmd(cmd)) = cmd_node.node.as_ref() else {
            return false;
        };
        let def = cmd.def.as_deref().and_then(|def| def.node.as_ref());
        if cmd.subtype == AlterTableType::AtAddConstraint as i32
            && let Some(NodeEnum::Constraint(constraint)) = def
            && let Some(kind) = key_kind(constraint)
        {
            let Some(columns) = explicit_key_columns(constraint) else {
                return false;
            };
            if !policy_wants_key(kind, policy) || !keys.insert(columns) {
                return false;
            }
        } else if cmd.subtype == AlterTableType::AtAddColumn as i32
            && let Some(NodeEnum::ColumnDef(column)) = def
            && !column_keys_deferrable(column, policy, &mut keys)
        {
            return false;
        }
    }
    !keys.is_empty()
}

fn key_entry(
    relation: &RangeVar,
    constraint: &Constraint,
    cmd: Node,
    missing_ok: bool,
) -> Result<NewEntry, SchemalaneError> {
    let Some(kind) = key_kind(constraint) else {
        return Err(SchemalaneError::Internal(
            "deferred key entry is not a primary key or unique constraint".to_owned(),
        ));
    };
    let (relation_schema, relation_name) = relation_parts(relation);
    Ok(NewEntry {
        kind,
        relation_schema,
        relation_name,
        referenced_relation: None,
        object_name: non_empty(&constraint.conname),
        idents: idents_in(&NodeEnum::Constraint(Box::new(constraint.clone()))),
        sql: alter_table_sql(relation, vec![cmd], missing_ok)?,
    })
}

fn take_column_keys(column: &mut ColumnDef) -> Vec<Constraint> {
    let mut taken = Vec::new();
    let mut kept = Vec::new();
    for node in std::mem::take(&mut column.constraints) {
        if let Some(constraint) = key_constraint(&node) {
            let mut constraint = constraint.clone();
            if constraint.keys.is_empty() {
                constraint.keys = vec![wrap(NodeEnum::String(pg_query::protobuf::String {
                    sval: column.colname.clone(),
                }))];
            }
            taken.push(constraint);
        } else {
            kept.push(node);
        }
    }
    column.constraints = kept;
    taken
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
    // Keep the original column intact so no attribute can change owners.
    if has_constraint_attribute(column) {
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
    let defer_keys = alter_keys_deferrable(alter, policy);
    if defer_keys && !policy.foreign_keys && alter.cmds.iter().any(|node| {
        match node.node.as_ref() {
            Some(NodeEnum::AlterTableCmd(cmd)) => cmd.def.as_deref().is_some_and(|def| {
                def.node.as_ref().is_some_and(|node| {
                    foreign_key(&wrap(node.clone())).is_some()
                        || matches!(node, NodeEnum::ColumnDef(column) if column.constraints.iter().any(|constraint| constraint.node.as_ref().is_some_and(|node| foreign_key(&wrap(node.clone())).is_some())))
                })
            }),
            _ => false,
        }
    }) {
        return Ok(Classified::passthrough(statement));
    }
    if alter.objtype != ObjectType::ObjectTable as i32
        || alter.missing_ok
        || relation.relpersistence == "t"
        || !alter.cmds.iter().all(|cmd| {
            matches!(cmd.node.as_ref(), Some(NodeEnum::AlterTableCmd(cmd))
                if !cmd.missing_ok && is_additive_alter_cmd(cmd.subtype))
        })
        || (!policy.foreign_keys && !defer_keys)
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
            if policy.foreign_keys {
                deferred.push(fk_entry(
                    relation,
                    constraint,
                    cmd_node.clone(),
                    alter.missing_ok,
                )?);
            } else {
                kept.push(cmd_node.clone());
            }
        } else if cmd.subtype == AlterTableType::AtAddConstraint as i32
            && defer_keys
            && let Some(constraint) = cmd.def.as_deref().and_then(|def| {
                def.node.as_ref().and_then(|node| match node {
                    NodeEnum::Constraint(constraint) => Some(constraint.as_ref()),
                    _ => None,
                })
            })
            && key_kind(constraint).is_some()
        {
            deferred.push(key_entry(
                relation,
                constraint,
                cmd_node.clone(),
                alter.missing_ok,
            )?);
        } else if cmd.subtype == AlterTableType::AtAddColumn as i32
            && let Some(NodeEnum::ColumnDef(column)) = def
        {
            let mut column = (**column).clone();
            let foreign_keys = if policy.foreign_keys {
                take_column_foreign_keys(&mut column)
            } else {
                Vec::new()
            };
            if policy.foreign_keys
                && foreign_keys.is_empty()
                && column
                    .constraints
                    .iter()
                    .any(|node| foreign_key(node).is_some())
            {
                return Ok(Classified::passthrough(statement));
            }
            let keys = if defer_keys {
                take_column_keys(&mut column)
            } else {
                Vec::new()
            };
            if foreign_keys.is_empty() && keys.is_empty() {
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
            for constraint in keys {
                let cmd = add_constraint_cmd(constraint.clone());
                deferred.push(key_entry(relation, &constraint, cmd, alter.missing_ok)?);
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
    let defer_keys = create_keys_deferrable(create, policy);
    if defer_keys && !policy.foreign_keys && create.table_elts.iter().any(|element| {
        foreign_key(element).is_some()
            || matches!(element.node.as_ref(), Some(NodeEnum::ColumnDef(column)) if column.constraints.iter().any(|constraint| constraint.node.as_ref().is_some_and(|node| foreign_key(&wrap(node.clone())).is_some())))
    }) {
        return Ok(Classified::passthrough(statement));
    }
    if create.if_not_exists
        || create.partbound.is_some()
        || relation.relpersistence == "t"
        || (!policy.foreign_keys && !defer_keys)
    {
        return Ok(Classified::passthrough(statement));
    }
    let mut stripped = create.clone();
    let mut deferred = Vec::new();
    let mut elements = Vec::with_capacity(stripped.table_elts.len());
    for element in std::mem::take(&mut stripped.table_elts) {
        match element.node.as_ref() {
            Some(NodeEnum::ColumnDef(column)) => {
                let mut column = (**column).clone();
                let foreign_keys = if policy.foreign_keys {
                    take_column_foreign_keys(&mut column)
                } else {
                    Vec::new()
                };
                if policy.foreign_keys
                    && column
                        .constraints
                        .iter()
                        .any(|node| foreign_key(node).is_some())
                {
                    return Ok(Classified::passthrough(statement));
                }
                let keys = if defer_keys {
                    take_column_keys(&mut column)
                } else {
                    Vec::new()
                };
                elements.push(wrap(NodeEnum::ColumnDef(Box::new(column))));
                for constraint in foreign_keys {
                    let cmd = add_constraint_cmd(constraint.clone());
                    deferred.push(fk_entry(relation, &constraint, cmd, false)?);
                }
                for constraint in keys {
                    let cmd = add_constraint_cmd(constraint.clone());
                    deferred.push(key_entry(relation, &constraint, cmd, false)?);
                }
            }
            _ => {
                if policy.foreign_keys
                    && let Some(constraint) = foreign_key(&element)
                {
                    let cmd = add_constraint_cmd(constraint.clone());
                    deferred.push(fk_entry(relation, constraint, cmd, false)?);
                } else if defer_keys && let Some(constraint) = key_constraint(&element) {
                    let cmd = add_constraint_cmd(constraint.clone());
                    deferred.push(key_entry(relation, constraint, cmd, false)?);
                } else {
                    elements.push(element);
                }
            }
        }
    }
    if deferred.is_empty() {
        return Ok(Classified::passthrough(statement));
    }
    stripped.table_elts = elements;
    Ok(Classified {
        run: Some(deparse(&NodeEnum::CreateStmt(stripped))?),
        deferred,
    })
}

pub(super) fn alter_is_deferred_foreign_key_only(alter: &AlterTableStmt) -> bool {
    let Some(relation) = alter.relation.as_ref() else {
        return false;
    };
    if alter.objtype != ObjectType::ObjectTable as i32
        || alter.missing_ok
        || relation.relpersistence == "t"
        || alter.cmds.is_empty()
    {
        return false;
    }
    alter.cmds.iter().all(|cmd_node| {
        let Some(NodeEnum::AlterTableCmd(cmd)) = cmd_node.node.as_ref() else {
            return false;
        };
        !cmd.missing_ok
            && cmd.subtype == AlterTableType::AtAddConstraint as i32
            && cmd
                .def
                .as_deref()
                .is_some_and(|def| foreign_key(def).is_some())
    })
}

fn named_object_hits<'a>(node: &NodeEnum, pending: &'a [DeferredEntry]) -> Vec<&'a DeferredEntry> {
    let names = idents_in(node);
    let NodeEnum::AlterTableStmt(alter) = node else {
        unreachable!("foreign-key-only ALTER is the only caller")
    };
    let referenced: Vec<&str> = alter
        .cmds
        .iter()
        .filter_map(|cmd| cmd.node.as_ref())
        .filter_map(|cmd| match cmd {
            NodeEnum::AlterTableCmd(cmd) => cmd.def.as_deref().and_then(foreign_key),
            _ => None,
        })
        .filter_map(|constraint| constraint.pktable.as_ref())
        .map(|table| table.relname.as_str())
        .collect();
    pending
        .iter()
        .filter(|entry| {
            entry.kind == DeferredKind::ForeignKey
                || ((entry.kind == DeferredKind::UniqueIndex || entry.kind.is_key_constraint())
                    && referenced.contains(&entry.relation_name.as_str()))
                || match entry.created_name() {
                    Some(name) => names.iter().any(|candidate| candidate == name),
                    None => entry.kind.is_index() || entry.kind.is_key_constraint(),
                }
        })
        .collect()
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
            (index.kind == DeferredKind::UniqueIndex || index.kind.is_key_constraint())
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
                .filter(|entry| {
                    entry.kind == DeferredKind::ForeignKey || entry.kind.is_key_constraint()
                })
                .collect(),
        ),
        // The runner checks generated key names against the live and pending namespaces.
        NodeEnum::CreateStmt(create) if plain_create_table(create) => {
            Observed::Only(plain_table_observations(create, pending))
        }
        // The runner separately checks that the target and operator classes are eligible.
        NodeEnum::IndexStmt(index) if plain_index_build(index) => {
            Observed::Only(index_name_hits(index, pending))
        }
        NodeEnum::CreateFunctionStmt(_) | NodeEnum::ViewStmt(_) if has_executable_input(node) => {
            Observed::All
        }
        NodeEnum::CreateFunctionStmt(function) => match function_body_names(function) {
            Some(body) => Observed::Only(definition_observations(node, body, pending)),
            None => Observed::All,
        },
        NodeEnum::ViewStmt(_) => Observed::Only(definition_observations(node, Vec::new(), pending)),
        NodeEnum::AlterTableStmt(alter) if alter_is_deferred_foreign_key_only(alter) => {
            Observed::Only(named_object_hits(node, pending))
        }
        // These shapes do not resolve a pending index or foreign key. See `observes_nothing`.
        node if observes_nothing(node) => Observed::Only(Vec::new()),
        // A comment resolves one named object. PostgreSQL does not read a different pending
        // index. The named object is flushed so "missing" and "wrong relation kind" stay distinct.
        NodeEnum::CommentStmt(_) => Observed::Only(flush_for_comment(node, pending)),
        NodeEnum::DropStmt(drop) if drop.remove_type == ObjectType::ObjectIndex as i32 => {
            let mut due = flush_for_named_objects(node, pending);
            due.extend(
                pending
                    .iter()
                    .filter(|entry| entry.kind == DeferredKind::ForeignKey),
            );
            Observed::Only(due)
        }
        // Other statements can allocate names or execute SQL that observes pending objects.
        _ => Observed::All,
    }
}

pub(super) fn function_language(function: &CreateFunctionStmt) -> Option<&'static str> {
    let named = function
        .options
        .iter()
        .find_map(|option| match option.node.as_ref() {
            Some(NodeEnum::DefElem(element)) if element.defname == "language" => {
                element.arg.as_deref().and_then(node_text)
            }
            _ => None,
        });
    match named {
        Some("sql") => Some("sql"),
        Some("plpgsql") => Some("plpgsql"),
        None if function.sql_body.is_some() => Some("sql"),
        _ => None,
    }
}

fn returns_trigger(function: &CreateFunctionStmt) -> bool {
    function.return_type.as_ref().is_some_and(|ty| {
        !ty.setof
            && !ty.pct_type
            && ty.array_bounds.is_empty()
            && matches!(
                ty.names
                    .iter()
                    .map(node_text)
                    .collect::<Vec<_>>()
                    .as_slice(),
                [Some("trigger")] | [Some("pg_catalog"), Some("trigger")]
            )
    })
}

fn has_executable_input(node: &NodeEnum) -> bool {
    fn is_regclass_input(call: &serde_json::Map<String, serde_json::Value>) -> bool {
        fn name(value: &serde_json::Value) -> Option<&str> {
            value
                .as_object()?
                .get("node")
                .unwrap_or(value)
                .as_object()?
                .get("String")?
                .as_object()?
                .get("sval")?
                .as_str()
        }

        call.get("funcname")
            .and_then(serde_json::Value::as_array)
            .and_then(|items| items.iter().map(name).collect::<Option<Vec<_>>>())
            .is_some_and(|names| {
                let name = match names.as_slice() {
                    ["pg_catalog", name] => *name,
                    _ => return false,
                };
                matches!(name, "regclass" | "to_regclass" | "pg_relation_size")
            })
    }

    fn has_literal(value: &serde_json::Value) -> bool {
        match value {
            serde_json::Value::Object(map) => {
                map.contains_key("AConst") || map.values().any(has_literal)
            }
            serde_json::Value::Array(items) => items.iter().any(has_literal),
            _ => false,
        }
    }

    fn is_unknown_literal(value: &serde_json::Value) -> bool {
        value
            .as_object()
            .and_then(|map| map.get("AConst"))
            .and_then(serde_json::Value::as_object)
            .and_then(|constant| constant.get("val"))
            .and_then(serde_json::Value::as_object)
            .is_some_and(|value| value.contains_key("Sval"))
    }

    fn has_type_modifier(value: &serde_json::Value) -> bool {
        value
            .as_object()
            .and_then(|map| map.get("typmods"))
            .and_then(serde_json::Value::as_array)
            .is_some_and(|typmods| !typmods.is_empty())
    }

    fn walk(value: &serde_json::Value, regclass_literal: bool) -> bool {
        match value {
            serde_json::Value::Object(map) => {
                if map.contains_key("TypeCast")
                    || has_type_modifier(value)
                    || (!regclass_literal && is_unknown_literal(value))
                {
                    return true;
                }
                if let Some(call) = map.get("FuncCall").and_then(serde_json::Value::as_object) {
                    if is_regclass_input(call) {
                        return call.iter().any(|(key, value)| {
                            match (key.as_str(), value.as_array()) {
                                ("args", Some(args)) => {
                                    args.iter().any(|argument| walk(argument, true))
                                }
                                _ => walk(value, false),
                            }
                        });
                    }
                    if call.get("args").is_some_and(has_literal) {
                        return true;
                    }
                }
                map.iter()
                    .any(|(key, value)| walk(value, regclass_literal && key == "node"))
            }
            serde_json::Value::Array(items) => {
                items.iter().any(|value| walk(value, regclass_literal))
            }
            _ => false,
        }
    }
    serde_json::to_value(node).is_ok_and(|value| walk(&value, false))
}

fn function_body_names(function: &CreateFunctionStmt) -> Option<Vec<String>> {
    let language = function_language(function)?;
    if function.replace && !function.is_procedure && !returns_trigger(function) {
        return None;
    }
    let mut names = Vec::new();
    for option in &function.options {
        let Some(NodeEnum::DefElem(element)) = option.node.as_ref() else {
            continue;
        };
        if element.defname != "as" {
            continue;
        }
        let Some(NodeEnum::List(items)) = element.arg.as_ref().and_then(|arg| arg.node.as_ref())
        else {
            return None;
        };
        for body in items.items.iter().map(node_text) {
            let body = body?;
            if language == "plpgsql" {
                let body = body.to_ascii_lowercase();
                if body.contains("u&\"") || body.contains("declare") {
                    return None;
                }
                continue;
            }
            for statement in pg_query::parse(body, 0).ok()?.protobuf.stmts {
                if let Some(node) = statement.stmt.and_then(|node| node.node) {
                    if has_executable_input(&node) {
                        return None;
                    }
                    names.extend(idents_in(&node));
                }
            }
        }
    }
    Some(names)
}

fn definition_observations<'a>(
    node: &NodeEnum,
    body: Vec<String>,
    pending: &'a [DeferredEntry],
) -> Vec<&'a DeferredEntry> {
    let idents: Vec<String> = idents_in(node).into_iter().chain(body).collect();
    let texts: Vec<String> = idents.iter().map(|text| text.to_lowercase()).collect();
    let escaped_inputs = texts
        .iter()
        .any(|text| text.contains("\"\"") || text.contains('\\'));
    let mentioned = |name: &str| {
        let name = name.to_lowercase();
        escaped_inputs || texts.iter().any(|text| text.contains(&name))
    };
    pending
        .iter()
        .filter(|entry| {
            let named = entry.created_name().is_none_or(&mentioned);
            match entry.kind {
                DeferredKind::Index | DeferredKind::UniqueIndex | DeferredKind::ForeignKey => named,
                DeferredKind::PrimaryKey | DeferredKind::UniqueConstraint => {
                    named || idents.contains(&entry.relation_name)
                }
                _ => false,
            }
        })
        .collect()
}

/// Utility statements that cannot resolve or execute pending objects.
fn observes_nothing(node: &NodeEnum) -> bool {
    matches!(
        node,
        NodeEnum::CreateEnumStmt(_)
            | NodeEnum::VariableShowStmt(_)
            | NodeEnum::ListenStmt(_)
            | NodeEnum::NotifyStmt(_)
            | NodeEnum::UnlistenStmt(_)
            | NodeEnum::CheckPointStmt(_)
    ) || matches!(node, NodeEnum::VariableSetStmt(stmt) if !set_must_flush(stmt))
}

pub(crate) fn set_must_flush(stmt: &pg_query::protobuf::VariableSetStmt) -> bool {
    if stmt.kind() == pg_query::protobuf::VariableSetKind::VarSetMulti {
        return false;
    }
    !matches!(
        stmt.name.to_ascii_lowercase().as_str(),
        "application_name"
            | "backslash_quote"
            | "client_encoding"
            | "datestyle"
            | "default_text_search_config"
            | "default_transaction_isolation"
            | "default_transaction_read_only"
            | "intervalstyle"
            | "search_path"
            | "standard_conforming_strings"
            | "timezone"
            | "transaction_deferrable"
            | "transaction_isolation"
            | "transaction_read_only"
            | "xmloption"
    )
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
            (entry.kind.is_index()
                && entry
                    .created_name()
                    .is_some_and(|name| names.contains(&name)))
                || names.iter().any(|name| may_claim_key_name(entry, name))
        })
        .collect()
}

pub(super) fn plain_create_table(create: &CreateStmt) -> bool {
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
    let names: Vec<_> = ty.names.iter().map(node_text).collect();
    let builtin = |name: &str| {
        matches!(
            name,
            "int2" | "int4" | "int8" | "bool" | "uuid" | "bytea" | "text" | "timestamptz"
        )
    };
    matches!(names.as_slice(), [Some("pg_catalog"), Some(name)] | [Some(name)] if builtin(name))
        && !ty.pct_type
        && ty.typmods.is_empty()
        && ty.array_bounds.is_empty()
        && column.raw_default.is_none()
        && column.cooked_default.is_none()
        && column.identity.is_empty()
        && column.generated.is_empty()
        && column.coll_clause.is_none()
        && column.fdwoptions.is_empty()
        && column.compression.is_empty()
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
            table_name.is_some_and(|name| {
                (entry.kind.is_index() && entry.created_name() == Some(name))
                    || may_claim_key_name(entry, name)
            }) || constraint_names.iter().any(|name| {
                entry.created_name() == Some(name.as_str()) || may_claim_key_name(entry, name)
            })
        })
        .collect()
}

fn node_text(node: &Node) -> Option<&str> {
    match node.node.as_ref()? {
        NodeEnum::String(value) => Some(&value.sval),
        _ => None,
    }
}

pub(super) struct TableKey {
    pub(super) primary: bool,
    pub(super) columns: Vec<String>,
}

/// PostgreSQL can combine or reorder equivalent constraints in one statement.
/// Only a single key has a name we can predict independently of that transformation.
pub(super) fn generated_table_key(create: &CreateStmt) -> Result<Option<TableKey>, ()> {
    let mut key = None;
    let mut seen = false;
    let constraints = create
        .table_elts
        .iter()
        .chain(&create.constraints)
        .chain(&create.nnconstraints)
        .flat_map(|node| {
            let (nodes, column) = match node.node.as_ref() {
                Some(NodeEnum::ColumnDef(column)) => {
                    (column.constraints.as_slice(), Some(column.colname.as_str()))
                }
                _ => (std::slice::from_ref(node), None),
            };
            nodes.iter().map(move |node| (node, column))
        });
    for (node, column) in constraints {
        let Some(NodeEnum::Constraint(constraint)) = node.node.as_ref() else {
            continue;
        };
        let primary = match ConstrType::try_from(constraint.contype) {
            Ok(ConstrType::ConstrPrimary) => true,
            Ok(ConstrType::ConstrUnique) => false,
            // A named NOT NULL constraint can also occupy a name in pg_constraint.
            Ok(ConstrType::ConstrNotnull) if !constraint.conname.is_empty() => return Err(()),
            _ => continue,
        };
        if seen || constraint.without_overlaps {
            return Err(());
        }
        seen = true;
        if constraint.conname.is_empty() {
            let columns = column
                .into_iter()
                .map(Some)
                .chain(constraint.keys.iter().map(node_text))
                .chain(constraint.including.iter().map(node_text))
                .map(|name| name.map(str::to_owned))
                .collect::<Option<Vec<_>>>()
                .ok_or(())?;
            key = Some(TableKey { primary, columns });
        }
    }
    Ok(key)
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
        (ObjectType::ObjectIndex, [name] | [_, name]) => pending
            .iter()
            .filter(|entry| {
                (entry.kind.is_index() && entry.created_name() == Some(*name))
                    || may_claim_key_name(entry, name)
            })
            .collect(),
        (ObjectType::ObjectTabconstraint, [table, name] | [_, table, name]) => pending
            .iter()
            .filter(|entry| {
                (entry.kind == DeferredKind::ForeignKey && entry.created_name() == Some(*name))
                    || (entry.kind.is_index() && entry.created_name() == Some(*table))
                    || may_claim_key_name(entry, name)
                    || may_claim_key_name(entry, table)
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
            .filter(|entry| {
                (entry.kind.is_index() && entry.created_name() == Some(*name))
                    || may_claim_key_name(entry, name)
            })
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

/// Whether `name` is the constraint or backing-index name `entry` will take.
///
/// Every key is named when it is recorded, so a later statement that reuses the name
/// must see the key first and fail as it does in a plain migration.
fn may_claim_key_name(entry: &DeferredEntry, name: &str) -> bool {
    entry.kind.is_key_constraint() && entry.created_name() == Some(name)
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

/// Columns of a plain `CREATE TABLE` that get a `NOT NULL` constraint, stated or implied
/// by a primary key.
pub(super) fn not_null_columns(create: &CreateStmt) -> Vec<&str> {
    let makes_not_null = |kind: i32| {
        kind == ConstrType::ConstrNotnull as i32 || kind == ConstrType::ConstrPrimary as i32
    };
    let mut columns = Vec::new();
    for node in create
        .table_elts
        .iter()
        .chain(&create.constraints)
        .chain(&create.nnconstraints)
    {
        match node.node.as_ref() {
            Some(NodeEnum::ColumnDef(column))
                if column.is_not_null || column_has(column, |kind| makes_not_null(kind as i32)) =>
            {
                columns.push(column.colname.as_str());
            }
            Some(NodeEnum::Constraint(constraint)) if makes_not_null(constraint.contype) => {
                columns.extend(constraint.keys.iter().filter_map(node_text));
            }
            _ => {}
        }
    }
    let mut seen = HashSet::new();
    columns.retain(|column| seen.insert(*column));
    columns
}

pub(super) fn stated_constraint_names(create: &CreateStmt) -> Vec<String> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deferred::DeferredStatus;
    use crate::sql_analysis::parse_sql_migration;

    fn classify_sql(sql: &str, policy: DeferPolicy) -> Classified {
        let statements =
            parse_sql_migration(sql).unwrap_or_else(|error| panic!("parse {sql}: {error}"));
        assert_eq!(statements.len(), 1);
        classify(&statements[0], policy).unwrap_or_else(|error| panic!("classify {sql}: {error}"))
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
    fn table_changes_flush_recorded_keys() {
        let key = pending_entry(DeferredKind::PrimaryKey, "t", Some("t_pkey"));
        let pending = std::slice::from_ref(&key);
        for sql in [
            "ALTER TABLE t DROP CONSTRAINT t_pkey",
            "ALTER TABLE t ALTER CONSTRAINT t_pkey DEFERRABLE",
            "ALTER TABLE t ALTER COLUMN a DROP NOT NULL",
            "ALTER TABLE t ALTER COLUMN a SET GENERATED ALWAYS",
            "ALTER TABLE t ALTER COLUMN a DROP IDENTITY",
            "ALTER TABLE t DROP COLUMN a",
            "ALTER TABLE t RENAME COLUMN a TO b",
            "ALTER TABLE t RENAME CONSTRAINT t_pkey TO renamed",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint",
            "ALTER TABLE t ATTACH PARTITION child FOR VALUES FROM (0) TO (10)",
            "ALTER TABLE t DETACH PARTITION child",
            "ALTER TABLE t INHERIT parent",
            "ALTER TABLE t SET SCHEMA extra",
            "ALTER TABLE t OWNER TO someone",
            "ALTER TABLE t ADD PRIMARY KEY (a)",
            "ALTER TABLE t RENAME TO renamed",
            "DROP TABLE t",
            "SET CONSTRAINTS t_pkey IMMEDIATE",
            "ALTER INDEX t_pkey RENAME TO renamed",
            "COMMENT ON INDEX t_pkey IS 'backing index'",
            "DROP INDEX IF EXISTS t_pkey",
            "CREATE INDEX t_pkey ON other(a)",
            "CREATE TABLE t_pkey(a int)",
        ] {
            assert_eq!(entries_to_flush(&node_of(sql), pending).len(), 1, "{sql}");
        }
        for sql in [
            "SET CONSTRAINTS ALL DEFERRED",
            "CREATE INDEX unrelated_idx ON t(a)",
        ] {
            assert!(entries_to_flush(&node_of(sql), pending).is_empty(), "{sql}");
        }
    }

    #[test]
    fn later_statements_claim_a_pending_key_name() {
        for name in ["t_pkey", "key_name"] {
            let key = pending_entry(DeferredKind::PrimaryKey, "t", Some(name));
            for sql in [
                format!("CREATE TABLE {name}(a int)"),
                format!("CREATE INDEX {name} ON other(a)"),
                format!("COMMENT ON INDEX {name} IS 'backing index'"),
            ] {
                assert_eq!(
                    entries_to_flush(&node_of(&sql), std::slice::from_ref(&key)).len(),
                    1,
                    "{sql}"
                );
            }
        }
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
    fn inline_foreign_keys_keep_keys_when_foreign_keys_are_immediate() {
        let policy = DeferPolicy::none()
            .with_primary_keys(true)
            .with_unique_constraints(true);
        for sql in [
            "CREATE TABLE t (id int PRIMARY KEY, parent_id int REFERENCES t(id))",
            "CREATE TABLE t (id int UNIQUE, parent_id int REFERENCES t(id))",
            "ALTER TABLE t ADD PRIMARY KEY (id), ADD FOREIGN KEY (parent_id) REFERENCES t(id)",
            "ALTER TABLE t ADD COLUMN id int PRIMARY KEY, ADD COLUMN parent_id int REFERENCES t(id)",
        ] {
            let classified = classify_sql(sql, policy);
            assert_eq!(classified.run.as_deref(), Some(sql), "{sql}");
            assert!(classified.deferred.is_empty(), "{sql}");
        }
    }

    #[test]
    fn deferred_foreign_key_flush_includes_pending_key_constraints() {
        let mut key = pending_entry(DeferredKind::PrimaryKey, "parent", Some("parent_pkey"));
        key.seq = 1;
        let mut fk = pending_entry(DeferredKind::ForeignKey, "child", Some("child_fk"));
        fk.seq = 2;
        fk.referenced_relation = Some("parent".into());
        let pending = [key, fk];
        let due = entries_to_flush(&node_of("DROP INDEX IF EXISTS absent"), &pending);
        assert_eq!(
            due.iter().map(|entry| entry.kind).collect::<Vec<_>>(),
            [DeferredKind::PrimaryKey, DeferredKind::ForeignKey]
        );
    }

    #[test]
    fn primary_key_name_is_allocated_before_unique_constraint_name() {
        let policy = DeferPolicy::none()
            .with_primary_keys(true)
            .with_unique_constraints(true);
        let classified = classify_sql(
            "CREATE TABLE t (a int UNIQUE, b int CONSTRAINT t_a_key PRIMARY KEY)",
            policy,
        );
        assert_eq!(classified.deferred[0].kind, DeferredKind::PrimaryKey);
        assert_eq!(classified.deferred[1].kind, DeferredKind::UniqueConstraint);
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
    fn primary_and_unique_keys_stay_until_asked() {
        let sql = "CREATE TABLE ledger (id bigint NOT NULL, code int, CONSTRAINT ledger_pk PRIMARY KEY (id), CONSTRAINT ledger_code_uq UNIQUE (code))";
        let kept = classify_sql(sql, default_policy());
        assert_eq!(kept.run.as_deref(), Some(sql));
        assert_eq!(kept.deferred.len(), 0);
        let policy = default_policy()
            .with_primary_keys(true)
            .with_unique_constraints(true);
        let deferred = classify_sql(sql, policy);
        let run = deferred.run.expect("table still created");
        assert!(!run.contains("PRIMARY KEY"), "{run}");
        assert!(!run.contains("UNIQUE"), "{run}");
        assert!(run.contains("NOT NULL"), "{run}");
        assert_eq!(deferred.deferred.len(), 2);
        assert_eq!(deferred.deferred[0].kind, DeferredKind::PrimaryKey);
        assert_eq!(
            deferred.deferred[0].object_name.as_deref(),
            Some("ledger_pk")
        );
        assert_eq!(deferred.deferred[1].kind, DeferredKind::UniqueConstraint);
        assert_eq!(
            deferred.deferred[1].object_name.as_deref(),
            Some("ledger_code_uq")
        );
        assert!(deferred.deferred[0].sql.contains("PRIMARY KEY"));
        assert!(deferred.deferred[1].sql.contains("UNIQUE"));
    }

    #[test]
    fn ineligible_key_keeps_every_key_in_the_statement() {
        let policy = default_policy()
            .with_primary_keys(true)
            .with_unique_constraints(true);
        for sql in [
            "CREATE TABLE ledger (id int PRIMARY KEY, note text UNIQUE)",
            "CREATE TABLE ledger (id int PRIMARY KEY, UNIQUE (id) WITH (fillfactor = 80))",
            "CREATE TABLE ledger (n int, id int GENERATED ALWAYS AS (n) STORED PRIMARY KEY)",
            "ALTER TABLE ledger ADD CONSTRAINT ledger_pk PRIMARY KEY USING INDEX ledger_id_idx",
            "CREATE TABLE ledger (id int PRIMARY KEY) PARTITION BY RANGE (id)",
            "CREATE TABLE ledger (id int[], PRIMARY KEY (id))",
        ] {
            let classified = classify_sql(sql, policy);
            assert_eq!(classified.run.as_deref(), Some(sql), "{sql}");
            assert!(classified.deferred.is_empty(), "{sql}");
        }
    }

    #[test]
    fn keys_postgresql_would_reject_are_not_deferred() {
        let policy = default_policy()
            .with_primary_keys(true)
            .with_unique_constraints(true);
        for sql in [
            "CREATE TABLE t (id int, PRIMARY KEY (id, id))",
            "CREATE TABLE t (id int, UNIQUE (id, id))",
            "ALTER TABLE t ADD PRIMARY KEY (id, id)",
            "CREATE TABLE t (id int NULL PRIMARY KEY)",
            "CREATE TABLE t (id int PRIMARY KEY NULL)",
            "ALTER TABLE t ADD COLUMN id int NULL PRIMARY KEY",
        ] {
            assert!(classify_sql(sql, policy).deferred.is_empty(), "{sql}");
        }
        for sql in [
            "CREATE TABLE t (id int NULL UNIQUE)",
            "CREATE TABLE t (id int, UNIQUE (id) INCLUDE (id))",
        ] {
            assert_eq!(classify_sql(sql, policy).deferred.len(), 1, "{sql}");
        }
    }

    #[test]
    fn two_primary_keys_in_one_statement_are_not_deferred() {
        let policy = default_policy()
            .with_primary_keys(true)
            .with_unique_constraints(true);
        for sql in [
            "CREATE TABLE t (a int PRIMARY KEY, b int PRIMARY KEY)",
            "CREATE TABLE t (a int PRIMARY KEY, b int, PRIMARY KEY (b))",
            "CREATE TABLE t (a int, b int, PRIMARY KEY (a), PRIMARY KEY (b))",
            "ALTER TABLE t ADD PRIMARY KEY (a), ADD PRIMARY KEY (b)",
            "ALTER TABLE t ADD COLUMN c int PRIMARY KEY, ADD PRIMARY KEY (b)",
        ] {
            let classified = classify_sql(sql, policy);
            assert_eq!(classified.run.as_deref(), Some(sql), "{sql}");
            assert!(classified.deferred.is_empty(), "{sql}");
        }
        let one = classify_sql("CREATE TABLE t (a int PRIMARY KEY, b int UNIQUE)", policy);
        assert_eq!(one.deferred.len(), 2);
    }

    #[test]
    fn keys_precede_the_foreign_keys_that_may_need_them() {
        let policy = default_policy()
            .with_primary_keys(true)
            .with_unique_constraints(true);
        for sql in [
            "CREATE TABLE t (manager_id int REFERENCES t (id), id int PRIMARY KEY)",
            "CREATE TABLE t (id int REFERENCES t (id) PRIMARY KEY, other int)",
            "CREATE TABLE t (manager_id int, id int, FOREIGN KEY (manager_id) REFERENCES t (id), PRIMARY KEY (id))",
            "ALTER TABLE t ADD FOREIGN KEY (manager_id) REFERENCES t (id), ADD UNIQUE (id)",
            "ALTER TABLE t ADD COLUMN id int REFERENCES t (id) UNIQUE",
        ] {
            let kinds: Vec<_> = classify_sql(sql, policy)
                .deferred
                .iter()
                .map(|entry| entry.kind)
                .collect();
            let first_foreign_key = kinds
                .iter()
                .position(|kind| *kind == DeferredKind::ForeignKey);
            let last_key = kinds.iter().rposition(|kind| kind.is_key_constraint());
            assert!(
                first_foreign_key > last_key,
                "{sql}: foreign key at {first_foreign_key:?}, last key at {last_key:?}, {kinds:?}"
            );
        }
    }

    #[test]
    fn keys_come_before_foreign_keys_and_keep_definition_order_within_each() {
        let policy = default_policy()
            .with_primary_keys(true)
            .with_unique_constraints(true);
        let sql = "CREATE TABLE note (id bigint PRIMARY KEY, ledger_id bigint REFERENCES ledger (id), UNIQUE (ledger_id))";
        let classified = classify_sql(sql, policy);
        let run = classified.run.expect("table");
        assert!(!run.contains("PRIMARY KEY"), "{run}");
        assert!(!run.contains("REFERENCES"), "{run}");
        assert!(!run.contains("UNIQUE"), "{run}");
        assert_eq!(
            classified
                .deferred
                .iter()
                .map(|entry| entry.kind)
                .collect::<Vec<_>>(),
            vec![
                DeferredKind::PrimaryKey,
                DeferredKind::UniqueConstraint,
                DeferredKind::ForeignKey,
            ]
        );
        assert!(classified.deferred[0].object_name.is_none());
        assert!(
            classified.deferred[0].sql.contains("(id)"),
            "{}",
            classified.deferred[0].sql
        );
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
        assert_eq!(
            flush("ALTER INDEX idx_other RENAME TO idx_o2"),
            ["t", "other"]
        );
        assert_eq!(flush("ALTER TABLE t DROP COLUMN a"), ["t", "other"]);
        assert_eq!(flush("ALTER TABLE t DROP COLUMN unrelated").len(), 2);
        assert_eq!(flush("ALTER TABLE t RENAME COLUMN a TO b"), ["t", "other"]);
        assert_eq!(flush("ALTER TABLE t RENAME COLUMN z TO y"), ["t", "other"]);
        assert_eq!(flush("ALTER TABLE t OWNER TO someone"), ["t", "other"]);
        assert_eq!(
            flush("ALTER TABLE t ALTER COLUMN a TYPE bigint"),
            ["t", "other"]
        );
        assert_eq!(flush("DROP TABLE t"), ["t", "other"]);
        assert_eq!(flush("ALTER TABLE t RENAME TO t2"), ["t", "other"]);
        assert_eq!(flush("DROP TABLE unrelated").len(), 2);
        assert_eq!(flush("DO $$ BEGIN PERFORM 1; END $$").len(), 2);
    }

    #[test]
    fn add_foreign_key_keeps_indexes_it_does_not_name() {
        let mut note = pending_entry(DeferredKind::Index, "child", Some("child_note_idx"));
        note.seq = 2;
        let pending = vec![
            pending_entry(DeferredKind::Index, "child", Some("child_parent_idx")),
            note,
        ];
        let names = |sql: &str| {
            entries_to_flush(&node_of(sql), &pending)
                .into_iter()
                .filter_map(|entry| entry.created_name().map(str::to_owned))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names(
                "ALTER TABLE child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent (id)"
            ),
            Vec::<String>::new()
        );
        assert_eq!(
            names(
                "ALTER TABLE child ADD CONSTRAINT child_parent_idx FOREIGN KEY (parent_id) REFERENCES parent (id)"
            ),
            ["child_parent_idx"]
        );
        assert_eq!(names("ALTER TABLE child ADD COLUMN value text").len(), 2);
        assert_eq!(
            names("ALTER TABLE IF EXISTS child ADD CONSTRAINT child_parent_fk FOREIGN KEY (parent_id) REFERENCES parent (id)")
                .len(),
            2
        );
    }

    #[test]
    fn heap_tables_with_text_and_timestamptz_keep_unrelated_keys() {
        let pending = vec![pending_entry(
            DeferredKind::PrimaryKey,
            "parent",
            Some("parent_pkey"),
        )];
        let child = "CREATE TABLE child (id bigint PRIMARY KEY, parent_id bigint NOT NULL, note bigint, updated_at timestamptz)";
        let NodeEnum::CreateStmt(create) = node_of(child) else {
            panic!("create");
        };
        assert!(plain_create_table(&create));
        let NodeEnum::CreateStmt(parent) =
            node_of("CREATE TABLE parent (id bigint PRIMARY KEY, name text)")
        else {
            panic!("create");
        };
        assert!(plain_create_table(&parent));
        assert_eq!(
            entries_to_flush(&NodeEnum::CreateStmt(create), &pending).len(),
            0
        );
        assert_eq!(
            entries_to_flush(
                &node_of("CREATE VIEW parent_names AS SELECT id, name FROM parent GROUP BY id"),
                &pending
            )
            .len(),
            1
        );
    }

    #[test]
    fn sql_standard_bodies_and_reg_literals_flush_pending_objects() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("t_idx"))];
        let flush = |sql: &str| entries_to_flush(&node_of(sql), &pending).len();
        for sql in [
            "CREATE FUNCTION idx_oid() RETURNS regclass LANGUAGE sql RETURN 't_idx'::regclass",
            "CREATE FUNCTION call_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT regclass('t_idx') $$",
            "CREATE FUNCTION cast_other() RETURNS regclass LANGUAGE sql AS $$ SELECT CAST('other' AS regclass) $$",
            "CREATE FUNCTION qualified_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT 'other'::pg_catalog.regclass $$",
            "CREATE FUNCTION typed_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT regclass 'other' $$",
            "CREATE FUNCTION spaced_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT 'other' :: regclass $$",
            "CREATE FUNCTION plain_idx() RETURNS int LANGUAGE sql AS $$ SELECT CAST(1 AS int) $$",
            "CREATE FUNCTION named_idx() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM t_idx $$",
            "CREATE FUNCTION escaped_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT E'\\x74_idx'::regclass $$",
            "CREATE FUNCTION upper_idx() RETURNS regclass LANGUAGE sql AS $$ SELECT 'T_IDX'::regclass $$",
            "CREATE FUNCTION unparsable() RETURNS int LANGUAGE sql AS $$ SELECT FROM WHERE $$",
            "CREATE OR REPLACE FUNCTION helper() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
            "CREATE FUNCTION external() RETURNS integer LANGUAGE plpython3u AS 'return 1'",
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
            "CREATE VIEW v AS SELECT 't_idx'::regclass",
            "CREATE VIEW t_idx AS SELECT 1",
            "LOCK TABLE t_idx IN ACCESS SHARE MODE",
        ] {
            assert_eq!(flush(sql), 1, "{sql}");
        }
        for sql in [
            "CREATE FUNCTION child_noop() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
            "CREATE FUNCTION child_noop() RETURNS integer LANGUAGE sql RETURN 1",
            "CREATE FUNCTION idx_oid() RETURNS regclass LANGUAGE sql AS 'SELECT NULL'",
            "CREATE FUNCTION from_table() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM t $$",
            "CREATE FUNCTION child_noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
            "CREATE OR REPLACE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '%', NEW; RETURN NEW; END $$",
            "CREATE OR REPLACE PROCEDURE tidy() LANGUAGE plpgsql AS $$ BEGIN PERFORM 1; END $$",
            "CREATE VIEW v AS SELECT a FROM t",
            "CREATE OR REPLACE VIEW v AS SELECT count(*) FROM t",
        ] {
            assert_eq!(flush(sql), 0, "{sql}");
        }
        for sql in [
            "CREATE FUNCTION idx_oid() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 't_idx'::regclass; END $$",
            "CREATE FUNCTION cast_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN CAST('t_idx' AS regclass); END $$",
            "CREATE FUNCTION qualified_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 't_idx'::pg_catalog.regclass; END $$",
            "CREATE FUNCTION typed_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN regclass 't_idx'; END $$",
            "CREATE FUNCTION spaced_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 't_idx' :: regclass; END $$",
            "CREATE FUNCTION call_idx() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN regclass('t_idx'); END $$",
            "CREATE FUNCTION row_type() RETURNS int LANGUAGE plpgsql AS $$ DECLARE v T_IDX.a%TYPE; BEGIN RETURN 1; END $$",
            "CREATE FUNCTION unicode_type() RETURNS int LANGUAGE plpgsql AS $$ DECLARE v U&\"t\\005fidx\".a%TYPE; BEGIN RETURN 1; END $$",
        ] {
            assert_eq!(flush(sql), 1, "{sql}");
        }
    }

    #[test]
    fn escaped_identifiers_flush_conservatively() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("a\"b"))];
        for sql in [
            r#"CREATE FUNCTION row_type() RETURNS int LANGUAGE plpgsql AS $$ DECLARE v "a""b".a%TYPE; BEGIN RETURN 1; END $$"#,
            r#"CREATE VIEW v AS SELECT '"a""b"'::regclass"#,
            r#"CREATE FUNCTION quoted_oid() RETURNS regclass LANGUAGE sql AS $$ SELECT '"a""b"'::regclass $$"#,
        ] {
            assert_eq!(entries_to_flush(&node_of(sql), &pending).len(), 1, "{sql}");
        }
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("t_idx"))];
        let array = node_of(r"CREATE VIEW v AS SELECT '{t\_idx}'::regclass[]");
        assert_eq!(entries_to_flush(&array, &pending).len(), 1);
    }

    #[test]
    fn foreign_key_only_alter_flushes_referenced_keys() {
        let pending = vec![
            pending_entry(DeferredKind::PrimaryKey, "parent", Some("parent_pkey")),
            pending_entry(DeferredKind::Index, "other", Some("other_idx")),
        ];
        let alter = node_of("ALTER TABLE b.child ADD FOREIGN KEY(id) REFERENCES a.parent(id)");
        let due = entries_to_flush(&alter, &pending);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].kind, DeferredKind::PrimaryKey);
    }

    #[test]
    fn typecasts_flush_pending_work_conservatively() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("t_idx"))];
        for sql in [
            "CREATE VIEW v AS SELECT '{1}'::checked_int[]",
            "CREATE FUNCTION checked() RETURNS checked_int[] LANGUAGE sql AS $$ SELECT '{1}'::checked_int[] $$",
            "CREATE FUNCTION checked() RETURNS checked_int[] LANGUAGE sql RETURN '{1}'::checked_int[]",
            "CREATE FUNCTION checked() RETURNS checked_int[] LANGUAGE sql BEGIN ATOMIC SELECT '{1}'::checked_int[]; END",
        ] {
            assert_eq!(entries_to_flush(&node_of(sql), &pending).len(), 1, "{sql}");
        }
    }

    #[test]
    fn implicit_function_inputs_flush_pending_work_conservatively() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("t_idx"))];
        for sql in [
            "CREATE VIEW v AS SELECT accept_checked('{1}')",
            "CREATE FUNCTION checked() RETURNS int LANGUAGE sql RETURN accept_checked('{1}')",
            "CREATE FUNCTION checked() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT accept_checked('{1}'); END",
        ] {
            assert_eq!(entries_to_flush(&node_of(sql), &pending).len(), 1, "{sql}");
        }
    }

    #[test]
    fn type_modifiers_flush_pending_work_conservatively() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("t_idx"))];
        for sql in [
            "CREATE FUNCTION f(x public.checked_type(1)) RETURNS int LANGUAGE sql AS 'SELECT 1'",
            "CREATE TABLE holder(x public.checked_type(1))",
            "CREATE VIEW v AS SELECT '1'::public.checked_type(1)",
            "CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ DECLARE x public.checked_type(1); BEGIN RETURN 1; END $$",
        ] {
            assert_eq!(entries_to_flush(&node_of(sql), &pending).len(), 1, "{sql}");
        }
    }

    #[test]
    fn parameter_default_inputs_flush_pending_work_conservatively() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("t_idx"))];
        let function = node_of(
            "CREATE FUNCTION f(x public.checked_int[] DEFAULT '{1}') RETURNS int LANGUAGE sql AS 'SELECT 1'",
        );
        assert_eq!(entries_to_flush(&function, &pending).len(), 1);
    }

    #[test]
    fn implicit_operator_inputs_flush_pending_work_conservatively() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("t_idx"))];
        for sql in [
            "CREATE VIEW v AS SELECT a = '{1}' FROM holder",
            "CREATE FUNCTION checked() RETURNS boolean LANGUAGE sql RETURN (SELECT a = '{1}' FROM holder)",
            "CREATE FUNCTION checked() RETURNS boolean LANGUAGE sql BEGIN ATOMIC SELECT a = '{1}' FROM holder; END",
        ] {
            assert_eq!(entries_to_flush(&node_of(sql), &pending).len(), 1, "{sql}");
        }
    }

    #[test]
    fn regclass_function_literals_keep_unrelated_foreign_keys() {
        let mut foreign_key =
            pending_entry(DeferredKind::ForeignKey, "child", Some("child_parent_fk"));
        foreign_key.seq = 2;
        let pending = vec![
            pending_entry(DeferredKind::Index, "child", Some("child_note_idx")),
            foreign_key,
        ];
        for sql in [
            "CREATE FUNCTION note_size() RETURNS bigint LANGUAGE sql AS $$ SELECT pg_catalog.pg_relation_size('child_note_idx') $$",
            "CREATE VIEW v AS SELECT pg_catalog.to_regclass('child_note_idx')",
            "CREATE FUNCTION note_oid() RETURNS regclass LANGUAGE sql RETURN pg_catalog.regclass('child_note_idx')",
        ] {
            let due = entries_to_flush(&node_of(sql), &pending);
            assert_eq!(due.len(), 1, "{sql}");
            assert_eq!(due[0].kind, DeferredKind::Index, "{sql}");
        }
    }

    #[test]
    fn definitions_flush_keys_on_relations_they_read() {
        let mut key = pending_entry(DeferredKind::PrimaryKey, "t", Some("t_pkey"));
        key.seq = 1;
        let mut foreign_key = pending_entry(DeferredKind::ForeignKey, "child", Some("child_fk"));
        foreign_key.seq = 2;
        let pending = vec![key, foreign_key];
        let flushed = |sql: &str| {
            entries_to_flush(&node_of(sql), &pending)
                .into_iter()
                .map(|entry| entry.kind)
                .collect::<Vec<_>>()
        };
        for sql in [
            "CREATE VIEW v AS SELECT a, b FROM t GROUP BY a",
            "CREATE FUNCTION grouped() RETURNS SETOF record LANGUAGE sql AS $$ SELECT a, b FROM t GROUP BY a $$",
            "CREATE FUNCTION upsert() RETURNS void LANGUAGE sql BEGIN ATOMIC INSERT INTO other VALUES (1) ON CONFLICT ON CONSTRAINT t_pkey DO NOTHING; END",
        ] {
            assert_eq!(flushed(sql), [DeferredKind::PrimaryKey], "{sql}");
        }
        for sql in [
            "CREATE VIEW v AS SELECT * FROM child",
            "CREATE FUNCTION children() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM child $$",
        ] {
            assert!(flushed(sql).is_empty(), "{sql}");
        }
        assert_eq!(
            flushed("CREATE VIEW v AS SELECT 'child_fk'::text"),
            [DeferredKind::PrimaryKey, DeferredKind::ForeignKey]
        );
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
            "CREATE INDEX child_parent_brin ON child USING brin (parent_id)",
            "COMMENT ON TABLE child IS 'child rows'",
            "COMMENT ON COLUMN child.parent_id IS 'parent'",
            "CREATE TABLE notes (id bigint PRIMARY KEY, body bigint NOT NULL)",
            "CREATE INDEX notes_body ON notes (body)",
            "CREATE TYPE mood AS ENUM ('calm', 'busy')",
            "CREATE FUNCTION notes_touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
            "CREATE FUNCTION child_const() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$",
            "CREATE VIEW child_counts AS SELECT parent_id, count(*) FROM child GROUP BY parent_id",
        ] {
            assert_eq!(flush(sql), 0, "{sql}");
        }
        for sql in [
            "CREATE FUNCTION child_noop() RETURNS regclass LANGUAGE plpgsql AS $$ BEGIN RETURN 'child_parent'::regclass; END $$",
            "CREATE FUNCTION input_type(child_parent.a%TYPE) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN $1; END $$",
        ] {
            assert_eq!(flush(sql), 1, "{sql}");
        }
        // Predicates are executed at creation. A trigger is flushed here; the migration
        // runner separately keeps a catalog-checked BEFORE UPDATE trigger on an ordinary table.
        for sql in [
            "CREATE INDEX child_parent_open ON child (parent_id) WHERE parent_id > 0",
            "CREATE TRIGGER notes_touch BEFORE UPDATE ON notes FOR EACH ROW EXECUTE FUNCTION notes_touch()",
            "LOCK TABLE child IN ACCESS SHARE MODE",
        ] {
            assert_eq!(flush(sql), 4, "{sql}");
        }
    }

    #[test]
    fn simple_utility_statements_do_not_flush() {
        let pending = vec![pending_entry(DeferredKind::Index, "t", Some("idx_t_a"))];
        for sql in [
            "CREATE INDEX idx_b ON t (b)",
            "CREATE TYPE mood AS ENUM ('calm', 'busy')",
            "COMMENT ON TABLE t IS 'x'",
            "LISTEN migration_events",
            "NOTIFY migration_events",
            "UNLISTEN migration_events",
            "CHECKPOINT",
            "SET CONSTRAINTS ALL DEFERRED",
            "SET CONSTRAINTS ALL IMMEDIATE",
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
    fn row_writes_flush_all_pending_objects() {
        let mut foreign_key = pending_entry(DeferredKind::ForeignKey, "child", None);
        foreign_key.referenced_relation = Some("parent".into());
        let mut unique = pending_entry(DeferredKind::UniqueIndex, "t", Some("u"));
        unique.seq = 2;
        let pending = vec![foreign_key, unique];
        let count = |sql: &str| entries_to_flush(&node_of(sql), &pending).len();
        assert_eq!(count("DELETE FROM parent WHERE id = 1"), 2);
        assert_eq!(count("DELETE FROM child WHERE id = 1"), 2);
        assert_eq!(count("INSERT INTO child VALUES (1)"), 2);
        assert_eq!(count("COPY child FROM '/input'"), 2);
        assert_eq!(count("UPDATE child SET a = 1"), 2);
        assert_eq!(count("INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING"), 2);
        assert_eq!(count("INSERT INTO t VALUES (1)"), 2);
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
            assert_eq!(
                due.iter().map(|entry| entry.seq).collect::<Vec<_>>(),
                [1, 2],
                "{sql}"
            );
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
