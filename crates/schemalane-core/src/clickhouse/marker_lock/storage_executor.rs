mod readers;
pub(super) mod run;

pub(in crate::clickhouse) use run::{StorageUpError, run_storage_up};

use std::{
    borrow::Cow,
    collections::{BTreeSet, HashMap, HashSet},
    pin::pin,
};

use futures_util::future::{Either, select};

use super::{
    CatalogMarker, CatalogMarkerError, ExecutedMigration, HeldMarker, HistoryDurabilityError,
    MarkerWriteError, ProtocolUuid, RecordPendingError, RecordedPendingHistory, VerifiedMigration,
    inspect_until_cancelled, send_marker_write,
};
use crate::CancelToken;
use crate::clickhouse::{
    alter_policy::{ColumnChange, LocalAlter, TableComment, TableStructures},
    create_policy::PlainCreate,
    drop_policy::{DropOperation, DropSyntax},
    execution_policy::{OperationShape, ShapeError, parse_known_write_shapes},
    history_contents::MigrationHistoryEntry,
    history_definition::{LiveHistoryColumn, history_column_names},
    insert_policy::{
        InsertPrefixError, InsertSource, LiteralInsert, LiteralTypeError, read_sources,
    },
    key_type::key_type_change_is_safe,
    literal_insert_layout::PlainStorageOrder,
    marker_catalog::backquoted,
    object_policy::{
        ObjectChange, ObjectKind, local_table_name, qualified_dictionary_name,
        read_dictionary_functions, read_dictionary_source, read_join_functions, read_view_triggers,
    },
    rename_catalog::{CatalogMoveName, MoveCatalogError, predict_move_names},
    rename_policy::{MoveOperation, TableMove},
    response::ResponseError,
    transport::{StorageObservation, StoragePrivilege, TransportError, is_merge_tree_engine},
    write_policy::{
        Admission, ReadGrant, ReadRole, admit_write_target, destination_admits, layout_is_observed,
        move_state, read_role_accepts_engine,
    },
};

fn apply_checked_column_change(
    change: &ColumnChange,
    columns: &mut Vec<LiveHistoryColumn>,
) -> bool {
    change.apply(columns)
        && !history_column_names()
            .iter()
            .all(|expected| columns.iter().any(|column| column.name() == *expected))
}

pub(in crate::clickhouse) fn ensure_static_storage_execution<'sql>(
    sources: impl IntoIterator<Item = &'sql str>,
    database: &str,
    history: &str,
) -> Result<BTreeSet<ReadGrant>, StorageWriteError> {
    let mut projected = Projection::default();
    let mut grants = BTreeSet::new();
    let mut statement_index = 0;
    for (file_index, source) in sources.into_iter().enumerate() {
        let shapes = parse_known_write_shapes(source, database, history)?;
        let isolated = shapes.len() == 1;
        let mut reused = HashSet::new();
        for shape in shapes {
            let ordinal = u32::try_from(shape.ordinal)
                .map_err(|_| StorageWriteError::Unsupported(shape.ordinal))?;
            if !storage_shape_is_planned(&shape.operation, isolated) {
                return Err(StorageWriteError::Unsupported(shape.ordinal));
            }
            if !static_targets_are_planned(
                &shape.operation,
                &projected,
                (database, history),
                isolated,
                file_index,
                &mut grants,
            ) {
                return Err(StorageWriteError::Unsupported(shape.ordinal));
            }
            match shape.operation {
                OperationShape::Object(change) => {
                    ensure_dictionary_names_qualified(&change.sql, database)?;
                    if !static_object_reads_are_planned(
                        &change,
                        database,
                        history,
                        &projected,
                        &mut grants,
                    ) || !static_object_is_planned(
                        &change, database, history, &projected, file_index,
                    ) {
                        return Err(StorageWriteError::Unsupported(shape.ordinal));
                    }
                    if change.create {
                        if !static_guarded_object_matches(
                            &change, database, history, &projected, file_index,
                        ) {
                            let sources = if change.kind == ObjectKind::MaterializedView {
                                read_view_triggers(&change.sql, database, history)
                                    .ok_or(StorageWriteError::Unsupported(shape.ordinal))?
                            } else {
                                BTreeSet::new()
                            };
                            projected.create_object(&change, sources, file_index, ordinal);
                        }
                    } else {
                        projected.drop_table(Cow::Owned(change.name));
                    }
                }
                OperationShape::Insert(insert) if insert.data == InsertSource::Values => {
                    let insert = insert
                        .into_literal_values()
                        .map_err(|source| StorageWriteError::LiteralValues { ordinal, source })?;
                    let columns = projected
                        .columns
                        .get(insert.table.as_ref())
                        .ok_or(StorageWriteError::Unsupported(shape.ordinal))?;
                    insert
                        .validate_column_types(columns)
                        .map_err(|source| StorageWriteError::LiteralTypes { ordinal, source })?;
                }
                OperationShape::Insert(insert) => {
                    let sql = insert
                        .select_sql(database)
                        .map_err(|source| StorageWriteError::LiteralValues { ordinal, source })?;
                    ensure_dictionary_names_qualified(&sql, database)?;
                    if !static_reads_are_planned(&sql, database, history, &projected, &mut grants) {
                        return Err(StorageWriteError::Unsupported(shape.ordinal));
                    }
                }
                OperationShape::Alter(alter) => {
                    static_alter_is_planned(
                        alter,
                        (shape.ordinal, ordinal),
                        (database, history),
                        &mut projected,
                        &mut grants,
                    )?;
                }
                OperationShape::Create(create) => {
                    let repeated = matches!(
                        projected.get(create.table.as_ref()),
                        Some(ProjectedName::Created { .. })
                    ) || projected.changed.contains(create.table.as_ref());
                    if repeated {
                        // Live planning projects each file on its own, and the first guarded
                        // reuse of a table in the file puts it there, so a second one
                        // repeats a table the file has already declared.
                        if !create.if_not_exists
                            || !projected.guarded_table_matches(&create, file_index)
                            || !reused.insert(create.table.to_string())
                        {
                            return Err(StorageWriteError::Unsupported(shape.ordinal));
                        }
                    } else {
                        projected.create_table(&create, statement_index, file_index, ordinal);
                    }
                }
                OperationShape::Drop(syntax)
                    if matches!(
                        syntax.operation,
                        DropOperation::View | DropOperation::Dictionary
                    ) =>
                {
                    let change = ObjectChange::drop_object(&syntax, database)
                        .ok_or(StorageWriteError::Unsupported(shape.ordinal))?;
                    if !static_object_is_planned(&change, database, history, &projected, file_index)
                        || !projected.object_is_inspectable(&change.name, database, history)
                    {
                        return Err(StorageWriteError::Unsupported(shape.ordinal));
                    }
                    projected.drop_table(Cow::Owned(change.name));
                }
                OperationShape::Drop(syntax) if syntax.operation == DropOperation::Table => {
                    for name in syntax.targets {
                        if matches!(
                            projected.get(name.as_ref()),
                            Some(ProjectedName::Created { kind, .. })
                                if matches!(kind, ObjectKind::Dictionary)
                        ) || projected.is_dictionary_source(name.as_ref(), database, history)
                        {
                            return Err(StorageWriteError::Unsupported(shape.ordinal));
                        }
                        projected.drop_table(name);
                    }
                }
                OperationShape::Move(moves) => {
                    projected.apply_move(&moves, database, history, shape.ordinal)?;
                }
                _ => {}
            }
            statement_index += 1;
        }
    }
    Ok(grants)
}

/// Plan one `ALTER TABLE` against the projection: the reads its action makes, then the
/// secondary structure and the column it changes, each as the server would accept it.
fn static_alter_is_planned(
    alter: LocalAlter<'_>,
    (statement, ordinal): (usize, u32),
    (database, history): (&str, &str),
    projected: &mut Projection<'_>,
    grants: &mut BTreeSet<ReadGrant>,
) -> Result<(), StorageWriteError> {
    if alter.reads_sources {
        let sql = format!(
            "ALTER TABLE {}.{} {}",
            backquoted(database),
            backquoted(&alter.table),
            alter.action
        );
        ensure_dictionary_names_qualified(&sql, database)?;
        if !static_reads_are_planned(&sql, database, history, projected, grants) {
            return Err(StorageWriteError::Unsupported(statement));
        }
    }
    let refused = |name: Cow<'_, str>| StorageWriteError::AlterRefused {
        ordinal,
        name: name.into_owned(),
    };
    if let Some(change) = &alter.structure
        && !projected
            .structures
            .entry(Cow::Owned(alter.table.to_string()))
            .or_default()
            .apply(change)
    {
        return Err(refused(alter.table));
    }
    if let Some(change) = &alter.column_change
        && !projected.change_columns(alter.table.as_ref(), change)
    {
        return Err(refused(alter.table));
    }
    Ok(())
}

/// Whether a guarded CREATE repeats an object an earlier file created, as live planning
/// judges it: the same kind of object, with the same destination for a materialized view and
/// the same source for a dictionary. The server keeps the existing object whatever else the
/// repeated statement declares.
fn static_guarded_object_matches(
    change: &ObjectChange,
    database: &str,
    history: &str,
    projected: &Projection<'_>,
    file_index: usize,
) -> bool {
    change.guarded
        && matches!(
            projected.get(change.name.as_str()),
            Some(ProjectedName::Created { file, kind, .. })
                if *file != file_index && change.matches_engine(kind.engine())
        )
        && change.destination.as_ref().is_none_or(|expected| {
            projected
                .wiring
                .get(change.name.as_str())
                .is_some_and(|wiring| &wiring.destination == expected)
        })
        && change.source.as_ref().is_none_or(|expected| {
            projected
                .definitions
                .get(change.name.as_str())
                .and_then(|definition| read_dictionary_source(definition, database, history))
                .as_ref()
                == Some(expected)
        })
}

fn static_object_is_planned(
    change: &ObjectChange,
    database: &str,
    history: &str,
    projected: &Projection<'_>,
    file_index: usize,
) -> bool {
    if change.create {
        return static_guarded_object_matches(change, database, history, projected, file_index)
            || (!matches!(
                projected.get(change.name.as_str()),
                Some(ProjectedName::Created { .. })
            ) && !projected.changed.contains(change.name.as_str()));
    }
    match projected.get(change.name.as_str()) {
        Some(ProjectedName::Vacant) | None => change.guarded,
        Some(ProjectedName::Created { kind, .. }) => change.matches_engine(kind.engine()),
    }
}

/// Whether the live planner would admit a write with `privilege` to `name`, judged by the
/// policy live planning applies to a real observation. A free name is admitted only when
/// `vacant_is_planned`.
fn static_write_is_admitted(
    projected: &Projection<'_>,
    name: &str,
    privilege: StoragePrivilege,
    database: &str,
    history: &str,
    vacant_is_planned: bool,
) -> bool {
    match projected.admit_target(name, privilege, database, history) {
        Some((_, Admission::Vacant)) => vacant_is_planned,
        Some((_, _)) => true,
        None => false,
    }
}

fn static_targets_are_planned(
    operation: &OperationShape<'_>,
    projected: &Projection<'_>,
    (database, history): (&str, &str),
    isolated: bool,
    file_index: usize,
    grants: &mut BTreeSet<ReadGrant>,
) -> bool {
    match operation {
        OperationShape::Insert(insert) => {
            if !static_write_is_admitted(
                projected,
                &insert.table,
                StoragePrivilege::Insert,
                database,
                history,
                false,
            ) {
                return false;
            }
            // The views the insert fires read tables of their own, which need their grants.
            let mut walk = ReadWalk::default();
            let admitted = !projected.feeds_view(&insert.table)
                || static_destinations_admit(
                    projected,
                    &insert.table,
                    database,
                    history,
                    &mut walk,
                );
            grants.extend(walk.grants);
            admitted
        }
        OperationShape::Alter(alter) => {
            static_write_is_admitted(
                projected,
                &alter.table,
                StoragePrivilege::Alter,
                database,
                history,
                false,
            ) && (!alter.requires_merge_tree
                || matches!(
                    projected.get(alter.table.as_ref()),
                    Some(ProjectedName::Created {
                        kind: ObjectKind::Table(engine),
                        ..
                    }) if is_merge_tree_engine(engine)
                ))
        }
        OperationShape::Comment(comment) => static_write_is_admitted(
            projected,
            &comment.table,
            StoragePrivilege::AlterComment,
            database,
            history,
            false,
        ),
        OperationShape::Drop(syntax) => {
            let privilege = match syntax.operation {
                DropOperation::TruncateTable => StoragePrivilege::Truncate,
                DropOperation::Table => StoragePrivilege::DropTable,
                DropOperation::View | DropOperation::Dictionary => return true,
            };
            syntax.targets.iter().all(|name| {
                static_write_is_admitted(
                    projected,
                    name,
                    privilege,
                    database,
                    history,
                    syntax.if_exists,
                )
            })
        }
        // A file with other statements can only rename a table it created itself.
        OperationShape::Move(moves) => {
            isolated
                || matches!(
                    moves.as_slice(),
                    [movement] if matches!(
                        projected.get(movement.source.as_ref()),
                        Some(ProjectedName::Created { file, .. }) if *file == file_index
                    )
                )
        }
        _ => true,
    }
}

/// Whether `table` is a table a dictionary may load from.
fn static_dictionary_source_is_planned(table: &str, projected: &Projection<'_>) -> bool {
    matches!(
        projected.get(table),
        Some(ProjectedName::Created { kind, .. })
            if read_role_accepts_engine(ReadRole::DictionarySource, kind.engine())
    )
}

/// The objects a statement's reads have visited, and the privileges they need. Fresh
/// preflight checks those privileges, so they come from the projected objects a read reaches
/// and not from the catalog the cleanup is about to drop.
#[derive(Default)]
struct ReadWalk {
    visited: BTreeSet<String>,
    /// The views whose reads a write has already revalidated.
    triggered: BTreeSet<String>,
    grants: BTreeSet<ReadGrant>,
}

fn static_read_name_is_planned(
    role: ReadRole,
    name: &str,
    database: &str,
    history: &str,
    projected: &Projection<'_>,
    walk: &mut ReadWalk,
) -> bool {
    let Some(ProjectedName::Created { kind, .. }) = projected.get(name) else {
        return false;
    };
    if !read_role_accepts_engine(role, kind.engine()) {
        return false;
    }
    walk.grants.insert(match role {
        ReadRole::DictionaryFunction => ReadGrant::DictGet(name.to_owned()),
        ReadRole::Source | ReadRole::DictionarySource | ReadRole::JoinFunction => {
            ReadGrant::Select(name.to_owned())
        }
    });
    if !walk.visited.insert(name.to_owned()) {
        return true;
    }
    match kind {
        ObjectKind::Table(_) => true,
        ObjectKind::Dictionary => projected
            .definitions
            .get(name)
            .and_then(|definition| read_dictionary_source(definition, database, history))
            .is_some_and(|source| {
                walk.grants.insert(ReadGrant::Select(source.table.clone()));
                static_dictionary_source_is_planned(&source.table, projected)
            }),
        ObjectKind::View | ObjectKind::MaterializedView => {
            let Some(definition) = projected.definitions.get(name) else {
                return false;
            };
            if *kind == ObjectKind::MaterializedView
                && !projected.wiring.get(name).is_some_and(|wiring| {
                    static_destinations_admit(
                        projected,
                        &wiring.destination,
                        database,
                        history,
                        walk,
                    )
                })
            {
                return false;
            }
            static_reads_are_planned_with_walk(definition, database, history, projected, walk)
        }
    }
}

/// Whether a write into `target`, or a view created over it, reaches only tables that may
/// receive it: `target` and every table the materialized views reading it feed, in turn.
/// Each such view runs its query on the write, so its reads must still resolve against the
/// projection. Live planning walks the catalog the same way and asks the same policy
/// questions.
fn static_destinations_admit(
    projected: &Projection<'_>,
    target: &str,
    database: &str,
    history: &str,
    walk: &mut ReadWalk,
) -> bool {
    let mut work = vec![target.to_owned()];
    let mut visited = BTreeSet::new();
    while let Some(name) = work.pop() {
        if !visited.insert(name.clone()) {
            continue;
        }
        if !matches!(
            projected.get(name.as_str()),
            Some(ProjectedName::Created {
                kind: ObjectKind::Table(_),
                ..
            })
        ) || !destination_admits(projected.has_secondary_structure(&name))
        {
            return false;
        }
        for (view, wiring) in &projected.wiring {
            if !wiring.sources.contains(&name) {
                continue;
            }
            if walk.triggered.insert(view.to_string()) {
                let Some(definition) = projected.definitions.get(view) else {
                    return false;
                };
                if !static_reads_are_planned_with_walk(
                    definition, database, history, projected, walk,
                ) {
                    return false;
                }
            }
            work.push(wiring.destination.clone());
        }
    }
    true
}

/// Name the unqualified dictionary reference, which the planned-read checks
/// below would only report as an unsupported statement.
fn ensure_dictionary_names_qualified(
    sql: &str,
    database: &str,
) -> Result<(), crate::SchemalaneError> {
    for name in read_dictionary_functions(sql).unwrap_or_default() {
        qualified_dictionary_name(&name, database)?;
    }
    Ok(())
}

fn static_scalar_reads_are_planned_with_walk(
    sql: &str,
    database: &str,
    history: &str,
    projected: &Projection<'_>,
    walk: &mut ReadWalk,
) -> bool {
    let dictionaries = read_dictionary_functions(sql).is_some_and(|sources| {
        sources.iter().all(|name| {
            qualified_dictionary_name(name, database).is_ok_and(|name| {
                static_read_name_is_planned(
                    ReadRole::DictionaryFunction,
                    name,
                    database,
                    history,
                    projected,
                    walk,
                )
            })
        })
    });
    let joins = read_join_functions(sql).is_some_and(|sources| {
        sources.iter().all(|name| {
            local_table_name(name, database).is_some_and(|name| {
                static_read_name_is_planned(
                    ReadRole::JoinFunction,
                    name,
                    database,
                    history,
                    projected,
                    walk,
                )
            })
        })
    });
    dictionaries && joins
}

fn static_reads_are_planned_with_walk(
    sql: &str,
    database: &str,
    history: &str,
    projected: &Projection<'_>,
    walk: &mut ReadWalk,
) -> bool {
    let tables = read_sources(sql, database, history).is_some_and(|sources| {
        sources.iter().all(|name| {
            static_read_name_is_planned(ReadRole::Source, name, database, history, projected, walk)
        })
    });
    tables && static_scalar_reads_are_planned_with_walk(sql, database, history, projected, walk)
}

fn static_reads_are_planned(
    sql: &str,
    database: &str,
    history: &str,
    projected: &Projection<'_>,
    grants: &mut BTreeSet<ReadGrant>,
) -> bool {
    let mut walk = ReadWalk::default();
    let planned = static_reads_are_planned_with_walk(sql, database, history, projected, &mut walk);
    grants.extend(walk.grants);
    planned
}

fn static_object_reads_are_planned(
    change: &ObjectChange,
    database: &str,
    history: &str,
    projected: &Projection<'_>,
    grants: &mut BTreeSet<ReadGrant>,
) -> bool {
    if !change.create {
        return true;
    }
    if let Some(destination) = &change.destination {
        let mut walk = ReadWalk::default();
        let admitted =
            static_destinations_admit(projected, destination, database, history, &mut walk);
        grants.extend(walk.grants);
        if !admitted {
            return false;
        }
    }
    if let Some(source) = read_dictionary_source(&change.sql, database, history) {
        let mut walk = ReadWalk::default();
        walk.grants.insert(ReadGrant::Select(source.table.clone()));
        let admitted = static_dictionary_source_is_planned(&source.table, projected)
            && static_scalar_reads_are_planned_with_walk(
                &change.sql,
                database,
                history,
                projected,
                &mut walk,
            );
        grants.extend(walk.grants);
        return admitted;
    }
    !matches!(change.kind, ObjectKind::View | ObjectKind::MaterializedView)
        || static_reads_are_planned(&change.sql, database, history, projected, grants)
}

fn planned_read_sources(
    sql: &str,
    database: &str,
    history: &str,
    projected: &HashMap<Cow<'_, str>, ProjectedName>,
    ordinal: u32,
) -> Result<BTreeSet<String>, StorageWriteError> {
    if read_dictionary_source(sql, database, history).is_some() {
        return Ok(BTreeSet::new());
    }
    let sources = read_sources(sql, database, history)
        .ok_or(StorageWriteError::Unsupported(ordinal as usize))?;
    let mut created = BTreeSet::new();
    for name in sources {
        match projected.get(name.as_str()) {
            Some(ProjectedName::Created { .. }) => {
                created.insert(name);
            }
            Some(ProjectedName::Vacant) => {
                return Err(StorageWriteError::TargetChanged { ordinal, name });
            }
            None => {}
        }
    }
    Ok(created)
}

fn storage_shape_is_planned(operation: &OperationShape<'_>, isolated: bool) -> bool {
    match operation {
        OperationShape::Object(_) => isolated,
        OperationShape::Drop(syntax)
            if isolated
                && matches!(
                    syntax.operation,
                    DropOperation::View | DropOperation::Dictionary
                ) =>
        {
            syntax.targets.len() == 1
        }
        OperationShape::Drop(syntax) if syntax.operation == DropOperation::Table => true,
        OperationShape::Drop(syntax)
            if syntax.operation == DropOperation::TruncateTable && syntax.targets.len() == 1 =>
        {
            true
        }
        OperationShape::Move(moves) => {
            isolated
                || matches!(
                    moves.as_slice(),
                    [TableMove {
                        operation: MoveOperation::Rename,
                        ..
                    }]
                )
        }
        OperationShape::Create(_)
        | OperationShape::Comment(_)
        | OperationShape::Alter(_)
        | OperationShape::Insert(_) => true,
        OperationShape::Drop(_) => false,
    }
}

pub(in crate::clickhouse) struct PendingStorageWrites<'target, 'sql> {
    pending: RecordedPendingHistory<'target>,
    statements: Vec<StorageWrite<'sql>>,
}

struct StorageWrite<'sql> {
    ordinal: u32,
    sql: String,
    targets: Vec<ExpectedStorageTarget<'sql>>,
    effect: StorageEffect<'sql>,
}

struct ExistingWrite<'sql> {
    name: Cow<'sql, str>,
    sql: String,
    effect: StorageEffect<'sql>,
}

enum StorageEffect<'sql> {
    Insert(InsertSource),
    Alter {
        requires_merge_tree: bool,
        reads_sources: bool,
    },
    Truncate,
    Drop,
    Create(PlainCreate<'sql>),
    Comment(String),
    Rename,
    Object(Box<ObjectChange>, super::objects::ObjectEvidence),
    LiveMove(HashMap<String, Option<ProtocolUuid>>),
}

impl StorageWrite<'_> {
    /// The statement text checked against the server function registry before it is sent.
    fn invocable(&self) -> &str {
        match &self.effect {
            StorageEffect::Insert(source) => source.invocable(&self.sql),
            _ => &self.sql,
        }
    }
}

impl StorageEffect<'_> {
    fn reads_sources(&self) -> bool {
        match self {
            Self::Insert(InsertSource::Select)
            | Self::Alter {
                reads_sources: true,
                ..
            } => true,
            Self::Object(change, _) => {
                change.create
                    && matches!(
                        change.kind,
                        ObjectKind::View | ObjectKind::MaterializedView | ObjectKind::Dictionary
                    )
            }
            _ => false,
        }
    }

    fn privilege(&self) -> StoragePrivilege {
        match self {
            Self::Object(..) => StoragePrivilege::Object,
            Self::Insert(_) => StoragePrivilege::Insert,
            Self::Alter { .. } => StoragePrivilege::Alter,
            Self::Truncate => StoragePrivilege::Truncate,
            Self::Drop => StoragePrivilege::DropTable,
            Self::Create(_) => StoragePrivilege::CreateTable,
            Self::Comment(_) => StoragePrivilege::AlterComment,
            Self::Rename | Self::LiveMove(_) => StoragePrivilege::RenameSource,
        }
    }
}

struct ExpectedStorageTarget<'sql> {
    name: Cow<'sql, str>,
    expected: TargetExpectation,
}

#[derive(Clone, Copy)]
enum ProjectedName {
    Vacant,
    Created {
        index: usize,
        file: usize,
        kind: ObjectKind,
        ordinal: u32,
    },
}

/// A materialized view's wiring: where it writes and which tables it reads.
#[derive(Clone)]
struct ViewWiring {
    destination: String,
    sources: BTreeSet<String>,
}

/// The catalog a fresh rebuild will produce, as far as migration files determine it.
/// It answers the same questions the live catalog does, as the same observation, so
/// the policy functions judge both alike.
#[derive(Default)]
struct Projection<'sql> {
    names: HashMap<Cow<'sql, str>, ProjectedName>,
    columns: HashMap<Cow<'sql, str>, Vec<LiveHistoryColumn>>,
    orders: HashMap<Cow<'sql, str>, PlainStorageOrder>,
    definitions: HashMap<Cow<'sql, str>, String>,
    wiring: HashMap<Cow<'sql, str>, ViewWiring>,
    structures: HashMap<Cow<'sql, str>, TableStructures>,
    keys: HashMap<Cow<'sql, str>, Vec<String>>,
    changed: HashSet<String>,
}

/// Re-key `map` after table moves: each moved name takes the entry of the original
/// object now at that name, and keeps none when that object had no entry.
fn rebind_entries<V: Clone>(
    map: &mut HashMap<Cow<'_, str>, V>,
    moved: &HashMap<&str, Option<&str>>,
) {
    let rebound: Vec<(String, Option<V>)> = moved
        .iter()
        .map(|(&name, &original)| {
            (
                name.to_owned(),
                original.and_then(|original| map.get(original).cloned()),
            )
        })
        .collect();
    for name in moved.keys() {
        map.remove(*name);
    }
    for (name, entry) in rebound {
        if let Some(entry) = entry {
            map.insert(Cow::Owned(name), entry);
        }
    }
}

impl<'sql> Projection<'sql> {
    fn create_table(
        &mut self,
        create: &PlainCreate<'sql>,
        index: usize,
        file: usize,
        ordinal: u32,
    ) {
        self.columns
            .insert(create.table.clone(), create.live_columns());
        self.orders
            .insert(create.table.clone(), create.storage_order());
        if let PlainStorageOrder::Column(column) = create.storage_order() {
            self.keys.insert(create.table.clone(), vec![column]);
        }
        self.insert(
            create.table.clone(),
            ProjectedName::Created {
                index,
                file,
                kind: ObjectKind::Table("MergeTree"),
                ordinal,
            },
        );
    }

    /// Record a created object. `sources` are the tables whose inserts fire a materialized view.
    fn create_object(
        &mut self,
        change: &ObjectChange,
        sources: BTreeSet<String>,
        file: usize,
        ordinal: u32,
    ) {
        let name: Cow<'sql, str> = Cow::Owned(change.name.clone());
        self.definitions
            .insert(name.clone(), change.definition.clone());
        if let Some(layout) = &change.layout {
            self.columns.insert(name.clone(), layout.columns.clone());
            self.orders.insert(name.clone(), layout.order.clone());
            self.keys.insert(name.clone(), layout.key_columns.clone());
            let mut structures = TableStructures::default();
            for (column, reads) in &layout.column_ttls {
                structures.set_column_ttl(column, Some(reads));
            }
            self.structures.insert(name.clone(), structures);
        }
        if let Some(destination) = &change.destination {
            self.wiring.insert(
                name.clone(),
                ViewWiring {
                    destination: destination.clone(),
                    sources,
                },
            );
        }
        self.insert(
            name,
            ProjectedName::Created {
                index: 0,
                file,
                kind: change.kind,
                ordinal,
            },
        );
    }

    /// Whether `name` carries an index, a projection or a table TTL.
    fn has_secondary_structure(&self, name: &str) -> bool {
        self.structures
            .get(name)
            .is_some_and(|structures| !structures.is_empty())
    }

    /// Whether inserts into `name` fire a created materialized view.
    fn feeds_view(&self, name: &str) -> bool {
        self.wiring
            .values()
            .any(|wiring| wiring.sources.contains(name))
    }

    /// What the catalog would report for `name` to a write with `privilege`.
    fn observe(&self, name: &str, privilege: StoragePrivilege) -> StorageObservation<()> {
        let Some(ProjectedName::Created { kind, .. }) = self.get(name) else {
            return StorageObservation::Vacant;
        };
        let engine = kind.engine();
        let has_triggered_views = self.feeds_view(name);
        let order = if layout_is_observed(engine, privilege, has_triggered_views, false) {
            self.orders.get(name).cloned()
        } else {
            None
        };
        StorageObservation::Local {
            uuid: (),
            engine: engine.to_owned(),
            has_triggered_views,
            has_column_expressions: false,
            columns: self.columns.get(name).cloned().unwrap_or_default(),
            order,
        }
    }

    /// Whether a dictionary the migrations created reads `table`. The server refuses to drop
    /// a table a dictionary loads from (code 630).
    fn is_dictionary_source(&self, table: &str, database: &str, history: &str) -> bool {
        self.names.iter().any(|(name, projected)| {
            matches!(
                projected,
                ProjectedName::Created {
                    kind: ObjectKind::Dictionary,
                    ..
                }
            ) && self
                .definitions
                .get(name)
                .and_then(|definition| read_dictionary_source(definition, database, history))
                .is_some_and(|source| source.table == table)
        })
    }

    /// Whether a guarded CREATE repeats a table an earlier file created. The live
    /// planner confirms the same layout against the table it observes.
    fn guarded_table_matches(&self, create: &PlainCreate<'sql>, file: usize) -> bool {
        let name = create.table.as_ref();
        matches!(
            self.get(name),
            Some(ProjectedName::Created {
                file: created,
                kind: ObjectKind::Table(_),
                ..
            }) if *created != file
        ) && matches!(
            self.observe(name, StoragePrivilege::CreateTable),
            StorageObservation::Local { columns, order: Some(order), .. }
                if create.confirms_layout(&columns, &order)
        )
    }

    fn object_is_inspectable(&self, name: &str, database: &str, history: &str) -> bool {
        match self.get(name) {
            Some(ProjectedName::Created {
                kind: ObjectKind::MaterializedView,
                ..
            }) => self.wiring.get(name).is_some_and(|wiring| {
                static_destinations_admit(
                    self,
                    &wiring.destination,
                    database,
                    history,
                    &mut ReadWalk::default(),
                )
            }),
            Some(ProjectedName::Created {
                kind: ObjectKind::Dictionary,
                ..
            }) => self
                .definitions
                .get(name)
                .and_then(|definition| read_dictionary_source(definition, database, history))
                .is_some_and(|source| static_dictionary_source_is_planned(&source.table, self)),
            _ => true,
        }
    }

    fn admit_target(
        &self,
        name: &str,
        privilege: StoragePrivilege,
        database: &str,
        history: &str,
    ) -> Option<(StorageObservation<()>, Admission)> {
        let observation = self.observe(name, privilege);
        let admission = admit_write_target(privilege, &observation).ok()?;
        if admission == Admission::Object && !self.object_is_inspectable(name, database, history) {
            return None;
        }
        Some((observation, admission))
    }

    /// Apply table moves the way live planning predicts them: each name is observed,
    /// admitted for a rename, and the moves run over those observations.
    fn apply_move(
        &mut self,
        moves: &[TableMove<'_>],
        database: &str,
        history: &str,
        ordinal: usize,
    ) -> Result<(), StorageWriteError> {
        let mut states = HashMap::new();
        for name in moves
            .iter()
            .flat_map(|movement| [movement.source.as_ref(), movement.destination.as_ref()])
        {
            let (observation, _) = self
                .admit_target(name, StoragePrivilege::RenameSource, database, history)
                .ok_or(StorageWriteError::Unsupported(ordinal))?;
            let state = match &observation {
                StorageObservation::Vacant => CatalogMoveName::Vacant,
                StorageObservation::Local { engine, order, .. } => {
                    move_state(engine, order.as_ref())
                }
            };
            states.insert(name, state);
        }
        self.rebind(&predict_move_names(moves, &states)?);
        Ok(())
    }

    /// Re-key everything known about the moved names to the objects now at them.
    fn rebind(&mut self, moved: &HashMap<&str, Option<&str>>) {
        let bindings: Vec<(String, ProjectedName)> = moved
            .iter()
            .map(|(&name, &original)| {
                let binding = original
                    .and_then(|original| self.names.get(original).copied())
                    .unwrap_or(ProjectedName::Vacant);
                (name.to_owned(), binding)
            })
            .collect();
        let changed: Vec<(String, bool)> = moved
            .iter()
            .map(|(&name, &original)| {
                (
                    name.to_owned(),
                    original.is_some_and(|original| self.changed.contains(original)),
                )
            })
            .collect();
        for (name, binding) in bindings {
            self.names.insert(Cow::Owned(name), binding);
        }
        rebind_entries(&mut self.columns, moved);
        rebind_entries(&mut self.orders, moved);
        rebind_entries(&mut self.definitions, moved);
        rebind_entries(&mut self.wiring, moved);
        rebind_entries(&mut self.structures, moved);
        rebind_entries(&mut self.keys, moved);
        for (name, flagged) in changed {
            if flagged {
                self.changed.insert(name);
            } else {
                self.changed.remove(&name);
            }
        }
    }

    /// Apply a column change to the projection, and report whether the server accepts it. It
    /// refuses to rename or drop a key column, to give one a `TTL`, or to change its type
    /// except to one that stores the same bytes. It also refuses to drop a column that an
    /// index, a projection or a `TTL` reads, and to rename one a projection reads.
    fn change_columns(&mut self, table: &str, change: &ColumnChange) -> bool {
        self.changed.insert(table.to_owned());
        let is_key = |name: &str| {
            self.keys
                .get(table)
                .is_some_and(|keys| keys.iter().any(|key| key == name))
        };
        let type_is_kept = |name: &str, new: &str| {
            self.columns
                .get(table)
                .and_then(|columns| columns.iter().find(|column| column.name() == name))
                .is_none_or(|old| key_type_change_is_safe(old.type_name(), new))
        };
        let refused = match change {
            ColumnChange::Rename { from: name, .. } | ColumnChange::Drop { name } => is_key(name),
            ColumnChange::Modify {
                name,
                type_name,
                ttl,
            } => is_key(name) && (ttl.is_some() || !type_is_kept(name, type_name)),
            ColumnChange::Add { .. } => false,
        };
        if refused
            || !self
                .columns
                .get_mut(table)
                .is_none_or(|columns| apply_checked_column_change(change, columns))
        {
            return false;
        }
        let structures = self
            .structures
            .entry(Cow::Owned(table.to_owned()))
            .or_default();
        let accepted = match change {
            ColumnChange::Drop { name } => structures.drop_column(name),
            ColumnChange::Rename { from, to } => structures.rename_column(from, to),
            ColumnChange::Add { name, ttl, .. } | ColumnChange::Modify { name, ttl, .. } => {
                if ttl.is_some() {
                    structures.set_column_ttl(name, ttl.as_deref());
                }
                true
            }
        };
        if let ColumnChange::Rename { from, to } = change
            && let Some(order) = self.orders.get_mut(table)
            && matches!(order, PlainStorageOrder::Column(key) if key == from)
        {
            *order = PlainStorageOrder::Column(to.clone());
        }
        accepted
    }

    fn drop_table(&mut self, name: Cow<'sql, str>) {
        self.columns.remove(&name);
        self.orders.remove(&name);
        self.definitions.remove(&name);
        self.wiring.remove(&name);
        self.structures.remove(&name);
        self.keys.remove(&name);
        self.changed.remove(name.as_ref());
        self.insert(name, ProjectedName::Vacant);
    }
}

impl<'sql> std::ops::Deref for Projection<'sql> {
    type Target = HashMap<Cow<'sql, str>, ProjectedName>;

    fn deref(&self) -> &Self::Target {
        &self.names
    }
}

impl std::ops::DerefMut for Projection<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.names
    }
}

fn apply_projection_to_evidence(
    projected: &Projection<'_>,
    name: &str,
    mut evidence: StorageTargetEvidence,
) -> StorageTargetEvidence {
    if let Some(columns) = projected.columns.get(name) {
        evidence.columns.clone_from(columns);
    }
    if let Some(order) = projected.orders.get(name) {
        evidence.order = Some(order.clone());
    }
    evidence
}

fn apply_projection_to_drop_evidence(
    projected: &Projection<'_>,
    name: &str,
    evidence: StorageTargetEvidence,
) -> StorageTargetEvidence {
    let mut evidence = apply_projection_to_evidence(projected, name, evidence);
    evidence.order = None;
    evidence
}

fn created_expectation(projected: &Projection<'_>, name: &str, ordinal: u32) -> TargetExpectation {
    projected
        .columns
        .get(name)
        .map_or(TargetExpectation::CreatedBy(ordinal), |columns| {
            TargetExpectation::CreatedSchema {
                ordinal,
                columns: columns.clone(),
                order: projected.orders.get(name).cloned(),
            }
        })
}

enum TargetExpectation {
    Vacant,
    Live(StorageTargetEvidence),
    CreatedBy(u32),
    CreatedSchema {
        ordinal: u32,
        columns: Vec<LiveHistoryColumn>,
        order: Option<PlainStorageOrder>,
    },
}

fn columns_match(actual: &[LiveHistoryColumn], expected: &[LiveHistoryColumn]) -> bool {
    actual.len() == expected.len()
        && actual.iter().zip(expected).all(|(actual, expected)| {
            actual.name() == expected.name() && actual.type_name() == expected.type_name()
        })
}

impl TargetExpectation {
    fn expected_uuid<'a>(
        &'a self,
        created: &'a HashMap<u32, StorageTargetEvidence>,
    ) -> Option<&'a ProtocolUuid> {
        match self {
            Self::Vacant => None,
            Self::Live(evidence) => Some(&evidence.uuid),
            Self::CreatedBy(ordinal) | Self::CreatedSchema { ordinal, .. } => {
                Some(&created.get(ordinal)?.uuid)
            }
        }
    }

    fn matches(
        &self,
        observed: Option<&StorageTargetEvidence>,
        created: &HashMap<u32, StorageTargetEvidence>,
        privilege: StoragePrivilege,
    ) -> bool {
        match self {
            Self::Vacant => observed.is_none(),
            Self::Live(expected) => observed.is_some_and(|actual| {
                actual.uuid == expected.uuid
                    && actual.engine == expected.engine
                    && actual.order == expected.order
                    && columns_match(&actual.columns, &expected.columns)
            }),
            Self::CreatedBy(ordinal) => {
                observed
                    .zip(created.get(ordinal))
                    .is_some_and(|(actual, expected)| {
                        actual.uuid == expected.uuid
                            && (matches!(
                                privilege,
                                StoragePrivilege::DropTable
                                    | StoragePrivilege::Truncate
                                    | StoragePrivilege::Alter
                            ) || (columns_match(&actual.columns, &expected.columns)
                                && actual.order == expected.order))
                    })
            }
            Self::CreatedSchema {
                ordinal,
                columns,
                order,
            } => observed
                .zip(created.get(ordinal))
                .is_some_and(|(actual, expected)| {
                    actual.uuid == expected.uuid
                        && (matches!(
                            privilege,
                            StoragePrivilege::DropTable
                                | StoragePrivilege::Truncate
                                | StoragePrivilege::Alter
                        ) || (columns_match(&actual.columns, columns)
                            && actual.order.as_ref() == order.as_ref().or(expected.order.as_ref())))
                }),
        }
    }
}

#[derive(PartialEq, Eq)]
struct StorageTargetEvidence {
    uuid: ProtocolUuid,
    engine: String,
    columns: Vec<LiveHistoryColumn>,
    order: Option<PlainStorageOrder>,
}

#[cfg(test)]
impl<'target> HeldMarker<'target> {
    /// Stage supported local storage writes and verify the complete file before pending history.
    pub(in crate::clickhouse) async fn prepare_local_storage_migration<'sql>(
        mut self,
        source: &'sql str,
        history: &str,
        entry: MigrationHistoryEntry<'_>,
        cancel: &CancelToken,
    ) -> Result<PendingStorageWrites<'target, 'sql>, StorageWriteError> {
        let statements = self
            .plan_local_storage_migration(source, history, &entry, cancel)
            .await?;
        let durable = self
            .prepare_durable_history_for_migration(history, cancel)
            .await
            .map_err(StorageWriteError::Durability)?;
        let pending = durable
            .record_pending(entry, cancel)
            .await
            .map_err(StorageWriteError::Pending)?;
        Ok(PendingStorageWrites {
            pending,
            statements,
        })
    }
}

impl HeldMarker<'_> {
    async fn plan_local_storage_migration<'sql>(
        &mut self,
        source: &'sql str,
        history: &str,
        entry: &MigrationHistoryEntry<'_>,
        cancel: &CancelToken,
    ) -> Result<Vec<StorageWrite<'sql>>, StorageWriteError> {
        if !crate::checksum::calculate_checksum(entry.script, source.as_bytes())
            .is_ok_and(|checksum| checksum == entry.checksum)
        {
            return Err(StorageWriteError::Checksum);
        }
        let shapes = parse_known_write_shapes(source, self.bound.database(), history)?;
        let isolated = shapes.len() == 1;
        let mut projected = Projection::default();
        let mut statements: Vec<StorageWrite<'sql>> = Vec::with_capacity(shapes.len());
        self.require_storage_write_marker(cancel).await?;
        for shape in shapes {
            let ordinal = u32::try_from(shape.ordinal)
                .map_err(|_| StorageWriteError::Unsupported(shape.ordinal))?;
            if !storage_shape_is_planned(&shape.operation, isolated) {
                return Err(StorageWriteError::Unsupported(shape.ordinal));
            }
            self.check_user_functions(shape.invocable, false, ordinal)
                .await?;
            self.check_mutation_pool(shape.mutation_pool_entries, ordinal)
                .await?;
            let statement = match shape.operation {
                OperationShape::Object(change) if isolated => {
                    self.plan_object(change, history, ordinal).await?
                }
                OperationShape::Drop(syntax)
                    if isolated
                        && matches!(
                            syntax.operation,
                            DropOperation::View | DropOperation::Dictionary
                        ) =>
                {
                    let change = ObjectChange::drop_object(&syntax, self.bound.database())
                        .ok_or(StorageWriteError::Unsupported(shape.ordinal))?;
                    self.plan_object(change, history, ordinal).await?
                }
                OperationShape::Drop(syntax) if syntax.operation == DropOperation::Table => {
                    self.plan_storage_drop(syntax, &mut projected, history, ordinal, cancel)
                        .await?
                }
                OperationShape::Create(create) => {
                    self.plan_plain_create(
                        create,
                        &mut projected,
                        history,
                        ordinal,
                        statements.len(),
                        cancel,
                    )
                    .await?
                }
                OperationShape::Comment(comment) => {
                    self.plan_table_comment(comment, &projected, history, ordinal, cancel)
                        .await?
                }
                OperationShape::Alter(alter) => {
                    self.plan_alter(alter, &mut projected, &statements, history, ordinal, cancel)
                        .await?
                }
                OperationShape::Insert(insert) if insert.data == InsertSource::Select => {
                    let sql = insert
                        .select_sql(self.bound.database())
                        .map_err(|source| StorageWriteError::LiteralValues { ordinal, source })?;
                    let write = ExistingWrite {
                        name: insert.table,
                        sql,
                        effect: StorageEffect::Insert(insert.data),
                    };
                    self.plan_existing(write, &projected, history, ordinal, cancel)
                        .await?
                }
                OperationShape::Drop(syntax)
                    if syntax.operation == DropOperation::TruncateTable
                        && syntax.targets.len() == 1 =>
                {
                    let if_exists = syntax.if_exists;
                    let Some(name) = syntax.targets.into_iter().next() else {
                        return Err(StorageWriteError::Unsupported(shape.ordinal));
                    };
                    self.plan_storage_truncate(
                        name, if_exists, &projected, history, ordinal, cancel,
                    )
                    .await?
                }
                OperationShape::Insert(insert) => {
                    let insert = insert
                        .into_literal_values()
                        .map_err(|source| StorageWriteError::LiteralValues { ordinal, source })?;
                    self.plan_storage_insert(
                        insert,
                        &statements,
                        &projected,
                        history,
                        ordinal,
                        cancel,
                    )
                    .await?
                }
                OperationShape::Move(moves) if isolated => {
                    self.plan_live_move(&moves, history, ordinal, cancel)
                        .await?
                }
                OperationShape::Move(moves) => {
                    self.plan_created_rename(moves, &mut projected, history, ordinal, cancel)
                        .await?
                }
                _ => return Err(StorageWriteError::Unsupported(shape.ordinal)),
            };
            if statement.effect.reads_sources() {
                let created = planned_read_sources(
                    &statement.sql,
                    self.bound.database(),
                    history,
                    &projected,
                    ordinal,
                )?;
                self.check_read_sources(&statement.sql, history, ordinal, &created)
                    .await?;
            }
            statements.push(statement);
        }
        Ok(statements)
    }

    async fn plan_alter<'sql>(
        &mut self,
        alter: LocalAlter<'sql>,
        projected: &mut Projection<'sql>,
        statements: &[StorageWrite<'sql>],
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let requires_merge_tree = alter.requires_merge_tree;
        let reads_sources = alter.reads_sources;
        let table = alter.table.clone();
        let column_change = alter.column_change.clone();
        let sql = format!(
            "ALTER TABLE {}.{} {}",
            backquoted(self.bound.database()),
            backquoted(&alter.table),
            alter.action
        );
        let write = ExistingWrite {
            name: alter.table,
            sql,
            effect: StorageEffect::Alter {
                requires_merge_tree,
                reads_sources,
            },
        };
        let statement = self
            .plan_existing(write, projected, history, ordinal, cancel)
            .await?;
        if requires_merge_tree {
            self.require_planned_merge_tree(&statement, projected, statements, ordinal as usize)
                .await?;
        }
        if let Some(change) = column_change {
            if !projected.columns.contains_key(&table) {
                let columns = statement
                    .targets
                    .first()
                    .and_then(|target| match &target.expected {
                        TargetExpectation::Live(evidence) => Some(evidence.columns.clone()),
                        _ => None,
                    })
                    .ok_or_else(|| StorageWriteError::TargetChanged {
                        ordinal,
                        name: table.to_string(),
                    })?;
                projected.columns.insert(table.clone(), columns);
            }
            if matches!(change, ColumnChange::Rename { .. })
                && !projected.orders.contains_key(&table)
                && let Some(order) =
                    statement
                        .targets
                        .first()
                        .and_then(|target| match &target.expected {
                            TargetExpectation::Live(evidence) => evidence.order.clone(),
                            _ => None,
                        })
            {
                projected.orders.insert(table.clone(), order);
            }
            if !projected.change_columns(table.as_ref(), &change) {
                return Err(StorageWriteError::AlterRefused {
                    ordinal,
                    name: table.into_owned(),
                });
            }
        }
        Ok(statement)
    }

    async fn plan_object<'sql>(
        &mut self,
        change: ObjectChange,
        history: &str,
        ordinal: u32,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let evidence = self
            .inspect_object(&change, history, ordinal, false)
            .await?;
        Ok(StorageWrite {
            ordinal,
            sql: change.sql.clone(),
            targets: Vec::new(),
            effect: StorageEffect::Object(Box::new(change), evidence),
        })
    }

    async fn require_planned_merge_tree(
        &mut self,
        statement: &StorageWrite<'_>,
        projected: &HashMap<Cow<'_, str>, ProjectedName>,
        statements: &[StorageWrite<'_>],
        shape_ordinal: usize,
    ) -> Result<(), StorageWriteError> {
        for target in &statement.targets {
            // Plain CREATE emits MergeTree. IF NOT EXISTS can instead reuse
            // a live table, possibly renamed later in this file.
            if let Some(ProjectedName::Created { index, kind, .. }) = projected.get(&target.name) {
                if !matches!(kind, ObjectKind::Table(engine) if is_merge_tree_engine(engine)) {
                    return Err(StorageWriteError::Unsupported(shape_ordinal));
                }
                let creation = statements
                    .get(*index)
                    .ok_or(StorageWriteError::Unsupported(shape_ordinal))?;
                for original in &creation.targets {
                    if matches!(original.expected, TargetExpectation::Live(_)) {
                        self.require_merge_tree(&original.name).await?;
                    }
                }
            } else {
                self.require_merge_tree(&target.name).await?;
            }
        }
        Ok(())
    }

    async fn plan_existing<'sql>(
        &mut self,
        ExistingWrite { name, sql, effect }: ExistingWrite<'sql>,
        projected: &Projection<'sql>,
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let privilege = effect.privilege();
        self.require_storage_write_access(&name, ordinal, privilege, cancel)
            .await?;
        let expected = match projected.get(&name) {
            Some(ProjectedName::Created { ordinal, .. }) => {
                created_expectation(projected, &name, *ordinal)
            }
            Some(ProjectedName::Vacant) => {
                return Err(StorageWriteError::TargetChanged {
                    ordinal,
                    name: name.into_owned(),
                });
            }
            None => {
                let evidence = self
                    .observe_write_target(&name, history, ordinal, privilege, cancel)
                    .await?
                    .ok_or_else(|| StorageWriteError::TargetChanged {
                        ordinal,
                        name: name.to_string(),
                    })?;
                TargetExpectation::Live(apply_projection_to_evidence(projected, &name, evidence))
            }
        };
        Ok(StorageWrite {
            ordinal,
            sql,
            targets: vec![ExpectedStorageTarget { name, expected }],
            effect,
        })
    }

    async fn plan_storage_truncate<'sql>(
        &mut self,
        name: Cow<'sql, str>,
        if_exists: bool,
        projected: &Projection<'sql>,
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let privilege = StoragePrivilege::Truncate;
        self.require_storage_write_access(&name, ordinal, privilege, cancel)
            .await?;
        let expected = match projected.get(&name) {
            Some(ProjectedName::Vacant) => TargetExpectation::Vacant,
            Some(ProjectedName::Created { ordinal, .. }) => {
                created_expectation(projected, &name, *ordinal)
            }
            None => {
                let observed = self
                    .observe_write_target(&name, history, ordinal, privilege, cancel)
                    .await?;
                match observed {
                    Some(evidence) => TargetExpectation::Live(apply_projection_to_drop_evidence(
                        projected, &name, evidence,
                    )),
                    None => TargetExpectation::Vacant,
                }
            }
        };
        if matches!(expected, TargetExpectation::Vacant) && !if_exists {
            return Err(StorageWriteError::TargetChanged {
                ordinal,
                name: name.into_owned(),
            });
        }
        let condition = if if_exists { "IF EXISTS " } else { "" };
        Ok(StorageWrite {
            ordinal,
            sql: format!(
                "TRUNCATE TABLE {condition}{}.{} SYNC",
                backquoted(self.bound.database()),
                backquoted(&name)
            ),
            targets: vec![ExpectedStorageTarget { name, expected }],
            effect: StorageEffect::Truncate,
        })
    }

    async fn plan_plain_create<'sql>(
        &mut self,
        create: PlainCreate<'sql>,
        projected: &mut Projection<'sql>,
        history: &str,
        ordinal: u32,
        statement_index: usize,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        if projected.changed.contains(create.table.as_ref())
            || (create.if_not_exists && projected.columns.contains_key(&create.table))
        {
            return Err(StorageWriteError::TargetChanged {
                ordinal,
                name: create.table.into_owned(),
            });
        }
        let privilege = StoragePrivilege::CreateTable;
        self.require_storage_write_access(&create.table, ordinal, privilege, cancel)
            .await?;
        let expected = match projected.get(&create.table) {
            Some(ProjectedName::Vacant) => TargetExpectation::Vacant,
            Some(ProjectedName::Created { .. }) => {
                return Err(StorageWriteError::TargetChanged {
                    ordinal,
                    name: create.table.into_owned(),
                });
            }
            None => match self
                .observe_write_target(&create.table, history, ordinal, privilege, cancel)
                .await?
            {
                None => TargetExpectation::Vacant,
                Some(target)
                    if create.if_not_exists
                        && target.order.as_ref().is_some_and(|order| {
                            create.confirms_layout(&target.columns, order)
                        }) =>
                {
                    TargetExpectation::Live(target)
                }
                Some(_) => {
                    return Err(StorageWriteError::TargetChanged {
                        ordinal,
                        name: create.table.into_owned(),
                    });
                }
            },
        };
        projected.create_table(&create, statement_index, 0, ordinal);
        let sql = create.qualified_sql(self.bound.database());
        Ok(StorageWrite {
            ordinal,
            sql,
            targets: vec![ExpectedStorageTarget {
                name: create.table.clone(),
                expected,
            }],
            effect: StorageEffect::Create(create),
        })
    }

    async fn plan_live_move<'sql>(
        &mut self,
        moves: &[TableMove<'sql>],
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let mut names = HashMap::new();
        let mut identities = HashMap::new();
        let mut targets = Vec::new();
        let mut pairs = Vec::new();
        let database = backquoted(self.bound.database());
        let exchange = moves
            .first()
            .is_some_and(|pair| pair.operation == MoveOperation::Exchange);
        for pair in moves {
            for (name, privilege) in [
                (&pair.source, StoragePrivilege::RenameSource),
                (&pair.destination, StoragePrivilege::RenameDestination),
            ] {
                self.require_storage_write_access(name, ordinal, privilege, cancel)
                    .await?;
                if exchange {
                    self.require_storage_write_access(
                        name,
                        ordinal,
                        StoragePrivilege::RenameSource,
                        cancel,
                    )
                    .await?;
                    self.require_storage_write_access(
                        name,
                        ordinal,
                        StoragePrivilege::RenameDestination,
                        cancel,
                    )
                    .await?;
                }
                if names.contains_key(name.as_ref()) {
                    continue;
                }
                let observed = self
                    .observe_write_target(
                        name,
                        history,
                        ordinal,
                        StoragePrivilege::RenameSource,
                        cancel,
                    )
                    .await?;
                let state = match &observed {
                    None => CatalogMoveName::Vacant,
                    Some(target) => {
                        let state = move_state(&target.engine, target.order.as_ref());
                        if state == CatalogMoveName::Eligible {
                            identities.insert(name.as_ref(), target.uuid.clone());
                        }
                        state
                    }
                };
                names.insert(name.as_ref(), state);
                targets.push(ExpectedStorageTarget {
                    name: name.clone(),
                    expected: observed.map_or(TargetExpectation::Vacant, TargetExpectation::Live),
                });
            }
            let guard = if pair.operation == MoveOperation::RenameIfExists {
                "IF EXISTS "
            } else {
                ""
            };
            let operator = if exchange { "AND" } else { "TO" };
            pairs.push(format!(
                "{guard}{database}.{} {operator} {database}.{}",
                backquoted(&pair.source),
                backquoted(&pair.destination)
            ));
        }
        let expected = predict_move_names(moves, &names)?
            .into_iter()
            .map(|(name, source)| {
                (
                    name.to_owned(),
                    source.and_then(|key| identities.get(key)).cloned(),
                )
            })
            .collect();
        let operation = if exchange {
            "EXCHANGE TABLES"
        } else {
            "RENAME TABLE"
        };
        Ok(StorageWrite {
            ordinal,
            sql: format!("{operation} {}", pairs.join(", ")),
            targets,
            effect: StorageEffect::LiveMove(expected),
        })
    }

    async fn plan_created_rename<'sql>(
        &mut self,
        moves: Vec<TableMove<'sql>>,
        projected: &mut Projection<'sql>,
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let [movement] = moves.as_slice() else {
            return Err(StorageWriteError::Unsupported(ordinal as usize));
        };
        if movement.operation != MoveOperation::Rename {
            return Err(StorageWriteError::Unsupported(ordinal as usize));
        }
        let source = &movement.source;
        let destination = &movement.destination;
        let Some(ProjectedName::Created {
            ordinal: creation, ..
        }) = projected.get(source).copied()
        else {
            return Err(StorageWriteError::Unsupported(ordinal as usize));
        };

        let privilege = StoragePrivilege::RenameSource;
        self.require_storage_write_access(source, ordinal, privilege, cancel)
            .await?;
        self.require_storage_write_access(
            destination,
            ordinal,
            StoragePrivilege::RenameDestination,
            cancel,
        )
        .await?;
        let vacant = match projected.get(destination) {
            Some(ProjectedName::Vacant) => true,
            Some(ProjectedName::Created { .. }) => false,
            None => self
                .observe_write_target(destination, history, ordinal, privilege, cancel)
                .await?
                .is_none(),
        };
        if !vacant {
            return Err(StorageWriteError::TargetChanged {
                ordinal,
                name: destination.to_string(),
            });
        }

        let expected = created_expectation(projected, source, creation);
        projected.rebind(&predict_move_names(
            &moves,
            &HashMap::from([
                (source.as_ref(), CatalogMoveName::Eligible),
                (destination.as_ref(), CatalogMoveName::Vacant),
            ]),
        )?);
        let database = backquoted(self.bound.database());
        Ok(StorageWrite {
            ordinal,
            sql: format!(
                "RENAME TABLE {database}.{} TO {database}.{}",
                backquoted(source),
                backquoted(destination),
            ),
            targets: vec![
                ExpectedStorageTarget {
                    name: source.clone(),
                    expected,
                },
                ExpectedStorageTarget {
                    name: destination.clone(),
                    expected: TargetExpectation::Vacant,
                },
            ],
            effect: StorageEffect::Rename,
        })
    }

    async fn plan_table_comment<'sql>(
        &mut self,
        comment: TableComment<'sql>,
        projected: &Projection<'sql>,
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let privilege = StoragePrivilege::AlterComment;
        self.require_storage_write_access(&comment.table, ordinal, privilege, cancel)
            .await?;
        let expected = match projected.get(&comment.table) {
            Some(ProjectedName::Vacant) => TargetExpectation::Vacant,
            Some(ProjectedName::Created { ordinal, .. }) => {
                created_expectation(projected, &comment.table, *ordinal)
            }
            None => {
                let evidence = self
                    .observe_write_target(&comment.table, history, ordinal, privilege, cancel)
                    .await?
                    .ok_or_else(|| StorageWriteError::TargetChanged {
                        ordinal,
                        name: comment.table.to_string(),
                    })?;
                TargetExpectation::Live(apply_projection_to_evidence(
                    projected,
                    &comment.table,
                    evidence,
                ))
            }
        };
        if matches!(expected, TargetExpectation::Vacant) {
            return Err(StorageWriteError::TargetChanged {
                ordinal,
                name: comment.table.into_owned(),
            });
        }
        let sql = comment.qualified_sql(self.bound.database());
        Ok(StorageWrite {
            ordinal,
            sql,
            targets: vec![ExpectedStorageTarget {
                name: comment.table,
                expected,
            }],
            effect: StorageEffect::Comment(comment.comment),
        })
    }

    async fn plan_storage_insert<'sql>(
        &mut self,
        insert: LiteralInsert<'sql>,
        statements: &[StorageWrite<'sql>],
        projected: &Projection<'sql>,
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let privilege = StoragePrivilege::Insert;
        self.require_storage_write_access(&insert.table, ordinal, privilege, cancel)
            .await?;
        let projection = projected.get(&insert.table).copied();
        let expected = match projection {
            Some(ProjectedName::Vacant) => {
                return Err(StorageWriteError::TargetChanged {
                    ordinal,
                    name: insert.table.into_owned(),
                });
            }
            Some(ProjectedName::Created {
                index,
                ordinal: creation,
                ..
            }) => {
                let declaration = statements
                    .get(index)
                    .and_then(|statement| match &statement.effect {
                        StorageEffect::Create(declaration) => Some(declaration),
                        _ => None,
                    })
                    .ok_or(StorageWriteError::TargetChanged {
                        ordinal,
                        name: insert.table.to_string(),
                    })?;
                if let Some(columns) = projected.columns.get(&insert.table) {
                    insert
                        .validate_column_types(columns)
                        .map_err(|source| StorageWriteError::LiteralTypes { ordinal, source })?;
                    TargetExpectation::CreatedSchema {
                        ordinal: creation,
                        columns: columns.clone(),
                        order: projected.orders.get(&insert.table).cloned(),
                    }
                } else {
                    insert
                        .validate_type_pairs(&declaration.column_types())
                        .map_err(|source| StorageWriteError::LiteralTypes { ordinal, source })?;
                    TargetExpectation::CreatedBy(creation)
                }
            }
            None => {
                let Some(mut observed) = self
                    .observe_write_target(&insert.table, history, ordinal, privilege, cancel)
                    .await?
                else {
                    return Err(StorageWriteError::TargetChanged {
                        ordinal,
                        name: insert.table.into_owned(),
                    });
                };
                if let Some(columns) = projected.columns.get(&insert.table) {
                    insert
                        .validate_column_types(columns)
                        .map_err(|source| StorageWriteError::LiteralTypes { ordinal, source })?;
                    observed.columns.clone_from(columns);
                } else {
                    insert
                        .validate_column_types(&observed.columns)
                        .map_err(|source| StorageWriteError::LiteralTypes { ordinal, source })?;
                }
                TargetExpectation::Live(apply_projection_to_evidence(
                    projected,
                    &insert.table,
                    observed,
                ))
            }
        };
        Ok(StorageWrite {
            ordinal,
            sql: insert.qualified_sql(self.bound.database()),
            targets: vec![ExpectedStorageTarget {
                name: insert.table,
                expected,
            }],
            effect: StorageEffect::Insert(InsertSource::Values),
        })
    }

    async fn plan_storage_drop<'sql>(
        &mut self,
        syntax: DropSyntax<'sql>,
        projected: &mut Projection<'sql>,
        history: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<StorageWrite<'sql>, StorageWriteError> {
        let mut targets = Vec::with_capacity(syntax.targets.len());
        for name in syntax.targets {
            let privilege = StoragePrivilege::DropTable;
            self.require_storage_write_access(&name, ordinal, privilege, cancel)
                .await?;
            let expected = match projected.get(&name) {
                Some(ProjectedName::Vacant) => TargetExpectation::Vacant,
                Some(ProjectedName::Created { ordinal, .. }) => {
                    TargetExpectation::CreatedBy(*ordinal)
                }
                None => {
                    let observed = self
                        .observe_write_target(&name, history, ordinal, privilege, cancel)
                        .await?;
                    match observed {
                        Some(evidence) => TargetExpectation::Live(
                            apply_projection_to_drop_evidence(projected, &name, evidence),
                        ),
                        None => TargetExpectation::Vacant,
                    }
                }
            };
            if matches!(expected, TargetExpectation::Vacant) && !syntax.if_exists {
                return Err(StorageWriteError::TargetChanged {
                    ordinal,
                    name: name.into_owned(),
                });
            }
            projected.drop_table(name.clone());
            targets.push(ExpectedStorageTarget { name, expected });
        }
        let database = backquoted(self.bound.database());
        let names = targets
            .iter()
            .map(|target| format!("{database}.{}", backquoted(&target.name)))
            .collect::<Vec<_>>()
            .join(", ");
        let condition = if syntax.if_exists { "IF EXISTS " } else { "" };
        Ok(StorageWrite {
            ordinal,
            sql: format!("DROP TABLE {condition}{names} SYNC"),
            targets,
            effect: StorageEffect::Drop,
        })
    }

    async fn require_storage_write_access(
        &mut self,
        name: &str,
        ordinal: u32,
        privilege: StoragePrivilege,
        cancel: &CancelToken,
    ) -> Result<(), StorageWriteError> {
        let grant = self
            .bound
            .require_storage_write_grant(name, privilege, ordinal);
        match select(pin!(cancel.cancelled()), pin!(grant)).await {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                result.map_err(|source| StorageWriteError::Catalog { ordinal, source })?;
            }
            _ => return Err(StorageWriteError::Cancelled),
        }
        Ok(())
    }

    async fn verify_storage_effect(
        &mut self,
        statement: StorageWrite<'_>,
        history: &str,
        created: &mut HashMap<u32, StorageTargetEvidence>,
        cancel: &CancelToken,
    ) -> Result<(), StorageWriteError> {
        let ordinal = statement.ordinal;
        let privilege = statement.effect.privilege();
        match statement.effect {
            StorageEffect::Object(change, _) => {
                self.inspect_object(&change, history, ordinal, true).await?;
            }
            StorageEffect::Insert(_) => {}
            StorageEffect::Alter { .. } | StorageEffect::Truncate => {
                super::confirm_idle_history(self, cancel)
                    .await
                    .map_err(|_| StorageWriteError::UnsettledAlter { ordinal })?;
                for target in statement.targets {
                    let observed = self
                        .observe_write_target(&target.name, history, ordinal, privilege, cancel)
                        .await?;
                    if observed.as_ref().map(|evidence| &evidence.uuid)
                        != target.expected.expected_uuid(created)
                    {
                        return Err(StorageWriteError::TargetChanged {
                            ordinal,
                            name: target.name.into_owned(),
                        });
                    }
                }
            }
            StorageEffect::Create(create) => {
                let observed = self
                    .observe_write_target(&create.table, history, ordinal, privilege, cancel)
                    .await?;
                let Some(observed) = observed.filter(|target| {
                    target
                        .order
                        .as_ref()
                        .is_some_and(|order| create.confirms_layout(&target.columns, order))
                }) else {
                    return Err(StorageWriteError::TargetChanged {
                        ordinal,
                        name: create.table.into_owned(),
                    });
                };
                created.insert(ordinal, observed);
            }
            StorageEffect::Drop => {
                for target in statement.targets {
                    if self
                        .observe_write_target(&target.name, history, ordinal, privilege, cancel)
                        .await?
                        .is_some()
                    {
                        return Err(StorageWriteError::TargetChanged {
                            ordinal,
                            name: target.name.into_owned(),
                        });
                    }
                }
            }
            StorageEffect::LiveMove(expected) => {
                for (name, uuid) in expected {
                    let current = self
                        .observe_write_target(&name, history, ordinal, privilege, cancel)
                        .await?;
                    if current.map(|target| target.uuid) != uuid {
                        return Err(StorageWriteError::TargetChanged { ordinal, name });
                    }
                }
            }
            StorageEffect::Rename => {
                let [source, destination] = statement.targets.as_slice() else {
                    return Err(StorageWriteError::Unsupported(ordinal as usize));
                };
                for (target, expected) in [
                    (source, &destination.expected),
                    (destination, &source.expected),
                ] {
                    let observed = self
                        .observe_write_target(&target.name, history, ordinal, privilege, cancel)
                        .await?;
                    if !expected.matches(observed.as_ref(), created, privilege) {
                        return Err(StorageWriteError::TargetChanged {
                            ordinal,
                            name: target.name.to_string(),
                        });
                    }
                }
            }
            StorageEffect::Comment(comment) => {
                let [target] = statement.targets.as_slice() else {
                    return Err(StorageWriteError::Unsupported(ordinal as usize));
                };
                let Some(uuid) = target.expected.expected_uuid(created) else {
                    return Err(StorageWriteError::TargetChanged {
                        ordinal,
                        name: target.name.to_string(),
                    });
                };
                self.verify_comment_after_alter(&target.name, uuid, &comment, ordinal, cancel)
                    .await?;
            }
        }
        Ok(())
    }

    async fn verify_comment_after_alter(
        &mut self,
        target: &str,
        expected_uuid: &ProtocolUuid,
        comment: &str,
        ordinal: u32,
        cancel: &CancelToken,
    ) -> Result<(), StorageWriteError> {
        let inspect = async {
            let mutations = self
                .bound
                .observe_pending_mutations(&self.table_uuid, ordinal)
                .await
                .map_err(|source| StorageWriteError::Catalog { ordinal, source })?;
            let work_idle = self
                .bound
                .observe_work_idle(ordinal)
                .await
                .map_err(|source| StorageWriteError::Catalog { ordinal, source })?;
            if !mutations.is_empty() || !work_idle {
                return Err(StorageWriteError::UnsettledAlter { ordinal });
            }
            self.bound
                .confirms_table_comment(target, expected_uuid, comment, ordinal)
                .await
                .map_err(|source| StorageWriteError::Catalog { ordinal, source })
        };
        match select(pin!(cancel.cancelled()), pin!(inspect)).await {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                if result? {
                    Ok(())
                } else {
                    Err(StorageWriteError::TargetChanged {
                        ordinal,
                        name: target.to_owned(),
                    })
                }
            }
            _ => Err(StorageWriteError::Cancelled),
        }
    }

    pub(super) async fn require_storage_write_marker(
        &mut self,
        cancel: &CancelToken,
    ) -> Result<(), StorageWriteError> {
        let state = inspect_until_cancelled(
            &mut self.bound,
            cancel,
            StorageWriteError::Marker,
            StorageWriteError::Cancelled,
        )
        .await?;
        if matches!(state, CatalogMarker::Owned { table_uuid } if table_uuid == self.table_uuid) {
            Ok(())
        } else {
            Err(StorageWriteError::MarkerLost)
        }
    }

    async fn observe_write_target(
        &mut self,
        name: &str,
        history: &str,
        ordinal: u32,
        privilege: StoragePrivilege,
        cancel: &CancelToken,
    ) -> Result<Option<StorageTargetEvidence>, StorageWriteError> {
        let observation = match select(
            pin!(cancel.cancelled()),
            pin!(
                self.bound
                    .observe_storage_target(name, history, privilege, ordinal)
            ),
        )
        .await
        {
            Either::Right((result, _)) if !cancel.is_cancelled() => {
                result.map_err(|source| StorageWriteError::Catalog { ordinal, source })?
            }
            _ => return Err(StorageWriteError::Cancelled),
        };
        let denied = || StorageWriteError::TargetChanged {
            ordinal,
            name: name.to_owned(),
        };
        match admit_write_target(privilege, &observation).map_err(|_| denied())? {
            Admission::Object => self.check_object_move(name, history, ordinal).await?,
            Admission::Triggered => {
                self.check_destinations(name, history, ordinal).await?;
            }
            Admission::Vacant | Admission::Table => {}
        }
        Ok(match observation {
            StorageObservation::Vacant => None,
            StorageObservation::Local {
                uuid,
                engine,
                columns,
                order,
                ..
            } => Some(StorageTargetEvidence {
                uuid,
                engine,
                columns,
                order,
            }),
        })
    }
}

impl<'target> VerifiedMigration<'target> {
    /// Stage the next file without releasing the marker or changing the bound history table.
    #[cfg(test)]
    pub(in crate::clickhouse) async fn prepare_next_storage_migration<'sql>(
        mut self,
        source: &'sql str,
        entry: MigrationHistoryEntry<'_>,
        cancel: &CancelToken,
    ) -> Result<PendingStorageWrites<'target, 'sql>, StorageWriteError> {
        let statements = self
            .durable
            .marker
            .plan_local_storage_migration(source, &self.durable.table, &entry, cancel)
            .await?;
        self.begin_planned_next_migration(statements, entry, cancel)
            .await
    }

    async fn begin_planned_next_migration<'sql>(
        self,
        statements: Vec<StorageWrite<'sql>>,
        entry: MigrationHistoryEntry<'_>,
        cancel: &CancelToken,
    ) -> Result<PendingStorageWrites<'target, 'sql>, StorageWriteError> {
        let pending = self
            .durable
            .record_pending_after(entry, Some(&self.snapshot), cancel)
            .await
            .map_err(StorageWriteError::Pending)?;
        Ok(PendingStorageWrites {
            pending,
            statements,
        })
    }
}

impl<'target> PendingStorageWrites<'target, '_> {
    /// Send each verified statement once and confirm any statement-specific postconditions.
    pub(in crate::clickhouse) async fn execute(
        mut self,
        cancel: &CancelToken,
    ) -> Result<ExecutedMigration<'target>, StorageWriteError> {
        let durable = &mut self.pending.durable;
        let marker = &mut durable.marker;
        let history = durable.table.as_str();
        let mut created = HashMap::new();
        for statement in self.statements {
            marker.require_storage_write_marker(cancel).await?;
            let ordinal = statement.ordinal;
            let privilege = statement.effect.privilege();
            marker
                .check_user_functions(statement.invocable(), false, ordinal)
                .await?;
            if let StorageEffect::Object(change, expected) = &statement.effect
                && &marker
                    .inspect_object(change, history, ordinal, false)
                    .await?
                    != expected
            {
                return Err(StorageWriteError::TargetChanged {
                    ordinal,
                    name: change.name.clone(),
                });
            }
            for target in &statement.targets {
                let observed = marker
                    .observe_write_target(&target.name, history, ordinal, privilege, cancel)
                    .await?;
                if !target
                    .expected
                    .matches(observed.as_ref(), &created, privilege)
                {
                    return Err(StorageWriteError::TargetChanged {
                        ordinal,
                        name: target.name.clone().into_owned(),
                    });
                }
                if matches!(
                    statement.effect,
                    StorageEffect::Alter {
                        requires_merge_tree: true,
                        ..
                    }
                ) {
                    marker.require_merge_tree(&target.name).await?;
                }
            }
            if statement.effect.reads_sources() {
                marker
                    .check_read_sources(&statement.sql, history, ordinal, &BTreeSet::new())
                    .await?;
            }
            let post = marker
                .bound
                .prepare_local_storage_work(privilege, ordinal)
                .map_err(|source| StorageWriteError::Catalog { ordinal, source })?;
            let work_id = post.query_id().to_owned();
            match send_marker_write(post, &statement.sql, cancel).await {
                Ok(()) => {}
                Err(source @ MarkerWriteError::Response(ResponseError::QueryException { .. })) => {
                    return Err(StorageWriteError::Write { ordinal, source });
                }
                Err(source) => {
                    marker
                        .bound
                        .cancel_and_observe_empty_work(&work_id, ordinal)
                        .await
                        .map_err(|source| StorageWriteError::Settlement { ordinal, source })?;
                    if matches!(
                        statement.effect,
                        StorageEffect::Alter { .. } | StorageEffect::Comment(_)
                    ) && matches!(
                        source,
                        MarkerWriteError::Transport(TransportError::Timeout)
                            | MarkerWriteError::Cancelled
                    ) {
                        let outcome = marker
                            .alter_outcome(&work_id, ordinal)
                            .await
                            .map_err(|source| StorageWriteError::Settlement { ordinal, source })?;
                        match outcome {
                            super::alter_outcome::AlterOutcome::Complete
                                if !cancel.is_cancelled() => {}
                            super::alter_outcome::AlterOutcome::Complete => {
                                return Err(StorageWriteError::Cancelled);
                            }
                            super::alter_outcome::AlterOutcome::Uncertain(details) => {
                                return Err(StorageWriteError::AlterOutcome {
                                    ordinal,
                                    work_id,
                                    details,
                                });
                            }
                        }
                    } else {
                        return Err(StorageWriteError::Write { ordinal, source });
                    }
                }
            }
            marker
                .verify_storage_effect(statement, history, &mut created, cancel)
                .await?;
        }
        Ok(ExecutedMigration {
            pending: self.pending,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub(in crate::clickhouse) enum StorageWriteError {
    #[error(transparent)]
    Object(#[from] crate::SchemalaneError),
    #[error(
        "ClickHouse ALTER statement {ordinal} ({work_id}): {details}. Marker retained for reconciliation"
    )]
    AlterOutcome {
        ordinal: u32,
        work_id: String,
        details: String,
    },
    #[error(transparent)]
    Move(#[from] MoveCatalogError),
    #[error("the supplied ClickHouse migration checksum differs from the staged file")]
    Checksum,
    #[error(transparent)]
    Shape(#[from] ShapeError),
    #[error("statement {0} is outside the staged local storage write path")]
    Unsupported(usize),
    #[error("ClickHouse INSERT statement {ordinal} does not contain scalar literal VALUES")]
    LiteralValues {
        ordinal: u32,
        #[source]
        source: InsertPrefixError,
    },
    #[error(
        "ClickHouse INSERT statement {ordinal} has values incompatible with its verified columns"
    )]
    LiteralTypes {
        ordinal: u32,
        #[source]
        source: LiteralTypeError,
    },
    #[error("ClickHouse local storage migration was cancelled")]
    Cancelled,
    #[error("could not verify the marker before a ClickHouse migration write")]
    Marker(#[source] CatalogMarkerError),
    #[error("the marker changed before a ClickHouse migration write")]
    MarkerLost,
    #[error("could not verify access or catalog state for ClickHouse statement {ordinal}")]
    Catalog {
        ordinal: u32,
        #[source]
        source: TransportError,
    },
    #[error("ClickHouse statement {ordinal} found an unexpected target {name:?}")]
    TargetChanged { ordinal: u32, name: String },
    #[error(
        "ClickHouse ALTER statement {ordinal} changes table {name:?} in a way the server refuses"
    )]
    AlterRefused { ordinal: u32, name: String },
    #[error("could not prepare durable ClickHouse history before a migration write")]
    Durability(#[source] HistoryDurabilityError),
    #[error("could not record pending ClickHouse history before a migration write")]
    Pending(#[source] RecordPendingError),
    #[error("ClickHouse statement {ordinal} still has active work or pending mutations")]
    UnsettledAlter { ordinal: u32 },
    #[error("could not confirm ClickHouse statement {ordinal}")]
    Write {
        ordinal: u32,
        #[source]
        source: MarkerWriteError,
    },
    #[error("could not settle ClickHouse statement {ordinal}")]
    Settlement {
        ordinal: u32,
        #[source]
        source: TransportError,
    },
}

#[cfg(test)]
mod projection_tests {
    use std::collections::HashMap;

    use super::{
        ProjectedName, Projection, StorageTargetEvidence, apply_projection_to_evidence,
        created_expectation,
    };
    use crate::clickhouse::{
        bootstrap::ProtocolUuid, history_definition::LiveHistoryColumn,
        literal_insert_layout::PlainStorageOrder, object_policy::ObjectKind,
        transport::StoragePrivilege,
    };

    #[test]
    fn created_schema_expectation_uses_the_projected_sorting_key() {
        let uuid = ProtocolUuid::parse("851b95f7-4867-40fc-8108-f8960f468233").unwrap();
        let original = StorageTargetEvidence {
            uuid: uuid.clone(),
            engine: "MergeTree".into(),
            columns: vec![LiveHistoryColumn::new("x".into(), "UInt8".into())],
            order: Some(PlainStorageOrder::Column("x".into())),
        };
        let observed = StorageTargetEvidence {
            uuid,
            engine: "MergeTree".into(),
            columns: vec![LiveHistoryColumn::new("y".into(), "UInt8".into())],
            order: Some(PlainStorageOrder::Column("y".into())),
        };
        let mut created = HashMap::new();
        created.insert(1, original);
        let mut projected = Projection::default();
        projected.insert(
            "t".into(),
            ProjectedName::Created {
                index: 0,
                file: 0,
                kind: ObjectKind::Table("MergeTree"),
                ordinal: 1,
            },
        );
        projected.columns.insert(
            "t".into(),
            vec![LiveHistoryColumn::new("y".into(), "UInt8".into())],
        );
        projected
            .orders
            .insert("t".into(), PlainStorageOrder::Column("y".into()));
        let expected = created_expectation(&projected, "t", 1);
        assert!(expected.matches(Some(&observed), &created, StoragePrivilege::Insert));
    }

    #[test]
    fn live_evidence_uses_the_projected_sorting_key() {
        let mut projected = Projection::default();
        projected
            .orders
            .insert("t".into(), PlainStorageOrder::Column("y".into()));
        let observed = StorageTargetEvidence {
            uuid: ProtocolUuid::parse("851b95f7-4867-40fc-8108-f8960f468233").unwrap(),
            engine: "MergeTree".into(),
            columns: vec![LiveHistoryColumn::new("y".into(), "UInt8".into())],
            order: Some(PlainStorageOrder::Column("x".into())),
        };
        let observed = apply_projection_to_evidence(&projected, "t", observed);
        let Some(PlainStorageOrder::Column(key)) = observed.order else {
            panic!("unexpected sorting key");
        };
        assert_eq!(key, "y");
    }
}

#[cfg(test)]
mod static_execution_tests {
    use super::{StorageWriteError, ensure_static_storage_execution as ensure_static_files};

    fn ensure_static_storage_execution(
        source: &str,
        database: &str,
        history: &str,
    ) -> Result<(), StorageWriteError> {
        ensure_static_files([source], database, history).map(drop)
    }

    #[test]
    fn multi_object_files_are_rejected_before_a_fresh_reset() {
        let rejected = ensure_static_storage_execution(
            "CREATE VIEW v AS SELECT 1; CREATE VIEW w AS SELECT 2",
            "events",
            "history",
        );
        assert!(rejected.is_err(), "{rejected:?}");
        assert!(
            ensure_static_storage_execution("CREATE VIEW v AS SELECT 1", "events", "history")
                .is_ok()
        );
    }

    #[test]
    fn insert_payloads_are_compiled_before_a_fresh_reset() {
        for sql in [
            "INSERT INTO changes VALUES (now())",
            "INSERT INTO changes VALUES (1 + 2)",
            "INSERT INTO changes SELECT value FROM source SETTINGS max_threads = 2",
        ] {
            let rejected = ensure_static_storage_execution(sql, "events", "history");
            assert!(rejected.is_err(), "{sql}: {rejected:?}");
        }
        assert!(
            ensure_static_storage_execution(
                "CREATE TABLE changes (x Int8) ENGINE = MergeTree ORDER BY tuple(); \
                 INSERT INTO changes VALUES (-1), (2)",
                "events",
                "history"
            )
            .is_ok()
        );
        assert!(
            ensure_static_storage_execution(
                "CREATE TABLE source (value Int8) ENGINE = MergeTree ORDER BY tuple(); \
                 CREATE TABLE changes (value Int8) ENGINE = MergeTree ORDER BY tuple(); \
                 INSERT INTO changes SELECT value FROM source",
                "events",
                "history"
            )
            .is_ok()
        );
    }

    #[test]
    fn a_materialized_view_destination_admits_no_secondary_structure() {
        let prefix = [
            "CREATE TABLE src (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id",
            "CREATE TABLE dest (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id",
        ];
        let view = "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id, d FROM src";
        let index = "ALTER TABLE dest ADD INDEX i id TYPE minmax GRANULARITY 1";
        let drop_index = "ALTER TABLE dest DROP INDEX i";
        let projection = "ALTER TABLE dest ADD PROJECTION p (SELECT id ORDER BY id)";
        let drop_projection = "ALTER TABLE dest DROP PROJECTION p";
        let ttl = "ALTER TABLE dest MODIFY TTL d + INTERVAL 1 DAY";
        let remove_ttl = "ALTER TABLE dest REMOVE TTL";
        let write = "INSERT INTO src (id) VALUES (1)";
        for (steps, accepted) in [
            (vec![index, view], false),
            (vec![projection, view], false),
            (vec![ttl, view], false),
            (vec![index, drop_index, view], true),
            (vec![projection, drop_projection, view], true),
            (vec![ttl, remove_ttl, view], true),
            (
                vec![
                    index,
                    "ALTER TABLE dest ADD INDEX j id TYPE minmax GRANULARITY 1",
                    drop_index,
                    view,
                ],
                false,
            ),
            // The structure arrives after the view, which writes nothing yet.
            (vec![view, index], true),
            // A write into the source now reaches the destination.
            (vec![view, index, write], false),
            (vec![view, index, drop_index, write], true),
            (vec![view, ttl, write], false),
            (vec![view, ttl, remove_ttl, write], true),
        ] {
            let files: Vec<&str> = prefix
                .iter()
                .copied()
                .chain(steps.iter().copied())
                .collect();
            let result = ensure_static_files(files, "e", "h");
            assert_eq!(result.is_ok(), accepted, "{steps:?}: {result:?}");
        }
    }

    #[test]
    fn secondary_structures_are_added_and_dropped_as_the_server_requires() {
        let table = "CREATE TABLE t (id UInt64, d DateTime) ENGINE = MergeTree ORDER BY id";
        let add = "ALTER TABLE t ADD INDEX i id TYPE minmax GRANULARITY 1";
        let add_guarded = "ALTER TABLE t ADD INDEX IF NOT EXISTS i id TYPE minmax GRANULARITY 1";
        let drop = "ALTER TABLE t DROP INDEX i";
        let projection = "ALTER TABLE t ADD PROJECTION p (SELECT id ORDER BY id)";
        let projection_guarded =
            "ALTER TABLE t ADD PROJECTION IF NOT EXISTS p (SELECT id ORDER BY id)";
        let drop_projection = "ALTER TABLE t DROP PROJECTION p";
        let ttl = "ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY";
        let longer_ttl = "ALTER TABLE t MODIFY TTL d + INTERVAL 2 DAY";
        let remove_ttl = "ALTER TABLE t REMOVE TTL";
        for (steps, accepted) in [
            (vec![add], true),
            (vec![add, add], false),
            (vec![add, add_guarded], true),
            (vec![add_guarded], true),
            (vec![add, drop], true),
            (vec![drop], false),
            (vec!["ALTER TABLE t DROP INDEX IF EXISTS i"], true),
            (vec![add, drop, drop], false),
            (vec![add, "ALTER TABLE t DROP INDEX `i`"], true),
            (vec![add, "ALTER TABLE t DROP INDEX I"], false),
            // Indexes and projections are separate namespaces.
            (vec![add, "ALTER TABLE t DROP PROJECTION i"], false),
            (
                vec![
                    projection,
                    "ALTER TABLE t ADD INDEX p id TYPE minmax GRANULARITY 1",
                ],
                true,
            ),
            (vec![projection, projection], false),
            (vec![projection, projection_guarded], true),
            (vec![drop_projection], false),
            (vec!["ALTER TABLE t DROP PROJECTION IF EXISTS p"], true),
            (vec![projection, drop_projection], true),
            (vec![remove_ttl], false),
            (vec![ttl, remove_ttl], true),
            (vec![ttl, longer_ttl], true),
            (vec![ttl, remove_ttl, remove_ttl], false),
        ] {
            let files: Vec<&str> = std::iter::once(table)
                .chain(steps.iter().copied())
                .collect();
            let result = ensure_static_files(files, "e", "h");
            assert_eq!(result.is_ok(), accepted, "{steps:?}: {result:?}");
        }
    }

    #[test]
    fn alter_settings_follow_the_rules_of_the_create_settings() {
        let table = "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id";
        for (alter, accepted) in [
            ("MODIFY SETTING fsync_after_insert = 1", true),
            ("MODIFY SETTING fsync_after_insert = 5", false),
            ("MODIFY SETTING fsync_part_directory = 2", false),
            (
                "MODIFY SETTING non_replicated_deduplication_window = 100",
                true,
            ),
            ("MODIFY SETTING min_rows_to_fsync_after_merge = 100", true),
            ("MODIFY SETTING index_granularity = 4096", false),
            (
                "MODIFY SETTING number_of_free_entries_in_pool_to_execute_mutation = 0",
                true,
            ),
            // The server's limit for this one comes from its configuration, so the planner
            // judges it where it can read the configuration.
            (
                "MODIFY SETTING number_of_free_entries_in_pool_to_execute_mutation = 5",
                true,
            ),
            ("MODIFY SETTING FSYNC_AFTER_INSERT = 1", false),
            ("MODIFY SETTING Index_Granularity = 1", false),
            ("RESET SETTING FSYNC_AFTER_INSERT", false),
            ("MODIFY SETTING max_parts_in_total = 5", false),
            ("RESET SETTING fsync_after_insert", true),
            ("RESET SETTING index_granularity", false),
            ("RESET SETTING max_parts_in_total", false),
        ] {
            let alter = format!("ALTER TABLE t {alter}");
            let result = ensure_static_files([table, alter.as_str()], "e", "h");
            assert_eq!(result.is_ok(), accepted, "{alter}: {result:?}");
        }
    }

    #[test]
    fn key_columns_change_type_only_as_the_server_allows() {
        let create = |columns: &str, keys: &str| {
            format!("CREATE TABLE t ({columns}) ENGINE = MergeTree {keys}")
        };
        for (columns, keys, alter, accepted) in [
            (
                "a UInt8, b UInt8",
                "ORDER BY a",
                "MODIFY COLUMN a UInt16",
                false,
            ),
            (
                "a UInt8, b UInt8",
                "ORDER BY a",
                "MODIFY COLUMN a UInt8",
                true,
            ),
            (
                "a UInt8, b UInt8",
                "ORDER BY a",
                "MODIFY COLUMN a UInt8 COMMENT 'x'",
                true,
            ),
            (
                "a UInt8, b UInt8",
                "ORDER BY a",
                "MODIFY COLUMN b UInt16",
                true,
            ),
            (
                "a UInt8, b UInt8",
                "ORDER BY a PARTITION BY b",
                "MODIFY COLUMN b UInt16",
                false,
            ),
            (
                "a UInt8, b UInt8",
                "ORDER BY (a, b)",
                "MODIFY COLUMN b UInt16",
                false,
            ),
            (
                "a UInt32",
                "ORDER BY a SAMPLE BY a",
                "MODIFY COLUMN a UInt64",
                false,
            ),
            (
                "a Enum8('x' = 1)",
                "ORDER BY a",
                "MODIFY COLUMN a Int8",
                true,
            ),
            (
                "a Enum8('x' = 1)",
                "ORDER BY a",
                "MODIFY COLUMN a UInt8",
                false,
            ),
            ("a Int8", "ORDER BY a", "MODIFY COLUMN a Int16", false),
            (
                "a LowCardinality(String)",
                "ORDER BY a",
                "MODIFY COLUMN a String",
                true,
            ),
            (
                "a DateTime('UTC')",
                "ORDER BY a",
                "MODIFY COLUMN a DateTime",
                true,
            ),
            ("a Bool", "ORDER BY a", "MODIFY COLUMN a UInt8", true),
            ("a UInt8", "ORDER BY a", "MODIFY COLUMN a Bool", true),
            (
                "a Int32",
                "ORDER BY a",
                "MODIFY COLUMN a Nullable(Int32)",
                false,
            ),
            ("a Int32", "ORDER BY tuple()", "MODIFY COLUMN a Int64", true),
        ] {
            let create = create(columns, keys);
            let alter = format!("ALTER TABLE t {alter}");
            let result = ensure_static_files([create.as_str(), alter.as_str()], "e", "h");
            assert_eq!(result.is_ok(), accepted, "{create}; {alter}: {result:?}");
        }
    }

    #[test]
    fn columns_that_a_structure_reads_cannot_be_dropped_or_renamed() {
        let table = "CREATE TABLE t (a UInt8, b UInt8, d DateTime, v UInt8 TTL d + INTERVAL 1 DAY) \
                     ENGINE = MergeTree ORDER BY a";
        let index = "ALTER TABLE t ADD INDEX i b TYPE minmax GRANULARITY 1";
        let projection = "ALTER TABLE t ADD PROJECTION p (SELECT b ORDER BY b)";
        let ttl = "ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY";
        for (steps, accepted) in [
            (vec!["ALTER TABLE t DROP COLUMN b"], true),
            (vec![index, "ALTER TABLE t DROP COLUMN b"], false),
            (
                vec![
                    index,
                    "ALTER TABLE t DROP INDEX i",
                    "ALTER TABLE t DROP COLUMN b",
                ],
                true,
            ),
            (vec![index, "ALTER TABLE t RENAME COLUMN b TO c"], true),
            (
                vec![
                    index,
                    "ALTER TABLE t RENAME COLUMN b TO c",
                    "ALTER TABLE t DROP COLUMN c",
                ],
                false,
            ),
            (
                vec![
                    index,
                    "ALTER TABLE t RENAME COLUMN b TO c",
                    "ALTER TABLE t DROP COLUMN b",
                ],
                false,
            ),
            (vec![projection, "ALTER TABLE t DROP COLUMN b"], false),
            (
                vec![projection, "ALTER TABLE t RENAME COLUMN b TO c"],
                false,
            ),
            (
                vec![
                    projection,
                    "ALTER TABLE t DROP PROJECTION p",
                    "ALTER TABLE t DROP COLUMN b",
                ],
                true,
            ),
            (vec!["ALTER TABLE t DROP COLUMN d"], false),
            (
                vec!["ALTER TABLE t DROP COLUMN v", "ALTER TABLE t DROP COLUMN d"],
                true,
            ),
            (vec!["ALTER TABLE t RENAME COLUMN d TO e"], true),
            (
                vec![
                    "ALTER TABLE t RENAME COLUMN d TO e",
                    "ALTER TABLE t DROP COLUMN e",
                ],
                false,
            ),
            (
                vec![
                    ttl,
                    "ALTER TABLE t REMOVE TTL",
                    "ALTER TABLE t DROP COLUMN b",
                ],
                true,
            ),
            (
                vec![
                    "ALTER TABLE t ADD COLUMN w UInt8 TTL b + INTERVAL 1 DAY",
                    "ALTER TABLE t DROP COLUMN b",
                ],
                false,
            ),
            (
                vec![
                    "ALTER TABLE t ADD COLUMN w UInt8 TTL b + INTERVAL 1 DAY",
                    "ALTER TABLE t MODIFY COLUMN w UInt8",
                    "ALTER TABLE t DROP COLUMN b",
                ],
                false,
            ),
            (
                vec![
                    "ALTER TABLE t ADD COLUMN w UInt8 TTL b + INTERVAL 1 DAY",
                    "ALTER TABLE t MODIFY COLUMN w UInt8 TTL d + INTERVAL 1 DAY",
                    "ALTER TABLE t DROP COLUMN b",
                ],
                true,
            ),
        ] {
            let files: Vec<&str> = std::iter::once(table)
                .chain(steps.iter().copied())
                .collect();
            let result = ensure_static_files(files, "e", "h");
            assert_eq!(result.is_ok(), accepted, "{steps:?}: {result:?}");
        }
        let with_ttl = "CREATE TABLE t (a UInt8, d DateTime) ENGINE = MergeTree ORDER BY a";
        let result = ensure_static_files([with_ttl, ttl, "ALTER TABLE t DROP COLUMN d"], "e", "h");
        assert!(result.is_err(), "{result:?}");
    }

    #[test]
    fn key_columns_cannot_be_renamed_dropped_or_given_a_ttl() {
        let ttl = "TTL d + INTERVAL 1 DAY";
        for (keys, alter, accepted) in [
            ("ORDER BY a", "RENAME COLUMN a TO b".to_owned(), false),
            ("ORDER BY a", "RENAME COLUMN d TO e".to_owned(), true),
            ("ORDER BY a", "DROP COLUMN a".to_owned(), false),
            ("ORDER BY a", "DROP COLUMN d".to_owned(), true),
            ("ORDER BY a", format!("MODIFY COLUMN a UInt8 {ttl}"), false),
            (
                "ORDER BY a",
                format!("MODIFY COLUMN d DateTime {ttl}"),
                true,
            ),
            (
                "ORDER BY a",
                "MODIFY COLUMN a UInt8 COMMENT 'x'".to_owned(),
                true,
            ),
            (
                "ORDER BY tuple()",
                format!("MODIFY COLUMN a UInt8 {ttl}"),
                true,
            ),
            (
                "ORDER BY a PARTITION BY d",
                format!("MODIFY COLUMN d DateTime {ttl}"),
                false,
            ),
            (
                "ORDER BY a PARTITION BY d",
                "RENAME COLUMN d TO e".to_owned(),
                false,
            ),
            (
                "ORDER BY a PARTITION BY d",
                "DROP COLUMN d".to_owned(),
                false,
            ),
        ] {
            // The plain form, and the generic form a codec makes the table.
            for columns in ["a UInt8, d DateTime", "a UInt8 CODEC(ZSTD(3)), d DateTime"] {
                let create = format!("CREATE TABLE t ({columns}) ENGINE = MergeTree {keys}");
                let alter = format!("ALTER TABLE t {alter}");
                let result = ensure_static_files([create.as_str(), alter.as_str()], "e", "h");
                assert_eq!(result.is_ok(), accepted, "{create}; {alter}: {result:?}");
            }
        }
    }

    #[test]
    fn a_write_revalidates_the_reads_of_the_views_it_triggers() {
        let steps = [
            "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id",
            "CREATE TABLE dim (id UInt64) ENGINE = MergeTree ORDER BY id",
            "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id",
            "CREATE MATERIALIZED VIEW mv TO dest AS SELECT src.id AS id FROM src \
             JOIN dim ON src.id = dim.id",
        ];
        let write = "INSERT INTO src VALUES (1)";
        for (more, accepted) in [
            (vec![write], true),
            (vec!["DROP TABLE dim"], true),
            (vec!["DROP TABLE dim", write], false),
            // The view is dropped first, so nothing runs on the write.
            (vec!["DROP TABLE dim", "DROP VIEW mv", write], true),
            // A table of the name comes back.
            (
                vec![
                    "DROP TABLE dim",
                    "CREATE TABLE dim (id UInt64) ENGINE = MergeTree ORDER BY id",
                    write,
                ],
                true,
            ),
            // The same reads through the destination of another view.
            (
                vec![
                    "CREATE TABLE out (id UInt64) ENGINE = MergeTree ORDER BY id",
                    "CREATE MATERIALIZED VIEW mv2 TO out AS SELECT dest.id AS id FROM dest \
                     JOIN dim ON dest.id = dim.id",
                    "DROP TABLE dim",
                    write,
                ],
                false,
            ),
        ] {
            let files: Vec<&str> = steps.iter().copied().chain(more.iter().copied()).collect();
            let result = ensure_static_files(files, "e", "h");
            assert_eq!(result.is_ok(), accepted, "{more:?}: {result:?}");
        }
    }

    #[test]
    fn a_renamed_table_keeps_its_secondary_structure() {
        let result = ensure_static_files(
            [
                "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id",
                "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id",
                "ALTER TABLE dest ADD INDEX i id TYPE minmax GRANULARITY 1",
                "RENAME TABLE dest TO moved",
                "CREATE MATERIALIZED VIEW mv TO moved AS SELECT id FROM src",
            ],
            "e",
            "h",
        );
        assert!(result.is_err(), "{result:?}");
        let result = ensure_static_files(
            [
                "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id",
                "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id",
                "ALTER TABLE dest ADD INDEX i id TYPE minmax GRANULARITY 1",
                "DROP TABLE dest",
                "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id",
                "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM src",
            ],
            "e",
            "h",
        );
        assert!(result.is_ok(), "{result:?}");
    }

    #[test]
    fn read_grants_follow_the_projected_objects() {
        use crate::clickhouse::write_policy::ReadGrant;
        let src = "CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id";
        let dictionary = "CREATE DICTIONARY d (id UInt64, v UInt64) PRIMARY KEY id \
             SOURCE(CLICKHOUSE(DB 'e' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())";
        let dest = "CREATE TABLE dest (v UInt64) ENGINE = MergeTree ORDER BY v";
        let read = "INSERT INTO dest SELECT dictGetUInt64('e.d', 'v', toUInt64(1))";
        // The dictionary is gone when the table of its name arrives: the grants name the
        // projected objects, whatever the catalog held before.
        let grants = ensure_static_files(
            [
                src,
                dictionary,
                dest,
                read,
                "DROP DICTIONARY d",
                "CREATE TABLE d (id UInt64) ENGINE = MergeTree ORDER BY id",
                "INSERT INTO dest SELECT id FROM d",
            ],
            "e",
            "h",
        )
        .expect("dictionary replaced by a table");
        assert_eq!(
            grants.into_iter().collect::<Vec<_>>(),
            [
                ReadGrant::Select("d".into()),
                ReadGrant::Select("src".into()),
                ReadGrant::DictGet("d".into()),
            ]
        );
        let grants = ensure_static_files(
            [
                src,
                "CREATE VIEW v AS SELECT id FROM src",
                "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id",
                "INSERT INTO t SELECT id FROM v",
            ],
            "e",
            "h",
        )
        .expect("view over a table");
        assert_eq!(
            grants.into_iter().collect::<Vec<_>>(),
            [
                ReadGrant::Select("src".into()),
                ReadGrant::Select("v".into())
            ]
        );
    }

    #[test]
    fn projected_column_changes_update_literal_expectations() {
        for (alter, insert) in [
            ("ADD COLUMN y UInt16", "INSERT INTO t (x) VALUES (1)"),
            ("ADD COLUMN y UInt16", "INSERT INTO t VALUES (1, 2)"),
            (
                "RENAME COLUMN x TO renamed",
                "INSERT INTO t (renamed) VALUES (1)",
            ),
            ("MODIFY COLUMN x UInt16", "INSERT INTO t VALUES (256)"),
        ] {
            let script = format!(
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY tuple(); \
                 ALTER TABLE t {alter}; {insert}"
            );
            let result = ensure_static_storage_execution(&script, "events", "history");
            assert!(result.is_ok(), "{alter}; {insert}: {result:?}");
        }
        let dropped = "CREATE TABLE t (x UInt8, y UInt16) ENGINE = MergeTree ORDER BY tuple(); \
                       ALTER TABLE t DROP COLUMN y; INSERT INTO t VALUES (1)";
        assert!(ensure_static_storage_execution(dropped, "events", "history").is_ok());
        let missing = "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY tuple(); \
                       ALTER TABLE t ADD COLUMN y UInt16; INSERT INTO t VALUES (1)";
        assert!(ensure_static_storage_execution(missing, "events", "history").is_err());
    }

    #[test]
    fn projected_column_changes_cannot_complete_history_layout() {
        for change in [
            "ADD COLUMN success Bool",
            "RENAME COLUMN execution_result TO success",
        ] {
            let script = format!(
                "CREATE TABLE almost_history (installed_rank Int32, version Nullable(String), \
                 description String, type String, script String, checksum Nullable(Int32), \
                 installed_by String, installed_on DateTime, execution_time Int32, \
                 execution_result Bool) ENGINE = MergeTree ORDER BY installed_rank; \
                 ALTER TABLE almost_history {change}"
            );
            let rejected = ensure_static_storage_execution(&script, "events", "history");
            assert!(rejected.is_err(), "{change}: {rejected:?}");
        }
    }

    #[test]
    fn guarded_create_after_a_column_change_is_rejected_before_a_fresh_reset() {
        for change in ["ADD COLUMN y UInt16", "RENAME COLUMN x TO y"] {
            let script = format!(
                "ALTER TABLE t {change}; CREATE TABLE IF NOT EXISTS t (x UInt8) \
                 ENGINE = MergeTree ORDER BY x"
            );
            let rejected = ensure_static_storage_execution(&script, "events", "history");
            assert!(rejected.is_err(), "{change}: {rejected:?}");
        }
    }

    #[test]
    fn drop_clears_column_change_state_for_a_new_incarnation() {
        for create in [
            "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
            "CREATE TABLE IF NOT EXISTS t (x UInt8) ENGINE = MergeTree ORDER BY x",
        ] {
            let script = format!(
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x; \
                 ALTER TABLE t ADD COLUMN y UInt16; DROP TABLE t; {create}; \
                 INSERT INTO t VALUES (1)"
            );
            let accepted = ensure_static_storage_execution(&script, "events", "history");
            assert!(accepted.is_ok(), "{create}: {accepted:?}");
        }
    }

    #[test]
    fn rename_moves_column_change_state_to_the_destination_incarnation() {
        let script = "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x; \
                      ALTER TABLE t ADD COLUMN y UInt16; RENAME TABLE t TO u; \
                      CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x; \
                      INSERT INTO t VALUES (1); INSERT INTO u VALUES (1, 2)";
        let accepted = ensure_static_storage_execution(script, "events", "history");
        assert!(accepted.is_ok(), "{accepted:?}");
    }

    #[test]
    fn repeated_projected_creates_are_rejected_before_a_fresh_reset() {
        for create in [
            "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
            "CREATE TABLE IF NOT EXISTS t (x UInt8) ENGINE = MergeTree ORDER BY x",
        ] {
            for second in [
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "CREATE TABLE IF NOT EXISTS t (x UInt8) ENGINE = MergeTree ORDER BY x",
            ] {
                let script = format!("{create}; {second}");
                let rejected = ensure_static_storage_execution(&script, "events", "history");
                assert!(rejected.is_err(), "{script}: {rejected:?}");
            }
        }
        assert!(
            ensure_static_storage_execution(
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x; \
                 DROP TABLE t; CREATE TABLE IF NOT EXISTS t (x UInt8) \
                 ENGINE = MergeTree ORDER BY x",
                "events",
                "history"
            )
            .is_ok()
        );
    }

    #[test]
    fn projected_vacant_writes_are_rejected_for_every_statement_variant() {
        for write in [
            "INSERT INTO t VALUES (1)",
            "INSERT INTO t SELECT 1",
            "ALTER TABLE t ADD COLUMN y UInt16",
            "ALTER TABLE t MODIFY COMMENT 'changed'",
            "TRUNCATE TABLE t",
            "DROP TABLE t",
        ] {
            let script = format!(
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x; DROP TABLE t; {write}"
            );
            let rejected = ensure_static_storage_execution(&script, "events", "history");
            assert!(rejected.is_err(), "{write}: {rejected:?}");
        }
        assert!(
            ensure_static_storage_execution(
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x; \
                 DROP TABLE t; DROP TABLE IF EXISTS t",
                "events",
                "history"
            )
            .is_ok()
        );
    }

    #[test]
    fn projected_vacant_writes_are_rejected_across_files() {
        for write in [
            "INSERT INTO t VALUES (1)",
            "INSERT INTO t SELECT 1",
            "ALTER TABLE t ADD COLUMN y UInt16",
            "ALTER TABLE t MODIFY COMMENT 'changed'",
            "TRUNCATE TABLE t",
            "DROP TABLE t",
            "RENAME TABLE t TO moved",
        ] {
            let rejected = ensure_static_files(
                [
                    "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                    "DROP TABLE t",
                    write,
                ],
                "events",
                "history",
            );
            assert!(rejected.is_err(), "{write}: {rejected:?}");
        }
        let accepted = ensure_static_files(
            [
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "DROP TABLE t",
                "DROP TABLE IF EXISTS t",
            ],
            "events",
            "history",
        );
        assert!(accepted.is_ok(), "{accepted:?}");
    }

    #[test]
    fn projected_declarations_and_incarnations_cross_file_boundaries() {
        for files in [
            vec![
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "ALTER TABLE t ADD COLUMN y UInt16",
                "INSERT INTO t VALUES (1)",
            ],
            vec![
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "ALTER TABLE t ADD COLUMN y UInt16",
                "RENAME TABLE t TO moved",
                "INSERT INTO moved VALUES (1)",
            ],
            vec![
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "ALTER TABLE t ADD COLUMN y UInt16",
                "CREATE TABLE IF NOT EXISTS t (x UInt8) ENGINE = MergeTree ORDER BY x",
            ],
            vec![
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "RENAME TABLE t TO moved; INSERT INTO moved VALUES (1)",
            ],
        ] {
            let rejected = ensure_static_files(files, "events", "history");
            assert!(rejected.is_err(), "{rejected:?}");
        }
        for files in [
            vec![
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "CREATE TABLE IF NOT EXISTS t (x UInt8) ENGINE = MergeTree ORDER BY x",
            ],
            vec![
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "ALTER TABLE t ADD COLUMN y UInt16",
                "CREATE TABLE IF NOT EXISTS t (x UInt8, y UInt16) ENGINE = MergeTree ORDER BY x",
            ],
        ] {
            let accepted = ensure_static_files(files, "events", "history");
            assert!(accepted.is_ok(), "{accepted:?}");
        }
        let accepted = ensure_static_files(
            [
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "ALTER TABLE t ADD COLUMN y UInt16",
                "DROP TABLE t",
                "CREATE TABLE IF NOT EXISTS t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "INSERT INTO t VALUES (1)",
            ],
            "events",
            "history",
        );
        assert!(accepted.is_ok(), "{accepted:?}");
        let accepted = ensure_static_files(
            [
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x",
                "ALTER TABLE t ADD COLUMN y UInt16",
                "RENAME TABLE t TO moved",
                "INSERT INTO moved VALUES (1, 2)",
            ],
            "events",
            "history",
        );
        assert!(accepted.is_ok(), "{accepted:?}");
    }

    #[test]
    fn projected_objects_retain_name_ownership_across_files() {
        let source = "CREATE TABLE source (id UInt64) ENGINE = MergeTree ORDER BY id";
        let destination = "CREATE TABLE destination (id UInt64) ENGINE = MergeTree ORDER BY id";
        let table = "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x";
        let guarded_table = "CREATE TABLE IF NOT EXISTS t (x UInt8) ENGINE = MergeTree ORDER BY x";
        let view = "CREATE VIEW t AS SELECT 1";
        let guarded_view = "CREATE VIEW IF NOT EXISTS t AS SELECT 1";
        let dictionary = "CREATE DICTIONARY t (id UInt64) PRIMARY KEY id \
                          SOURCE(CLICKHOUSE(DB 'events' TABLE 'source')) \
                          LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())";
        let guarded_dictionary = "CREATE DICTIONARY IF NOT EXISTS t (id UInt64) PRIMARY KEY id \
                          SOURCE(CLICKHOUSE(DB 'events' TABLE 'source')) \
                          LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())";
        let materialized = "CREATE MATERIALIZED VIEW t TO destination AS SELECT 1";
        let guarded_materialized =
            "CREATE MATERIALIZED VIEW IF NOT EXISTS t TO destination AS SELECT 1";
        for files in [
            vec![view, table],
            vec![view, guarded_table],
            vec![table, view],
            vec![table, guarded_view],
            vec!["CREATE VIEW t AS SELECT 1; CREATE VIEW IF NOT EXISTS t AS SELECT 1"],
            vec![
                destination,
                "CREATE TABLE other (id UInt64) ENGINE = MergeTree ORDER BY id",
                materialized,
                "CREATE MATERIALIZED VIEW IF NOT EXISTS t TO other AS SELECT 1",
            ],
            vec![dictionary, table],
            vec![dictionary, "DROP TABLE t"],
            vec![view, "DROP DICTIONARY t"],
            vec![table, "DROP VIEW t"],
        ] {
            let rejected = ensure_static_files(files.clone(), "events", "history");
            assert!(rejected.is_err(), "{files:?}: {rejected:?}");
        }
        for files in [
            vec![view, guarded_view],
            // The server keeps the existing view, so live planning does not compare queries.
            vec![view, "CREATE VIEW IF NOT EXISTS t AS SELECT 2"],
            vec![source, dictionary, guarded_dictionary],
            vec![destination, materialized, guarded_materialized],
            vec![
                view,
                "RENAME TABLE t TO moved",
                "CREATE VIEW IF NOT EXISTS moved AS SELECT 1",
            ],
            vec![
                view,
                "CREATE VIEW u AS SELECT 2",
                "EXCHANGE TABLES t AND u",
                "CREATE VIEW IF NOT EXISTS u AS SELECT 1",
                "CREATE VIEW IF NOT EXISTS t AS SELECT 2",
            ],
            vec![view, "DROP VIEW t", table],
            vec![view, "DROP TABLE t", table],
            vec![source, dictionary, "DROP DICTIONARY t", table],
            vec![view, "DROP VIEW IF EXISTS t", table],
            vec![
                "CREATE TABLE reused (id UInt64) ENGINE = Memory",
                "RENAME TABLE reused TO moved",
                "CREATE TABLE IF NOT EXISTS moved (id UInt64) ENGINE = Memory",
            ],
        ] {
            let accepted = ensure_static_files(files, "events", "history");
            assert!(accepted.is_ok(), "{accepted:?}");
        }
    }

    #[test]
    fn projected_object_dependencies_are_checked_transitively() {
        for files in [
            vec![
                "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id",
                "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM src",
            ],
            vec![
                "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id",
                "EXCHANGE TABLES a AND b",
            ],
            vec![
                "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id",
                "CREATE VIEW v AS SELECT id FROM src",
                "DROP TABLE src",
                "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id",
                "INSERT INTO dest SELECT id FROM v",
            ],
        ] {
            let rejected = ensure_static_files(files.clone(), "events", "history");
            assert!(rejected.is_err(), "{files:?}: {rejected:?}");
        }
        let accepted = ensure_static_files(
            [
                "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id",
                "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id",
                "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM src",
                "INSERT INTO dest SELECT id FROM mv",
            ],
            "events",
            "history",
        );
        assert!(accepted.is_ok(), "{accepted:?}");
    }

    #[test]
    fn projected_object_writes_follow_live_engine_policy() {
        let view = "CREATE VIEW t AS SELECT 1";
        let dictionary = "CREATE DICTIONARY t (id UInt64) PRIMARY KEY id \
                          SOURCE(CLICKHOUSE(DB 'events' TABLE 'source')) \
                          LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())";
        for create in [view, dictionary] {
            for write in [
                "INSERT INTO t VALUES (1)",
                "INSERT INTO t SELECT 1",
                "ALTER TABLE t ADD COLUMN y UInt16",
                "ALTER TABLE t MODIFY COMMENT 'changed'",
                "TRUNCATE TABLE t",
                "TRUNCATE TABLE IF EXISTS t",
            ] {
                let rejected = ensure_static_files([create, write], "events", "history");
                assert!(rejected.is_err(), "{create}; {write}: {rejected:?}");
            }
        }
    }

    #[test]
    fn projected_table_engines_follow_the_live_write_policy() {
        let create = |engine: &str| {
            let order = if engine.ends_with("MergeTree") {
                " ORDER BY tuple()"
            } else {
                ""
            };
            format!("CREATE TABLE t (id UInt64) ENGINE = {engine}{order}")
        };
        for (engine, insert, merge_tree) in [
            ("Memory", false, false),
            ("Null", true, false),
            ("Log", true, false),
            ("ReplacingMergeTree", true, true),
        ] {
            for write in ["INSERT INTO t VALUES (1)", "INSERT INTO t SELECT 1"] {
                let result = ensure_static_files([create(engine).as_str(), write], "e", "h");
                assert_eq!(result.is_ok(), insert, "{engine}; {write}: {result:?}");
            }
            let result = ensure_static_files(
                [
                    create(engine).as_str(),
                    "ALTER TABLE t MODIFY SETTING fsync_after_insert = 1",
                ],
                "e",
                "h",
            );
            assert_eq!(result.is_ok(), merge_tree, "{engine}: {result:?}");
            let result = ensure_static_files(
                [create(engine).as_str(), "ALTER TABLE t MODIFY COMMENT 'x'"],
                "e",
                "h",
            );
            assert_eq!(result.is_ok(), merge_tree, "{engine} comment: {result:?}");
        }
    }

    #[test]
    fn projected_dictionary_reads_require_the_migration_database_qualifier() {
        let prefix = [
            "CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id",
            "CREATE DICTIONARY secret (id UInt64, v UInt64) PRIMARY KEY id \
             SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
            "CREATE TABLE dest (v UInt64) ENGINE = MergeTree ORDER BY v",
        ];
        for (qualifier, accepted) in [("", false), ("events.", true), ("outside.", false)] {
            let mut files = prefix.to_vec();
            let insert = format!(
                "INSERT INTO dest SELECT dictGetUInt64('{qualifier}secret', 'v', toUInt64(1))"
            );
            files.push(&insert);
            let result = ensure_static_files(files, "events", "history");
            assert_eq!(result.is_ok(), accepted, "{insert}: {result:?}");
        }
    }

    #[test]
    fn projected_literal_types_are_checked_before_a_fresh_reset() {
        for insert in [
            "INSERT INTO t VALUES (256)",
            "INSERT INTO t VALUES (1, 2)",
            "INSERT INTO t (missing) VALUES (1)",
        ] {
            let script =
                format!("CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY tuple(); {insert}");
            let rejected = ensure_static_storage_execution(&script, "events", "history");
            assert!(rejected.is_err(), "{insert}: {rejected:?}");
        }
        assert!(
            ensure_static_storage_execution(
                "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY tuple(); \
                 INSERT INTO t (x) VALUES (255)",
                "events",
                "history"
            )
            .is_ok()
        );
    }

    #[test]
    fn fresh_requires_targets_and_sources_in_the_rebuilt_projection() {
        for files in [
            vec!["INSERT INTO t VALUES (1)"],
            vec![
                "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id",
                "INSERT INTO dest SELECT id FROM src",
            ],
            vec!["ALTER TABLE t ADD COLUMN y UInt16"],
            vec!["TRUNCATE TABLE t"],
            vec!["RENAME TABLE t TO moved"],
        ] {
            let rejected = ensure_static_files(files.clone(), "events", "history");
            assert!(rejected.is_err(), "{files:?}: {rejected:?}");
        }
        let accepted = ensure_static_files(
            [
                "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id",
                "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id",
                "INSERT INTO dest SELECT id FROM src",
            ],
            "events",
            "history",
        );
        assert!(accepted.is_ok(), "{accepted:?}");
    }

    #[test]
    fn projected_reads_accept_declarations_and_reject_vacant_names() {
        let create = "CREATE TABLE source (id UInt64) ENGINE = MergeTree ORDER BY id; \
                      CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
                      INSERT INTO source VALUES (7); \
                      INSERT INTO dest SELECT id FROM source";
        assert!(ensure_static_storage_execution(create, "events", "history").is_ok());
        let removed = "CREATE TABLE source (id UInt64) ENGINE = MergeTree ORDER BY id; \
                       DROP TABLE source; \
                       CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id; \
                       INSERT INTO dest SELECT id FROM source";
        assert!(ensure_static_storage_execution(removed, "events", "history").is_err());
    }

    #[test]
    fn non_isolated_moves_match_the_created_rename_executor() {
        for movement in [
            "EXCHANGE TABLES a AND b",
            "RENAME TABLE a TO c, b TO d",
            "RENAME TABLE IF EXISTS a TO c",
        ] {
            let script = format!(
                "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id; \
                 CREATE TABLE b (id UInt64) ENGINE = MergeTree ORDER BY id; {movement}"
            );
            let rejected = ensure_static_storage_execution(&script, "events", "history");
            assert!(rejected.is_err(), "{movement}: {rejected:?}");
        }
        assert!(
            ensure_static_storage_execution(
                "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id; RENAME TABLE a TO c",
                "events",
                "history"
            )
            .is_ok()
        );
        assert!(
            ensure_static_storage_execution(
                "CREATE TABLE other (id UInt64) ENGINE = MergeTree ORDER BY id; RENAME TABLE a TO c",
                "events",
                "history"
            )
            .is_err()
        );
        assert!(
            ensure_static_storage_execution(
                "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id; \
                 CREATE TABLE b (id UInt64) ENGINE = MergeTree ORDER BY id; RENAME TABLE a TO b",
                "events",
                "history"
            )
            .is_err()
        );
        assert!(
            ensure_static_files(
                [
                    "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id",
                    "CREATE TABLE b (id UInt64) ENGINE = MergeTree ORDER BY id",
                    "EXCHANGE TABLES a AND b",
                ],
                "events",
                "history"
            )
            .is_ok()
        );
    }

    #[test]
    fn ordered_live_moves_use_the_updated_cross_file_projection() {
        let files = [
            "CREATE TABLE a (x UInt8) ENGINE = MergeTree ORDER BY x",
            "DROP TABLE IF EXISTS b",
            "RENAME TABLE a TO b, b TO c",
        ];
        let accepted = ensure_static_files(
            files.into_iter().chain(["INSERT INTO c VALUES (1)"]),
            "events",
            "history",
        );
        assert!(accepted.is_ok(), "{accepted:?}");
        let rejected = ensure_static_files(
            files.into_iter().chain(["INSERT INTO b VALUES (1)"]),
            "events",
            "history",
        );
        assert!(rejected.is_err(), "{rejected:?}");
    }

    const SRC: &str = "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id";
    const DEST: &str = "CREATE TABLE dest (id UInt64) ENGINE = MergeTree ORDER BY id";
    const MV: &str = "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM src";

    #[test]
    fn writes_to_a_materialized_view_source_follow_the_live_policy() {
        for write in [
            "ALTER TABLE src ADD COLUMN x UInt64",
            "ALTER TABLE src MODIFY COMMENT 'x'",
            "TRUNCATE TABLE src",
            "DROP TABLE src",
            "RENAME TABLE src TO src2",
        ] {
            let rejected = ensure_static_files([SRC, DEST, MV, write], "events", "history");
            assert!(rejected.is_err(), "{write}: {rejected:?}");
        }
        for files in [
            vec![SRC, DEST, MV, "INSERT INTO src VALUES (1)"],
            vec![SRC, DEST, MV, "ALTER TABLE dest ADD COLUMN x UInt64"],
            vec![
                SRC,
                DEST,
                MV,
                "DROP VIEW mv",
                "ALTER TABLE src ADD COLUMN x UInt64",
            ],
            vec![SRC, DEST, MV, "DROP TABLE mv", "TRUNCATE TABLE src"],
            // The view keeps reading `src` under its new name.
            vec![
                SRC,
                DEST,
                MV,
                "RENAME TABLE mv TO mv2",
                "DROP VIEW mv2",
                "DROP TABLE src",
            ],
        ] {
            let accepted = ensure_static_files(files.clone(), "events", "history");
            assert!(accepted.is_ok(), "{files:?}: {accepted:?}");
        }
        let rejected = ensure_static_files(
            [
                SRC,
                DEST,
                MV,
                "RENAME TABLE mv TO mv2",
                "ALTER TABLE src ADD COLUMN x UInt64",
            ],
            "events",
            "history",
        );
        assert!(rejected.is_err(), "{rejected:?}");
    }

    #[test]
    fn only_the_first_table_of_a_view_query_is_its_trigger() {
        let dim = "CREATE TABLE dim (id UInt64) ENGINE = MergeTree ORDER BY id";
        let joined = "CREATE MATERIALIZED VIEW mv TO dest AS \
                      SELECT s.id AS id FROM src AS s JOIN dim ON s.id = dim.id";
        for (write, accepted) in [
            ("ALTER TABLE dim ADD COLUMN x UInt64", true),
            ("DROP TABLE dim", true),
            ("ALTER TABLE src ADD COLUMN x UInt64", false),
        ] {
            let result = ensure_static_files([SRC, dim, DEST, joined, write], "events", "history");
            assert_eq!(result.is_ok(), accepted, "{write}: {result:?}");
        }
    }

    #[test]
    fn a_guarded_rename_of_an_absent_source_changes_nothing() {
        let kept = "CREATE TABLE kept (id UInt64) ENGINE = MergeTree ORDER BY id";
        let rejected = ensure_static_files(
            [kept, "RENAME TABLE IF EXISTS missing TO kept", kept],
            "events",
            "history",
        );
        assert!(rejected.is_err(), "{rejected:?}");
        let accepted = ensure_static_files(
            [
                kept,
                "RENAME TABLE IF EXISTS missing TO kept",
                "INSERT INTO kept VALUES (1)",
            ],
            "events",
            "history",
        );
        assert!(accepted.is_ok(), "{accepted:?}");
        let rejected = ensure_static_files(["RENAME TABLE missing TO other"], "events", "history");
        assert!(rejected.is_err(), "{rejected:?}");
    }

    #[test]
    fn exchange_and_rename_chains_rebind_every_projected_fact() {
        let a = "CREATE TABLE a (x UInt8) ENGINE = MergeTree ORDER BY x";
        let b = "CREATE TABLE b (y UInt16) ENGINE = MergeTree ORDER BY y";
        for (files, accepted) in [
            (
                vec![
                    a,
                    b,
                    "EXCHANGE TABLES a AND b",
                    "INSERT INTO a VALUES (256)",
                ],
                true,
            ),
            (
                vec![
                    a,
                    b,
                    "EXCHANGE TABLES a AND b",
                    "INSERT INTO b VALUES (256)",
                ],
                false,
            ),
            (
                vec![
                    a,
                    b,
                    "RENAME TABLE a TO tmp, b TO a, tmp TO b",
                    "INSERT INTO a VALUES (256)",
                ],
                true,
            ),
            (
                vec![
                    a,
                    b,
                    "RENAME TABLE a TO tmp, b TO a, tmp TO b",
                    "INSERT INTO b VALUES (256)",
                ],
                false,
            ),
        ] {
            let result = ensure_static_files(files.clone(), "events", "history");
            assert_eq!(result.is_ok(), accepted, "{files:?}: {result:?}");
        }
    }

    #[test]
    fn read_roles_accept_only_their_projected_engines() {
        let dictionary = "CREATE DICTIONARY d (id UInt64, v UInt64) PRIMARY KEY id \
             SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())";
        let src = "CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id";
        for (insert, accepted) in [
            ("INSERT INTO dest SELECT id FROM d", false),
            ("INSERT INTO dest SELECT id FROM src", true),
            (
                "INSERT INTO dest SELECT dictGetUInt64('events.d', 'v', toUInt64(1))",
                true,
            ),
            (
                "INSERT INTO dest SELECT dictGetUInt64('events.src', 'v', toUInt64(1))",
                false,
            ),
            (
                "INSERT INTO dest SELECT joinGet('src', 'v', toUInt64(1))",
                false,
            ),
        ] {
            let result = ensure_static_files([src, dictionary, DEST, insert], "events", "history");
            assert_eq!(result.is_ok(), accepted, "{insert}: {result:?}");
        }
    }

    #[test]
    fn generic_creates_record_the_layout_the_live_verifier_will_see() {
        let generic = "CREATE TABLE t (id UInt8, v String) ENGINE = MergeTree ORDER BY id \
                       SETTINGS index_granularity = 8192";
        for (files, accepted) in [
            (vec![generic, "INSERT INTO t VALUES (255, 'x')"], true),
            (vec![generic, "INSERT INTO t VALUES (256, 'x')"], false),
            (vec![generic, "INSERT INTO t (v) VALUES ('x')"], true),
            (vec![generic, "INSERT INTO t (missing) VALUES ('x')"], false),
            (
                vec![
                    generic,
                    "CREATE TABLE IF NOT EXISTS t (id UInt8, v String) ENGINE = MergeTree ORDER BY id",
                ],
                true,
            ),
            (
                vec![
                    generic,
                    "CREATE TABLE IF NOT EXISTS t (id UInt8) ENGINE = MergeTree ORDER BY id",
                ],
                false,
            ),
            (
                vec![
                    generic,
                    "CREATE TABLE IF NOT EXISTS t (id UInt8, v String) ENGINE = MergeTree ORDER BY tuple()",
                ],
                false,
            ),
            (
                vec![
                    generic,
                    "ALTER TABLE t ADD COLUMN w UInt8",
                    "INSERT INTO t VALUES (1, 'x', 2)",
                ],
                true,
            ),
            (vec![generic, "ALTER TABLE t MODIFY COMMENT 'x'"], true),
            // Columns are recorded as the server reports them, not as written.
            (
                vec![
                    "CREATE TABLE t (a INT, d DATETIME, e DEC(5), s VARCHAR(10)) \
                     ENGINE = MergeTree ORDER BY a",
                    "CREATE TABLE IF NOT EXISTS t (a Int32, d DateTime, e Decimal(5, 0), \
                     s String) ENGINE = MergeTree ORDER BY a",
                ],
                true,
            ),
            (
                vec![
                    "CREATE TABLE t (m Map(TEXT, INT), k ENUM('x', 'y')) \
                     ENGINE = MergeTree ORDER BY tuple()",
                    "CREATE TABLE IF NOT EXISTS t (m Map(String, Int32), \
                     k Enum8('x' = 1, 'y' = 2)) ENGINE = MergeTree ORDER BY tuple()",
                ],
                true,
            ),
            (
                vec![
                    "CREATE TABLE t (a INT) ENGINE = MergeTree ORDER BY a",
                    "INSERT INTO t VALUES (2147483647)",
                ],
                true,
            ),
            (
                vec![
                    "CREATE TABLE t (a INT) ENGINE = MergeTree ORDER BY a",
                    "INSERT INTO t VALUES (2147483648)",
                ],
                false,
            ),
        ] {
            let result = ensure_static_files(files.clone(), "events", "history");
            assert_eq!(result.is_ok(), accepted, "{files:?}: {result:?}");
        }
    }

    #[test]
    fn generic_creates_are_judged_by_the_post_write_verifier_before_cleanup() {
        for (declaration, accepted) in [
            (
                "(id UInt64 CODEC(LZ4)) ENGINE = MergeTree ORDER BY id",
                false,
            ),
            (
                "(id UInt64 CODEC(zstd(3))) ENGINE = MergeTree ORDER BY id",
                false,
            ),
            (
                "(id UInt64 CODEC(ZSTD(3))) ENGINE = MergeTree ORDER BY id",
                true,
            ),
            (
                "(id UInt64 codec(ZSTD)) ENGINE = MergeTree ORDER BY id",
                true,
            ),
            (
                "(id UInt64 COMMENT 'k' CODEC(ZSTD(1))) ENGINE MergeTree ORDER BY id",
                true,
            ),
            (
                "(id UInt64 COMMENT 'a' COMMENT 'b') ENGINE = MergeTree ORDER BY id",
                false,
            ),
            (
                "(id UInt64) ENGINE = MergeTree ORDER BY TUPLE() SETTINGS index_granularity = 8192",
                false,
            ),
            (
                "(id UInt64) ENGINE = MergeTree order by tuple() settings index_granularity = 8192",
                true,
            ),
            (
                "(`id` UInt64, \"v\" String) ENGINE = MergeTree ORDER BY \"id\" PRIMARY KEY `id`",
                true,
            ),
            ("(id UInt64) ENGINE = MergeTree ORDER BY missing", false),
            ("(id UInt64) ENGINE = Log ORDER BY id", false),
            ("(id UInt64) ENGINE = Log", true),
            (
                "(id UInt64 TTL other + toIntervalDay(1)) ENGINE = MergeTree ORDER BY id",
                false,
            ),
            (
                "(id UInt64, ts DateTime TTL ts + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY id",
                true,
            ),
            ("(id UInt64) ORDER BY id", true),
            ("(id UInt64)", true),
            ("(id UInt64) COMMENT 'x'", true),
            ("(id UInt64) PARTITION BY id", true),
            ("(id UInt64) PARTITION BY id COMMENT 'x'", true),
            ("(id UInt64) PRIMARY KEY id", true),
            ("(id UInt64) ENGINE = MergeTree", true),
            ("(id UInt64) ENGINE = MergeTree PRIMARY KEY id", true),
            ("(id UInt64) ENGINE = MergeTree PRIMARY KEY missing", false),
            (
                "(id UInt64) ENGINE = ReplacingMergeTree PARTITION BY id",
                true,
            ),
            ("(id UInt64) ENGINE = Log", true),
        ] {
            let sql = format!("CREATE TABLE t {declaration}");
            let result = ensure_static_storage_execution(&sql, "events", "history");
            assert_eq!(result.is_ok(), accepted, "{declaration}: {result:?}");
        }
    }

    #[test]
    fn alter_subqueries_are_resolved_before_execution() {
        for sql in [
            "ALTER TABLE changes DELETE WHERE id IN (SELECT installed_rank FROM history)",
            "ALTER TABLE changes DELETE WHERE id IN (SELECT id FROM outside.source)",
            "ALTER TABLE changes UPDATE value = (SELECT id FROM history) WHERE id = 1",
            "ALTER TABLE changes DELETE WHERE id IN history",
            "ALTER TABLE changes DELETE WHERE id IN outside.lookup",
        ] {
            let rejected = ensure_static_storage_execution(sql, "events", "history");
            assert!(rejected.is_err(), "{sql}: {rejected:?}");
        }
        for sql in [
            "ALTER TABLE changes DELETE WHERE id IN (SELECT id FROM source)",
            "ALTER TABLE changes UPDATE value = (SELECT id FROM source) WHERE id = 1",
            "ALTER TABLE changes DELETE WHERE id IN source",
            "ALTER TABLE changes DELETE WHERE id IN (1, 2)",
            "ALTER TABLE changes DELETE WHERE id = 1",
        ] {
            let script = format!(
                "CREATE TABLE changes (id UInt64) ENGINE = MergeTree ORDER BY id; \
                 CREATE TABLE source (id UInt64) ENGINE = MergeTree ORDER BY id; {sql}"
            );
            assert!(
                ensure_static_storage_execution(&script, "events", "history").is_ok(),
                "{sql}"
            );
        }
    }

    #[test]
    fn drop_table_and_moves_inspect_projected_object_dependencies() {
        let index = "ALTER TABLE dest ADD INDEX p id TYPE minmax GRANULARITY 1";
        let projection = "ALTER TABLE dest ADD PROJECTION p (SELECT id ORDER BY id)";
        let ttl = "ALTER TABLE dest MODIFY TTL ts + INTERVAL 1 DAY";
        let dest_ts = "CREATE TABLE dest (id UInt64, ts DateTime) ENGINE = MergeTree ORDER BY id";
        let mv_ts = "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id, id AS ts FROM src";

        for statement in [
            "DROP TABLE mv",
            "DROP TABLE IF EXISTS mv",
            "RENAME TABLE mv TO mv2",
            "RENAME TABLE IF EXISTS mv TO mv2",
            "EXCHANGE TABLES mv AND mv2",
        ] {
            let mv2 = "CREATE MATERIALIZED VIEW mv2 TO dest AS SELECT id FROM src";
            let prefix = if statement.starts_with("EXCHANGE") {
                vec![SRC, DEST, MV, mv2]
            } else {
                vec![SRC, DEST, MV]
            };
            let accepted = ensure_static_files(
                prefix.iter().copied().chain([statement]),
                "events",
                "history",
            );
            assert!(accepted.is_ok(), "{statement}: {accepted:?}");

            let indexed = ensure_static_files(
                prefix.iter().copied().chain([index, statement]),
                "events",
                "history",
            );
            assert!(indexed.is_err(), "{statement} with index: {indexed:?}");

            let projected_out = ensure_static_files(
                prefix.iter().copied().chain([projection, statement]),
                "events",
                "history",
            );
            assert!(
                projected_out.is_err(),
                "{statement} with projection: {projected_out:?}"
            );

            let dropped_dest = ensure_static_files(
                prefix.iter().copied().chain(["DROP TABLE dest", statement]),
                "events",
                "history",
            );
            assert!(
                dropped_dest.is_err(),
                "{statement} after drop dest: {dropped_dest:?}"
            );

            let with_ttl =
                ensure_static_files([SRC, dest_ts, mv_ts, ttl, statement], "events", "history");
            assert!(with_ttl.is_err(), "{statement} with ttl: {with_ttl:?}");
        }

        assert!(
            ensure_static_files(
                [
                    SRC,
                    DEST,
                    MV,
                    "DROP TABLE mv",
                    "ALTER TABLE src ADD COLUMN x UInt64",
                ],
                "events",
                "history",
            )
            .is_ok()
        );
        assert!(
            ensure_static_files(
                [
                    SRC,
                    DEST,
                    MV,
                    "RENAME TABLE mv TO mv2",
                    index,
                    "DROP TABLE mv2"
                ],
                "events",
                "history",
            )
            .is_err()
        );
    }

    #[test]
    fn issue_161_regression_cases_match_live_policy() {
        assert!(
            ensure_static_files(
                [
                    "CREATE TABLE dest (x UInt8) ENGINE = MergeTree ORDER BY x",
                    "INSERT INTO dest SELECT 1 AS apply",
                ],
                "events",
                "history",
            )
            .is_ok()
        );

        let dim = "CREATE TABLE dim (id UInt64) ENGINE = MergeTree ORDER BY id";
        let recursive_mv = "CREATE MATERIALIZED VIEW mv TO dest AS \
                            WITH RECURSIVE c AS (SELECT id FROM src UNION ALL SELECT id FROM c) \
                            SELECT id FROM c";
        assert!(
            ensure_static_files(
                [
                    SRC,
                    dim,
                    DEST,
                    recursive_mv,
                    "ALTER TABLE src ADD COLUMN x UInt64",
                ],
                "events",
                "history",
            )
            .is_err()
        );
        assert!(
            ensure_static_files(
                [
                    SRC,
                    dim,
                    DEST,
                    recursive_mv,
                    "ALTER TABLE dim ADD COLUMN x UInt64",
                ],
                "events",
                "history",
            )
            .is_ok()
        );

        assert!(
            ensure_static_files(
                [
                    "CREATE TABLE t (e Enum8('error' = -1, 'ok' = 0)) ENGINE = MergeTree ORDER BY tuple()",
                    "CREATE TABLE IF NOT EXISTS t (e Enum8('error' = -1, 'ok' = 0)) ENGINE = MergeTree ORDER BY tuple()",
                ],
                "events",
                "history",
            )
            .is_ok()
        );

        let src_dict = "CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id";
        let local_dict = "CREATE DICTIONARY local_dict (id UInt64, v UInt64) PRIMARY KEY id \
                          SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())";
        assert!(
            ensure_static_files(
                [
                    src_dict,
                    "CREATE DICTIONARY d (id UInt64, v UInt64 DEFAULT dictGetUInt64('events.missing', 'v', id)) \
                     PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
                ],
                "events",
                "history",
            )
            .is_err()
        );
        assert!(
            ensure_static_files(
                [
                    src_dict,
                    "CREATE DICTIONARY d (id UInt64, v UInt64 DEFAULT joinGet('missing', 'v', id)) \
                     PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
                ],
                "events",
                "history",
            )
            .is_err()
        );
        let grants = ensure_static_files(
            [
                src_dict,
                local_dict,
                "CREATE DICTIONARY d (id UInt64, v UInt64 DEFAULT dictGetUInt64('events.local_dict', 'v', id)) \
                 PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
            ],
            "events",
            "history",
        )
        .expect("local dictionary default read should succeed");
        assert!(
            grants.contains(&crate::clickhouse::write_policy::ReadGrant::DictGet(
                "local_dict".into()
            ))
        );
    }
}
