//! The I/O-free policy deciding which names a migration may write, move and read.
//!
//! Live planning applies it to what the server reports. Fresh preflight applies the
//! same functions to a projection of the migration files, so the two cannot disagree
//! about a question they both ask.

use super::{
    drop_policy::{CatalogDropKind, DropOperation},
    literal_insert_layout::PlainStorageOrder,
    marker_catalog::backquoted,
    rename_catalog::CatalogMoveName,
    transport::{
        StorageObservation, StoragePrivilege, engine_accepts_insert, is_local_storage_engine,
    },
};

/// The engines of objects that are not storage: views, materialized views and dictionaries.
pub(super) fn is_object_engine(engine: &str) -> bool {
    matches!(engine, "View" | "MaterializedView" | "Dictionary")
}

/// The drop classification of a catalog engine.
pub(super) fn drop_kind(engine: &str) -> CatalogDropKind {
    match engine {
        "View" => CatalogDropKind::PlainView,
        "MaterializedView" => CatalogDropKind::IncrementalMaterializedView,
        "Dictionary" => CatalogDropKind::Dictionary,
        _ => CatalogDropKind::LocalStorage,
    }
}

/// Whether a write with `privilege` may address an object of `engine` at all.
pub(super) fn engine_admits(engine: &str, privilege: StoragePrivilege) -> bool {
    let local = is_local_storage_engine(engine);
    let object_move = matches!(
        privilege,
        StoragePrivilege::RenameSource | StoragePrivilege::RenameDestination
    ) && is_object_engine(engine);
    let object_drop = matches!(privilege, StoragePrivilege::DropTable)
        && matches!(engine, "View" | "MaterializedView");
    local || object_move || object_drop
}

/// Whether the observation of a target carries its storage layout. Reading the layout
/// costs a `SHOW CREATE`, and only a plain local table without triggered views or
/// column expressions has a layout the policy can prove.
pub(super) fn layout_is_observed(
    engine: &str,
    privilege: StoragePrivilege,
    has_triggered_views: bool,
    has_column_expressions: bool,
) -> bool {
    is_local_storage_engine(engine)
        && matches!(
            privilege,
            StoragePrivilege::Insert
                | StoragePrivilege::CreateTable
                | StoragePrivilege::Alter
                | StoragePrivilege::AlterComment
                | StoragePrivilege::RenameSource
        )
        && !has_triggered_views
        && !has_column_expressions
}

/// What a live caller must still prove against the catalog once the policy admits a target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Admission {
    /// The name is free.
    Vacant,
    /// A plain local table with nothing further to prove.
    Table,
    /// A view, materialized view or dictionary: its dependencies must be checked.
    Object,
    /// A table that materialized views read: their destinations and reads must be checked.
    Triggered,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Rejected;

/// Decide whether a write with `privilege` may address the observed target.
pub(super) fn admit_write_target<Id>(
    privilege: StoragePrivilege,
    observation: &StorageObservation<Id>,
) -> Result<Admission, Rejected> {
    let StorageObservation::Local {
        engine,
        has_triggered_views,
        has_column_expressions,
        order,
        ..
    } = observation
    else {
        return Ok(Admission::Vacant);
    };
    let dropping = matches!(privilege, StoragePrivilege::DropTable);
    if !engine_admits(engine, privilege)
        || (matches!(privilege, StoragePrivilege::Insert) && !engine_accepts_insert(engine))
        || (*has_column_expressions && !dropping)
    {
        return Err(Rejected);
    }
    let admission = if is_object_engine(engine) {
        if dropping && !DropOperation::Table.accepts_catalog_kind(drop_kind(engine)) {
            return Err(Rejected);
        }
        Admission::Object
    } else if *has_triggered_views {
        if !matches!(privilege, StoragePrivilege::Insert) {
            return Err(Rejected);
        }
        Admission::Triggered
    } else {
        Admission::Table
    };
    if matches!(privilege, StoragePrivilege::AlterComment)
        && !matches!(
            order,
            Some(PlainStorageOrder::Empty | PlainStorageOrder::Column(_))
        )
    {
        return Err(Rejected);
    }
    Ok(admission)
}

/// How a table move sees an existing object. The object must already be admitted.
pub(super) fn move_state(engine: &str, order: Option<&PlainStorageOrder>) -> CatalogMoveName {
    if order.is_some() || is_object_engine(engine) {
        CatalogMoveName::Eligible
    } else {
        CatalogMoveName::Blocked
    }
}

/// Whether a table may receive the rows of a materialized view, or be written while a view
/// reads it. Secondary structures (data skipping indexes, projections, a table TTL) make the
/// insert run expressions the scanner has not judged, so a table that has any is refused.
/// Live planning asks this of the catalog definition, fresh preflight of the projection.
pub(super) const fn destination_admits(has_secondary_structure: bool) -> bool {
    !has_secondary_structure
}

/// A privilege a read needs, always on an object of the migration database. Fresh
/// preflight collects them from the projected reads and checks each once.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ReadGrant {
    /// `SELECT` on a table, view or dictionary source table.
    Select(String),
    /// `dictGet` on a dictionary.
    DictGet(String),
}

impl ReadGrant {
    pub(super) fn check_statement(&self, database: &str) -> String {
        let (privilege, name) = match self {
            Self::Select(name) => ("SELECT", name),
            Self::DictGet(name) => ("dictGet", name),
        };
        format!(
            "CHECK GRANT {privilege} ON {}.{}",
            backquoted(database),
            backquoted(name)
        )
    }
}

/// The part a name plays in a read. Each role accepts different engines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReadRole {
    /// A table-like `FROM` or `JOIN` source.
    Source,
    /// The table a dictionary loads from.
    DictionarySource,
    /// The dictionary a `dictGet` call names.
    DictionaryFunction,
    /// The table a `joinGet` call names.
    JoinFunction,
}

pub(super) fn read_role_accepts_engine(role: ReadRole, engine: &str) -> bool {
    match role {
        ReadRole::Source => {
            matches!(engine, "View" | "MaterializedView") || is_local_storage_engine(engine)
        }
        ReadRole::DictionarySource => is_local_storage_engine(engine),
        ReadRole::DictionaryFunction => engine == "Dictionary",
        ReadRole::JoinFunction => engine == "Join",
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Admission, ReadGrant, ReadRole, Rejected, admit_write_target, destination_admits,
        move_state, read_role_accepts_engine,
    };
    use crate::clickhouse::{
        literal_insert_layout::PlainStorageOrder,
        rename_catalog::CatalogMoveName,
        transport::{StorageObservation, StoragePrivilege},
    };

    const ALL: [StoragePrivilege; 9] = [
        StoragePrivilege::Object,
        StoragePrivilege::Insert,
        StoragePrivilege::DropTable,
        StoragePrivilege::CreateTable,
        StoragePrivilege::AlterComment,
        StoragePrivilege::Alter,
        StoragePrivilege::Truncate,
        StoragePrivilege::RenameSource,
        StoragePrivilege::RenameDestination,
    ];

    fn local(
        engine: &str,
        triggered: bool,
        expressions: bool,
        order: Option<PlainStorageOrder>,
    ) -> StorageObservation<()> {
        StorageObservation::Local {
            uuid: (),
            engine: engine.to_owned(),
            has_triggered_views: triggered,
            has_column_expressions: expressions,
            columns: Vec::new(),
            order,
        }
    }

    fn admitted(
        privilege: StoragePrivilege,
        observation: &StorageObservation<()>,
    ) -> Result<Admission, Rejected> {
        admit_write_target(privilege, observation)
    }

    #[test]
    fn vacant_names_are_admitted_for_every_privilege() {
        for privilege in ALL {
            assert_eq!(
                admitted(privilege, &StorageObservation::Vacant),
                Ok(Admission::Vacant)
            );
        }
    }

    #[test]
    fn a_table_read_by_a_materialized_view_admits_only_inserts() {
        let source = local("MergeTree", true, false, None);
        assert_eq!(
            admitted(StoragePrivilege::Insert, &source),
            Ok(Admission::Triggered)
        );
        for privilege in [
            StoragePrivilege::Alter,
            StoragePrivilege::AlterComment,
            StoragePrivilege::Truncate,
            StoragePrivilege::DropTable,
            StoragePrivilege::RenameSource,
        ] {
            assert_eq!(admitted(privilege, &source), Err(Rejected), "{privilege:?}");
        }
        let plain = local("MergeTree", false, false, Some(PlainStorageOrder::Empty));
        for privilege in [
            StoragePrivilege::Insert,
            StoragePrivilege::Alter,
            StoragePrivilege::AlterComment,
            StoragePrivilege::Truncate,
            StoragePrivilege::DropTable,
            StoragePrivilege::RenameSource,
        ] {
            assert_eq!(admitted(privilege, &plain), Ok(Admission::Table));
        }
    }

    #[test]
    fn only_storage_with_a_sorting_layout_admits_a_comment() {
        for (order, accepted) in [
            (Some(PlainStorageOrder::Empty), true),
            (Some(PlainStorageOrder::Column("id".into())), true),
            (Some(PlainStorageOrder::NoOrder), false),
            (None, false),
        ] {
            let table = local("MergeTree", false, false, order);
            assert_eq!(
                admitted(StoragePrivilege::AlterComment, &table).is_ok(),
                accepted
            );
        }
    }

    #[test]
    fn objects_follow_the_engine_gate_and_drop_classification() {
        for engine in ["View", "MaterializedView"] {
            let object = local(engine, false, false, None);
            assert_eq!(
                admitted(StoragePrivilege::DropTable, &object),
                Ok(Admission::Object)
            );
            assert_eq!(
                admitted(StoragePrivilege::RenameSource, &object),
                Ok(Admission::Object)
            );
            for privilege in [
                StoragePrivilege::Insert,
                StoragePrivilege::Alter,
                StoragePrivilege::Truncate,
                StoragePrivilege::AlterComment,
            ] {
                assert_eq!(admitted(privilege, &object), Err(Rejected), "{engine}");
            }
        }
        let dictionary = local("Dictionary", false, false, None);
        assert_eq!(
            admitted(StoragePrivilege::RenameSource, &dictionary),
            Ok(Admission::Object)
        );
        for privilege in [
            StoragePrivilege::DropTable,
            StoragePrivilege::Insert,
            StoragePrivilege::Alter,
            StoragePrivilege::Truncate,
        ] {
            assert_eq!(admitted(privilege, &dictionary), Err(Rejected));
        }
    }

    #[test]
    fn memory_is_not_an_insert_target_and_expressions_block_everything_but_drops() {
        let memory = local("Memory", false, false, Some(PlainStorageOrder::NoOrder));
        assert_eq!(admitted(StoragePrivilege::Insert, &memory), Err(Rejected));
        assert_eq!(
            admitted(StoragePrivilege::Alter, &memory),
            Ok(Admission::Table)
        );
        let stored = local("MergeTree", false, true, None);
        assert_eq!(admitted(StoragePrivilege::Insert, &stored), Err(Rejected));
        assert_eq!(
            admitted(StoragePrivilege::DropTable, &stored),
            Ok(Admission::Table)
        );
    }

    #[test]
    fn moves_see_ordered_storage_and_objects_as_eligible() {
        assert_eq!(
            move_state("MergeTree", Some(&PlainStorageOrder::Empty)),
            CatalogMoveName::Eligible
        );
        assert_eq!(move_state("View", None), CatalogMoveName::Eligible);
        assert_eq!(move_state("Dictionary", None), CatalogMoveName::Eligible);
        assert_eq!(move_state("MergeTree", None), CatalogMoveName::Blocked);
    }

    #[test]
    fn a_destination_admits_no_secondary_structure() {
        assert!(destination_admits(false));
        assert!(!destination_admits(true));
    }

    #[test]
    fn read_grants_name_their_privilege_and_object() {
        assert_eq!(
            ReadGrant::Select("t`x".into()).check_statement("db"),
            "CHECK GRANT SELECT ON `db`.`t\\`x`"
        );
        assert_eq!(
            ReadGrant::DictGet("d".into()).check_statement("db"),
            "CHECK GRANT dictGet ON `db`.`d`"
        );
    }

    #[test]
    fn each_read_role_accepts_only_its_engines() {
        let table = ["MergeTree", "ReplacingMergeTree", "Log", "Memory", "Null"];
        let accepted = |role| {
            [
                table.as_slice(),
                &["View", "MaterializedView", "Dictionary", "Join", "Set"],
            ]
            .concat()
            .into_iter()
            .filter(|engine| read_role_accepts_engine(role, engine))
            .collect::<Vec<_>>()
        };
        assert_eq!(
            accepted(ReadRole::Source),
            [table.as_slice(), &["View", "MaterializedView"]].concat()
        );
        assert_eq!(accepted(ReadRole::DictionarySource), table);
        assert_eq!(accepted(ReadRole::DictionaryFunction), ["Dictionary"]);
        assert_eq!(accepted(ReadRole::JoinFunction), ["Join"]);
    }
}
