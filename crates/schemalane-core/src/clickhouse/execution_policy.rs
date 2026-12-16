use super::{
    alter_policy::{
        LocalAlter, TableComment, TableCommentError, check_local_alter, check_table_comment,
    },
    create_policy::{CreateError, PlainCreate, check_plain_create},
    drop_policy::{DropSyntax, DropSyntaxError, check_drop_syntax},
    insert_policy::{
        InsertPrefix, InsertPrefixError, InsertSource, check_insert_boundaries, read_sources,
    },
    policy::{FamilyError, StatementFamily, classify_families},
    rename_policy::{RenameSyntaxError, TableMove, check_rename_syntax},
};

pub(super) struct StatementShape<'sql> {
    pub(super) ordinal: usize,
    /// The statement as written, without a `;`.
    pub(super) statement: &'sql str,
    /// The statement text that can invoke functions. Every migration statement is
    /// checked against the server function registry through this text, whatever its
    /// shape.
    pub(super) invocable: &'sql str,
    pub(super) operation: OperationShape<'sql>,
    /// The value the statement gives `number_of_free_entries_in_pool_to_execute_mutation`,
    /// which the server accepts only up to a limit its configuration sets.
    pub(super) mutation_pool_entries: Option<u64>,
}

pub(super) enum OperationShape<'sql> {
    Object(super::object_policy::ObjectChange),
    Insert(InsertPrefix<'sql>),
    Create(PlainCreate<'sql>),
    Comment(TableComment<'sql>),
    Alter(LocalAlter<'sql>),
    Drop(DropSyntax<'sql>),
    Move(Vec<TableMove<'sql>>),
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ShapeError {
    #[error(transparent)]
    Family(#[from] FamilyError),
    #[error("unsupported ClickHouse write shape in statement {ordinal} at byte {offset}")]
    Unsupported { ordinal: usize, offset: usize },
    #[error("invalid ClickHouse ALTER TABLE comment in statement {ordinal} at byte {offset}")]
    Comment {
        ordinal: usize,
        offset: usize,
        #[source]
        source: TableCommentError,
    },
    #[error("invalid ClickHouse CREATE TABLE in statement {ordinal} at byte {offset}")]
    Create {
        ordinal: usize,
        offset: usize,
        #[source]
        source: CreateError,
    },
    #[error("invalid ClickHouse INSERT in statement {ordinal} at byte {offset}")]
    Insert {
        ordinal: usize,
        offset: usize,
        #[source]
        source: InsertPrefixError,
    },
    #[error("invalid ClickHouse DROP or TRUNCATE in statement {ordinal} at byte {offset}")]
    Drop {
        ordinal: usize,
        offset: usize,
        #[source]
        source: DropSyntaxError,
    },
    #[error("invalid ClickHouse table move in statement {ordinal} at byte {offset}")]
    Move {
        ordinal: usize,
        offset: usize,
        #[source]
        source: RenameSyntaxError,
    },
}

/// Parse an entire file using only implemented statement shapes.
/// Clause, source, and live catalog proofs must precede any write.
pub(super) fn parse_known_write_shapes<'sql>(
    script: &'sql str,
    database: &str,
    history: &str,
) -> Result<Vec<StatementShape<'sql>>, ShapeError> {
    let classified = classify_families(script)?;
    let isolated = classified.len() == 1;
    classified
        .into_iter()
        .map(|classified| {
            let ordinal = classified.statement.ordinal;
            let offset = classified.statement.range.start;
            let sql = &script[classified.statement.range];
            let operation = match classified.family {
                StatementFamily::Insert => {
                    let insert_error = |source| ShapeError::Insert {
                        ordinal,
                        offset,
                        source,
                    };
                    let insert =
                        check_insert_boundaries(sql, database, history).map_err(insert_error)?;
                    OperationShape::Insert(insert)
                }
                StatementFamily::AlterTable
                    if let Ok(alter) = check_local_alter(sql, database, history) =>
                {
                    OperationShape::Alter(alter)
                }
                StatementFamily::AlterTable => {
                    OperationShape::Comment(check_table_comment(sql, database, history).map_err(
                        |source| ShapeError::Comment {
                            ordinal,
                            offset,
                            source,
                        },
                    )?)
                }
                StatementFamily::CreateTable
                    if isolated
                        && check_plain_create(sql, database, history).is_err()
                        && let Some(change) =
                            super::object_policy::ObjectChange::storage(sql, database, history) =>
                {
                    OperationShape::Object(change)
                }
                StatementFamily::CreateTable => {
                    OperationShape::Create(check_plain_create(sql, database, history).map_err(
                        |source| ShapeError::Create {
                            ordinal,
                            offset,
                            source,
                        },
                    )?)
                }
                StatementFamily::DropTable
                | StatementFamily::DropView
                | StatementFamily::DropDictionary
                | StatementFamily::TruncateTable => {
                    OperationShape::Drop(check_drop_syntax(sql, database, history).map_err(
                        |source| ShapeError::Drop {
                            ordinal,
                            offset,
                            source,
                        },
                    )?)
                }
                StatementFamily::RenameTable | StatementFamily::ExchangeTables => {
                    OperationShape::Move(check_rename_syntax(sql, database, history).map_err(
                        |source| ShapeError::Move {
                            ordinal,
                            offset,
                            source,
                        },
                    )?)
                }
                StatementFamily::CreateDictionary
                | StatementFamily::CreateMaterializedView
                | StatementFamily::CreateView => OperationShape::Object(
                    super::object_policy::ObjectChange::parse(
                        sql,
                        classified.family,
                        database,
                        history,
                    )
                    .ok_or(ShapeError::Unsupported { ordinal, offset })?,
                ),
            };
            let reads_query = matches!(
                classified.family,
                StatementFamily::CreateView | StatementFamily::CreateMaterializedView
            ) || matches!(
                &operation,
                OperationShape::Insert(insert) if insert.data == InsertSource::Select
            ) || matches!(
                &operation,
                OperationShape::Alter(alter) if alter.reads_sources
            );
            if reads_query && read_sources(sql, database, history).is_none() {
                return Err(ShapeError::Unsupported { ordinal, offset });
            }
            let invocable = match &operation {
                OperationShape::Insert(insert) => insert.data.invocable(sql),
                _ => sql,
            };
            let mutation_pool_entries = match &operation {
                OperationShape::Object(change) => change.mutation_pool_entries,
                OperationShape::Alter(alter) => alter.mutation_pool_entries,
                _ => None,
            };
            Ok(StatementShape {
                ordinal,
                statement: sql,
                invocable,
                operation,
                mutation_pool_entries,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{OperationShape, ShapeError, parse_known_write_shapes};

    #[test]
    fn keeps_each_shape_bound_to_its_ordinal_and_resolved_targets() {
        let script =
            "INSERT INTO events.new VALUES (3);\nDROP TABLE old SYNC;\nRENAME TABLE new TO main;";
        let parsed = parse_known_write_shapes(script, "events", "history").unwrap();
        let [insert, drop, rename] = parsed.as_slice() else {
            panic!("expected three parsed statements");
        };
        assert_eq!(insert.ordinal, 1);
        assert_eq!(drop.ordinal, 2);
        assert_eq!(rename.ordinal, 3);
        assert!(
            matches!(&insert.operation, OperationShape::Insert(insert) if insert.table == "new")
        );
        assert!(matches!(&drop.operation, OperationShape::Drop(drop) if drop.targets == ["old"]));
        assert!(
            matches!(&rename.operation, OperationShape::Move(moves) if moves[0].destination == "main")
        );
    }

    #[test]
    fn a_statement_exposes_the_mutation_pool_value_it_sets() {
        let pool = "number_of_free_entries_in_pool_to_execute_mutation";
        let script = format!(
            "CREATE TABLE a (id UInt64) ORDER BY id SETTINGS {pool} = 3;\n\
             ALTER TABLE a MODIFY SETTING {pool} = 9;\n\
             ALTER TABLE a MODIFY SETTING fsync_after_insert = 1;\n\
             ALTER TABLE a RESET SETTING {pool};\n\
             INSERT INTO a VALUES (1)"
        );
        let values: Vec<_> = script
            .split(";\n")
            .map(|statement| {
                let parsed = parse_known_write_shapes(statement, "events", "history").unwrap();
                parsed[0].mutation_pool_entries
            })
            .collect();
        assert_eq!(values, [Some(3), Some(9), None, None, None]);
    }

    #[test]
    fn every_statement_exposes_its_text_for_the_function_registry_check() {
        let script = "CREATE TABLE new (id UInt64) ENGINE = MergeTree ORDER BY id;\n\
            INSERT INTO new (id) VALUES (3);\n\
            INSERT INTO new SELECT 1;\n\
            DROP TABLE old SYNC";
        let parsed = parse_known_write_shapes(script, "events", "history").unwrap();
        let texts: Vec<_> = parsed.iter().map(|shape| shape.invocable).collect();
        assert_eq!(
            texts,
            [
                "CREATE TABLE new (id UInt64) ENGINE = MergeTree ORDER BY id",
                "",
                "INSERT INTO new SELECT 1",
                "DROP TABLE old SYNC",
            ]
        );
    }

    #[test]
    fn refuses_the_entire_file_if_a_later_shape_is_unsupported_or_outside_scope() {
        let insert = "INSERT INTO new VALUES (3);";
        for suffix in [
            "DROP TABLE events.history",
            "RENAME TABLE new TO external.new",
            "INSERT INTO new SELECT * FROM input('v UInt8') FORMAT JSON",
            "ALTER TABLE new ADD COLUMN v String DEFAULT 'x'",
        ] {
            let script = format!("{insert}\n{suffix}");
            assert!(matches!(
                parse_known_write_shapes(&script, "events", "history"),
                Err(ShapeError::Drop { ordinal: 2, .. }
                    | ShapeError::Move { ordinal: 2, .. }
                    | ShapeError::Insert { ordinal: 2, .. }
                    | ShapeError::Unsupported { ordinal: 2, .. }
                    | ShapeError::Comment { ordinal: 2, .. })
            ));
        }
    }
}
