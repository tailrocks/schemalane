use std::collections::HashMap;

use super::rename_policy::{MoveOperation, TableMove};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CatalogMoveName {
    /// The catalog proved this name is free, including any detached metadata.
    Vacant,
    /// The existing object's kind, layout and dependencies passed policy checks.
    Eligible,
    /// An object or its metadata makes the name unavailable to a migration.
    Blocked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MoveSide {
    Source,
    Destination,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MoveFailure {
    Unverified,
    Blocked,
    Missing,
    Occupied,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("catalog check for table move {pair} found {failure:?} at the {side:?}")]
pub(super) struct MoveCatalogError {
    pair: usize,
    side: MoveSide,
    failure: MoveFailure,
}

/// Predict which original objects occupy each name after the moves.
/// Values identify objects by their original name in that snapshot.
/// The snapshot and the eventual UUID readback belong to the same verified server.
/// Dependency conditions that can change with earlier pairs still need validation.
pub(super) fn predict_move_names<'a>(
    moves: &'a [TableMove<'_>],
    observations: &HashMap<&str, CatalogMoveName>,
) -> Result<HashMap<&'a str, Option<&'a str>>, MoveCatalogError> {
    let mut state = HashMap::new();
    for (index, table_move) in moves.iter().enumerate() {
        let pair = index + 1;
        let source_name = table_move.source.as_ref();
        let destination_name = table_move.destination.as_ref();
        let get = |name: &'a str, side| {
            if let Some(&original_name) = state.get(name) {
                return Ok(original_name);
            }
            let failure = match observations.get(name) {
                Some(CatalogMoveName::Vacant) => return Ok(None),
                Some(CatalogMoveName::Eligible) => return Ok(Some(name)),
                Some(CatalogMoveName::Blocked) => MoveFailure::Blocked,
                None => MoveFailure::Unverified,
            };
            Err(MoveCatalogError {
                pair,
                side,
                failure,
            })
        };
        let source = get(source_name, MoveSide::Source)?;
        let destination = get(destination_name, MoveSide::Destination)?;

        let (next_source, next_destination) = match (table_move.operation, source, destination) {
            (MoveOperation::RenameIfExists, None, _) => (source, destination),
            (MoveOperation::Exchange, Some(_), Some(_)) => (destination, source),
            (_, None, _) => {
                return Err(MoveCatalogError {
                    pair,
                    side: MoveSide::Source,
                    failure: MoveFailure::Missing,
                });
            }
            (MoveOperation::Exchange, Some(_), None) => {
                return Err(MoveCatalogError {
                    pair,
                    side: MoveSide::Destination,
                    failure: MoveFailure::Missing,
                });
            }
            (_, Some(_), None) => (None, source),
            (_, Some(_), Some(_)) => {
                return Err(MoveCatalogError {
                    pair,
                    side: MoveSide::Destination,
                    failure: MoveFailure::Occupied,
                });
            }
        };
        state.insert(source_name, next_source);
        state.insert(destination_name, next_destination);
    }
    Ok(state)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{CatalogMoveName, MoveCatalogError, MoveFailure, MoveSide, predict_move_names};
    use crate::clickhouse::rename_policy::check_rename_syntax;

    #[test]
    fn rename_chain_preserves_object_identity_and_original_snapshot() {
        let sql = "RENAME TABLE first TO temp, second TO first, temp TO second";
        let moves = check_rename_syntax(sql, "events", "custom_history").unwrap();
        let observations = HashMap::from([
            ("first", CatalogMoveName::Eligible),
            ("second", CatalogMoveName::Eligible),
            ("temp", CatalogMoveName::Vacant),
        ]);
        assert_eq!(
            predict_move_names(&moves, &observations).unwrap(),
            HashMap::from([
                ("first", Some("second")),
                ("second", Some("first")),
                ("temp", None)
            ])
        );
        assert_eq!(observations["second"], CatalogMoveName::Eligible);
    }

    #[test]
    fn exchange_pairs_see_each_earlier_swap() {
        let sql = "EXCHANGE TABLES first AND second, second AND third";
        let moves = check_rename_syntax(sql, "events", "custom_history").unwrap();
        let observations = HashMap::from([
            ("first", CatalogMoveName::Eligible),
            ("second", CatalogMoveName::Eligible),
            ("third", CatalogMoveName::Eligible),
        ]);
        assert_eq!(
            predict_move_names(&moves, &observations).unwrap(),
            HashMap::from([
                ("first", Some("second")),
                ("second", Some("third")),
                ("third", Some("first")),
            ])
        );
    }

    #[test]
    fn if_exists_skips_a_missing_source_without_moving_an_existing_destination() {
        let sql = "RENAME TABLE first TO moved, IF EXISTS first TO keep";
        let moves = check_rename_syntax(sql, "events", "custom_history").unwrap();
        let observations = HashMap::from([
            ("first", CatalogMoveName::Eligible),
            ("moved", CatalogMoveName::Vacant),
            ("keep", CatalogMoveName::Eligible),
        ]);
        assert_eq!(
            predict_move_names(&moves, &observations).unwrap(),
            HashMap::from([
                ("first", None),
                ("moved", Some("first")),
                ("keep", Some("keep"))
            ])
        );
    }

    #[test]
    fn rejects_present_unverified_or_blocked_destinations_before_any_move() {
        let sql = "RENAME TABLE first TO moved, other TO final";
        let moves = check_rename_syntax(sql, "events", "custom_history").unwrap();
        let mut observations = HashMap::from([
            ("first", CatalogMoveName::Eligible),
            ("moved", CatalogMoveName::Vacant),
            ("other", CatalogMoveName::Eligible),
        ]);
        for (observation, failure) in [
            (None, MoveFailure::Unverified),
            (Some(CatalogMoveName::Blocked), MoveFailure::Blocked),
            (Some(CatalogMoveName::Eligible), MoveFailure::Occupied),
        ] {
            if let Some(observation) = observation {
                observations.insert("final", observation);
            }
            assert_eq!(
                predict_move_names(&moves, &observations),
                Err(MoveCatalogError {
                    pair: 2,
                    side: MoveSide::Destination,
                    failure
                })
            );
        }
    }

    #[test]
    fn reports_the_relevant_missing_side_and_does_not_skip_blocked_names() {
        for (sql, source, destination, side, failure) in [
            (
                "RENAME TABLE t TO u",
                CatalogMoveName::Vacant,
                CatalogMoveName::Vacant,
                MoveSide::Source,
                MoveFailure::Missing,
            ),
            (
                "EXCHANGE TABLES t AND u",
                CatalogMoveName::Eligible,
                CatalogMoveName::Vacant,
                MoveSide::Destination,
                MoveFailure::Missing,
            ),
            (
                "RENAME TABLE IF EXISTS t TO u",
                CatalogMoveName::Vacant,
                CatalogMoveName::Blocked,
                MoveSide::Destination,
                MoveFailure::Blocked,
            ),
            (
                "RENAME TABLE IF EXISTS t TO u",
                CatalogMoveName::Blocked,
                CatalogMoveName::Vacant,
                MoveSide::Source,
                MoveFailure::Blocked,
            ),
        ] {
            let moves = check_rename_syntax(sql, "events", "custom_history").unwrap();
            let observations = HashMap::from([("t", source), ("u", destination)]);
            assert_eq!(
                predict_move_names(&moves, &observations),
                Err(MoveCatalogError {
                    pair: 1,
                    side,
                    failure
                })
            );
        }
    }
}
