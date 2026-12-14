use serde::Deserialize;

use super::{
    bootstrap::{ProtocolUuid, RequestClass},
    response::ResponseError,
    scanner::{Scanner, TokenKind},
    transport::{BoundTransport, TransportError},
};

const GRANT_SQL: &str = "CHECK GRANT SHOW TABLES, SHOW COLUMNS ON __schemalane_lock";

const CATALOG_SQL: &str = "SELECT toString(serverUUID()) AS server_uuid, \
    toString(currentDatabase()) AS database_name, \
    (SELECT groupArray(toString(engine)) FROM system.databases \
        WHERE name = currentDatabase()) AS database_engines, \
    (SELECT groupArray([toString(engine), toString(engine_full), toString(uuid), toString(comment)]) \
        FROM system.tables WHERE database = currentDatabase() AND name = '__schemalane_lock') AS marker_objects, \
    (SELECT groupArray([toString(name), toString(type), toString(default_kind), toString(default_expression)]) \
        FROM system.columns WHERE database = currentDatabase() AND table = '__schemalane_lock') AS marker_columns, \
    (SELECT groupArray(toString(uuid)) FROM system.detached_tables \
        WHERE database = currentDatabase() AND table = '__schemalane_lock') AS detached_markers \
    FORMAT JSON";
const CATALOG_COLUMNS: &[(&str, &str)] = &[
    ("server_uuid", "String"),
    ("database_name", "String"),
    ("database_engines", "Array(String)"),
    ("marker_objects", "Array(Array(String))"),
    ("marker_columns", "Array(Array(String))"),
    ("detached_markers", "Array(String)"),
];

#[derive(PartialEq, Eq)]
pub(super) enum CatalogMarker {
    Absent,
    Owned {
        table_uuid: ProtocolUuid,
    },
    Busy {
        run_id: ProtocolUuid,
        table_uuid: ProtocolUuid,
    },
}

#[derive(Debug, thiserror::Error)]
pub(super) enum CatalogMarkerError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Response(#[from] ResponseError),
    #[error("ClickHouse marker requires table-level SHOW TABLES and SHOW COLUMNS privileges")]
    Visibility,
    #[error("ClickHouse marker catalog did not return exactly one snapshot")]
    Snapshot,
    #[error("ClickHouse marker catalog answered from another server")]
    WrongServer,
    #[error("ClickHouse marker catalog answered for another database")]
    WrongDatabase,
    #[error("ClickHouse marker requires one visible Atomic database")]
    NonAtomic,
    #[error("unexpected object at the reserved ClickHouse marker name")]
    Collision,
}

#[derive(Deserialize)]
struct ControlResult {
    result: u8,
}

#[derive(Deserialize)]
struct CreateDefinition {
    statement: String,
}

#[derive(Deserialize)]
struct CatalogSnapshot {
    server_uuid: String,
    database_name: String,
    database_engines: Vec<String>,
    marker_objects: Vec<[String; 4]>,
    marker_columns: Vec<[String; 4]>,
    detached_markers: Vec<String>,
}

/// Read catalog identity and marker shape through the checked control session.
/// An absent marker is a catalog observation. Acquisition still needs verified creation.
pub(super) async fn inspect_marker(
    bound: &mut BoundTransport<'_>,
) -> Result<CatalogMarker, CatalogMarkerError> {
    let control = bound.prepare_json_control(0)?;
    let (response, id) = control.send(GRANT_SQL).await?;
    let grants = response
        .completed()
        .read_rows::<ControlResult>(&id, &[("result", "UInt8")])?;
    if !matches!(grants.as_slice(), [ControlResult { result: 1 }]) {
        return Err(CatalogMarkerError::Visibility);
    }

    let control = bound.prepare_checked(RequestClass::Control, 0)?;
    let (response, id) = control.send(CATALOG_SQL).await?;
    let snapshots = response
        .completed()
        .read_rows::<CatalogSnapshot>(&id, CATALOG_COLUMNS)?;
    let [snapshot] = snapshots.as_slice() else {
        return Err(CatalogMarkerError::Snapshot);
    };
    let sessions = bound.verified_sessions()?;
    let marker = snapshot.classify(
        bound.database(),
        sessions.expected_server(),
        sessions.run_id(),
    )?;
    let qualified_name = qualified_marker(bound.database());
    let show = bound.prepare_show_create(0)?;
    let (response, id) = show
        .send(&format!("SHOW CREATE TABLE {qualified_name} FORMAT JSON"))
        .await?;
    let response = response.completed();

    if matches!(marker, CatalogMarker::Absent) {
        // The interpreter can fail before registering the response's query-ID header.
        // Only this one-shot probe can admit that early exception. A direct EXISTS
        // corroborates that 390 did not come from an attached storage metadata failure.
        if !response.reports_missing_definition(&id) {
            return Err(CatalogMarkerError::Collision);
        }
        let exists = bound.prepare_checked(RequestClass::Control, 0)?;
        let (response, id) = exists
            .send(&format!("EXISTS TABLE {qualified_name} FORMAT JSON"))
            .await?;
        let rows = response
            .completed()
            .read_rows::<ControlResult>(&id, &[("result", "UInt8")])?;
        if !matches!(rows.as_slice(), [ControlResult { result: 0 }]) {
            return Err(CatalogMarkerError::Collision);
        }
    } else {
        let definitions =
            response.read_rows::<CreateDefinition>(&id, &[("statement", "String")])?;
        let [definition] = definitions.as_slice() else {
            return Err(CatalogMarkerError::Snapshot);
        };
        let sessions = bound.verified_sessions()?;
        let (owner, table_uuid) = match &marker {
            CatalogMarker::Owned { table_uuid } => (sessions.run_id(), table_uuid),
            CatalogMarker::Busy { run_id, table_uuid } => (run_id, table_uuid),
            CatalogMarker::Absent => return Err(CatalogMarkerError::Collision),
        };
        let comment = format!(
            "'schemalane:v1:{}:{}'",
            owner.as_str(),
            sessions.expected_server().as_str(),
        );
        if !marker_definition_matches(
            &definition.statement,
            bound.database(),
            table_uuid,
            &comment,
        ) {
            return Err(CatalogMarkerError::Collision);
        }
    }
    Ok(marker)
}

pub(super) fn qualified_marker(database: &str) -> String {
    format!("{}.__schemalane_lock", backquoted(database))
}

pub(super) fn backquoted(identifier: &str) -> String {
    format!("`{}`", identifier.replace('\\', "\\\\").replace('`', "\\`"))
}

fn null_engine_full(engine_full: &str) -> bool {
    matches!(engine_full, "Null" | "Null()" | "`Null`" | "`Null`()")
}

fn marker_definition_matches(
    statement: &str,
    database: &str,
    table_uuid: &ProtocolUuid,
    comment: &str,
) -> bool {
    let uuid = format!("'{}'", table_uuid.as_str());
    let mut tokens = Scanner::new(statement);
    let mut next = || match tokens.next_token() {
        Ok(Some(token)) => Ok(Some((token.kind, &statement[token.range]))),
        Ok(None) => Ok(None),
        Err(_) => Err(()),
    };
    let identifier = |token, name: &str| match token {
        Ok(Some((TokenKind::Word, text))) => text == name,
        Ok(Some((TokenKind::QuotedIdentifier, text))) => text == backquoted(name),
        _ => false,
    };

    if next() != Ok(Some((TokenKind::Word, "CREATE")))
        || next() != Ok(Some((TokenKind::Word, "TABLE")))
        || !identifier(next(), database)
        || next() != Ok(Some((TokenKind::Symbol, ".")))
        || !identifier(next(), "__schemalane_lock")
        || next() != Ok(Some((TokenKind::Word, "UUID")))
        || next() != Ok(Some((TokenKind::StringLiteral, uuid.as_str())))
        || next() != Ok(Some((TokenKind::Symbol, "(")))
        || !identifier(next(), "marker")
    {
        return false;
    }

    for expected in [
        (TokenKind::Word, "UInt8"),
        (TokenKind::Symbol, ")"),
        (TokenKind::Word, "ENGINE"),
        (TokenKind::Symbol, "="),
    ] {
        if next() != Ok(Some(expected)) {
            return false;
        }
    }
    if !matches!(
        next(),
        Ok(Some(
            (TokenKind::Word, "Null") | (TokenKind::QuotedIdentifier, "`Null`")
        ))
    ) {
        return false;
    }
    let mut end = next();
    if end == Ok(Some((TokenKind::Symbol, "("))) {
        if next() != Ok(Some((TokenKind::Symbol, ")"))) {
            return false;
        }
        end = next();
    }
    end == Ok(Some((TokenKind::Word, "COMMENT")))
        && next() == Ok(Some((TokenKind::StringLiteral, comment)))
        && next() == Ok(None)
}

impl CatalogSnapshot {
    fn classify(
        &self,
        database: &str,
        expected_server: &ProtocolUuid,
        current_run: &ProtocolUuid,
    ) -> Result<CatalogMarker, CatalogMarkerError> {
        let server =
            ProtocolUuid::parse(&self.server_uuid).map_err(|_| CatalogMarkerError::WrongServer)?;
        if &server != expected_server {
            return Err(CatalogMarkerError::WrongServer);
        }
        if self.database_name != database {
            return Err(CatalogMarkerError::WrongDatabase);
        }
        if self.database_engines != ["Atomic"] {
            return Err(CatalogMarkerError::NonAtomic);
        }
        if !self.detached_markers.is_empty() {
            return Err(CatalogMarkerError::Collision);
        }
        if self.marker_objects.is_empty() && self.marker_columns.is_empty() {
            return Ok(CatalogMarker::Absent);
        }

        let [[engine, engine_full, uuid, comment]] = self.marker_objects.as_slice() else {
            return Err(CatalogMarkerError::Collision);
        };
        if engine != "Null"
            || !null_engine_full(engine_full)
            || self.marker_columns != [["marker", "UInt8", "", ""]]
        {
            return Err(CatalogMarkerError::Collision);
        }
        let table_uuid = ProtocolUuid::parse(uuid).map_err(|_| CatalogMarkerError::Collision)?;
        let mut fields = comment.split(':');
        let (Some("schemalane"), Some("v1"), Some(run_id), Some(server_uuid), None) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            return Err(CatalogMarkerError::Collision);
        };
        let owner = ProtocolUuid::parse(run_id).map_err(|_| CatalogMarkerError::Collision)?;
        let recorded_server =
            ProtocolUuid::parse(server_uuid).map_err(|_| CatalogMarkerError::Collision)?;
        if recorded_server != server {
            return Err(CatalogMarkerError::Collision);
        }
        if &owner == current_run {
            Ok(CatalogMarker::Owned { table_uuid })
        } else {
            Ok(CatalogMarker::Busy {
                run_id: owner,
                table_uuid,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CatalogMarker, CatalogMarkerError, CatalogSnapshot, ProtocolUuid};

    const SERVER: &str = "851b95f7-4867-40fc-8108-f8960f468233";
    const RUN: &str = "1460ab4f-3717-444a-aa0f-b02b6bfa87ff";
    const OTHER_RUN: &str = "b0a5482d-9040-422e-a497-44af54c67a13";
    const OBJECT: &str = "07fdfc78-cafa-47e0-91b3-2c493c8f6773";

    fn snapshot() -> CatalogSnapshot {
        CatalogSnapshot {
            server_uuid: SERVER.to_owned(),
            database_name: "events".to_owned(),
            database_engines: vec!["Atomic".to_owned()],
            marker_objects: vec![[
                "Null".to_owned(),
                "Null".to_owned(),
                OBJECT.to_owned(),
                format!("schemalane:v1:{RUN}:{SERVER}"),
            ]],
            marker_columns: vec![["marker", "UInt8", "", ""].map(str::to_owned)],
            detached_markers: Vec::new(),
        }
    }

    fn classify(snapshot: &CatalogSnapshot) -> Result<CatalogMarker, CatalogMarkerError> {
        snapshot.classify(
            "events",
            &ProtocolUuid::parse(SERVER).unwrap(),
            &ProtocolUuid::parse(RUN).unwrap(),
        )
    }

    #[test]
    fn marker_classification_is_scoped_to_the_verified_server_and_run() {
        let mut quoted = snapshot();
        quoted.marker_objects[0][1] = "`Null`".to_owned();
        assert!(matches!(classify(&quoted), Ok(CatalogMarker::Owned { .. })));

        let mut snapshot = snapshot();
        let CatalogMarker::Owned { table_uuid } = classify(&snapshot).unwrap() else {
            panic!("expected a marker owned by the current run");
        };
        assert!(table_uuid == ProtocolUuid::parse(OBJECT).unwrap());

        snapshot.marker_objects[0][3] = format!("schemalane:v1:{OTHER_RUN}:{SERVER}");
        let CatalogMarker::Busy { run_id, table_uuid } = classify(&snapshot).unwrap() else {
            panic!("expected a marker owned by the other run");
        };
        assert!(run_id == ProtocolUuid::parse(OTHER_RUN).unwrap());
        assert!(table_uuid == ProtocolUuid::parse(OBJECT).unwrap());

        snapshot.marker_objects.clear();
        assert!(matches!(
            classify(&snapshot),
            Err(CatalogMarkerError::Collision)
        ));
        snapshot.marker_columns.clear();
        assert!(matches!(classify(&snapshot), Ok(CatalogMarker::Absent)));
        snapshot.detached_markers.push(OBJECT.to_owned());
        assert!(matches!(
            classify(&snapshot),
            Err(CatalogMarkerError::Collision)
        ));
    }

    #[test]
    fn marker_classification_requires_complete_atomic_catalog_metadata() {
        let mut view = snapshot();
        view.marker_objects[0][0] = "View".to_owned();
        let mut wrong_comment = snapshot();
        wrong_comment.marker_objects[0][3] = format!("schemalane:v1:{RUN}:{OTHER_RUN}");
        let mut bad_uuid = snapshot();
        bad_uuid.marker_objects[0][2] = "00000000-0000-0000-0000-000000000000".to_owned();
        let mut duplicate = snapshot();
        duplicate
            .marker_objects
            .push(duplicate.marker_objects[0].clone());
        let mut bad_columns = snapshot();
        bad_columns.marker_columns[0][2] = "DEFAULT".to_owned();

        for invalid in [view, wrong_comment, bad_uuid, duplicate, bad_columns] {
            assert!(matches!(
                classify(&invalid),
                Err(CatalogMarkerError::Collision)
            ));
        }

        let mut wrong_root = snapshot();
        wrong_root.server_uuid = OTHER_RUN.to_owned();
        assert!(matches!(
            classify(&wrong_root),
            Err(CatalogMarkerError::WrongServer)
        ));
        let mut wrong_database = snapshot();
        wrong_database.database_name = "elsewhere".to_owned();
        assert!(matches!(
            classify(&wrong_database),
            Err(CatalogMarkerError::WrongDatabase)
        ));
        let mut replicated = snapshot();
        replicated.database_engines = vec!["Replicated".to_owned()];
        assert!(matches!(
            classify(&replicated),
            Err(CatalogMarkerError::NonAtomic)
        ));
    }
}
