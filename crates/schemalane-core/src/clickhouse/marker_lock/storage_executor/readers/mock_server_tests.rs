//! The preflight reads that only the Docker suite reached before, run against the scripted
//! mock server of the transport tests.

use std::{collections::BTreeSet, time::Duration};

use tokio::{io::AsyncWriteExt, net::TcpStream, sync::oneshot, task::JoinHandle};

use super::{HeldMarker, ProtocolUuid};
use crate::{
    SchemalaneError,
    clickhouse::transport::{
        HttpTransport,
        tests::{
            EXPECTED_UUID, Listener, accept, keepalive_transport, read_request, request_parameters,
            run, send_ok, serve_bootstrap,
        },
    },
};

const STATEMENT: &str = "ALTER TABLE t DELETE WHERE x = 1";
const POOL_SQL: &[u8] = b"SELECT toString(value) AS value FROM system.metrics \
    WHERE metric = 'BackgroundMergesAndMutationsPoolSize' FORMAT JSON";
/// The first control request after bootstrap has this query ID suffix and ordinal 1.
const FIRST_CONTROL: &str = "-c3";

/// What the scripted server does with the one request it expects.
enum Reply {
    Body(String),
    Exception(u32),
    Drop,
}

fn rows(values: &[&str]) -> Reply {
    let data: Vec<_> = values
        .iter()
        .map(|value| serde_json::json!({ "value": value }))
        .collect();
    Reply::Body(
        serde_json::json!({
            "meta": [{"name": "value", "type": "String"}],
            "rows": data.len(),
            "data": data,
        })
        .to_string(),
    )
}

async fn respond(mut socket: TcpStream, id: &str, reply: Reply) {
    match reply {
        Reply::Body(body) => send_ok(&mut socket, id, &body).await,
        Reply::Exception(code) => {
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: {id}\r\nX-ClickHouse-Exception-Code: {code}\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
        }
        Reply::Drop => drop(socket),
    }
}

/// A held marker whose server runs `script` after bootstrap.
async fn held_marker<Fut>(
    script: impl FnOnce(Listener, String) -> Fut + Send + 'static,
) -> (HeldMarker<'static>, JoinHandle<()>)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let listener = Listener::bind().await;
    let transport: HttpTransport<'static> = keepalive_transport(&listener);
    let server = tokio::spawn(async move {
        let [_, control] = serve_bootstrap(&listener, 5).await;
        script(listener, control).await;
    });
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let marker = HeldMarker {
        cleanup_started: false,
        bound,
        table_uuid: ProtocolUuid::parse(EXPECTED_UUID).unwrap(),
    };
    (marker, server)
}

async fn finish(server: JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

/// Take the control request that a check sends, through the keepalive rules of `accept`.
async fn expect_control(listener: &Listener, control: &str, sql: &[u8]) -> (TcpStream, String) {
    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    let query_id = parameters["query_id"].to_string();
    assert!(query_id.ends_with(FIRST_CONTROL), "{query_id}");
    assert_eq!(body, sql);
    (socket, query_id)
}

/// Serve `reply` to the one request `sql` that a check sends, then require silence.
async fn serve_one(listener: Listener, control: String, sql: Vec<u8>, reply: Reply) {
    let (socket, id) = expect_control(&listener, &control, &sql).await;
    respond(socket, &id, reply).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(250), accept(&listener))
            .await
            .is_err(),
        "the check sent a second request"
    );
}

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Admitted,
    Refused,
    Failed,
}

fn outcome(result: Result<(), SchemalaneError>) -> Outcome {
    match result {
        Ok(()) => Outcome::Admitted,
        Err(SchemalaneError::Validation(_)) => Outcome::Refused,
        Err(SchemalaneError::ClickHouse(_)) => Outcome::Failed,
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

#[test]
fn the_syntax_preflight_asks_the_server_to_explain_exactly_the_statement() {
    run(async {
        let cases = [
            (Reply::Body("Query\n".into()), Outcome::Admitted),
            // Code 62 is the server's syntax error; the statement is the migration's fault.
            (Reply::Exception(62), Outcome::Refused),
            // Any other exception is the server's or the grant's fault, not a syntax verdict.
            (Reply::Exception(497), Outcome::Failed),
            (Reply::Drop, Outcome::Failed),
        ];
        for (reply, expected) in cases {
            let (mut marker, server) = held_marker(move |listener, control| {
                serve_one(
                    listener,
                    control,
                    format!("EXPLAIN AST {STATEMENT}").into_bytes(),
                    reply,
                )
            })
            .await;
            let result = marker.check_statement_syntax(STATEMENT, 1).await;
            if let Err(SchemalaneError::Validation(message)) = &result {
                assert!(message.contains("migration statement 1"), "{message}");
            }
            assert_eq!(outcome(result), expected);
            finish(server).await;
        }
    });
}

#[test]
fn the_mutation_pool_check_admits_up_to_the_reported_limit_only() {
    run(async {
        let cases = [
            (8, rows(&["8"]), Outcome::Admitted),
            (1, rows(&["8"]), Outcome::Admitted),
            (9, rows(&["8"]), Outcome::Refused),
            // No limit reported, an ambiguous report and an unreadable report all refuse.
            (1, rows(&[]), Outcome::Refused),
            (1, rows(&["8", "8"]), Outcome::Refused),
            (1, rows(&["many"]), Outcome::Refused),
            (1, rows(&["-1"]), Outcome::Refused),
            (1, rows(&[""]), Outcome::Refused),
            // A server that withholds the metric refuses; a lost connection is an error.
            (1, Reply::Exception(497), Outcome::Refused),
            (1, Reply::Drop, Outcome::Failed),
        ];
        for (entries, reply, expected) in cases {
            let (mut marker, server) = held_marker(move |listener, control| {
                serve_one(listener, control, POOL_SQL.to_vec(), reply)
            })
            .await;
            let result = marker.check_mutation_pool(Some(entries), 1).await;
            assert_eq!(outcome(result), expected, "{entries} entries");
            finish(server).await;
        }
    });
}

#[test]
fn a_zero_or_absent_mutation_pool_setting_sends_no_request() {
    run(async {
        for entries in [Some(0), None] {
            let (mut marker, server) = held_marker(|listener, _| async move {
                assert!(
                    tokio::time::timeout(Duration::from_millis(250), listener.accept())
                        .await
                        .is_err(),
                    "the check sent a request"
                );
            })
            .await;
            marker.check_mutation_pool(entries, 1).await.unwrap();
            finish(server).await;
        }
    });
}

fn catalog_rows(objects: &[(&str, &str, &str)]) -> String {
    let data: Vec<_> = objects
        .iter()
        .map(|(name, engine, definition)| {
            serde_json::json!({
                "database": "events",
                "name": name,
                "engine": engine,
                "identity": EXPECTED_UUID,
                "definition": definition,
                "dependencies_database": [],
                "dependencies_table": [],
                "loading_dependencies_database": [],
                "loading_dependencies_table": [],
            })
        })
        .collect();
    serde_json::json!({
        "meta": [
            {"name": "database", "type": "String"},
            {"name": "name", "type": "String"},
            {"name": "engine", "type": "String"},
            {"name": "identity", "type": "String"},
            {"name": "definition", "type": "String"},
            {"name": "dependencies_database", "type": "Array(String)"},
            {"name": "dependencies_table", "type": "Array(String)"},
            {"name": "loading_dependencies_database", "type": "Array(String)"},
            {"name": "loading_dependencies_table", "type": "Array(String)"},
        ],
        "rows": data.len(),
        "data": data,
    })
    .to_string()
}

async fn serve_read_source_queries(
    listener: Listener,
    control: String,
    objects: Vec<(&'static str, &'static str, &'static str)>,
    mut done: oneshot::Receiver<()>,
) {
    let grant_ok = serde_json::json!({
        "meta": [{"name": "result", "type": "UInt8"}],
        "rows": 1,
        "data": [{"result": 1}],
    })
    .to_string();
    let empty_policies = serde_json::json!({
        "meta": [{"name": "CREATE ROW POLICIES ON system.*", "type": "String"}],
        "rows": 0,
        "data": [],
    })
    .to_string();
    let columns_ok = serde_json::json!({
        "meta": [
            {"name": "name", "type": "String"},
            {"name": "default_kind", "type": "String"},
            {"name": "default_expression", "type": "String"},
        ],
        "rows": 2,
        "data": [
            {"name": "id", "default_kind": "", "default_expression": ""},
            {"name": "v", "default_kind": "", "default_expression": ""},
        ],
    })
    .to_string();
    let tables = catalog_rows(&objects);

    loop {
        let accepted = tokio::select! {
            _ = &mut done => break,
            accepted = accept(&listener) => accepted,
        };
        let (mut socket, _) = accepted;
        let (headers, body) = read_request(&mut socket).await;
        let parameters = request_parameters(&headers);
        assert_eq!(parameters["session_id"], control);
        assert_eq!(parameters["session_check"], "1");
        let query_id = parameters["query_id"].to_string();
        let sql = std::str::from_utf8(&body).unwrap();
        let response = if sql.starts_with("CHECK GRANT ") {
            &grant_ok
        } else if sql == "SHOW CREATE ROW POLICIES ON system.*" {
            &empty_policies
        } else if sql.contains("FROM system.tables") {
            &tables
        } else if sql.contains("FROM system.columns") {
            &columns_ok
        } else {
            panic!("unexpected query {sql}");
        };
        send_ok(&mut socket, &query_id, response).await;
    }
}

#[test]
fn dictionary_attribute_defaults_validate_dictionary_and_join_reads() {
    run(async {
        let local_dict_def = "CREATE DICTIONARY `events`.`local_dict` (id UInt64, v UInt64) \
                              PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) \
                              LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())";
        let catalog = vec![
            (
                "src",
                "MergeTree",
                "CREATE TABLE `events`.`src` (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id",
            ),
            ("local_dict", "Dictionary", local_dict_def),
        ];

        for (sql, expected) in [
            (
                "CREATE DICTIONARY `events`.`d` (id UInt64, v String DEFAULT 'x') PRIMARY KEY id \
                 SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
                Outcome::Admitted,
            ),
            (
                "CREATE DICTIONARY `events`.`d` (id UInt64, v UInt64 DEFAULT dictGetUInt64('outside.secret', 'v', id)) \
                 PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
                Outcome::Refused,
            ),
            (
                "CREATE DICTIONARY `events`.`d` (id UInt64, v UInt64 DEFAULT dictGetUInt64('secret', 'v', id)) \
                 PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
                Outcome::Refused,
            ),
            (
                "CREATE DICTIONARY `events`.`d` (id UInt64, v UInt64 DEFAULT joinGet('outside.j', 'v', id)) \
                 PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
                Outcome::Refused,
            ),
            (
                "CREATE DICTIONARY `events`.`d` (id UInt64, v UInt64 DEFAULT dictGetUInt64('events.local_dict', 'v', id)) \
                 PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'events' TABLE 'src')) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())",
                Outcome::Admitted,
            ),
        ] {
            let (done_tx, done_rx) = oneshot::channel();
            let objects = catalog.clone();
            let (mut marker, server) = held_marker(move |listener, control| {
                serve_read_source_queries(listener, control, objects, done_rx)
            })
            .await;
            let result = marker
                .check_read_sources(sql, "history", 1, &BTreeSet::new())
                .await;
            let _ = done_tx.send(());
            assert_eq!(outcome(result), expected, "{sql}");
            finish(server).await;
        }
    });
}
