use std::{
    borrow::Cow,
    collections::HashMap,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::Builder,
};

use super::{HttpResponse, HttpTransport, TransportError, WorkSession};
use crate::CancelToken;
use crate::clickhouse::{
    bootstrap::{PreparedRequest, ProtocolUuid, RequestClass},
    target::{ClickHouseTarget, ClickHouseTargetError},
};
use tokio_rustls::rustls::pki_types::CertificateDer;

const BOOTSTRAP_PATH: &str = "/?database=events&query_id=test";
pub(in crate::clickhouse) const EXPECTED_UUID: &str = "d4ce9cb6-988a-4771-82d0-df1d0fa7b59f";

pub(in crate::clickhouse) fn run(test: impl Future<Output = ()>) {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(test);
}

pub(in crate::clickhouse) async fn read_request(
    socket: &mut (impl AsyncRead + Unpin),
) -> (String, Vec<u8>) {
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        assert!(headers.len() < 4_096);
        headers.push(socket.read_u8().await.unwrap());
    }
    let headers = String::from_utf8(headers).unwrap();
    let length = headers
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await.unwrap();
    (headers, body)
}

async fn round_trip(reply: &'static [u8], max_body: usize) -> Result<HttpResponse, TransportError> {
    let listener = Listener::bind().await;
    let input = format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port()
    );
    let target = ClickHouseTarget::parse(&input).unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(max_body).unwrap(),
    )
    .unwrap();
    let request = PreparedRequest {
        request_target: BOOTSTRAP_PATH.to_owned(),
        query_id: "test".to_owned(),
    };

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let (headers, body) = read_request(&mut socket).await;
        assert!(headers.starts_with(&format!("POST {BOOTSTRAP_PATH} HTTP/1.1\r\n")));
        assert!(!headers.to_ascii_lowercase().contains("\r\nauthorization:"));
        assert!(headers.contains("\r\nconnection: close\r\n"));
        assert_eq!(body, b"SELECT 1");
        socket.write_all(reply).await.unwrap();
        socket.shutdown().await.unwrap();
    });
    let response = transport.post(&request, "SELECT 1").await;
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
    response
}

#[test]
fn plaintext_loopback_credentials_never_reach_a_rogue_listener() {
    run(async {
        let listener = Listener::bind().await;
        let input = format!(
            "clickhouse+http://user:password@localhost:{}/events",
            listener.local_addr().unwrap().port()
        );
        let error = ClickHouseTarget::parse(&input).unwrap_err();
        assert_eq!(error, ClickHouseTargetError::InvalidScheme);
        assert!(!error.to_string().contains("password"));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), accept(&listener))
                .await
                .is_err(),
            "credential rejection opened a bootstrap connection"
        );
    });
}

#[test]
fn direct_loopback_post_requires_an_explicit_final_frame() {
    run(async {
        let response = round_trip(
            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: test\r\n\r\n",
            32,
        )
        .await
        .unwrap();
        response.completed().acknowledge_write("test").unwrap();

        let response = round_trip(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-ClickHouse-Query-Id: test\r\n\r\n0\r\n\r\n",
            32,
        )
        .await
        .unwrap();
        response.completed().acknowledge_write("test").unwrap();

        for reply in [
            b"HTTP/1.1 200 OK\r\nConnection: close\r\nX-ClickHouse-Query-Id: test\r\n\r\n".as_slice(),
            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\nX-ClickHouse-Query-Id: test\r\n\r\n0\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: test\r\n\r\n",
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: test\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nX-ClickHouse-Query-Id: test\r\n\r\nabc",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-ClickHouse-Query-Id: test\r\n\r\n3\r\nabc\r\n",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: X-ClickHouse-Exception-Code\r\nX-ClickHouse-Query-Id: test\r\n\r\n0\r\nX-ClickHouse-Exception-Code: 42\r\n\r\n",
        ] {
            assert!(round_trip(reply, 32).await.is_err());
        }
    });
}

#[test]
fn refuses_duplicate_identity_headers_and_oversize_bodies() {
    run(async {
        assert!(matches!(
            round_trip(
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: test\r\nx-clickhouse-query-id: test\r\n\r\n",
                32
            )
            .await,
            Err(TransportError::AmbiguousResponse)
        ));
        assert!(matches!(
            round_trip(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-ClickHouse-Query-Id: test\r\n\r\n5\r\n12345\r\n0\r\n\r\n",
                4
            )
            .await,
            Err(TransportError::BodyLimit)
        ));
    });
}

fn grant_response(result: u8) -> String {
    serde_json::json!({
        "meta": [{"name": "result", "type": "UInt8"}],
        "rows": 1,
        "data": [{"result": result}],
    })
    .to_string()
}

pub(in crate::clickhouse) fn request_parameters(
    headers: &str,
) -> HashMap<Cow<'_, str>, Cow<'_, str>> {
    let target = headers.lines().next().unwrap().split(' ').nth(1).unwrap();
    let query = target.strip_prefix("/?").unwrap();
    url::form_urlencoded::parse(query.as_bytes()).collect()
}

pub(in crate::clickhouse) async fn serve_bootstrap(
    listener: &Listener,
    idle_seconds: u32,
) -> [String; 2] {
    serve_bootstrap_in_database(listener, idle_seconds, "events").await
}

async fn serve_bootstrap_in_database(
    listener: &Listener,
    idle_seconds: u32,
    database: &str,
) -> [String; 2] {
    let database_json = serde_json::to_string(database).unwrap();
    // Bootstrap posts the control session first, so the work session starts freshest.
    let mut observed_ids = [String::new(), String::new()];
    for (slot, sequence) in [(1, 2), (0, 1)] {
        let id = &mut observed_ids[slot];
        let (mut socket, _) = listener.accept().await.unwrap();
        let (headers, request_body) = read_request(&mut socket).await;
        assert!(request_body.starts_with(b"SELECT "));
        let parameters = request_parameters(&headers);
        assert_eq!(parameters["database"], database);
        assert_eq!(parameters["session_timeout"], idle_seconds.to_string());
        assert_eq!(parameters["ignore_drop_queries_probability"], "0");
        assert_eq!(parameters["data_type_default_nullable"], "0");
        assert_eq!(parameters["apply_mutations_on_fly"], "0");
        assert_eq!(parameters["apply_patch_parts"], "1");
        assert_eq!(parameters["apply_deleted_mask"], "1");
        assert_eq!(parameters["implicit_table_at_top_level"], "");
        assert_eq!(parameters["deduplicate_insert"], "disable");
        assert_eq!(parameters["deduplicate_insert_select"], "disable");
        assert_eq!(parameters["empty_result_for_aggregation_by_empty_set"], "0");
        assert!(!parameters.contains_key("session_check"));
        let session_id = parameters["session_id"].as_ref();
        assert!(ProtocolUuid::parse(session_id).is_ok());
        session_id.clone_into(id);
        let query_id = parameters["query_id"].as_ref();
        assert!(query_id.ends_with(&format!("-c{sequence}")));
        let body = format!(
            r#"{{"meta":[{{"name":"server_version","type":"String"}},{{"name":"server_uuid","type":"String"}},{{"name":"database_name","type":"String"}},{{"name":"filter_value","type":"String"}},{{"name":"filter_readonly","type":"UInt8"}}],"rows":1,"data":[{{"server_version":"26.8.3.1","server_uuid":"{EXPECTED_UUID}","database_name":{database_json},"filter_value":"","filter_readonly":1}}]}}"#
        );
        let progress = if parameters
            .get("send_progress_in_http_headers")
            .is_some_and(|value| value == "0")
        {
            String::new()
        } else {
            "X-ClickHouse-Progress: {}\r\n".repeat(151)
        };
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nX-ClickHouse-Query-Id: {query_id}\r\n{progress}\r\n{body}",
            body.len()
        );
        socket.write_all(reply.as_bytes()).await.unwrap();
        socket.shutdown().await.unwrap();
    }
    assert_ne!(observed_ids[0], observed_ids[1]);
    observed_ids
}

#[test]
fn bootstraps_two_distinct_server_sessions_through_direct_http() {
    run(async {
        let listener = Listener::bind().await;
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+https://localhost:{}/events",
            listener.local_addr().unwrap().port()
        ))
        .unwrap();
        let transport = HttpTransport::new(
            &target,
            Duration::from_secs(3),
            Duration::from_secs(1),
            NonZeroUsize::new(4_096).unwrap(),
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let [work, _] = serve_bootstrap(&listener, 5).await;
            let (mut socket, _) = accept(&listener).await;
            let (headers, body) = read_request(&mut socket).await;
            let parameters = request_parameters(&headers);
            let query_id = &parameters["query_id"];
            assert_eq!(body, b"SELECT 1");
            assert_eq!(&parameters["session_id"], &work);
            assert_eq!(parameters["send_progress_in_http_headers"], "0");
            assert_eq!(parameters["session_check"], "1");
            assert!(query_id.ends_with("-w1"));
            socket
                .write_all(format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: {query_id}\r\n\r\n"
                ).as_bytes())
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
        });

        let mut bound = transport
            .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
            .await
            .unwrap();
        let work = bound.prepare_checked(RequestClass::Work, 1).unwrap();
        let observed_id = work.query_id().to_owned();
        let (response, query_id) = work.send("SELECT 1").await.unwrap();
        assert_eq!(observed_id, query_id);
        response.completed().acknowledge_write(&query_id).unwrap();
        tokio::time::timeout(Duration::from_secs(4), server)
            .await
            .unwrap()
            .unwrap();
    });
}

#[test]
fn a_lost_session_stops_work_and_control_without_reconnecting() {
    run(async {
        let listener = Listener::bind().await;
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+https://localhost:{}/events",
            listener.local_addr().unwrap().port()
        ))
        .unwrap();
        let transport = HttpTransport::new(
            &target,
            Duration::from_secs(3),
            Duration::from_secs(1),
            NonZeroUsize::new(4_096).unwrap(),
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let [_, control] = serve_bootstrap(&listener, 5).await;
            let (mut socket, _) = accept(&listener).await;
            let (headers, body) = read_request(&mut socket).await;
            let parameters = request_parameters(&headers);
            assert_eq!(body, b"SELECT 1");
            assert_eq!(&parameters["session_id"], &control);
            assert_eq!(parameters["session_check"], "1");
            assert!(parameters["query_id"].ends_with("-c3"));
            socket
                .write_all(b"HTTP/1.1 500 Internal Server Error\r\nTransfer-Encoding: chunked\r\nX-ClickHouse-Exception-Code: 372\r\n\r\nA\r\nnot found!\r\n0\r\n\r\n")
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(250), accept(&listener))
                    .await
                    .is_err()
            );
        });
        let mut bound = transport
            .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
            .await
            .unwrap();
        let control = bound.prepare_checked(RequestClass::Control, 1).unwrap();
        assert!(matches!(
            control.send("SELECT 1").await,
            Err(TransportError::SessionLost)
        ));
        for class in [RequestClass::Work, RequestClass::Control] {
            assert!(matches!(
                bound.prepare_checked(class, 1),
                Err(TransportError::SessionLost)
            ));
        }
        tokio::time::timeout(Duration::from_secs(4), server)
            .await
            .unwrap()
            .unwrap();
    });
}

/// Read one raw request, check its session, class and SQL, and return its query ID.
async fn expect_request(
    listener: &Listener,
    session: &str,
    class_suffix: &str,
    sql: &[u8],
) -> (tokio::net::TcpStream, String) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], session);
    assert_eq!(parameters["session_check"], "1");
    let query_id = parameters["query_id"].to_string();
    assert!(query_id.ends_with(class_suffix), "{query_id}");
    assert_eq!(body, sql);
    (socket, query_id)
}

#[test]
fn a_completed_control_request_touches_an_idle_work_session_and_surfaces_its_expiry() {
    run(async {
        let listener = Listener::bind().await;
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+https://localhost:{}/events",
            listener.local_addr().unwrap().port()
        ))
        .unwrap();
        let transport = HttpTransport::new(
            &target,
            Duration::from_secs(3),
            Duration::from_secs(1),
            NonZeroUsize::new(4_096).unwrap(),
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let [work, control] = serve_bootstrap(&listener, 5).await;
            let (mut socket, id) = expect_request(&listener, &work, "-w1", b"SELECT 1").await;
            send_ok(&mut socket, &id, "").await;
            // The work request touches the session itself, so a control request
            // right after it is followed by exactly one keepalive.
            let (mut socket, id) = expect_request(&listener, &control, "-c3", b"SELECT 1").await;
            send_ok(&mut socket, &id, "").await;
            let (mut socket, id) = expect_request(&listener, &work, "-k1", KEEPALIVE_SQL).await;
            send_ok(&mut socket, &id, &grant_response(1)).await;
            let (mut socket, id) = expect_request(&listener, &control, "-c4", b"SELECT 1").await;
            send_ok(&mut socket, &id, "").await;
            let (mut socket, _) = expect_request(&listener, &work, "-k2", KEEPALIVE_SQL).await;
            socket
                .write_all(b"HTTP/1.1 500 Internal Server Error\r\nTransfer-Encoding: chunked\r\nX-ClickHouse-Exception-Code: 372\r\n\r\nA\r\nnot found!\r\n0\r\n\r\n")
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
        });
        let mut bound = transport
            .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
            .await
            .unwrap();
        let work = bound.prepare_checked(RequestClass::Work, 1).unwrap();
        work.send("SELECT 1").await.unwrap();
        for (ordinal, expired) in [(2, false), (3, true)] {
            let control = bound
                .prepare_checked(RequestClass::Control, ordinal)
                .unwrap();
            let sent = control.send("SELECT 1").await;
            if expired {
                assert!(matches!(sent, Err(TransportError::SessionLost)));
            } else {
                sent.unwrap();
            }
        }
        for class in [RequestClass::Work, RequestClass::Control] {
            assert!(matches!(
                bound.prepare_checked(class, 4),
                Err(TransportError::SessionLost)
            ));
        }
        tokio::time::timeout(Duration::from_secs(4), server)
            .await
            .unwrap()
            .unwrap();
    });
}

#[test]
fn control_requests_leave_a_busy_work_session_alone() {
    run(async {
        let listener = Listener::bind().await;
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+https://localhost:{}/events",
            listener.local_addr().unwrap().port()
        ))
        .unwrap();
        let transport = HttpTransport::new(
            &target,
            Duration::from_secs(3),
            Duration::from_secs(1),
            NonZeroUsize::new(4_096).unwrap(),
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let [work, control] = serve_bootstrap(&listener, 5).await;
            // The work request is cut off, so its query may still hold the session.
            let (socket, _) = expect_request(&listener, &work, "-w1", b"SELECT 1").await;
            drop(socket);
            let (mut socket, id) = expect_request(&listener, &control, "-c3", b"SELECT 1").await;
            send_ok(&mut socket, &id, "").await;
            assert!(
                tokio::time::timeout(Duration::from_millis(250), listener.accept())
                    .await
                    .is_err(),
                "a keepalive collided with a possibly running work query"
            );
        });
        let mut bound = transport
            .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
            .await
            .unwrap();
        let work = bound.prepare_checked(RequestClass::Work, 1).unwrap();
        assert!(work.send("SELECT 1").await.is_err());
        let control = bound.prepare_checked(RequestClass::Control, 2).unwrap();
        control.send("SELECT 1").await.unwrap();
        tokio::time::timeout(Duration::from_secs(4), server)
            .await
            .unwrap()
            .unwrap();
    });
}

pub(in crate::clickhouse) fn keepalive_transport(listener: &Listener) -> HttpTransport<'static> {
    let target = Box::leak(Box::new(
        ClickHouseTarget::parse(&format!(
            "clickhouse+https://localhost:{}/events",
            listener.local_addr().unwrap().port()
        ))
        .unwrap(),
    ));
    HttpTransport::new(
        target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap()
}

#[test]
fn an_empty_settlement_poll_frees_the_work_session_for_keepalives_again() {
    run(async {
        // The cut-off work request and the settlement requests leave control requests
        // untouched, which is what this script checks for.
        let listener = Listener::bind().await.lenient();
        let transport = keepalive_transport(&listener);
        let server = tokio::spawn(async move {
            let [work, control] = serve_bootstrap(&listener, 5).await;
            let (socket, _) = expect_request(&listener, &work, "-w1", b"SELECT 1").await;
            drop(socket);
            // Settlement kills the query and polls its processes.
            let (mut socket, _) = accept(&listener).await;
            let (headers, body) = read_request(&mut socket).await;
            let parameters = request_parameters(&headers);
            assert!(body.starts_with(b"KILL QUERY WHERE query_id = 'schemalane-"));
            send_ok(&mut socket, &parameters["query_id"], "").await;
            serve_system_policy_probe(&listener, &control, 4, PolicyProbe::Empty).await;
            let (mut socket, _) = accept(&listener).await;
            let (headers, body) = read_request(&mut socket).await;
            let parameters = request_parameters(&headers);
            assert!(
                body.starts_with(b"SELECT toString(count()) AS active_work FROM system.processes ")
            );
            let empty = r#"{"meta":[{"name":"active_work","type":"String"}],"rows":1,"data":[{"active_work":"0"}]}"#;
            send_ok(&mut socket, &parameters["query_id"], empty).await;
            assert_eq!(
                listener.keepalives(),
                0,
                "a keepalive collided with the possibly running work query"
            );
            // The poll found no work, so the next control request is touched again.
            let (mut socket, id) = expect_request(&listener, &control, "-c6", b"SELECT 1").await;
            send_ok(&mut socket, &id, "").await;
            let (mut socket, id) = expect_request(&listener, &work, "-k1", KEEPALIVE_SQL).await;
            send_ok(&mut socket, &id, &grant_response(1)).await;
        });
        let mut bound = transport
            .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
            .await
            .unwrap();
        let work = bound.prepare_checked(RequestClass::Work, 1).unwrap();
        let work_id = work.query_id().to_owned();
        assert!(work.send("SELECT 1").await.is_err());
        bound
            .cancel_and_observe_empty_work(&work_id, 1)
            .await
            .unwrap();
        let control = bound.prepare_checked(RequestClass::Control, 2).unwrap();
        control.send("SELECT 1").await.unwrap();
        tokio::time::timeout(Duration::from_secs(4), server)
            .await
            .unwrap()
            .unwrap();
    });
}

#[test]
fn a_keepalive_failure_other_than_session_loss_fails_the_control_request() {
    for failure in [
        // The session is locked by a query that still runs.
        Some(&b"HTTP/1.1 500 Internal Server Error\r\nTransfer-Encoding: chunked\r\nX-ClickHouse-Exception-Code: 373\r\n\r\nA\r\nlocked it!\r\n0\r\n\r\n"[..]),
        // The connection drops before any response.
        None,
    ] {
        run(async move {
            let listener = Listener::bind().await;
            let transport = keepalive_transport(&listener);
            let server = tokio::spawn(async move {
                let [_, control] = serve_bootstrap(&listener, 5).await;
                let (mut socket, id) =
                    expect_request(&listener, &control, "-c3", b"SELECT 1").await;
                send_ok(&mut socket, &id, "").await;
                let work = expect_request_work(&listener).await;
                let (mut socket, _) = work;
                if let Some(response) = failure {
                    socket.write_all(response).await.unwrap();
                    socket.shutdown().await.unwrap();
                }
            });
            let mut bound = transport
                .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
                .await
                .unwrap();
            let control = bound.prepare_checked(RequestClass::Control, 1).unwrap();
            let sent = control.send("SELECT 1").await;
            assert!(
                matches!(&sent, Err(error) if !matches!(error, TransportError::SessionLost)),
                "{:?}",
                sent.map(|_| ())
            );
            // Only a lost session ends the run, so the session stays usable.
            assert!(bound.prepare_checked(RequestClass::Control, 2).is_ok());
            tokio::time::timeout(Duration::from_secs(4), server)
                .await
                .unwrap()
                .unwrap();
        });
    }
}

/// Take the keepalive that follows a completed control request, without answering it.
async fn expect_request_work(listener: &Listener) -> (tokio::net::TcpStream, String) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert!(is_keepalive_id(&parameters["query_id"]));
    assert_eq!(body, KEEPALIVE_SQL);
    (socket, parameters["query_id"].to_string())
}

#[test]
fn https_handshake_failure_never_sends_plaintext_or_retries() {
    run(async {
        let listener = Listener::bind().await;
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+https://user:password@127.0.0.1:{}/events",
            listener.local_addr().unwrap().port()
        ))
        .unwrap();
        let transport = HttpTransport::new_with_root_certificates(
            &target,
            Duration::from_secs(3),
            Duration::from_secs(1),
            NonZeroUsize::new(1024).unwrap(),
            &[CertificateDer::from(
                include_bytes!("fixtures/local-test-ca.der").as_slice(),
            )],
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(socket.read_u8().await.unwrap(), 0x16);
            socket.shutdown().await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(250), accept(&listener))
                    .await
                    .is_err()
            );
        });
        let request = PreparedRequest {
            request_target: BOOTSTRAP_PATH.to_owned(),
            query_id: "test".to_owned(),
        };
        let response = transport.post(&request, "SELECT 1").await;
        assert!(matches!(
            response,
            Err(TransportError::Tls | TransportError::Connect)
        ));
        tokio::time::timeout(Duration::from_secs(4), server)
            .await
            .unwrap()
            .unwrap();
    });
}

#[test]
fn a_stalled_response_times_out_and_closes_its_only_connection() {
    run(async {
        let listener = Listener::bind().await;
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+https://localhost:{}/events",
            listener.local_addr().unwrap().port()
        ))
        .unwrap();
        let transport = HttpTransport::new(
            &target,
            Duration::from_secs(1),
            Duration::from_secs(1),
            NonZeroUsize::new(1024).unwrap(),
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = accept(&listener).await;
            let (_, body) = read_request(&mut socket).await;
            assert_eq!(body, b"SELECT 1");
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nX-ClickHouse-Query-Id: test\r\n\r\nabc",
                )
                .await
                .unwrap();
            let mut input = [0; 1];
            let closed = tokio::time::timeout(Duration::from_secs(3), socket.read(&mut input))
                .await
                .expect("the client must close the stalled connection");
            assert!(
                matches!(closed, Ok(0))
                    || closed
                        .is_err_and(|error| error.kind() == std::io::ErrorKind::ConnectionReset)
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(250), accept(&listener))
                    .await
                    .is_err()
            );
        });
        let request = PreparedRequest {
            request_target: BOOTSTRAP_PATH.to_owned(),
            query_id: "test".to_owned(),
        };
        assert!(matches!(
            transport.post(&request, "SELECT 1").await,
            Err(TransportError::Timeout)
        ));
        tokio::time::timeout(Duration::from_secs(4), server)
            .await
            .unwrap()
            .unwrap();
    });
}

#[derive(Clone, Copy)]
enum WorkEnd {
    TimedOut,
    Cancelled,
}

async fn control_recovers_work(end: WorkEnd) {
    let listener = Listener::bind().await.lenient();
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(1),
        Duration::from_secs(1),
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap();
    let (started, on_started) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let [work_session, control_session] = serve_bootstrap(&listener, 3).await;
        let (mut work_socket, _) = accept(&listener).await;
        let (headers, body) = read_request(&mut work_socket).await;
        let parameters = request_parameters(&headers);
        assert_eq!(body, b"SELECT 1");
        assert_eq!(&parameters["session_id"], &work_session);
        assert_eq!(parameters["session_check"], "1");
        let work_id = &parameters["query_id"];
        assert!(work_id.ends_with("-w1"));
        work_socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nX-ClickHouse-Query-Id: {work_id}\r\n\r\nabc"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let _ = started.send(());
        let mut buffer = [0; 1];
        let closed = tokio::time::timeout(Duration::from_secs(3), work_socket.read(&mut buffer))
            .await
            .expect("work socket must close before recovery");
        assert!(
            matches!(closed, Ok(0))
                || closed.is_err_and(|error| error.kind() == std::io::ErrorKind::ConnectionReset)
        );

        let (mut control_socket, _) = accept(&listener).await;
        let (headers, body) = read_request(&mut control_socket).await;
        let parameters = request_parameters(&headers);
        assert_eq!(&parameters["session_id"], &control_session);
        assert_eq!(parameters["session_check"], "1");
        let control_id = &parameters["query_id"];
        assert!(control_id.ends_with("-c3"));
        assert_eq!(
            body,
            format!("KILL QUERY WHERE query_id = '{work_id}' SYNC").as_bytes()
        );
        let killed = format!("finished\t{work_id}\tdefault\tSELECT 1\n");
        control_socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nX-ClickHouse-Query-Id: {control_id}\r\n\r\n{killed}",
                    killed.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        control_socket.shutdown().await.unwrap();

        serve_system_policy_probe(&listener, &control_session, 4, PolicyProbe::Empty).await;
        let prefix = work_id.strip_suffix('1').unwrap();
        for (sequence, count) in [(5, 1), (6, 0)] {
            let (mut socket, _) = accept(&listener).await;
            let (headers, query) = read_request(&mut socket).await;
            let parameters = request_parameters(&headers);
            let query_id = &parameters["query_id"];
            assert_eq!(&parameters["session_id"], &control_session);
            assert_eq!(parameters["session_check"], "1");
            assert!(query_id.ends_with(&format!("-c{sequence}")));
            assert_eq!(
                query,
                format!(
                    "SELECT toString(count()) AS active_work FROM system.processes WHERE startsWith(query_id, '{prefix}') FORMAT JSON"
                )
                .as_bytes()
            );
            let body = if count == 0
                && parameters
                    .get("empty_result_for_aggregation_by_empty_set")
                    .is_none_or(|pin| pin != "0")
            {
                r#"{"meta":[{"name":"active_work","type":"String"}],"rows":0,"data":[]}"#.to_owned()
            } else {
                format!(
                    r#"{{"meta":[{{"name":"active_work","type":"String"}}],"rows":1,"data":[{{"active_work":"{count}"}}]}}"#
                )
            };
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nX-ClickHouse-Query-Id: {query_id}\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(250), accept(&listener))
                .await
                .is_err()
        );
    });

    let mut bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let work = bound.prepare_checked(RequestClass::Work, 1).unwrap();
    let work_id = work.query_id().to_owned();
    let send_work = work.send("SELECT 1");
    match end {
        WorkEnd::TimedOut => {
            assert!(matches!(send_work.await, Err(TransportError::Timeout)));
        }
        WorkEnd::Cancelled => {
            match futures_util::future::select(Box::pin(send_work), Box::pin(on_started)).await {
                futures_util::future::Either::Right((signal, in_flight)) => {
                    signal.unwrap();
                    drop(in_flight);
                }
                futures_util::future::Either::Left(_) => {
                    panic!("work returned before cancellation")
                }
            }
        }
    }
    assert!(matches!(
        bound
            .cancel_and_observe_empty_work("unissued-query-id", 1)
            .await,
        Err(TransportError::UnknownWorkQuery)
    ));
    bound
        .cancel_and_observe_empty_work(&work_id, 1)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn control_kills_the_prepared_work_id_after_a_timeout() {
    run(control_recovers_work(WorkEnd::TimedOut));
}

#[test]
fn control_kills_the_prepared_work_id_after_cancellation() {
    run(control_recovers_work(WorkEnd::Cancelled));
}

#[test]
fn process_counts_must_be_canonical_unsigned_decimal() {
    for invalid in [
        "",
        "+0",
        "-0",
        "00",
        "01",
        " 0",
        "0 ",
        "1e0",
        "18446744073709551616",
    ] {
        assert!(matches!(
            super::parse_process_count(invalid),
            Err(TransportError::InvalidProcessCount)
        ));
    }
    assert_eq!(super::parse_process_count("0").unwrap(), 0);
    assert_eq!(
        super::parse_process_count("18446744073709551615").unwrap(),
        u64::MAX
    );
}

#[derive(Clone, Copy)]
enum ControlScenario {
    StalledKill,
    StalledPoll,
    SlowKill,
}

pub(in crate::clickhouse) async fn send_ok(
    socket: &mut tokio::net::TcpStream,
    query_id: &str,
    body: &str,
) {
    socket
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nX-ClickHouse-Query-Id: {query_id}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    socket.shutdown().await.unwrap();
}

/// A scripted server socket. Its script ends with the last request it describes, but
/// the client still sends one keepalive after a final control request, and no script can
/// describe it without the control call returning first. Dropping the listener hands it
/// to a task that answers that straggler and anything after it until it stays quiet.
pub(in crate::clickhouse) struct Listener {
    socket: Option<TcpListener>,
    tracker: Arc<KeepaliveTracker>,
}

/// What `accept` expects of the keepalives that scripts do not describe: exactly one
/// follows each completed control request, and none follows anything else.
#[derive(Default)]
struct KeepaliveTracker {
    answered: AtomicUsize,
    /// A control request has completed and its keepalive has not arrived yet.
    owed: AtomicBool,
    /// Control requests may complete without a keepalive: the script fails or cuts off
    /// requests, or a work request may still hold the work session.
    lenient: AtomicBool,
    /// The client only observes, so no keepalive is ever expected.
    read_only: AtomicBool,
}

enum Arrival {
    Keepalive,
    Request { control: bool },
}

impl KeepaliveTracker {
    fn record(&self, arrival: &Arrival) {
        match arrival {
            Arrival::Keepalive => {
                assert!(
                    !self.read_only.load(Ordering::SeqCst),
                    "a read-only observation sent a keepalive"
                );
                assert!(
                    self.owed.swap(false, Ordering::SeqCst),
                    "unexpected keepalive: no completed control request precedes it"
                );
                self.answered.fetch_add(1, Ordering::SeqCst);
            }
            Arrival::Request { control } => {
                assert!(
                    !self.owed.swap(*control, Ordering::SeqCst)
                        || self.lenient.load(Ordering::SeqCst)
                        || self.read_only.load(Ordering::SeqCst),
                    "a completed control request was not followed by a keepalive"
                );
            }
        }
    }
}

impl Listener {
    pub(in crate::clickhouse) async fn bind() -> Self {
        Self {
            socket: Some(TcpListener::bind("127.0.0.1:0").await.unwrap()),
            tracker: Arc::default(),
        }
    }

    /// The work-session keepalives that `accept` has answered so far.
    fn keepalives(&self) -> usize {
        self.tracker.answered.load(Ordering::SeqCst)
    }

    /// Control requests may complete without a keepalive in this script, because it fails
    /// or cuts off requests. A keepalive must still follow a control request.
    fn lenient(self) -> Self {
        self.tracker.lenient.store(true, Ordering::SeqCst);
        self
    }

    /// The client only observes, so any keepalive fails the script.
    fn read_only(self) -> Self {
        self.tracker.read_only.store(true, Ordering::SeqCst);
        self
    }
}

impl std::ops::Deref for Listener {
    type Target = TcpListener;

    fn deref(&self) -> &TcpListener {
        self.socket.as_ref().unwrap()
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        if let (Some(listener), Ok(runtime)) =
            (self.socket.take(), tokio::runtime::Handle::try_current())
        {
            let tracker = Arc::clone(&self.tracker);
            runtime.spawn(async move {
                while tokio::time::timeout(
                    Duration::from_millis(500),
                    accept_tracked(&listener, &tracker),
                )
                .await
                .is_ok()
                {}
            });
        }
    }
}

/// Accept the next scripted request. Every completed control request is followed by
/// a work-session keepalive, so scripts answer those here and describe only the
/// requests that carry the migration. A keepalive anywhere else, or a missing one,
/// fails the script. Tests of the keepalive itself accept raw.
pub(in crate::clickhouse) async fn accept(
    listener: &Listener,
) -> (tokio::net::TcpStream, std::net::SocketAddr) {
    accept_tracked(listener, &listener.tracker).await
}

async fn accept_tracked(
    listener: &TcpListener,
    tracker: &KeepaliveTracker,
) -> (tokio::net::TcpStream, std::net::SocketAddr) {
    loop {
        let (socket, peer) = listener.accept().await.unwrap();
        // A script's idle-check deadline may cancel this future. Answer in a task
        // of its own so that a keepalive never loses its reply to that cancellation.
        let (socket, arrival) = tokio::spawn(answer_keepalive(socket)).await.unwrap();
        tracker.record(&arrival);
        if let Some(socket) = socket {
            return (socket, peer);
        }
    }
}

/// Answer a keepalive and return `None` for its socket, or give back any other
/// connection untouched.
async fn answer_keepalive(
    mut socket: tokio::net::TcpStream,
) -> (Option<tokio::net::TcpStream>, Arrival) {
    let mut head = [0; 2_048];
    let query_id = loop {
        let read = socket.peek(&mut head).await.unwrap();
        let text = String::from_utf8_lossy(&head[..read]);
        if let Some((id, _)) = text
            .split_once("query_id=")
            .and_then(|(_, rest)| rest.split_once(['&', ' ']))
        {
            break id.to_owned();
        }
        if read == 0 || text.contains("\r\n") {
            return (Some(socket), Arrival::Request { control: false });
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    };
    if !is_keepalive_id(&query_id) {
        let control = is_sequence_id(&query_id, "-c");
        return (Some(socket), Arrival::Request { control });
    }
    let (_, sql) = read_request(&mut socket).await;
    assert_eq!(sql, KEEPALIVE_SQL);
    send_ok(&mut socket, &query_id, &grant_response(1)).await;
    (None, Arrival::Keepalive)
}

const KEEPALIVE_SQL: &[u8] = b"SELECT toUInt8(1) AS result FORMAT JSON";

fn is_keepalive_id(query_id: &str) -> bool {
    is_sequence_id(query_id, "-k")
}

fn is_sequence_id(query_id: &str, class: &str) -> bool {
    query_id
        .rsplit_once(class)
        .is_some_and(|(_, sequence)| sequence.parse::<u64>().is_ok())
}

#[derive(Clone, Copy)]
enum PolicyProbe {
    Empty,
    TablePolicy,
    DatabasePolicy,
    AccessDenied,
    InvalidMetadata,
    Stalled,
}

async fn serve_system_policy_probe(
    listener: &Listener,
    control: &str,
    sequence: u32,
    probe: PolicyProbe,
) {
    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["output_format"], "JSON");
    let query_id = &parameters["query_id"];
    assert!(query_id.ends_with(&format!("-c{sequence}")));
    assert_eq!(body, b"SHOW CREATE ROW POLICIES ON system.*");
    if matches!(probe, PolicyProbe::Stalled) {
        expect_marker_socket_closed(&mut socket).await;
        return;
    }
    if matches!(probe, PolicyProbe::AccessDenied) {
        socket
            .write_all(
                b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nX-ClickHouse-Exception-Code: 497\r\n\r\n",
            )
            .await
            .unwrap();
        socket.shutdown().await.unwrap();
        return;
    }
    let column = "CREATE ROW POLICIES ON system.*";
    let data = match probe {
        PolicyProbe::TablePolicy => serde_json::json!([
            {(column): "CREATE ROW POLICY conceal ON system.processes AS RESTRICTIVE FOR SELECT USING 0 TO ALL"}
        ]),
        PolicyProbe::DatabasePolicy => serde_json::json!([
            {(column): "CREATE ROW POLICY conceal_all ON system.* AS RESTRICTIVE FOR SELECT USING 0 TO ALL"}
        ]),
        _ => serde_json::json!([]),
    };
    let meta_name = if matches!(probe, PolicyProbe::InvalidMetadata) {
        "name"
    } else {
        column
    };
    let result = serde_json::json!({
        "meta": [{"name": meta_name, "type": "String"}],
        "rows": data.as_array().unwrap().len(),
        "data": data,
    });
    send_ok(&mut socket, query_id, &result.to_string()).await;
}

async fn control_with_budget(scenario: ControlScenario) {
    use tokio::time::{Instant, sleep};

    let listener = Listener::bind().await.lenient();
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let request_timeout = if matches!(scenario, ControlScenario::SlowKill) {
        Duration::from_millis(300)
    } else {
        Duration::from_secs(3)
    };
    let cancellation_timeout = Duration::from_secs(1);
    let idle_seconds =
        u32::try_from((request_timeout + cancellation_timeout).as_secs() + 1).unwrap();
    let transport = HttpTransport::new(
        &target,
        request_timeout,
        cancellation_timeout,
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap();

    let server = tokio::spawn(async move {
        let [_, control_session] = serve_bootstrap(&listener, idle_seconds).await;
        let (mut socket, _) = accept(&listener).await;
        let (headers, body) = read_request(&mut socket).await;
        let parameters = request_parameters(&headers);
        assert_eq!(parameters["session_check"], "1");
        assert_eq!(&parameters["session_id"], &control_session);
        assert!(body.starts_with(b"KILL QUERY WHERE query_id = 'schemalane-"));
        if !matches!(scenario, ControlScenario::StalledKill) {
            sleep(Duration::from_millis(650)).await;
            send_ok(&mut socket, &parameters["query_id"], "").await;
            serve_system_policy_probe(&listener, &control_session, 4, PolicyProbe::Empty).await;
            (socket, _) = accept(&listener).await;
            let (headers, body) = read_request(&mut socket).await;
            let parameters = request_parameters(&headers);
            assert_eq!(parameters["session_check"], "1");
            assert_eq!(&parameters["session_id"], &control_session);
            assert_eq!(parameters["empty_result_for_aggregation_by_empty_set"], "0");
            assert!(
                body.starts_with(b"SELECT toString(count()) AS active_work FROM system.processes ")
            );
            if matches!(scenario, ControlScenario::SlowKill) {
                let result = r#"{"meta":[{"name":"active_work","type":"String"}],"rows":1,"data":[{"active_work":"0"}]}"#;
                send_ok(&mut socket, &parameters["query_id"], result).await;
                return;
            }
        }

        let mut input = [0; 1];
        let closed = tokio::time::timeout(Duration::from_secs(2), socket.read(&mut input))
            .await
            .expect("control socket must close at the shared deadline");
        assert!(
            matches!(closed, Ok(0))
                || closed.is_err_and(|error| error.kind() == std::io::ErrorKind::ConnectionReset)
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(100), accept(&listener))
                .await
                .is_err()
        );
    });

    let mut bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let work_id = bound
        .prepare_checked(RequestClass::Work, 1)
        .unwrap()
        .query_id()
        .to_owned();
    // The work request is out and unanswered, so the work session is busy.
    bound.work_session = WorkSession::Busy;
    let start = Instant::now();
    let result = bound.cancel_and_observe_empty_work(&work_id, 1).await;
    if matches!(scenario, ControlScenario::SlowKill) {
        result.unwrap();
    } else {
        assert!(matches!(result, Err(TransportError::CancellationTimeout)));
        assert!(start.elapsed() < Duration::from_millis(1_400));
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn cancellation_deadline_closes_a_stalled_kill() {
    run(control_with_budget(ControlScenario::StalledKill));
}

#[test]
fn the_process_poll_uses_the_remaining_cancellation_budget() {
    run(control_with_budget(ControlScenario::StalledPoll));
}

#[test]
fn cancellation_can_outlast_the_ordinary_request_timeout() {
    run(control_with_budget(ControlScenario::SlowKill));
}

#[derive(Clone, Copy)]
enum MarkerScenario {
    Absent,
    Owned,
    Foreign,
    ForeignReplacement,
    ChangedOwned,
    QuotedDatabase,
    FormattingPinForbidden,
    HiddenObject,
    HiddenColumn,
    HiddenDetached,
    ReportedDetached,
    UnexpectedException,
    WrongExceptionQueryId,
    ReplacedMarker,
    MissingDefinitionForAttachedTable,
}

async fn marker_catalog_with_grant(granted: u8, scenario: MarkerScenario) {
    use crate::clickhouse::{
        marker_catalog::{CatalogMarker, CatalogMarkerError, inspect_marker},
        response::ResponseError,
    };
    let listener = Listener::bind().await;
    let (database, database_path, quoted_database) = match scenario {
        MarkerScenario::QuotedDatabase | MarkerScenario::FormattingPinForbidden => {
            ("tick` db", "tick%60%20db", r"`tick\` db`")
        }
        _ => ("events", "events", "`events`"),
    };
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/{database_path}",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap();

    let server = tokio::spawn(async move {
        let script = async {
            let [_, control] = serve_bootstrap_in_database(&listener, 5, database).await;
            serve_marker_grant(&listener, &control, granted, 3).await;

            if granted != 1 {
                assert!(
                    tokio::time::timeout(Duration::from_millis(100), accept(&listener))
                        .await
                        .is_err()
                );
                return;
            }

            let comment = serve_marker_catalog(&listener, &control, database, scenario, 4).await;

            if matches!(scenario, MarkerScenario::ReportedDetached) {
                return;
            }

            serve_marker_definition(&listener, &control, quoted_database, &comment, scenario, 5)
                .await;
        };
        script.await;
    });

    let mut bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let result = inspect_marker(&mut bound).await;
    if granted == 1 {
        match scenario {
            MarkerScenario::Absent => assert!(matches!(result, Ok(CatalogMarker::Absent))),
            MarkerScenario::Owned | MarkerScenario::QuotedDatabase => {
                assert!(matches!(result, Ok(CatalogMarker::Owned { .. })));
            }
            MarkerScenario::FormattingPinForbidden => {
                assert!(matches!(
                    result,
                    Err(CatalogMarkerError::Response(ResponseError::Unexpected {
                        status: 500
                    }))
                ));
            }
            _ => assert!(matches!(result, Err(CatalogMarkerError::Collision))),
        }
    } else {
        assert!(matches!(result, Err(CatalogMarkerError::Visibility)));
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

const OTHER_MARKER_RUN: &str = "07fdfc78-cafa-47e0-91b3-2c493c8f6773";
const NEW_MARKER_UUID: &str = "795d1180-e51c-4d1a-8396-eb181f34bf63";
const CHANGES_UUID: &str = "1428f61a-d3ab-443c-ac75-f1a7c74455fc";

fn observed_marker_uuid(scenario: MarkerScenario) -> &'static str {
    match scenario {
        MarkerScenario::ChangedOwned | MarkerScenario::ForeignReplacement => NEW_MARKER_UUID,
        _ => EXPECTED_UUID,
    }
}

async fn serve_marker_catalog(
    listener: &Listener,
    control: &str,
    database: &str,
    scenario: MarkerScenario,
    sequence: u32,
) -> String {
    use serde_json::json;

    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["session_id"], control);
    let query_id = &parameters["query_id"];
    let suffix = format!("-c{sequence}");
    let sql = std::str::from_utf8(&body).unwrap();
    assert!(sql.starts_with("SELECT toString(serverUUID())"));
    assert!(sql.contains("system.databases"));
    assert!(sql.contains("system.tables"));
    assert!(sql.contains("system.columns"));
    assert!(sql.contains("system.detached_tables"));
    let run_id = query_id
        .strip_prefix("schemalane-")
        .unwrap()
        .strip_suffix(&suffix)
        .unwrap();
    let run_id = if matches!(
        scenario,
        MarkerScenario::Foreign | MarkerScenario::ForeignReplacement
    ) {
        OTHER_MARKER_RUN
    } else {
        run_id
    };
    let comment = format!("schemalane:v1:{run_id}:{EXPECTED_UUID}");
    let table_uuid = observed_marker_uuid(scenario);
    let (objects, columns) = match scenario {
        MarkerScenario::Owned
        | MarkerScenario::Foreign
        | MarkerScenario::ForeignReplacement
        | MarkerScenario::ChangedOwned
        | MarkerScenario::QuotedDatabase
        | MarkerScenario::FormattingPinForbidden
        | MarkerScenario::HiddenColumn
        | MarkerScenario::ReplacedMarker => (
            json!([["Null", "Null", table_uuid, &comment]]),
            json!([["marker", "UInt8", "", ""]]),
        ),
        _ => (json!([]), json!([])),
    };
    let detached = if matches!(scenario, MarkerScenario::ReportedDetached) {
        json!([EXPECTED_UUID])
    } else {
        json!([])
    };
    let result = json!({
        "meta": [
            {"name": "server_uuid", "type": "String"},
            {"name": "database_name", "type": "String"},
            {"name": "database_engines", "type": "Array(String)"},
            {"name": "marker_objects", "type": "Array(Array(String))"},
            {"name": "marker_columns", "type": "Array(Array(String))"},
            {"name": "detached_markers", "type": "Array(String)"},
        ],
        "rows": 1,
        "data": [{
            "server_uuid": EXPECTED_UUID,
            "database_name": database,
            "database_engines": ["Atomic"],
            "marker_objects": objects,
            "marker_columns": columns,
            "detached_markers": detached,
        }],
    });
    send_ok(&mut socket, query_id, &result.to_string()).await;

    comment
}

async fn serve_marker_grant(listener: &Listener, control: &str, granted: u8, sequence: u32) {
    use serde_json::json;

    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["session_id"], control);
    let query_id = &parameters["query_id"];
    assert_eq!(parameters["output_format"], "JSON");
    assert!(query_id.ends_with(&format!("-c{sequence}")));
    assert_eq!(
        body,
        b"CHECK GRANT SHOW TABLES, SHOW COLUMNS ON __schemalane_lock"
    );
    let result = json!({
        "meta": [{"name": "result", "type": "UInt8"}],
        "rows": 1,
        "data": [{"result": granted}],
    });
    send_ok(&mut socket, query_id, &result.to_string()).await;
}

async fn serve_marker_definition(
    listener: &Listener,
    control: &str,
    quoted_database: &str,
    comment: &str,
    scenario: MarkerScenario,
    sequence: u32,
) {
    use serde_json::json;

    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["session_id"], control);
    assert_eq!(
        parameters["show_table_uuid_in_table_create_query_if_not_nil"],
        "1"
    );
    assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
    assert_eq!(
        body,
        format!("SHOW CREATE TABLE {quoted_database}.__schemalane_lock FORMAT JSON").as_bytes()
    );
    let quoting_style = parameters
        .get("show_create_query_identifier_quoting_style")
        .map_or("DoubleQuotes", Cow::as_ref);
    if matches!(scenario, MarkerScenario::FormattingPinForbidden) {
        assert_eq!(quoting_style, "Backticks");
        // HTTP settings errors precede the result callback that echoes the query ID.
        socket
            .write_all(
                b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nX-ClickHouse-Exception-Code: 452\r\n\r\n",
            )
            .await
            .unwrap();
        socket.shutdown().await.unwrap();
        return;
    }
    match scenario {
        MarkerScenario::Absent
        | MarkerScenario::UnexpectedException
        | MarkerScenario::WrongExceptionQueryId
        | MarkerScenario::MissingDefinitionForAttachedTable => {
            send_marker_absence(listener, socket, control, scenario, sequence + 1).await;
        }
        _ => {
            let extra = if matches!(scenario, MarkerScenario::HiddenColumn) {
                ", `hidden` String"
            } else {
                ""
            };
            let table_uuid = if matches!(scenario, MarkerScenario::ReplacedMarker) {
                NEW_MARKER_UUID
            } else {
                observed_marker_uuid(scenario)
            };
            let rendered_database = if matches!(scenario, MarkerScenario::QuotedDatabase)
                && quoting_style == "DoubleQuotes"
            {
                "\"tick` db\""
            } else {
                quoted_database
            };
            let result = json!({
                "meta": [{"name": "statement", "type": "String"}],
                "rows": 1,
                "data": [{
                    "statement": format!(
                        "CREATE TABLE {rendered_database}.__schemalane_lock UUID '{table_uuid}' (\n    `marker` UInt8{extra}\n)\nENGINE = Null\nCOMMENT '{comment}'"
                    ),
                }],
            });
            send_ok(&mut socket, &parameters["query_id"], &result.to_string()).await;
        }
    }
}

async fn send_marker_absence(
    listener: &Listener,
    mut socket: tokio::net::TcpStream,
    control: &str,
    scenario: MarkerScenario,
    sequence: u32,
) {
    use serde_json::json;

    let code = if matches!(scenario, MarkerScenario::UnexpectedException) {
        "452"
    } else {
        "390"
    };
    let echo = if matches!(scenario, MarkerScenario::WrongExceptionQueryId) {
        "X-ClickHouse-Query-Id: wrong-query\r\n"
    } else {
        ""
    };
    socket
        .write_all(
            format!(
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nX-ClickHouse-Exception-Code: {code}\r\n{echo}\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    socket.shutdown().await.unwrap();

    if matches!(
        scenario,
        MarkerScenario::UnexpectedException | MarkerScenario::WrongExceptionQueryId
    ) {
        return;
    }
    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["session_id"], control);
    assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
    assert_eq!(body, b"EXISTS TABLE `events`.__schemalane_lock FORMAT JSON");
    let exists = u8::from(matches!(
        scenario,
        MarkerScenario::MissingDefinitionForAttachedTable
    ));
    let result = json!({
        "meta": [{"name": "result", "type": "UInt8"}],
        "rows": 1,
        "data": [{"result": exists}],
    });
    send_ok(&mut socket, &parameters["query_id"], &result.to_string()).await;
}

#[test]
fn marker_catalog_reads_use_the_verified_control_session() {
    run(async {
        marker_catalog_with_grant(1, MarkerScenario::Absent).await;
        marker_catalog_with_grant(1, MarkerScenario::Owned).await;
    });
}

#[test]
fn marker_catalog_denies_missing_or_malformed_visibility_proof() {
    run(async {
        marker_catalog_with_grant(0, MarkerScenario::Absent).await;
        marker_catalog_with_grant(2, MarkerScenario::Absent).await;
    });
}

#[test]
fn direct_marker_metadata_rejects_row_policy_filtered_objects_and_columns() {
    run(async {
        for scenario in [
            MarkerScenario::HiddenObject,
            MarkerScenario::HiddenColumn,
            MarkerScenario::HiddenDetached,
            MarkerScenario::ReportedDetached,
            MarkerScenario::ReplacedMarker,
        ] {
            marker_catalog_with_grant(1, scenario).await;
        }
    });
}

#[test]
fn marker_absence_requires_the_specific_exception_and_a_direct_negative_lookup() {
    run(async {
        for scenario in [
            MarkerScenario::UnexpectedException,
            MarkerScenario::WrongExceptionQueryId,
            MarkerScenario::MissingDefinitionForAttachedTable,
        ] {
            marker_catalog_with_grant(1, scenario).await;
        }
    });
}

#[test]
fn marker_show_create_overrides_the_profiles_quoting_style_or_fails_closed() {
    run(async {
        marker_catalog_with_grant(1, MarkerScenario::QuotedDatabase).await;
        marker_catalog_with_grant(1, MarkerScenario::FormattingPinForbidden).await;
    });
}

#[derive(Clone, Copy)]
enum AcquisitionScenario {
    Confirmed,
    AlreadyUsedSessions,
    LostAcknowledgement,
    TimedOut,
    Cancelled,
    CancelledDuringSettlement,
    CancelledPreflightRead,
    CancelledVerificationRead,
    StalledSettlement,
    Unobserved,
    ConfirmedMissing,
    ForeignBeforeCreate,
    ForeignAfterUncertainCreate,
    Rejected,
}

async fn serve_marker_observation(
    listener: &Listener,
    control: &str,
    scenario: MarkerScenario,
    first_sequence: u32,
) {
    serve_marker_grant(listener, control, 1, first_sequence).await;
    let comment =
        serve_marker_catalog(listener, control, "events", scenario, first_sequence + 1).await;
    serve_marker_definition(
        listener,
        control,
        "`events`",
        &comment,
        scenario,
        first_sequence + 2,
    )
    .await;
}

async fn serve_marker_create(
    listener: &Listener,
    work: &str,
    scenario: AcquisitionScenario,
    cancel: &CancelToken,
) -> String {
    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], work);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["create_if_not_exists"], "0");
    assert_eq!(parameters["fsync_metadata"], "1");
    assert_eq!(parameters["data_type_default_nullable"], "0");
    let query_id = &parameters["query_id"];
    let run_id = query_id
        .strip_prefix("schemalane-")
        .unwrap()
        .strip_suffix("-w1")
        .unwrap();
    assert!(ProtocolUuid::parse(run_id).is_ok());
    assert_eq!(
        body,
        format!(
            "CREATE TABLE `events`.__schemalane_lock (marker UInt8) ENGINE = Null COMMENT 'schemalane:v1:{run_id}:{EXPECTED_UUID}'"
        )
        .as_bytes()
    );
    match scenario {
        AcquisitionScenario::Confirmed
        | AcquisitionScenario::ConfirmedMissing
        | AcquisitionScenario::CancelledVerificationRead => {
            send_ok(&mut socket, query_id, "").await;
        }
        AcquisitionScenario::Rejected => {
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: {query_id}\r\nX-ClickHouse-Exception-Code: 57\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
        }
        AcquisitionScenario::Cancelled => {
            cancel.cancel();
            expect_marker_socket_closed(&mut socket).await;
        }
        AcquisitionScenario::TimedOut => {
            expect_marker_socket_closed(&mut socket).await;
        }
        _ => socket.shutdown().await.unwrap(),
    }
    query_id.to_string()
}

async fn expect_marker_socket_closed(socket: &mut tokio::net::TcpStream) {
    let mut input = [0; 1];
    let closed = tokio::time::timeout(Duration::from_secs(2), socket.read(&mut input))
        .await
        .expect("marker request must close on deadline or cancellation");
    assert!(
        matches!(closed, Ok(0))
            || closed.is_err_and(|error| error.kind() == std::io::ErrorKind::ConnectionReset)
    );
}

async fn serve_marker_settlement(
    listener: &Listener,
    control: &str,
    work_id: &str,
    scenario: AcquisitionScenario,
    cancel: &CancelToken,
    first_sequence: u32,
) -> u32 {
    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert!(parameters["query_id"].ends_with(&format!("-c{first_sequence}")));
    assert_eq!(
        body,
        format!("KILL QUERY WHERE query_id = '{work_id}' SYNC").as_bytes()
    );
    if matches!(scenario, AcquisitionScenario::CancelledDuringSettlement) {
        cancel.cancel();
    }
    if matches!(scenario, AcquisitionScenario::StalledSettlement) {
        expect_marker_socket_closed(&mut socket).await;
        return first_sequence + 1;
    }
    send_ok(
        &mut socket,
        &parameters["query_id"],
        &format!("finished\t{work_id}\n"),
    )
    .await;

    serve_system_policy_probe(listener, control, first_sequence + 1, PolicyProbe::Empty).await;
    let mut sequence = first_sequence + 2;
    let work_prefix = work_id.trim_end_matches(|character: char| character.is_ascii_digit());
    let counts: &[u8] = if matches!(scenario, AcquisitionScenario::TimedOut) {
        &[1, 0]
    } else {
        &[0]
    };
    for active in counts {
        let (mut socket, _) = accept(listener).await;
        let (headers, body) = read_request(&mut socket).await;
        let parameters = request_parameters(&headers);
        assert_eq!(parameters["session_id"], control);
        assert_eq!(parameters["session_check"], "1");
        assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
        assert_eq!(
            body,
            format!(
                "SELECT toString(count()) AS active_work FROM system.processes WHERE startsWith(query_id, '{work_prefix}') FORMAT JSON",
            )
            .as_bytes()
        );
        let rows = format!(
            r#"{{"meta":[{{"name":"active_work","type":"String"}}],"rows":1,"data":[{{"active_work":"{active}"}}]}}"#
        );
        send_ok(&mut socket, &parameters["query_id"], &rows).await;
        sequence += 1;
    }
    sequence
}

async fn stall_marker_inspection(
    listener: &Listener,
    control: &str,
    sequence: u32,
    expected_sql: &str,
    cancel: &CancelToken,
) {
    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
    assert_eq!(body, expected_sql.as_bytes());
    cancel.cancel();
    tokio::time::timeout(
        Duration::from_secs(1),
        expect_marker_socket_closed(&mut socket),
    )
    .await
    .expect("cancellation must close a stalled inspection before its read timeout");
}

async fn serve_marker_acquisition(
    listener: Listener,
    idle_seconds: u32,
    scenario: AcquisitionScenario,
    cancel: CancelToken,
) {
    let [work, control] = serve_bootstrap(&listener, idle_seconds).await;
    if matches!(scenario, AcquisitionScenario::CancelledPreflightRead) {
        stall_marker_inspection(
            &listener,
            &control,
            3,
            "CHECK GRANT SHOW TABLES, SHOW COLUMNS ON __schemalane_lock",
            &cancel,
        )
        .await;
    } else if matches!(scenario, AcquisitionScenario::ForeignBeforeCreate) {
        serve_marker_observation(&listener, &control, MarkerScenario::Foreign, 3).await;
    } else if !matches!(scenario, AcquisitionScenario::AlreadyUsedSessions) {
        serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
        let work_id = serve_marker_create(&listener, &work, scenario, &cancel).await;
        let mut next = 7;
        if matches!(
            scenario,
            AcquisitionScenario::LostAcknowledgement
                | AcquisitionScenario::Unobserved
                | AcquisitionScenario::ForeignAfterUncertainCreate
                | AcquisitionScenario::TimedOut
                | AcquisitionScenario::Cancelled
                | AcquisitionScenario::CancelledDuringSettlement
                | AcquisitionScenario::StalledSettlement
        ) {
            next =
                serve_marker_settlement(&listener, &control, &work_id, scenario, &cancel, 7).await;
        }
        let observation = match scenario {
            AcquisitionScenario::Confirmed
            | AcquisitionScenario::LostAcknowledgement
            | AcquisitionScenario::TimedOut => Some(MarkerScenario::Owned),
            AcquisitionScenario::Unobserved | AcquisitionScenario::ConfirmedMissing => {
                Some(MarkerScenario::Absent)
            }
            AcquisitionScenario::ForeignAfterUncertainCreate => Some(MarkerScenario::Foreign),
            _ => None,
        };
        if matches!(scenario, AcquisitionScenario::CancelledVerificationRead) {
            serve_marker_grant(&listener, &control, 1, 7).await;
            serve_marker_catalog(&listener, &control, "events", MarkerScenario::Owned, 8).await;
            stall_marker_inspection(
                &listener,
                &control,
                9,
                "SHOW CREATE TABLE `events`.__schemalane_lock FORMAT JSON",
                &cancel,
            )
            .await;
        } else if let Some(observation) = observation {
            serve_marker_observation(&listener, &control, observation, next).await;
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn marker_acquisition(scenario: AcquisitionScenario) {
    use crate::clickhouse::marker_lock::{AcquireError, acquire_marker};

    let listener = Listener::bind().await.lenient();
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let request_timeout = if matches!(scenario, AcquisitionScenario::TimedOut) {
        Duration::from_millis(600)
    } else {
        Duration::from_secs(3)
    };
    let cancellation_timeout = Duration::from_secs(1);
    let idle_seconds =
        u32::try_from((request_timeout + cancellation_timeout).as_secs() + 1).unwrap();
    let transport = HttpTransport::new(
        &target,
        request_timeout,
        cancellation_timeout,
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap();
    let cancel = CancelToken::new();
    let serve = tokio::spawn(serve_marker_acquisition(
        listener,
        idle_seconds,
        scenario,
        cancel.clone(),
    ));

    let mut bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    if matches!(scenario, AcquisitionScenario::AlreadyUsedSessions) {
        assert!(bound.prepare_checked(RequestClass::Control, 0).is_ok());
    }
    let result = acquire_marker(bound, &cancel).await;
    match scenario {
        AcquisitionScenario::Confirmed
        | AcquisitionScenario::LostAcknowledgement
        | AcquisitionScenario::TimedOut => {
            let held = result.unwrap();
            assert!(held.table_uuid() == &ProtocolUuid::parse(EXPECTED_UUID).unwrap());
        }
        AcquisitionScenario::Unobserved | AcquisitionScenario::ForeignAfterUncertainCreate => {
            assert!(matches!(result, Err(AcquireError::Unconfirmed(_))));
        }
        AcquisitionScenario::Cancelled
        | AcquisitionScenario::CancelledDuringSettlement
        | AcquisitionScenario::CancelledPreflightRead
        | AcquisitionScenario::CancelledVerificationRead => {
            assert!(matches!(result, Err(AcquireError::Cancelled)));
        }
        AcquisitionScenario::StalledSettlement => {
            assert!(matches!(
                result,
                Err(AcquireError::Settlement(
                    TransportError::CancellationTimeout
                ))
            ));
        }
        AcquisitionScenario::ConfirmedMissing => {
            assert!(matches!(result, Err(AcquireError::Lost)));
        }
        AcquisitionScenario::ForeignBeforeCreate => {
            assert!(matches!(
                result,
                Err(AcquireError::Busy { run_id }) if run_id == OTHER_MARKER_RUN
            ));
        }
        AcquisitionScenario::AlreadyUsedSessions => {
            assert!(matches!(result, Err(AcquireError::QueryBeforeAcquisition)));
        }
        AcquisitionScenario::Rejected => {
            assert!(matches!(result, Err(AcquireError::Rejected(_))));
        }
    }
    tokio::time::timeout(Duration::from_secs(4), serve)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn marker_acquisition_requires_owned_readback_even_when_create_acknowledges() {
    run(async {
        marker_acquisition(AcquisitionScenario::Confirmed).await;
        marker_acquisition(AcquisitionScenario::ConfirmedMissing).await;
    });
}

#[test]
fn marker_acquisition_recovers_only_verified_own_creation_after_a_lost_response() {
    run(async {
        marker_acquisition(AcquisitionScenario::LostAcknowledgement).await;
        marker_acquisition(AcquisitionScenario::Unobserved).await;
        marker_acquisition(AcquisitionScenario::ForeignAfterUncertainCreate).await;
    });
}

#[test]
fn marker_acquisition_refuses_contention_without_retry() {
    run(async {
        marker_acquisition(AcquisitionScenario::AlreadyUsedSessions).await;
        marker_acquisition(AcquisitionScenario::ForeignBeforeCreate).await;
        marker_acquisition(AcquisitionScenario::Rejected).await;
    });
}

#[test]
fn marker_acquisition_settles_the_exact_query_after_timeout_or_cancellation() {
    run(async {
        marker_acquisition(AcquisitionScenario::TimedOut).await;
        marker_acquisition(AcquisitionScenario::Cancelled).await;
        marker_acquisition(AcquisitionScenario::CancelledDuringSettlement).await;
        marker_acquisition(AcquisitionScenario::StalledSettlement).await;
    });
}

#[test]
fn bootstrap_refuses_a_profile_that_forbids_the_nonnullable_default() {
    run(async {
        let listener = Listener::bind().await.lenient();
        let target = ClickHouseTarget::parse(&format!(
            "clickhouse+https://localhost:{}/events",
            listener.local_addr().unwrap().port()
        ))
        .unwrap();
        let transport = HttpTransport::new(
            &target,
            Duration::from_secs(3),
            Duration::from_secs(1),
            NonZeroUsize::new(4_096).unwrap(),
        )
        .unwrap();

        let serve = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = accept(&listener).await;
                let (headers, body) = read_request(&mut socket).await;
                let parameters = request_parameters(&headers);
                assert!(body.starts_with(b"SELECT "));
                assert_eq!(parameters["data_type_default_nullable"], "0");
                socket
                    .write_all(
                        b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nX-ClickHouse-Exception-Code: 452\r\n\r\n",
                    )
                    .await
                    .unwrap();
                socket.shutdown().await.unwrap();
            }
            assert!(
                tokio::time::timeout(Duration::from_millis(100), accept(&listener))
                    .await
                    .is_err()
            );
        });

        assert!(matches!(
            transport
                .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
                .await,
            Err(TransportError::Bootstrap(_))
        ));
        tokio::time::timeout(Duration::from_secs(4), serve)
            .await
            .unwrap()
            .unwrap();
    });
}

#[test]
fn marker_acquisition_abandons_stalled_read_only_inspections_on_cancel() {
    run(async {
        marker_acquisition(AcquisitionScenario::CancelledPreflightRead).await;
        marker_acquisition(AcquisitionScenario::CancelledVerificationRead).await;
    });
}

#[derive(Clone, Copy)]
enum MarkerReleaseScenario {
    Removed,
    Reacquired,
    IgnoredDrop,
    UuidChangedBeforeDrop,
    SameUuidWithForeignOwner,
    LostAcknowledgement,
}

async fn serve_marker_drop(
    listener: &Listener,
    work: &str,
    scenario: MarkerReleaseScenario,
    sequence: u32,
) -> String {
    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], work);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["ignore_drop_queries_probability"], "0");
    let id = &parameters["query_id"];
    assert!(id.ends_with(&format!("-w{sequence}")));
    assert_eq!(body, b"DROP TABLE `events`.__schemalane_lock SYNC");
    if matches!(scenario, MarkerReleaseScenario::LostAcknowledgement) {
        socket.shutdown().await.unwrap();
    } else {
        send_ok(&mut socket, id, "").await;
    }
    id.to_string()
}

async fn serve_marker_release(listener: Listener, scenario: MarkerReleaseScenario) {
    let [work, control] = serve_bootstrap(&listener, 5).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
    serve_marker_create(
        &listener,
        &work,
        AcquisitionScenario::Confirmed,
        &CancelToken::new(),
    )
    .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 7).await;

    let before_release = if matches!(scenario, MarkerReleaseScenario::UuidChangedBeforeDrop) {
        MarkerScenario::ChangedOwned
    } else {
        MarkerScenario::Owned
    };
    serve_marker_observation(&listener, &control, before_release, 10).await;
    if !matches!(scenario, MarkerReleaseScenario::UuidChangedBeforeDrop) {
        let work_id = serve_marker_drop(&listener, &work, scenario, 2).await;
        let after_release = match scenario {
            MarkerReleaseScenario::Removed => Some(MarkerScenario::Absent),
            MarkerReleaseScenario::Reacquired => Some(MarkerScenario::ForeignReplacement),
            MarkerReleaseScenario::IgnoredDrop => Some(MarkerScenario::Owned),
            MarkerReleaseScenario::SameUuidWithForeignOwner => Some(MarkerScenario::Foreign),
            _ => None,
        };
        if let Some(observation) = after_release {
            serve_marker_observation(&listener, &control, observation, 13).await;
        } else {
            serve_marker_settlement(
                &listener,
                &control,
                &work_id,
                AcquisitionScenario::LostAcknowledgement,
                &CancelToken::new(),
                13,
            )
            .await;
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn marker_release(scenario: MarkerReleaseScenario) {
    use crate::clickhouse::marker_lock::{ReleaseError, acquire_marker};

    let listener = Listener::bind().await.lenient();
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap();
    let serve = tokio::spawn(serve_marker_release(listener, scenario));

    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let cancel = CancelToken::new();
    let held = acquire_marker(bound, &cancel).await.unwrap();
    let result = held.release_unused(&cancel).await;
    match scenario {
        MarkerReleaseScenario::Removed | MarkerReleaseScenario::Reacquired => result.unwrap(),
        MarkerReleaseScenario::IgnoredDrop | MarkerReleaseScenario::SameUuidWithForeignOwner => {
            assert!(matches!(result, Err(ReleaseError::StillPresent)));
        }
        MarkerReleaseScenario::UuidChangedBeforeDrop => {
            assert!(matches!(result, Err(ReleaseError::Lost)));
        }
        MarkerReleaseScenario::LostAcknowledgement => {
            assert!(matches!(result, Err(ReleaseError::Unconfirmed(_))));
        }
    }
    tokio::time::timeout(Duration::from_secs(4), serve)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn release_requires_the_old_uuid_to_disappear_and_preserves_a_replacement() {
    run(async {
        marker_release(MarkerReleaseScenario::Removed).await;
        marker_release(MarkerReleaseScenario::Reacquired).await;
        marker_release(MarkerReleaseScenario::IgnoredDrop).await;
        marker_release(MarkerReleaseScenario::SameUuidWithForeignOwner).await;
    });
}

#[test]
fn release_refuses_changed_ownership_and_never_retries_an_ambiguous_drop() {
    run(async {
        marker_release(MarkerReleaseScenario::UuidChangedBeforeDrop).await;
        marker_release(MarkerReleaseScenario::LostAcknowledgement).await;
    });
}

async fn prove_unsafe_system_policy_stops_work_settlement(probe: PolicyProbe) {
    let listener = Listener::bind().await;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap();
    let serve = tokio::spawn(async move {
        let [_, control] = serve_bootstrap(&listener, 5).await;
        let (mut socket, _) = accept(&listener).await;
        let (headers, body) = read_request(&mut socket).await;
        let parameters = request_parameters(&headers);
        assert_eq!(parameters["session_id"], control);
        assert!(body.starts_with(b"KILL QUERY WHERE query_id = 'schemalane-"));
        send_ok(&mut socket, &parameters["query_id"], "").await;
        serve_system_policy_probe(&listener, &control, 4, probe).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), accept(&listener))
                .await
                .is_err()
        );
    });

    let mut bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let work_id = bound
        .prepare_checked(RequestClass::Work, 0)
        .unwrap()
        .query_id()
        .to_owned();
    let result = bound.cancel_and_observe_empty_work(&work_id, 0).await;
    match probe {
        PolicyProbe::TablePolicy | PolicyProbe::DatabasePolicy => {
            assert!(matches!(result, Err(TransportError::SystemRowPolicies)));
        }
        PolicyProbe::AccessDenied | PolicyProbe::InvalidMetadata => {
            assert!(matches!(result, Err(TransportError::ControlResponse(_))));
        }
        PolicyProbe::Stalled => {
            assert!(matches!(result, Err(TransportError::CancellationTimeout)));
        }
        PolicyProbe::Empty => panic!("expected a scenario without visibility proof"),
    }
    tokio::time::timeout(Duration::from_secs(4), serve)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn settlement_refuses_a_filtered_or_unverified_system_catalog() {
    run(async {
        for probe in [
            PolicyProbe::TablePolicy,
            PolicyProbe::DatabasePolicy,
            PolicyProbe::AccessDenied,
            PolicyProbe::InvalidMetadata,
            PolicyProbe::Stalled,
        ] {
            prove_unsafe_system_policy_stops_work_settlement(probe).await;
        }
    });
}

#[derive(Clone, Copy)]
enum MutationProbe {
    Empty,
    Pending,
    MissingWildcardGrant,
    HiddenByPolicy,
    DeferredDatabase,
    WrongDatabase,
    DeferredAfterReattach,
    MissingMarker,
    UnresolvedStorage,
    UnknownEngine,
    UnlistedMutationTable,
    MalformedCount,
}

async fn serve_mutation_probe(listener: Listener, probe: MutationProbe) {
    use serde_json::json;

    let [_, control] = serve_bootstrap(&listener, 5).await;
    if matches!(probe, MutationProbe::HiddenByPolicy) {
        serve_system_policy_probe(&listener, &control, 3, PolicyProbe::DatabasePolicy).await;
    } else {
        serve_system_policy_probe(&listener, &control, 3, PolicyProbe::Empty).await;
        serve_mutation_database_definition(&listener, &control, probe, 4).await;
        if matches!(
            probe,
            MutationProbe::DeferredDatabase | MutationProbe::WrongDatabase
        ) {
            assert!(
                tokio::time::timeout(Duration::from_millis(100), accept(&listener))
                    .await
                    .is_err()
            );
            return;
        }
        let (mut socket, _) = accept(&listener).await;
        let (headers, body) = read_request(&mut socket).await;
        let parameters = request_parameters(&headers);
        assert_eq!(parameters["session_id"], control);
        assert_eq!(parameters["session_check"], "1");
        assert_eq!(parameters["output_format"], "JSON");
        assert_eq!(body, b"CHECK GRANT SHOW TABLES ON `events`.*");
        let result = u8::from(!matches!(probe, MutationProbe::MissingWildcardGrant));
        let grant = json!({
            "meta": [{"name": "result", "type": "UInt8"}],
            "rows": 1,
            "data": [{"result": result}],
        });
        send_ok(&mut socket, &parameters["query_id"], &grant.to_string()).await;
        if result == 1
            && serve_live_mutation_inventory(
                &listener,
                &control,
                probe,
                6,
                MutationInventory::ChangesOnly,
            )
            .await
        {
            serve_pending_mutation_rows(&listener, &control, probe, 7).await;
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn serve_mutation_database_definition(
    listener: &Listener,
    control: &str,
    probe: MutationProbe,
    sequence: u32,
) {
    use serde_json::json;

    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(
        parameters["show_create_query_identifier_quoting_style"],
        "Backticks"
    );
    assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
    assert_eq!(body, b"SHOW CREATE DATABASE `events` FORMAT JSON");
    let definition = match probe {
        MutationProbe::DeferredDatabase => {
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 1"
        }
        MutationProbe::WrongDatabase => "CREATE DATABASE elsewhere ENGINE = Atomic",
        MutationProbe::Pending => {
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 0"
        }
        _ => "CREATE DATABASE events ENGINE = Atomic",
    };
    let result = json!({
        "meta": [{"name": "statement", "type": "String"}],
        "rows": 1,
        "data": [{"statement": definition}],
    });
    send_ok(&mut socket, &parameters["query_id"], &result.to_string()).await;
}

enum MutationInventory<'a> {
    MarkerOnly,
    ChangesOnly,
    WithHistory { changes_present: bool },
    InitializedHistory(&'a str),
}

async fn serve_live_mutation_inventory(
    listener: &Listener,
    control: &str,
    probe: MutationProbe,
    sequence: u32,
    objects: MutationInventory<'_>,
) -> bool {
    use serde_json::json;

    let (mut socket, _) = accept(listener).await;
    let (headers, query) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
    assert_eq!(
        query,
        b"SELECT toString(name) AS table_name, toString(engine) AS engine, \
          toString(uuid) AS table_uuid FROM system.tables \
          WHERE database = currentDatabase() FORMAT JSON"
    );
    let engine = match probe {
        MutationProbe::DeferredAfterReattach => "TableProxy",
        MutationProbe::UnresolvedStorage => "",
        MutationProbe::UnknownEngine => "UnexpectedProxy",
        _ => "MergeTree",
    };
    let mut rows = Vec::new();
    let history_uuid = match objects {
        MutationInventory::WithHistory { .. } => Some(OTHER_MARKER_RUN),
        MutationInventory::InitializedHistory(uuid) => Some(uuid),
        MutationInventory::MarkerOnly | MutationInventory::ChangesOnly => None,
    };
    if let Some(uuid) = history_uuid {
        rows.push(json!({"table_name": "history", "engine": "MergeTree", "table_uuid": uuid}));
    }
    if matches!(
        objects,
        MutationInventory::ChangesOnly
            | MutationInventory::WithHistory {
                changes_present: true
            }
    ) {
        rows.push(json!({"table_name": "changes", "engine": engine, "table_uuid": CHANGES_UUID}));
    }
    if !matches!(probe, MutationProbe::MissingMarker) {
        rows.push(json!({
            "table_name": "__schemalane_lock",
            "engine": "Null",
            "table_uuid": observed_marker_uuid(MarkerScenario::Owned),
        }));
    }
    let envelope = json!({
        "meta": [
            {"name": "table_name", "type": "String"},
            {"name": "engine", "type": "String"},
            {"name": "table_uuid", "type": "String"},
        ],
        "rows": rows.len(),
        "data": rows,
    });
    send_ok(&mut socket, &parameters["query_id"], &envelope.to_string()).await;
    !matches!(
        probe,
        MutationProbe::DeferredAfterReattach
            | MutationProbe::MissingMarker
            | MutationProbe::UnresolvedStorage
            | MutationProbe::UnknownEngine
    )
}

async fn serve_pending_mutation_rows(
    listener: &Listener,
    control: &str,
    probe: MutationProbe,
    sequence: u32,
) {
    use serde_json::json;

    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
    assert_eq!(
        body,
        b"SELECT toString(table) AS table_name, toString(mutation_id) AS mutation_id, \
          toString(parts_to_do) AS parts_to_do, toString(latest_fail_reason) AS latest_fail_reason \
          FROM system.mutations WHERE database = currentDatabase() AND is_done = 0 FORMAT JSON"
    );
    let data = if matches!(probe, MutationProbe::Empty) {
        json!([])
    } else {
        let parts = if matches!(probe, MutationProbe::MalformedCount) {
            "02"
        } else {
            "2"
        };
        let table_name = if matches!(probe, MutationProbe::UnlistedMutationTable) {
            "unexpected"
        } else {
            "changes"
        };
        json!([{
            "table_name": table_name,
            "mutation_id": "mutation_7.txt",
            "parts_to_do": parts,
            "latest_fail_reason": "mutation is stuck",
        }])
    };
    let result = json!({
        "meta": [
            {"name": "table_name", "type": "String"},
            {"name": "mutation_id", "type": "String"},
            {"name": "parts_to_do", "type": "String"},
            {"name": "latest_fail_reason", "type": "String"},
        ],
        "rows": data.as_array().unwrap().len(),
        "data": data,
    });
    send_ok(&mut socket, &parameters["query_id"], &result.to_string()).await;
}

async fn pending_mutation_observation(probe: MutationProbe) {
    let listener = Listener::bind().await;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(serve_mutation_probe(listener, probe));
    let mut bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let marker_uuid = ProtocolUuid::parse(EXPECTED_UUID).unwrap();
    let result = bound.observe_pending_mutations(&marker_uuid, 0).await;
    match probe {
        MutationProbe::Empty => assert!(result.unwrap().is_empty()),
        MutationProbe::Pending => {
            let rows = result.unwrap();
            let [row] = rows.as_slice() else {
                panic!("expected one pending mutation")
            };
            assert_eq!(row.table_name, "changes");
            assert_eq!(row.mutation_id, "mutation_7.txt");
            assert_eq!(row.parts_to_do, 2);
            assert_eq!(row.latest_fail_reason, "mutation is stuck");
        }
        MutationProbe::MissingWildcardGrant => {
            assert!(matches!(result, Err(TransportError::MutationVisibility)));
        }
        MutationProbe::HiddenByPolicy => {
            assert!(matches!(result, Err(TransportError::SystemRowPolicies)));
        }
        MutationProbe::DeferredDatabase | MutationProbe::WrongDatabase => {
            assert!(matches!(result, Err(TransportError::MutationDatabase)));
        }
        MutationProbe::DeferredAfterReattach
        | MutationProbe::MissingMarker
        | MutationProbe::UnresolvedStorage
        | MutationProbe::UnknownEngine => {
            assert!(matches!(result, Err(TransportError::MutationStorage)));
        }
        MutationProbe::MalformedCount | MutationProbe::UnlistedMutationTable => {
            assert!(matches!(result, Err(TransportError::InvalidMutation)));
        }
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn mutation_observation_requires_full_database_scope_and_valid_metadata() {
    run(async {
        for probe in [
            MutationProbe::Empty,
            MutationProbe::Pending,
            MutationProbe::MissingWildcardGrant,
            MutationProbe::HiddenByPolicy,
            MutationProbe::DeferredDatabase,
            MutationProbe::WrongDatabase,
            MutationProbe::MalformedCount,
        ] {
            pending_mutation_observation(probe).await;
        }
    });
}

#[test]
fn mutation_observation_verifies_live_storage_even_with_eager_persisted_metadata() {
    run(async {
        for probe in [
            MutationProbe::DeferredAfterReattach,
            MutationProbe::MissingMarker,
            MutationProbe::UnresolvedStorage,
            MutationProbe::UnknownEngine,
            MutationProbe::UnlistedMutationTable,
        ] {
            pending_mutation_observation(probe).await;
        }
    });
}

#[derive(Clone, Copy)]
enum HistoryVisibilityProbe {
    NoPolicy,
    KeywordDatabase,
    UnrelatedPolicy,
    OnHistory,
    DatabaseWildcard,
    Malformed,
    GrantMissing,
    InspectDefinition,
    DefinitionWithTtl,
    DefinitionWithoutVisibility,
    LiveLayout,
    LiveLayoutChangedUuid,
    LiveLayoutChangedKey,
    LiveLayoutColumnTtl,
    LiveLayoutExtraColumn,
    LiveLayoutSystemPolicy,
}

async fn serve_history_visibility_probe(listener: Listener, probe: HistoryVisibilityProbe) {
    use serde_json::json;

    let (database, quoted_database) = if matches!(probe, HistoryVisibilityProbe::KeywordDatabase) {
        ("SELECT", "`SELECT`")
    } else {
        ("tick` db", r"`tick\` db`")
    };
    let [_, control] = serve_bootstrap_in_database(&listener, 5, database).await;
    let (mut socket, _) = accept(&listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["output_format"], "JSON");
    assert!(parameters["query_id"].ends_with("-c3"));
    assert_eq!(
        sql,
        format!("SHOW CREATE ROW POLICIES ON {quoted_database}.*").as_bytes()
    );
    let policy = match probe {
        HistoryVisibilityProbe::UnrelatedPolicy => {
            Some(r"CREATE ROW POLICY scope ON `tick\` db`.`audit\n\tlog` USING 0 TO ALL")
        }
        HistoryVisibilityProbe::OnHistory | HistoryVisibilityProbe::DefinitionWithoutVisibility => {
            Some(r"CREATE ROW POLICY scope ON `tick\` db`.`history\` table` USING 0 TO ALL")
        }
        HistoryVisibilityProbe::DatabaseWildcard => {
            Some(r"CREATE ROW POLICY scope ON `tick\` db`.* FOR SELECT USING 0 TO analytics")
        }
        HistoryVisibilityProbe::Malformed => {
            Some("CREATE ROW POLICY scope ON wrong_database.audit TO ALL")
        }
        _ => None,
    };
    let column = format!("CREATE ROW POLICIES ON {quoted_database}.*");
    let rows: Vec<_> = policy
        .into_iter()
        .map(|policy| json!({(&column): policy}))
        .collect();
    let response = json!({
        "meta": [{"name": column, "type": "String"}],
        "rows": rows.len(),
        "data": rows,
    });
    send_ok(&mut socket, &parameters["query_id"], &response.to_string()).await;

    if matches!(
        probe,
        HistoryVisibilityProbe::NoPolicy
            | HistoryVisibilityProbe::KeywordDatabase
            | HistoryVisibilityProbe::UnrelatedPolicy
            | HistoryVisibilityProbe::GrantMissing
            | HistoryVisibilityProbe::InspectDefinition
            | HistoryVisibilityProbe::DefinitionWithTtl
            | HistoryVisibilityProbe::LiveLayout
            | HistoryVisibilityProbe::LiveLayoutChangedUuid
            | HistoryVisibilityProbe::LiveLayoutChangedKey
            | HistoryVisibilityProbe::LiveLayoutColumnTtl
            | HistoryVisibilityProbe::LiveLayoutExtraColumn
            | HistoryVisibilityProbe::LiveLayoutSystemPolicy
    ) {
        let (mut socket, _) = accept(&listener).await;
        let (headers, sql) = read_request(&mut socket).await;
        let parameters = request_parameters(&headers);
        assert_eq!(parameters["session_id"], control);
        assert_eq!(parameters["session_check"], "1");
        assert_eq!(parameters["output_format"], "JSON");
        assert!(parameters["query_id"].ends_with("-c4"));
        assert_eq!(
            sql,
            format!(r"CHECK GRANT SELECT, SHOW TABLES, SHOW COLUMNS ON {quoted_database}.`history\` table`").as_bytes()
        );
        let granted = u8::from(!matches!(probe, HistoryVisibilityProbe::GrantMissing));
        let response = json!({
            "meta": [{"name": "result", "type": "UInt8"}],
            "rows": 1,
            "data": [{"result": granted}],
        });
        send_ok(&mut socket, &parameters["query_id"], &response.to_string()).await;
    }
    if matches!(
        probe,
        HistoryVisibilityProbe::InspectDefinition
            | HistoryVisibilityProbe::DefinitionWithTtl
            | HistoryVisibilityProbe::LiveLayout
            | HistoryVisibilityProbe::LiveLayoutChangedUuid
            | HistoryVisibilityProbe::LiveLayoutChangedKey
            | HistoryVisibilityProbe::LiveLayoutColumnTtl
            | HistoryVisibilityProbe::LiveLayoutExtraColumn
            | HistoryVisibilityProbe::LiveLayoutSystemPolicy
    ) {
        serve_persisted_history_definition(&listener, &control, probe).await;
    }
    if matches!(
        probe,
        HistoryVisibilityProbe::LiveLayout
            | HistoryVisibilityProbe::LiveLayoutChangedUuid
            | HistoryVisibilityProbe::LiveLayoutChangedKey
            | HistoryVisibilityProbe::LiveLayoutColumnTtl
            | HistoryVisibilityProbe::LiveLayoutExtraColumn
            | HistoryVisibilityProbe::LiveLayoutSystemPolicy
    ) {
        serve_live_history_layout(&listener, &control, probe).await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn serve_persisted_history_definition(
    listener: &Listener,
    control: &str,
    probe: HistoryVisibilityProbe,
) {
    use serde_json::json;

    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(
        parameters["show_create_query_identifier_quoting_style"],
        "Backticks"
    );
    assert_eq!(
        parameters["show_table_uuid_in_table_create_query_if_not_nil"],
        "1"
    );
    assert!(parameters["query_id"].ends_with("-c5"));
    assert_eq!(
        sql,
        br"SHOW CREATE TABLE `tick\` db`.`history\` table` FORMAT JSON"
    );
    let ttl = if matches!(probe, HistoryVisibilityProbe::DefinitionWithTtl) {
        "TTL installed_on"
    } else {
        ""
    };
    let statement =
        persisted_history_statement(r"`tick\` db`.`history\` table`", EXPECTED_UUID, ttl);
    let response = json!({
        "meta": [{"name": "statement", "type": "String"}],
        "rows": 1,
        "data": [{"statement": statement}],
    });
    send_ok(&mut socket, &parameters["query_id"], &response.to_string()).await;
}

fn persisted_history_statement(qualified: &str, uuid: &str, ttl: &str) -> String {
    format!(
        r"CREATE TABLE {qualified} UUID '{uuid}'
        (
            `installed_rank` Int32, `version` Nullable(String), `description` String,
            `type` String, `script` String, `checksum` Nullable(Int32),
            `installed_by` String, `installed_on` DateTime64(3, 'UTC') DEFAULT now64(3),
            `execution_time` Int32, `success` Bool
        )
        ENGINE = MergeTree ORDER BY installed_rank {ttl}
        SETTINGS fsync_after_insert = 1, fsync_part_directory = 1, min_rows_to_fsync_after_merge = 1,
        number_of_free_entries_in_pool_to_execute_mutation = 0, index_granularity = 8192"
    )
}

async fn serve_live_history_layout(
    listener: &Listener,
    control: &str,
    probe: HistoryVisibilityProbe,
) {
    if matches!(probe, HistoryVisibilityProbe::LiveLayoutSystemPolicy) {
        serve_system_policy_probe(listener, control, 6, PolicyProbe::DatabasePolicy).await;
        return;
    }
    serve_system_policy_probe(listener, control, 6, PolicyProbe::Empty).await;
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert!(parameters["query_id"].ends_with("-c7"));
    assert_eq!(
        sql,
        b"SELECT toString(uuid) AS table_uuid, toString(engine) AS engine, \
          toString(sorting_key) AS sorting_key, toString(primary_key) AS primary_key, \
          toString(partition_key) AS partition_key, toString(sampling_key) AS sampling_key \
          FROM system.tables WHERE database = currentDatabase() AND name = 'history` table' FORMAT JSON"
    );
    let uuid = if matches!(probe, HistoryVisibilityProbe::LiveLayoutChangedUuid) {
        NEW_MARKER_UUID
    } else {
        EXPECTED_UUID
    };
    let sorting_key = if matches!(probe, HistoryVisibilityProbe::LiveLayoutChangedKey) {
        "installed_on"
    } else {
        "installed_rank"
    };
    send_ok(
        &mut socket,
        &parameters["query_id"],
        &live_history_table_response(uuid, sorting_key),
    )
    .await;
    if !matches!(
        probe,
        HistoryVisibilityProbe::LiveLayoutChangedUuid
            | HistoryVisibilityProbe::LiveLayoutChangedKey
    ) {
        serve_live_history_columns(listener, control, probe).await;
    }
}

fn live_history_table_response(uuid: &str, sorting_key: &str) -> String {
    use serde_json::json;

    let response = json!({
        "meta": [
            {"name": "table_uuid", "type": "String"},
            {"name": "engine", "type": "String"},
            {"name": "sorting_key", "type": "String"},
            {"name": "primary_key", "type": "String"},
            {"name": "partition_key", "type": "String"},
            {"name": "sampling_key", "type": "String"},
        ],
        "rows": 1,
        "data": [{
            "table_uuid": uuid, "engine": "MergeTree", "sorting_key": sorting_key,
            "primary_key": "installed_rank", "partition_key": "", "sampling_key": "",
        }],
    });
    response.to_string()
}

async fn serve_live_history_columns(
    listener: &Listener,
    control: &str,
    probe: HistoryVisibilityProbe,
) {
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert!(parameters["query_id"].ends_with("-c8"));
    for pin in [
        "describe_compact_output",
        "describe_include_subcolumns",
        "describe_include_virtual_columns",
        "print_pretty_type_names",
    ] {
        assert_eq!(parameters[pin], "0");
    }
    assert_eq!(
        sql,
        br"DESCRIBE TABLE `tick\` db`.`history\` table` FORMAT JSON"
    );
    send_ok(
        &mut socket,
        &parameters["query_id"],
        &live_history_column_response(probe),
    )
    .await;
}

fn live_history_column_response(probe: HistoryVisibilityProbe) -> String {
    use serde_json::json;

    let mut columns = vec![
        ("installed_rank", "Int32"),
        ("version", "Nullable(String)"),
        ("description", "String"),
        ("type", "String"),
        ("script", "String"),
        ("checksum", "Nullable(Int32)"),
        ("installed_by", "String"),
        ("installed_on", "DateTime64(3, 'UTC')"),
        ("execution_time", "Int32"),
        ("success", "Bool"),
    ];
    if matches!(probe, HistoryVisibilityProbe::LiveLayoutExtraColumn) {
        columns.push(("extra", "UInt8"));
    }
    let data: Vec<_> = columns
        .iter()
        .map(|(name, column_type)| {
            let (default_type, default_expression) = if *name == "installed_on" {
                ("DEFAULT", "now64(3)")
            } else {
                ("", "")
            };
            let ttl = if *name == "description"
                && matches!(probe, HistoryVisibilityProbe::LiveLayoutColumnTtl)
            {
                "installed_on"
            } else {
                ""
            };
            json!({
                "name": name, "type": column_type, "default_type": default_type,
                "default_expression": default_expression, "comment": "", "codec_expression": "",
                "ttl_expression": ttl,
            })
        })
        .collect();
    let metadata: Vec<_> = [
        "name",
        "type",
        "default_type",
        "default_expression",
        "comment",
        "codec_expression",
        "ttl_expression",
    ]
    .iter()
    .map(|name| json!({"name": name, "type": "String"}))
    .collect();
    let response = json!({"meta": metadata, "rows": data.len(), "data": data});
    response.to_string()
}

async fn history_visibility(probe: HistoryVisibilityProbe) {
    let listener = Listener::bind().await;
    let path = if matches!(probe, HistoryVisibilityProbe::KeywordDatabase) {
        "SELECT"
    } else {
        "tick%60%20db"
    };
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/{path}",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(serve_history_visibility_probe(listener, probe));
    let mut bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let name = "history` table";
    match probe {
        HistoryVisibilityProbe::InspectDefinition => {
            let definition = bound.inspect_persisted_history(name, 0).await.unwrap();
            assert_eq!(definition.table_uuid().as_str(), EXPECTED_UUID);
        }
        HistoryVisibilityProbe::DefinitionWithTtl => {
            assert!(matches!(
                bound.inspect_persisted_history(name, 0).await,
                Err(TransportError::HistoryDefinition(
                    crate::clickhouse::history_definition::HistoryDefinitionError::Ttl
                ))
            ));
        }
        HistoryVisibilityProbe::DefinitionWithoutVisibility => {
            assert!(matches!(
                bound.inspect_persisted_history(name, 0).await,
                Err(TransportError::HistoryRowPolicy)
            ));
        }
        HistoryVisibilityProbe::LiveLayout => {
            let layout = bound.inspect_history_layout(name, 0).await.unwrap();
            assert_eq!(layout.table_uuid().as_str(), EXPECTED_UUID);
        }
        HistoryVisibilityProbe::LiveLayoutChangedUuid
        | HistoryVisibilityProbe::LiveLayoutChangedKey
        | HistoryVisibilityProbe::LiveLayoutColumnTtl
        | HistoryVisibilityProbe::LiveLayoutExtraColumn => {
            use crate::clickhouse::history_definition::HistoryDefinitionError;

            let result = bound.inspect_history_layout(name, 0).await;
            let Err(TransportError::HistoryDefinition(error)) = result else {
                panic!("expected live history layout refusal");
            };
            assert!(matches!(
                (probe, error),
                (
                    HistoryVisibilityProbe::LiveLayoutChangedUuid,
                    HistoryDefinitionError::LiveIdentity
                ) | (
                    HistoryVisibilityProbe::LiveLayoutChangedKey,
                    HistoryDefinitionError::Ordering
                ) | (
                    HistoryVisibilityProbe::LiveLayoutColumnTtl,
                    HistoryDefinitionError::Ttl
                ) | (
                    HistoryVisibilityProbe::LiveLayoutExtraColumn,
                    HistoryDefinitionError::Columns
                )
            ));
        }
        HistoryVisibilityProbe::LiveLayoutSystemPolicy => {
            assert!(matches!(
                bound.inspect_history_layout(name, 0).await,
                Err(TransportError::SystemRowPolicies)
            ));
        }
        _ => {
            let result = bound.require_unfiltered_history(name, 0).await;
            match probe {
                HistoryVisibilityProbe::NoPolicy
                | HistoryVisibilityProbe::KeywordDatabase
                | HistoryVisibilityProbe::UnrelatedPolicy => result.unwrap(),
                HistoryVisibilityProbe::GrantMissing => {
                    assert!(matches!(result, Err(TransportError::HistoryVisibility)));
                }
                _ => assert!(matches!(result, Err(TransportError::HistoryRowPolicy))),
            }
        }
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn history_visibility_rejects_history_or_wildcard_policies_and_incomplete_grants() {
    run(async {
        for probe in [
            HistoryVisibilityProbe::NoPolicy,
            HistoryVisibilityProbe::KeywordDatabase,
            HistoryVisibilityProbe::UnrelatedPolicy,
            HistoryVisibilityProbe::OnHistory,
            HistoryVisibilityProbe::DatabaseWildcard,
            HistoryVisibilityProbe::Malformed,
            HistoryVisibilityProbe::GrantMissing,
        ] {
            history_visibility(probe).await;
        }
    });
}

#[test]
fn persisted_history_definition_requires_visibility_and_matches_the_safe_layout() {
    run(async {
        for probe in [
            HistoryVisibilityProbe::InspectDefinition,
            HistoryVisibilityProbe::DefinitionWithTtl,
            HistoryVisibilityProbe::DefinitionWithoutVisibility,
        ] {
            history_visibility(probe).await;
        }
    });
}

#[test]
fn history_layout_checks_live_keys_uuid_columns_and_system_policies() {
    run(async {
        for probe in [
            HistoryVisibilityProbe::LiveLayout,
            HistoryVisibilityProbe::LiveLayoutChangedUuid,
            HistoryVisibilityProbe::LiveLayoutChangedKey,
            HistoryVisibilityProbe::LiveLayoutColumnTtl,
            HistoryVisibilityProbe::LiveLayoutExtraColumn,
            HistoryVisibilityProbe::LiveLayoutSystemPolicy,
        ] {
            history_visibility(probe).await;
        }
    });
}

#[derive(Clone, Copy)]
enum HistoryDurabilityProbe {
    Acknowledged,
    MetadataReplaceFailed,
    LostAck,
    ChangedHistory,
    MissingDurabilityAfterWrite,
    MarkerChanged,
    MissingWriteGrant,
}

async fn serve_history_durability_read(
    listener: &Listener,
    control: &str,
    sequence: u32,
    expected_sql: &str,
    body: &str,
) {
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
    assert_eq!(sql, expected_sql.as_bytes());
    send_ok(&mut socket, &parameters["query_id"], body).await;
}

async fn serve_write_history_observation(
    listener: &Listener,
    control: &str,
    first_sequence: u32,
    uuid: &str,
    durability_ok: bool,
) {
    use serde_json::json;

    let policy = r#"{"meta":[{"name":"CREATE ROW POLICIES ON events.*","type":"String"}],"rows":0,"data":[]}"#;
    serve_history_durability_read(
        listener,
        control,
        first_sequence,
        "SHOW CREATE ROW POLICIES ON `events`.*",
        policy,
    )
    .await;
    let grant = r#"{"meta":[{"name":"result","type":"UInt8"}],"rows":1,"data":[{"result":1}]}"#;
    serve_history_durability_read(
        listener,
        control,
        first_sequence + 1,
        "CHECK GRANT SELECT, SHOW TABLES, SHOW COLUMNS ON `events`.`history`",
        grant,
    )
    .await;
    let mut statement = persisted_history_statement("`events`.`history`", uuid, "");
    if !durability_ok {
        statement = statement.replace("fsync_after_insert = 1", "fsync_after_insert = 0");
    }
    let definition = json!({
        "meta": [{"name": "statement", "type": "String"}],
        "rows": 1,
        "data": [{"statement": statement}],
    });
    serve_history_durability_read(
        listener,
        control,
        first_sequence + 2,
        "SHOW CREATE TABLE `events`.`history` FORMAT JSON",
        &definition.to_string(),
    )
    .await;
    if !durability_ok {
        return;
    }
    serve_system_policy_probe(listener, control, first_sequence + 3, PolicyProbe::Empty).await;
    serve_history_durability_read(
        listener,
        control,
        first_sequence + 4,
        "SELECT toString(uuid) AS table_uuid, toString(engine) AS engine, \
         toString(sorting_key) AS sorting_key, toString(primary_key) AS primary_key, \
         toString(partition_key) AS partition_key, toString(sampling_key) AS sampling_key \
         FROM system.tables WHERE database = currentDatabase() AND name = 'history' FORMAT JSON",
        &live_history_table_response(uuid, "installed_rank"),
    )
    .await;
    serve_history_durability_read(
        listener,
        control,
        first_sequence + 5,
        "DESCRIBE TABLE `events`.`history` FORMAT JSON",
        &live_history_column_response(HistoryVisibilityProbe::LiveLayout),
    )
    .await;
}

async fn serve_history_settings_alter(
    listener: &Listener,
    work: &str,
    probe: HistoryDurabilityProbe,
) -> String {
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], work);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["fsync_metadata"], "1");
    assert_eq!(parameters["run_query_in_background"], "0");
    let work_id = &parameters["query_id"];
    assert!(work_id.ends_with("-w2"));
    assert_eq!(
        sql,
        b"ALTER TABLE `events`.`history` MODIFY SETTING \
          fsync_after_insert = 1, fsync_part_directory = 1, \
          min_rows_to_fsync_after_merge = 1, number_of_free_entries_in_pool_to_execute_mutation = 0"
    );
    match probe {
        HistoryDurabilityProbe::MetadataReplaceFailed => {
            // The settings may already have changed in memory when persistence fails.
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: {work_id}\r\nX-ClickHouse-Exception-Code: 76\r\n\r\n",
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
        }
        HistoryDurabilityProbe::LostAck => socket.shutdown().await.unwrap(),
        _ => send_ok(&mut socket, work_id, "").await,
    }
    work_id.to_string()
}

async fn serve_history_migration_grants(
    listener: &Listener,
    control: &str,
    sequence: u32,
    granted: bool,
) {
    use serde_json::json;

    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["output_format"], "JSON");
    assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
    assert_eq!(
        sql,
        b"CHECK GRANT ALTER SETTINGS, INSERT, ALTER UPDATE(success, execution_time) ON `events`.`history`, \
          DROP TABLE ON `events`.__schemalane_lock"
    );
    let result = json!({
        "meta": [{"name": "result", "type": "UInt8"}],
        "rows": 1,
        "data": [{"result": u8::from(granted)}],
    });
    send_ok(&mut socket, &parameters["query_id"], &result.to_string()).await;
}

async fn serve_history_durability(listener: Listener, probe: HistoryDurabilityProbe) {
    let [work, control] = serve_bootstrap(&listener, 5).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
    serve_marker_create(
        &listener,
        &work,
        AcquisitionScenario::Confirmed,
        &CancelToken::new(),
    )
    .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 7).await;
    serve_write_history_observation(&listener, &control, 10, NEW_MARKER_UUID, true).await;
    if matches!(probe, HistoryDurabilityProbe::MarkerChanged) {
        serve_marker_observation(&listener, &control, MarkerScenario::ForeignReplacement, 16).await;
    } else if matches!(probe, HistoryDurabilityProbe::MissingWriteGrant) {
        serve_marker_observation(&listener, &control, MarkerScenario::Owned, 16).await;
        serve_history_migration_grants(&listener, &control, 19, false).await;
    } else {
        serve_marker_observation(&listener, &control, MarkerScenario::Owned, 16).await;
        serve_history_migration_grants(&listener, &control, 19, true).await;
        let work_id = serve_history_settings_alter(&listener, &work, probe).await;
        match probe {
            HistoryDurabilityProbe::MetadataReplaceFailed => {}
            HistoryDurabilityProbe::LostAck => {
                serve_marker_settlement(
                    &listener,
                    &control,
                    &work_id,
                    AcquisitionScenario::LostAcknowledgement,
                    &CancelToken::new(),
                    20,
                )
                .await;
            }
            HistoryDurabilityProbe::ChangedHistory => {
                serve_write_history_observation(&listener, &control, 20, OTHER_MARKER_RUN, true)
                    .await;
            }
            HistoryDurabilityProbe::MissingDurabilityAfterWrite => {
                serve_write_history_observation(&listener, &control, 20, NEW_MARKER_UUID, false)
                    .await;
            }
            _ => {
                serve_write_history_observation(&listener, &control, 20, NEW_MARKER_UUID, true)
                    .await;
            }
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn history_durability(probe: HistoryDurabilityProbe) {
    use crate::clickhouse::marker_lock::{HistoryDurabilityError, acquire_marker};

    let listener = Listener::bind().await.lenient();
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(serve_history_durability(listener, probe));
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let cancel = CancelToken::new();
    let held = acquire_marker(bound, &cancel).await.unwrap();
    let result = held
        .prepare_durable_history_for_migration("history", &cancel)
        .await;
    match probe {
        HistoryDurabilityProbe::Acknowledged => {
            let history = result.unwrap();
            assert_eq!(history.marker_uuid().as_str(), EXPECTED_UUID);
            assert_eq!(history.table_uuid().as_str(), NEW_MARKER_UUID);
            assert_eq!(history.table(), "history");
            assert_eq!(history.database(), "events");
        }
        HistoryDurabilityProbe::MetadataReplaceFailed | HistoryDurabilityProbe::LostAck => {
            assert!(matches!(result, Err(HistoryDurabilityError::Write(_))));
        }
        HistoryDurabilityProbe::ChangedHistory => {
            assert!(matches!(
                result,
                Err(HistoryDurabilityError::HistoryChanged)
            ));
        }
        HistoryDurabilityProbe::MissingDurabilityAfterWrite => {
            assert!(matches!(result, Err(HistoryDurabilityError::After(_))));
        }
        HistoryDurabilityProbe::MissingWriteGrant => {
            assert!(matches!(
                result,
                Err(HistoryDurabilityError::Grants(
                    TransportError::HistoryWritePrivilege
                ))
            ));
        }
        HistoryDurabilityProbe::MarkerChanged => {
            assert!(matches!(result, Err(HistoryDurabilityError::MarkerLost)));
        }
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn durable_history_requires_an_acknowledged_settings_write_under_the_original_marker() {
    run(async {
        for probe in [
            HistoryDurabilityProbe::Acknowledged,
            HistoryDurabilityProbe::MetadataReplaceFailed,
            HistoryDurabilityProbe::LostAck,
            HistoryDurabilityProbe::ChangedHistory,
            HistoryDurabilityProbe::MissingDurabilityAfterWrite,
            HistoryDurabilityProbe::MarkerChanged,
        ] {
            history_durability(probe).await;
        }
    });
}

#[test]
fn missing_history_finalization_grant_prevents_all_history_work() {
    run(history_durability(
        HistoryDurabilityProbe::MissingWriteGrant,
    ));
}

#[derive(Clone, Copy)]
enum HistoryContentsProbe {
    Empty,
    Rows,
    AbaExchange,
    UuidIgnored,
    MismatchedUuidError,
    LightweightDeletedRow,
    HiddenHistory,
    MissingHistoryGrant,
    ReplacedHistory,
    DuplicateRank,
    DuplicateVersion,
    InvalidSuccess,
    InvalidTimestamp,
    InvalidExecutionTime,
    InvalidVersion,
    InvalidText,
    InvalidVersionText,
}

fn history_content_envelope(probe: HistoryContentsProbe) -> String {
    use serde_json::json;

    let version = if matches!(probe, HistoryContentsProbe::InvalidVersion) {
        "invalid"
    } else {
        "1"
    };
    let description = if matches!(probe, HistoryContentsProbe::InvalidText) {
        "C328"
    } else {
        "696E697469616C20636166C3A9"
    };
    let version = if matches!(probe, HistoryContentsProbe::InvalidVersionText) {
        "FF".to_string()
    } else {
        history_hex(version)
    };
    let first = json!({
        "installed_rank": 1, "version_hex": version, "description_hex": description,
        "migration_type_hex": "53514C", "script_hex": history_hex("V1__initial.sql"), "checksum": -42,
        "installed_by_hex": history_hex("migrator"), "installed_on_ms": "-15", "execution_time": 5,
        "row_success": if matches!(probe, HistoryContentsProbe::InvalidSuccess) { 2 } else { 1 },
    });
    let second = json!({
        "installed_rank": if matches!(probe, HistoryContentsProbe::DuplicateRank) { 1 } else { 3 },
        "version_hex": if matches!(probe, HistoryContentsProbe::DuplicateVersion) { Some("30312E30") } else { None },
        "description_hex": history_hex("unfinished"), "migration_type_hex": "53514C", "script_hex": history_hex("V2__unfinished.sql"),
        "checksum": null, "installed_by_hex": history_hex("migrator"),
        "installed_on_ms": if matches!(probe, HistoryContentsProbe::InvalidTimestamp) { "+1" } else { "0" },
        "execution_time": if matches!(probe, HistoryContentsProbe::InvalidExecutionTime) { -1 } else { 0 }, "row_success": 0,
    });
    let data = if matches!(
        probe,
        HistoryContentsProbe::Empty | HistoryContentsProbe::ReplacedHistory
    ) {
        json!([])
    } else if matches!(probe, HistoryContentsProbe::LightweightDeletedRow) {
        json!([first])
    } else {
        json!([first, second])
    };
    json!({
        "meta": [
            {"name": "installed_rank", "type": "Int32"},
            {"name": "version_hex", "type": "Nullable(String)"},
            {"name": "description_hex", "type": "String"},
            {"name": "migration_type_hex", "type": "String"},
            {"name": "script_hex", "type": "String"},
            {"name": "checksum", "type": "Nullable(Int32)"},
            {"name": "installed_by_hex", "type": "String"},
            {"name": "installed_on_ms", "type": "String"},
            {"name": "execution_time", "type": "Int32"},
            {"name": "row_success", "type": "UInt8"},
        ],
        "rows": data.as_array().unwrap().len(),
        "data": data,
    })
    .to_string()
}

fn history_hex(value: &str) -> String {
    use std::fmt::Write as _;

    let mut encoded = String::new();
    for byte in value.bytes() {
        write!(&mut encoded, "{byte:02X}").unwrap();
    }
    encoded
}

const HISTORY_UUID_SELECT_PREFIX: &str = "SELECT installed_rank, hex(version) AS version_hex, hex(description) AS description_hex, \
     hex(type) AS migration_type_hex, hex(script) AS script_hex, checksum, \
     hex(installed_by) AS installed_by_hex, toString(toUnixTimestamp64Milli(installed_on)) AS installed_on_ms, \
     execution_time, toUInt8(success) AS row_success FROM `events`.`history` UUID '";

async fn read_history_uuid_request(
    listener: &Listener,
    control: &str,
    sequence: u32,
) -> (TcpStream, String, String) {
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["apply_mutations_on_fly"], "0");
    assert_eq!(parameters["apply_patch_parts"], "1");
    assert_eq!(parameters["apply_deleted_mask"], "1");
    assert_eq!(parameters["allow_experimental_analyzer"], "0");
    assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
    let uuid = String::from_utf8(sql).unwrap();
    let uuid = uuid
        .strip_prefix(HISTORY_UUID_SELECT_PREFIX)
        .unwrap()
        .strip_suffix("' ORDER BY installed_rank ASC FORMAT JSON")
        .unwrap();
    ProtocolUuid::parse(uuid).unwrap();
    (socket, parameters["query_id"].to_string(), uuid.to_string())
}

async fn serve_history_contents(listener: Listener, probe: HistoryContentsProbe) {
    use serde_json::json;

    let [work, control] = serve_bootstrap(&listener, 5).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
    serve_marker_create(
        &listener,
        &work,
        AcquisitionScenario::Confirmed,
        &CancelToken::new(),
    )
    .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 7).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 10).await;
    if matches!(probe, HistoryContentsProbe::HiddenHistory) {
        let column = "CREATE ROW POLICIES ON events.*";
        let policy = json!({
            "meta": [{"name": column, "type": "String"}],
            "rows": 1,
            "data": [{(column): "CREATE ROW POLICY success_only ON events.history USING success"}],
        });
        serve_history_durability_read(
            &listener,
            &control,
            13,
            "SHOW CREATE ROW POLICIES ON `events`.*",
            &policy.to_string(),
        )
        .await;
    } else if matches!(probe, HistoryContentsProbe::MissingHistoryGrant) {
        let policy = r#"{"meta":[{"name":"CREATE ROW POLICIES ON events.*","type":"String"}],"rows":0,"data":[]}"#;
        serve_history_durability_read(
            &listener,
            &control,
            13,
            "SHOW CREATE ROW POLICIES ON `events`.*",
            policy,
        )
        .await;
        let grant = r#"{"meta":[{"name":"result","type":"UInt8"}],"rows":1,"data":[{"result":0}]}"#;
        serve_history_durability_read(
            &listener,
            &control,
            14,
            "CHECK GRANT SELECT, SHOW TABLES, SHOW COLUMNS ON `events`.`history`",
            grant,
        )
        .await;
    } else {
        serve_write_history_observation(&listener, &control, 13, NEW_MARKER_UUID, true).await;
        let (mut socket, challenge_id, wrong_uuid) =
            read_history_uuid_request(&listener, &control, 19).await;
        assert_ne!(wrong_uuid, NEW_MARKER_UUID);
        if matches!(probe, HistoryContentsProbe::UuidIgnored) {
            send_ok(&mut socket, &challenge_id, &history_content_envelope(probe)).await;
        } else {
            let query_id = if matches!(probe, HistoryContentsProbe::MismatchedUuidError) {
                "X-ClickHouse-Query-Id: incorrect-query\r\n"
            } else {
                ""
            };
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n{query_id}X-ClickHouse-Exception-Code: 60\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
            if !matches!(probe, HistoryContentsProbe::MismatchedUuidError) {
                let (mut selected, query_id, selected_uuid) =
                    read_history_uuid_request(&listener, &control, 20).await;
                // A concurrent name exchange cannot redirect the supplied UUID.
                let object_at_name = if matches!(probe, HistoryContentsProbe::AbaExchange) {
                    OTHER_MARKER_RUN
                } else {
                    NEW_MARKER_UUID
                };
                assert_eq!(selected_uuid, NEW_MARKER_UUID);
                if matches!(probe, HistoryContentsProbe::AbaExchange) {
                    assert_ne!(selected_uuid, object_at_name);
                }
                send_ok(&mut selected, &query_id, &history_content_envelope(probe)).await;
                let uuid = if matches!(probe, HistoryContentsProbe::ReplacedHistory) {
                    OTHER_MARKER_RUN
                } else {
                    NEW_MARKER_UUID
                };
                let proof = json!({
                    "meta": [{"name": "table_uuid", "type": "String"}],
                    "rows": 1,
                    "data": [{"table_uuid": uuid}],
                });
                serve_history_durability_read(
                    &listener, &control, 21,
                    "SELECT toString(uuid) AS table_uuid FROM system.tables WHERE database = currentDatabase() AND name = 'history' FORMAT JSON",
                    &proof.to_string(),
                ).await;
            }
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn history_contents(probe: HistoryContentsProbe) {
    use crate::clickhouse::{
        history_contents::HistoryContentError,
        marker_lock::{LockedHistoryError, acquire_marker},
    };

    let listener = Listener::bind().await;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4_096).unwrap(),
    )
    .unwrap();
    let serve = tokio::spawn(serve_history_contents(listener, probe));
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let cancel = CancelToken::new();
    let mut held = acquire_marker(bound, &cancel).await.unwrap();
    let result = held.read_history_snapshot("history", &cancel).await;
    match probe {
        HistoryContentsProbe::Empty => assert!(result.unwrap().rows().is_empty()),
        HistoryContentsProbe::Rows | HistoryContentsProbe::AbaExchange => {
            let history = result.unwrap();
            assert_eq!(history.table_uuid().as_str(), NEW_MARKER_UUID);
            let [first, last] = history.rows() else {
                panic!("expected two history rows");
            };
            assert_eq!(first.installed_rank, 1);
            assert_eq!(first.version.as_deref(), Some("1"));
            assert_eq!(first.description, "initial café");
            assert_eq!(first.migration_type, "SQL");
            assert_eq!(first.script, "V1__initial.sql");
            assert_eq!(first.checksum, Some(-42));
            assert_eq!(first.installed_by, "migrator");
            assert_eq!(first.installed_on_ms, -15);
            assert_eq!(first.execution_time, 5);
            assert!(first.success);
            assert_eq!(last.installed_rank, 3);
            assert_eq!(last.version, None);
            assert_eq!(last.checksum, None);
            assert!(!last.success);
        }
        HistoryContentsProbe::HiddenHistory => {
            assert!(matches!(
                result,
                Err(LockedHistoryError::Read(TransportError::HistoryRowPolicy))
            ));
        }
        HistoryContentsProbe::MissingHistoryGrant => {
            assert!(matches!(
                result,
                Err(LockedHistoryError::Read(TransportError::HistoryVisibility))
            ));
        }
        HistoryContentsProbe::ReplacedHistory => {
            assert!(matches!(
                result,
                Err(LockedHistoryError::Read(
                    TransportError::HistoryChangedDuringRead
                ))
            ));
        }
        HistoryContentsProbe::UuidIgnored | HistoryContentsProbe::MismatchedUuidError => {
            assert!(matches!(
                result,
                Err(LockedHistoryError::Read(TransportError::HistoryUuidBinding))
            ));
        }
        HistoryContentsProbe::LightweightDeletedRow => {
            let history = result.unwrap();
            let [first] = history.rows() else {
                panic!("expected only the surviving history row");
            };
            assert_eq!(first.installed_rank, 1);
        }
        _ => {
            let Err(LockedHistoryError::Read(TransportError::HistoryContent(error))) = result
            else {
                panic!("expected invalid ClickHouse history contents");
            };
            assert!(matches!(
                (probe, error),
                (
                    HistoryContentsProbe::DuplicateRank,
                    HistoryContentError::Rank
                ) | (
                    HistoryContentsProbe::DuplicateVersion,
                    HistoryContentError::DuplicateVersion
                ) | (
                    HistoryContentsProbe::InvalidSuccess,
                    HistoryContentError::Success
                ) | (
                    HistoryContentsProbe::InvalidTimestamp,
                    HistoryContentError::Timestamp
                ) | (
                    HistoryContentsProbe::InvalidExecutionTime,
                    HistoryContentError::ExecutionTime
                ) | (
                    HistoryContentsProbe::InvalidVersion,
                    HistoryContentError::Version
                ) | (
                    HistoryContentsProbe::InvalidText | HistoryContentsProbe::InvalidVersionText,
                    HistoryContentError::Text
                )
            ));
        }
    }
    tokio::time::timeout(Duration::from_secs(4), serve)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn guarded_history_content_read_checks_scope_identity_and_canonical_rows() {
    run(async {
        for probe in [
            HistoryContentsProbe::Empty,
            HistoryContentsProbe::Rows,
            HistoryContentsProbe::AbaExchange,
            HistoryContentsProbe::UuidIgnored,
            HistoryContentsProbe::MismatchedUuidError,
            HistoryContentsProbe::LightweightDeletedRow,
            HistoryContentsProbe::HiddenHistory,
            HistoryContentsProbe::MissingHistoryGrant,
            HistoryContentsProbe::ReplacedHistory,
            HistoryContentsProbe::DuplicateRank,
            HistoryContentsProbe::DuplicateVersion,
            HistoryContentsProbe::InvalidSuccess,
            HistoryContentsProbe::InvalidTimestamp,
            HistoryContentsProbe::InvalidExecutionTime,
            HistoryContentsProbe::InvalidVersion,
            HistoryContentsProbe::InvalidText,
            HistoryContentsProbe::InvalidVersionText,
        ] {
            history_contents(probe).await;
        }
    });
}

#[derive(Clone, Copy)]
enum PendingInsertProbe {
    Confirmed,
    StorageWriteLifecycle(StorageScriptFixture),
    SecondStorageFile { changed_previous: bool },
    FacadeCreate,
    ReadOnlyTwoFailures,
    ReplayWithoutExactEvidence,
    SuccessMutation,
    UnconfirmedSuccess,
    LostSuccessAcknowledgement,
    ChangedRow,
    TriggeredView,
    LostAcknowledgement,
}

#[derive(Clone, Copy)]
enum HistoryFixtureRow {
    Absent,
    Pending,
    Successful,
    SuccessfulMeasured(i32),
}

async fn serve_pending_history_snapshot(
    listener: &Listener,
    control: &str,
    start: u32,
    probe: PendingInsertProbe,
    row_state: HistoryFixtureRow,
) {
    serve_history_snapshot_at_uuid(listener, control, start, probe, row_state, OTHER_MARKER_RUN)
        .await;
}

async fn serve_history_snapshot_at_uuid(
    listener: &Listener,
    control: &str,
    start: u32,
    probe: PendingInsertProbe,
    row_state: HistoryFixtureRow,
    history_uuid: &str,
) {
    serve_marker_observation(listener, control, MarkerScenario::Owned, start).await;
    serve_history_content_without_marker(
        listener,
        control,
        start + 3,
        probe,
        row_state,
        history_uuid,
    )
    .await;
}

async fn serve_history_content_without_marker(
    listener: &Listener,
    control: &str,
    first_sequence: u32,
    probe: PendingInsertProbe,
    row_state: HistoryFixtureRow,
    history_uuid: &str,
) {
    use serde_json::{Value, json};

    serve_write_history_observation(listener, control, first_sequence, history_uuid, true).await;
    let (mut socket, _, wrong_uuid) =
        read_history_uuid_request(listener, control, first_sequence + 6).await;
    assert_ne!(wrong_uuid, history_uuid);
    socket.write_all(
        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nX-ClickHouse-Exception-Code: 60\r\n\r\n"
    ).await.unwrap();
    socket.shutdown().await.unwrap();
    let (mut socket, query_id, uuid) =
        read_history_uuid_request(listener, control, first_sequence + 7).await;
    assert_eq!(uuid, history_uuid);
    let mut envelope: Value =
        serde_json::from_str(&history_content_envelope(HistoryContentsProbe::Empty)).unwrap();
    if let PendingInsertProbe::SecondStorageFile { changed_previous } = probe {
        envelope["data"] = second_storage_file_history(row_state, changed_previous, true);
        envelope["rows"] = json!(envelope["data"].as_array().unwrap().len());
    } else if matches!(probe, PendingInsertProbe::ReadOnlyTwoFailures) {
        envelope["data"] = second_storage_file_history(row_state, false, false);
        envelope["rows"] = json!(envelope["data"].as_array().unwrap().len());
    } else if !matches!(row_state, HistoryFixtureRow::Absent) {
        let execution_time = match row_state {
            HistoryFixtureRow::Successful => Some(150),
            HistoryFixtureRow::SuccessfulMeasured(ms) => Some(ms),
            _ => None,
        };
        envelope["rows"] = json!(1);
        envelope["data"] = json!([{
            "installed_rank": 1, "version_hex": "31", "description_hex": history_hex("it's ready"),
            "migration_type_hex": "53514C", "script_hex": history_hex("V1__ready.sql"),
            "checksum": match probe {
                PendingInsertProbe::ChangedRow => 43,
                PendingInsertProbe::FacadeCreate => StorageScriptFixture::Create.checksum(),
                PendingInsertProbe::ReplayWithoutExactEvidence => ready_file_checksum(REPLAY_AUDITED_SQL),
                PendingInsertProbe::StorageWriteLifecycle(fixture) => fixture.checksum(),
                _ => 42,
            },
            "installed_by_hex": history_hex("runner"), "installed_on_ms": "725",
            "execution_time": execution_time.unwrap_or(0),
            "row_success": u8::from(execution_time.is_some()),
        }]);
    }
    send_ok(&mut socket, &query_id, &envelope.to_string()).await;
    let proof = json!({
        "meta": [{"name": "table_uuid", "type": "String"}],
        "rows": 1,
        "data": [{"table_uuid": history_uuid}],
    });
    serve_history_durability_read(
        listener, control, first_sequence + 8,
        "SELECT toString(uuid) AS table_uuid FROM system.tables WHERE database = currentDatabase() AND name = 'history' FORMAT JSON",
        &proof.to_string(),
    ).await;
}

fn second_storage_file_history(
    row: HistoryFixtureRow,
    changed_previous: bool,
    first_success: bool,
) -> serde_json::Value {
    use serde_json::json;

    let mut rows = vec![json!({
        "installed_rank": 1, "version_hex": "31", "description_hex": history_hex("it's ready"),
        "migration_type_hex": "53514C", "script_hex": history_hex("V1__ready.sql"),
        "checksum": StorageScriptFixture::Create.checksum(),
        "installed_by_hex": history_hex("runner"), "installed_on_ms": "725",
        "execution_time": if changed_previous { 151 } else if first_success { 150 } else { 0 },
        "row_success": u8::from(first_success),
    })];
    if !matches!(row, HistoryFixtureRow::Absent) {
        let success = matches!(
            row,
            HistoryFixtureRow::Successful | HistoryFixtureRow::SuccessfulMeasured(_)
        );
        rows.push(json!({
            "installed_rank": 2, "version_hex": "32", "description_hex": history_hex("drop it"),
            "migration_type_hex": "53514C", "script_hex": history_hex("V2__drop.sql"),
            "checksum": drop_file_checksum(),
            "installed_by_hex": history_hex("runner"), "installed_on_ms": "726",
            "execution_time": if success { 150 } else { 0 },
            "row_success": u8::from(success),
        }));
    }
    json!(rows)
}

fn drop_file_checksum() -> i32 {
    crate::checksum::calculate_checksum(
        "V2__drop.sql",
        StorageScriptFixture::Drop.source().as_bytes(),
    )
    .unwrap()
}

async fn serve_pending_history_mutations(
    listener: &Listener,
    control: &str,
    start: u32,
    changes_present: bool,
) {
    serve_system_policy_probe(listener, control, start, PolicyProbe::Empty).await;
    serve_mutation_database_definition(listener, control, MutationProbe::Empty, start + 1).await;
    let (mut socket, _) = accept(listener).await;
    let (headers, body) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["output_format"], "JSON");
    assert_eq!(body, b"CHECK GRANT SHOW TABLES ON `events`.*");
    let grant = r#"{"meta":[{"name":"result","type":"UInt8"}],"rows":1,"data":[{"result":1}]}"#;
    send_ok(&mut socket, &parameters["query_id"], grant).await;
    serve_live_mutation_inventory(
        listener,
        control,
        MutationProbe::Empty,
        start + 3,
        MutationInventory::WithHistory { changes_present },
    )
    .await;
    serve_pending_mutation_rows(listener, control, MutationProbe::Empty, start + 4).await;
}

async fn serve_pending_history_preflight(
    listener: &Listener,
    control: &str,
    start: u32,
    probe: PendingInsertProbe,
) {
    use serde_json::json;

    let changes_present = match probe {
        PendingInsertProbe::StorageWriteLifecycle(fixture) => fixture.changes_before_work(),
        PendingInsertProbe::FacadeCreate => false,
        _ => true,
    };
    serve_pending_history_mutations(listener, control, start, changes_present).await;
    serve_system_policy_probe(listener, control, start + 5, PolicyProbe::Empty).await;
    let target = json!({
        "meta": [
            {"name": "table_uuid", "type": "String"}, {"name": "engine", "type": "String"},
            {"name": "no_views", "type": "UInt8"},
        ],
        "rows": 1,
        "data": [{
            "table_uuid": OTHER_MARKER_RUN, "engine": "MergeTree",
            "no_views": u8::from(!matches!(probe, PendingInsertProbe::TriggeredView)),
        }],
    });
    serve_history_durability_read(
        listener,
        control,
        start + 6,
        "SELECT toString(uuid) AS table_uuid, engine, \
         toUInt8(empty(dependencies_database) AND empty(dependencies_table)) AS no_views \
         FROM system.tables WHERE database = currentDatabase() AND name = 'history' FORMAT JSON",
        &target.to_string(),
    )
    .await;
}

fn pending_insert_source_count(parameters: &HashMap<Cow<'_, str>, Cow<'_, str>>, sql: &[u8]) -> u8 {
    // Model a server profile whose default source contains two rows.
    let source = parameters
        .get("implicit_table_at_top_level")
        .map_or("events.changes", Cow::as_ref);
    if sql.ends_with(b" FROM system.one") || source.is_empty() {
        1
    } else {
        2
    }
}

async fn serve_pending_history_insert(listener: Listener, probe: PendingInsertProbe) {
    let [work, control] = serve_bootstrap(&listener, 5).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
    serve_marker_create(
        &listener,
        &work,
        AcquisitionScenario::Confirmed,
        &CancelToken::new(),
    )
    .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 7).await;
    serve_write_history_observation(&listener, &control, 10, OTHER_MARKER_RUN, true).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 16).await;
    serve_history_migration_grants(&listener, &control, 19, true).await;
    serve_history_settings_alter(&listener, &work, HistoryDurabilityProbe::Acknowledged).await;
    serve_write_history_observation(&listener, &control, 20, OTHER_MARKER_RUN, true).await;
    serve_pending_history_snapshot(&listener, &control, 26, probe, HistoryFixtureRow::Absent).await;
    serve_pending_history_preflight(&listener, &control, 38, probe).await;
    if !matches!(probe, PendingInsertProbe::TriggeredView) {
        let (mut socket, _) = accept(&listener).await;
        let (headers, sql) = read_request(&mut socket).await;
        let parameters = request_parameters(&headers);
        assert_eq!(parameters["session_id"], work);
        assert_eq!(parameters["session_check"], "1");
        assert_eq!(parameters["implicit_table_at_top_level"], "");
        assert_eq!(pending_insert_source_count(&HashMap::new(), b"SELECT 1"), 2);
        assert_eq!(pending_insert_source_count(&parameters, &sql), 1);
        assert_eq!(parameters["async_insert"], "0");
        let query_id = &parameters["query_id"];
        assert!(query_id.ends_with("-w3"));
        assert_eq!(
            sql,
            b"INSERT INTO `events`.`history` (installed_rank, version, description, type, script, checksum, \
              installed_by, installed_on, execution_time, success) SELECT 1, unhex('31'), \
              unhex('69742773207265616479'), unhex('53514C'), unhex('56315F5F72656164792E73716C'), \
              42, unhex('72756E6E6572'), fromUnixTimestamp64Milli(725, 'UTC'), 0, false FROM system.one"
        );
        if matches!(probe, PendingInsertProbe::LostAcknowledgement) {
            socket.shutdown().await.unwrap();
            serve_marker_settlement(
                &listener,
                &control,
                query_id,
                AcquisitionScenario::LostAcknowledgement,
                &CancelToken::new(),
                45,
            )
            .await;
        } else {
            send_ok(&mut socket, query_id, "").await;
            serve_pending_history_snapshot(
                &listener,
                &control,
                45,
                probe,
                HistoryFixtureRow::Pending,
            )
            .await;
            if matches!(
                probe,
                PendingInsertProbe::SuccessMutation
                    | PendingInsertProbe::UnconfirmedSuccess
                    | PendingInsertProbe::LostSuccessAcknowledgement
            ) {
                serve_history_success(&listener, &work, &control, query_id, 57, probe).await;
            }
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn serve_history_settlement(
    listener: &Listener,
    control: &str,
    work_id: &str,
    start: u32,
    changes_present: bool,
) {
    serve_pending_history_mutations(listener, control, start, changes_present).await;
    serve_system_policy_probe(listener, control, start + 5, PolicyProbe::Empty).await;
    let prefix = work_id.trim_end_matches(|character: char| character.is_ascii_digit());
    let work_query = format!(
        "SELECT toString(count()) AS active_work FROM system.processes \
         WHERE startsWith(query_id, '{prefix}') FORMAT JSON"
    );
    let idle = r#"{"meta":[{"name":"active_work","type":"String"}],"rows":1,"data":[{"active_work":"0"}]}"#;
    serve_history_durability_read(listener, control, start + 6, &work_query, idle).await;
}

async fn serve_history_success(
    listener: &Listener,
    work: &str,
    control: &str,
    pending_id: &str,
    start: u32,
    probe: PendingInsertProbe,
) {
    let changes_present = match probe {
        PendingInsertProbe::StorageWriteLifecycle(fixture) => fixture.changes_after_work(),
        PendingInsertProbe::SecondStorageFile { .. } => false,
        _ => true,
    };
    serve_pending_history_snapshot(listener, control, start, probe, HistoryFixtureRow::Pending)
        .await;
    serve_history_settlement(listener, control, pending_id, start + 12, changes_present).await;
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    let query_id = &parameters["query_id"];
    let suffix = match probe {
        PendingInsertProbe::StorageWriteLifecycle(
            StorageScriptFixture::AlterComment
            | StorageScriptFixture::Create
            | StorageScriptFixture::Drop,
        )
        | PendingInsertProbe::FacadeCreate => "-w5",
        PendingInsertProbe::StorageWriteLifecycle(StorageScriptFixture::InsertAndDrop) => "-w6",
        PendingInsertProbe::StorageWriteLifecycle(
            StorageScriptFixture::CreateInsertDrop | StorageScriptFixture::CreateRenameRoundTrip,
        ) => "-w7",
        PendingInsertProbe::SecondStorageFile { .. } => "-w8",
        _ => "-w4",
    };
    assert!(query_id.ends_with(suffix));
    assert_eq!(parameters["session_id"], work);
    assert_eq!(parameters["mutations_sync"], "1");
    assert_eq!(parameters["alter_update_mode"], "heavy");
    assert_eq!(parameters["session_check"], "1");
    let rank = if matches!(probe, PendingInsertProbe::SecondStorageFile { .. }) {
        2
    } else {
        1
    };
    let prefix = "ALTER TABLE `events`.`history` UPDATE success = true, execution_time = ";
    let suffix = format!(" WHERE installed_rank = {rank} AND success = false");
    let wire_execution_time = std::str::from_utf8(&sql)
        .unwrap()
        .strip_prefix(prefix)
        .unwrap()
        .strip_suffix(&suffix)
        .unwrap();
    let execution_time: i32 = wire_execution_time.parse().unwrap();
    assert_eq!(wire_execution_time, execution_time.to_string());
    if matches!(probe, PendingInsertProbe::FacadeCreate) {
        assert!(execution_time >= 0);
    } else {
        assert_eq!(execution_time, 150);
    }
    if matches!(probe, PendingInsertProbe::LostSuccessAcknowledgement) {
        socket.shutdown().await.unwrap();
        serve_marker_settlement(
            listener,
            control,
            query_id,
            AcquisitionScenario::LostAcknowledgement,
            &CancelToken::new(),
            start + 19,
        )
        .await;
        return;
    }
    send_ok(&mut socket, query_id, "").await;
    serve_history_settlement(listener, control, pending_id, start + 19, changes_present).await;
    let state = if matches!(probe, PendingInsertProbe::UnconfirmedSuccess) {
        HistoryFixtureRow::Pending
    } else {
        HistoryFixtureRow::SuccessfulMeasured(execution_time)
    };
    serve_pending_history_snapshot(listener, control, start + 26, probe, state).await;
}

async fn pending_history_insert(probe: PendingInsertProbe) {
    use crate::clickhouse::{
        history_contents::MigrationHistoryEntry,
        marker_lock::{RecordPendingError, RecordSuccessError, acquire_marker},
    };

    let listener = Listener::bind().await.lenient();
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port()
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(serve_pending_history_insert(listener, probe));
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let cancel = CancelToken::new();
    let held = acquire_marker(bound, &cancel).await.unwrap();
    let durable = held
        .prepare_durable_history_for_migration("history", &cancel)
        .await
        .unwrap();
    let result = durable
        .record_pending(
            MigrationHistoryEntry {
                version: "1",
                description: "it's ready",
                script: "V1__ready.sql",
                checksum: 42,
                installed_by: "runner",
                installed_on_ms: 725,
            },
            &cancel,
        )
        .await;
    match probe {
        PendingInsertProbe::Confirmed => {
            let pending = result.unwrap();
            assert_eq!(pending.installed_rank(), 1);
            assert_eq!(pending.history_uuid().as_str(), OTHER_MARKER_RUN);
        }
        PendingInsertProbe::SuccessMutation
        | PendingInsertProbe::UnconfirmedSuccess
        | PendingInsertProbe::LostSuccessAcknowledgement => {
            let pending = result.unwrap().simulate_completed_work_for_fixture();
            let success = pending
                .record_success(Duration::from_millis(150), &cancel)
                .await;
            match probe {
                PendingInsertProbe::SuccessMutation => {
                    assert_eq!(success.unwrap().table_uuid().as_str(), OTHER_MARKER_RUN);
                }
                PendingInsertProbe::UnconfirmedSuccess => {
                    assert!(matches!(success, Err(RecordSuccessError::HistoryChanged)));
                }
                PendingInsertProbe::LostSuccessAcknowledgement => {
                    assert!(matches!(success, Err(RecordSuccessError::Write(_))));
                }
                _ => unreachable!(),
            }
        }
        PendingInsertProbe::StorageWriteLifecycle(_)
        | PendingInsertProbe::SecondStorageFile { .. }
        | PendingInsertProbe::FacadeCreate
        | PendingInsertProbe::ReadOnlyTwoFailures
        | PendingInsertProbe::ReplayWithoutExactEvidence => unreachable!(),
        PendingInsertProbe::ChangedRow => {
            assert!(matches!(result, Err(RecordPendingError::HistoryChanged)));
        }
        PendingInsertProbe::TriggeredView => {
            assert!(matches!(result, Err(RecordPendingError::Target)));
        }
        PendingInsertProbe::LostAcknowledgement => {
            assert!(matches!(result, Err(RecordPendingError::Write(_))));
        }
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn pending_history_insert_requires_exact_readback_and_keeps_uncertain_marker() {
    run(async {
        for probe in [
            PendingInsertProbe::Confirmed,
            PendingInsertProbe::ChangedRow,
            PendingInsertProbe::TriggeredView,
            PendingInsertProbe::LostAcknowledgement,
        ] {
            pending_history_insert(probe).await;
        }
    });
}

#[test]
fn history_success_requires_settlement_and_exact_durable_readback() {
    run(async {
        for probe in [
            PendingInsertProbe::SuccessMutation,
            PendingInsertProbe::UnconfirmedSuccess,
            PendingInsertProbe::LostSuccessAcknowledgement,
        ] {
            pending_history_insert(probe).await;
        }
    });
}

#[derive(Clone, Copy)]
enum WriteTargetProbe {
    Vacant,
    Local,
    Detached,
    Undisclosed,
    MissingGrant,
    HistoryLayout,
    ColumnExpression,
    StoredConstraint,
    MemoryRetention,
    UnsignedOverflow,
    NonnullableNull,
    ReplacementUuid,
    TriggeredView,
}

async fn serve_storage_target(
    listener: &Listener,
    control: &str,
    start: u32,
    probe: WriteTargetProbe,
) {
    serve_named_storage_target(listener, control, start, probe, "changes").await;
}

async fn serve_named_storage_target(
    listener: &Listener,
    control: &str,
    start: u32,
    probe: WriteTargetProbe,
    name: &str,
) {
    use serde_json::{Value, json};

    serve_system_policy_probe(listener, control, start, PolicyProbe::Empty).await;
    serve_mutation_database_definition(listener, control, MutationProbe::Empty, start + 1).await;
    let result = u8::from(!matches!(probe, WriteTargetProbe::MissingGrant));
    serve_history_durability_read(
        listener,
        control,
        start + 2,
        "CHECK GRANT SHOW TABLES ON `events`.*",
        &grant_response(result),
    )
    .await;
    if result == 0 {
        return;
    }
    let local = matches!(
        probe,
        WriteTargetProbe::Local
            | WriteTargetProbe::HistoryLayout
            | WriteTargetProbe::ColumnExpression
            | WriteTargetProbe::StoredConstraint
            | WriteTargetProbe::MemoryRetention
            | WriteTargetProbe::UnsignedOverflow
            | WriteTargetProbe::NonnullableNull
            | WriteTargetProbe::ReplacementUuid
            | WriteTargetProbe::TriggeredView
    );
    let (dependency_databases, dependency_tables) =
        if matches!(probe, WriteTargetProbe::TriggeredView) {
            (vec!["events"], vec!["event_view"])
        } else {
            (vec![], vec![])
        };
    let engine = if matches!(probe, WriteTargetProbe::MemoryRetention) {
        "Memory"
    } else {
        "MergeTree"
    };
    let uuid = if matches!(probe, WriteTargetProbe::ReplacementUuid) {
        NEW_MARKER_UUID
    } else {
        CHANGES_UUID
    };
    let rows = if local {
        vec![json!({
            "table_uuid": uuid, "engine": engine,
            "dependencies_database": dependency_databases, "dependencies_table": dependency_tables,
        })]
    } else {
        vec![]
    };
    let catalog = json!({
        "meta": [
            {"name": "table_uuid", "type": "String"}, {"name": "engine", "type": "String"},
            {"name": "dependencies_database", "type": "Array(String)"},
            {"name": "dependencies_table", "type": "Array(String)"},
        ],
        "rows": rows.len(), "data": rows,
    });
    serve_history_durability_read(
        listener, control, start + 3,
        &format!("SELECT toString(uuid) AS table_uuid, engine, dependencies_database, dependencies_table FROM system.tables WHERE database = currentDatabase() AND name = '{name}' FORMAT JSON"),
        &catalog.to_string(),
    ).await;
    let rows = if matches!(probe, WriteTargetProbe::Detached) {
        vec![json!({"table_uuid": NEW_MARKER_UUID})]
    } else {
        vec![]
    };
    let detached = json!({
        "meta": [{"name": "table_uuid", "type": "String"}],
        "rows": rows.len(), "data": rows,
    });
    serve_history_durability_read(
        listener, control, start + 4,
        &format!("SELECT toString(uuid) AS table_uuid FROM system.detached_tables WHERE database = currentDatabase() AND table = '{name}' FORMAT JSON"),
        &detached.to_string(),
    ).await;
    if matches!(probe, WriteTargetProbe::Detached) {
        return;
    }
    let exists = u8::from(local || matches!(probe, WriteTargetProbe::Undisclosed));
    serve_history_durability_read(
        listener,
        control,
        start + 5,
        &format!("EXISTS TABLE `events`.`{name}` FORMAT JSON"),
        &grant_response(exists),
    )
    .await;
    if local {
        serve_history_durability_read(
            listener,
            control,
            start + 6,
            &format!("CHECK GRANT SHOW COLUMNS ON `events`.`{name}`"),
            &grant_response(1),
        )
        .await;
        let mut layout: Value = serde_json::from_str(&live_history_column_response(
            HistoryVisibilityProbe::LiveLayout,
        ))
        .unwrap();
        if !matches!(probe, WriteTargetProbe::HistoryLayout) {
            let first = layout["data"][0].clone();
            layout["rows"] = json!(1);
            layout["data"] = json!([first]);
            layout["data"][0]["name"] = json!("value");
            if matches!(probe, WriteTargetProbe::UnsignedOverflow) {
                layout["data"][0]["type"] = json!("UInt8");
            }
            if matches!(probe, WriteTargetProbe::ColumnExpression) {
                layout["data"][0]["default_type"] = json!("DEFAULT");
                layout["data"][0]["default_expression"] = json!("1");
            }
        }
        serve_history_durability_read(
            listener,
            control,
            start + 7,
            &format!("DESCRIBE TABLE `events`.`{name}` FORMAT JSON"),
            &layout.to_string(),
        )
        .await;
    }
}

async fn storage_target_observation(probe: WriteTargetProbe) {
    use super::{StorageObservation, StoragePrivilege};

    let listener = Listener::bind().await;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port(),
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let [_, control] = serve_bootstrap(&listener, 5).await;
        serve_storage_target(&listener, &control, 3, probe).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), accept(&listener))
                .await
                .is_err()
        );
    });
    let mut bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let result = bound
        .observe_storage_target("changes", "history", StoragePrivilege::DropTable, 1)
        .await;
    match probe {
        WriteTargetProbe::Vacant => assert!(matches!(result, Ok(StorageObservation::Vacant))),
        WriteTargetProbe::Local
        | WriteTargetProbe::ColumnExpression
        | WriteTargetProbe::TriggeredView => {
            let StorageObservation::Local {
                uuid,
                has_triggered_views,
                has_column_expressions,
                ..
            } = result.unwrap()
            else {
                panic!("expected local storage target");
            };
            assert_eq!(uuid.as_str(), CHANGES_UUID);
            assert_eq!(
                has_column_expressions,
                matches!(probe, WriteTargetProbe::ColumnExpression)
            );
            assert_eq!(
                has_triggered_views,
                matches!(probe, WriteTargetProbe::TriggeredView)
            );
        }
        WriteTargetProbe::MissingGrant => {
            assert!(matches!(
                result,
                Err(TransportError::WriteCatalogVisibility)
            ));
        }
        _ => assert!(matches!(result, Err(TransportError::WriteCatalogTarget))),
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn storage_target_checks_metadata_visibility_and_direct_object_state() {
    run(async {
        for probe in [
            WriteTargetProbe::Vacant,
            WriteTargetProbe::Local,
            WriteTargetProbe::Detached,
            WriteTargetProbe::Undisclosed,
            WriteTargetProbe::MissingGrant,
            WriteTargetProbe::HistoryLayout,
            WriteTargetProbe::ColumnExpression,
            WriteTargetProbe::TriggeredView,
        ] {
            storage_target_observation(probe).await;
        }
    });
}

async fn unsafe_storage_target_never_records_pending_history(probe: WriteTargetProbe) {
    use crate::{
        checksum::calculate_checksum,
        clickhouse::{history_contents::MigrationHistoryEntry, marker_lock::acquire_marker},
    };

    let insert = matches!(
        probe,
        WriteTargetProbe::ColumnExpression
            | WriteTargetProbe::StoredConstraint
            | WriteTargetProbe::MemoryRetention
            | WriteTargetProbe::UnsignedOverflow
            | WriteTargetProbe::NonnullableNull
    );
    let listener = Listener::bind().await;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port(),
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let [work, control] = serve_bootstrap(&listener, 5).await;
        serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
        serve_marker_create(
            &listener,
            &work,
            AcquisitionScenario::Confirmed,
            &CancelToken::new(),
        )
        .await;
        serve_marker_observation(&listener, &control, MarkerScenario::Owned, 7).await;
        serve_marker_observation(&listener, &control, MarkerScenario::Owned, 10).await;
        if insert {
            serve_literal_insert_grant(&listener, &control, 13).await;
        } else {
            serve_history_durability_read(
                &listener,
                &control,
                13,
                "CHECK GRANT DROP TABLE ON `events`.`changes`",
                r#"{"meta":[{"name":"result","type":"UInt8"}],"rows":1,"data":[{"result":1}]}"#,
            )
            .await;
        }
        serve_storage_target(&listener, &control, 14, probe).await;
        let definition = match probe {
            WriteTargetProbe::StoredConstraint => Some(InsertDefinitionProbe::Constraint),
            WriteTargetProbe::MemoryRetention => Some(InsertDefinitionProbe::Memory),
            WriteTargetProbe::UnsignedOverflow => Some(InsertDefinitionProbe::Unsigned8),
            WriteTargetProbe::NonnullableNull => Some(InsertDefinitionProbe::Plain),
            _ => None,
        };
        if let Some(definition) = definition {
            serve_literal_insert_definition(&listener, &control, 22, definition).await;
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), accept(&listener))
                .await
                .is_err()
        );
    });
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let cancel = CancelToken::new();
    let marker = acquire_marker(bound, &cancel).await.unwrap();
    let script = "V1__drop_changes.sql";
    let source = match probe {
        WriteTargetProbe::UnsignedOverflow => "INSERT INTO changes VALUES (256)",
        WriteTargetProbe::NonnullableNull => "INSERT INTO changes VALUES (NULL)",
        _ if insert => "INSERT INTO changes VALUES (1)",
        _ => "DROP TABLE changes",
    };
    let result = marker
        .prepare_local_storage_migration(
            source,
            "history",
            MigrationHistoryEntry {
                version: "1",
                description: "drop changes",
                script,
                checksum: calculate_checksum(script, source.as_bytes()).unwrap(),
                installed_by: "runner",
                installed_on_ms: 725,
            },
            &cancel,
        )
        .await;
    let Err(error) = result else {
        panic!("expected the checked storage preflight to refuse");
    };
    assert_unsafe_storage_error(probe, error);
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

fn assert_unsafe_storage_error(
    probe: WriteTargetProbe,
    error: crate::clickhouse::marker_lock::StorageWriteError,
) {
    use crate::clickhouse::marker_lock::StorageWriteError;

    match probe {
        WriteTargetProbe::ColumnExpression => {
            assert!(matches!(
                error,
                StorageWriteError::TargetChanged { ordinal: 1, .. }
            ));
        }
        WriteTargetProbe::UnsignedOverflow | WriteTargetProbe::NonnullableNull => {
            use crate::clickhouse::insert_policy::LiteralTypeError;

            let expected = if matches!(probe, WriteTargetProbe::UnsignedOverflow) {
                "UInt8"
            } else {
                "Int32"
            };
            assert!(matches!(
                error,
                StorageWriteError::LiteralTypes {
                    ordinal: 1,
                    source: LiteralTypeError::Value { row: 1, column, type_name }
                } if column == "value" && type_name == expected
            ));
        }
        _ => {
            assert!(matches!(
                error,
                StorageWriteError::Catalog {
                    ordinal: 1,
                    source: TransportError::WriteCatalogTarget
                }
            ));
        }
    }
}

#[test]
fn unsafe_local_storage_targets_refuse_before_pending_history() {
    run(async {
        for probe in [
            WriteTargetProbe::HistoryLayout,
            WriteTargetProbe::ColumnExpression,
            WriteTargetProbe::StoredConstraint,
            WriteTargetProbe::MemoryRetention,
            WriteTargetProbe::UnsignedOverflow,
            WriteTargetProbe::NonnullableNull,
        ] {
            unsafe_storage_target_never_records_pending_history(probe).await;
        }
    });
}

#[derive(Clone, Copy)]
enum StorageScriptFixture {
    AlterComment,
    Create,
    CreateInsertDrop,
    CreateRenameRoundTrip,
    Drop,
    InsertAndDrop,
}

impl StorageScriptFixture {
    fn source(self) -> &'static str {
        match self {
            Self::AlterComment => "ALTER TABLE changes MODIFY COMMENT 'Owner''s events'",
            Self::Create => "CREATE TABLE changes (value Int32) ENGINE = MergeTree ORDER BY value",
            Self::CreateInsertDrop => {
                "CREATE TABLE changes (value Int32) ENGINE = MergeTree ORDER BY value; INSERT INTO changes (value) VALUES (0), (-2); DROP TABLE changes"
            }
            Self::CreateRenameRoundTrip => {
                "CREATE TABLE changes (value Int32) ENGINE = MergeTree ORDER BY value; RENAME TABLE changes TO renamed; RENAME TABLE renamed TO changes"
            }
            Self::Drop => "DROP TABLE changes",
            Self::InsertAndDrop => {
                "INSERT INTO changes (value) VALUES (0), (-2); DROP TABLE changes"
            }
        }
    }

    fn changes_before_work(self) -> bool {
        matches!(self, Self::AlterComment | Self::Drop | Self::InsertAndDrop)
    }

    fn changes_after_work(self) -> bool {
        matches!(
            self,
            Self::AlterComment | Self::Create | Self::CreateRenameRoundTrip
        )
    }

    fn checksum(self) -> i32 {
        crate::checksum::calculate_checksum("V1__ready.sql", self.source().as_bytes()).unwrap()
    }
}

async fn serve_storage_drop_lifecycle(
    listener: Listener,
    release: MarkerReleaseScenario,
    fixture: StorageScriptFixture,
) {
    let [work, control] = serve_bootstrap(&listener, 5).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
    serve_marker_create(
        &listener,
        &work,
        AcquisitionScenario::Confirmed,
        &CancelToken::new(),
    )
    .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 7).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 10).await;
    let mixed = matches!(fixture, StorageScriptFixture::InsertAndDrop);
    let offset = if mixed {
        serve_literal_insert_grant(&listener, &control, 13).await;
        serve_storage_target(&listener, &control, 14, WriteTargetProbe::Local).await;
        serve_literal_insert_definition(&listener, &control, 22, InsertDefinitionProbe::Plain)
            .await;
        10
    } else {
        0
    };
    serve_history_durability_read(
        &listener,
        &control,
        13 + offset,
        "CHECK GRANT DROP TABLE ON `events`.`changes`",
        r#"{"meta":[{"name":"result","type":"UInt8"}],"rows":1,"data":[{"result":1}]}"#,
    )
    .await;
    serve_storage_target(&listener, &control, 14 + offset, WriteTargetProbe::Local).await;
    serve_write_history_observation(&listener, &control, 22 + offset, OTHER_MARKER_RUN, true).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 28 + offset).await;
    serve_history_migration_grants(&listener, &control, 31 + offset, true).await;
    serve_history_settings_alter(&listener, &work, HistoryDurabilityProbe::Acknowledged).await;
    serve_write_history_observation(&listener, &control, 32 + offset, OTHER_MARKER_RUN, true).await;
    let probe = PendingInsertProbe::StorageWriteLifecycle(fixture);
    serve_pending_history_snapshot(
        &listener,
        &control,
        38 + offset,
        probe,
        HistoryFixtureRow::Absent,
    )
    .await;
    serve_pending_history_preflight(&listener, &control, 50 + offset, probe).await;

    let (mut socket, _) = accept(&listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], work);
    assert!(parameters["query_id"].ends_with("-w3"));
    assert!(sql.starts_with(b"INSERT INTO `events`.`history`"));
    assert!(
        String::from_utf8(sql)
            .unwrap()
            .contains(&format!(", {},", fixture.checksum()))
    );
    send_ok(&mut socket, &parameters["query_id"], "").await;
    serve_pending_history_snapshot(
        &listener,
        &control,
        57 + offset,
        probe,
        HistoryFixtureRow::Pending,
    )
    .await;
    let offset = if mixed {
        serve_marker_observation(&listener, &control, MarkerScenario::Owned, 69 + offset).await;
        serve_storage_target(&listener, &control, 72 + offset, WriteTargetProbe::Local).await;
        serve_literal_insert_definition(
            &listener,
            &control,
            80 + offset,
            InsertDefinitionProbe::Plain,
        )
        .await;
        serve_literal_insert(&listener, &work, 4).await;
        offset + 12
    } else {
        offset
    };
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 69 + offset).await;
    serve_storage_target(&listener, &control, 72 + offset, WriteTargetProbe::Local).await;
    let (mut socket, _) = accept(&listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], work);
    assert_eq!(parameters["ignore_drop_queries_probability"], "0");
    assert!(parameters["query_id"].ends_with(if mixed { "-w5" } else { "-w4" }));
    assert_eq!(sql, b"DROP TABLE `events`.`changes` SYNC");
    send_ok(&mut socket, &parameters["query_id"], "").await;
    serve_storage_target(&listener, &control, 80 + offset, WriteTargetProbe::Vacant).await;
    serve_history_success(
        &listener,
        &work,
        &control,
        &parameters["query_id"],
        86 + offset,
        probe,
    )
    .await;
    serve_history_settlement(
        &listener,
        &control,
        &parameters["query_id"],
        124 + offset,
        false,
    )
    .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 131 + offset).await;
    serve_marker_drop(&listener, &work, release, if mixed { 7 } else { 6 }).await;
    let marker = if matches!(release, MarkerReleaseScenario::Removed) {
        MarkerScenario::Absent
    } else {
        MarkerScenario::Owned
    };
    serve_marker_observation(&listener, &control, marker, 134 + offset).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn checked_local_storage_drop_lifecycle(
    release: MarkerReleaseScenario,
    fixture: StorageScriptFixture,
) {
    use crate::clickhouse::{
        history_contents::MigrationHistoryEntry,
        marker_lock::{CompletedReleaseError, ReleaseError, acquire_marker},
    };

    let listener = Listener::bind().await;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port(),
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(serve_storage_drop_lifecycle(listener, release, fixture));
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let cancel = CancelToken::new();
    let marker = acquire_marker(bound, &cancel).await.unwrap();
    let pending = marker
        .prepare_local_storage_migration(
            fixture.source(),
            "history",
            MigrationHistoryEntry {
                version: "1",
                description: "it's ready",
                script: "V1__ready.sql",
                checksum: fixture.checksum(),
                installed_by: "runner",
                installed_on_ms: 725,
            },
            &cancel,
        )
        .await
        .unwrap();
    let executed = pending.execute(&cancel).await.unwrap();
    let durable = executed
        .record_success(Duration::from_millis(150), &cancel)
        .await
        .unwrap();
    assert_eq!(durable.table_uuid().as_str(), OTHER_MARKER_RUN);
    let result = durable.release(&cancel).await;
    if matches!(release, MarkerReleaseScenario::Removed) {
        result.unwrap();
    } else {
        assert!(matches!(
            result,
            Err(CompletedReleaseError::Release(ReleaseError::StillPresent))
        ));
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn checked_local_storage_drop_verifies_success_and_completed_marker_release() {
    run(async {
        checked_local_storage_drop_lifecycle(
            MarkerReleaseScenario::Removed,
            StorageScriptFixture::Drop,
        )
        .await;
        checked_local_storage_drop_lifecycle(
            MarkerReleaseScenario::IgnoredDrop,
            StorageScriptFixture::Drop,
        )
        .await;
    });
}

async fn serve_literal_insert_grant(listener: &Listener, control: &str, sequence: u32) {
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    let query_id = &parameters["query_id"];
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["deduplicate_insert"], "disable");
    assert_eq!(parameters["input_format_null_as_default"], "0");
    assert_eq!(parameters["deduplicate_insert_select"], "disable");
    assert_eq!(parameters["output_format"], "JSON");
    assert_eq!(parameters["input_format_values_interpret_expressions"], "0");
    assert_eq!(
        parameters["input_format_values_deduce_templates_of_expressions"],
        "0"
    );
    assert!(query_id.ends_with(&format!("-c{sequence}")));
    assert_eq!(sql, b"CHECK GRANT INSERT ON `events`.`changes`");
    let grant = r#"{"meta":[{"name":"result","type":"UInt8"}],"rows":1,"data":[{"result":1}]}"#;
    send_ok(&mut socket, query_id, grant).await;
}

enum InsertDefinitionProbe {
    Plain,
    ReplacementUuid,
    DifferentOrder,
    Unsigned8,
    Constraint,
    Memory,
}

async fn serve_literal_insert_definition(
    listener: &Listener,
    control: &str,
    sequence: u32,
    probe: InsertDefinitionProbe,
) {
    serve_named_insert_definition(listener, control, sequence, probe, "changes").await;
}

async fn serve_named_insert_definition(
    listener: &Listener,
    control: &str,
    sequence: u32,
    probe: InsertDefinitionProbe,
    name: &str,
) {
    use serde_json::json;

    let definition = match probe {
        InsertDefinitionProbe::Plain | InsertDefinitionProbe::ReplacementUuid => {
            "(`value` Int32) ENGINE = MergeTree ORDER BY value SETTINGS non_replicated_deduplication_window = 100"
        }
        InsertDefinitionProbe::Constraint => {
            "(`value` Int32, CONSTRAINT positive CHECK value > 0) ENGINE = MergeTree ORDER BY value"
        }
        InsertDefinitionProbe::Memory => "(`value` Int32) ENGINE = Memory",
        InsertDefinitionProbe::DifferentOrder => {
            "(`value` Int32) ENGINE = MergeTree ORDER BY tuple()"
        }
        InsertDefinitionProbe::Unsigned8 => "(`value` UInt8) ENGINE = MergeTree ORDER BY value",
    };
    let uuid = if matches!(probe, InsertDefinitionProbe::ReplacementUuid) {
        NEW_MARKER_UUID
    } else {
        CHANGES_UUID
    };
    let body = json!({
        "meta": [{"name": "statement", "type": "String"}],
        "rows": 1,
        "data": [{"statement": format!(
            "CREATE TABLE `events`.`{name}` UUID '{uuid}' {definition}"
        )}],
    });
    serve_history_durability_read(
        listener,
        control,
        sequence,
        &format!("SHOW CREATE TABLE `events`.`{name}` FORMAT JSON"),
        &body.to_string(),
    )
    .await;
}

async fn serve_literal_insert(listener: &Listener, work: &str, sequence: u32) {
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    let query_id = &parameters["query_id"];
    assert_eq!(parameters["session_id"], work);
    assert_eq!(parameters["session_check"], "1");
    assert_eq!(parameters["deduplicate_insert"], "disable");
    assert_eq!(parameters["input_format_null_as_default"], "0");
    assert_eq!(parameters["deduplicate_insert_select"], "disable");
    assert_eq!(parameters["async_insert"], "0");
    assert_eq!(parameters["input_format_values_interpret_expressions"], "0");
    assert_eq!(
        parameters["input_format_values_deduce_templates_of_expressions"],
        "0"
    );
    assert!(query_id.ends_with(&format!("-w{sequence}")));
    assert_eq!(
        sql,
        b"INSERT INTO `events`.`changes` (`value`) VALUES (0), (-2)"
    );
    send_ok(&mut socket, query_id, "").await;
}

#[test]
fn checked_literal_insert_and_drop_share_the_verified_history_lifecycle() {
    run(checked_local_storage_drop_lifecycle(
        MarkerReleaseScenario::Removed,
        StorageScriptFixture::InsertAndDrop,
    ));
}

#[derive(Clone, Copy)]
enum PlainCreateProbe {
    Created,
    WrongLayout,
    EngineDenied,
    FileCatalog,
    ReplacedBeforeInsert,
    RenameRoundTrip,
    RenameWrongUuid,
    NextFile { changed_previous: bool },
}

impl PlainCreateProbe {
    fn fixture(self) -> StorageScriptFixture {
        match self {
            Self::FileCatalog | Self::ReplacedBeforeInsert => {
                StorageScriptFixture::CreateInsertDrop
            }
            Self::RenameRoundTrip | Self::RenameWrongUuid => {
                StorageScriptFixture::CreateRenameRoundTrip
            }
            _ => StorageScriptFixture::Create,
        }
    }
}

async fn serve_plain_create_lifecycle(listener: Listener, probe: PlainCreateProbe) {
    let [work, control] = serve_bootstrap(&listener, 5).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
    serve_marker_create(
        &listener,
        &work,
        AcquisitionScenario::Confirmed,
        &CancelToken::new(),
    )
    .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 7).await;
    let Some(offset) = serve_plain_create_preflight(&listener, &control, probe).await else {
        return;
    };
    serve_write_history_observation(&listener, &control, 20 + offset, OTHER_MARKER_RUN, true).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 26 + offset).await;
    serve_history_migration_grants(&listener, &control, 29 + offset, true).await;
    serve_history_settings_alter(&listener, &work, HistoryDurabilityProbe::Acknowledged).await;
    serve_write_history_observation(&listener, &control, 30 + offset, OTHER_MARKER_RUN, true).await;
    let history_probe = PendingInsertProbe::StorageWriteLifecycle(probe.fixture());
    serve_pending_history_snapshot(
        &listener,
        &control,
        36 + offset,
        history_probe,
        HistoryFixtureRow::Absent,
    )
    .await;
    serve_pending_history_preflight(&listener, &control, 48 + offset, history_probe).await;
    let (mut socket, _) = accept(&listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], work);
    assert!(parameters["query_id"].ends_with("-w3"));
    assert!(sql.starts_with(b"INSERT INTO `events`.`history`"));
    send_ok(&mut socket, &parameters["query_id"], "").await;
    serve_pending_history_snapshot(
        &listener,
        &control,
        55 + offset,
        history_probe,
        HistoryFixtureRow::Pending,
    )
    .await;

    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 67 + offset).await;
    serve_storage_target(&listener, &control, 70 + offset, WriteTargetProbe::Vacant).await;
    let (mut socket, _) = accept(&listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    let query_id = &parameters["query_id"];
    assert_eq!(parameters["session_id"], work);
    assert_eq!(parameters["create_if_not_exists"], "0");
    assert!(query_id.ends_with("-w4"));
    assert_eq!(
        sql,
        b"CREATE TABLE `events`.`changes` (`value` Int32) ENGINE = MergeTree ORDER BY `value`"
    );
    send_ok(&mut socket, query_id, "").await;
    serve_storage_target(&listener, &control, 76 + offset, WriteTargetProbe::Local).await;
    let definition = if matches!(probe, PlainCreateProbe::WrongLayout) {
        InsertDefinitionProbe::DifferentOrder
    } else {
        InsertDefinitionProbe::Plain
    };
    serve_literal_insert_definition(&listener, &control, 84 + offset, definition).await;

    if matches!(
        probe,
        PlainCreateProbe::Created | PlainCreateProbe::NextFile { .. }
    ) {
        serve_history_success(&listener, &work, &control, query_id, 85, history_probe).await;
        if let PlainCreateProbe::NextFile { changed_previous } = probe {
            serve_second_storage_file(&listener, &work, &control, changed_previous).await;
        } else {
            serve_history_settlement(&listener, &control, query_id, 123, true).await;
            serve_marker_observation(&listener, &control, MarkerScenario::Owned, 130).await;
            serve_marker_drop(&listener, &work, MarkerReleaseScenario::Removed, 6).await;
            serve_marker_observation(&listener, &control, MarkerScenario::Absent, 133).await;
        }
    } else if matches!(
        probe,
        PlainCreateProbe::RenameRoundTrip | PlainCreateProbe::RenameWrongUuid
    ) {
        serve_projected_rename_round_trip(&listener, &work, &control, probe, history_probe).await;
    } else if offset > 0 {
        serve_projected_insert_and_drop(&listener, &work, &control, probe, history_probe).await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn serve_plain_create_preflight(
    listener: &Listener,
    control: &str,
    probe: PlainCreateProbe,
) -> Option<u32> {
    serve_marker_observation(listener, control, MarkerScenario::Owned, 10).await;
    let grant = if matches!(probe, PlainCreateProbe::EngineDenied) {
        r#"{"meta":[{"name":"result","type":"UInt8"}],"rows":1,"data":[{"result":0}]}"#
    } else {
        r#"{"meta":[{"name":"result","type":"UInt8"}],"rows":1,"data":[{"result":1}]}"#
    };
    serve_history_durability_read(
        listener,
        control,
        13,
        "CHECK GRANT CREATE TABLE, SHOW COLUMNS ON `events`.`changes`, TABLE ENGINE ON MergeTree",
        grant,
    )
    .await;
    if matches!(probe, PlainCreateProbe::EngineDenied) {
        assert!(
            tokio::time::timeout(Duration::from_millis(100), accept(listener))
                .await
                .is_err()
        );
        return None;
    }
    serve_storage_target(listener, control, 14, WriteTargetProbe::Vacant).await;
    if matches!(
        probe,
        PlainCreateProbe::RenameRoundTrip | PlainCreateProbe::RenameWrongUuid
    ) {
        serve_rename_grants(listener, control, 20, "changes", "renamed").await;
        serve_named_storage_target(listener, control, 22, WriteTargetProbe::Vacant, "renamed")
            .await;
        serve_rename_grants(listener, control, 28, "renamed", "changes").await;
        return Some(10);
    }
    let projected = matches!(
        probe,
        PlainCreateProbe::FileCatalog | PlainCreateProbe::ReplacedBeforeInsert
    );
    if projected {
        serve_literal_insert_grant(listener, control, 20).await;
        serve_history_durability_read(
            listener,
            control,
            21,
            "CHECK GRANT DROP TABLE ON `events`.`changes`",
            r#"{"meta":[{"name":"result","type":"UInt8"}],"rows":1,"data":[{"result":1}]}"#,
        )
        .await;
        Some(2)
    } else {
        Some(0)
    }
}

async fn serve_projected_insert_and_drop(
    listener: &Listener,
    work: &str,
    control: &str,
    probe: PlainCreateProbe,
    history_probe: PendingInsertProbe,
) {
    serve_marker_observation(listener, control, MarkerScenario::Owned, 87).await;
    if matches!(probe, PlainCreateProbe::ReplacedBeforeInsert) {
        serve_storage_target(listener, control, 90, WriteTargetProbe::ReplacementUuid).await;
        serve_literal_insert_definition(
            listener,
            control,
            98,
            InsertDefinitionProbe::ReplacementUuid,
        )
        .await;
        return;
    }
    serve_storage_target(listener, control, 90, WriteTargetProbe::Local).await;
    serve_literal_insert_definition(listener, control, 98, InsertDefinitionProbe::Plain).await;
    serve_literal_insert(listener, work, 5).await;
    serve_marker_observation(listener, control, MarkerScenario::Owned, 99).await;
    serve_storage_target(listener, control, 102, WriteTargetProbe::Local).await;
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    let query_id = &parameters["query_id"];
    assert_eq!(parameters["session_id"], work);
    assert!(query_id.ends_with("-w6"));
    assert_eq!(sql, b"DROP TABLE `events`.`changes` SYNC");
    send_ok(&mut socket, query_id, "").await;
    serve_storage_target(listener, control, 110, WriteTargetProbe::Vacant).await;
    serve_history_success(listener, work, control, query_id, 116, history_probe).await;
    serve_history_settlement(listener, control, query_id, 154, false).await;
    serve_marker_observation(listener, control, MarkerScenario::Owned, 161).await;
    serve_marker_drop(listener, work, MarkerReleaseScenario::Removed, 8).await;
    serve_marker_observation(listener, control, MarkerScenario::Absent, 164).await;
}

async fn serve_rename_grants(
    listener: &Listener,
    control: &str,
    start: u32,
    source: &str,
    destination: &str,
) {
    serve_history_durability_read(
        listener,
        control,
        start,
        &format!("CHECK GRANT SELECT, DROP TABLE ON `events`.`{source}`"),
        &grant_response(1),
    )
    .await;
    serve_history_durability_read(
        listener,
        control,
        start + 1,
        &format!("CHECK GRANT CREATE TABLE, INSERT, SHOW COLUMNS ON `events`.`{destination}`"),
        &grant_response(1),
    )
    .await;
}

async fn serve_projected_rename_round_trip(
    listener: &Listener,
    work: &str,
    control: &str,
    probe: PlainCreateProbe,
    history_probe: PendingInsertProbe,
) {
    let wrong_uuid = matches!(probe, PlainCreateProbe::RenameWrongUuid);
    let _ = serve_rename_step(
        listener,
        work,
        control,
        95,
        2,
        ["changes", "renamed"],
        wrong_uuid,
    )
    .await;
    if wrong_uuid {
        return;
    }
    let query_id = serve_rename_step(
        listener,
        work,
        control,
        128,
        3,
        ["renamed", "changes"],
        false,
    )
    .await;
    serve_history_success(listener, work, control, &query_id, 161, history_probe).await;
    serve_history_settlement(listener, control, &query_id, 199, true).await;
    serve_marker_observation(listener, control, MarkerScenario::Owned, 206).await;
    serve_marker_drop(listener, work, MarkerReleaseScenario::Removed, 8).await;
    serve_marker_observation(listener, control, MarkerScenario::Absent, 209).await;
}

async fn serve_rename_step(
    listener: &Listener,
    work: &str,
    control: &str,
    start: u32,
    ordinal: u32,
    [source, destination]: [&str; 2],
    wrong_uuid: bool,
) -> String {
    serve_marker_observation(listener, control, MarkerScenario::Owned, start).await;
    serve_named_storage_target(
        listener,
        control,
        start + 3,
        WriteTargetProbe::Local,
        source,
    )
    .await;
    serve_named_insert_definition(
        listener,
        control,
        start + 11,
        InsertDefinitionProbe::Plain,
        source,
    )
    .await;
    serve_named_storage_target(
        listener,
        control,
        start + 12,
        WriteTargetProbe::Vacant,
        destination,
    )
    .await;
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    let query_id = &parameters["query_id"];
    assert_eq!(parameters["session_id"], work);
    assert!(query_id.ends_with(&format!("-w{}", ordinal + 3)));
    assert_eq!(
        sql,
        format!("RENAME TABLE `events`.`{source}` TO `events`.`{destination}`").as_bytes()
    );
    send_ok(&mut socket, query_id, "").await;

    serve_named_storage_target(
        listener,
        control,
        start + 18,
        WriteTargetProbe::Vacant,
        source,
    )
    .await;
    let (catalog, definition) = if wrong_uuid {
        (
            WriteTargetProbe::ReplacementUuid,
            InsertDefinitionProbe::ReplacementUuid,
        )
    } else {
        (WriteTargetProbe::Local, InsertDefinitionProbe::Plain)
    };
    serve_named_storage_target(listener, control, start + 24, catalog, destination).await;
    serve_named_insert_definition(listener, control, start + 32, definition, destination).await;
    query_id.clone().into_owned()
}

async fn serve_second_storage_file(
    listener: &Listener,
    work: &str,
    control: &str,
    changed_previous: bool,
) {
    let probe = PendingInsertProbe::SecondStorageFile { changed_previous };
    serve_marker_observation(listener, control, MarkerScenario::Owned, 123).await;
    serve_history_durability_read(
        listener,
        control,
        126,
        "CHECK GRANT DROP TABLE ON `events`.`changes`",
        &grant_response(1),
    )
    .await;
    serve_storage_target(listener, control, 127, WriteTargetProbe::Local).await;
    serve_pending_history_snapshot(listener, control, 135, probe, HistoryFixtureRow::Absent).await;
    if changed_previous {
        return;
    }

    serve_pending_history_preflight(listener, control, 147, probe).await;
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], work);
    assert!(parameters["query_id"].ends_with("-w6"));
    assert!(sql.starts_with(b"INSERT INTO `events`.`history`"));
    assert!(
        sql.windows(b"SELECT 2, unhex('32')".len())
            .any(|fragment| fragment == b"SELECT 2, unhex('32')")
    );
    send_ok(&mut socket, &parameters["query_id"], "").await;

    serve_pending_history_snapshot(listener, control, 154, probe, HistoryFixtureRow::Pending).await;
    serve_marker_observation(listener, control, MarkerScenario::Owned, 166).await;
    serve_storage_target(listener, control, 169, WriteTargetProbe::Local).await;
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    let work_id = &parameters["query_id"];
    assert_eq!(parameters["session_id"], work);
    assert!(work_id.ends_with("-w7"));
    assert_eq!(sql, b"DROP TABLE `events`.`changes` SYNC");
    send_ok(&mut socket, work_id, "").await;
    serve_storage_target(listener, control, 177, WriteTargetProbe::Vacant).await;
    serve_history_success(listener, work, control, work_id, 183, probe).await;
    serve_history_settlement(listener, control, work_id, 221, false).await;
    serve_marker_observation(listener, control, MarkerScenario::Owned, 228).await;
    serve_marker_drop(listener, work, MarkerReleaseScenario::Removed, 9).await;
    serve_marker_observation(listener, control, MarkerScenario::Absent, 231).await;
}

async fn plain_create_lifecycle(probe: PlainCreateProbe) {
    use crate::clickhouse::{
        history_contents::MigrationHistoryEntry,
        marker_lock::{StorageWriteError, acquire_marker},
    };

    let listener = Listener::bind().await;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port(),
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(serve_plain_create_lifecycle(listener, probe));
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let cancel = CancelToken::new();
    let marker = acquire_marker(bound, &cancel).await.unwrap();
    let fixture = probe.fixture();
    let pending = marker
        .prepare_local_storage_migration(
            fixture.source(),
            "history",
            MigrationHistoryEntry {
                version: "1",
                description: "it's ready",
                script: "V1__ready.sql",
                checksum: fixture.checksum(),
                installed_by: "runner",
                installed_on_ms: 725,
            },
            &cancel,
        )
        .await;
    if matches!(probe, PlainCreateProbe::EngineDenied) {
        assert!(matches!(
            pending,
            Err(StorageWriteError::Catalog {
                ordinal: 1,
                source: TransportError::WriteCatalogVisibility
            })
        ));
        tokio::time::timeout(Duration::from_secs(4), server)
            .await
            .unwrap()
            .unwrap();
        return;
    }
    let pending = pending.unwrap();
    let result = pending.execute(&cancel).await;
    if let PlainCreateProbe::NextFile { changed_previous } = probe {
        let verified = result
            .unwrap()
            .record_success(Duration::from_millis(150), &cancel)
            .await
            .unwrap();
        complete_second_storage_fixture(verified, changed_previous, &cancel).await;
    } else if matches!(
        probe,
        PlainCreateProbe::Created
            | PlainCreateProbe::FileCatalog
            | PlainCreateProbe::RenameRoundTrip
    ) {
        result
            .unwrap()
            .record_success(Duration::from_millis(150), &cancel)
            .await
            .unwrap()
            .release(&cancel)
            .await
            .unwrap();
    } else if matches!(
        probe,
        PlainCreateProbe::ReplacedBeforeInsert | PlainCreateProbe::RenameWrongUuid
    ) {
        assert!(matches!(
            result,
            Err(StorageWriteError::TargetChanged { ordinal: 2, .. })
        ));
    } else {
        assert!(matches!(
            result,
            Err(StorageWriteError::TargetChanged { ordinal: 1, .. })
        ));
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

async fn complete_second_storage_fixture(
    verified: crate::clickhouse::marker_lock::VerifiedMigration<'_>,
    changed_previous: bool,
    cancel: &CancelToken,
) {
    use crate::clickhouse::{
        history_contents::MigrationHistoryEntry,
        marker_lock::{RecordPendingError, StorageWriteError},
    };

    let next = verified
        .prepare_next_storage_migration(
            StorageScriptFixture::Drop.source(),
            MigrationHistoryEntry {
                version: "2",
                description: "drop it",
                script: "V2__drop.sql",
                checksum: drop_file_checksum(),
                installed_by: "runner",
                installed_on_ms: 726,
            },
            cancel,
        )
        .await;
    if changed_previous {
        assert!(matches!(
            next,
            Err(StorageWriteError::Pending(
                RecordPendingError::HistoryChanged
            ))
        ));
    } else {
        next.unwrap()
            .execute(cancel)
            .await
            .unwrap()
            .record_success(Duration::from_millis(150), cancel)
            .await
            .unwrap()
            .release(cancel)
            .await
            .unwrap();
    }
}

#[test]
fn plain_local_create_requires_exact_layout_before_success() {
    run(async {
        plain_create_lifecycle(PlainCreateProbe::Created).await;
        plain_create_lifecycle(PlainCreateProbe::WrongLayout).await;
        plain_create_lifecycle(PlainCreateProbe::EngineDenied).await;
    });
}

#[test]
fn checked_storage_files_share_one_marker_and_require_exact_previous_history() {
    run(async {
        plain_create_lifecycle(PlainCreateProbe::NextFile {
            changed_previous: false,
        })
        .await;
        plain_create_lifecycle(PlainCreateProbe::NextFile {
            changed_previous: true,
        })
        .await;
    });
}

#[test]
fn same_file_rename_moves_the_verified_creation_and_refuses_replacement() {
    run(async {
        plain_create_lifecycle(PlainCreateProbe::RenameRoundTrip).await;
        plain_create_lifecycle(PlainCreateProbe::RenameWrongUuid).await;
    });
}

#[test]
fn same_file_catalog_binds_verified_creation_to_later_inserts_and_drops() {
    run(async {
        plain_create_lifecycle(PlainCreateProbe::FileCatalog).await;
        plain_create_lifecycle(PlainCreateProbe::ReplacedBeforeInsert).await;
    });
}

async fn serve_alter_comment_lifecycle(listener: Listener, matches: bool) {
    let [work, control] = serve_bootstrap(&listener, 5).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
    serve_marker_create(
        &listener,
        &work,
        AcquisitionScenario::Confirmed,
        &CancelToken::new(),
    )
    .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 7).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 10).await;
    serve_history_durability_read(
        &listener,
        &control,
        13,
        "CHECK GRANT ALTER MODIFY COMMENT ON `events`.`changes`",
        r#"{"meta":[{"name":"result","type":"UInt8"}],"rows":1,"data":[{"result":1}]}"#,
    )
    .await;
    serve_storage_target(&listener, &control, 14, WriteTargetProbe::Local).await;
    serve_literal_insert_definition(&listener, &control, 22, InsertDefinitionProbe::Plain).await;
    serve_write_history_observation(&listener, &control, 23, OTHER_MARKER_RUN, true).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 29).await;
    serve_history_migration_grants(&listener, &control, 32, true).await;
    serve_history_settings_alter(&listener, &work, HistoryDurabilityProbe::Acknowledged).await;
    serve_write_history_observation(&listener, &control, 33, OTHER_MARKER_RUN, true).await;
    let probe = PendingInsertProbe::StorageWriteLifecycle(StorageScriptFixture::AlterComment);
    serve_pending_history_snapshot(&listener, &control, 39, probe, HistoryFixtureRow::Absent).await;
    serve_pending_history_preflight(&listener, &control, 51, probe).await;
    let (mut socket, _) = accept(&listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], work);
    assert!(parameters["query_id"].ends_with("-w3"));
    assert!(sql.starts_with(b"INSERT INTO `events`.`history`"));
    send_ok(&mut socket, &parameters["query_id"], "").await;
    serve_pending_history_snapshot(&listener, &control, 58, probe, HistoryFixtureRow::Pending)
        .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 70).await;
    serve_storage_target(&listener, &control, 73, WriteTargetProbe::Local).await;
    serve_literal_insert_definition(&listener, &control, 81, InsertDefinitionProbe::Plain).await;

    let (mut socket, _) = accept(&listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    let query_id = &parameters["query_id"];
    assert_eq!(parameters["session_id"], work);
    assert_eq!(parameters["mutations_sync"], "1");
    assert_eq!(parameters["alter_sync"], "1");
    let run_id = query_id
        .strip_prefix("schemalane-")
        .unwrap()
        .strip_suffix("-w4")
        .unwrap();
    assert_eq!(parameters["log_comment"], format!("schemalane:{run_id}:1"));
    assert_eq!(
        sql,
        b"ALTER TABLE `events`.`changes` MODIFY COMMENT 'Owner''s events'"
    );
    send_ok(&mut socket, query_id, "").await;
    serve_history_settlement(&listener, &control, query_id, 82, true).await;
    serve_alter_comment_readback(&listener, &control, matches).await;
    if matches {
        serve_history_success(&listener, &work, &control, query_id, 90, probe).await;
        serve_history_settlement(&listener, &control, query_id, 128, true).await;
        serve_marker_observation(&listener, &control, MarkerScenario::Owned, 135).await;
        serve_marker_drop(&listener, &work, MarkerReleaseScenario::Removed, 6).await;
        serve_marker_observation(&listener, &control, MarkerScenario::Absent, 138).await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn serve_alter_comment_readback(listener: &Listener, control: &str, matches: bool) {
    let expected = history_hex("Owner's events");
    let sql = format!(
        "SELECT toString(uuid) AS table_uuid, toUInt8(comment = unhex('{expected}')) AS comment_matches \
         FROM system.tables WHERE database = currentDatabase() AND name = 'changes' FORMAT JSON",
    );
    let envelope = serde_json::json!({
        "meta": [{"name": "table_uuid", "type": "String"}, {"name": "comment_matches", "type": "UInt8"}],
        "rows": 1,
        "data": [{"table_uuid": CHANGES_UUID, "comment_matches": u8::from(matches)}],
    });
    serve_history_durability_read(listener, control, 89, &sql, &envelope.to_string()).await;
}

async fn checked_alter_comment_lifecycle(expected_match: bool) {
    use crate::clickhouse::{
        history_contents::MigrationHistoryEntry,
        marker_lock::{StorageWriteError, acquire_marker},
    };

    let listener = Listener::bind().await;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port(),
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(serve_alter_comment_lifecycle(listener, expected_match));
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let cancel = CancelToken::new();
    let marker = acquire_marker(bound, &cancel).await.unwrap();
    let fixture = StorageScriptFixture::AlterComment;
    let pending = marker
        .prepare_local_storage_migration(
            fixture.source(),
            "history",
            MigrationHistoryEntry {
                version: "1",
                description: "it's ready",
                script: "V1__ready.sql",
                checksum: fixture.checksum(),
                installed_by: "runner",
                installed_on_ms: 725,
            },
            &cancel,
        )
        .await
        .unwrap();
    let result = pending.execute(&cancel).await;
    if expected_match {
        result
            .unwrap()
            .record_success(Duration::from_millis(150), &cancel)
            .await
            .unwrap()
            .release(&cancel)
            .await
            .unwrap();
    } else {
        assert!(matches!(
            result,
            Err(StorageWriteError::TargetChanged { ordinal: 1, .. })
        ));
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn checked_alter_comment_must_settle_and_match_before_history_success() {
    run(async {
        checked_alter_comment_lifecycle(true).await;
        checked_alter_comment_lifecycle(false).await;
    });
}

#[derive(Clone, Copy)]
enum StorageUpProbe {
    Applied,
    CreateDenied,
    MarkerReleaseDenied,
    HistoryGrantDenied,
    CancelBeforeRelease,
    CancelDuringPreflight,
    CancelAfterSuccess,
    AuditedReplayWithoutExactEvidence,
    ChangedReplayWithSameChecksum,
}

const REPLAY_AUDITED_SQL: &str = "-- schemalane: repeat-safe\nDROP TABLE IF EXISTS stable;-- audit disables DROP TABLE IF EXISTS changes;";
const REPLAY_CHANGED_SQL: &str = "-- schemalane: repeat-safe\nDROP TABLE IF EXISTS stable;-- audit disables \nDROP TABLE IF EXISTS changes;";

fn ready_file_checksum(sql: &str) -> i32 {
    crate::checksum::calculate_checksum("V1__ready.sql", sql.as_bytes()).unwrap()
}

impl StorageUpProbe {
    fn replay_without_evidence(self) -> bool {
        matches!(
            self,
            Self::AuditedReplayWithoutExactEvidence | Self::ChangedReplayWithSameChecksum
        )
    }
}

async fn serve_storage_up_selection(
    listener: Listener,
    probe: StorageUpProbe,
    cancel: CancelToken,
) {
    let [work, control] = serve_bootstrap(&listener, 5).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
    serve_history_durability_read(
        &listener,
        &control,
        7,
        "CHECK GRANT DROP TABLE ON `events`.__schemalane_lock",
        &grant_response(u8::from(!matches!(
            probe,
            StorageUpProbe::MarkerReleaseDenied
        ))),
    )
    .await;
    if matches!(probe, StorageUpProbe::MarkerReleaseDenied) {
        assert!(
            tokio::time::timeout(Duration::from_millis(100), accept(&listener))
                .await
                .is_err()
        );
        return;
    }
    serve_marker_create(
        &listener,
        &work,
        AcquisitionScenario::Confirmed,
        &CancelToken::new(),
    )
    .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 8).await;
    let applied = matches!(
        probe,
        StorageUpProbe::Applied | StorageUpProbe::CancelBeforeRelease
    );
    let history_probe = if probe.replay_without_evidence() {
        PendingInsertProbe::ReplayWithoutExactEvidence
    } else {
        PendingInsertProbe::StorageWriteLifecycle(StorageScriptFixture::Create)
    };
    let history_row = if applied {
        HistoryFixtureRow::Successful
    } else if probe.replay_without_evidence() {
        HistoryFixtureRow::Pending
    } else {
        HistoryFixtureRow::Absent
    };
    serve_pending_history_snapshot(&listener, &control, 11, history_probe, history_row).await;
    let start_release = if applied || probe.replay_without_evidence() {
        if matches!(probe, StorageUpProbe::CancelBeforeRelease) {
            cancel_storage_up_read(
                &listener,
                &control,
                23,
                "CHECK GRANT SHOW TABLES, SHOW COLUMNS ON __schemalane_lock",
                &cancel,
            )
            .await;
            return;
        }
        23
    } else {
        let Some(sequence) =
            serve_storage_up_first_file_preflight(&listener, &work, &control, probe, &cancel).await
        else {
            return;
        };
        sequence
    };
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, start_release).await;
    serve_marker_drop(&listener, &work, MarkerReleaseScenario::Removed, 2).await;
    serve_marker_observation(
        &listener,
        &control,
        MarkerScenario::Absent,
        start_release + 3,
    )
    .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn cancel_storage_up_read(
    listener: &Listener,
    control: &str,
    sequence: u32,
    expected_sql: &str,
    cancel: &CancelToken,
) {
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert!(parameters["query_id"].ends_with(&format!("-c{sequence}")));
    assert_eq!(sql, expected_sql.as_bytes());
    cancel.cancel();
    expect_marker_socket_closed(&mut socket).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(listener))
            .await
            .is_err()
    );
}

async fn serve_storage_up_first_file_preflight(
    listener: &Listener,
    work: &str,
    control: &str,
    probe: StorageUpProbe,
    cancel: &CancelToken,
) -> Option<u32> {
    serve_marker_observation(listener, control, MarkerScenario::Owned, 23).await;
    let create_grant =
        "CHECK GRANT CREATE TABLE, SHOW COLUMNS ON `events`.`changes`, TABLE ENGINE ON MergeTree";
    if matches!(probe, StorageUpProbe::CancelDuringPreflight) {
        cancel_storage_up_read(listener, control, 26, create_grant, cancel).await;
        return None;
    }
    let denied = matches!(probe, StorageUpProbe::CreateDenied);
    serve_history_durability_read(
        listener,
        control,
        26,
        create_grant,
        &grant_response(u8::from(!denied)),
    )
    .await;
    if denied {
        return Some(27);
    }
    serve_storage_target(listener, control, 27, WriteTargetProbe::Vacant).await;
    serve_write_history_observation(listener, control, 33, OTHER_MARKER_RUN, true).await;
    serve_marker_observation(listener, control, MarkerScenario::Owned, 39).await;
    let granted = matches!(probe, StorageUpProbe::CancelAfterSuccess);
    serve_history_migration_grants(listener, control, 42, granted).await;
    if granted {
        serve_storage_up_create_until_cancelled(listener, work, control, cancel).await;
        None
    } else {
        Some(43)
    }
}

async fn serve_storage_up_create_until_cancelled(
    listener: &Listener,
    work: &str,
    control: &str,
    cancel: &CancelToken,
) {
    let probe = PendingInsertProbe::FacadeCreate;
    serve_history_settings_alter(listener, work, HistoryDurabilityProbe::Acknowledged).await;
    serve_write_history_observation(listener, control, 43, OTHER_MARKER_RUN, true).await;
    serve_pending_history_snapshot(listener, control, 49, probe, HistoryFixtureRow::Absent).await;
    serve_pending_history_preflight(listener, control, 61, probe).await;
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], work);
    assert!(parameters["query_id"].ends_with("-w3"));
    assert!(sql.starts_with(b"INSERT INTO `events`.`history`"));
    send_ok(&mut socket, &parameters["query_id"], "").await;
    serve_pending_history_snapshot(listener, control, 68, probe, HistoryFixtureRow::Pending).await;

    serve_marker_observation(listener, control, MarkerScenario::Owned, 80).await;
    serve_storage_target(listener, control, 83, WriteTargetProbe::Vacant).await;
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    let query_id = &parameters["query_id"];
    assert_eq!(parameters["session_id"], work);
    assert!(query_id.ends_with("-w4"));
    assert_eq!(
        sql,
        b"CREATE TABLE `events`.`changes` (`value` Int32) ENGINE = MergeTree ORDER BY `value`"
    );
    send_ok(&mut socket, query_id, "").await;
    serve_storage_target(listener, control, 89, WriteTargetProbe::Local).await;
    serve_literal_insert_definition(listener, control, 97, InsertDefinitionProbe::Plain).await;
    serve_history_success(listener, work, control, query_id, 98, probe).await;
    cancel_storage_up_read(
        listener,
        control,
        136,
        "SHOW CREATE ROW POLICIES ON system.*",
        cancel,
    )
    .await;
}

async fn storage_up_selection(probe: StorageUpProbe) {
    use crate::{
        clickhouse::marker_lock::{
            AcquireError, CompletedReleaseError, HistoryDurabilityError, RecordSuccessError,
            ReleaseError, StorageUpError, StorageWriteError, run_storage_up,
        },
        discovery::{DiscoveredMigration, MigrationSource, MigrationType},
        filename::ParsedVersion,
    };

    let listener = Listener::bind().await;
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port(),
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4096).unwrap(),
    )
    .unwrap();
    let cancel = CancelToken::new();
    let server = tokio::spawn(serve_storage_up_selection(listener, probe, cancel.clone()));
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let source = match probe {
        StorageUpProbe::AuditedReplayWithoutExactEvidence => REPLAY_AUDITED_SQL,
        StorageUpProbe::ChangedReplayWithSameChecksum => REPLAY_CHANGED_SQL,
        _ => StorageScriptFixture::Create.source(),
    };
    let migration = DiscoveredMigration {
        version: ParsedVersion::parse("1").unwrap(),
        version_text: "1".to_owned(),
        script: "V1__ready.sql".to_owned(),
        description_display: "it's ready".to_owned(),
        checksum: Some(ready_file_checksum(source)),
        migration_type: MigrationType::Sql,
        source: MigrationSource::SqlFile {
            path: "V1__ready.sql".into(),
            content: source.to_owned(),
        },
    };
    let result = run_storage_up(bound, &[migration], "history", "runner", 725, &cancel).await;
    if matches!(probe, StorageUpProbe::Applied) {
        assert_eq!(result.unwrap(), 0);
    } else if probe.replay_without_evidence() {
        assert!(matches!(result, Err(StorageUpError::Selection(
            crate::SchemalaneError::FailedHistory(script)
        )) if script == "V1__ready.sql"));
    } else if matches!(probe, StorageUpProbe::MarkerReleaseDenied) {
        assert!(matches!(
            result,
            Err(StorageUpError::Acquire(AcquireError::ReleasePrivilege(
                TransportError::HistoryWritePrivilege,
            )))
        ));
    } else if matches!(probe, StorageUpProbe::HistoryGrantDenied) {
        assert!(matches!(
            result,
            Err(StorageUpError::Migration(StorageWriteError::Durability(
                HistoryDurabilityError::Grants(TransportError::HistoryWritePrivilege),
            )))
        ));
    } else if matches!(probe, StorageUpProbe::CancelBeforeRelease) {
        assert!(matches!(
            result,
            Err(StorageUpError::ReleaseUnused(ReleaseError::Cancelled))
        ));
    } else if matches!(probe, StorageUpProbe::CancelAfterSuccess) {
        assert!(matches!(
            result,
            Err(StorageUpError::ReleaseCompleted(
                CompletedReleaseError::Settlement(RecordSuccessError::Cancelled),
            ))
        ));
    } else if matches!(probe, StorageUpProbe::CancelDuringPreflight) {
        assert!(matches!(
            result,
            Err(StorageUpError::Migration(StorageWriteError::Cancelled))
        ));
    } else {
        assert!(matches!(
            result,
            Err(StorageUpError::Migration(StorageWriteError::Catalog {
                ordinal: 1,
                source: TransportError::WriteCatalogVisibility,
            }))
        ));
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn checked_storage_up_releases_unused_marker_for_skips_and_refused_preflight() {
    run(async {
        storage_up_selection(StorageUpProbe::Applied).await;
        storage_up_selection(StorageUpProbe::CreateDenied).await;
        storage_up_selection(StorageUpProbe::HistoryGrantDenied).await;
        storage_up_selection(StorageUpProbe::MarkerReleaseDenied).await;
    });
}

#[test]
fn clickhouse_refuses_to_replay_when_line_endings_hide_an_executable_change() {
    use crate::clickhouse::scanner::split_statements;

    assert_ne!(REPLAY_AUDITED_SQL.as_bytes(), REPLAY_CHANGED_SQL.as_bytes());
    assert_eq!(
        ready_file_checksum(REPLAY_AUDITED_SQL),
        ready_file_checksum(REPLAY_CHANGED_SQL)
    );
    assert_eq!(split_statements(REPLAY_AUDITED_SQL).unwrap().len(), 1);
    assert_eq!(split_statements(REPLAY_CHANGED_SQL).unwrap().len(), 2);
    run(async {
        storage_up_selection(StorageUpProbe::AuditedReplayWithoutExactEvidence).await;
        storage_up_selection(StorageUpProbe::ChangedReplayWithSameChecksum).await;
    });
}

#[test]
fn checked_storage_up_preserves_marker_on_read_only_cancellation() {
    run(async {
        storage_up_selection(StorageUpProbe::CancelBeforeRelease).await;
        storage_up_selection(StorageUpProbe::CancelAfterSuccess).await;
        storage_up_selection(StorageUpProbe::CancelDuringPreflight).await;
    });
}

#[derive(Clone, Copy)]
enum HistoryInitProbe {
    Confirmed,
    DetachedDefinition,
    DetachedAfterMissingDefinition,
    DatabaseVisibilityDenied,
    MutationReadDenied,
    ProcessReadDenied,
    ReadPinDenied,
    ReadPinUnapplied,
    LostAcknowledgment,
    WrongUuid,
}

async fn serve_history_vacancy(
    listener: &Listener,
    control: &str,
    probe: HistoryInitProbe,
) -> Option<u32> {
    serve_marker_observation(listener, control, MarkerScenario::Owned, 11).await;
    serve_history_definition_vacancy(listener, control, probe, 14).await
}

async fn serve_history_definition_vacancy(
    listener: &Listener,
    control: &str,
    probe: HistoryInitProbe,
    first_sequence: u32,
) -> Option<u32> {
    let policy = r#"{"meta":[{"name":"CREATE ROW POLICIES ON events.*","type":"String"}],"rows":0,"data":[]}"#;
    serve_history_durability_read(
        listener,
        control,
        first_sequence,
        "SHOW CREATE ROW POLICIES ON `events`.*",
        policy,
    )
    .await;
    serve_history_durability_read(
        listener,
        control,
        first_sequence + 1,
        "CHECK GRANT SELECT, SHOW TABLES, SHOW COLUMNS ON `events`.`history`",
        &grant_response(1),
    )
    .await;
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert!(parameters["query_id"].ends_with(&format!("-c{}", first_sequence + 2)));
    assert_eq!(sql, b"SHOW CREATE TABLE `events`.`history` FORMAT JSON");
    if matches!(probe, HistoryInitProbe::DetachedDefinition) {
        let definition = serde_json::json!({
            "meta": [{"name":"statement","type":"String"}],
            "rows": 1,
            "data": [{"statement":persisted_history_statement("`events`.`history`", OTHER_MARKER_RUN, "")}],
        });
        send_ok(
            &mut socket,
            &parameters["query_id"],
            &definition.to_string(),
        )
        .await;
        serve_system_policy_probe(listener, control, first_sequence + 3, PolicyProbe::Empty).await;
        let mut live: serde_json::Value = serde_json::from_str(&live_history_table_response(
            OTHER_MARKER_RUN,
            "installed_rank",
        ))
        .unwrap();
        live["rows"] = serde_json::json!(0);
        live["data"] = serde_json::json!([]);
        serve_history_durability_read(
            listener, control, first_sequence + 4,
            "SELECT toString(uuid) AS table_uuid, toString(engine) AS engine, \
             toString(sorting_key) AS sorting_key, toString(primary_key) AS primary_key, \
             toString(partition_key) AS partition_key, toString(sampling_key) AS sampling_key \
             FROM system.tables WHERE database = currentDatabase() AND name = 'history' FORMAT JSON",
            &live.to_string(),
        ).await;
        return Some(first_sequence + 5);
    }
    socket.write_all(
        b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nX-ClickHouse-Exception-Code: 390\r\n\r\n",
    ).await.unwrap();
    socket.shutdown().await.unwrap();

    serve_system_policy_probe(listener, control, first_sequence + 3, PolicyProbe::Empty).await;
    serve_history_durability_read(
        listener,
        control,
        first_sequence + 4,
        "EXISTS TABLE `events`.`history` FORMAT JSON",
        &grant_response(0),
    )
    .await;
    let detached = matches!(probe, HistoryInitProbe::DetachedAfterMissingDefinition);
    let rows = if detached {
        vec![serde_json::json!({"table_uuid": OTHER_MARKER_RUN})]
    } else {
        Vec::new()
    };
    let detached_response = serde_json::json!({
        "meta": [{"name": "table_uuid", "type": "String"}],
        "rows": rows.len(),
        "data": rows,
    });
    serve_history_durability_read(
        listener, control, first_sequence + 5,
        "SELECT toString(uuid) AS table_uuid FROM system.detached_tables WHERE database = currentDatabase() AND table = 'history' FORMAT JSON",
        &detached_response.to_string(),
    ).await;
    detached.then_some(first_sequence + 6)
}

async fn serve_initialize_history(
    listener: &Listener,
    work: &str,
    control: &str,
    probe: HistoryInitProbe,
) -> Option<(u32, u32)> {
    serve_history_durability_read(
        listener,
        control,
        27,
        "CHECK GRANT CREATE TABLE ON `events`.`history`, TABLE ENGINE ON MergeTree",
        &grant_response(1),
    )
    .await;
    if !serve_history_read_settings_probe(listener, control, probe).await {
        return Some((29, 2));
    }
    serve_marker_observation(listener, control, MarkerScenario::Owned, 29).await;
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], work);
    assert_eq!(parameters["create_if_not_exists"], "0");
    assert_eq!(parameters["data_type_default_nullable"], "0");
    assert_eq!(parameters["fsync_metadata"], "1");
    let query_id = &parameters["query_id"];
    assert!(query_id.ends_with("-w2"));
    let sql = std::str::from_utf8(&sql).unwrap();
    let (uuid, ddl) = sql
        .strip_prefix("CREATE TABLE `events`.`history` UUID '")
        .unwrap()
        .split_once("' ")
        .unwrap();
    ProtocolUuid::parse(uuid).unwrap();
    assert_eq!(
        ddl,
        "(installed_rank Int32, version Nullable(String), description String, type String, \
         script String, checksum Nullable(Int32), installed_by String, \
         installed_on DateTime64(3, 'UTC') DEFAULT now64(3), execution_time Int32, success Bool\
         ) ENGINE = MergeTree ORDER BY installed_rank SETTINGS fsync_after_insert = 1, \
         fsync_part_directory = 1, min_rows_to_fsync_after_merge = 1, \
         number_of_free_entries_in_pool_to_execute_mutation = 0",
    );
    if matches!(probe, HistoryInitProbe::LostAcknowledgment) {
        socket.shutdown().await.unwrap();
        serve_marker_settlement(
            listener,
            control,
            query_id,
            AcquisitionScenario::LostAcknowledgement,
            &CancelToken::new(),
            32,
        )
        .await;
        return None;
    }
    send_ok(&mut socket, query_id, "").await;
    let observed = if matches!(probe, HistoryInitProbe::WrongUuid) {
        OTHER_MARKER_RUN
    } else {
        uuid
    };
    serve_history_snapshot_at_uuid(
        listener,
        control,
        32,
        PendingInsertProbe::Confirmed,
        HistoryFixtureRow::Absent,
        observed,
    )
    .await;
    if matches!(probe, HistoryInitProbe::WrongUuid) {
        return None;
    }
    serve_history_initialization_settlement(listener, control, query_id, uuid).await;
    Some((51, 3))
}

async fn serve_history_read_settings_probe(
    listener: &Listener,
    control: &str,
    probe: HistoryInitProbe,
) -> bool {
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    assert_eq!(parameters["session_check"], "1");
    assert!(parameters["query_id"].ends_with("-c28"));
    for setting in [
        "allow_experimental_analyzer",
        "describe_compact_output",
        "describe_include_subcolumns",
        "describe_include_virtual_columns",
        "print_pretty_type_names",
    ] {
        assert_eq!(parameters[setting], "0");
    }
    assert_eq!(
        sql,
        b"SELECT toUInt8(getSetting('enable_analyzer') = 0 \
          AND getSetting('describe_compact_output') = 0 \
          AND getSetting('describe_include_subcolumns') = 0 \
          AND getSetting('describe_include_virtual_columns') = 0 \
          AND getSetting('print_pretty_type_names') = 0) AS result FROM system.one FORMAT JSON",
    );
    if matches!(probe, HistoryInitProbe::ReadPinDenied) {
        socket.write_all(
            b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nX-ClickHouse-Exception-Code: 452\r\n\r\n",
        ).await.unwrap();
        socket.shutdown().await.unwrap();
        return false;
    }
    let applied = !matches!(probe, HistoryInitProbe::ReadPinUnapplied);
    send_ok(
        &mut socket,
        &parameters["query_id"],
        &grant_response(u8::from(applied)),
    )
    .await;
    applied
}

async fn serve_history_initialization_settlement(
    listener: &Listener,
    control: &str,
    query_id: &str,
    uuid: &str,
) {
    serve_system_policy_probe(listener, control, 44, PolicyProbe::Empty).await;
    serve_mutation_database_definition(listener, control, MutationProbe::Empty, 45).await;
    serve_history_durability_read(
        listener,
        control,
        46,
        "CHECK GRANT SHOW TABLES ON `events`.*",
        &grant_response(1),
    )
    .await;
    serve_live_mutation_inventory(
        listener,
        control,
        MutationProbe::Empty,
        47,
        MutationInventory::InitializedHistory(uuid),
    )
    .await;
    serve_pending_mutation_rows(listener, control, MutationProbe::Empty, 48).await;
    serve_system_policy_probe(listener, control, 49, PolicyProbe::Empty).await;
    let prefix = query_id.trim_end_matches(|character: char| character.is_ascii_digit());
    let sql = format!(
        "SELECT toString(count()) AS active_work FROM system.processes \
         WHERE startsWith(query_id, '{prefix}') FORMAT JSON"
    );
    let idle = r#"{"meta":[{"name":"active_work","type":"String"}],"rows":1,"data":[{"active_work":"0"}]}"#;
    serve_history_durability_read(listener, control, 50, &sql, idle).await;
}

async fn serve_history_initialization_access(
    listener: &Listener,
    control: &str,
    marker_query_id: &str,
    probe: HistoryInitProbe,
) -> Option<u32> {
    serve_system_policy_probe(listener, control, 20, PolicyProbe::Empty).await;
    serve_mutation_database_definition(listener, control, MutationProbe::Empty, 21).await;
    let visible = !matches!(probe, HistoryInitProbe::DatabaseVisibilityDenied);
    serve_history_durability_read(
        listener,
        control,
        22,
        "CHECK GRANT SHOW TABLES ON `events`.*",
        &grant_response(u8::from(visible)),
    )
    .await;
    if !visible {
        return Some(23);
    }
    serve_live_mutation_inventory(
        listener,
        control,
        MutationProbe::Empty,
        23,
        MutationInventory::MarkerOnly,
    )
    .await;
    if matches!(probe, HistoryInitProbe::MutationReadDenied) {
        serve_history_initialization_read_denial(
            listener, control, 24,
            "SELECT toString(table) AS table_name, toString(mutation_id) AS mutation_id, \
             toString(parts_to_do) AS parts_to_do, toString(latest_fail_reason) AS latest_fail_reason \
             FROM system.mutations WHERE database = currentDatabase() AND is_done = 0 FORMAT JSON",
        ).await;
        return Some(25);
    }
    serve_pending_mutation_rows(listener, control, MutationProbe::Empty, 24).await;
    serve_system_policy_probe(listener, control, 25, PolicyProbe::Empty).await;
    let prefix = marker_query_id.trim_end_matches(|character: char| character.is_ascii_digit());
    let sql = format!(
        "SELECT toString(count()) AS active_work FROM system.processes \
         WHERE startsWith(query_id, '{prefix}') FORMAT JSON"
    );
    if matches!(probe, HistoryInitProbe::ProcessReadDenied) {
        serve_history_initialization_read_denial(listener, control, 26, &sql).await;
        return Some(27);
    }
    let idle = r#"{"meta":[{"name":"active_work","type":"String"}],"rows":1,"data":[{"active_work":"0"}]}"#;
    serve_history_durability_read(listener, control, 26, &sql, idle).await;
    None
}

async fn serve_history_initialization_read_denial(
    listener: &Listener,
    control: &str,
    sequence: u32,
    expected_sql: &str,
) {
    let (mut socket, _) = accept(listener).await;
    let (headers, sql) = read_request(&mut socket).await;
    let parameters = request_parameters(&headers);
    assert_eq!(parameters["session_id"], control);
    let query_id = &parameters["query_id"];
    assert!(query_id.ends_with(&format!("-c{sequence}")));
    assert_eq!(sql, expected_sql.as_bytes());
    socket.write_all(format!(
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: {query_id}\r\nX-ClickHouse-Exception-Code: 497\r\n\r\n"
    ).as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
}

async fn serve_storage_up_history_initialization(listener: Listener, probe: HistoryInitProbe) {
    let [work, control] = serve_bootstrap(&listener, 5).await;
    serve_marker_observation(&listener, &control, MarkerScenario::Absent, 3).await;
    serve_history_durability_read(
        &listener,
        &control,
        7,
        "CHECK GRANT DROP TABLE ON `events`.__schemalane_lock",
        &grant_response(1),
    )
    .await;
    let marker_id = serve_marker_create(
        &listener,
        &work,
        AcquisitionScenario::Confirmed,
        &CancelToken::new(),
    )
    .await;
    serve_marker_observation(&listener, &control, MarkerScenario::Owned, 8).await;

    let release = match serve_history_vacancy(&listener, &control, probe).await {
        Some(sequence) => Some((sequence, 2)),
        None => match serve_history_initialization_access(&listener, &control, &marker_id, probe)
            .await
        {
            Some(sequence) => Some((sequence, 2)),
            None => serve_initialize_history(&listener, &work, &control, probe).await,
        },
    };
    if let Some((sequence, work_sequence)) = release {
        serve_marker_observation(&listener, &control, MarkerScenario::Owned, sequence).await;
        serve_marker_drop(
            &listener,
            &work,
            MarkerReleaseScenario::Removed,
            work_sequence,
        )
        .await;
        serve_marker_observation(&listener, &control, MarkerScenario::Absent, sequence + 3).await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
}

async fn storage_up_history_initialization(probe: HistoryInitProbe) {
    use crate::clickhouse::marker_lock::{
        HistoryInitializationError, LockedHistoryError, RecordSuccessError, StorageUpError,
        run_storage_up,
    };
    let listener = Listener::bind().await.lenient();
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port(),
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(serve_storage_up_history_initialization(listener, probe));
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let result = run_storage_up(bound, &[], "history", "runner", 725, &CancelToken::new()).await;
    match probe {
        HistoryInitProbe::Confirmed => assert_eq!(result.unwrap(), 0),
        HistoryInitProbe::DetachedDefinition => assert!(matches!(
            result,
            Err(StorageUpError::History(LockedHistoryError::Read(
                TransportError::HistoryDefinition(
                    crate::clickhouse::history_definition::HistoryDefinitionError::LiveIdentity
                )
            ))),
        )),
        HistoryInitProbe::DetachedAfterMissingDefinition => assert!(matches!(
            result,
            Err(StorageUpError::History(LockedHistoryError::Read(
                TransportError::HistoryVacancy
            ))),
        )),
        HistoryInitProbe::DatabaseVisibilityDenied => assert!(matches!(
            result,
            Err(StorageUpError::Initialization(
                HistoryInitializationError::PreflightSettlement(RecordSuccessError::Observe(
                    TransportError::MutationVisibility
                ))
            )),
        )),
        HistoryInitProbe::MutationReadDenied | HistoryInitProbe::ProcessReadDenied => {
            assert!(matches!(
                result, Err(StorageUpError::Initialization(HistoryInitializationError::PreflightSettlement(
                    RecordSuccessError::Observe(TransportError::ControlResponse(
                        crate::clickhouse::response::ResponseError::QueryException { code: Some(code) }
                    ))
                ))) if code.get() == 497,
            ));
        }
        HistoryInitProbe::ReadPinDenied => assert!(matches!(
            result,
            Err(StorageUpError::Initialization(
                HistoryInitializationError::Preflight(TransportError::ControlResponse(
                    crate::clickhouse::response::ResponseError::Unexpected { status: 500 }
                ))
            )),
        )),
        HistoryInitProbe::ReadPinUnapplied => assert!(matches!(
            result,
            Err(StorageUpError::Initialization(
                HistoryInitializationError::Preflight(TransportError::HistoryReadSettings)
            )),
        )),
        HistoryInitProbe::LostAcknowledgment => assert!(matches!(
            result,
            Err(StorageUpError::Initialization(
                HistoryInitializationError::Write(_)
            )),
        )),
        HistoryInitProbe::WrongUuid => assert!(matches!(
            result,
            Err(StorageUpError::Initialization(
                HistoryInitializationError::UnexpectedTable
            )),
        )),
    }
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn checked_storage_up_initializes_only_a_proven_vacant_history_name() {
    run(async {
        for probe in [
            HistoryInitProbe::Confirmed,
            HistoryInitProbe::DetachedDefinition,
            HistoryInitProbe::DetachedAfterMissingDefinition,
            HistoryInitProbe::DatabaseVisibilityDenied,
            HistoryInitProbe::MutationReadDenied,
            HistoryInitProbe::ProcessReadDenied,
            HistoryInitProbe::ReadPinDenied,
            HistoryInitProbe::ReadPinUnapplied,
            HistoryInitProbe::LostAcknowledgment,
            HistoryInitProbe::WrongUuid,
        ] {
            storage_up_history_initialization(probe).await;
        }
    });
}

#[derive(Clone, Copy)]
enum StorageReadOnlyProbe {
    Missing,
    Busy,
    BusyWithEarlierFailure,
    Failed,
    MarkerChanged,
    UnmarkedHistoryChanged,
}

async fn serve_storage_read_only(listener: Listener, probe: StorageReadOnlyProbe) {
    let [_, control] = serve_bootstrap(&listener, 5).await;
    let busy = matches!(
        probe,
        StorageReadOnlyProbe::Busy | StorageReadOnlyProbe::BusyWithEarlierFailure
    );
    let initial_marker = if busy {
        MarkerScenario::Foreign
    } else {
        MarkerScenario::Absent
    };
    serve_marker_observation(&listener, &control, initial_marker, 3).await;
    let first_sequence = if busy { 6 } else { 7 };
    if matches!(probe, StorageReadOnlyProbe::Missing) {
        assert!(
            serve_history_definition_vacancy(
                &listener,
                &control,
                HistoryInitProbe::Confirmed,
                first_sequence
            )
            .await
            .is_none()
        );
        serve_marker_observation(
            &listener,
            &control,
            MarkerScenario::Absent,
            first_sequence + 6,
        )
        .await;
    } else {
        let fixture = if matches!(probe, StorageReadOnlyProbe::BusyWithEarlierFailure) {
            PendingInsertProbe::ReadOnlyTwoFailures
        } else {
            PendingInsertProbe::StorageWriteLifecycle(StorageScriptFixture::Create)
        };
        serve_history_content_without_marker(
            &listener,
            &control,
            first_sequence,
            fixture,
            HistoryFixtureRow::Pending,
            OTHER_MARKER_RUN,
        )
        .await;
        let next_marker = if matches!(probe, StorageReadOnlyProbe::MarkerChanged) {
            MarkerScenario::Foreign
        } else {
            initial_marker
        };
        serve_marker_observation(&listener, &control, next_marker, first_sequence + 9).await;
        if matches!(
            probe,
            StorageReadOnlyProbe::Failed | StorageReadOnlyProbe::UnmarkedHistoryChanged
        ) {
            let row_state = if matches!(probe, StorageReadOnlyProbe::Failed) {
                HistoryFixtureRow::Pending
            } else {
                HistoryFixtureRow::Successful
            };
            serve_history_content_without_marker(
                &listener,
                &control,
                first_sequence + 13,
                fixture,
                row_state,
                OTHER_MARKER_RUN,
            )
            .await;
            serve_marker_observation(
                &listener,
                &control,
                MarkerScenario::Absent,
                first_sequence + 22,
            )
            .await;
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), accept(&listener))
            .await
            .is_err()
    );
    // Observation never writes through the work session, so nothing keeps it alive.
    assert_eq!(listener.keepalives(), 0);
}

async fn storage_read_only(probe: StorageReadOnlyProbe) {
    use crate::{
        clickhouse::read_only::observe_read_only,
        discovery::{DiscoveredMigration, MigrationSource, MigrationType},
        filename::ParsedVersion,
    };
    let listener = Listener::bind().await.read_only();
    let target = ClickHouseTarget::parse(&format!(
        "clickhouse+https://localhost:{}/events",
        listener.local_addr().unwrap().port(),
    ))
    .unwrap();
    let transport = HttpTransport::new(
        &target,
        Duration::from_secs(3),
        Duration::from_secs(1),
        NonZeroUsize::new(4096).unwrap(),
    )
    .unwrap();
    let server = tokio::spawn(serve_storage_read_only(listener, probe));
    let bound = transport
        .bootstrap(ProtocolUuid::parse(EXPECTED_UUID).unwrap())
        .await
        .unwrap();
    let result = observe_read_only(bound, "history", &CancelToken::new()).await;
    let fixture = StorageScriptFixture::Create;
    let migrations = [DiscoveredMigration {
        version: ParsedVersion::parse("1").unwrap(),
        version_text: "1".to_owned(),
        script: "V1__ready.sql".to_owned(),
        description_display: "it's ready".to_owned(),
        checksum: Some(fixture.checksum()),
        migration_type: MigrationType::Sql,
        source: MigrationSource::SqlFile {
            path: "V1__ready.sql".into(),
            content: fixture.source().to_owned(),
        },
    }];
    assert_read_only_storage(probe, result, &migrations, fixture.source());
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
}

fn assert_read_only_storage(
    probe: StorageReadOnlyProbe,
    result: Result<
        crate::clickhouse::read_only::ReadOnlyObservation,
        crate::clickhouse::read_only::ReadOnlyError,
    >,
    migrations: &[crate::discovery::DiscoveredMigration],
    sql: &str,
) {
    use crate::{
        SchemalaneError,
        clickhouse::{policy::StatementFamily, read_only::ReadOnlyError},
    };

    match probe {
        StorageReadOnlyProbe::Missing => {
            let observation = result.unwrap();
            let status = observation.status(migrations).unwrap();
            assert_eq!(status.report.summary.pending, 1);
            assert!(status.in_progress.is_none());
            assert!(status.marker_run.is_none());
            observation.validate(migrations).unwrap();
            let plan = observation.dry_run(migrations).unwrap();
            let [file] = plan.files.as_slice() else {
                panic!("expected one pending file")
            };
            assert_eq!(file.script, "V1__ready.sql");
            let [first] = file.statements.as_slice() else {
                panic!("expected one statement")
            };
            assert_eq!(first.family, StatementFamily::CreateTable);
            assert_eq!(first.statement.ordinal, 1);
            assert_eq!(&file.sql[first.statement.range.clone()], sql);
            assert_dry_run_insert_boundaries(&observation, &migrations[0]);
        }
        StorageReadOnlyProbe::Busy | StorageReadOnlyProbe::BusyWithEarlierFailure => {
            let observation = result.unwrap();
            let status = observation.status(migrations).unwrap();
            let in_progress = status.in_progress.unwrap();
            assert_eq!(status.marker_run.unwrap().as_str(), OTHER_MARKER_RUN);
            if matches!(probe, StorageReadOnlyProbe::BusyWithEarlierFailure) {
                assert_eq!(in_progress.installed_rank, 2);
                assert_eq!(in_progress.version.as_deref(), Some("2"));
                assert_eq!(in_progress.script, "V2__drop.sql");
                assert_eq!(status.report.summary.failed, 1);
                let validation = observation.validate(migrations).unwrap_err();
                assert!(matches!(
                    &validation,
                    ReadOnlyError::InProgress { script, run_id, earlier_failures }
                    if script == "V2__drop.sql" && run_id == OTHER_MARKER_RUN
                        && earlier_failures == &["V1__ready.sql"]
                ));
                let message = validation.to_string();
                assert!(message.contains(OTHER_MARKER_RUN));
                assert!(message.contains("V1__ready.sql"));
                assert!(matches!(
                    observation.dry_run(migrations),
                    Err(ReadOnlyError::InProgress { run_id, earlier_failures, .. })
                    if run_id == OTHER_MARKER_RUN && earlier_failures == ["V1__ready.sql"]
                ));
            } else {
                assert_eq!(in_progress.installed_rank, 1);
                assert_eq!(in_progress.version.as_deref(), Some("1"));
                assert_eq!(in_progress.script, "V1__ready.sql");
                assert_eq!(status.report.summary.failed, 0);
                assert!(
                    matches!(observation.validate(migrations), Err(ReadOnlyError::InProgress { run_id, .. })
                    if run_id == OTHER_MARKER_RUN)
                );
            }
            assert!(observation.dry_run(migrations).is_err());
        }
        StorageReadOnlyProbe::Failed => {
            let observation = result.unwrap();
            let status = observation.status(migrations).unwrap();
            assert_eq!(status.report.summary.failed, 1);
            assert!(status.in_progress.is_none());
            assert!(matches!(
                observation.validate(migrations),
                Err(ReadOnlyError::Validation(SchemalaneError::FailedHistory(_)))
            ));
        }
        StorageReadOnlyProbe::MarkerChanged | StorageReadOnlyProbe::UnmarkedHistoryChanged => {
            assert!(matches!(result, Err(ReadOnlyError::Changed)));
        }
    }
}

fn assert_dry_run_insert_boundaries(
    observation: &crate::clickhouse::read_only::ReadOnlyObservation,
    migration: &crate::discovery::DiscoveredMigration,
) {
    use crate::{
        clickhouse::{insert_policy::InsertPrefixError, read_only::ReadOnlyError},
        discovery::MigrationSource,
    };

    for (sql, inline_input) in [
        (
            "DROP TABLE changes;\nINSERT INTO changes FORMAT CSV\n1",
            false,
        ),
        (
            "DROP TABLE changes;\nINSERT INTO changes SELECT v FROM input('v UInt8') FORMAT CSV\n1",
            true,
        ),
    ] {
        let mut file = migration.clone();
        let MigrationSource::SqlFile { content, .. } = &mut file.source else {
            panic!("expected SQL fixture");
        };
        *content = sql.to_owned();
        file.checksum =
            Some(crate::checksum::calculate_checksum(&file.script, sql.as_bytes()).unwrap());
        let inserted = sql.find("INSERT").unwrap();
        assert!(matches!(
            observation.dry_run(&[file]),
            Err(ReadOnlyError::Insert { script, ordinal: 2, offset, source })
            if script == "V1__ready.sql" && offset == inserted &&
               if inline_input {
                   matches!(source, InsertPrefixError::InlineInput(_))
               } else {
                   matches!(source, InsertPrefixError::Unsupported(_))
               }
        ));
    }

    let mut file = migration.clone();
    let sql = "INSERT INTO changes VALUES ('FORMAT CSV;')";
    let MigrationSource::SqlFile { content, .. } = &mut file.source else {
        panic!("expected SQL fixture");
    };
    *content = sql.to_owned();
    file.checksum =
        Some(crate::checksum::calculate_checksum(&file.script, sql.as_bytes()).unwrap());
    let files = [file];
    let plan = observation.dry_run(&files).unwrap();
    assert_eq!(plan.files[0].statements.len(), 1);
    assert_eq!(
        &plan.files[0].sql[plan.files[0].statements[0].statement.range.clone()],
        sql
    );
}

#[test]
fn read_only_clickhouse_checks_marker_and_history_without_work_requests() {
    run(async {
        for probe in [
            StorageReadOnlyProbe::Missing,
            StorageReadOnlyProbe::Busy,
            StorageReadOnlyProbe::BusyWithEarlierFailure,
            StorageReadOnlyProbe::Failed,
            StorageReadOnlyProbe::MarkerChanged,
            StorageReadOnlyProbe::UnmarkedHistoryChanged,
        ] {
            storage_read_only(probe).await;
        }
    });
}
