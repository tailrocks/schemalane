use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use rustls_platform_verifier::Verifier;
use tokio::{io::AsyncWriteExt, net::TcpListener, time::timeout};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{
        ClientConfig, ServerConfig,
        crypto::aws_lc_rs,
        pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, UnixTime},
        time_provider::TimeProvider,
    },
};

use super::{
    Destination, HttpTransport, PreparedRequest, TransportError,
    tests::{read_request, run},
};
use crate::clickhouse::target::ClickHouseTarget;

const CA: &[u8] = include_bytes!("fixtures/local-test-ca.der");
const LEAF: &[u8] = include_bytes!("fixtures/localhost.der");
const LEAF_KEY: &[u8] = include_bytes!("fixtures/localhost-test-key.der");
const ROGUE: &[u8] = include_bytes!("fixtures/rogue.der");

#[derive(Debug)]
struct FixtureTime;

impl TimeProvider for FixtureTime {
    fn current_time(&self) -> Option<UnixTime> {
        Some(UnixTime::since_unix_epoch(Duration::from_mins(29_950_000)))
    }
}

fn fixture_acceptor() -> TlsAcceptor {
    let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(LEAF)],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(LEAF_KEY)),
        )
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

fn fixture_connector() -> TlsConnector {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let verifier =
        Verifier::new_with_extra_roots([CertificateDer::from(CA)], provider.clone()).unwrap();
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    config.time_provider = Arc::new(FixtureTime);
    TlsConnector::from(Arc::new(config))
}

#[test]
fn https_requires_a_trusted_certificate_matching_the_url_host() {
    run(async {
        for (host, trust_fixture, accepted) in [
            ("localhost", true, true),
            ("127.0.0.1", true, false),
            ("localhost", false, false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let target = ClickHouseTarget::parse(&format!(
                "clickhouse+https://user:password@{host}:{port}/events"
            ))
            .unwrap();
            let mut transport = HttpTransport::new_with_root_certificates(
                &target,
                Duration::from_secs(3),
                Duration::from_secs(1),
                NonZeroUsize::new(1_024).unwrap(),
                &if trust_fixture {
                    vec![CertificateDer::from(CA)]
                } else {
                    vec![CertificateDer::from(ROGUE)]
                },
            )
            .unwrap();
            if trust_fixture {
                let Destination::Https { connector, .. } = &mut transport.destination else {
                    panic!("expected an HTTPS destination");
                };
                *connector = fixture_connector();
            }

            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let result = fixture_acceptor().accept(socket).await;
                if accepted {
                    let mut socket = result.unwrap();
                    let (headers, body) = read_request(&mut socket).await;
                    assert!(headers.contains("\r\nauthorization: Basic dXNlcjpwYXNzd29yZA==\r\n"));
                    assert_eq!(body, b"SELECT 1");
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nX-ClickHouse-Query-Id: test\r\n\r\n")
                        .await
                        .unwrap();
                    socket.shutdown().await.unwrap();
                } else {
                    assert!(result.is_err());
                    assert!(
                        timeout(Duration::from_millis(250), listener.accept())
                            .await
                            .is_err()
                    );
                }
            });
            let request = PreparedRequest {
                request_target: "/?database=events&query_id=test".to_owned(),
                query_id: "test".to_owned(),
            };
            let response = transport.post(&request, "SELECT 1").await;
            if accepted {
                response
                    .unwrap()
                    .completed()
                    .acknowledge_write("test")
                    .unwrap();
            } else {
                assert!(matches!(response, Err(TransportError::Tls)));
            }
            timeout(Duration::from_secs(4), server)
                .await
                .unwrap()
                .unwrap();
        }
    });
}
