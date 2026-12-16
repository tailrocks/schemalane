use std::{
    collections::HashSet,
    net::IpAddr,
    num::{NonZeroU32, NonZeroUsize},
    pin::pin,
    sync::Arc,
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::future::{Either, select};
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response,
    body::{Bytes, Incoming},
    client::conn::http1,
    header::{self, HeaderName, HeaderValue},
};
use hyper_util::rt::TokioIo;
use rustls_platform_verifier::{BuilderVerifierExt, Verifier};

use serde::Deserialize;
#[cfg(test)]
use std::net::{Ipv4Addr, SocketAddr};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    time::{Instant, sleep, timeout, timeout_at},
};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig,
        crypto::aws_lc_rs,
        pki_types::{CertificateDer, ServerName},
    },
};
use url::{Host, Position, Url};

pub(super) use write_catalog::{
    StorageObservation, StoragePrivilege, engine_accepts_insert, is_local_storage_engine,
    is_merge_tree_engine, local_engine,
};

use super::{
    bootstrap::{
        Bootstrap, BootstrapError, PreparedRequest, ProtocolUuid, RequestClass, VerifiedSessions,
    },
    database_catalog::proves_eager_atomic,
    history_contents::{HISTORY_COLUMNS, HistoryContentError, HistoryContentRow, HistorySnapshot},
    history_definition::{
        HistoryDefinitionError, LiveHistoryColumn, LiveHistoryTable, PersistedHistoryDefinition,
        VerifiedHistoryLayout, parse_history_definition,
    },
    marker_catalog::{backquoted, qualified_marker},
    marker_lock::LockedHistoryRead,
    response::{CompletedResponse, ResponseError},
    row_policy_catalog::{affects_history, policy_listing_column},
    target::{ClickHouseEndpoint, ClickHouseTarget},
};

mod framing;
mod write_catalog;

#[cfg(test)]
pub(in crate::clickhouse) mod tests;
#[cfg(all(test, not(target_os = "android")))]
mod tls_tests;

const QUERY_ID: HeaderName = HeaderName::from_static("x-clickhouse-query-id");
const EXCEPTION_CODE: HeaderName = HeaderName::from_static("x-clickhouse-exception-code");
const SESSION_NOT_FOUND: &[u8] = b"372";
const HISTORY_UUID_READ_PARAMETERS: &str = "&allow_experimental_analyzer=0";
const HISTORY_DESCRIBE_PARAMETERS: &str = concat!(
    "&describe_compact_output=0",
    "&describe_include_subcolumns=0",
    "&describe_include_virtual_columns=0",
    "&print_pretty_type_names=0",
);

#[derive(Debug, thiserror::Error)]
pub(super) enum TransportError {
    #[error(transparent)]
    Bootstrap(#[from] BootstrapError),
    #[error("invalid ClickHouse request or session timeout")]
    TimeoutConfig,
    #[error("could not create secure ClickHouse run identifiers")]
    Entropy,
    #[error("could not configure ClickHouse certificate verification")]
    TlsConfig,
    #[error("could not connect to ClickHouse")]
    Connect,
    #[error("could not verify ClickHouse TLS connection")]
    Tls,
    #[error("ClickHouse request exceeded its time budget")]
    Timeout,
    #[error(transparent)]
    ControlResponse(#[from] ResponseError),
    #[error("ClickHouse cancellation requires an issued work query ID from this run")]
    UnknownWorkQuery,
    #[error("ClickHouse system catalog has row policies that may hide work")]
    SystemRowPolicies,
    #[error("invalid ClickHouse history table name")]
    InvalidHistoryName,
    #[error("ClickHouse history may be filtered by a row policy")]
    HistoryRowPolicy,
    #[error("ClickHouse history requires full SELECT and metadata visibility")]
    HistoryVisibility,
    #[error("the ClickHouse role lacks required history write or marker release rights")]
    HistoryWritePrivilege,
    #[error("ClickHouse migration target metadata is not completely visible")]
    WriteCatalogVisibility,
    #[error("ClickHouse migration target is reserved, unsupported, or could not be identified")]
    WriteCatalogTarget,
    #[error("expected one direct ClickHouse history definition")]
    HistoryDefinitionCount,
    #[error("the configured ClickHouse history table is absent")]
    HistoryMissing,
    #[error(
        "the configured ClickHouse history name is attached, detached, or its absence is unconfirmed"
    )]
    HistoryVacancy,
    #[error("the ClickHouse profile did not honor the required history read settings")]
    HistoryReadSettings,
    #[error(transparent)]
    HistoryDefinition(#[from] HistoryDefinitionError),
    #[error(transparent)]
    HistoryContent(#[from] HistoryContentError),
    #[error("the ClickHouse history UUID changed during the read")]
    HistoryChangedDuringRead,
    #[error("ClickHouse did not prove that the history SELECT binds its explicit UUID")]
    HistoryUuidBinding,
    #[error("ClickHouse process check returned an invalid count")]
    InvalidProcessCount,
    #[error("ClickHouse mutation observation requires database-wide SHOW TABLES access")]
    MutationVisibility,
    #[error("invalid pending ClickHouse mutation metadata")]
    InvalidMutation,
    #[error("cannot prove eager loading on the target ClickHouse Atomic database")]
    MutationDatabase,
    #[error("cannot verify live ClickHouse mutation storage and the held marker")]
    MutationStorage,
    #[error("the verified ClickHouse session was lost")]
    SessionLost,
    #[error("could not encode ClickHouse HTTP request")]
    Request,
    #[error("could not read a complete ClickHouse HTTP response")]
    Response,
    #[error("ClickHouse cancellation exceeded its time budget")]
    CancellationTimeout,
    #[error("ambiguous ClickHouse HTTP response")]
    AmbiguousResponse,
    #[error("ClickHouse response exceeds the body limit")]
    BodyLimit,
}

enum Destination<'a> {
    #[cfg(test)]
    Loopback(SocketAddr),
    Https {
        endpoint: &'a Url,
        connector: TlsConnector,
    },
}

pub(super) struct HttpTransport<'a> {
    target: &'a ClickHouseTarget,
    destination: Destination<'a>,
    authorization: Option<HeaderValue>,
    request_timeout: Duration,
    cancellation_timeout: Duration,
    session_timeout: NonZeroU32,
    max_body: NonZeroUsize,
}

/// What keeps the work session alive between its own requests.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkSession {
    /// No work request is running, so every completed control request touches the session.
    Idle,
    /// A work request has been sent and the server has not been seen to finish it.
    /// The session is busy, so a touch would only collide with that query.
    Busy,
    /// Nothing is written through the work session, so nothing needs it alive.
    Unused,
}

pub(super) struct BoundTransport<'a> {
    transport: HttpTransport<'a>,
    sessions: Option<VerifiedSessions<'a>>,
    work_session: WorkSession,
}

pub(super) struct HttpResponse {
    status: u16,
    query_id: Option<HeaderValue>,
    exception_code: Option<HeaderValue>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn reports_session_loss(&self, query_id: &str) -> bool {
        (400..=599).contains(&self.status)
            && self
                .exception_code
                .as_ref()
                .is_some_and(|code| code.as_bytes() == SESSION_NOT_FOUND)
            && self.query_id.as_ref().is_none_or(|id| id == query_id)
    }
    pub(super) fn completed(&self) -> CompletedResponse<'_> {
        CompletedResponse {
            status: self.status,
            query_id: self.query_id.as_ref().and_then(|value| value.to_str().ok()),
            exception_code: self.exception_code.as_ref().map(HeaderValue::as_bytes),
            body: &self.body,
        }
    }
}

fn https_destination<'a>(
    target: &'a ClickHouseTarget,
    root_certificates: &[CertificateDer<'static>],
) -> Result<Destination<'a>, TransportError> {
    let ClickHouseEndpoint::Https(endpoint) = target.endpoint();
    #[cfg(test)]
    if root_certificates.is_empty() {
        return Ok(Destination::Loopback(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            endpoint.port().unwrap_or(8443),
        )));
    }
    let provider = Arc::new(aws_lc_rs::default_provider());
    let config = if root_certificates.is_empty() {
        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .and_then(BuilderVerifierExt::with_platform_verifier)
            .map_err(|_| TransportError::TlsConfig)?
            .with_no_client_auth()
    } else {
        let verifier = Verifier::new_with_extra_roots(root_certificates.to_vec(), provider.clone())
            .map_err(|_| TransportError::TlsConfig)?;
        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| TransportError::TlsConfig)?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_no_client_auth()
    };
    Ok(Destination::Https {
        endpoint,
        connector: TlsConnector::from(Arc::new(config)),
    })
}

impl<'a> HttpTransport<'a> {
    pub(super) fn new(
        target: &'a ClickHouseTarget,
        request_timeout: Duration,
        cancellation_timeout: Duration,
        max_body: NonZeroUsize,
    ) -> Result<Self, TransportError> {
        let session_timeout = session_timeout(request_timeout, cancellation_timeout)?;
        let destination = https_destination(target, &[])?;

        let authorization = target
            .auth
            .as_ref()
            .map(|(user, password)| {
                let encoded = STANDARD.encode(format!("{user}:{password}"));
                let mut header = HeaderValue::from_str(&format!("Basic {encoded}"))
                    .map_err(|_| TransportError::Request)?;
                header.set_sensitive(true);
                Ok::<_, TransportError>(header)
            })
            .transpose()?;
        Ok(Self {
            target,
            destination,
            authorization,
            request_timeout,
            cancellation_timeout,
            session_timeout,
            max_body,
        })
    }

    pub(super) fn new_with_root_certificates(
        target: &'a ClickHouseTarget,
        request_timeout: Duration,
        cancellation_timeout: Duration,
        max_body: NonZeroUsize,
        root_certificates: &[CertificateDer<'static>],
    ) -> Result<Self, TransportError> {
        let session_timeout = session_timeout(request_timeout, cancellation_timeout)?;
        let destination = https_destination(target, root_certificates)?;
        let authorization = target
            .auth
            .as_ref()
            .map(|(user, password)| {
                let encoded = STANDARD.encode(format!("{user}:{password}"));
                let mut header = HeaderValue::from_str(&format!("Basic {encoded}"))
                    .map_err(|_| TransportError::Request)?;
                header.set_sensitive(true);
                Ok::<_, TransportError>(header)
            })
            .transpose()?;
        Ok(Self {
            target,
            destination,
            authorization,
            request_timeout,
            cancellation_timeout,
            session_timeout,
            max_body,
        })
    }

    /// Bootstrap both roles before giving the caller a checked request capability.
    pub(super) async fn bootstrap(
        self,
        expected_server: ProtocolUuid,
    ) -> Result<BoundTransport<'a>, TransportError> {
        let ([work, control], pending) = Bootstrap::new(
            self.target,
            expected_server,
            random_uuid()?,
            random_uuid()?,
            random_uuid()?,
            self.session_timeout,
        )?
        .start();
        // The work session goes last, so it starts the run freshly touched.
        let control_response = self.post(&control.request, control.sql).await?;
        let work_response = self.post(&work.request, work.sql).await?;
        let sessions =
            pending.confirm([work_response.completed(), control_response.completed()])?;
        Ok(BoundTransport {
            transport: self,
            sessions: Some(sessions),
            work_session: WorkSession::Idle,
        })
    }

    async fn post(
        &self,
        request: &PreparedRequest,
        sql: &str,
    ) -> Result<HttpResponse, TransportError> {
        timeout(self.request_timeout, self.round_trip(request, sql))
            .await
            .map_err(|_| TransportError::Timeout)?
    }

    async fn round_trip(
        &self,
        request: &PreparedRequest,
        sql: &str,
    ) -> Result<HttpResponse, TransportError> {
        match &self.destination {
            #[cfg(test)]
            Destination::Loopback(socket) => {
                let message = self.request(request, sql, &socket.to_string())?;
                let io = TcpStream::connect(socket)
                    .await
                    .map_err(|_| TransportError::Connect)?;
                send_once(io, message, self.max_body).await
            }
            Destination::Https {
                endpoint,
                connector,
            } => {
                let message = self.request(
                    request,
                    sql,
                    &endpoint[Position::BeforeHost..Position::AfterPort],
                )?;
                let (host, name) = tls_host(endpoint)?;
                let port = endpoint
                    .port_or_known_default()
                    .ok_or(TransportError::TlsConfig)?;
                let tcp = TcpStream::connect((host.as_str(), port))
                    .await
                    .map_err(|_| TransportError::Connect)?;
                let tls = connector
                    .connect(name, tcp)
                    .await
                    .map_err(|_| TransportError::Tls)?;
                send_once(tls, message, self.max_body).await
            }
        }
    }

    fn request(
        &self,
        request: &PreparedRequest,
        sql: &str,
        host: &str,
    ) -> Result<Request<Full<Bytes>>, TransportError> {
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(&request.request_target)
            .header(header::HOST, host)
            .header(header::CONNECTION, "close")
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8");
        if let Some(authorization) = &self.authorization {
            builder = builder.header(header::AUTHORIZATION, authorization);
        }
        builder
            .body(Full::new(Bytes::copy_from_slice(sql.as_bytes())))
            .map_err(|_| TransportError::Request)
    }
}

impl<'target> BoundTransport<'target> {
    pub(in crate::clickhouse) fn credentials(&self) -> Option<&(String, String)> {
        self.transport.target.auth.as_ref()
    }

    /// Choose the output format for a control statement without a SQL FORMAT clause.
    pub(super) fn prepare_json_control(
        &mut self,
        ordinal: u32,
    ) -> Result<CheckedPost<'_, 'target>, TransportError> {
        let mut control = self.prepare_checked(RequestClass::Control, ordinal)?;
        control
            .request
            .request_target
            .push_str("&output_format=JSON");
        Ok(control)
    }

    /// Request the object UUID and ClickHouse-style identifier escaping.
    pub(super) fn prepare_show_create(
        &mut self,
        ordinal: u32,
    ) -> Result<CheckedPost<'_, 'target>, TransportError> {
        let mut control = self.prepare_checked(RequestClass::Control, ordinal)?;
        control.request.request_target.push_str(concat!(
            "&show_table_uuid_in_table_create_query_if_not_nil=1",
            "&show_create_query_identifier_quoting_style=Backticks",
        ));
        Ok(control)
    }

    pub(super) fn database(&self) -> &str {
        self.transport.target.database()
    }

    pub(super) fn verified_sessions(&self) -> Result<&VerifiedSessions<'target>, TransportError> {
        self.sessions.as_ref().ok_or(TransportError::SessionLost)
    }

    /// Send the cancellation and poll under one deadline. An empty process snapshot
    /// cannot establish mutation settlement or the outcome of a delayed work request.
    pub(super) async fn cancel_and_observe_empty_work(
        &mut self,
        work_id: &str,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        let deadline = Instant::now()
            .checked_add(self.transport.cancellation_timeout)
            .ok_or(TransportError::TimeoutConfig)?;
        timeout_at(deadline, async {
            self.cancel_work(work_id, ordinal).await?;
            self.require_no_system_row_policies(ordinal).await?;
            while !self.work_processes_empty(ordinal).await? {
                sleep(Duration::from_millis(50)).await;
            }
            Ok(())
        })
        .await
        .map_err(|_| TransportError::CancellationTimeout)?
    }
    /// Send the cancellation for one issued work query. The process check separately
    /// determines whether any work in this run remains.
    async fn cancel_work(&mut self, work_id: &str, ordinal: u32) -> Result<(), TransportError> {
        let sessions = self.sessions.as_ref().ok_or(TransportError::SessionLost)?;
        if !sessions.owns_work_query(work_id) {
            return Err(TransportError::UnknownWorkQuery);
        }
        let sql = format!("KILL QUERY WHERE query_id = '{work_id}' SYNC");
        let control = self.prepare_checked(RequestClass::Control, ordinal)?;
        let (response, query_id) = control.send_once(&sql).await?;
        response.completed().validate(&query_id)?;
        Ok(())
    }

    /// Direct access-entity lookup bypasses row policies on system tables.
    pub(super) async fn require_no_system_row_policies(
        &mut self,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        let control = self.prepare_json_control(ordinal)?;
        let (response, query_id) = control.send("SHOW CREATE ROW POLICIES ON system.*").await?;
        let rows = response.completed().read_rows::<serde_json::Value>(
            &query_id,
            &[("CREATE ROW POLICIES ON system.*", "String")],
        )?;
        if rows.is_empty() {
            Ok(())
        } else {
            Err(TransportError::SystemRowPolicies)
        }
    }

    /// Check row-level visibility for a future history read under fixed role and policies.
    /// The history definition and target identity still need their own checks.
    pub(super) async fn require_unfiltered_history(
        &mut self,
        history: &str,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        if history.is_empty()
            || history == "__schemalane_lock"
            || history.chars().any(char::is_control)
        {
            return Err(TransportError::InvalidHistoryName);
        }
        timeout(self.transport.request_timeout, async {
            let database = self.database().to_owned();
            let quoted_database = backquoted(&database);
            let sql = format!("SHOW CREATE ROW POLICIES ON {quoted_database}.*");
            let column = policy_listing_column(&database);
            let control = self.prepare_json_control(ordinal)?;
            let (response, id) = control.send_once(&sql).await?;
            let policies = response
                .completed()
                .read_rows::<serde_json::Value>(&id, &[(&column, "String")])?;
            for row in policies {
                let scope = row
                    .get(&column)
                    .and_then(serde_json::Value::as_str)
                    .and_then(|statement| affects_history(statement, &database, history));
                if scope != Some(false) {
                    return Err(TransportError::HistoryRowPolicy);
                }
            }

            let show = format!(
                "CHECK GRANT SELECT, SHOW TABLES, SHOW COLUMNS ON {quoted_database}.{}",
                backquoted(history),
            );
            let control = self.prepare_json_control(ordinal)?;
            let (response, id) = control.send_once(&show).await?;
            let grants = response
                .completed()
                .read_rows::<CatalogGrant>(&id, &[("result", "UInt8")])?;
            if matches!(grants.as_slice(), [CatalogGrant { result: 1 }]) {
                Ok(())
            } else {
                Err(TransportError::HistoryVisibility)
            }
        })
        .await
        .map_err(|_| TransportError::Timeout)?
    }

    pub(super) async fn require_marker_release_grant(&mut self) -> Result<(), TransportError> {
        let sql = format!(
            "CHECK GRANT DROP TABLE ON {}",
            qualified_marker(self.database())
        );
        self.verify_history_write_grants(&sql, 0).await
    }

    /// Require the exact history writes used by a migration and its finalization.
    pub(super) async fn require_history_migration_grants(
        &mut self,
        history: &str,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        let sql = format!(
            "CHECK GRANT ALTER SETTINGS, INSERT, ALTER UPDATE(success, execution_time) ON {}.{}, \
             DROP TABLE ON {}",
            backquoted(self.database()),
            backquoted(history),
            qualified_marker(self.database()),
        );
        self.verify_history_write_grants(&sql, ordinal).await
    }

    pub(super) async fn require_history_repair_grants(
        &mut self,
        history: &str,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        let sql = format!(
            "CHECK GRANT ALTER SETTINGS, ALTER DELETE ON {}.{}, DROP TABLE ON {}",
            backquoted(self.database()),
            backquoted(history),
            qualified_marker(self.database()),
        );
        self.verify_history_write_grants(&sql, ordinal).await
    }

    async fn verify_history_write_grants(
        &mut self,
        sql: &str,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        let (response, id) = self.prepare_json_control(ordinal)?.send(sql).await?;
        let grants = response
            .completed()
            .read_rows::<CatalogGrant>(&id, &[("result", "UInt8")])?;
        if matches!(grants.as_slice(), [CatalogGrant { result: 1 }]) {
            Ok(())
        } else {
            Err(TransportError::HistoryWritePrivilege)
        }
    }

    /// Read the persisted definition after proving history visibility.
    /// The live layout and the history rows require separate verification.
    pub(super) async fn inspect_persisted_history(
        &mut self,
        history: &str,
        ordinal: u32,
    ) -> Result<PersistedHistoryDefinition, TransportError> {
        self.require_unfiltered_history(history, ordinal).await?;
        let database = self.database().to_owned();
        let sql = format!(
            "SHOW CREATE TABLE {}.{} FORMAT JSON",
            backquoted(&database),
            backquoted(history),
        );
        let control = self.prepare_show_create(ordinal)?;
        let (response, id) = control.send(&sql).await?;
        let completed = response.completed();
        if completed.reports_missing_definition(&id) {
            self.prove_history_vacancy(history, ordinal).await?;
            return Err(TransportError::HistoryMissing);
        }
        let definitions = response
            .completed()
            .read_rows::<CreateDefinition>(&id, &[("statement", "String")])?;
        let [definition] = definitions.as_slice() else {
            return Err(TransportError::HistoryDefinitionCount);
        };
        Ok(parse_history_definition(
            &definition.statement,
            &database,
            history,
        )?)
    }

    async fn prove_history_vacancy(
        &mut self,
        history: &str,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        self.require_no_system_row_policies(ordinal).await?;
        let qualified = format!("{}.{}", backquoted(self.database()), backquoted(history));
        let exists = format!("EXISTS TABLE {qualified} FORMAT JSON");
        let (response, id) = self
            .prepare_checked(RequestClass::Control, ordinal)?
            .send_once(&exists)
            .await?;
        let rows = response
            .completed()
            .read_rows::<CatalogGrant>(&id, &[("result", "UInt8")])?;
        if !matches!(rows.as_slice(), [CatalogGrant { result: 0 }])
            || self.has_detached_table(history, ordinal).await?
        {
            return Err(TransportError::HistoryVacancy);
        }
        Ok(())
    }

    pub(super) async fn has_detached_table(
        &mut self,
        table: &str,
        ordinal: u32,
    ) -> Result<bool, TransportError> {
        let literal = table.replace('\\', "\\\\").replace('\'', "\\\'");
        let sql = format!(
            "SELECT toString(uuid) AS table_uuid FROM system.detached_tables \
             WHERE database = currentDatabase() AND table = '{literal}' FORMAT JSON"
        );
        let (response, id) = self
            .prepare_checked(RequestClass::Control, ordinal)?
            .send(&sql)
            .await?;
        let rows = response
            .completed()
            .read_rows::<HistoryIdentity>(&id, &[("table_uuid", "String")])?;
        Ok(!rows.is_empty())
    }

    pub(super) async fn require_history_create_grants(
        &mut self,
        history: &str,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        let qualification = format!("{}.{}", backquoted(self.database()), backquoted(history));
        let sql = format!("CHECK GRANT CREATE TABLE ON {qualification}, TABLE ENGINE ON MergeTree");
        self.verify_history_write_grants(&sql, ordinal).await
    }

    /// Prove the profile accepts both read-specific parameter sets before CREATE.
    pub(super) async fn require_history_read_settings(
        &mut self,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        let mut control = self.prepare_checked(RequestClass::Control, ordinal)?;
        control
            .request
            .request_target
            .push_str(HISTORY_UUID_READ_PARAMETERS);
        control
            .request
            .request_target
            .push_str(HISTORY_DESCRIBE_PARAMETERS);
        let (response, id) = control
            .send(
                "SELECT toUInt8(getSetting('enable_analyzer') = 0 \
             AND getSetting('describe_compact_output') = 0 \
             AND getSetting('describe_include_subcolumns') = 0 \
             AND getSetting('describe_include_virtual_columns') = 0 \
             AND getSetting('print_pretty_type_names') = 0) AS result FROM system.one FORMAT JSON",
            )
            .await?;
        let rows = response
            .completed()
            .read_rows::<CatalogGrant>(&id, &[("result", "UInt8")])?;
        if !matches!(rows.as_slice(), [CatalogGrant { result: 1 }]) {
            return Err(TransportError::HistoryReadSettings);
        }
        Ok(())
    }

    /// Corroborate the persisted definition with live storage metadata.
    pub(super) async fn inspect_history_layout(
        &mut self,
        history: &str,
        ordinal: u32,
    ) -> Result<VerifiedHistoryLayout, TransportError> {
        timeout(self.transport.request_timeout, async {
            let persisted = self.inspect_persisted_history(history, ordinal).await?;
            self.require_no_system_row_policies(ordinal).await?;
            let table_literal = history.replace('\\', "\\\\").replace('\'', "\\'");
            let sql = format!(
                "SELECT toString(uuid) AS table_uuid, toString(engine) AS engine, \
                 toString(sorting_key) AS sorting_key, toString(primary_key) AS primary_key, \
                 toString(partition_key) AS partition_key, toString(sampling_key) AS sampling_key \
                 FROM system.tables WHERE database = currentDatabase() AND name = '{table_literal}' FORMAT JSON",
            );
            let control = self.prepare_checked(RequestClass::Control, ordinal)?;
            let (response, id) = control.send_once(&sql).await?;
            let tables = response.completed().read_rows::<LiveHistoryTable>(
                &id,
                &[
                    ("table_uuid", "String"),
                    ("engine", "String"),
                    ("sorting_key", "String"),
                    ("primary_key", "String"),
                    ("partition_key", "String"),
                    ("sampling_key", "String"),
                ],
            )?;
            let verified_table = persisted.verify_live_table(&tables)?;

            let columns = self.describe_object(history, ordinal).await?;
            Ok(verified_table.verify_columns(&columns)?)
        })
        .await
        .map_err(|_| TransportError::Timeout)?
    }

    async fn describe_object(
        &mut self,
        object: &str,
        ordinal: u32,
    ) -> Result<Vec<LiveHistoryColumn>, TransportError> {
        let describe = format!(
            "DESCRIBE TABLE {}.{} FORMAT JSON",
            backquoted(self.database()),
            backquoted(object)
        );
        let mut control = self.prepare_checked(RequestClass::Control, ordinal)?;
        control
            .request
            .request_target
            .push_str(HISTORY_DESCRIBE_PARAMETERS);
        let (response, id) = control.send_once(&describe).await?;
        Ok(response.completed().read_rows::<LiveHistoryColumn>(
            &id,
            &[
                ("name", "String"),
                ("type", "String"),
                ("default_type", "String"),
                ("default_expression", "String"),
                ("comment", "String"),
                ("codec_expression", "String"),
                ("ttl_expression", "String"),
            ],
        )?)
    }

    /// Read existing history under the held marker. The result alone cannot
    /// authorize a migration or classify the outcome of an unresolved mutation.
    pub(super) async fn read_history_snapshot(
        &mut self,
        _: &LockedHistoryRead,
        history: &str,
        ordinal: u32,
    ) -> Result<HistorySnapshot, TransportError> {
        self.observe_history_rows(history, ordinal).await
    }

    /// Read history for reporting. This does not establish marker ownership.
    pub(super) async fn observe_history_rows(
        &mut self,
        history: &str,
        ordinal: u32,
    ) -> Result<HistorySnapshot, TransportError> {
        timeout(self.transport.request_timeout, async {
            let layout = self.inspect_history_layout(history, ordinal).await?;
            let wrong_uuid = random_uuid()?;
            if &wrong_uuid == layout.table_uuid() {
                return Err(TransportError::HistoryUuidBinding);
            }
            let (challenge, challenge_id) = self
                .select_history_by_uuid(history, &wrong_uuid, ordinal)
                .await?;
            if challenge.status != 404
                || challenge
                    .exception_code
                    .as_ref()
                    .is_none_or(|code| code.as_bytes() != b"60")
                || challenge
                    .query_id
                    .as_ref()
                    .is_some_and(|id| id.as_bytes() != challenge_id.as_bytes())
            {
                return Err(TransportError::HistoryUuidBinding);
            }
            let (response, id) = self
                .select_history_by_uuid(history, layout.table_uuid(), ordinal)
                .await?;
            let rows = response
                .completed()
                .read_rows::<HistoryContentRow>(&id, HISTORY_COLUMNS)?;

            let table_literal = history.replace('\\', "\\\\").replace('\'', "\\'");
            let check_uuid = format!(
                "SELECT toString(uuid) AS table_uuid FROM system.tables \
                 WHERE database = currentDatabase() AND name = '{table_literal}' FORMAT JSON",
            );
            let control = self.prepare_checked(RequestClass::Control, ordinal)?;
            let (response, id) = control.send_once(&check_uuid).await?;
            let identities = response
                .completed()
                .read_rows::<HistoryIdentity>(&id, &[("table_uuid", "String")])?;
            if !matches!(
                identities.as_slice(),
                [identity] if identity.table_uuid == layout.table_uuid().as_str()
            ) {
                return Err(TransportError::HistoryChangedDuringRead);
            }
            Ok(HistorySnapshot::verify(layout, rows)?)
        })
        .await
        .map_err(|_| TransportError::Timeout)?
    }

    async fn select_history_by_uuid(
        &mut self,
        history: &str,
        uuid: &ProtocolUuid,
        ordinal: u32,
    ) -> Result<(HttpResponse, String), TransportError> {
        let sql = format!(
            "SELECT installed_rank, hex(version) AS version_hex, hex(description) AS description_hex, \
             hex(type) AS migration_type_hex, hex(script) AS script_hex, checksum, \
             hex(installed_by) AS installed_by_hex, toString(toUnixTimestamp64Milli(installed_on)) AS installed_on_ms, \
             execution_time, toUInt8(success) AS row_success FROM {}.{} UUID '{}' \
             ORDER BY installed_rank ASC FORMAT JSON",
            backquoted(self.database()),
            backquoted(history),
            uuid.as_str(),
        );
        let mut control = self.prepare_checked(RequestClass::Control, ordinal)?;
        control
            .request
            .request_target
            .push_str(HISTORY_UUID_READ_PARAMETERS);
        control.send_once(&sql).await
    }

    pub(super) async fn history_has_no_triggered_views(
        &mut self,
        history: &str,
        expected_uuid: &ProtocolUuid,
    ) -> Result<bool, TransportError> {
        #[derive(Deserialize)]
        struct HistoryTarget {
            table_uuid: String,
            engine: String,
            no_views: u8,
        }

        self.require_no_system_row_policies(0).await?;
        let history_literal = history.replace('\\', "\\\\").replace('\'', "\\'");
        let sql = format!(
            "SELECT toString(uuid) AS table_uuid, engine, \
             toUInt8(empty(dependencies_database) AND empty(dependencies_table)) AS no_views \
             FROM system.tables WHERE database = currentDatabase() AND name = '{history_literal}' FORMAT JSON"
        );
        let (answer, id) = self
            .prepare_checked(RequestClass::Control, 0)?
            .send(&sql)
            .await?;
        let rows = answer.completed().read_rows::<HistoryTarget>(
            &id,
            &[
                ("table_uuid", "String"),
                ("engine", "String"),
                ("no_views", "UInt8"),
            ],
        )?;
        Ok(matches!(
            rows.as_slice(),
            [target] if target.table_uuid == expected_uuid.as_str()
                && target.engine == "MergeTree" && target.no_views == 1
        ))
    }

    pub(super) async fn observe_work_idle(&mut self, ordinal: u32) -> Result<bool, TransportError> {
        timeout(self.transport.request_timeout, async {
            self.require_no_system_row_policies(ordinal).await?;
            self.work_processes_empty(ordinal).await
        })
        .await
        .map_err(|_| TransportError::Timeout)?
    }

    async fn require_database_table_visibility(
        &mut self,
        ordinal: u32,
    ) -> Result<(), TransportError> {
        let grant_sql = format!(
            "CHECK GRANT SHOW TABLES ON {}.*",
            backquoted(self.database())
        );
        let control = self.prepare_json_control(ordinal)?;
        let (grant, id) = control.send(&grant_sql).await?;
        let rows = grant
            .completed()
            .read_rows::<CatalogGrant>(&id, &[("result", "UInt8")])?;
        if !matches!(rows.as_slice(), [CatalogGrant { result: 1 }]) {
            return Err(TransportError::MutationVisibility);
        }
        Ok(())
    }

    /// Read pending mutations only after proving system policy and table visibility.
    /// A single observation does not settle a delayed or previously ambiguous write.
    pub(super) async fn observe_pending_mutations(
        &mut self,
        held_marker: &ProtocolUuid,
        ordinal: u32,
    ) -> Result<Vec<PendingMutation>, TransportError> {
        timeout(self.transport.request_timeout, async {
            self.require_no_system_row_policies(ordinal).await?;
            self.require_eager_atomic_database(ordinal).await?;
            self.require_database_table_visibility(ordinal).await?;

            let live_tables = self.observe_live_mutation_tables(held_marker, ordinal).await?;

            let control = self.prepare_checked(RequestClass::Control, ordinal)?;
            let (response, id) = control.send_once(
                "SELECT toString(table) AS table_name, toString(mutation_id) AS mutation_id, \
                 toString(parts_to_do) AS parts_to_do, toString(latest_fail_reason) AS latest_fail_reason \
                 FROM system.mutations WHERE database = currentDatabase() AND is_done = 0 FORMAT JSON",
            ).await?;
            response
                .completed()
                .read_rows::<PendingMutationRow>(
                    &id,
                    &[
                        ("table_name", "String"),
                        ("mutation_id", "String"),
                        ("parts_to_do", "String"),
                        ("latest_fail_reason", "String"),
                    ],
                )?
                .into_iter()
                .map(|row| row.validate(&live_tables))
                .collect()
        })
        .await
        .map_err(|_| TransportError::Timeout)?
    }

    async fn observe_live_mutation_tables(
        &mut self,
        held_marker: &ProtocolUuid,
        ordinal: u32,
    ) -> Result<HashSet<String>, TransportError> {
        let control = self.prepare_checked(RequestClass::Control, ordinal)?;
        let (response, id) = control
            .send_once(
                "SELECT toString(name) AS table_name, toString(engine) AS engine, \
                 toString(uuid) AS table_uuid FROM system.tables \
                 WHERE database = currentDatabase() FORMAT JSON",
            )
            .await?;
        let rows = response.completed().read_rows::<LiveMutationTable>(
            &id,
            &[
                ("table_name", "String"),
                ("engine", "String"),
                ("table_uuid", "String"),
            ],
        )?;
        let mut names = HashSet::with_capacity(rows.len());
        let mut uuids = HashSet::with_capacity(rows.len());
        let mut verified_marker = false;
        for table in rows {
            let uuid = ProtocolUuid::parse(&table.table_uuid)
                .map_err(|_| TransportError::MutationStorage)?;
            if !table.has_known_live_engine()
                || table.table_name.is_empty()
                || !uuids.insert(uuid.as_str().to_owned())
            {
                return Err(TransportError::MutationStorage);
            }
            if table.table_name == "__schemalane_lock" {
                verified_marker = &uuid == held_marker && table.engine == "Null";
            }
            if !names.insert(table.table_name) {
                return Err(TransportError::MutationStorage);
            }
        }
        if verified_marker {
            Ok(names)
        } else {
            Err(TransportError::MutationStorage)
        }
    }

    async fn require_eager_atomic_database(&mut self, ordinal: u32) -> Result<(), TransportError> {
        let sql = format!(
            "SHOW CREATE DATABASE {} FORMAT JSON",
            backquoted(self.database())
        );
        let control = self.prepare_show_create(ordinal)?;
        let (response, id) = control.send(&sql).await?;
        let definitions = response
            .completed()
            .read_rows::<CreateDefinition>(&id, &[("statement", "String")])?;
        let [definition] = definitions.as_slice() else {
            return Err(TransportError::MutationDatabase);
        };
        if proves_eager_atomic(&definition.statement, self.database()) {
            Ok(())
        } else {
            Err(TransportError::MutationDatabase)
        }
    }

    /// Read the run's work processes. The control query has a separate ID prefix.
    async fn work_processes_empty(&mut self, ordinal: u32) -> Result<bool, TransportError> {
        let sessions = self.sessions.as_ref().ok_or(TransportError::SessionLost)?;
        let prefix = sessions.work_prefix();
        let sql = format!(
            "SELECT toString(count()) AS active_work FROM system.processes \
             WHERE startsWith(query_id, '{prefix}') FORMAT JSON"
        );
        let empty = self.read_empty_process_count(&sql, ordinal).await?;
        if empty && self.work_session == WorkSession::Busy {
            self.work_session = WorkSession::Idle;
        }
        Ok(empty)
    }

    pub(super) async fn observe_database_migration_work_idle(
        &mut self,
        ordinal: u32,
    ) -> Result<bool, TransportError> {
        timeout(self.transport.request_timeout, async {
            self.require_no_system_row_policies(ordinal).await?;
            self.read_empty_process_count(
                "SELECT toString(count()) AS active_work FROM system.processes \
                 WHERE current_database = currentDatabase() \
                   AND match(query_id, '^schemalane-[0-9a-f-]{36}-w[0-9]+$') FORMAT JSON",
                ordinal,
            )
            .await
        })
        .await
        .map_err(|_| TransportError::Timeout)?
    }

    async fn read_empty_process_count(
        &mut self,
        sql: &str,
        ordinal: u32,
    ) -> Result<bool, TransportError> {
        let control = self.prepare_checked(RequestClass::Control, ordinal)?;
        let (response, query_id) = control.send_once(sql).await?;
        let rows = response
            .completed()
            .read_rows::<ProcessCount>(&query_id, &[("active_work", "String")])?;
        let [row] = rows.as_slice() else {
            return Err(TransportError::InvalidProcessCount);
        };
        Ok(parse_process_count(&row.active_work)? == 0)
    }

    /// Give up the work session: this binding only observes, so nothing is ever
    /// written through it and no control request needs to keep it alive.
    pub(super) fn into_read_only(mut self) -> Self {
        self.work_session = WorkSession::Unused;
        self
    }

    /// Touch the work session after a control request, so that it never idles for
    /// longer than one control request between its own requests. The server closes a
    /// named session after `session_timeout` seconds without use, and a control-only
    /// stretch (planning, preflight, the checks between statements) sends nothing to
    /// the work session. A touch cannot revive an expired session, so it follows the
    /// request instead of preceding the next work write. Keepalives carry their own
    /// query IDs, outside the audited work sequence, so they cannot disturb history
    /// or ALTER settlement. While a work request may still run, the session is busy
    /// and settlement owns the timing: the session timeout already covers one
    /// control request and one cancellation budget after the query releases it.
    /// A read-only observation never writes through the work session, so it skips the touch.
    async fn keep_idle_work_session_alive(&mut self, ordinal: u32) -> Result<(), TransportError> {
        if self.work_session != WorkSession::Idle {
            return Ok(());
        }
        let mut touch = self.prepare_checked(RequestClass::Keepalive, ordinal)?;
        let response = touch
            .exchange("SELECT toUInt8(1) AS result FORMAT JSON")
            .await?;
        match response
            .completed()
            .read_rows::<CatalogGrant>(touch.query_id(), &[("result", "UInt8")])?
            .as_slice()
        {
            [CatalogGrant { result: 1 }] => Ok(()),
            _ => Err(TransportError::SessionLost),
        }
    }

    pub(super) fn prepare_checked(
        &mut self,
        class: RequestClass,
        ordinal: u32,
    ) -> Result<CheckedPost<'_, 'target>, TransportError> {
        let sessions = self.sessions.as_mut().ok_or(TransportError::SessionLost)?;
        let request = sessions.prepare(class, ordinal)?;
        Ok(CheckedPost {
            bound: self,
            request,
            class,
            ordinal,
        })
    }
}

pub(super) struct PendingMutation {
    pub(super) table_name: String,
    pub(super) mutation_id: String,
    pub(super) parts_to_do: u64,
    pub(super) latest_fail_reason: String,
}

#[derive(Deserialize)]
struct PendingMutationRow {
    table_name: String,
    mutation_id: String,
    parts_to_do: String,
    latest_fail_reason: String,
}

impl PendingMutationRow {
    fn validate(self, live_tables: &HashSet<String>) -> Result<PendingMutation, TransportError> {
        if !live_tables.contains(&self.table_name) || self.mutation_id.is_empty() {
            return Err(TransportError::InvalidMutation);
        }
        let parts_to_do =
            parse_process_count(&self.parts_to_do).map_err(|_| TransportError::InvalidMutation)?;
        Ok(PendingMutation {
            table_name: self.table_name,
            mutation_id: self.mutation_id,
            parts_to_do,
            latest_fail_reason: self.latest_fail_reason,
        })
    }
}

#[derive(Deserialize)]
struct LiveMutationTable {
    table_name: String,
    engine: String,
    table_uuid: String,
}

impl LiveMutationTable {
    fn has_known_live_engine(&self) -> bool {
        write_catalog::is_local_storage_engine(&self.engine)
            || matches!(
                self.engine.as_str(),
                "View" | "MaterializedView" | "Dictionary" | "Join"
            )
    }
}

#[derive(Deserialize)]
struct HistoryIdentity {
    table_uuid: String,
}

#[derive(Deserialize)]
struct CreateDefinition {
    statement: String,
}

#[derive(Deserialize)]
struct CatalogGrant {
    result: u8,
}

#[derive(Deserialize)]
struct ProcessCount {
    active_work: String,
}

fn parse_process_count(value: &str) -> Result<u64, TransportError> {
    if (value.len() > 1 && value.starts_with('0'))
        || !value.bytes().all(|digit| digit.is_ascii_digit())
    {
        return Err(TransportError::InvalidProcessCount);
    }
    value
        .parse()
        .map_err(|_| TransportError::InvalidProcessCount)
}

/// A single checked POST tied to its bound transport. Retain its query ID before
/// sending so a control request can settle work after timeout or cancellation.
#[must_use]
pub(super) struct CheckedPost<'bound, 'target> {
    bound: &'bound mut BoundTransport<'target>,
    request: PreparedRequest,
    class: RequestClass,
    ordinal: u32,
}

impl CheckedPost<'_, '_> {
    pub(super) fn query_id(&self) -> &str {
        &self.request.query_id
    }

    pub(super) async fn send(self, sql: &str) -> Result<(HttpResponse, String), TransportError> {
        timeout(self.bound.transport.request_timeout, self.send_once(sql))
            .await
            .map_err(|_| TransportError::Timeout)?
    }

    /// Send once. A work request marks the work session busy until its response
    /// completes, and every completed control request leaves the work session touched.
    async fn send_once(mut self, sql: &str) -> Result<(HttpResponse, String), TransportError> {
        if matches!(self.class, RequestClass::Work) && self.bound.work_session == WorkSession::Idle
        {
            self.bound.work_session = WorkSession::Busy;
        }
        let response = self.exchange(sql).await?;
        match self.class {
            RequestClass::Work => {
                if self.bound.work_session == WorkSession::Busy {
                    self.bound.work_session = WorkSession::Idle;
                }
            }
            RequestClass::Control => {
                self.bound
                    .keep_idle_work_session_alive(self.ordinal)
                    .await?;
            }
            RequestClass::Keepalive => {}
        }
        Ok((response, self.request.query_id))
    }

    async fn exchange(&mut self, sql: &str) -> Result<HttpResponse, TransportError> {
        let response = self.bound.transport.round_trip(&self.request, sql).await?;

        // ClickHouse checks the named session before assigning the query ID.
        // A framed 372 can end this run even when it omits that header.
        if response.reports_session_loss(self.query_id()) {
            self.bound.sessions = None;
            return Err(TransportError::SessionLost);
        }
        Ok(response)
    }
}

async fn send_once<I: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    io: I,
    request: Request<Full<Bytes>>,
    max_body: NonZeroUsize,
) -> Result<HttpResponse, TransportError> {
    let io = TokioIo::new(framing::CheckedHead::new(io));
    let (mut sender, connection) = http1::handshake(io)
        .await
        .map_err(|_| TransportError::Response)?;
    let response = pin!(async {
        let response = sender
            .send_request(request)
            .await
            .map_err(|_| TransportError::Response)?;
        read_response(response, max_body).await
    });
    // Keep IO and reply in the same cancellable future. Never pool or retry.
    match select(pin!(connection), response).await {
        Either::Left((connection_result, response)) => {
            connection_result.map_err(|_| TransportError::Response)?;
            response.await
        }
        Either::Right((response, _)) => response,
    }
}

async fn read_response(
    response: Response<Incoming>,
    max_body: NonZeroUsize,
) -> Result<HttpResponse, TransportError> {
    let (parts, mut incoming) = response.into_parts();
    let singleton = |name: HeaderName| {
        let all = parts.headers.get_all(name);
        let mut values = all.iter();
        let first = values.next().cloned();
        if values.next().is_some() {
            return Err(TransportError::AmbiguousResponse);
        }
        Ok(first)
    };
    let query_id = singleton(QUERY_ID)?;
    if query_id
        .as_ref()
        .is_some_and(|value| value.to_str().is_err())
    {
        return Err(TransportError::AmbiguousResponse);
    }
    let exception_code = singleton(EXCEPTION_CODE)?;
    if singleton(header::CONTENT_ENCODING)?
        .is_some_and(|value| !value.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return Err(TransportError::AmbiguousResponse);
    }
    let mut body = Vec::new();
    while let Some(frame) = incoming.frame().await {
        let data = frame
            .map_err(|_| TransportError::Response)?
            .into_data()
            .map_err(|_| TransportError::AmbiguousResponse)?;
        if data.len() > max_body.get() - body.len() {
            return Err(TransportError::BodyLimit);
        }
        body.extend_from_slice(&data);
    }
    Ok(HttpResponse {
        status: parts.status.as_u16(),
        query_id,
        exception_code,
        body,
    })
}

fn tls_host(endpoint: &Url) -> Result<(String, ServerName<'static>), TransportError> {
    let address = match endpoint.host().ok_or(TransportError::TlsConfig)? {
        Host::Domain(domain) => {
            let name =
                ServerName::try_from(domain.to_owned()).map_err(|_| TransportError::TlsConfig)?;
            return Ok((domain.to_owned(), name));
        }
        Host::Ipv4(address) => IpAddr::V4(address),
        Host::Ipv6(address) => IpAddr::V6(address),
    };
    Ok((address.to_string(), ServerName::IpAddress(address.into())))
}

fn session_timeout(
    request: Duration,
    cancellation: Duration,
) -> Result<NonZeroU32, TransportError> {
    if request.is_zero() || cancellation.is_zero() {
        return Err(TransportError::TimeoutConfig);
    }
    request
        .checked_add(cancellation)
        .and_then(|budget| budget.as_secs().checked_add(1))
        .and_then(|seconds| u32::try_from(seconds).ok())
        .and_then(NonZeroU32::new)
        .ok_or(TransportError::TimeoutConfig)
}

pub(super) fn random_uuid() -> Result<ProtocolUuid, TransportError> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| TransportError::Entropy)?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let digits = format!("{:032x}", u128::from_be_bytes(bytes));
    let uuid = format!(
        "{}-{}-{}-{}-{}",
        &digits[..8],
        &digits[8..12],
        &digits[12..16],
        &digits[16..20],
        &digits[20..]
    );
    Ok(ProtocolUuid::parse(&uuid)?)
}
