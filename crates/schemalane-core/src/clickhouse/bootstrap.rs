use std::num::NonZeroU32;

use serde::Deserialize;
use url::form_urlencoded::Serializer;

use super::response::{CompletedResponse, ResponseError};
use super::target::ClickHouseTarget;

const BOOTSTRAP_SQL: &str = "SELECT toString(version()) AS server_version, \
    toString(serverUUID()) AS server_uuid, toString(currentDatabase()) AS database_name, \
    toString(value) AS filter_value, toUInt8(readonly) AS filter_readonly \
    FROM system.settings WHERE name = 'filter' FORMAT JSON";
const BOOTSTRAP_COLUMNS: &[(&str, &str)] = &[
    ("server_version", "String"),
    ("server_uuid", "String"),
    ("database_name", "String"),
    ("filter_value", "String"),
    ("filter_readonly", "UInt8"),
];

const PINNED_SETTINGS: &[(&str, &str)] = &[
    ("wait_end_of_query", "1"),
    ("send_progress_in_http_headers", "0"),
    ("allow_get_client_http_header", "0"),
    // The registry denial in `check_user_functions` is what stops AI functions. These
    // pins only narrow a call that slips past it: no default credentials, and the
    // lowest quotas, which still allow one call.
    ("ai_function_text_default_credentials", ""),
    ("ai_function_embedding_default_credentials", ""),
    ("ai_function_max_api_calls_per_query", "1"),
    ("ai_function_max_input_tokens_per_query", "1"),
    ("ai_function_max_output_tokens_per_query", "1"),
    ("limit", "0"),
    ("offset", "0"),
    ("page", "0"),
    ("select", ""),
    ("order", ""),
    ("sort", ""),
    ("additional_result_filter", ""),
    ("additional_table_filters", "{}"),
    ("implicit_table_at_top_level", ""),
    ("use_query_cache", "0"),
    ("empty_result_for_aggregation_by_empty_set", "0"),
    ("result_overflow_mode", "throw"),
    ("read_overflow_mode", "throw"),
    ("timeout_overflow_mode", "throw"),
    ("run_query_in_background", "0"),
    ("async_insert", "0"),
    ("deduplicate_insert", "disable"),
    ("deduplicate_insert_select", "disable"),
    ("parallel_distributed_insert_select", "0"),
    ("enable_parallel_replicas", "0"),
    ("automatic_parallel_replicas_mode", "0"),
    ("make_distributed_plan", "0"),
    ("materialized_views_ignore_errors", "0"),
    ("mutations_sync", "1"),
    ("apply_mutations_on_fly", "0"),
    ("apply_patch_parts", "1"),
    ("apply_deleted_mask", "1"),
    ("alter_sync", "1"),
    (
        "database_atomic_wait_for_drop_and_detach_synchronously",
        "1",
    ),
    ("ignore_drop_queries_probability", "0"),
    ("create_if_not_exists", "0"),
    ("data_type_default_nullable", "0"),
    ("fsync_metadata", "1"),
    ("log_queries", "1"),
    ("log_queries_min_type", "QUERY_START"),
    ("log_queries_min_query_duration_ms", "0"),
    ("log_queries_probability", "1"),
    ("default_table_engine", "MergeTree"),
    ("alter_update_mode", "heavy"),
];

#[derive(Clone, PartialEq, Eq)]
pub(super) struct ProtocolUuid(String);

impl ProtocolUuid {
    pub(super) fn as_str(&self) -> &str {
        &self.0
    }

    pub(super) fn parse(text: &str) -> Result<Self, BootstrapError> {
        let bytes = text.as_bytes();
        if bytes.len() != 36
            || !bytes.iter().enumerate().all(|(index, byte)| {
                if matches!(index, 8 | 13 | 18 | 23) {
                    *byte == b'-'
                } else {
                    byte.is_ascii_hexdigit()
                }
            })
            || !bytes.iter().any(|byte| !matches!(byte, b'-' | b'0'))
        {
            return Err(BootstrapError::InvalidUuid);
        }
        Ok(Self(text.to_ascii_lowercase()))
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum BootstrapError {
    #[error("expected a non-nil canonical UUID")]
    InvalidUuid,
    #[error("ClickHouse requires distinct run and session IDs")]
    DuplicateId,
    #[error(transparent)]
    Response(#[from] ResponseError),
    #[error("ClickHouse bootstrap did not return exactly one setting row")]
    RowCount,
    #[error("ClickHouse bootstrap answered from a different server")]
    WrongServer,
    #[error("ClickHouse bootstrap reported a different database")]
    WrongDatabase,
    #[error("ClickHouse bootstrap requires version 26.8 LTS")]
    UnsupportedVersion,
    #[error("ClickHouse bootstrap requires an empty read-only filter")]
    UnsafeFilter,
    #[error("ClickHouse run exhausted its query IDs")]
    QueryIdExhausted,
}

pub(super) struct BootstrapRequest {
    pub(super) request: PreparedRequest,
    pub(super) sql: &'static str,
}

/// Contains the session ID and is never included in diagnostics.
pub(super) struct PreparedRequest {
    pub(super) request_target: String,
    pub(super) query_id: String,
}

pub(super) struct Bootstrap<'a> {
    expected_server: ProtocolUuid,
    sessions: Sessions<'a>,
}

pub(super) struct PendingBootstrap<'a>(Bootstrap<'a>);

struct Sessions<'a> {
    target: &'a ClickHouseTarget,
    run_id: ProtocolUuid,
    work: ProtocolUuid,
    control: ProtocolUuid,
    timeout: NonZeroU32,
}

pub(super) struct VerifiedSessions<'a> {
    expected_server: ProtocolUuid,
    sessions: Sessions<'a>,
    work_queries: u64,
    control_queries: u64,
    keepalive_queries: u64,
}

#[derive(Clone, Copy)]
pub(super) enum RequestClass {
    Work,
    Control,
    /// Read-only touches of the work session. They use their own IDs so they never
    /// enter the audited work sequence that history and ALTER settlement reason about.
    Keepalive,
}

impl<'a> Bootstrap<'a> {
    /// Take three IDs independently generated by the transport's secure random source.
    /// The transport also chooses an idle timeout longer than its query and cancellation budgets.
    pub(super) fn new(
        target: &'a ClickHouseTarget,
        expected_server: ProtocolUuid,
        run_id: ProtocolUuid,
        work: ProtocolUuid,
        control: ProtocolUuid,
        timeout: NonZeroU32,
    ) -> Result<Self, BootstrapError> {
        if run_id == work || run_id == control || work == control {
            return Err(BootstrapError::DuplicateId);
        }
        Ok(Self {
            expected_server,
            sessions: Sessions {
                target,
                run_id,
                work,
                control,
                timeout,
            },
        })
    }

    /// Prepare each read-only bootstrap request once, as work-session then control-session requests.
    /// The transport posts the control request first, so the work session is the freshest.
    pub(super) fn start(self) -> ([BootstrapRequest; 2], PendingBootstrap<'a>) {
        let requests =
            [(&self.sessions.work, 1), (&self.sessions.control, 2)].map(|(session, sequence)| {
                BootstrapRequest {
                    request: self.sessions.prepare(
                        session,
                        RequestClass::Control,
                        sequence,
                        0,
                        false,
                    ),
                    sql: BOOTSTRAP_SQL,
                }
            });
        (requests, PendingBootstrap(self))
    }
}

impl<'a> PendingBootstrap<'a> {
    /// Consume both responses. The caller discards the pair of session IDs on any failure.
    pub(super) fn confirm(
        self,
        responses: [CompletedResponse<'_>; 2],
    ) -> Result<VerifiedSessions<'a>, BootstrapError> {
        let Bootstrap {
            expected_server,
            sessions,
        } = self.0;
        for (sequence, response) in [1, 2].into_iter().zip(responses) {
            let rows = response.read_rows::<BootstrapRow>(
                &sessions.query_id(RequestClass::Control, sequence),
                BOOTSTRAP_COLUMNS,
            )?;
            let [row] = rows.as_slice() else {
                return Err(BootstrapError::RowCount);
            };
            row.check(&expected_server, sessions.target.database())?;
        }
        Ok(VerifiedSessions {
            expected_server,
            sessions,
            work_queries: 0,
            control_queries: 2,
            keepalive_queries: 0,
        })
    }
}

impl VerifiedSessions<'_> {
    pub(super) fn has_only_bootstrap_queries(&self) -> bool {
        self.work_queries == 0 && self.control_queries == 2
    }

    pub(super) fn work_prefix(&self) -> String {
        format!("schemalane-{}-w", self.sessions.run_id.0)
    }

    pub(super) fn owns_work_query(&self, query_id: &str) -> bool {
        query_id
            .strip_prefix(&self.work_prefix())
            .and_then(|sequence| sequence.parse::<u64>().ok())
            .is_some_and(|sequence| {
                sequence > 0
                    && sequence <= self.work_queries
                    && query_id == self.sessions.query_id(RequestClass::Work, sequence)
            })
    }

    pub(super) fn run_id(&self) -> &ProtocolUuid {
        &self.sessions.run_id
    }

    pub(super) fn expected_server(&self) -> &ProtocolUuid {
        &self.expected_server
    }

    pub(super) fn prepare(
        &mut self,
        class: RequestClass,
        ordinal: u32,
    ) -> Result<PreparedRequest, BootstrapError> {
        let (session, sequence) = match class {
            RequestClass::Work => (&self.sessions.work, &mut self.work_queries),
            RequestClass::Control => (&self.sessions.control, &mut self.control_queries),
            RequestClass::Keepalive => (&self.sessions.work, &mut self.keepalive_queries),
        };
        *sequence = sequence
            .checked_add(1)
            .ok_or(BootstrapError::QueryIdExhausted)?;
        Ok(self
            .sessions
            .prepare(session, class, *sequence, ordinal, true))
    }
}

impl Sessions<'_> {
    fn prepare(
        &self,
        session: &ProtocolUuid,
        class: RequestClass,
        sequence: u64,
        ordinal: u32,
        checked: bool,
    ) -> PreparedRequest {
        let query_id = self.query_id(class, sequence);
        let mut pairs = Serializer::for_suffix(String::from("/?"), "/?".len());
        pairs
            .append_pair("database", self.target.database())
            .append_pair("session_id", &session.0)
            .append_pair("session_timeout", &self.timeout.to_string())
            .append_pair("query_id", &query_id)
            .append_pair(
                "log_comment",
                &format!("schemalane:{}:{ordinal}", self.run_id.0),
            );
        if checked {
            pairs.append_pair("session_check", "1");
        }
        pairs.extend_pairs(PINNED_SETTINGS);
        PreparedRequest {
            request_target: pairs.finish(),
            query_id,
        }
    }

    fn query_id(&self, class: RequestClass, sequence: u64) -> String {
        let prefix = match class {
            RequestClass::Work => 'w',
            RequestClass::Control => 'c',
            RequestClass::Keepalive => 'k',
        };
        format!("schemalane-{}-{prefix}{sequence}", self.run_id.0)
    }
}

#[derive(Deserialize)]
struct BootstrapRow {
    server_version: String,
    server_uuid: String,
    database_name: String,
    filter_value: String,
    filter_readonly: u8,
}

impl BootstrapRow {
    fn check(&self, expected: &ProtocolUuid, database: &str) -> Result<(), BootstrapError> {
        if &ProtocolUuid::parse(&self.server_uuid).map_err(|_| BootstrapError::WrongServer)?
            != expected
        {
            return Err(BootstrapError::WrongServer);
        }
        if self.database_name != database {
            return Err(BootstrapError::WrongDatabase);
        }
        if !self
            .server_version
            .strip_prefix("26.8.")
            .is_some_and(|version| {
                version
                    .split('.')
                    .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
            })
        {
            return Err(BootstrapError::UnsupportedVersion);
        }
        if !self.filter_value.is_empty() || self.filter_readonly != 1 {
            return Err(BootstrapError::UnsafeFilter);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, num::NonZeroU32};

    use serde_json::{Value, json};
    use url::form_urlencoded;

    use super::{
        BOOTSTRAP_COLUMNS, Bootstrap, BootstrapError, CompletedResponse, PINNED_SETTINGS,
        ProtocolUuid, RequestClass, ResponseError,
    };
    use crate::clickhouse::target::ClickHouseTarget;

    const EXPECTED: &str = "6fae24d4-d500-491a-8858-13c2646dadf3";
    const RUN: &str = "e4de03f1-c0a7-4e69-b7f6-420e1cd7793a";
    const WORK: &str = "13140258-b219-49fb-97c6-76c121ccacf7";
    const CONTROL: &str = "008c5683-a9c9-4646-a772-ba7f2b8cf781";
    const DATABASE: &str = "events & archive";

    fn bootstrap(target: &ClickHouseTarget) -> Bootstrap<'_> {
        Bootstrap::new(
            target,
            ProtocolUuid::parse(EXPECTED).unwrap(),
            ProtocolUuid::parse(RUN).unwrap(),
            ProtocolUuid::parse(WORK).unwrap(),
            ProtocolUuid::parse(CONTROL).unwrap(),
            NonZeroU32::new(60).unwrap(),
        )
        .unwrap()
    }

    fn params(path: &str) -> HashMap<String, String> {
        let query = path.strip_prefix("/?").unwrap();
        let mut pairs = HashMap::new();
        for (name, value) in form_urlencoded::parse(query.as_bytes()) {
            assert!(
                pairs
                    .insert(name.into_owned(), value.into_owned())
                    .is_none()
            );
        }
        pairs
    }

    fn good_row() -> Value {
        json!({
            "server_version": "26.8.3.1",
            "server_uuid": EXPECTED,
            "database_name": DATABASE,
            "filter_value": "",
            "filter_readonly": 1,
        })
    }

    fn reply(rows: &[Value]) -> String {
        json!({
            "meta": BOOTSTRAP_COLUMNS.iter().map(|(name, kind)| json!({"name": name, "type": kind})).collect::<Vec<_>>(),
            "rows": rows.len(),
            "data": rows,
        })
        .to_string()
    }

    fn completed<'a>(query_id: &'a str, body: &'a str) -> CompletedResponse<'a> {
        CompletedResponse {
            status: 200,
            query_id: Some(query_id),
            exception_code: None,
            body: body.as_bytes(),
        }
    }

    #[test]
    fn verifies_both_sessions_before_issuing_checked_requests() {
        let target =
            ClickHouseTarget::parse("clickhouse+https://localhost/events%20%26%20archive").unwrap();
        let ([work, control], pending) = bootstrap(&target).start();
        for (request, session) in [(&work, WORK), (&control, CONTROL)] {
            assert!(request.sql.starts_with("SELECT "));
            assert!(request.sql.ends_with("WHERE name = 'filter' FORMAT JSON"));
            let path = &request.request.request_target;
            assert!(path.starts_with("/?database="));
            assert!(!path.contains("the-password"));
            let pairs = params(path);
            assert_eq!(pairs["database"], DATABASE);
            assert_eq!(pairs["session_id"], session);
            assert_eq!(pairs["session_timeout"], "60");
            assert_eq!(pairs["query_id"], request.request.query_id);
            assert!(!pairs.contains_key("filter"));
            assert!(!pairs.contains_key("session_check"));
            for &(name, value) in PINNED_SETTINGS {
                assert_eq!(pairs[name], value);
            }
        }
        let body = reply(&[good_row()]);
        let mut verified = pending
            .confirm([
                completed(&work.request.query_id, &body),
                completed(&control.request.query_id, &body),
            ])
            .unwrap();
        assert!(verified.expected_server() == &ProtocolUuid::parse(EXPECTED).unwrap());

        for (class, session, suffix, ordinal) in [
            (RequestClass::Work, WORK, "w1", 7),
            (RequestClass::Control, CONTROL, "c3", 7),
            (RequestClass::Keepalive, WORK, "k1", 7),
            (RequestClass::Work, WORK, "w2", 8),
            (RequestClass::Keepalive, WORK, "k2", 8),
        ] {
            let request = verified.prepare(class, ordinal).unwrap();
            let pairs = params(&request.request_target);
            assert_eq!(pairs["session_check"], "1");
            assert_eq!(pairs["session_id"], session);
            assert_eq!(pairs["query_id"], format!("schemalane-{RUN}-{suffix}"));
            assert_eq!(pairs["log_comment"], format!("schemalane:{RUN}:{ordinal}"));
            assert_eq!(pairs["ignore_drop_queries_probability"], "0");
            assert_eq!(pairs["send_progress_in_http_headers"], "0");
        }
    }

    #[test]
    fn rejects_either_session_when_its_bootstrap_is_untrusted() {
        let target =
            ClickHouseTarget::parse("clickhouse+https://localhost/events%20%26%20archive").unwrap();
        let good = reply(&[good_row()]);
        for (field, value, error) in [
            ("server_uuid", json!(WORK), BootstrapError::WrongServer),
            (
                "server_uuid",
                json!("malformed"),
                BootstrapError::WrongServer,
            ),
            (
                "database_name",
                json!("elsewhere"),
                BootstrapError::WrongDatabase,
            ),
            (
                "server_version",
                json!("26.9.1.1"),
                BootstrapError::UnsupportedVersion,
            ),
            (
                "server_version",
                json!("26.8.3.bad"),
                BootstrapError::UnsupportedVersion,
            ),
            (
                "filter_value",
                json!("visible = 1"),
                BootstrapError::UnsafeFilter,
            ),
            ("filter_readonly", json!(0), BootstrapError::UnsafeFilter),
        ] {
            let ([work, control], pending) = bootstrap(&target).start();
            let mut row = good_row();
            row[field] = value;
            let bad = reply(&[row]);
            let actual_error = pending
                .confirm([
                    completed(&work.request.query_id, &good),
                    completed(&control.request.query_id, &bad),
                ])
                .err()
                .unwrap();
            assert_eq!(actual_error, error);
        }
        for rows in [vec![], vec![good_row(), good_row()]] {
            let ([work, control], pending) = bootstrap(&target).start();
            let bad = reply(&rows);
            assert_eq!(
                pending
                    .confirm([
                        completed(&work.request.query_id, &bad),
                        completed(&control.request.query_id, &good)
                    ])
                    .err(),
                Some(BootstrapError::RowCount)
            );
        }
        let ([work, control], pending) = bootstrap(&target).start();
        assert_eq!(
            pending
                .confirm([
                    completed(&control.request.query_id, &good),
                    completed(&work.request.query_id, &good)
                ])
                .err(),
            Some(BootstrapError::Response(ResponseError::Unexpected {
                status: 200
            }))
        );
    }

    #[test]
    fn refuses_invalid_or_reused_protocol_ids() {
        for input in [
            "",
            "00000000-0000-0000-0000-000000000000",
            "6fae24d4d500-491a-8858-13c2646dadf3",
            "6fae24d4-d500-491a-8858-13c2646dadfG",
        ] {
            assert_eq!(
                ProtocolUuid::parse(input).err(),
                Some(BootstrapError::InvalidUuid)
            );
        }
        let target = ClickHouseTarget::parse("clickhouse+https://localhost/events").unwrap();
        assert_eq!(
            Bootstrap::new(
                &target,
                ProtocolUuid::parse(EXPECTED).unwrap(),
                ProtocolUuid::parse(RUN).unwrap(),
                ProtocolUuid::parse(WORK).unwrap(),
                ProtocolUuid::parse(&WORK.to_uppercase()).unwrap(),
                NonZeroU32::new(60).unwrap(),
            )
            .err(),
            Some(BootstrapError::DuplicateId)
        );
    }
}
