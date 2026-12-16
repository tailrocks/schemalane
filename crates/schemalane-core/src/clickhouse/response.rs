use std::{fmt, num::NonZeroU32};

use serde::Deserialize;
use serde::de::{self, DeserializeOwned, MapAccess, Visitor};
use serde_json::{Map, Value};

/// HTTP metadata and body obtained after the transport verified complete framing.
/// The transport must reject duplicate protocol headers and an undecodable query ID.
/// A body collection failure or ambiguous framing cannot produce a `CompletedResponse`.
pub(super) struct CompletedResponse<'a> {
    pub(super) status: u16,
    pub(super) query_id: Option<&'a str>,
    pub(super) exception_code: Option<&'a [u8]>,
    pub(super) body: &'a [u8],
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum ResponseError {
    #[error("ClickHouse reported a query exception (code {code:?})")]
    QueryException { code: Option<NonZeroU32> },
    #[error("unexpected ClickHouse HTTP response (status {status})")]
    Unexpected { status: u16 },
    #[error("invalid ClickHouse FORMAT JSON response")]
    InvalidJson,
}

impl CompletedResponse<'_> {
    /// SHOW CREATE can reject a missing definition before echoing its query ID.
    /// Use this only with corroborating native and catalog checks.
    pub(super) fn reports_missing_definition(&self, expected_query_id: &str) -> bool {
        self.status == 500
            && self.exception_code == Some(b"390".as_slice())
            && self.query_id.is_none_or(|echo| echo == expected_query_id)
    }

    /// Validate the wire acknowledgement. The caller must establish settlement before releasing the marker.
    /// Callers must set `run_query_in_background=0` and `async_insert=0`, including disabling
    /// asynchronous inserts in the history table settings. Check history mutation settlement
    /// separately and retain the marker on a mutation error, even if `ClickHouse` reports it.
    pub(super) fn acknowledge_write(&self, expected_query_id: &str) -> Result<(), ResponseError> {
        self.validate(expected_query_id)?;
        if self.body.is_empty() {
            Ok(())
        } else {
            Err(self.unexpected())
        }
    }

    /// Decode a complete row set whose metadata and row keys match the query's schema.
    pub(super) fn read_rows<T: DeserializeOwned>(
        &self,
        expected_query_id: &str,
        expected_columns: &[(&str, &str)],
    ) -> Result<Vec<T>, ResponseError> {
        self.validate(expected_query_id)?;
        if self.body.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
            return Err(ResponseError::InvalidJson);
        }
        let envelope: JsonEnvelope =
            serde_json::from_slice(self.body).map_err(|_| ResponseError::InvalidJson)?;
        if let Some(exception) = envelope.exception {
            return if exception
                .as_str()
                .is_some_and(|message| !message.is_empty())
            {
                Err(ResponseError::QueryException { code: None })
            } else {
                Err(ResponseError::InvalidJson)
            };
        }
        let (Some(meta), Some(rows), Some(data)) = (envelope.meta, envelope.rows, envelope.data)
        else {
            return Err(ResponseError::InvalidJson);
        };
        if rows != data.len() || !schema_matches(&meta, expected_columns) {
            return Err(ResponseError::InvalidJson);
        }
        data.into_iter()
            .map(|UniqueObject(row)| {
                if row.len() != expected_columns.len()
                    || !expected_columns
                        .iter()
                        .all(|(name, _)| row.contains_key(*name))
                {
                    return Err(ResponseError::InvalidJson);
                }
                serde_json::from_value(Value::Object(row)).map_err(|_| ResponseError::InvalidJson)
            })
            .collect()
    }

    /// Verify the HTTP status and query ID without assuming an empty reply body.
    pub(super) fn validate(&self, expected_query_id: &str) -> Result<(), ResponseError> {
        if expected_query_id.is_empty()
            || self.query_id != Some(expected_query_id)
            || !matches!(self.status, 200 | 400..=599)
        {
            return Err(self.unexpected());
        }

        if let Some(raw_code) = self.exception_code {
            let code = parse_exception_code(raw_code).ok_or_else(|| self.unexpected())?;
            return Err(ResponseError::QueryException { code: Some(code) });
        }
        if self.status != 200 {
            return Err(self.unexpected());
        }
        Ok(())
    }

    fn unexpected(&self) -> ResponseError {
        ResponseError::Unexpected {
            status: self.status,
        }
    }
}

#[derive(Deserialize)]
struct JsonEnvelope {
    meta: Option<Vec<UniqueObject>>,
    data: Option<Vec<UniqueObject>>,
    rows: Option<usize>,
    #[serde(default, deserialize_with = "present_value")]
    exception: Option<Value>,
}

fn schema_matches(meta: &[UniqueObject], expected: &[(&str, &str)]) -> bool {
    !expected.is_empty()
        && meta.len() == expected.len()
        && meta
            .iter()
            .zip(expected)
            .enumerate()
            .all(|(index, (column, (name, kind)))| {
                let column = &column.0;
                column.len() == 2
                    && column.get("name").and_then(Value::as_str) == Some(*name)
                    && column.get("type").and_then(Value::as_str) == Some(*kind)
                    && !expected[..index].iter().any(|(prior, _)| prior == name)
            })
}

struct UniqueObject(Map<String, Value>);

impl<'de> Deserialize<'de> for UniqueObject {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ObjectVisitor;

        impl<'de> Visitor<'de> for ObjectVisitor {
            type Value = UniqueObject;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a JSON object with distinct field names")
            }

            fn visit_map<A>(self, mut input: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut fields = Map::new();
                while let Some((name, value)) = input.next_entry::<String, Value>()? {
                    if fields.insert(name, value).is_some() {
                        return Err(de::Error::custom("duplicate response field"));
                    }
                }
                Ok(UniqueObject(fields))
            }
        }

        deserializer.deserialize_map(ObjectVisitor)
    }
}

fn present_value<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

fn parse_exception_code(raw: &[u8]) -> Option<NonZeroU32> {
    if !raw.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(raw).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const QUERY_ID: &str = "migration-123-statement-1";
    const ID_COLUMN: &[(&str, &str)] = &[("id", "UInt32")];

    fn response(body: &[u8]) -> CompletedResponse<'_> {
        CompletedResponse {
            status: 200,
            query_id: Some(QUERY_ID),
            exception_code: None,
            body,
        }
    }

    #[test]
    fn only_a_matching_empty_http_200_acknowledges_a_write() {
        assert_eq!(response(b"").acknowledge_write(QUERY_ID), Ok(()));
        for body in [b"\n".as_slice(), b"proxy reply"] {
            assert_eq!(
                response(body).acknowledge_write(QUERY_ID),
                Err(ResponseError::Unexpected { status: 200 })
            );
        }
        for query_id in [None, Some("stale-response")] {
            assert_eq!(
                CompletedResponse {
                    query_id,
                    ..response(b"")
                }
                .acknowledge_write(QUERY_ID),
                Err(ResponseError::Unexpected { status: 200 })
            );
        }
        for status in [100, 204, 302, 502] {
            assert_eq!(
                CompletedResponse {
                    status,
                    ..response(b"")
                }
                .acknowledge_write(QUERY_ID),
                Err(ResponseError::Unexpected { status })
            );
        }
    }

    #[test]
    fn reports_only_correlated_clickhouse_exception_codes() {
        for status in [200, 500] {
            let rejected = CompletedResponse {
                status,
                exception_code: Some(b"62"),
                ..response(b"error containing SQL or credentials")
            };
            assert_eq!(
                rejected.acknowledge_write(QUERY_ID),
                Err(ResponseError::QueryException {
                    code: NonZeroU32::new(62)
                })
            );
        }
        for exception_code in [b"0".as_slice(), b"62, 63"] {
            assert_eq!(
                CompletedResponse {
                    exception_code: Some(exception_code),
                    ..response(b"")
                }
                .acknowledge_write(QUERY_ID),
                Err(ResponseError::Unexpected { status: 200 })
            );
        }
        for query_id in [None, Some("stale-response")] {
            assert_eq!(
                CompletedResponse {
                    status: 500,
                    query_id,
                    exception_code: Some(b"62"),
                    ..response(b"")
                }
                .acknowledge_write(QUERY_ID),
                Err(ResponseError::Unexpected { status: 500 })
            );
        }
    }

    #[test]
    fn exception_frame_bytes_in_a_completed_write_reply_are_ambiguous() {
        let body = b"\r\n__exception__\r\nabcdefghijklmnop\r\nSQL!\n5 abcdefghijklmnop\r\n__exception__\r\n";
        assert_eq!(
            response(body).acknowledge_write(QUERY_ID),
            Err(ResponseError::Unexpected { status: 200 })
        );
    }

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    struct Row {
        id: u32,
    }

    #[test]
    fn reads_only_complete_typed_json_envelopes() {
        let body = br#"{"meta":[{"name":"id","type":"UInt32"}],"data":[{"id":7}],"rows":1,"statistics":{"elapsed":0.001}}"#;
        assert_eq!(
            response(body).read_rows(QUERY_ID, ID_COLUMN),
            Ok(vec![Row { id: 7 }])
        );
        for body in [
            &body[..body.len() - 1],
            br#"{"meta":[],"data":[],"rows":0}{}"#,
            br#"{"data":[{"id":7}],"rows":1}"#,
            br#"{"meta":[["id","UInt32"]],"data":[],"rows":0}"#,
            br#"{"meta":[{"name":"id","type":"UInt32"}],"data":[{"id":7}],"rows":2}"#,
            br#"{"meta":[{"name":"id","type":"UInt32"}],"data":[{"id":"7"}],"rows":1}"#,
            br#"{"meta":[{"name":"id","type":"UInt32"}],"data":[[7]],"rows":1}"#,
            b"[[],[],0]",
        ] {
            assert_eq!(
                response(body).read_rows::<Row>(QUERY_ID, ID_COLUMN),
                Err(ResponseError::InvalidJson)
            );
        }
    }

    #[test]
    fn rejects_ambiguous_or_unexpected_schema_and_row_fields() {
        let empty = br#"{"meta":[{"name":"id","type":"UInt32"}],"data":[],"rows":0}"#;
        assert_eq!(
            response(empty).read_rows::<Row>(QUERY_ID, ID_COLUMN),
            Ok(vec![])
        );
        for body in [
            br#"{"meta":[],"data":[{"id":7}],"rows":1}"#.as_slice(),
            br#"{"meta":[{"name":"other","type":"UInt32"}],"data":[],"rows":0}"#,
            br#"{"meta":[{"name":"id","type":"String"}],"data":[],"rows":0}"#,
            br#"{"meta":[{"name":"other","name":"id","type":"UInt32"}],"data":[],"rows":0}"#,
            br#"{"meta":[{"name":"id","type":"UInt32"}],"data":[{"id":3,"id":7}],"rows":1}"#,
            br#"{"meta":[{"name":"id","type":"UInt32"}],"data":[{"id":7,"extra":1}],"rows":1}"#,
            br#"{"meta":[{"name":"id","type":"UInt32"}],"data":[{"extra":7}],"rows":1}"#,
        ] {
            assert_eq!(
                response(body).read_rows::<Row>(QUERY_ID, ID_COLUMN),
                Err(ResponseError::InvalidJson)
            );
        }

        let columns = &[("id", "UInt32"), ("name", "String")];
        let body = br#"{"meta":[{"name":"name","type":"String"},{"name":"id","type":"UInt32"}],"data":[],"rows":0}"#;
        assert_eq!(
            response(body).read_rows::<Row>(QUERY_ID, columns),
            Err(ResponseError::InvalidJson)
        );
    }

    #[test]
    fn a_200_json_envelope_cannot_hide_an_exception() {
        let body = br#"{"meta":[],"data":[{"id":7}],"rows":1,"exception":"SQL and credentials"}"#;
        assert_eq!(
            response(body).read_rows::<Row>(QUERY_ID, ID_COLUMN),
            Err(ResponseError::QueryException { code: None })
        );
        let body = br#"{"meta":[],"data":[],"rows":0,"exception":null}"#;
        assert_eq!(
            response(body).read_rows::<Row>(QUERY_ID, ID_COLUMN),
            Err(ResponseError::InvalidJson)
        );
    }
}
