use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU16;

use percent_encoding::percent_decode_str;
use url::Url;

/// A validated `ClickHouse` HTTP target with authentication kept outside the endpoint.
pub struct ClickHouseTarget {
    endpoint: ClickHouseEndpoint,
    database: String,
    pub(super) auth: Option<(String, String)>,
}

/// The transport selected by a validated `ClickHouse` target.
#[derive(Debug)]
pub enum ClickHouseEndpoint {
    /// A credential-free HTTPS URL whose host and certificate must be verified.
    Https(Url),
    /// The literal loopback socket to dial directly without DNS or a proxy.
    HttpLoopback(SocketAddr),
}

/// A `ClickHouse` URL rejected before any connection attempt.
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum ClickHouseTargetError {
    /// An exact `clickhouse+http` or `clickhouse+https` scheme was required.
    #[error("expected a clickhouse+http or clickhouse+https URL")]
    InvalidScheme,
    /// A raw character or URL component was forbidden.
    #[error("ClickHouse URL contains a forbidden character or component")]
    InvalidUrl,
    /// The URL lacked a valid host or specified an invalid port.
    #[error("invalid ClickHouse host or port")]
    InvalidAuthority,
    /// Plaintext is restricted to the two exact loopback literals.
    #[error("plaintext ClickHouse requires 127.0.0.1 or [::1]")]
    PlaintextRequiresLoopback,
    /// Reusable credentials require an authenticated TLS channel.
    #[error(
        "plaintext ClickHouse does not accept credentials; use HTTPS or a credential-free local target"
    )]
    PlaintextCredentials,
    /// The URL did not name one valid database path segment.
    #[error("expected a single ClickHouse database name")]
    InvalidDatabase,
    /// User information could not be represented as HTTP Basic credentials.
    #[error("invalid ClickHouse credentials")]
    InvalidCredentials,
    /// A percent-encoded component contained a malformed escape or invalid UTF-8.
    #[error("invalid ClickHouse URL encoding")]
    InvalidEncoding,
}

impl ClickHouseTarget {
    /// Parse and validate a `ClickHouse` URL before creating a transport.
    pub fn parse(input: &str) -> Result<Self, ClickHouseTargetError> {
        let (https, remainder) = if let Some(rest) = input.strip_prefix("clickhouse+https://") {
            (true, rest)
        } else if let Some(rest) = input.strip_prefix("clickhouse+http://") {
            (false, rest)
        } else {
            return Err(ClickHouseTargetError::InvalidScheme);
        };
        if remainder.contains(['?', '#', '\\'])
            || remainder
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err(ClickHouseTargetError::InvalidUrl);
        }

        let (authority, database) = remainder
            .split_once('/')
            .ok_or(ClickHouseTargetError::InvalidDatabase)?;
        let database = decode(database)?;
        if matches!(database.as_str(), "" | "." | "..")
            || database.contains(['/', '\\'])
            || database.chars().any(char::is_control)
        {
            return Err(ClickHouseTargetError::InvalidDatabase);
        }

        let (authority, auth) = match authority.rsplit_once('@') {
            Some((userinfo, authority)) => (authority, Some(parse_auth(userinfo)?)),
            None => (authority, None),
        };
        if authority.is_empty() || authority.ends_with(':') {
            return Err(ClickHouseTargetError::InvalidAuthority);
        }
        let endpoint = if https {
            ClickHouseEndpoint::Https(https_endpoint(authority)?)
        } else {
            ClickHouseEndpoint::HttpLoopback(plaintext_loopback(authority)?)
        };
        if !https && auth.is_some() {
            return Err(ClickHouseTargetError::PlaintextCredentials);
        }

        Ok(Self {
            endpoint,
            database,
            auth,
        })
    }

    /// Return the credential-free HTTPS endpoint or direct plaintext socket.
    pub fn endpoint(&self) -> &ClickHouseEndpoint {
        &self.endpoint
    }

    /// Return the decoded database name.
    pub fn database(&self) -> &str {
        &self.database
    }
}

impl fmt::Debug for ClickHouseTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClickHouseTarget")
            .field("endpoint", &self.endpoint)
            .field("database", &self.database)
            .field("auth", &self.auth.as_ref().map(|_| "[redacted]"))
            .finish()
    }
}

fn https_endpoint(authority: &str) -> Result<Url, ClickHouseTargetError> {
    let mut endpoint = Url::parse(&format!("https://{authority}/"))
        .map_err(|_| ClickHouseTargetError::InvalidAuthority)?;
    if endpoint.port() == Some(0) {
        return Err(ClickHouseTargetError::InvalidAuthority);
    }
    let has_port = authority.contains(':') && !authority.ends_with(']');
    if !has_port {
        endpoint
            .set_port(Some(8443))
            .map_err(|()| ClickHouseTargetError::InvalidAuthority)?;
    }
    Ok(endpoint)
}

fn plaintext_loopback(authority: &str) -> Result<SocketAddr, ClickHouseTargetError> {
    let (ip, suffix) = if let Some(suffix) = authority.strip_prefix("127.0.0.1") {
        (IpAddr::V4(Ipv4Addr::LOCALHOST), suffix)
    } else if let Some(suffix) = authority.strip_prefix("[::1]") {
        (IpAddr::V6(Ipv6Addr::LOCALHOST), suffix)
    } else {
        return Err(ClickHouseTargetError::PlaintextRequiresLoopback);
    };
    let port = if suffix.is_empty() {
        8123
    } else {
        let port = suffix
            .strip_prefix(':')
            .ok_or(ClickHouseTargetError::PlaintextRequiresLoopback)?;
        if !port.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(ClickHouseTargetError::InvalidAuthority);
        }
        port.parse::<NonZeroU16>()
            .map_err(|_| ClickHouseTargetError::InvalidAuthority)?
            .get()
    };
    Ok(SocketAddr::new(ip, port))
}

fn parse_auth(userinfo: &str) -> Result<(String, String), ClickHouseTargetError> {
    if userinfo.contains('@') {
        return Err(ClickHouseTargetError::InvalidCredentials);
    }
    let (username, password) = userinfo.split_once(':').unwrap_or((userinfo, ""));
    let username = decode(username)?;
    let password = decode(password)?;
    if username.is_empty()
        || username.contains(':')
        || username
            .chars()
            .chain(password.chars())
            .any(char::is_control)
    {
        return Err(ClickHouseTargetError::InvalidCredentials);
    }
    Ok((username, password))
}

fn decode(input: &str) -> Result<String, ClickHouseTargetError> {
    let bytes = input.as_bytes();
    for (offset, &byte) in bytes.iter().enumerate() {
        if byte == b'%'
            && !matches!(bytes.get(offset + 1..offset + 3), Some([a, b]) if a.is_ascii_hexdigit() && b.is_ascii_hexdigit())
        {
            return Err(ClickHouseTargetError::InvalidEncoding);
        }
    }
    percent_decode_str(input)
        .decode_utf8()
        .map(std::borrow::Cow::into_owned)
        .map_err(|_| ClickHouseTargetError::InvalidEncoding)
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::{ClickHouseEndpoint, ClickHouseTarget, ClickHouseTargetError};

    #[test]
    fn separates_endpoint_database_and_decoded_credentials() {
        let target = ClickHouseTarget::parse(
            "clickhouse+https://my%40user:secret%3A%252F@warehouse.example/analytics%20db",
        )
        .unwrap();
        let ClickHouseEndpoint::Https(endpoint) = target.endpoint() else {
            panic!("expected HTTPS");
        };
        assert_eq!(endpoint.as_str(), "https://warehouse.example:8443/");
        assert_eq!(target.database(), "analytics db");
        assert_eq!(target.auth.as_ref().unwrap().0, "my@user");
        assert_eq!(target.auth.as_ref().unwrap().1, "secret:%2F");
        let debug = format!("{target:?}");
        assert!(!debug.contains("my@user"));
        assert!(!debug.contains("secret"));

        let target = ClickHouseTarget::parse("clickhouse+http://127.0.0.1/db").unwrap();
        assert!(target.auth.is_none());
        for userinfo in ["reader", "reader:secret"] {
            assert_redacted_error(
                &format!("clickhouse+http://{userinfo}@127.0.0.1/db"),
                ClickHouseTargetError::PlaintextCredentials,
            );
        }
    }

    #[test]
    fn distinguishes_clickhouse_defaults_from_explicit_ports() {
        for (input, expected) in [
            (
                "clickhouse+https://example.com/db",
                "https://example.com:8443/",
            ),
            (
                "clickhouse+https://example.com:443/db",
                "https://example.com/",
            ),
            ("clickhouse+https://[::1]:9443/db", "https://[::1]:9443/"),
        ] {
            let target = ClickHouseTarget::parse(input).unwrap();
            let ClickHouseEndpoint::Https(endpoint) = target.endpoint() else {
                panic!("expected HTTPS");
            };
            assert_eq!(endpoint.as_str(), expected);
            assert!(target.auth.is_none());
        }
    }

    #[test]
    fn returns_direct_loopback_sockets_with_default_and_explicit_ports() {
        for (input, expected) in [
            ("clickhouse+http://127.0.0.1/db", "127.0.0.1:8123"),
            ("clickhouse+http://127.0.0.1:80/db", "127.0.0.1:80"),
            ("clickhouse+http://[::1]/db", "[::1]:8123"),
            ("clickhouse+http://[::1]:80/db", "[::1]:80"),
        ] {
            let target = ClickHouseTarget::parse(input).unwrap();
            let ClickHouseEndpoint::HttpLoopback(address) = target.endpoint() else {
                panic!("expected direct socket");
            };
            assert_eq!(*address, expected.parse::<SocketAddr>().unwrap());
        }
    }

    #[test]
    fn refuses_plaintext_outside_exact_loopback_literals() {
        for host in [
            "localhost",
            "warehouse.example",
            "192.0.2.1",
            "127.0.0.10",
            "127.0.0.1.example",
            "127.1",
            "2130706433",
            "%31%32%37.0.0.1",
            "[0:0:0:0:0:0:0:1]",
            "[::ffff:127.0.0.1]",
        ] {
            let input = format!("clickhouse+http://reader:secret@{host}/db");
            assert_redacted_error(&input, ClickHouseTargetError::PlaintextRequiresLoopback);
        }
    }

    #[test]
    fn rejects_ambiguous_or_malformed_components_without_echoing_input() {
        use ClickHouseTargetError as Error;

        assert_redacted_error("https://reader:secret@localhost/db", Error::InvalidScheme);
        for (target, expected) in [
            ("localhost/db?q=x", Error::InvalidUrl),
            ("localhost/db#x", Error::InvalidUrl),
            ("localhost/db\\x", Error::InvalidUrl),
            ("localhost/db x", Error::InvalidUrl),
            ("localhost:/db", Error::InvalidAuthority),
            ("localhost:0/db", Error::InvalidAuthority),
            ("/db", Error::InvalidAuthority),
            ("localhost/", Error::InvalidDatabase),
            ("localhost/db/extra", Error::InvalidDatabase),
            ("localhost/db%2fextra", Error::InvalidDatabase),
            ("localhost/db%5Cextra", Error::InvalidDatabase),
            ("localhost/%2e%2E", Error::InvalidDatabase),
            ("localhost/db%00", Error::InvalidDatabase),
            ("localhost/db%2", Error::InvalidEncoding),
            ("localhost/db%FF", Error::InvalidEncoding),
        ] {
            assert_redacted_error(
                &format!("clickhouse+https://reader:secret@{target}"),
                expected,
            );
        }
        for (userinfo, expected) in [
            ("reader:secret%Q7", Error::InvalidEncoding),
            (":secret", Error::InvalidCredentials),
            ("read%3Aer:secret", Error::InvalidCredentials),
            ("reader:secret%0A", Error::InvalidCredentials),
            ("reader:secret@other", Error::InvalidCredentials),
        ] {
            assert_redacted_error(
                &format!("clickhouse+https://{userinfo}@localhost/db"),
                expected,
            );
        }
    }

    #[test]
    fn refuses_invalid_plaintext_ports() {
        for host in ["127.0.0.1:0", "127.0.0.1:65536", "[::1]:+80", "[::1]:"] {
            let input = format!("clickhouse+http://reader:secret@{host}/db");
            assert_redacted_error(&input, ClickHouseTargetError::InvalidAuthority);
        }
    }

    fn assert_redacted_error(input: &str, expected: ClickHouseTargetError) {
        let error = ClickHouseTarget::parse(input).unwrap_err();
        assert_eq!(error, expected);
        assert!(!error.to_string().contains("secret"));
        assert!(!format!("{error:?}").contains("secret"));
    }
}
