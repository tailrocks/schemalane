use std::borrow::Cow;

use super::{
    marker_catalog::backquoted,
    scanner::{Scanner, TokenKind},
};

pub(super) fn policy_listing_column(database: &str) -> String {
    let name = if valid_bare_identifier(database) {
        Cow::Borrowed(database)
    } else {
        Cow::Owned(backquoted(database))
    };
    format!("CREATE ROW POLICIES ON {name}.*")
}

fn valid_bare_identifier(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        && ![
            "null", "distinct", "all", "table", "select", "from", "values",
        ]
        .iter()
        .any(|keyword| name.eq_ignore_ascii_case(keyword))
}

/// Classify one definition rendered by the direct access-entity interpreter.
/// That interpreter emits exactly one fully qualified scope for each policy.
pub(super) fn affects_history(statement: &str, database: &str, table: &str) -> Option<bool> {
    use TokenKind::{Separator, Symbol, Word};

    let mut lexer = Scanner::new(statement);
    let mut next = || {
        let token = lexer.next_token().ok().flatten()?;
        Some((token.kind, &statement[token.range]))
    };
    for keyword in ["CREATE", "ROW", "POLICY"] {
        if next()? != (Word, keyword) {
            return None;
        }
    }
    canonical_identifier(next()?)?;
    if next()? != (Word, "ON") || canonical_identifier(next()?)? != database {
        return None;
    }
    if next()? != (Symbol, ".") {
        return None;
    }
    let target = next()?;
    let affects = target == (Symbol, "*") || canonical_identifier(target)? == table;
    if let Some(token) = lexer.next_token().ok()? {
        if token.kind != Word
            || !["AS", "FOR", "USING", "TO", "WITH"].contains(&&statement[token.range])
        {
            return None;
        }
        while let Some(token) = lexer.next_token().ok()? {
            if token.kind == Separator {
                return None;
            }
        }
    }
    Some(affects)
}

fn canonical_identifier((kind, literal): (TokenKind, &str)) -> Option<Cow<'_, str>> {
    if kind == TokenKind::Word && valid_bare_identifier(literal) {
        return Some(Cow::Borrowed(literal));
    }
    if kind != TokenKind::QuotedIdentifier {
        return None;
    }
    let mut escaped = literal.strip_prefix('`')?.strip_suffix('`')?.chars();
    let mut decoded = String::new();
    while let Some(character) = escaped.next() {
        match character {
            '\\' => {
                let decoded_character = match escaped.next()? {
                    character @ ('\\' | '`') => character,
                    'b' => '\u{8}',
                    'f' => '\u{c}',
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    '0' => '\0',
                    _ => return None,
                };
                decoded.push(decoded_character);
            }
            '`' => return None,
            other if other.is_control() => return None,
            other => decoded.push(other),
        }
    }
    (!decoded.is_empty()).then_some(Cow::Owned(decoded))
}

#[cfg(test)]
mod tests {
    use super::{affects_history, policy_listing_column};

    #[test]
    fn finds_history_and_wildcard_policies_but_accepts_unrelated_tables() {
        assert_eq!(
            affects_history(
                "CREATE ROW POLICY hide ON events.history USING 0 TO ALL",
                "events",
                "history",
            ),
            Some(true)
        );
        assert_eq!(
            affects_history(
                "CREATE ROW POLICY hide ON events.* AS RESTRICTIVE FOR SELECT USING 0 TO other",
                "events",
                "history",
            ),
            Some(true)
        );
        assert_eq!(
            affects_history(
                r"CREATE ROW POLICY `role policy` ON `e\`v`.`history\\name` USING 0",
                "e`v",
                "history\\name",
            ),
            Some(true)
        );
        assert_eq!(
            affects_history(
                "CREATE ROW POLICY hide ON events.`*` USING name = 'events.history'",
                "events",
                "history",
            ),
            Some(false)
        );
    }

    #[test]
    fn matches_native_headers_for_database_keyword_identifiers() {
        for database in [
            "Distinct", "ALL", "taBle", "SELECT", "From", "VALUES", "NULL",
        ] {
            assert_eq!(
                policy_listing_column(database),
                format!("CREATE ROW POLICIES ON `{database}`.*")
            );
        }
    }

    #[test]
    fn decodes_canonical_escaped_policy_names_without_changing_their_scope() {
        let policy = r"CREATE ROW POLICY `audit\nrole` ON `SELECT`.`table\tname\nsuffix` USING 0";
        assert_eq!(
            affects_history(policy, "SELECT", "table\tname\nsuffix"),
            Some(true)
        );
        assert_eq!(affects_history(policy, "SELECT", "history"), Some(false));
        assert_eq!(
            affects_history(
                r"CREATE ROW POLICY role ON `SELECT`.`audit\x0aname` USING 0",
                "SELECT",
                "history",
            ),
            None
        );
    }

    #[test]
    fn refuses_policy_statements_without_unambiguous_database_scope() {
        for statement in [
            "CREATE ROW POLICY hide ON other.history TO ALL",
            "CREATE ROW POLICY hide ON history TO ALL",
            "CREATE ROW POLICY hide ON events.audit, events.history TO ALL",
            "CREATE ROW POLICY hide ON events.audit TO ALL; SELECT 1",
            r"CREATE ROW POLICY hide ON events.`hist\x6fry` TO ALL",
        ] {
            assert_eq!(affects_history(statement, "events", "history"), None);
        }
        assert_eq!(
            policy_listing_column("events"),
            "CREATE ROW POLICIES ON events.*"
        );
        assert_eq!(
            policy_listing_column("null"),
            "CREATE ROW POLICIES ON `null`.*"
        );
        assert_eq!(
            policy_listing_column("e`v"),
            r"CREATE ROW POLICIES ON `e\`v`.*"
        );
    }
}
