use super::{
    bootstrap::ProtocolUuid,
    marker_catalog::backquoted,
    scanner::{Scanner, TokenKind},
};

type Lexeme<'a> = (TokenKind, &'a str);

pub(super) fn proves_eager_atomic(statement: &str, database: &str) -> bool {
    let mut scanner = Scanner::new(statement);
    let mut lexemes = Vec::new();
    loop {
        match scanner.next_token() {
            Ok(Some(token)) => lexemes.push((token.kind, &statement[token.range])),
            Ok(None) => break,
            Err(_) => return false,
        }
    }
    eager_atomic_definition(&lexemes, database).is_some()
}

fn eager_atomic_definition(tokens: &[Lexeme<'_>], database: &str) -> Option<()> {
    use TokenKind::{QuotedIdentifier, StringLiteral, Symbol, Word};

    let [(Word, "CREATE"), (Word, "DATABASE"), rest @ ..] = tokens else {
        return None;
    };
    let rest = match rest {
        [(Word, "IF"), (Word, "NOT"), (Word, "EXISTS"), rest @ ..] => rest,
        _ => rest,
    };
    let [name, rest @ ..] = rest else {
        return None;
    };
    if *name != (Word, database) && *name != (QuotedIdentifier, backquoted(database).as_str()) {
        return None;
    }
    let rest = if let [(Word, "UUID"), (StringLiteral, quoted_uuid), tail @ ..] = rest {
        ProtocolUuid::parse(quoted_uuid.strip_prefix('\'')?.strip_suffix('\'')?).ok()?;
        tail
    } else {
        rest
    };
    let [(Word, "ENGINE"), (Symbol, "="), (Word, "Atomic"), rest @ ..] = rest else {
        return None;
    };
    let rest = match rest {
        [(Symbol, "("), (Symbol, ")"), rest @ ..] => rest,
        _ => rest,
    };
    let rest = if let [(Word, "SETTINGS"), rest @ ..] = rest {
        let mut rest = rest;
        let mut lazy_setting_seen = false;
        let mut disk_setting_seen = false;
        loop {
            let [key, (Symbol, "="), value @ ..] = rest else {
                return None;
            };
            rest = match key {
                (Word, "lazy_load_tables") | (QuotedIdentifier, "`lazy_load_tables`")
                    if !lazy_setting_seen =>
                {
                    lazy_setting_seen = true;
                    let [literal, tail @ ..] = value else {
                        return None;
                    };
                    if !is_eager_loading_value(*literal) {
                        return None;
                    }
                    tail
                }
                (Word, "disk") | (QuotedIdentifier, "`disk`") if !disk_setting_seen => {
                    disk_setting_seen = true;
                    after_disk_value(value)?
                }
                _ => return None,
            };
            if let [(Symbol, ","), tail @ ..] = rest {
                rest = tail;
            } else {
                break rest;
            }
        }
    } else {
        rest
    };

    matches!(rest, [] | [(Word, "COMMENT"), (StringLiteral, _)]).then_some(())
}

fn is_eager_loading_value((kind, text): Lexeme<'_>) -> bool {
    match kind {
        TokenKind::Number => text == "0",
        TokenKind::Word => {
            text.eq_ignore_ascii_case("false") || text.eq_ignore_ascii_case("default")
        }
        TokenKind::StringLiteral => text == "'0'" || text.eq_ignore_ascii_case("'false'"),
        _ => false,
    }
}

fn after_disk_value<'a, 'statement>(
    tokens: &'a [Lexeme<'statement>],
) -> Option<&'a [Lexeme<'statement>]> {
    use TokenKind::{StringLiteral, Symbol, Word};

    match tokens {
        [(StringLiteral, _), tail @ ..] => Some(tail),
        [(Word, name), (Symbol, "("), arguments @ ..] if name.eq_ignore_ascii_case("disk") => {
            let mut depth = 1_u32;
            for (index, token) in arguments.iter().enumerate() {
                match token {
                    (Symbol, "(") => depth = depth.checked_add(1)?,
                    (Symbol, ")") => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(&arguments[index + 1..]);
                        }
                    }
                    _ => {}
                }
            }
            None
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::proves_eager_atomic;

    #[test]
    fn authoritative_database_definition_proves_eager_atomic_loading() {
        for definition in [
            "CREATE DATABASE events ENGINE = Atomic",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 0",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = DEFAULT",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = '0'",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 'false'",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 'FALSE'",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 'FaLsE'",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = FALSE",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS disk = 'metadata', lazy_load_tables = false COMMENT 'lazy_load_tables=1'",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS disk = disk(type = 'local', path = concat('x', 'y'))",
            "CREATE DATABASE IF NOT EXISTS `events` UUID '851b95f7-4867-40fc-8108-f8960f468233' ENGINE = Atomic() COMMENT 'example'",
        ] {
            assert!(proves_eager_atomic(definition, "events"), "{definition}");
        }
        assert!(proves_eager_atomic(
            r"CREATE DATABASE `a\` b` ENGINE = Atomic SETTINGS `lazy_load_tables` = 0",
            "a` b",
        ));
    }

    #[test]
    fn refuses_lazy_or_inconclusive_database_metadata() {
        for definition in [
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 1",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 'TRUE'",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 'falsey'",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = ' false '",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS disk = disk(type = 'local'), lazy_load_tables = 1",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 0, lazy_load_tables = 1",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS lazy_load_tables = 0,",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS disk = disk(type = 'local'",
            "CREATE DATABASE events ENGINE = Atomic SETTINGS unknown = 0",
            "CREATE DATABASE elsewhere ENGINE = Atomic",
            "CREATE DATABASE events ENGINE = Replicated",
            "CREATE DATABASE events ENGINE = Atomic; CREATE DATABASE another ENGINE = Atomic",
        ] {
            assert!(!proves_eager_atomic(definition, "events"), "{definition}");
        }
    }
}
