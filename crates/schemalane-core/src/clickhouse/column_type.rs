//! The spelling the server persists for a column type a migration writes.
//!
//! `system.columns` and `SHOW CREATE TABLE` report `Int32` for `INT`, `String` for
//! `VARCHAR(10)` and `Decimal(5, 0)` for `DEC(5)`. Fresh preflight judges the table a
//! migration declares before the server has created it, so it writes the type the way the
//! server will. `INT SIGNED`, `DOUBLE PRECISION` and the other multi-word aliases are
//! matched whole. The alias list is the server's `system.data_type_families`, and a
//! Docker test compares the two.

use super::{
    history_definition::Lexeme,
    scanner::TokenKind::{self, Number, StringLiteral, Symbol, Word},
};

/// What the server does with the arguments of a type it renames.
#[derive(Clone, Copy)]
enum Family {
    /// Rename and drop numeric arguments, as `VARCHAR(10)` and `INT(11)` lose theirs.
    Plain(&'static str),
    /// Rename and keep the arguments.
    Keep(&'static str),
    /// `DEC(5)` is `Decimal(5, 0)`.
    Decimal,
    /// `ENUM('a', 'b')` is `Enum8('a' = 1, 'b' = 2)`.
    Enum,
    /// The server derives the persisted type from the arguments.
    Unsupported,
}

const PLAIN: &[(&str, &[&str])] = &[
    ("Bool", &["BOOL", "BOOLEAN"]),
    ("Float32", &["FLOAT", "REAL", "SINGLE"]),
    ("Float64", &["DOUBLE", "DOUBLE PRECISION"]),
    ("IPv4", &["INET4"]),
    ("IPv6", &["INET6"]),
    ("Int16", &["SMALLINT", "SMALLINT SIGNED"]),
    (
        "Int32",
        &[
            "INT",
            "INT SIGNED",
            "INTEGER",
            "INTEGER SIGNED",
            "MEDIUMINT",
            "MEDIUMINT SIGNED",
        ],
    ),
    ("Int64", &["BIGINT", "BIGINT SIGNED", "SIGNED"]),
    (
        "Int8",
        &["BYTE", "INT1", "INT1 SIGNED", "TINYINT", "TINYINT SIGNED"],
    ),
    (
        "String",
        &[
            "BINARY LARGE OBJECT",
            "BINARY VARYING",
            "BLOB",
            "BYTEA",
            "CHAR",
            "CHAR LARGE OBJECT",
            "CHAR VARYING",
            "CHARACTER",
            "CHARACTER LARGE OBJECT",
            "CHARACTER VARYING",
            "CLOB",
            "LONGBLOB",
            "LONGTEXT",
            "MEDIUMBLOB",
            "MEDIUMTEXT",
            "NATIONAL CHAR",
            "NATIONAL CHAR VARYING",
            "NATIONAL CHARACTER",
            "NATIONAL CHARACTER LARGE OBJECT",
            "NATIONAL CHARACTER VARYING",
            "NCHAR",
            "NCHAR LARGE OBJECT",
            "NCHAR VARYING",
            "NVARCHAR",
            "TEXT",
            "TINYBLOB",
            "TINYTEXT",
            "VARBINARY",
            "VARCHAR",
            "VARCHAR2",
        ],
    ),
    ("UInt16", &["SMALLINT UNSIGNED", "YEAR"]),
    (
        "UInt32",
        &["INT UNSIGNED", "INTEGER UNSIGNED", "MEDIUMINT UNSIGNED"],
    ),
    ("UInt64", &["BIGINT UNSIGNED", "BIT", "SET", "UNSIGNED"]),
    ("UInt8", &["INT1 UNSIGNED", "TINYINT UNSIGNED"]),
];

/// Families the server matches without regard to case, and the aliases that keep their
/// arguments.
const KEEP: &[(&str, &[&str])] = &[
    ("Date", &["DATE"]),
    ("Date32", &["DATE32"]),
    ("DateTime", &["DATETIME", "TIMESTAMP"]),
    ("DateTime32", &["DATETIME32"]),
    ("DateTime64", &["DATETIME64"]),
    ("Decimal128", &["DECIMAL128"]),
    ("Decimal256", &["DECIMAL256"]),
    ("Decimal32", &["DECIMAL32"]),
    ("Decimal64", &["DECIMAL64"]),
    ("FixedString", &["BINARY"]),
    ("Geometry", &["GEOMETRY"]),
    ("JSON", &["JSON"]),
    ("Time", &["TIME"]),
    ("Time64", &["TIME64"]),
];

const DECIMAL: &[&str] = &["DEC", "DECIMAL", "FIXED", "NUMERIC"];
const UNSUPPORTED: &[&str] = &["NESTED"];

fn family(words: &[Lexeme<'_>]) -> Option<Family> {
    let key = words
        .iter()
        .map(|(_, word)| word.to_ascii_uppercase())
        .collect::<Vec<_>>()
        .join(" ");
    let in_group = |groups: &[(&'static str, &[&str])]| {
        groups
            .iter()
            .find(|(_, names)| names.contains(&key.as_str()))
            .map(|(canonical, _)| *canonical)
    };
    if key == "ENUM" {
        Some(Family::Enum)
    } else if DECIMAL.contains(&key.as_str()) {
        Some(Family::Decimal)
    } else if UNSUPPORTED.contains(&key.as_str()) {
        Some(Family::Unsupported)
    } else if let Some(canonical) = in_group(PLAIN) {
        Some(Family::Plain(canonical))
    } else {
        in_group(KEEP).map(Family::Keep)
    }
}

const LONGEST_ALIAS: usize = 4;

/// Write `tokens`, the type of one column, as the server persists it, or `None` for a type
/// whose persisted spelling this cannot derive.
pub(super) fn canonical_type(tokens: &[Lexeme<'_>]) -> Option<Vec<(TokenKind, String)>> {
    let mut canonical: Vec<(TokenKind, String)> = Vec::new();
    let mut index = 0;
    while let Some(&(kind, text)) = tokens.get(index) {
        let found = (kind == Word)
            .then(|| {
                (1..=LONGEST_ALIAS).rev().find_map(|len| {
                    let words = tokens.get(index..index + len)?;
                    let ends_a_type = tokens.get(index + len).is_none_or(|(kind, text)| {
                        *kind == Symbol && matches!(*text, "(" | ")" | ",")
                    });
                    (ends_a_type && words.iter().all(|(kind, _)| *kind == Word))
                        .then(|| family(words).map(|family| (len, family)))
                        .flatten()
                })
            })
            .flatten();
        let Some((len, family)) = found else {
            if kind == Word && ["Enum8", "Enum16"].contains(&text) {
                let arguments = take_arguments(&tokens[index + 1..])?;
                canonical.extend(enum_type(Some(text), arguments)?);
                index += arguments.len() + 3;
                continue;
            }
            canonical.push((kind, text.to_owned()));
            index += 1;
            continue;
        };
        index += len;
        let word = |name: &str| (Word, name.to_owned());
        let arguments = take_arguments(&tokens[index..]);
        match family {
            Family::Unsupported => return None,
            Family::Enum => {
                let arguments = arguments?;
                canonical.extend(enum_type(None, arguments)?);
                index += arguments.len() + 2;
            }
            Family::Plain(name) => {
                canonical.push(word(name));
                if let Some(arguments) = arguments {
                    if !arguments
                        .iter()
                        .all(|(kind, text)| *kind == Number || (*kind == Symbol && *text == ","))
                    {
                        return None;
                    }
                    index += arguments.len() + 2;
                }
            }
            Family::Keep(name) => canonical.push(word(name)),
            Family::Decimal => {
                canonical.push(word("Decimal"));
                if let Some([(Number, precision)]) = arguments {
                    canonical.extend([
                        (Symbol, "(".to_owned()),
                        (Number, (*precision).to_owned()),
                        (Symbol, ",".to_owned()),
                        (Number, "0".to_owned()),
                        (Symbol, ")".to_owned()),
                    ]);
                    index += 3;
                }
            }
        }
    }
    Some(canonical)
}

/// The tokens between the parentheses that open `tokens`, when they do.
fn take_arguments<'a, 'sql>(tokens: &'a [Lexeme<'sql>]) -> Option<&'a [Lexeme<'sql>]> {
    let [(Symbol, "("), rest @ ..] = tokens else {
        return None;
    };
    let mut depth = 1usize;
    for (position, (kind, text)) in rest.iter().enumerate() {
        if *kind == Symbol {
            match *text {
                "(" | "[" => depth += 1,
                ")" | "]" => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(&rest[..position]);
                    }
                }
                _ => {}
            }
        }
    }
    None
}

/// An enum written the way the server persists it: every value numbered, from one when the
/// author numbers none, and `Enum` sized to the values. A value whose literal needs
/// escaping is not derived.
fn enum_type(size: Option<&str>, arguments: &[Lexeme<'_>]) -> Option<Vec<(TokenKind, String)>> {
    let mut previous = 0i64;
    let mut values = Vec::new();
    for element in arguments.split(|(kind, text)| *kind == Symbol && *text == ",") {
        let (literal, value) = match element {
            [(StringLiteral, literal)] => (*literal, previous.checked_add(1)?),
            [(StringLiteral, literal), (Symbol, "="), (Number, number)] => {
                (*literal, number.parse().ok()?)
            }
            [
                (StringLiteral, literal),
                (Symbol, "="),
                (Symbol, sign @ ("+" | "-")),
                (Number, number),
            ] => {
                let magnitude: i64 = number.parse().ok()?;
                let value = if *sign == "-" {
                    magnitude.checked_neg()?
                } else {
                    magnitude
                };
                (*literal, value)
            }
            _ => return None,
        };
        let inner = literal.strip_prefix('\'')?.strip_suffix('\'')?;
        if inner.contains(['\\', '\'']) {
            return None;
        }
        previous = value;
        values.push((literal, value));
    }
    let fits_i8 = values.iter().all(|(_, value)| i8::try_from(*value).is_ok());
    let fits_i16 = values
        .iter()
        .all(|(_, value)| i16::try_from(*value).is_ok());
    let name = match size {
        Some("Enum8") => fits_i8.then_some("Enum8")?,
        Some("Enum16") => fits_i16.then_some("Enum16")?,
        None if fits_i8 => "Enum8",
        None if fits_i16 => "Enum16",
        Some(_) | None => return None,
    };
    let mut tokens = vec![(Word, name.to_owned()), (Symbol, "(".to_owned())];
    for (position, (literal, value)) in values.into_iter().enumerate() {
        if position > 0 {
            tokens.push((Symbol, ",".to_owned()));
        }
        tokens.extend([
            (StringLiteral, literal.to_owned()),
            (Symbol, "=".to_owned()),
        ]);
        if value < 0 {
            tokens.push((Symbol, "-".to_owned()));
        }
        tokens.push((Number, value.unsigned_abs().to_string()));
    }
    tokens.push((Symbol, ")".to_owned()));
    Some(tokens)
}

#[cfg(test)]
mod tests {
    use super::canonical_type;
    use crate::clickhouse::history_definition::lexemes;

    fn canonical(written: &str) -> Option<String> {
        let tokens = lexemes(written).unwrap();
        canonical_type(&tokens).map(|tokens| {
            tokens
                .iter()
                .map(|(_, text)| text.as_str())
                .collect::<Vec<_>>()
                .join(" ")
        })
    }

    #[test]
    fn types_are_written_as_the_server_persists_them() {
        for (written, expected) in [
            ("Int32", "Int32"),
            ("INT", "Int32"),
            ("int", "Int32"),
            ("INT(11)", "Int32"),
            ("INT UNSIGNED", "UInt32"),
            ("unsigned", "UInt64"),
            ("BIGINT", "Int64"),
            ("TEXT", "String"),
            ("VARCHAR(10)", "String"),
            ("national character varying(3)", "String"),
            ("DOUBLE PRECISION", "Float64"),
            ("float", "Float32"),
            ("BOOLEAN", "Bool"),
            ("DATETIME", "DateTime"),
            ("TIMESTAMP", "DateTime"),
            ("date", "Date"),
            ("DEC(5)", "Decimal ( 5 , 0 )"),
            ("Nullable(INT)", "Nullable ( Int32 )"),
            ("Array(TEXT)", "Array ( String )"),
            ("Map(TEXT, INT)", "Map ( String , Int32 )"),
            (
                "LowCardinality(Nullable(TEXT))",
                "LowCardinality ( Nullable ( String ) )",
            ),
            (
                "Tuple(year Int32, b TEXT)",
                "Tuple ( year Int32 , b String )",
            ),
            ("Enum8('a' = 1, 'b' = 2)", "Enum8 ( 'a' = 1 , 'b' = 2 )"),
            ("Enum8('a', 'b')", "Enum8 ( 'a' = 1 , 'b' = 2 )"),
            ("ENUM('x', 'y')", "Enum8 ( 'x' = 1 , 'y' = 2 )"),
            ("Enum('m' = 5, 'n')", "Enum8 ( 'm' = 5 , 'n' = 6 )"),
            ("Enum('p' = 1, 'q' = 200)", "Enum16 ( 'p' = 1 , 'q' = 200 )"),
            ("Nullable(Enum16('z'))", "Nullable ( Enum16 ( 'z' = 1 ) )"),
            (
                "SimpleAggregateFunction(sum, INT)",
                "SimpleAggregateFunction ( sum , Int32 )",
            ),
            ("DateTime64(3, 'UTC')", "DateTime64 ( 3 , 'UTC' )"),
        ] {
            assert_eq!(canonical(written).as_deref(), Some(expected), "{written}");
        }
        for unsupported in ["Enum8('it''s')", "Enum8(a)", "Nested(a INT)", "INT(a)"] {
            assert_eq!(canonical(unsupported), None, "{unsupported}");
        }
    }

    #[test]
    fn signed_enum_values_are_preserved_and_validated() {
        for (written, expected) in [
            (
                "Enum8('error' = -1, 'ok' = 0)",
                "Enum8 ( 'error' = - 1 , 'ok' = 0 )",
            ),
            (
                "Enum8('error' = -128, 'ok' = +127)",
                "Enum8 ( 'error' = - 128 , 'ok' = 127 )",
            ),
            ("Enum('a' = -2, 'b')", "Enum8 ( 'a' = - 2 , 'b' = - 1 )"),
            (
                "Enum('a' = -200, 'b')",
                "Enum16 ( 'a' = - 200 , 'b' = - 199 )",
            ),
            (
                "Enum16('a' = -32768, 'b' = +32767)",
                "Enum16 ( 'a' = - 32768 , 'b' = 32767 )",
            ),
            (
                "Nullable(Enum8('error' = -1, 'ok' = 0))",
                "Nullable ( Enum8 ( 'error' = - 1 , 'ok' = 0 ) )",
            ),
        ] {
            assert_eq!(canonical(written).as_deref(), Some(expected), "{written}");
        }
        for unsupported in [
            "Enum8('a' = -129)",
            "Enum8('a' = 128)",
            "Enum16('a' = -32769)",
            "Enum16('a' = 32768)",
            "Enum('a' = 40000)",
        ] {
            assert_eq!(canonical(unsupported), None, "{unsupported}");
        }
    }
}
