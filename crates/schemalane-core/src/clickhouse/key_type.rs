//! Which type changes the server accepts for a key column.
//!
//! The server refuses `MODIFY COLUMN` on a column of the sorting, primary, partition or
//! sampling key unless the new type stores the same bytes the old one did (code 524). The
//! type of a migration's `ALTER` is a scalar or `Nullable` scalar, so only the old types the
//! server spells in more than one way matter: `Bool` for `UInt8`, `Date` for `UInt16`,
//! `DateTime` (with or without a time zone) for `UInt32`, an `Enum` for its integer, and
//! `LowCardinality(String)`. Probed on the pinned server (26.8.58.3) over every ordered pair
//! of the types an `ALTER` can write (each scalar, bare and under `Nullable`), these are the
//! only pairs outside identity it accepts, and the `Nullable` of each; every other pair is
//! refused, among them `IPv4` and `UInt32`, `Date32` and `Int32`, and any widening. A change
//! that is not listed is refused.

use super::{
    history_definition::{Lexeme, lexemes},
    scanner::TokenKind::{Number, StringLiteral, Symbol, Word},
};

/// Whether the server accepts changing a key column from the type `old` to `new`, both as the
/// server spells a type.
pub(super) fn key_type_change_is_safe(old: &str, new: &str) -> bool {
    let (Ok(old), Ok(new)) = (lexemes(old), lexemes(new)) else {
        return false;
    };
    let old = without_low_cardinality(&old);
    stored(old) == stored(&new) || enum_as_integer(old, &new)
}

/// A string type reads the same stored in `LowCardinality`, but only as the whole type of the
/// column.
fn without_low_cardinality<'a, 'sql>(tokens: &'a [Lexeme<'sql>]) -> &'a [Lexeme<'sql>] {
    match tokens {
        [
            (Word, "LowCardinality"),
            (Symbol, "("),
            inner @ ..,
            (Symbol, ")"),
        ] if matches!(
            inner,
            [(Word, "String")]
                | [(Word, "FixedString"), ..]
                | [
                    (Word, "Nullable"),
                    (Symbol, "("),
                    (Word, "String"),
                    (Symbol, ")")
                ]
                | [(Word, "Nullable"), (Symbol, "("), (Word, "FixedString"), ..]
        ) =>
        {
            inner
        }
        _ => tokens,
    }
}

fn unwrap_nullable<'a, 'sql>(tokens: &'a [Lexeme<'sql>]) -> (bool, &'a [Lexeme<'sql>]) {
    match tokens {
        [(Word, "Nullable"), (Symbol, "("), inner @ .., (Symbol, ")")] => (true, inner),
        _ => (false, tokens),
    }
}

/// An `Enum8` stores an `Int8`, and an `Enum16` an `Int16`, also under `Nullable`.
fn enum_as_integer(old: &[Lexeme<'_>], new: &[Lexeme<'_>]) -> bool {
    let ((old_nullable, old), (new_nullable, new)) = (unwrap_nullable(old), unwrap_nullable(new));
    old_nullable == new_nullable
        && matches!(
            (old.first(), new),
            (Some((Word, "Enum8")), [(Word, "Int8")]) | (Some((Word, "Enum16")), [(Word, "Int16")])
        )
}

/// The type with what does not change the stored bytes removed: the time zone of a
/// `DateTime`, and the names that spell an integer, `Bool` (`UInt8`), `Date` (`UInt16`) and
/// `DateTime` (`UInt32`).
fn stored(tokens: &[Lexeme<'_>]) -> Vec<String> {
    let mut stored = Vec::new();
    let mut index = 0;
    while let Some((kind, text)) = tokens.get(index) {
        let rest = &tokens[index + 1..];
        let (pushed, skipped) = match (*kind, *text, rest) {
            (Word, "Bool", _) => (vec!["UInt8"], 0),
            (Word, "Date", _) => (vec!["UInt16"], 0),
            (Word, "DateTime", [(Symbol, "("), (StringLiteral, _), (Symbol, ")"), ..]) => {
                (vec!["UInt32"], 3)
            }
            (Word, "DateTime", _) => (vec!["UInt32"], 0),
            (
                Word,
                "DateTime64",
                [
                    (Symbol, "("),
                    (Number, precision),
                    (Symbol, ","),
                    (StringLiteral, _),
                    (Symbol, ")"),
                    ..,
                ],
            ) => (vec!["DateTime64", "(", *precision, ")"], 5),
            (_, text, _) => (vec![text], 0),
        };
        stored.extend(pushed.into_iter().map(str::to_owned));
        index += 1 + skipped;
    }
    stored
}

#[cfg(test)]
mod tests {
    use super::key_type_change_is_safe;

    /// Each row was probed on 26.8.58.3 as a `MODIFY COLUMN` of a key column.
    #[test]
    fn key_type_changes_follow_the_server() {
        for (old, new, accepted) in [
            ("UInt8", "UInt8", true),
            ("UInt8", "UInt16", false),
            ("Int32", "Int64", false),
            ("UInt8", "Int8", false),
            ("UInt8", "Nullable(UInt8)", false),
            ("Nullable(Int8)", "Nullable(UInt8)", false),
            ("Date", "Date32", false),
            ("Date", "DateTime", false),
            ("Date", "UInt16", true),
            ("UInt16", "Date", true),
            ("Nullable(Date)", "Nullable(UInt16)", true),
            ("Nullable(UInt16)", "Nullable(Date)", true),
            ("Date", "Nullable(UInt16)", false),
            ("UInt16", "Date32", false),
            ("Date32", "Int32", false),
            ("DateTime", "UInt32", true),
            ("UInt32", "DateTime", true),
            ("Nullable(DateTime)", "Nullable(UInt32)", true),
            ("Nullable(UInt32)", "Nullable(DateTime)", true),
            ("DateTime('UTC')", "UInt32", true),
            ("Nullable(DateTime('UTC'))", "Nullable(UInt32)", true),
            ("UInt32", "Nullable(DateTime)", false),
            ("UInt64", "DateTime", false),
            ("Int32", "DateTime", false),
            ("IPv4", "UInt32", false),
            ("DateTime64(3)", "Int64", false),
            ("Decimal(9, 2)", "Int32", false),
            ("String", "FixedString(4)", false),
            ("UInt8", "Bool", true),
            ("Bool", "UInt8", true),
            ("Nullable(Bool)", "Nullable(UInt8)", true),
            ("DateTime", "DateTime", true),
            ("DateTime('UTC')", "DateTime", true),
            ("Nullable(DateTime('UTC'))", "Nullable(DateTime)", true),
            ("DateTime64(3, 'UTC')", "DateTime64(3)", true),
            ("DateTime64(3)", "DateTime64(6)", false),
            ("LowCardinality(String)", "String", true),
            ("LowCardinality(FixedString(4))", "FixedString(4)", true),
            ("LowCardinality(Nullable(String))", "Nullable(String)", true),
            ("LowCardinality(Nullable(String))", "String", false),
            ("Enum8('x' = 1)", "Int8", true),
            ("Enum16('x' = 1)", "Int16", true),
            ("Nullable(Enum8('x' = 1))", "Nullable(Int8)", true),
            ("Nullable(Enum8('x' = 1))", "Int8", false),
            ("Enum8('x' = 1)", "UInt8", false),
            ("Enum16('x' = 1)", "Int8", false),
            ("Int8", "Enum8('x' = 1)", false),
            ("Array(UInt8)", "UInt8", false),
        ] {
            assert_eq!(
                key_type_change_is_safe(old, new),
                accepted,
                "{old} -> {new}"
            );
        }
    }

    /// Every ordered pair of the types an `ALTER` can write, probed on 26.8.58.3 as a
    /// `MODIFY COLUMN` of an `ORDER BY` column: of 1,936 pairs, these 6 plus identity (44)
    /// and their `Nullable` forms (6) were accepted.
    #[test]
    fn the_scalar_set_is_closed_over_the_probed_pairs() {
        const SCALARS: [&str; 22] = [
            "Int8", "Int16", "Int32", "Int64", "Int128", "Int256", "UInt8", "UInt16", "UInt32",
            "UInt64", "UInt128", "UInt256", "Float32", "Float64", "UUID", "Date", "Date32",
            "DateTime", "IPv4", "IPv6", "String", "Bool",
        ];
        const SAME_STORAGE: [(&str, &str); 6] = [
            ("UInt8", "Bool"),
            ("Bool", "UInt8"),
            ("UInt16", "Date"),
            ("Date", "UInt16"),
            ("UInt32", "DateTime"),
            ("DateTime", "UInt32"),
        ];
        let types: Vec<String> = SCALARS
            .iter()
            .flat_map(|scalar| [(*scalar).to_owned(), format!("Nullable({scalar})")])
            .collect();
        for old in &types {
            for new in &types {
                let probed = old == new
                    || SAME_STORAGE.iter().any(|(from, to)| {
                        (old.as_str(), new.as_str()) == (*from, *to)
                            || (old.as_str(), new.as_str())
                                == (&format!("Nullable({from})"), &format!("Nullable({to})"))
                    });
                assert_eq!(key_type_change_is_safe(old, new), probed, "{old} -> {new}");
            }
        }
    }
}
