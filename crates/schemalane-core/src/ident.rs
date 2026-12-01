pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn qualified_table(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

/// Bytes of `ident` that PostgreSQL stores.
///
/// Names longer than 63 bytes are cut on a character boundary, matching `name`
/// and quoted identifiers.
pub(crate) fn postgres_name(ident: &str) -> &str {
    if ident.len() <= 63 {
        return ident;
    }
    let mut end = 63;
    while end > 0 && !ident.is_char_boundary(end) {
        end -= 1;
    }
    &ident[..end]
}

pub(crate) fn bounded_name(base: &str, suffix: &str) -> String {
    if base.len() + suffix.len() <= 63 {
        return format!("{base}{suffix}");
    }
    let hash = crc32fast::hash(base.as_bytes());
    let tail = format!("_{hash:08x}{suffix}");
    let mut end = 63 - tail.len();
    while !base.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{tail}", &base[..end])
}

#[cfg(test)]
mod tests {
    use super::{bounded_name, postgres_name};

    #[test]
    fn postgres_name_matches_multibyte_truncation() {
        let stored = format!("t{}", "雪".repeat(20));
        let first = format!("{stored}雪_one");
        let second = format!("{stored}雪_two");
        assert_eq!(postgres_name(&first), stored);
        assert_eq!(postgres_name(&second), stored);
        assert_eq!(
            bounded_name(postgres_name(&first), "_s_idx"),
            bounded_name(postgres_name(&second), "_s_idx")
        );

        let ascii = "a".repeat(60);
        assert_eq!(postgres_name(&format!("{ascii}🂡")), ascii);
        let exact = "界".repeat(21);
        assert_eq!(postgres_name(&exact), exact);
        assert_eq!(postgres_name(&format!("{exact}x")), exact);
        assert_eq!(
            postgres_name("flyway_schema_history"),
            "flyway_schema_history"
        );
    }

    #[test]
    fn long_unicode_identifiers_are_byte_bounded_and_suffixes_are_distinct() {
        let base = "界".repeat(21);
        let names = ["_pk", "_origin_uq", "_deferred"].map(|suffix| bounded_name(&base, suffix));
        assert!(names.iter().all(|name| name.len() <= 63));
        assert_ne!(names[0], names[1]);
        assert_ne!(names[1], names[2]);
    }
}
