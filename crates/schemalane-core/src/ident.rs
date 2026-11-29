pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn qualified_table(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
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
    use super::bounded_name;

    #[test]
    fn long_unicode_identifiers_are_byte_bounded_and_suffixes_are_distinct() {
        let base = "界".repeat(21);
        let names = ["_pk", "_origin_uq", "_deferred"].map(|suffix| bounded_name(&base, suffix));
        assert!(names.iter().all(|name| name.len() <= 63));
        assert_ne!(names[0], names[1]);
        assert_ne!(names[1], names[2]);
    }
}
