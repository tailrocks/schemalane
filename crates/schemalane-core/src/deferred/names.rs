//! PostgreSQL's index and constraint names.
//!
//! The rules match `ChooseIndexName` and `ChooseConstraintName`: truncate the
//! longer input to the name length, keep the label intact, then append a
//! decimal suffix to the label until the name is free. Relation names and
//! constraint names are separate sets. A name that cannot be formed is
//! [`NameDecision::Unknown`] and must not be invented.

use std::collections::{BTreeMap, BTreeSet};

const NAMEDATALEN: usize = 64;
const MAX_IDENT: usize = NAMEDATALEN - 1;
const PASS_LIMIT: u32 = 10_000;

/// Generated names below count UTF-8 bytes. That matches PostgreSQL only when
/// the server encoding is UTF8. Callers must not allocate names otherwise.
pub(crate) fn generated_names_match_server(server_encoding: &str) -> bool {
    server_encoding.eq_ignore_ascii_case("UTF8")
}

/// A computed name, a name that is already reserved, or an unknowable name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NameDecision {
    /// The name is free and is now reserved in the namespace.
    Assigned(String),
    /// An explicit name is already present.
    Taken,
    /// The inputs cannot produce PostgreSQL's name.
    Unknown,
}

/// One index column's name inputs, in `CREATE INDEX` order.
pub(crate) struct IndexNameColumn<'a> {
    /// `indexcolname`, when the statement names the expression.
    pub(crate) indexcolname: &'a str,
    /// Column name, when the index key is a plain column.
    pub(crate) name: &'a str,
}

/// Relation and constraint names already present in one schema.
///
/// Generated constraint names are unique per schema, matching
/// `ChooseConstraintName`. An explicit constraint name is unique per table.
#[derive(Debug, Default, Clone)]
pub(crate) struct Namespace {
    relations: BTreeSet<String>,
    constraints: BTreeSet<String>,
    relation_constraints: BTreeMap<String, BTreeSet<String>>,
}

impl Namespace {
    pub(crate) fn reserve_relation(&mut self, name: &str) {
        self.relations.insert(name.to_owned());
    }

    /// Reserves `name` for generated-name allocation.
    ///
    /// `relation` records the table that owns an explicit or generated table
    /// constraint. Domain constraints pass `None`: they block generated names
    /// and do not collide with a table's explicit name.
    pub(crate) fn reserve_constraint(&mut self, relation: Option<&str>, name: &str) {
        self.constraints.insert(name.to_owned());
        if let Some(relation) = relation {
            self.relation_constraints
                .entry(relation.to_owned())
                .or_default()
                .insert(name.to_owned());
        }
    }

    pub(crate) fn has_relation(&self, name: &str) -> bool {
        self.relations.contains(name)
    }

    pub(crate) fn has_constraint(&self, relation: &str, name: &str) -> bool {
        self.relation_constraints
            .get(relation)
            .is_some_and(|names| names.contains(name))
    }

    /// Reserves `name` as a relation, or reports that it is already reserved.
    pub(crate) fn claim_relation(&mut self, name: &str) -> NameDecision {
        claim(&mut self.relations, name)
    }

    /// Reserves an explicit constraint name on `relation`.
    ///
    /// The same name on another table stays available. Either claim blocks a
    /// later generated name in the schema.
    pub(crate) fn claim_constraint(&mut self, relation: &str, name: &str) -> NameDecision {
        if self.has_constraint(relation, name) {
            NameDecision::Taken
        } else {
            self.reserve_constraint(Some(relation), name);
            NameDecision::Assigned(name.to_owned())
        }
    }

    /// Reserves the next `table_columns_idx` name.
    pub(crate) fn allocate_index(&mut self, table: &str, columns: &[String]) -> NameDecision {
        let Some(addition) = name_addition(columns) else {
            return NameDecision::Unknown;
        };
        self.allocate_relation(table, Some(&addition), "idx", false)
    }

    /// Reserves the next `table_pkey` or `table_columns_key` name.
    ///
    /// A key owns an index of that name, so the name is also a constraint name on `table`.
    pub(crate) fn allocate_key(
        &mut self,
        table: &str,
        primary: bool,
        columns: &[String],
    ) -> NameDecision {
        let decision = if primary {
            self.allocate_relation(table, None, "pkey", true)
        } else if let Some(addition) = name_addition(columns) {
            self.allocate_relation(table, Some(&addition), "key", true)
        } else {
            NameDecision::Unknown
        };
        if let NameDecision::Assigned(name) = &decision {
            self.reserve_constraint(Some(table), name);
        }
        decision
    }

    /// Reserves an explicit key name as both a relation and a constraint of `table`.
    pub(crate) fn claim_key(&mut self, table: &str, name: &str) -> NameDecision {
        if self.relations.contains(name) || self.has_constraint(table, name) {
            return NameDecision::Taken;
        }
        self.reserve_relation(name);
        self.reserve_constraint(Some(table), name);
        NameDecision::Assigned(name.to_owned())
    }

    /// Reserves the next `table_columns_fkey` name.
    ///
    /// Constraint names do not consider relation names. A table named
    /// `child_a_fkey` does not block that constraint name.
    pub(crate) fn allocate_foreign_key(&mut self, table: &str, columns: &[String]) -> NameDecision {
        let Some(addition) = name_addition(columns) else {
            return NameDecision::Unknown;
        };
        let Some(name) = choose_name(table, Some(&addition), "fkey", &self.constraints) else {
            return NameDecision::Unknown;
        };
        self.reserve_constraint(Some(table), &name);
        NameDecision::Assigned(name)
    }

    /// Reserves the next `table_column_not_null` name, as PostgreSQL 18 does for
    /// a `NOT NULL` constraint.
    pub(crate) fn allocate_not_null(&mut self, table: &str, column: &str) -> NameDecision {
        let Some(name) = choose_name(table, Some(column), "not_null", &self.constraints) else {
            return NameDecision::Unknown;
        };
        self.reserve_constraint(Some(table), &name);
        NameDecision::Assigned(name)
    }

    fn allocate_relation(
        &mut self,
        table: &str,
        addition: Option<&str>,
        label: &str,
        isconstraint: bool,
    ) -> NameDecision {
        let blocked = |name: &str| {
            self.relations.contains(name) || (isconstraint && self.constraints.contains(name))
        };
        let Some(name) = choose_with(table, addition, label, blocked) else {
            return NameDecision::Unknown;
        };
        self.relations.insert(name.clone());
        NameDecision::Assigned(name)
    }
}

fn claim(names: &mut BTreeSet<String>, name: &str) -> NameDecision {
    if names.contains(name) {
        NameDecision::Taken
    } else {
        names.insert(name.to_owned());
        NameDecision::Assigned(name.to_owned())
    }
}

/// Column-name list passed to `ChooseIndexName`, including `INCLUDE` columns.
///
/// An expression has no column name in the raw statement. PostgreSQL derives
/// that label later, so the list is unknown and the index name must not be stamped.
pub(crate) fn index_column_names(columns: &[IndexNameColumn<'_>]) -> Option<Vec<String>> {
    if columns.is_empty() {
        return None;
    }
    let mut result = Vec::with_capacity(columns.len());
    for column in columns {
        let origin = if !column.indexcolname.is_empty() {
            column.indexcolname
        } else if !column.name.is_empty() {
            column.name
        } else {
            return None;
        };
        let mut chosen = origin.to_owned();
        let mut suffix = 1u32;
        while result.iter().any(|existing| existing == &chosen) {
            if suffix > PASS_LIMIT {
                return None;
            }
            let digits = suffix.to_string();
            suffix += 1;
            let bytes = origin.as_bytes();
            let keep = pg_mbcliplen(bytes, bytes.len(), MAX_IDENT.saturating_sub(digits.len()));
            let mut buf = bytes.get(..keep)?.to_vec();
            buf.extend_from_slice(digits.as_bytes());
            chosen = String::from_utf8(buf).ok()?;
        }
        result.push(chosen);
    }
    Some(result)
}

fn name_addition(columns: &[String]) -> Option<String> {
    if columns.is_empty() {
        return None;
    }
    let mut buf = [0u8; NAMEDATALEN * 2];
    let mut buflen = 0usize;
    for column in columns {
        if buflen > 0 {
            if buflen >= buf.len() {
                return None;
            }
            buf[buflen] = b'_';
            buflen += 1;
        }
        let limit = buf.len().saturating_sub(buflen).min(NAMEDATALEN);
        if limit == 0 {
            return None;
        }
        let source = column.as_bytes();
        let copy = source.len().min(limit - 1);
        buf[buflen..buflen + copy].copy_from_slice(source.get(..copy)?);
        buf[buflen + copy] = 0;
        buflen += copy;
        if buflen >= NAMEDATALEN {
            break;
        }
    }
    String::from_utf8(buf.get(..buflen)?.to_vec()).ok()
}

fn choose_name(
    name1: &str,
    name2: Option<&str>,
    label: &str,
    blocked: &BTreeSet<String>,
) -> Option<String> {
    choose_with(name1, name2, label, |name| blocked.contains(name))
}

/// PostgreSQL leaves the full generated label and any collision suffix intact.
pub(super) fn may_be_not_null_name(name: &str) -> bool {
    name.rsplit_once("_not_null")
        .is_some_and(|(_, suffix)| suffix.bytes().all(|byte| byte.is_ascii_digit()))
}

fn choose_with(
    name1: &str,
    name2: Option<&str>,
    label: &str,
    blocked: impl Fn(&str) -> bool,
) -> Option<String> {
    let mut pass = 0u32;
    let mut modlabel = truncate_bytes(label, MAX_IDENT)?;
    loop {
        let candidate = make_object_name(name1, name2, &modlabel)?;
        if !blocked(&candidate) {
            return Some(candidate);
        }
        pass = pass.checked_add(1)?;
        if pass > PASS_LIMIT {
            return None;
        }
        modlabel = truncate_bytes(&format!("{label}{pass}"), MAX_IDENT)?;
    }
}

fn make_object_name(name1: &str, name2: Option<&str>, label: &str) -> Option<String> {
    let name2_len = name2.map_or(0, str::len);
    let mut overhead = label.len() + 1;
    if name2.is_some() {
        overhead += 1;
    }
    if overhead >= NAMEDATALEN {
        return None;
    }
    let avail = MAX_IDENT - overhead;
    let mut name1_len = name1.len();
    let mut name2_len = name2_len;
    while name1_len + name2_len > avail {
        if name1_len > name2_len {
            name1_len -= 1;
        } else {
            name2_len -= 1;
        }
    }
    let name1_bytes = name1.as_bytes();
    name1_len = pg_mbcliplen(name1_bytes, name1_len, name1_len);
    let name2_bytes = name2.map(str::as_bytes);
    if let Some(bytes) = name2_bytes {
        name2_len = pg_mbcliplen(bytes, name2_len, name2_len);
    }
    let mut out = Vec::with_capacity(name1_len + name2_len + overhead);
    out.extend_from_slice(name1_bytes.get(..name1_len)?);
    if let Some(bytes) = name2_bytes {
        out.push(b'_');
        out.extend_from_slice(bytes.get(..name2_len)?);
    }
    out.push(b'_');
    out.extend_from_slice(label.as_bytes());
    String::from_utf8(out).ok()
}

fn truncate_bytes(value: &str, max_bytes: usize) -> Option<String> {
    let bytes = value.as_bytes();
    let cut = bytes.len().min(max_bytes);
    std::str::from_utf8(bytes.get(..cut)?)
        .ok()
        .map(ToOwned::to_owned)
}

fn pg_mbcliplen(bytes: &[u8], len: usize, limit: usize) -> usize {
    let limit = len.min(limit).min(bytes.len());
    let mut index = 0;
    while index < limit {
        let width = utf8_mblen(bytes[index]);
        if index + width > limit {
            break;
        }
        index += width;
    }
    index
}

fn utf8_mblen(lead: u8) -> usize {
    if lead < 0x80 {
        1
    } else if lead & 0xe0 == 0xc0 {
        2
    } else if lead & 0xf0 == 0xe0 {
        3
    } else if lead & 0xf8 == 0xf0 {
        4
    } else {
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assigned(decision: NameDecision) -> String {
        match decision {
            NameDecision::Assigned(name) => name,
            other => panic!("expected an assigned name, got {other:?}"),
        }
    }

    #[test]
    fn short_names_follow_postgresql_labels() {
        let mut names = Namespace::default();
        assert_eq!(
            assigned(names.allocate_index("t", &["a".into()])),
            "t_a_idx"
        );
        assert_eq!(
            assigned(names.allocate_index("t", &["a".into()])),
            "t_a_idx1"
        );
        assert_eq!(
            assigned(names.allocate_index("t", &["a".into(), "b".into(), "c".into()])),
            "t_a_b_c_idx"
        );
        assert_eq!(
            assigned(names.allocate_index("T", &["A".into()])),
            "T_A_idx"
        );
        let mut foreign_keys = Namespace::default();
        assert_eq!(
            assigned(foreign_keys.allocate_foreign_key("child", &["parent_id".into()])),
            "child_parent_id_fkey"
        );
    }

    #[test]
    fn relation_names_do_not_block_constraint_names() {
        let mut names = Namespace::default();
        names.reserve_relation("child_a_fkey");
        assert_eq!(
            assigned(names.allocate_foreign_key("child", &["a".into()])),
            "child_a_fkey"
        );
        assert_eq!(
            names.claim_constraint("child", "child_a_fkey"),
            NameDecision::Taken
        );
        assert_eq!(
            names.claim_constraint("other", "child_a_fkey"),
            NameDecision::Assigned("child_a_fkey".to_owned())
        );
        assert_eq!(
            assigned(names.allocate_foreign_key("child", &["a".into()])),
            "child_a_fkey1"
        );
        names.reserve_constraint(None, "t_a_idx");
        assert_eq!(
            assigned(names.allocate_index("t", &["a".into()])),
            "t_a_idx"
        );
        assert_eq!(names.claim_relation("t_a_idx"), NameDecision::Taken);
    }

    #[test]
    fn long_names_truncate_before_the_label_suffix() {
        let table = "a".repeat(60);
        let mut names = Namespace::default();
        assert_eq!(
            assigned(names.allocate_index(&table, &["a".into()])),
            format!("{}_a_idx", "a".repeat(57))
        );
        assert_eq!(
            assigned(names.allocate_index(&table, &["a".into()])),
            format!("{}_a_idx1", "a".repeat(56))
        );
        assert!(assigned(names.allocate_index("t", &["a".into()])).len() <= MAX_IDENT);
    }

    #[test]
    fn truncation_keeps_utf8_character_boundaries() {
        let table = "界".repeat(20);
        let mut names = Namespace::default();
        let name = assigned(names.allocate_index(&table, &["ä".into()]));
        assert!(name.is_char_boundary(name.len()));
        assert_eq!(name.chars().filter(|ch| *ch == '界').count(), 18);
        assert!(name.ends_with("_ä_idx"));
        assert!(name.len() <= MAX_IDENT);
    }

    #[test]
    fn column_addition_stops_at_the_name_buffer() {
        let columns = vec!["a".repeat(63), "b".repeat(63), "c".into()];
        let addition = name_addition(&columns).expect("addition");
        assert!(addition.starts_with(&"a".repeat(63)));
        assert!(addition.contains('b'));
        assert!(!addition.contains('c'));
    }

    #[test]
    fn duplicate_index_columns_receive_numeric_suffixes() {
        let duplicates = [
            IndexNameColumn {
                indexcolname: "",
                name: "a",
            },
            IndexNameColumn {
                indexcolname: "",
                name: "a",
            },
        ];
        assert_eq!(
            index_column_names(&duplicates).expect("columns"),
            vec!["a".to_owned(), "a1".to_owned()]
        );
        let expression = [
            IndexNameColumn {
                indexcolname: "",
                name: "a",
            },
            IndexNameColumn {
                indexcolname: "",
                name: "a",
            },
            IndexNameColumn {
                indexcolname: "",
                name: "",
            },
        ];
        assert!(index_column_names(&expression).is_none());
        let labeled = [IndexNameColumn {
            indexcolname: "lower",
            name: "",
        }];
        assert_eq!(
            index_column_names(&labeled).expect("columns"),
            vec!["lower".to_owned()]
        );
    }

    #[test]
    fn generated_names_require_a_utf8_server() {
        assert!(generated_names_match_server("UTF8"));
        assert!(generated_names_match_server("utf8"));
        assert!(!generated_names_match_server("LATIN1"));
        assert!(!generated_names_match_server("SQL_ASCII"));
    }

    #[test]
    fn empty_column_lists_are_unknown() {
        let mut names = Namespace::default();
        assert_eq!(names.allocate_index("t", &[]), NameDecision::Unknown);
        assert_eq!(names.allocate_foreign_key("t", &[]), NameDecision::Unknown);
        assert!(index_column_names(&[]).is_none());
    }
}
