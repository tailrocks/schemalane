mod dictionaries;
mod joins;
mod views;

pub(super) use dictionaries::{DictionarySource, read_dictionary_source};
pub(in crate::clickhouse) use dictionaries::{
    read_argument, read_catalog_dictionary_functions, read_catalog_dictionary_source,
    read_dictionary_functions,
};
pub(in crate::clickhouse) use joins::{read_catalog_join_functions, read_join_functions};
pub(super) use views::read_view_destination;
pub(in crate::clickhouse) use views::read_view_triggers;

use crate::SchemalaneError;

use super::{
    alter_policy::simple_ttl_column,
    declared_layout::{DeclaredLayout, declared_layout},
    drop_policy::{DropOperation, DropSyntax},
    history_definition::{identifier_is, lexemes},
    marker_catalog::backquoted,
    policy::StatementFamily,
    scanner::{Scanner, TokenKind},
    sql_name::{LocalTable, is_keyword, is_symbol, read_catalog_table, read_local_table},
    write_policy::drop_kind,
};

/// Resolve a Join name from a function argument against the migration database.
/// A name qualified with another database has no local table.
pub(in crate::clickhouse) fn local_table_name<'a>(
    name: &'a str,
    database: &str,
) -> Option<&'a str> {
    match name.split_once('.') {
        Some((qualified, table)) => (qualified == database).then_some(table),
        None => Some(name),
    }
}

/// Resolve a dictionary name from a function argument against the migration
/// database. The server resolves a dot-free dictionary name through the server's
/// external dictionary loader first: XML-config dictionaries and Atomic
/// dictionaries registered under their UUID string win over the migration
/// database. Only `<database>.<dictionary>` goes through the database catalog, so
/// it is the only accepted form.
pub(in crate::clickhouse) fn qualified_dictionary_name<'a>(
    name: &'a str,
    database: &str,
) -> Result<&'a str, SchemalaneError> {
    match name.split_once('.') {
        Some((qualified, table)) if qualified == database && !table.contains('.') => Ok(table),
        _ => Err(SchemalaneError::Validation(format!(
            "ClickHouse dictionary reference '{name}' must be written '{database}.<dictionary>': \
             an unqualified name resolves through server-wide dictionaries before the migration \
             database"
        ))),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ObjectKind {
    Table(&'static str),
    View,
    MaterializedView,
    Dictionary,
}

impl ObjectKind {
    pub(super) fn engine(self) -> &'static str {
        match self {
            Self::Table(engine) => engine,
            Self::View => "View",
            Self::MaterializedView => "MaterializedView",
            Self::Dictionary => "Dictionary",
        }
    }

    pub(super) fn grant(self) -> &'static str {
        match self {
            Self::Table(_) => "TABLE",
            Self::View | Self::MaterializedView => "VIEW",
            Self::Dictionary => "DICTIONARY",
        }
    }
}

pub(super) struct ObjectChange {
    pub(super) kind: ObjectKind,
    pub(super) name: String,
    pub(super) destination: Option<String>,
    pub(super) source: Option<DictionarySource>,
    pub(super) create: bool,
    pub(super) guarded: bool,
    pub(super) definition: String,
    pub(super) sql: String,
    /// The columns and sorting layout of a created table.
    pub(super) layout: Option<Box<DeclaredLayout>>,
}

fn read_create_header<'a>(
    sql: &'a str,
    lexer: &mut Scanner<'_>,
    prefix: &str,
    database: &str,
    history: &str,
) -> Option<(LocalTable<'a>, bool)> {
    read_create_header_with(sql, lexer, prefix, database, history, false)
}

fn read_catalog_create_header<'a>(
    sql: &'a str,
    lexer: &mut Scanner<'_>,
    prefix: &str,
    database: &str,
    history: &str,
) -> Option<(LocalTable<'a>, bool)> {
    read_create_header_with(sql, lexer, prefix, database, history, true)
}

fn read_create_header_with<'a>(
    sql: &'a str,
    lexer: &mut Scanner<'_>,
    prefix: &str,
    database: &str,
    history: &str,
    catalog: bool,
) -> Option<(LocalTable<'a>, bool)> {
    for word in prefix.split_whitespace() {
        if !is_keyword(sql, &lexer.next_token().ok()??, word) {
            return None;
        }
    }
    let mut target = lexer.next_token().ok()??;
    let guarded = is_keyword(sql, &target, "IF");
    if guarded {
        for word in ["NOT", "EXISTS"] {
            if !is_keyword(sql, &lexer.next_token().ok()??, word) {
                return None;
            }
        }
        target = lexer.next_token().ok()??;
    }
    let object = if catalog {
        read_catalog_table(sql, lexer, target, database, history).ok()?
    } else {
        read_local_table(sql, lexer, target, database, history).ok()?
    };
    Some((object, guarded))
}

impl ObjectChange {
    pub(super) fn parse(
        sql: &str,
        family: StatementFamily,
        database: &str,
        history: &str,
    ) -> Option<Self> {
        let (kind, prefix) = match family {
            StatementFamily::CreateView => (ObjectKind::View, "CREATE VIEW"),
            StatementFamily::CreateMaterializedView => {
                (ObjectKind::MaterializedView, "CREATE MATERIALIZED VIEW")
            }
            StatementFamily::CreateDictionary => (ObjectKind::Dictionary, "CREATE DICTIONARY"),
            _ => return None,
        };
        let mut lexer = Scanner::new(sql);
        let (object, guarded) = read_create_header(sql, &mut lexer, prefix, database, history)?;
        let tail = object.tail?;
        let suffix = &sql[tail.range.start..];
        let mut body = Scanner::new(suffix);
        while let Some(token) = body.next_token().ok()? {
            if token.kind == TokenKind::Separator
                || [
                    "POPULATE", "REFRESH", "CLUSTER", "SETTINGS", "OUTFILE", "FORMAT", "ENGINE",
                ]
                .iter()
                .any(|word| is_keyword(suffix, &token, word))
            {
                return None;
            }
            if kind == ObjectKind::Dictionary
                && ["HOST", "PORT", "QUERY", "REPLICA", "SECURE"]
                    .iter()
                    .any(|word| is_keyword(suffix, &token, word))
            {
                return None;
            }
        }
        let source = if kind == ObjectKind::Dictionary {
            Some(read_dictionary_source(sql, database, history)?)
        } else {
            None
        };
        let destination = match kind {
            ObjectKind::MaterializedView if is_keyword(sql, &tail, "TO") => {
                Some(views::read_after_to(sql, lexer, database, history)?)
            }
            ObjectKind::View if is_keyword(sql, &tail, "AS") => None,
            ObjectKind::Dictionary => None,
            _ => return None,
        };
        let guard = if guarded { "IF NOT EXISTS " } else { "" };
        let sql = format!(
            "{prefix} {guard}{}.{} {suffix}",
            backquoted(database),
            backquoted(&object.name)
        );
        Some(Self {
            kind,
            name: object.name.into_owned(),
            destination,
            source,
            create: true,
            guarded,
            definition: format!("{prefix} {suffix}"),
            sql,
            layout: None,
        })
    }

    pub(super) fn drop_object(syntax: &DropSyntax<'_>, database: &str) -> Option<Self> {
        let [name] = syntax.targets.as_slice() else {
            return None;
        };
        let kind = match syntax.operation {
            DropOperation::Dictionary => ObjectKind::Dictionary,
            DropOperation::View => ObjectKind::View,
            _ => return None,
        };
        let guard = if syntax.if_exists { "IF EXISTS " } else { "" };
        let sql = format!(
            "DROP {} {guard}{}.{} SYNC",
            kind.grant(),
            backquoted(database),
            backquoted(name)
        );
        Some(Self {
            kind,
            name: name.to_string(),
            destination: None,
            source: None,
            create: false,
            guarded: syntax.if_exists,
            definition: String::new(),
            sql,
            layout: None,
        })
    }

    /// The privileges the server demands to run this statement, each as the tail of a
    /// `CHECK GRANT`. A materialized view with a `TO` table reads and writes that table
    /// when it is created.
    pub(super) fn required_grants(&self, database: &str) -> Vec<String> {
        let database = backquoted(database);
        let mut grants = Vec::new();
        if let ObjectKind::Table(engine) = self.kind {
            grants.push(format!("TABLE ENGINE ON {engine}"));
        }
        let action = if self.create { "CREATE" } else { "DROP" };
        grants.push(format!(
            "{action} {} ON {database}.{}",
            self.kind.grant(),
            backquoted(&self.name)
        ));
        if self.create
            && let Some(destination) = &self.destination
        {
            grants.push(format!(
                "SELECT, INSERT ON {database}.{}",
                backquoted(destination)
            ));
        }
        grants
    }

    pub(super) fn matches_engine(&self, engine: &str) -> bool {
        if self.create {
            return self.kind.engine() == engine;
        }
        let kind = drop_kind(engine);
        let operation = if self.kind == ObjectKind::Dictionary {
            DropOperation::Dictionary
        } else {
            DropOperation::View
        };
        operation.accepts_catalog_kind(kind)
    }
}

pub(in crate::clickhouse) fn column_ttls_are_simple(sql: &str, catalog: bool) -> Option<()> {
    let mut lexer = Scanner::new(sql);
    let mut depth = 0usize;
    let mut column_start = false;
    let mut names = std::collections::HashSet::new();
    while let Some(token) = lexer.next_token().ok()? {
        if depth == 1 && column_start {
            if matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier) {
                let name = if catalog {
                    super::sql_name::catalog_identifier(sql, &token).ok()?
                } else {
                    super::sql_name::identifier(sql, &token).ok()?
                };
                if !["INDEX", "CONSTRAINT", "PROJECTION"]
                    .iter()
                    .any(|word| name.eq_ignore_ascii_case(word))
                {
                    names.insert(name.into_owned());
                }
            }
            column_start = false;
        }
        if depth == 1 && is_keyword(sql, &token, "TTL") {
            let start = token.range.end;
            let mut lookahead = lexer.clone();
            let mut clause_depth = depth;
            let mut end = sql.len();
            while let Some(next) = lookahead.next_token().ok()? {
                if clause_depth == 1
                    && (is_keyword(sql, &next, "CODEC")
                        || is_keyword(sql, &next, "COMMENT")
                        || super::sql_name::is_symbol(sql, &next, ",")
                        || super::sql_name::is_symbol(sql, &next, ")"))
                {
                    end = next.range.start;
                    break;
                }
                if super::sql_name::is_symbol(sql, &next, "(")
                    || super::sql_name::is_symbol(sql, &next, "[")
                {
                    clause_depth += 1;
                } else if super::sql_name::is_symbol(sql, &next, ")")
                    || super::sql_name::is_symbol(sql, &next, "]")
                {
                    clause_depth = clause_depth.checked_sub(1)?;
                }
            }
            let lexemes = lexemes(&sql[start..end]).ok()?;
            let column = simple_ttl_column(&lexemes)?;
            if !names
                .iter()
                .any(|name| identifier_is(column, name.as_str()))
            {
                return None;
            }
        }
        if super::sql_name::is_symbol(sql, &token, "(")
            || super::sql_name::is_symbol(sql, &token, "[")
        {
            depth += 1;
            if depth == 1 {
                column_start = true;
            }
            continue;
        }
        if super::sql_name::is_symbol(sql, &token, ")")
            || super::sql_name::is_symbol(sql, &token, "]")
        {
            depth = depth.checked_sub(1)?;
            continue;
        }
        if depth == 1 && super::sql_name::is_symbol(sql, &token, ",") {
            column_start = true;
        }
    }
    Some(())
}

fn key_tail_is_clause(sql: &str, lexer: &Scanner) -> Option<bool> {
    Some(lexer.clone().next_token().ok()?.is_none_or(|next| {
        [
            "PARTITION",
            "ORDER",
            "PRIMARY",
            "SAMPLE",
            "SETTINGS",
            "COMMENT",
            "TTL",
        ]
        .iter()
        .any(|keyword| is_keyword(sql, &next, keyword))
    }))
}

fn engine_arguments_are_empty(sql: &str, lexer: &mut Scanner<'_>) -> Option<()> {
    let mut lookahead = lexer.clone();
    if lookahead
        .next_token()
        .ok()?
        .is_some_and(|token| is_symbol(sql, &token, "("))
    {
        *lexer = lookahead;
        if !is_symbol(sql, &lexer.next_token().ok()??, ")") {
            return None;
        }
    }
    Some(())
}

pub(in crate::clickhouse) fn merge_tree_keys_are_simple(sql: &str, catalog: bool) -> Option<()> {
    let mut lexer = Scanner::new(sql);
    let mut depth = 0usize;
    while let Some(token) = lexer.next_token().ok()? {
        if super::sql_name::is_symbol(sql, &token, "(")
            || super::sql_name::is_symbol(sql, &token, "[")
        {
            depth += 1;
            continue;
        }
        if super::sql_name::is_symbol(sql, &token, ")")
            || super::sql_name::is_symbol(sql, &token, "]")
        {
            depth = depth.checked_sub(1)?;
            continue;
        }
        if depth != 0 {
            continue;
        }
        let primary = is_keyword(sql, &token, "PRIMARY");
        let ordered = is_keyword(sql, &token, "ORDER");
        if !primary
            && !ordered
            && !is_keyword(sql, &token, "PARTITION")
            && !is_keyword(sql, &token, "SAMPLE")
        {
            continue;
        }
        let separator = lexer.next_token().ok()??;
        if (primary && !is_keyword(sql, &separator, "KEY"))
            || (!primary && !is_keyword(sql, &separator, "BY"))
        {
            return None;
        }
        let key = lexer.next_token().ok()??;
        if ordered && is_keyword(sql, &key, "tuple") {
            if !super::sql_name::is_symbol(sql, &lexer.next_token().ok()??, "(")
                || !super::sql_name::is_symbol(sql, &lexer.next_token().ok()??, ")")
            {
                return None;
            }
            if !key_tail_is_clause(sql, &lexer)? {
                return None;
            }
            continue;
        }
        if catalog {
            super::sql_name::catalog_identifier(sql, &key).ok()?
        } else {
            super::sql_name::identifier(sql, &key).ok()?
        };
        if !key_tail_is_clause(sql, &lexer)? {
            return None;
        }
    }
    Some(())
}

const GENERIC_STORAGE_FORBIDDEN: &[&str] = &[
    "CLUSTER",
    "OUTFILE",
    "INFILE",
    "FUNCTION",
    "POPULATE",
    "REFRESH",
    "FORMAT",
    "DEFAULT",
    "ALIAS",
    "MATERIALIZED",
    "EPHEMERAL",
    "CONSTRAINT",
    "PROJECTION",
    "INDEX",
];

/// Consume a closed `SETTINGS name = <number>, ...` list that runs to the end of the statement.
fn read_storage_settings(sql: &str, lexer: &mut Scanner<'_>) -> Option<()> {
    loop {
        let setting = lexer.next_token().ok()??;
        if ![
            "index_granularity",
            "number_of_free_entries_in_pool_to_execute_mutation",
            "non_replicated_deduplication_window",
            "fsync_after_insert",
            "fsync_part_directory",
            "min_rows_to_fsync_after_merge",
        ]
        .iter()
        .any(|word| is_keyword(sql, &setting, word))
        {
            return None;
        }
        if !is_symbol(sql, &lexer.next_token().ok()??, "=") {
            return None;
        }
        let value = lexer.next_token().ok()??;
        let number = (value.kind == TokenKind::Number)
            .then(|| sql[value.range].parse::<u64>().ok())
            .flatten()?;
        // The server refuses a zero granularity and a boolean setting that is not 0 or 1.
        let admitted = if is_keyword(sql, &setting, "index_granularity") {
            number > 0
        } else if is_keyword(sql, &setting, "fsync_after_insert")
            || is_keyword(sql, &setting, "fsync_part_directory")
        {
            number <= 1
        } else {
            true
        };
        admitted.then_some(())?;
        let Some(separator) = lexer.next_token().ok()? else {
            return Some(());
        };
        if !is_symbol(sql, &separator, ",") {
            return None;
        }
    }
}

impl ObjectChange {
    pub(super) fn storage(sql: &str, database: &str, history: &str) -> Option<Self> {
        use super::{
            history_definition::history_column_names, sql_name::identifier, transport::local_engine,
        };
        let mut lexer = Scanner::new(sql);
        for keyword in ["CREATE", "TABLE"] {
            if !is_keyword(sql, &lexer.next_token().ok()??, keyword) {
                return None;
            }
        }
        let mut target = lexer.next_token().ok()??;
        let guarded = is_keyword(sql, &target, "IF");
        if guarded {
            for keyword in ["NOT", "EXISTS"] {
                if !is_keyword(sql, &lexer.next_token().ok()??, keyword) {
                    return None;
                }
            }
            target = lexer.next_token().ok()??;
        }
        let object = read_local_table(sql, &mut lexer, target, database, history).ok()?;
        let opening = object.tail?;
        if !is_symbol(sql, &opening, "(") {
            return None;
        }
        let mut depth = 1usize;
        let mut engine = None;
        let mut names = std::collections::HashSet::new();
        let mut column_start = true;
        while let Some(token) = lexer.next_token().ok()? {
            if token.kind == TokenKind::Separator
                || GENERIC_STORAGE_FORBIDDEN
                    .iter()
                    .any(|word| is_keyword(sql, &token, word))
            {
                return None;
            }
            if depth == 0 && is_keyword(sql, &token, "TTL") {
                return None;
            }
            if column_start {
                let name = identifier(sql, &token).ok()?;
                if !["INDEX", "CONSTRAINT", "PROJECTION"]
                    .iter()
                    .any(|word| name.eq_ignore_ascii_case(word))
                    && !names.insert(name)
                {
                    return None;
                }
                column_start = false;
            }
            if is_symbol(sql, &token, "(") {
                depth += 1;
                continue;
            }
            if is_symbol(sql, &token, ")") {
                depth = depth.checked_sub(1)?;
                continue;
            }
            if is_symbol(sql, &token, ",") && depth == 1 && engine.is_none() {
                column_start = true;
            }
            if is_keyword(sql, &token, "ENGINE") {
                if depth != 0 || engine.is_some() {
                    return None;
                }
                let mut next = lexer.next_token().ok()??;
                if is_symbol(sql, &next, "=") {
                    next = lexer.next_token().ok()??;
                }
                if next.kind != TokenKind::Word {
                    return None;
                }
                let name = local_engine(&sql[next.range])?;
                if matches!(name, "CollapsingMergeTree" | "VersionedCollapsingMergeTree") {
                    return None;
                }
                engine = Some(name);
                engine_arguments_are_empty(sql, &mut lexer)?;
            } else if is_keyword(sql, &token, "SETTINGS") {
                if depth != 0 || !engine?.ends_with("MergeTree") {
                    return None;
                }
                read_storage_settings(sql, &mut lexer)?;
                break;
            } else if depth == 0
                && ["AS", "SELECT", "EMPTY", "UUID"]
                    .iter()
                    .any(|word| is_keyword(sql, &token, word))
            {
                return None;
            }
        }
        if depth != 0
            || names.is_empty()
            || history_column_names()
                .iter()
                .all(|name| names.contains(*name))
        {
            return None;
        }
        let declaration = &sql[opening.range.start..];
        let guard = if guarded { "IF NOT EXISTS " } else { "" };
        let sql = format!(
            "CREATE TABLE {guard}{}.{} {}",
            backquoted(database),
            backquoted(&object.name),
            declaration
        );
        column_ttls_are_simple(&sql, false)?;
        merge_tree_keys_are_simple(&sql, false)?;
        let engine = engine.unwrap_or("MergeTree");
        let layout = declared_layout(declaration, engine)?;
        Some(Self {
            kind: ObjectKind::Table(engine),
            name: object.name.into_owned(),
            create: true,
            guarded,
            definition: format!("CREATE TABLE {declaration}"),
            sql,
            destination: None,
            source: None,
            layout: Some(Box::new(layout)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::qualified_dictionary_name;

    #[test]
    fn dictionary_names_must_carry_the_migration_database() {
        assert_eq!(
            qualified_dictionary_name("events.dict", "events").ok(),
            Some("dict")
        );
        for name in [
            "dict",
            "outside.dict",
            "events.a.dict",
            "0d7a53f5-8c4e-4e8a-9a35-1e1f1f3f3f3f",
            ".dict",
        ] {
            let error = qualified_dictionary_name(name, "events").expect_err(name);
            assert!(
                error.to_string().contains("events.<dictionary>"),
                "{name}: {error}"
            );
        }
    }

    use super::{ObjectChange, StatementFamily};

    #[test]
    fn required_grants_follow_the_statement_shape() {
        let view = |sql: &str, family| ObjectChange::parse(sql, family, "db", "history").unwrap();
        let mv = view(
            "CREATE MATERIALIZED VIEW mv TO dest AS SELECT id FROM src",
            StatementFamily::CreateMaterializedView,
        );
        assert_eq!(
            mv.required_grants("db"),
            [
                "CREATE VIEW ON `db`.`mv`".to_owned(),
                "SELECT, INSERT ON `db`.`dest`".to_owned()
            ]
        );
        let plain = view(
            "CREATE VIEW v AS SELECT id FROM src",
            StatementFamily::CreateView,
        );
        assert_eq!(plain.required_grants("db"), ["CREATE VIEW ON `db`.`v`"]);
        let table =
            ObjectChange::storage("CREATE TABLE t (id UInt64) ENGINE = Log", "db", "history")
                .unwrap();
        assert_eq!(
            table.required_grants("db"),
            ["TABLE ENGINE ON Log", "CREATE TABLE ON `db`.`t`"]
        );
    }

    #[test]
    fn storage_settings_keep_the_values_the_server_accepts() {
        for (settings, accepted) in [
            ("index_granularity = 4096", true),
            ("index_granularity = 0", false),
            ("fsync_after_insert = 1, fsync_part_directory = 0", true),
            ("fsync_after_insert = 2", false),
            ("fsync_part_directory = 5", false),
            ("non_replicated_deduplication_window = 0", true),
        ] {
            let sql = format!(
                "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS {settings}"
            );
            assert_eq!(
                ObjectChange::storage(&sql, "db", "history").is_some(),
                accepted,
                "{settings}"
            );
        }
    }

    #[test]
    fn generic_storage_create_rejects_table_expressions() {
        for declaration in [
            "CONSTRAINT positive CHECK id > 0",
            "PROJECTION ids (SELECT id ORDER BY id)",
            "INDEX id_index id TYPE minmax GRANULARITY 1",
        ] {
            let sql = format!(
                "CREATE TABLE stored (id UInt64, {declaration}) \
                 ENGINE = MergeTree ORDER BY id"
            );
            assert!(
                ObjectChange::storage(&sql, "default", "history").is_none(),
                "{declaration}"
            );
        }
    }

    #[test]
    fn generic_storage_create_accepts_only_simple_merge_tree_keys() {
        assert!(
            ObjectChange::storage(
                "CREATE TABLE stored (id UInt64, ts DateTime) ENGINE = MergeTree \
                 PARTITION BY id ORDER BY id PRIMARY KEY id SAMPLE BY id",
                "default",
                "history"
            )
            .is_some()
        );
        assert!(
            ObjectChange::storage(
                "CREATE TABLE stored (id UInt64) ENGINE = MergeTree ORDER BY tuple()",
                "default",
                "history"
            )
            .is_some()
        );
        for storage in [
            "PARTITION BY dictGetUInt64('outside.secret', 'value', 1) ORDER BY id",
            "PARTITION BY id + dictGetUInt64('outside.secret', 'value', 1) ORDER BY id",
            "ORDER BY toDate(ts)",
            "ORDER BY id PRIMARY KEY dictGetUInt64('outside.secret', 'value', 1)",
            "ORDER BY id SAMPLE BY dictGetUInt64('outside.secret', 'value', 1)",
        ] {
            let sql = format!(
                "CREATE TABLE stored (id UInt64, ts DateTime) ENGINE = MergeTree {storage}"
            );
            assert!(
                ObjectChange::storage(&sql, "default", "history").is_none(),
                "{storage}"
            );
        }
    }

    #[test]
    fn generic_storage_create_rejects_table_ttl_but_not_column_ttl() {
        for storage in [
            "TTL ts + INTERVAL 1 DAY",
            "TTL ts + INTERVAL 1 DAY GROUP BY id SET id = dictGet('outside.secret', 'value', 1)",
        ] {
            let sql = format!(
                "CREATE TABLE stored (id UInt64, ts DateTime) \
                 ENGINE = MergeTree ORDER BY id {storage}"
            );
            assert!(
                ObjectChange::storage(&sql, "default", "history").is_none(),
                "{storage}"
            );
        }
        for ttl in [
            "protected_udf(ts)",
            "ts + toIntervalDay(dictGet('outside.secret', 'value', 1))",
        ] {
            let sql = format!(
                "CREATE TABLE stored (id UInt64, ts DateTime, value UInt64 TTL {ttl}) \
                 ENGINE = MergeTree ORDER BY id"
            );
            assert!(
                ObjectChange::storage(&sql, "default", "history").is_none(),
                "{ttl}"
            );
        }
        assert!(
            ObjectChange::storage(
                "CREATE TABLE stored (id UInt64, ts DateTime, value UInt64 TTL ts + INTERVAL 1 DAY) \
                 ENGINE = MergeTree ORDER BY id",
                "default",
                "history"
            )
            .is_some()
        );
    }

    #[test]
    fn generic_storage_create_rejects_stored_column_expressions() {
        for expression in ["DEFAULT 1", "ALIAS id", "MATERIALIZED id", "EPHEMERAL id"] {
            let sql = format!(
                "CREATE TABLE stored (id UInt64, copied UInt64 {expression}) \
                 ENGINE = MergeTree ORDER BY id"
            );
            assert!(
                ObjectChange::storage(&sql, "default", "history").is_none(),
                "{expression}"
            );
        }
        assert!(
            ObjectChange::storage(
                "CREATE TABLE stored (id UInt64) ENGINE = MergeTree ORDER BY id",
                "default",
                "history"
            )
            .is_some()
        );
    }

    #[test]
    fn generic_storage_create_rejects_deprecated_engine_arguments() {
        for engine in ["Memory", "Null", "Log", "TinyLog", "StripeLog"] {
            let sql = format!("CREATE TABLE stored (id UInt64) ENGINE = {engine}");
            assert!(
                ObjectChange::storage(&sql, "default", "history").is_some(),
                "{engine}"
            );
        }
        assert!(
            ObjectChange::storage(
                "CREATE TABLE stored (id UInt64, ts DateTime) ENGINE = MergeTree() ORDER BY id",
                "default",
                "history"
            )
            .is_some()
        );
        for arguments in [
            "toDate(ts), id, 8192",
            "toDate(ts), 1, dictGetUInt64('outside.secret', 'value', 1), 8192",
        ] {
            let sql = format!(
                "CREATE TABLE stored (id UInt64, ts DateTime) ENGINE = MergeTree({arguments})"
            );
            assert!(
                ObjectChange::storage(&sql, "default", "history").is_none(),
                "{arguments}"
            );
        }
    }

    #[test]
    fn dictionary_sources_are_local_complete_and_unreserved() {
        let dictionary = |source: &str| {
            let sql = format!(
                "CREATE DICTIONARY events_dict (id UInt64) PRIMARY KEY id \
                 SOURCE(CLICKHOUSE({source})) LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())"
            );
            ObjectChange::parse(
                &sql,
                StatementFamily::CreateDictionary,
                "default",
                "history",
            )
        };
        let change = dictionary("DB 'default' TABLE 'events'").unwrap();
        let source = change.source.unwrap();
        assert_eq!(source.database, "default");
        assert_eq!(source.table, "events");
        assert!(source.user.is_none() && source.password.is_none());
        let credentials =
            dictionary("DB 'default' TABLE 'events' USER 'migration' PASSWORD 'secret'")
                .unwrap()
                .source
                .unwrap();
        assert_eq!(credentials.user.as_deref(), Some("migration"));
        assert_eq!(credentials.password.as_deref(), Some("secret"));
        assert!(dictionary("TABLE events DB default").is_some());
        let expression = "CREATE DICTIONARY events_dict (id UInt64, value UInt64 EXPRESSION dictGet('outside', 'value', 1)) \
                          PRIMARY KEY id SOURCE(CLICKHOUSE(DB 'default' TABLE 'events')) \
                          LIFETIME(MIN 0 MAX 60) LAYOUT(HASHED())";
        assert!(
            ObjectChange::parse(
                expression,
                StatementFamily::CreateDictionary,
                "default",
                "history"
            )
            .is_none()
        );
        for source in [
            "DB 'default' TABLE 'history'",
            "DB 'default' TABLE 'flyway_schema_history'",
            "DB 'outside' TABLE 'events'",
            "DB 'default'",
            "TABLE 'events'",
            "DB 'default' DB 'default' TABLE 'events'",
            "DB 'default' TABLE 'events' TABLE 'other'",
        ] {
            assert!(dictionary(source).is_none(), "{source}");
        }
    }
}
