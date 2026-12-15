mod views;

pub(super) use views::read_view_destination;

use super::{
    drop_policy::{CatalogDropKind, DropOperation, DropSyntax},
    marker_catalog::backquoted,
    policy::StatementFamily,
    scanner::{Scanner, TokenKind},
    sql_name::{LocalTable, is_keyword, read_catalog_table, read_local_table},
};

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
    pub(super) create: bool,
    pub(super) guarded: bool,
    pub(super) sql: String,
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
        let mut has_source = false;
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
            if kind == ObjectKind::Dictionary && is_keyword(suffix, &token, "SOURCE") {
                if &suffix[body.next_token().ok()??.range] != "("
                    || !is_keyword(suffix, &body.next_token().ok()??, "CLICKHOUSE")
                {
                    return None;
                }
                has_source = true;
            }
            if kind == ObjectKind::Dictionary
                && [
                    "HOST", "PORT", "PASSWORD", "USER", "QUERY", "REPLICA", "SECURE",
                ]
                .iter()
                .any(|word| is_keyword(suffix, &token, word))
            {
                return None;
            }
        }
        let destination = match kind {
            ObjectKind::MaterializedView if is_keyword(sql, &tail, "TO") => {
                Some(views::read_after_to(sql, lexer, database, history)?)
            }
            ObjectKind::View if is_keyword(sql, &tail, "AS") => None,
            ObjectKind::Dictionary if has_source => None,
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
            create: true,
            guarded,
            sql,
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
            create: false,
            guarded: syntax.if_exists,
            sql,
        })
    }

    pub(super) fn matches_engine(&self, engine: &str) -> bool {
        if self.create {
            return self.kind.engine() == engine;
        }
        let kind = match engine {
            "View" => CatalogDropKind::PlainView,
            "MaterializedView" => CatalogDropKind::IncrementalMaterializedView,
            "Dictionary" => CatalogDropKind::Dictionary,
            _ => CatalogDropKind::LocalStorage,
        };
        let operation = if self.kind == ObjectKind::Dictionary {
            DropOperation::Dictionary
        } else {
            DropOperation::View
        };
        operation.accepts_catalog_kind(kind)
    }
}

impl ObjectChange {
    pub(super) fn storage(sql: &str, database: &str, history: &str) -> Option<Self> {
        use super::{
            history_definition::history_column_names,
            sql_name::{identifier, is_symbol},
            transport::local_engine,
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
                || [
                    "CLUSTER", "OUTFILE", "INFILE", "FUNCTION", "POPULATE", "REFRESH", "FORMAT",
                ]
                .iter()
                .any(|word| is_keyword(sql, &token, word))
            {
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
                engine = Some(local_engine(&sql[next.range])?);
            } else if is_keyword(sql, &token, "SETTINGS") {
                if depth != 0 || !engine?.ends_with("MergeTree") {
                    return None;
                }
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
                    if value.kind != TokenKind::Number || sql[value.range].parse::<u64>().is_err() {
                        return None;
                    }
                    let Some(separator) = lexer.next_token().ok()? else {
                        break;
                    };
                    if !is_symbol(sql, &separator, ",") {
                        return None;
                    }
                }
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
        let guard = if guarded { "IF NOT EXISTS " } else { "" };
        let sql = format!(
            "CREATE TABLE {guard}{}.{} {}",
            backquoted(database),
            backquoted(&object.name),
            &sql[opening.range.start..]
        );
        Some(Self {
            kind: ObjectKind::Table(engine.unwrap_or("MergeTree")),
            name: object.name.into_owned(),
            create: true,
            guarded,
            sql,
            destination: None,
        })
    }
}
