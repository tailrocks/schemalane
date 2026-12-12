use super::{
    drop_policy::{CatalogDropKind, DropOperation, DropSyntax},
    marker_catalog::backquoted,
    policy::StatementFamily,
    scanner::{Scanner, TokenKind},
    sql_name::{is_keyword, read_local_table},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ObjectKind {
    View,
    MaterializedView,
    Dictionary,
}

impl ObjectKind {
    pub(super) fn engine(self) -> &'static str {
        match self {
            Self::View => "View",
            Self::MaterializedView => "MaterializedView",
            Self::Dictionary => "Dictionary",
        }
    }

    pub(super) fn grant(self) -> &'static str {
        match self {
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

pub(super) fn read_view_destination(
    definition: &str,
    database: &str,
    history: &str,
) -> Option<String> {
    let mut lexer = Scanner::new(definition);
    let mut destination = None;
    let mut query = false;
    while let Some(token) = lexer.next_token().ok()? {
        if ["POPULATE", "REFRESH", "CLUSTER", "SETTINGS"]
            .iter()
            .any(|word| is_keyword(definition, &token, word))
        {
            return None;
        }
        if !query && is_keyword(definition, &token, "TO") {
            let target = lexer.next_token().ok()??;
            let local = read_local_table(definition, &mut lexer, target, database, history).ok()?;
            if destination.replace(local.name.into_owned()).is_some() {
                return None;
            }
            let tail = local.tail?;
            if is_keyword(definition, &tail, "AS") {
                query = true;
            } else if &definition[tail.range] != "(" {
                return None;
            }
        } else if is_keyword(definition, &token, "AS") {
            query = true;
        }
    }
    if !query {
        return None;
    }
    destination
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
        let object = read_local_table(sql, &mut lexer, target, database, history).ok()?;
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
                Some(read_view_destination(sql, database, history)?)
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

    pub(super) fn drop_object(syntax: DropSyntax<'_>, database: &str) -> Option<Self> {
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
