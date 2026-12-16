use std::{borrow::Cow, collections::HashSet};

use super::{
    history_definition::{LiveHistoryColumn, history_column_names},
    literal_insert_layout::PlainStorageOrder,
    marker_catalog::backquoted,
    scanner::{ScanError, Scanner, Token, TokenKind},
    sql_name::{LocalTable, TableTargetError, identifier, is_keyword, is_symbol, read_local_table},
};

pub(super) struct PlainCreate<'sql> {
    pub(super) table: Cow<'sql, str>,
    pub(super) if_not_exists: bool,
    columns: Vec<CreateColumn<'sql>>,
    order: Option<String>,
}

struct CreateColumn<'sql> {
    name: Cow<'sql, str>,
    type_name: String,
}

impl PlainCreate<'_> {
    pub(super) fn qualified_sql(&self, database: &str) -> String {
        let columns = self
            .columns
            .iter()
            .map(|column| format!("{} {}", backquoted(&column.name), column.type_name))
            .collect::<Vec<_>>()
            .join(", ");
        let order = self
            .order
            .as_deref()
            .map_or_else(|| "tuple()".into(), backquoted);
        let guard = if self.if_not_exists {
            "IF NOT EXISTS "
        } else {
            ""
        };
        format!(
            "CREATE TABLE {guard}{}.{} ({columns}) ENGINE = MergeTree ORDER BY {order}",
            backquoted(database),
            backquoted(&self.table),
        )
    }

    pub(super) fn column_types(&self) -> Vec<(&str, &str)> {
        self.columns
            .iter()
            .map(|column| (column.name.as_ref(), column.type_name.as_str()))
            .collect()
    }

    pub(super) fn live_columns(&self) -> Vec<LiveHistoryColumn> {
        self.columns
            .iter()
            .map(|column| LiveHistoryColumn::new(column.name.to_string(), column.type_name.clone()))
            .collect()
    }

    pub(super) fn storage_order(&self) -> PlainStorageOrder {
        self.order
            .as_ref()
            .map_or(PlainStorageOrder::Empty, |column| {
                PlainStorageOrder::Column(column.clone())
            })
    }

    pub(super) fn confirms_layout(
        &self,
        observed: &[LiveHistoryColumn],
        order: &PlainStorageOrder,
    ) -> bool {
        (matches!((&self.order, order), (None, PlainStorageOrder::Empty))
            || matches!((&self.order, order), (Some(expected), PlainStorageOrder::Column(actual)) if expected == actual))
            && self.columns.len() == observed.len()
            && self.columns.iter().zip(observed).all(|(expected, found)| {
                expected.name == found.name() && expected.type_name == found.type_name()
            })
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum CreateError {
    #[error(transparent)]
    Lexical(#[from] ScanError),
    #[error(transparent)]
    Target(#[from] TableTargetError),
    #[error("unsupported plain CREATE TABLE clause at byte {0}")]
    Unsupported(usize),
    #[error("CREATE TABLE uses duplicate local column names at byte {0}")]
    DuplicateColumn(usize),
    #[error("CREATE TABLE would create a reserved history-shaped layout")]
    HistoryLayout,
}

pub(super) fn check_plain_create<'sql>(
    sql: &'sql str,
    database: &str,
    history: &str,
) -> Result<PlainCreate<'sql>, CreateError> {
    let mut lexer = Scanner::new(sql);
    for keyword in ["CREATE", "TABLE"] {
        require_keyword(sql, &mut lexer, keyword)?;
    }
    let mut target = next(&mut lexer, sql.len())?;
    let if_not_exists = is_keyword(sql, &target, "IF");
    if if_not_exists {
        require_keyword(sql, &mut lexer, "NOT")?;
        require_keyword(sql, &mut lexer, "EXISTS")?;
        target = next(&mut lexer, sql.len())?;
    }
    let LocalTable { name: table, tail } =
        read_local_table(sql, &mut lexer, target, database, history)?;
    let opening = tail.ok_or(CreateError::Unsupported(sql.len()))?;
    if !is_symbol(sql, &opening, "(") {
        return Err(CreateError::Unsupported(opening.range.start));
    }
    let mut names = HashSet::new();
    let mut columns = Vec::new();
    loop {
        let token = next(&mut lexer, sql.len())?;
        let name = identifier(sql, &token)?;
        if !names.insert(name.clone()) {
            return Err(CreateError::DuplicateColumn(token.range.start));
        }
        let type_name = read_column_type(sql, &mut lexer)?;
        columns.push(CreateColumn { name, type_name });
        let separator = next(&mut lexer, sql.len())?;
        if is_symbol(sql, &separator, ")") {
            break;
        }
        if !is_symbol(sql, &separator, ",") {
            return Err(CreateError::Unsupported(separator.range.start));
        }
    }
    if history_column_names()
        .iter()
        .all(|name| names.contains(*name))
    {
        return Err(CreateError::HistoryLayout);
    }
    require_keyword(sql, &mut lexer, "ENGINE")?;
    require_symbol(sql, &mut lexer, "=")?;
    require_keyword(sql, &mut lexer, "MergeTree")?;
    let order_word = next(&mut lexer, sql.len())?;
    if is_symbol(sql, &order_word, "(") {
        require_symbol(sql, &mut lexer, ")")?;
        require_keyword(sql, &mut lexer, "ORDER")?;
    } else if !is_keyword(sql, &order_word, "ORDER") {
        return Err(CreateError::Unsupported(order_word.range.start));
    }
    require_keyword(sql, &mut lexer, "BY")?;
    let key = next(&mut lexer, sql.len())?;
    let tail = lexer.next_token()?;
    let order = if is_keyword(sql, &key, "tuple")
        && tail
            .as_ref()
            .is_some_and(|token| is_symbol(sql, token, "("))
    {
        require_symbol(sql, &mut lexer, ")")?;
        reject_tail(&mut lexer)?;
        None
    } else {
        let name = identifier(sql, &key)?;
        if let Some(extra) = tail {
            return Err(CreateError::Unsupported(extra.range.start));
        }
        if !columns
            .iter()
            .any(|col| col.name == name && !col.type_name.starts_with("Nullable("))
        {
            return Err(CreateError::Unsupported(key.range.start));
        }
        Some(name.into_owned())
    };
    Ok(PlainCreate {
        table,
        if_not_exists,
        columns,
        order,
    })
}

pub(super) fn read_column_type(sql: &str, lexer: &mut Scanner<'_>) -> Result<String, CreateError> {
    let token = next(lexer, sql.len())?;
    let nullable = is_keyword(sql, &token, "Nullable");
    let base = if nullable {
        require_symbol(sql, lexer, "(")?;
        next(lexer, sql.len())?
    } else {
        token
    };
    let type_name = &sql[base.range.clone()];
    if base.kind != TokenKind::Word
        || !matches!(
            type_name,
            "Int8"
                | "Int16"
                | "Int32"
                | "Int64"
                | "Int128"
                | "UInt8"
                | "UInt16"
                | "UInt32"
                | "UInt64"
                | "UInt128"
                | "UInt256"
                | "Int256"
                | "Float32"
                | "Float64"
                | "UUID"
                | "Date"
                | "Date32"
                | "DateTime"
                | "IPv4"
                | "IPv6"
                | "String"
                | "Bool"
        )
    {
        return Err(CreateError::Unsupported(base.range.start));
    }
    if nullable {
        require_symbol(sql, lexer, ")")?;
        Ok(format!("Nullable({type_name})"))
    } else {
        Ok(type_name.to_owned())
    }
}

fn next(lexer: &mut Scanner<'_>, end: usize) -> Result<Token, CreateError> {
    lexer.next_token()?.ok_or(CreateError::Unsupported(end))
}

fn require_keyword(sql: &str, lexer: &mut Scanner<'_>, keyword: &str) -> Result<(), CreateError> {
    let token = next(lexer, sql.len())?;
    if is_keyword(sql, &token, keyword) {
        Ok(())
    } else {
        Err(CreateError::Unsupported(token.range.start))
    }
}

fn require_symbol(sql: &str, lexer: &mut Scanner<'_>, symbol: &str) -> Result<(), CreateError> {
    let token = next(lexer, sql.len())?;
    if is_symbol(sql, &token, symbol) {
        Ok(())
    } else {
        Err(CreateError::Unsupported(token.range.start))
    }
}

fn reject_tail(lexer: &mut Scanner<'_>) -> Result<(), CreateError> {
    if let Some(extra) = lexer.next_token()? {
        return Err(CreateError::Unsupported(extra.range.start));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{CreateError, check_plain_create};

    #[test]
    fn plain_create_is_closed_around_a_local_table_and_scalar_columns() {
        let create = check_plain_create(
            "CREATE TABLE `events`.`sample` (reading UInt8, note Nullable(String)) ENGINE = MergeTree() ORDER BY reading",
            "events",
            "history",
        ).unwrap();
        assert_eq!(
            create.qualified_sql("events"),
            "CREATE TABLE `events`.`sample` (`reading` UInt8, `note` Nullable(String)) ENGINE = MergeTree ORDER BY `reading`"
        );
        assert!(
            check_plain_create(
                "CREATE TABLE sample (reading UInt8) ENGINE = MergeTree ORDER BY tuple()",
                "events",
                "history",
            )
            .is_ok()
        );
        let guarded = check_plain_create(
            "CREATE TABLE IF NOT EXISTS sample (reading UInt8) ENGINE = MergeTree ORDER BY reading",
            "events",
            "history",
        )
        .unwrap();
        assert!(guarded.if_not_exists);
        assert_eq!(
            guarded.qualified_sql("events"),
            "CREATE TABLE IF NOT EXISTS `events`.`sample` (`reading` UInt8) ENGINE = MergeTree ORDER BY `reading`"
        );
        for sql in [
            "CREATE TABLE IF EXISTS sample (reading UInt8) ENGINE = MergeTree ORDER BY reading",
            "CREATE TABLE other.sample (reading UInt8) ENGINE = MergeTree ORDER BY reading",
            "CREATE TABLE history (reading UInt8) ENGINE = MergeTree ORDER BY reading",
            "CREATE TABLE sample AS other.source",
            "CREATE TABLE sample (reading UInt8) ENGINE = MergeTree ORDER BY reading AS SELECT 1",
            "CREATE TABLE sample (reading UInt8) ENGINE = MergeTree ORDER BY abs(reading)",
            "CREATE TABLE sample (reading Nullable(UInt8)) ENGINE = MergeTree ORDER BY reading",
            "CREATE TABLE sample (reading UInt8) ENGINE = MergeTree ORDER BY reading SETTINGS index_granularity = 8192",
            "CREATE TABLE sample (reading UInt8 DEFAULT 1) ENGINE = MergeTree ORDER BY reading",
            "CREATE TABLE sample (reading UInt8) ENGINE = ReplicatedMergeTree ORDER BY reading",
        ] {
            assert!(
                check_plain_create(sql, "events", "history").is_err(),
                "{sql}"
            );
        }
        assert!(matches!(
            check_plain_create(
                "CREATE TABLE sample (reading UInt8, reading UInt8) ENGINE = MergeTree ORDER BY reading",
                "events",
                "history",
            ),
            Err(CreateError::DuplicateColumn(_)),
        ));
    }
}
