mod sources;

pub(super) use sources::{
    ReadSource, read_catalog_qualified_sources, read_catalog_sources, read_function_calls,
    read_qualified_sources, read_sources,
};

use std::fmt;
use std::{borrow::Cow, collections::HashSet};

use super::history_definition::LiveHistoryColumn;
use super::scanner::{ScanError, Scanner, Token, TokenKind};
use super::sql_name::{
    LocalTable, TableTargetError, identifier, is_keyword, is_symbol, read_catalog_table,
    read_local_table,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum InsertSource {
    Values,
    Select,
}

impl InsertSource {
    /// Literal `VALUES` rows cannot invoke anything, and the `VALUES` keyword would read
    /// as a call of the `values` table function. Every other statement is scanned whole.
    pub(super) fn invocable(self, sql: &str) -> &str {
        match self {
            Self::Values => "",
            Self::Select => sql,
        }
    }
}

#[derive(PartialEq, Eq)]
pub(super) struct InsertPrefix<'a> {
    pub(super) table: Cow<'a, str>,
    pub(super) data: InsertSource,
    columns: Option<Vec<Cow<'a, str>>>,
    data_offset: usize,
    sql: &'a str,
}

impl fmt::Debug for InsertPrefix<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InsertPrefix")
            .field("table", &self.table)
            .field("data", &self.data)
            .field("data_offset", &self.data_offset)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum InsertPrefixError {
    #[error(transparent)]
    Lexical(#[from] ScanError),
    #[error("invalid or unsupported INSERT prefix at byte {0}")]
    Unsupported(usize),
    #[error(transparent)]
    Target(#[from] TableTargetError),
    #[error("unbalanced delimiter in INSERT body at byte {0}")]
    UnbalancedDelimiter(usize),
    #[error("unexpected separator in INSERT body at byte {0}")]
    UnexpectedSeparator(usize),
    #[error("parameter placeholders are not allowed in INSERT bodies at byte {0}")]
    DynamicParameter(usize),
    #[error("inline INSERT input is not allowed at byte {0}")]
    InlineInput(usize),
    #[error("INSERT requires complete scalar literal VALUES rows at byte {0}")]
    NonLiteralValues(usize),
}

/// Check a local INSERT target and body boundaries without a catalog lookup.
pub(super) fn check_insert_boundaries<'a>(
    sql: &'a str,
    database: &str,
    history_table: &str,
) -> Result<InsertPrefix<'a>, InsertPrefixError> {
    let insert = check_insert_prefix(sql, database, history_table)?;
    insert.check_body_boundaries()?;
    Ok(insert)
}

/// Resolve the direct target and input introducer of a single `INSERT`.
/// Statement-body validation and catalog checks are required before execution.
fn check_insert_prefix<'a>(
    sql: &'a str,
    database: &str,
    history_table: &str,
) -> Result<InsertPrefix<'a>, InsertPrefixError> {
    let mut lexer = Scanner::new(sql);
    for keyword in ["INSERT", "INTO"] {
        let token = next(&mut lexer, sql.len())?;
        if !is_keyword(sql, &token, keyword) {
            return Err(InsertPrefixError::Unsupported(token.range.start));
        }
    }

    let mut target = next(&mut lexer, sql.len())?;
    if is_keyword(sql, &target, "TABLE") {
        target = next(&mut lexer, sql.len())?;
    }
    if is_keyword(sql, &target, "FUNCTION") {
        return Err(InsertPrefixError::Unsupported(target.range.start));
    }

    let LocalTable { name, tail } =
        read_local_table(sql, &mut lexer, target, database, history_table)?;
    let mut tail = tail.ok_or(InsertPrefixError::Unsupported(sql.len()))?;

    let mut column_names = None;
    if is_symbol(sql, &tail, "(") {
        let mut columns = lexer.clone();
        match consume_column_list(sql, &mut columns) {
            Ok(names) => {
                column_names = Some(names);
                lexer = columns;
                tail = next(&mut lexer, sql.len())?;
            }
            Err(InsertPrefixError::Unsupported(_)) => {}
            Err(error) => return Err(error),
        }
    }
    let data_offset = tail.range.start;
    let data = if is_keyword(sql, &tail, "VALUES") {
        let payload = next(&mut lexer, sql.len())?;
        if !is_symbol(sql, &payload, "(") {
            return Err(InsertPrefixError::Unsupported(payload.range.start));
        }
        InsertSource::Values
    } else {
        check_select_intro(sql, &mut lexer, tail)?;
        InsertSource::Select
    };

    Ok(InsertPrefix {
        table: name,
        data,
        columns: column_names,
        data_offset,
        sql,
    })
}

impl InsertPrefix<'_> {
    /// Check boundaries and inline input in the exact statement used to resolve this prefix.
    /// Clause, source, and catalog policy are still required.
    /// Use `map(...)` when a map literal starts with a bare word and a colon.
    fn check_body_boundaries(&self) -> Result<(), InsertPrefixError> {
        let mut lexer = Scanner::at_statement_body(self.sql, self.data_offset)
            .ok_or(InsertPrefixError::Unsupported(self.data_offset))?;
        let mut closers = Vec::new();
        let mut previous: Option<Token> = None;
        while let Some(token) = lexer.next_token()? {
            let offset = token.range.start;
            if token.kind == TokenKind::Separator {
                return Err(InsertPrefixError::UnexpectedSeparator(offset));
            }
            if token.kind == TokenKind::Symbol {
                match &self.sql[token.range.clone()] {
                    "(" => {
                        if let Some(name) = previous.as_ref().filter(|token| {
                            matches!(token.kind, TokenKind::Word | TokenKind::QuotedIdentifier)
                        }) && identifier(self.sql, name)?.eq_ignore_ascii_case("input")
                        {
                            return Err(InsertPrefixError::InlineInput(name.range.start));
                        }
                        closers.push((")", offset));
                    }
                    "[" => closers.push(("]", offset)),
                    "{" => {
                        if starts_parameter(self.sql, &lexer)? {
                            return Err(InsertPrefixError::DynamicParameter(offset));
                        }
                        closers.push(("}", offset));
                    }
                    closing @ (")" | "]" | "}")
                        if closers
                            .pop()
                            .is_none_or(|(expected, _)| closing != expected) =>
                    {
                        return Err(InsertPrefixError::UnbalancedDelimiter(offset));
                    }
                    _ => {}
                }
            }
            previous = Some(token);
        }
        if let Some((_, offset)) = closers.pop() {
            return Err(InsertPrefixError::UnbalancedDelimiter(offset));
        }
        Ok(())
    }
}

pub(super) struct LiteralInsert<'sql> {
    pub(super) table: Cow<'sql, str>,
    suffix: String,
    columns: Option<Vec<Cow<'sql, str>>>,
    rows: Vec<Vec<ScalarLiteral<'sql>>>,
}

impl LiteralInsert<'_> {
    pub(super) fn qualified_sql(&self, database: &str) -> String {
        use super::marker_catalog::backquoted;

        format!(
            "INSERT INTO {}.{} {}",
            backquoted(database),
            backquoted(&self.table),
            self.suffix,
        )
    }

    /// Verify the streaming parser receives only exact values for the native input column types.
    pub(super) fn validate_column_types(
        &self,
        columns: &[LiveHistoryColumn],
    ) -> Result<(), LiteralTypeError> {
        let types = columns
            .iter()
            .map(|column| (column.name(), column.type_name()))
            .collect::<Vec<_>>();
        self.validate_type_pairs(&types)
    }

    pub(super) fn validate_type_pairs(
        &self,
        columns: &[(&str, &str)],
    ) -> Result<(), LiteralTypeError> {
        let ordered = match &self.columns {
            None => columns.to_vec(),
            Some(names) => {
                let distinct: HashSet<&str> = names.iter().map(AsRef::as_ref).collect();
                if distinct.len() != names.len() {
                    return Err(LiteralTypeError::Columns);
                }
                names
                    .iter()
                    .map(|name| {
                        columns
                            .iter()
                            .copied()
                            .find(|(column, _)| *column == name.as_ref())
                            .ok_or(LiteralTypeError::Columns)
                    })
                    .collect::<Result<Vec<_>, _>>()?
            }
        };
        for (index, row) in self.rows.iter().enumerate() {
            if row.len() != ordered.len() {
                return Err(LiteralTypeError::Columns);
            }
            for (value, &(column, type_name)) in row.iter().zip(&ordered) {
                if !value.fits_type(type_name) {
                    return Err(LiteralTypeError::Value {
                        row: index + 1,
                        column: column.to_owned(),
                        type_name: type_name.to_owned(),
                    });
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum LiteralTypeError {
    #[error("ClickHouse literal VALUES must name distinct live columns and supply matching rows")]
    Columns,
    #[error(
        "ClickHouse literal VALUES row {row} cannot exactly encode column {column:?} of type {type_name}"
    )]
    Value {
        row: usize,
        column: String,
        type_name: String,
    },
}

enum ScalarLiteral<'sql> {
    Integer(&'sql str),
    String(&'sql str),
    Bool(bool),
    Null,
}

impl ScalarLiteral<'_> {
    fn as_sql(&self) -> &str {
        match self {
            Self::Integer(text) | Self::String(text) => text,
            Self::Bool(true) => "true",
            Self::Bool(false) => "false",
            Self::Null => "NULL",
        }
    }

    fn fits_type(&self, type_name: &str) -> bool {
        let nullable = type_name
            .strip_prefix("Nullable(")
            .and_then(|inner| inner.strip_suffix(')'));
        let base = nullable.unwrap_or(type_name);
        match (self, base) {
            (Self::Integer(text), "Int8") => text.parse::<i8>().is_ok(),
            (Self::Integer(text), "Int16") => text.parse::<i16>().is_ok(),
            (Self::Integer(text), "Int32") => text.parse::<i32>().is_ok(),
            (Self::Integer(text), "Int64") => text.parse::<i64>().is_ok(),
            (Self::Integer(text), "Int128") => text.parse::<i128>().is_ok(),
            (Self::Integer(text), "UInt8") => text.parse::<u8>().is_ok(),
            (Self::Integer(text), "UInt16") => text.parse::<u16>().is_ok(),
            (Self::Integer(text), "UInt32") => text.parse::<u32>().is_ok(),
            (Self::Integer(text), "UInt64") => text.parse::<u64>().is_ok(),
            (Self::Integer(text), "UInt128") => text.parse::<u128>().is_ok(),
            (Self::String(_), "String") | (Self::Bool(_), "Bool") => true,
            (
                Self::Null,
                "Int8" | "Int16" | "Int32" | "Int64" | "Int128" | "UInt8" | "UInt16" | "UInt32"
                | "UInt64" | "UInt128" | "Bool" | "String",
            ) => nullable.is_some(),
            _ => false,
        }
    }
}

impl<'sql> InsertPrefix<'sql> {
    /// Carry only a validated literal input suffix into the checked work request.
    pub(super) fn into_literal_values(self) -> Result<LiteralInsert<'sql>, InsertPrefixError> {
        let unsupported = InsertPrefixError::NonLiteralValues(self.data_offset);
        if self.data != InsertSource::Values {
            return Err(unsupported);
        }
        let mut scanner =
            Scanner::at_statement_body(self.sql, self.data_offset).ok_or(unsupported)?;
        let values = self.next_literal_token(&mut scanner)?;
        if !is_keyword(self.sql, &values, "VALUES") {
            return Err(InsertPrefixError::NonLiteralValues(values.range.start));
        }
        let mut arity = self.columns.as_ref().map(Vec::len);
        let mut suffix = String::new();
        if let Some(columns) = &self.columns {
            use super::marker_catalog::backquoted;

            let columns = columns
                .iter()
                .map(|column| backquoted(column))
                .collect::<Vec<_>>()
                .join(", ");
            suffix.push('(');
            suffix.push_str(&columns);
            suffix.push_str(") ");
        }
        suffix.push_str("VALUES");
        let mut rows = Vec::new();
        loop {
            let open = self.next_literal_token(&mut scanner)?;
            if !is_symbol(self.sql, &open, "(") {
                return Err(InsertPrefixError::NonLiteralValues(open.range.start));
            }
            suffix.push_str(" (");
            let mut row = Vec::new();
            loop {
                let value = self.next_literal_token(&mut scanner)?;
                let value = self.scalar_literal(&value, &mut scanner)?;
                suffix.push_str(value.as_sql());
                row.push(value);
                let separator = self.next_literal_token(&mut scanner)?;
                if is_symbol(self.sql, &separator, ")") {
                    if *arity.get_or_insert(row.len()) != row.len() {
                        return Err(InsertPrefixError::NonLiteralValues(separator.range.start));
                    }
                    suffix.push(')');
                    break;
                }
                if !is_symbol(self.sql, &separator, ",") {
                    return Err(InsertPrefixError::NonLiteralValues(separator.range.start));
                }
                suffix.push_str(", ");
            }
            rows.push(row);
            let Some(next) = scanner.next_token()? else {
                return Ok(LiteralInsert {
                    table: self.table,
                    suffix,
                    columns: self.columns,
                    rows,
                });
            };
            if !is_symbol(self.sql, &next, ",") {
                return Err(InsertPrefixError::NonLiteralValues(next.range.start));
            }
            suffix.push(',');
        }
    }

    fn next_literal_token(&self, scanner: &mut Scanner<'_>) -> Result<Token, InsertPrefixError> {
        scanner
            .next_token()?
            .ok_or(InsertPrefixError::NonLiteralValues(self.sql.len()))
    }

    fn scalar_literal(
        &self,
        value: &Token,
        scanner: &mut Scanner<'_>,
    ) -> Result<ScalarLiteral<'sql>, InsertPrefixError> {
        let text = &self.sql[value.range.clone()];
        if is_symbol(self.sql, value, "-") {
            let number = self.next_literal_token(scanner)?;
            if value.range.end == number.range.start
                && self.is_canonical_unsigned_integer(&number)
                && &self.sql[number.range.clone()] != "0"
            {
                return Ok(ScalarLiteral::Integer(
                    &self.sql[value.range.start..number.range.end],
                ));
            }
        } else if self.is_canonical_unsigned_integer(value) {
            return Ok(ScalarLiteral::Integer(text));
        } else if value.kind == TokenKind::StringLiteral && text.starts_with('\'') {
            return Ok(ScalarLiteral::String(text));
        } else if is_keyword(self.sql, value, "NULL") {
            return Ok(ScalarLiteral::Null);
        } else if is_keyword(self.sql, value, "true") {
            return Ok(ScalarLiteral::Bool(true));
        } else if is_keyword(self.sql, value, "false") {
            return Ok(ScalarLiteral::Bool(false));
        }
        Err(InsertPrefixError::NonLiteralValues(value.range.start))
    }

    fn is_canonical_unsigned_integer(&self, number: &Token) -> bool {
        number.kind == TokenKind::Number
            && match self.sql[number.range.clone()].as_bytes() {
                [b'0'] => true,
                [b'1'..=b'9', remainder @ ..] => remainder.iter().all(u8::is_ascii_digit),
                _ => false,
            }
    }
}

fn starts_parameter(sql: &str, lexer: &Scanner<'_>) -> Result<bool, ScanError> {
    let mut lookahead = lexer.clone();
    if !lookahead
        .next_token()?
        .is_some_and(|token| token.kind == TokenKind::Word)
    {
        return Ok(false);
    }
    Ok(lookahead
        .next_token()?
        .is_some_and(|token| is_symbol(sql, &token, ":")))
}

fn next(lexer: &mut Scanner<'_>, end: usize) -> Result<Token, InsertPrefixError> {
    lexer
        .next_token()?
        .ok_or(InsertPrefixError::Unsupported(end))
}

fn consume_column_list<'sql>(
    sql: &'sql str,
    lexer: &mut Scanner<'_>,
) -> Result<Vec<Cow<'sql, str>>, InsertPrefixError> {
    let mut columns = Vec::new();
    let mut column = next(lexer, sql.len())?;
    loop {
        columns.push(identifier(sql, &column).map_err(|error| match error {
            TableTargetError::Unsupported(offset) => InsertPrefixError::Unsupported(offset),
            other => other.into(),
        })?);
        let separator = next(lexer, sql.len())?;
        if is_symbol(sql, &separator, ")") {
            return Ok(columns);
        }
        if !is_symbol(sql, &separator, ",") {
            return Err(InsertPrefixError::Unsupported(separator.range.start));
        }
        column = next(lexer, sql.len())?;
        if is_symbol(sql, &column, ")") {
            return Ok(columns);
        }
    }
}

fn check_select_intro(
    sql: &str,
    lexer: &mut Scanner<'_>,
    mut token: Token,
) -> Result<(), InsertPrefixError> {
    while is_symbol(sql, &token, "(") {
        token = next(lexer, sql.len())?;
    }
    if !is_keyword(sql, &token, "SELECT") && !is_keyword(sql, &token, "WITH") {
        return Err(InsertPrefixError::Unsupported(token.range.start));
    }
    let payload = next(lexer, sql.len())?;
    if payload.kind == TokenKind::Separator || is_symbol(sql, &payload, ")") {
        return Err(InsertPrefixError::Unsupported(payload.range.start));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{InsertPrefixError, InsertSource, TableTargetError, check_insert_prefix};

    #[test]
    fn resolves_a_local_qualified_target_and_input_offset() {
        let sql = "INSERT /* note */ INTO TABLE \"events-db\" . `tick``stream` (n, \"format\") VALUES (1, 'x')";
        let value = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
        assert_eq!(value.table, "tick`stream");
        assert_eq!(value.data, InsertSource::Values);
        assert_eq!(value.data_offset, sql.find("VALUES").unwrap());

        let sql = "insert into ticks select n from source";
        let select = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
        assert_eq!(select.table, "ticks");
        assert_eq!(select.data, InsertSource::Select);
        assert_eq!(&sql[select.data_offset..], "select n from source");
    }

    #[test]
    fn recognizes_trailing_column_commas_and_select_variants() {
        for (sql, data) in [
            ("INSERT INTO ticks (SELECT,) SELECT 1", "SELECT 1"),
            ("INSERT INTO ticks (SELECT 1)", "(SELECT 1)"),
            ("INSERT INTO ticks ((SELECT 1))", "((SELECT 1))"),
            ("INSERT INTO ticks (n,) (SELECT 1)", "(SELECT 1)"),
            (
                "INSERT INTO ticks WITH 1 AS n SELECT n",
                "WITH 1 AS n SELECT n",
            ),
            (
                "INSERT INTO ticks (WITH 1 AS n SELECT n)",
                "(WITH 1 AS n SELECT n)",
            ),
        ] {
            let prefix = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
            assert_eq!(prefix.data, InsertSource::Select);
            assert_eq!(&sql[prefix.data_offset..], data);
        }

        let sql = "INSERT INTO ticks (n,) VALUES (1)";
        let prefix = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
        assert_eq!(prefix.data, InsertSource::Values);
        assert_eq!(&sql[prefix.data_offset..], "VALUES (1)");
    }

    #[test]
    fn refuses_reserved_targets_and_other_namespaces() {
        for name in [
            "__schemalane_lock",
            "`flyway_schema_history`",
            "\"events-db\".\"custom_history\"",
        ] {
            let sql = format!("INSERT INTO {name} VALUES (1)");
            let error = check_insert_prefix(&sql, "events-db", "custom_history").unwrap_err();
            assert!(matches!(
                error,
                InsertPrefixError::Target(TableTargetError::Reserved(_))
            ));
        }

        let sql = "INSERT INTO \"other-db\".`ticks` VALUES (1)";
        assert_eq!(
            check_insert_prefix(sql, "events-db", "custom_history"),
            Err(InsertPrefixError::Target(
                TableTargetError::OutsideDatabase(12)
            ))
        );
    }

    #[test]
    fn refuses_unsupported_targets_and_input_introducers() {
        for sql in [
            "INSERT INTO FUNCTION fixture(1) VALUES (1)",
            "INSERT INTO TABLE FUNCTION fixture(1) VALUES (1)",
            "INSERT INTO 'ticks' VALUES (1)",
            "INSERT INTO `tick\\s` VALUES (1)",
            "INSERT INTO ticks FORMAT JSONEachRow",
            "INSERT INTO ticks (n) FORMAT JSONEachRow",
            "INSERT INTO ticks SETTINGS max_threads = 2 VALUES (1)",
            "INSERT INTO ticks FROM INFILE 'events.json' FORMAT JSONEachRow",
            "INSERT INTO ticks VALUES",
            "INSERT INTO ticks VALUES 1",
            "INSERT INTO ticks SELECT",
            "INSERT INTO ticks (SELECT)",
            "INSERT INTO ticks (FORMAT JSONEachRow)",
            "INSERT INTO ticks (,) SELECT 1",
        ] {
            assert!(
                matches!(
                    check_insert_prefix(sql, "events-db", "custom_history"),
                    Err(InsertPrefixError::Unsupported(_)
                        | InsertPrefixError::Target(TableTargetError::Unsupported(_)))
                ),
                "unexpected result for {sql}"
            );
        }
    }

    #[test]
    fn refuses_inline_input_in_nested_selects_and_ctes() {
        for (sql, function) in [
            (
                "INSERT INTO ticks SELECT n FROM input('n UInt32') FORMAT CSV",
                "input",
            ),
            (
                "INSERT INTO ticks WITH src AS (SELECT n FROM `input` /* note */ ('n UInt32')) SELECT n FROM src FORMAT CSV",
                "`input`",
            ),
            (
                "INSERT INTO ticks ((SELECT n FROM “input” ('n UInt32'))) FORMAT CSV",
                "“input”",
            ),
        ] {
            let prefix = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
            assert_eq!(
                prefix.check_body_boundaries(),
                Err(InsertPrefixError::InlineInput(sql.find(function).unwrap()))
            );
        }
    }

    #[test]
    fn checks_statement_boundaries_without_inspecting_literal_contents() {
        let sql = "INSERT INTO ticks SELECT input, ['input(opaque;{body})'] FROM source";
        let prefix = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
        assert_eq!(prefix.check_body_boundaries(), Ok(()));
        assert!(!format!("{prefix:?}").contains("opaque"));

        for (sql, fragment, error) in [
            (
                "INSERT INTO ticks SELECT [n) FROM source",
                ")",
                InsertPrefixError::UnbalancedDelimiter as fn(usize) -> InsertPrefixError,
            ),
            (
                "INSERT INTO ticks SELECT [n FROM source",
                "[",
                InsertPrefixError::UnbalancedDelimiter,
            ),
            (
                "INSERT INTO ticks SELECT n FROM {source:Identifier}",
                "{",
                InsertPrefixError::DynamicParameter,
            ),
            (
                "INSERT INTO ticks SELECT n FROM source; SELECT 2",
                ";",
                InsertPrefixError::UnexpectedSeparator,
            ),
        ] {
            let prefix = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
            assert_eq!(
                prefix.check_body_boundaries(),
                Err(error(sql.find(fragment).unwrap()))
            );
        }
    }

    #[test]
    fn accepts_balanced_map_literals_and_still_refuses_nested_parameters() {
        let sql =
            "INSERT INTO ticks VALUES ({'key':1}), ({2:'two'}), ({}), ({'nested':{3:'value'}})";
        let prefix = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
        assert_eq!(prefix.check_body_boundaries(), Ok(()));

        for (sql, marker) in [
            ("INSERT INTO ticks SELECT {value:UInt64}", "{value"),
            (
                "INSERT INTO ticks VALUES ({'key': { /* typed */ value:UInt64}})",
                "{ /* typed",
            ),
        ] {
            let prefix = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
            assert_eq!(
                prefix.check_body_boundaries(),
                Err(InsertPrefixError::DynamicParameter(
                    sql.find(marker).unwrap()
                ))
            );
        }

        let sql = "INSERT INTO ticks VALUES ({'key':1])";
        let prefix = check_insert_prefix(sql, "events-db", "custom_history").unwrap();
        assert_eq!(
            prefix.check_body_boundaries(),
            Err(InsertPrefixError::UnbalancedDelimiter(
                sql.find(']').unwrap()
            ))
        );
    }
}

#[test]
fn scoped_values_compiler_accepts_only_scalar_literal_rows() {
    let sql = "INSERT INTO metrics (`value`, note) VALUES (-12, /* safe */ 'quoted; text'), (2, NULL), (0, NULL)";
    let insert = check_insert_prefix(sql, "events", "history")
        .unwrap()
        .into_literal_values()
        .unwrap();
    assert_eq!(
        insert.qualified_sql("events"),
        "INSERT INTO `events`.`metrics` (`value`, `note`) VALUES (-12, 'quoted; text'), (2, NULL), (0, NULL)"
    );
    for sql in [
        "INSERT INTO metrics VALUES (DEFAULT)",
        "INSERT INTO metrics VALUES (1 + 2)",
        "INSERT INTO metrics VALUES (0x10)",
        "INSERT INTO metrics VALUES (-0x10)",
        "INSERT INTO metrics VALUES (0b10)",
        "INSERT INTO metrics VALUES (10_000)",
        "INSERT INTO metrics VALUES (+10_000)",
        "INSERT INTO metrics VALUES (+2)",
        "INSERT INTO metrics VALUES (02)",
        "INSERT INTO metrics VALUES (-02)",
        "INSERT INTO metrics VALUES (-0)",
        "INSERT INTO metrics VALUES (1.2)",
        "INSERT INTO metrics VALUES (.2)",
        "INSERT INTO metrics VALUES (1e3)",
        "INSERT INTO metrics VALUES (1e+)",
        "INSERT INTO metrics VALUES (now())",
        "INSERT INTO metrics VALUES ([1])",
        "INSERT INTO metrics VALUES (1) SETTINGS async_insert = 1",
        "INSERT INTO metrics VALUES ()",
        "INSERT INTO metrics VALUES (1), (2, 3)",
        "INSERT INTO metrics SELECT 1",
    ] {
        let parsed = check_insert_prefix(sql, "events", "history").unwrap();
        assert!(matches!(
            parsed.into_literal_values(),
            Err(InsertPrefixError::NonLiteralValues(_)
                | InsertPrefixError::Lexical(ScanError::InvalidNumber(_)))
        ));
    }
}

#[test]
fn literal_values_are_checked_against_exact_native_column_types() {
    let types =
        |columns: &[(&str, &str)]| {
            let rows = columns.iter().map(|(name, type_name)| serde_json::json!({
            "name": name, "type": type_name, "default_type": "", "default_expression": "",
            "comment": "", "codec_expression": "", "ttl_expression": "",
        })).collect::<Vec<_>>();
            serde_json::from_value::<Vec<LiveHistoryColumn>>(serde_json::Value::Array(rows))
                .unwrap()
        };
    let check = |sql: &str, columns: &[(&str, &str)]| {
        check_insert_prefix(sql, "events", "history")
            .unwrap()
            .into_literal_values()
            .unwrap()
            .validate_column_types(&types(columns))
    };

    let uint8 = &[("value", "UInt8")];
    assert!(check("INSERT INTO metrics VALUES (0), (255)", uint8).is_ok());
    for sql in [
        "INSERT INTO metrics VALUES (256)",
        "INSERT INTO metrics VALUES (-1)",
        "INSERT INTO metrics VALUES (NULL)",
        "INSERT INTO metrics VALUES ('0')",
    ] {
        assert!(matches!(
            check(sql, uint8),
            Err(LiteralTypeError::Value { row: 1, .. })
        ));
    }
    assert!(
        check(
            "INSERT INTO metrics VALUES (-128), (127)",
            &[("value", "Int8")]
        )
        .is_ok()
    );
    assert!(
        check(
            "INSERT INTO metrics VALUES (NULL), (255)",
            &[("value", "Nullable(UInt8)")]
        )
        .is_ok()
    );
    let columns = &[("value", "UInt8"), ("note", "Nullable(String)")];
    assert!(
        check(
            "INSERT INTO metrics (note, value) VALUES ('literal', 255), (NULL, 0)",
            columns
        )
        .is_ok()
    );
    assert!(check("INSERT INTO metrics (value) VALUES (1)", columns).is_ok());
    assert!(matches!(
        check("INSERT INTO metrics (value, value) VALUES (1, 2)", columns),
        Err(LiteralTypeError::Columns)
    ));
    assert!(matches!(
        check(
            "INSERT INTO metrics (value, missing) VALUES (1, 2)",
            columns
        ),
        Err(LiteralTypeError::Columns)
    ));
}

impl InsertPrefix<'_> {
    pub(super) fn select_sql(&self, database: &str) -> Result<String, InsertPrefixError> {
        use super::marker_catalog::backquoted;
        let query = &self.sql[self.data_offset..];
        let mut lexer = Scanner::new(query);
        while let Some(token) = lexer.next_token()? {
            if sources::forbidden_clause(query, &token) {
                return Err(InsertPrefixError::Unsupported(
                    self.data_offset + token.range.start,
                ));
            }
        }
        let columns = self.columns.as_ref().map_or_else(String::new, |columns| {
            format!(
                " ({})",
                columns
                    .iter()
                    .map(|name| backquoted(name))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        });
        Ok(format!(
            "INSERT INTO {}.{}{columns} {query}",
            backquoted(database),
            backquoted(&self.table)
        ))
    }
}
