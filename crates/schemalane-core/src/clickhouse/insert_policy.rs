use std::borrow::Cow;
use std::fmt;

use super::scanner::{ScanError, Scanner, Token, TokenKind};
use super::sql_name::{
    LocalTable, TableTargetError, identifier, is_keyword, is_symbol, read_local_table,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum InsertSource {
    Values,
    Select,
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

/// Resolve the direct target and input introducer of a single `INSERT`.
/// Statement-body validation and catalog checks are required before execution.
pub(super) fn check_insert_prefix<'a>(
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
    pub(super) fn check_body_boundaries(&self) -> Result<(), InsertPrefixError> {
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
        loop {
            let open = self.next_literal_token(&mut scanner)?;
            if !is_symbol(self.sql, &open, "(") {
                return Err(InsertPrefixError::NonLiteralValues(open.range.start));
            }
            suffix.push_str(" (");
            let mut columns_in_row = 0;
            loop {
                let value = self.next_literal_token(&mut scanner)?;
                suffix.push_str(self.scalar_literal(&value, &mut scanner)?);
                columns_in_row += 1;
                let separator = self.next_literal_token(&mut scanner)?;
                if is_symbol(self.sql, &separator, ")") {
                    if *arity.get_or_insert(columns_in_row) != columns_in_row {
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
            let Some(next) = scanner.next_token()? else {
                return Ok(LiteralInsert {
                    table: self.table,
                    suffix,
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
    ) -> Result<&str, InsertPrefixError> {
        if is_symbol(self.sql, value, "-") {
            let number = self.next_literal_token(scanner)?;
            if value.range.end == number.range.start
                && self.is_canonical_unsigned_integer(&number)
                && &self.sql[number.range.clone()] != "0"
            {
                return Ok(&self.sql[value.range.start..number.range.end]);
            }
        } else if self.is_canonical_unsigned_integer(value)
            || (value.kind == TokenKind::StringLiteral
                && self.sql[value.range.clone()].starts_with('\''))
            || ["NULL", "true", "false"]
                .iter()
                .any(|word| is_keyword(self.sql, value, word))
        {
            return Ok(&self.sql[value.range.clone()]);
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
