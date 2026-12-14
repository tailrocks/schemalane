use super::{Scanner, TokenKind, is_keyword, read_create_header, read_local_table};
use crate::clickhouse::{
    bootstrap::ProtocolUuid, insert_policy::read_sources, sql_name::is_symbol,
};

pub(in crate::clickhouse) fn read_view_destination(
    sql: &str,
    database: &str,
    history: &str,
) -> Option<String> {
    let mut lexer = Scanner::new(sql);
    let (view, _) = read_create_header(
        sql,
        &mut lexer,
        "CREATE MATERIALIZED VIEW",
        database,
        history,
    )?;
    let mut tail = view.tail?;
    if is_keyword(sql, &tail, "UUID") {
        let uuid = lexer.next_token().ok()??;
        if uuid.kind != TokenKind::StringLiteral {
            return None;
        }
        ProtocolUuid::parse(sql[uuid.range].strip_prefix('\'')?.strip_suffix('\'')?).ok()?;
        tail = lexer.next_token().ok()??;
    }
    if !is_keyword(sql, &tail, "TO") {
        return None;
    }
    read_after_to(sql, lexer, database, history)
}

pub(super) fn read_after_to(
    sql: &str,
    mut lexer: Scanner<'_>,
    database: &str,
    history: &str,
) -> Option<String> {
    let target = lexer.next_token().ok()??;
    let local = read_local_table(sql, &mut lexer, target, database, history).ok()?;
    let tail = local.tail?;
    let mut query = is_keyword(sql, &tail, "AS");
    if !query && !is_symbol(sql, &tail, "(") {
        return None;
    }
    while let Some(token) = lexer.next_token().ok()? {
        if ["POPULATE", "REFRESH", "ENGINE"]
            .iter()
            .any(|word| is_keyword(sql, &token, word))
        {
            return None;
        }
        if !query && is_keyword(sql, &token, "TO") {
            return None;
        }
        query |= is_keyword(sql, &token, "AS");
    }
    if !query {
        return None;
    }
    read_sources(sql, database, history)?;
    Some(local.name.into_owned())
}
