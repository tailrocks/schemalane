use super::scanner::{ScanError, Scanner, Statement, TokenKind, split_statements};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StatementFamily {
    AlterTable,
    CreateDictionary,
    CreateMaterializedView,
    CreateTable,
    CreateView,
    DropDictionary,
    DropTable,
    DropView,
    ExchangeTables,
    Insert,
    RenameTable,
    TruncateTable,
}

const FAMILIES: &[(&[&str], StatementFamily)] = &[
    (&["ALTER", "TABLE"], StatementFamily::AlterTable),
    (&["CREATE", "DICTIONARY"], StatementFamily::CreateDictionary),
    (
        &["CREATE", "MATERIALIZED", "VIEW"],
        StatementFamily::CreateMaterializedView,
    ),
    (&["CREATE", "TABLE"], StatementFamily::CreateTable),
    (&["CREATE", "VIEW"], StatementFamily::CreateView),
    (&["DROP", "DICTIONARY"], StatementFamily::DropDictionary),
    (&["DROP", "TABLE"], StatementFamily::DropTable),
    (&["DROP", "VIEW"], StatementFamily::DropView),
    (&["EXCHANGE", "TABLES"], StatementFamily::ExchangeTables),
    (&["INSERT", "INTO"], StatementFamily::Insert),
    (&["RENAME", "TABLE"], StatementFamily::RenameTable),
    (&["TRUNCATE", "TABLE"], StatementFamily::TruncateTable),
];

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ClassifiedStatement {
    pub(super) statement: Statement,
    pub(super) family: StatementFamily,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub(super) enum FamilyError {
    #[error(transparent)]
    Lexical(#[from] ScanError),
    #[error("unsupported statement {ordinal} at byte {offset}")]
    Unsupported { ordinal: usize, offset: usize },
}

/// Classify each statement before target and clause validation.
pub(super) fn classify_families(source: &str) -> Result<Vec<ClassifiedStatement>, FamilyError> {
    split_statements(source)?
        .into_iter()
        .map(|statement| {
            let text = &source[statement.range.clone()];
            let family = classify_head(text).ok_or(FamilyError::Unsupported {
                ordinal: statement.ordinal,
                offset: statement.range.start,
            })?;
            Ok(ClassifiedStatement { statement, family })
        })
        .collect()
}

fn classify_head(source: &str) -> Option<StatementFamily> {
    let mut lexer = Scanner::new(source);
    let mut words = [None; 3];
    for word in &mut words {
        let Some(token) = lexer.next_token().ok()? else {
            break;
        };
        if token.kind != TokenKind::Word {
            break;
        }
        *word = Some(&source[token.range]);
    }

    FAMILIES.iter().find_map(|(prefix, family)| {
        let head = words.get(..prefix.len())?;
        prefix
            .iter()
            .zip(head)
            .all(|(keyword, word)| word.is_some_and(|word| word.eq_ignore_ascii_case(keyword)))
            .then_some(*family)
    })
}

#[cfg(test)]
mod tests {
    use super::{FamilyError, ScanError, StatementFamily, classify_families};

    #[test]
    fn classifies_closed_statement_families_without_changing_source_spans() {
        let sources = [
            (
                "Alter TABLE t ADD COLUMN n UInt32",
                StatementFamily::AlterTable,
            ),
            (
                "create DICTIONARY d (id UInt64, label String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't')) LAYOUT(HASHED()) LIFETIME(0)",
                StatementFamily::CreateDictionary,
            ),
            (
                "create /* argument */ materialized VIEW v TO t AS SELECT n FROM source",
                StatementFamily::CreateMaterializedView,
            ),
            (
                "create table `T` (n UInt32) ENGINE = Memory",
                StatementFamily::CreateTable,
            ),
            (
                "create view v AS SELECT n FROM t",
                StatementFamily::CreateView,
            ),
            ("drop dictionary d", StatementFamily::DropDictionary),
            ("drop table if exists t", StatementFamily::DropTable),
            ("drop view v", StatementFamily::DropView),
            ("exchange tables a and b", StatementFamily::ExchangeTables),
            ("insert into t values (1)", StatementFamily::Insert),
            ("rename table a to b", StatementFamily::RenameTable),
            ("truncate table t", StatementFamily::TruncateTable),
        ];
        let script = sources.map(|(source, _)| source).join(";\n\t");
        let classified = classify_families(&script).unwrap();
        assert_eq!(classified.len(), sources.len());
        for (index, (classified, (expected_source, expected_family))) in
            classified.iter().zip(sources).enumerate()
        {
            assert_eq!(classified.statement.ordinal, index + 1);
            assert_eq!(classified.family, expected_family);
            assert_eq!(&script[classified.statement.range.clone()], expected_source);
        }
    }

    #[test]
    fn refuses_unsupported_or_quoted_introducers_in_the_whole_file() {
        let prefix = "create table `λ`; \n/* middle */ ";
        for statement in [
            "select 1",
            "create database outside",
            "cReAtE OR REPLACE VIEW v AS SELECT 1",
            "\"ALTER\" TABLE t ADD COLUMN x UInt32",
            "DROP `TABLE` t",
            "CREATE 'MATERIALIZED' VIEW v",
            "CREATE MATERIALIZED \"VIEW\" v",
            "CREATE MATERIALIZED TABLE t",
            "DROP DATABASE outside",
            "INSERT t VALUES (1)",
            "EXCHANGE TABLE a AND b",
            "UPDATE t SET n = 1",
            "DELETE FROM t",
            "SET profile = 'other'",
        ] {
            let script = format!("{prefix}{statement}");
            assert_eq!(
                classify_families(&script),
                Err(FamilyError::Unsupported {
                    ordinal: 2,
                    offset: prefix.len(),
                })
            );
        }
    }

    #[test]
    fn refuses_a_lexical_error_after_a_known_family() {
        let prefix = "CREATE TABLE t; INSERT INTO t VALUES (";
        let script = format!("{prefix}'unterminated");
        assert_eq!(
            classify_families(&script),
            Err(FamilyError::Lexical(ScanError::UnclosedQuote(prefix.len())))
        );
        assert_eq!(
            classify_families(";; /* no statements */").unwrap(),
            [] as [super::ClassifiedStatement; 0]
        );
    }
}
