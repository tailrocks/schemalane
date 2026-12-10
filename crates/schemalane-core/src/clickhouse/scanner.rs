use std::ops::Range;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Statement {
    pub(super) ordinal: usize,
    pub(super) range: Range<usize>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub(super) enum ScanError {
    #[error("unclosed quoted token at byte {0}")]
    UnclosedQuote(usize),
    #[error("unclosed heredoc at byte {0}")]
    UnclosedHeredoc(usize),
    #[error("unclosed block comment at byte {0}")]
    UnclosedComment(usize),
    #[error("invalid hexadecimal or binary literal at byte {0}")]
    InvalidPrefixedLiteral(usize),
    #[error("invalid numeric token at byte {0}")]
    InvalidNumber(usize),
    #[error("client directive at byte {0}")]
    ClientDirective(usize),
    #[error("unexpected token at byte {0}")]
    UnexpectedToken(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TokenKind {
    Word,
    Number,
    QuotedIdentifier,
    StringLiteral,
    Symbol,
    Separator,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Token {
    pub(super) kind: TokenKind,
    pub(super) range: Range<usize>,
}

#[derive(Clone)]
pub(super) struct Scanner<'a> {
    source: &'a str,
    offset: usize,
    previous: PreviousToken,
}

#[derive(Clone, PartialEq, Eq)]
enum PreviousToken {
    Dot,
    Operand,
    Other,
}

impl<'a> Scanner<'a> {
    pub(super) fn new(source: &'a str) -> Self {
        Self {
            source,
            offset: 0,
            previous: PreviousToken::Other,
        }
    }

    pub(super) fn at_statement_body(source: &'a str, offset: usize) -> Option<Self> {
        source.is_char_boundary(offset).then_some(Self {
            offset,
            ..Self::new(source)
        })
    }

    pub(super) fn next_token(&mut self) -> Result<Option<Token>, ScanError> {
        while let Some(first) = self.source[self.offset..].chars().next() {
            let start = self.offset;
            let rest = &self.source[start..];
            let bytes = rest.as_bytes();
            if whitespace(first) {
                self.offset += first.len_utf8();
                continue;
            }
            if matches!(
                bytes,
                [b'-', b'-', ..] | [b'/', b'/', ..] | [b'#', b' ' | b'!', ..]
            ) {
                self.offset += rest.find('\n').unwrap_or(rest.len());
                continue;
            }
            if rest.starts_with("/*") {
                self.offset += block_comment_end(bytes).ok_or(ScanError::UnclosedComment(start))?;
                continue;
            }

            let (kind, len) = match first {
                ';' => (TokenKind::Separator, 1),
                '\\' => return Err(ScanError::ClientDirective(start)),
                '\'' | '"' | '`' => {
                    let kind = if first == '\'' {
                        TokenKind::StringLiteral
                    } else {
                        TokenKind::QuotedIdentifier
                    };
                    let end = quoted_end(rest, first).ok_or(ScanError::UnclosedQuote(start))?;
                    (kind, end)
                }
                '‘' | '“' => {
                    let (close, kind) = if first == '‘' {
                        ('’', TokenKind::StringLiteral)
                    } else {
                        ('”', TokenKind::QuotedIdentifier)
                    };
                    let body = &rest[first.len_utf8()..];
                    let end = body.find(close).ok_or(ScanError::UnclosedQuote(start))?;
                    (kind, first.len_utf8() + end + close.len_utf8())
                }
                'x' | 'X' | 'b' | 'B' if bytes.get(1) == Some(&b'\'') => {
                    let hex = first.eq_ignore_ascii_case(&'x');
                    let digits = prefix_len(&bytes[2..], |byte| {
                        if hex {
                            byte.is_ascii_hexdigit()
                        } else {
                            matches!(byte, b'0' | b'1')
                        }
                    });
                    if bytes.get(2 + digits) != Some(&b'\'') {
                        return Err(ScanError::InvalidPrefixedLiteral(start));
                    }
                    (TokenKind::StringLiteral, 3 + digits)
                }
                '$' => {
                    let tag_end = 1 + prefix_len(&bytes[1..], word_byte);
                    if bytes.get(tag_end) == Some(&b'$') {
                        // Require quoting for identifiers that look like an opening heredoc tag.
                        let (tag, body) = rest.split_at(tag_end + 1);
                        let end = body.find(tag).ok_or(ScanError::UnclosedHeredoc(start))?;
                        (TokenKind::StringLiteral, tag.len() + end + tag.len())
                    } else if tag_end > 1 {
                        (TokenKind::Word, bare_word_len(bytes))
                    } else {
                        (TokenKind::Symbol, 1)
                    }
                }
                '0'..='9' => number_token(bytes, self.previous == PreviousToken::Dot)
                    .ok_or(ScanError::InvalidNumber(start))?,
                '.' if self.previous != PreviousToken::Operand
                    && bytes.get(1).is_some_and(u8::is_ascii_digit) =>
                {
                    number_token(bytes, false).ok_or(ScanError::InvalidNumber(start))?
                }
                'a'..='z' | 'A'..='Z' | '_' => (TokenKind::Word, bare_word_len(bytes)),
                '(' | ')' | '[' | ']' | '{' | '}' | ',' | '.' | '+' | '-' | '−' | '*' | '/'
                | '%' | '=' | '~' | '<' | '>' | '?' | '^' | ':' | '|' | '@' => {
                    (TokenKind::Symbol, symbol_len(bytes, first))
                }
                '!' if matches!(bytes.get(1).copied(), Some(b'=' | b'~')) => {
                    (TokenKind::Symbol, symbol_len(bytes, first))
                }
                _ => return Err(ScanError::UnexpectedToken(start)),
            };
            self.previous = match (kind, first) {
                (TokenKind::Word | TokenKind::Number | TokenKind::QuotedIdentifier, _)
                | (_, ')' | ']') => PreviousToken::Operand,
                (_, '.') => PreviousToken::Dot,
                _ => PreviousToken::Other,
            };
            self.offset += len;
            return Ok(Some(Token {
                kind,
                range: start..self.offset,
            }));
        }
        Ok(None)
    }
}

fn symbol_len(bytes: &[u8], first: char) -> usize {
    match bytes {
        [b'!', b'~', b'*', ..] | [b'<', b'=', b'>', ..] => 3,
        [b'-', b'>', ..]
        | [b'=', b'=', ..]
        | [b'!', b'=' | b'~', ..]
        | [b'~', b'*', ..]
        | [b'<', b'=' | b'>', ..]
        | [b'>', b'=', ..]
        | [b':', b':', ..]
        | [b'|', b'|' | b'>', ..]
        | [b'@', b'@', ..] => 2,
        _ => first.len_utf8(),
    }
}

pub(super) fn split_statements(source: &str) -> Result<Vec<Statement>, ScanError> {
    let mut scanner = Scanner::new(source);
    let mut statements = Vec::new();
    let mut range: Option<Range<usize>> = None;
    while let Some(token) = scanner.next_token()? {
        if token.kind == TokenKind::Separator {
            if let Some(range) = range.take() {
                statements.push(Statement {
                    ordinal: statements.len() + 1,
                    range,
                });
            }
        } else if let Some(range) = &mut range {
            range.end = token.range.end;
        } else {
            if token.kind == TokenKind::Word
                && source[token.range.clone()].eq_ignore_ascii_case("delimiter")
            {
                return Err(ScanError::ClientDirective(token.range.start));
            }
            range = Some(token.range);
        }
    }
    if let Some(range) = range {
        statements.push(Statement {
            ordinal: statements.len() + 1,
            range,
        });
    }
    Ok(statements)
}

fn whitespace(character: char) -> bool {
    character.is_ascii_whitespace()
        || ('\u{2000}'..='\u{200d}').contains(&character)
        || matches!(
            character,
            '\x0b'
                | '\u{0085}'
                | '\u{00a0}'
                | '\u{180e}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{2060}'
                | '\u{3000}'
                | '\u{feff}'
        )
}

fn word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn prefix_len(bytes: &[u8], take: impl Fn(u8) -> bool) -> usize {
    bytes.iter().copied().take_while(|byte| take(*byte)).count()
}

fn bare_word_len(bytes: &[u8]) -> usize {
    prefix_len(bytes, |byte| word_byte(byte) || byte == b'$')
}

fn number_token(bytes: &[u8], after_dot: bool) -> Option<(TokenKind, usize)> {
    let leading_dot = bytes.first() == Some(&b'.');
    let (start, hex) = match bytes {
        [b'.', ..] => (1, false),
        [b'0', b'x' | b'X', first, ..] if !after_dot && first.is_ascii_hexdigit() => (2, true),
        [b'0', b'b' | b'B', b'0' | b'1', ..] if !after_dot => (2, false),
        _ => (0, false),
    };
    let mut len = start + digit_run(&bytes[start..], hex);
    let mut punctuated = false;
    if !after_dot {
        if !leading_dot && bytes.get(len) == Some(&b'.') {
            len += 1 + digit_run(&bytes[len + 1..], hex);
            punctuated = true;
        }
        let exponent = if hex { b'p' } else { b'e' };
        if let [marker, next, ..] = &bytes[len..]
            && marker.eq_ignore_ascii_case(&exponent)
        {
            len += 1;
            if matches!(*next, b'+' | b'-') && len + 1 < bytes.len() {
                len += 1;
                punctuated = true;
            }
            len += digit_run(&bytes[len..], false);
        }
    }
    // A digit-led bare word may contain letters and underscores, while a numeric token
    // containing a decimal point or exponent sign cannot be reclassified as an identifier.
    if !leading_dot {
        let suffix = prefix_len(&bytes[len..], word_byte);
        if suffix != 0 {
            return (!punctuated).then_some((TokenKind::Word, len + suffix));
        }
    }
    Some((TokenKind::Number, len))
}

fn digit_run(bytes: &[u8], hex: bool) -> usize {
    let is_digit = |byte: &u8| {
        if hex {
            byte.is_ascii_hexdigit()
        } else {
            byte.is_ascii_digit()
        }
    };
    bytes
        .iter()
        .enumerate()
        .take_while(|&(index, byte)| {
            is_digit(byte)
                || (*byte == b'_' && index != 0 && bytes.get(index + 1).is_some_and(is_digit))
        })
        .count()
}

fn quoted_end(source: &str, quote: char) -> Option<usize> {
    let mut chars = source.char_indices().peekable();
    chars.next();
    while let Some((index, character)) = chars.next() {
        if character == '\\' {
            chars.next()?;
        } else if character == quote && chars.next_if(|&(_, next)| next == quote).is_none() {
            return Some(index + quote.len_utf8());
        }
    }
    None
}

fn block_comment_end(bytes: &[u8]) -> Option<usize> {
    let mut depth = 1;
    let mut offset = 2;
    while offset < bytes.len() {
        match &bytes[offset..] {
            [b'/', b'*', ..] => {
                depth += 1;
                offset += 2;
            }
            [b'*', b'/', ..] => {
                depth -= 1;
                offset += 2;
                if depth == 0 {
                    return Some(offset);
                }
            }
            _ => offset += 1,
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_exact_statement_ranges_and_ignores_trivia() {
        let input = "\u{feff}/* λ; /* nested; */ */ ; -- newline only\r text;\nSELECT 'é;😃' /* trailing */; // empty;\n#! note;\n# comment;\n\x0bSELECT 2";
        let statements = split_statements(input).expect("valid script");
        let first = input.find("SELECT '").expect("first statement");
        let second = input.find("SELECT 2").expect("second statement");
        assert_eq!(
            statements,
            [
                Statement {
                    ordinal: 1,
                    range: first..first + "SELECT 'é;😃'".len()
                },
                Statement {
                    ordinal: 2,
                    range: second..input.len()
                },
            ]
        );
        assert!(
            split_statements("; // lone; \n /* second; */")
                .expect("trivia")
                .is_empty()
        );
    }

    #[test]
    fn respects_quote_boundaries_and_dollar_word_rules() {
        let input = concat!(
            r#"SELECT 'a\';b', 'c'';d', "a"";b", ‘x;y’, “t;u”, "#,
            "`a``;b`, `$tag$identifier`, ",
            r#"$$d;e$$, $1_tag$f;g$1_tag$, x'AA', b'010', bare$tag$, $name; SELECT 2"#,
        );
        let statements = split_statements(input).expect("valid script");
        assert_eq!(statements.len(), 2);
        assert_eq!(&input[statements[1].range.clone()], "SELECT 2");
    }

    #[test]
    fn refuses_the_full_script_when_a_later_token_is_incomplete() {
        for (tail, want) in [
            ("'", ScanError::UnclosedQuote(10)),
            ("“x; y", ScanError::UnclosedQuote(10)),
            ("'x\\", ScanError::UnclosedQuote(10)),
            ("/* /**/ x", ScanError::UnclosedComment(10)),
            ("$tag$x;", ScanError::UnclosedHeredoc(10)),
            ("x'zz'", ScanError::InvalidPrefixedLiteral(10)),
            ("\\G", ScanError::ClientDirective(10)),
            ("delimiter //", ScanError::ClientDirective(10)),
            ("#no_space", ScanError::UnexpectedToken(10)),
        ] {
            assert_eq!(split_statements(&format!("SELECT 1; {tail}")), Err(want));
        }
    }

    #[test]
    fn distinguishes_fractions_and_digit_led_identifiers() {
        let valid = "SELECT 1.25, 2e-3, 1_000.25e+2, 0x1.fp2, 0b101, 2nd_col, t.1.2, (.25e+1)";
        let mut scanner = Scanner::new(valid);
        let mut numbers = Vec::new();
        while let Some(token) = scanner.next_token().expect("valid token") {
            if token.kind == TokenKind::Number {
                numbers.push(&valid[token.range]);
            }
        }
        assert_eq!(
            numbers,
            [
                "1.25",
                "2e-3",
                "1_000.25e+2",
                "0x1.fp2",
                "0b101",
                "1",
                "2",
                ".25e+1"
            ]
        );
        for malformed in ["1.2oops", "1e+2oops", "0x1.fp+2oops"] {
            let prefix = "CREATE TABLE t (n UInt32) ENGINE = MergeTree ORDER BY n; SELECT ";
            let script = format!("{prefix}{malformed};");
            assert_eq!(
                split_statements(&script),
                Err(ScanError::InvalidNumber(prefix.len()))
            );
        }
    }

    #[test]
    fn preserves_clickhouse_operators_and_rejects_unknown_punctuation() {
        let valid = "SELECT 1 != 2, 'x' !~* 'y', 1 <=> 2, a::String, 'x' || 'y'; SELECT [1, 2]";
        assert_eq!(split_statements(valid).expect("valid operators").len(), 2);
        let mut scanner = Scanner::new(valid);
        let mut symbols = Vec::new();
        while let Some(token) = scanner.next_token().expect("valid token") {
            if token.kind == TokenKind::Symbol {
                symbols.push(&valid[token.range]);
            }
        }
        assert_eq!(
            symbols,
            [
                "!=", ",", "!~*", ",", "<=>", ",", "::", ",", "||", "[", ",", "]"
            ]
        );
        for invalid in ['!', '&'] {
            let input = format!("SELECT 1; SELECT {invalid};");
            assert_eq!(
                split_statements(&input),
                Err(ScanError::UnexpectedToken(17))
            );
        }
    }

    #[test]
    fn distinguishes_quoted_identifiers_from_strings_at_exact_source_ranges() {
        let input = concat!(
            "name `name;₿` \"name\" “name” ",
            "'name' ‘name’ $tag$name;$tag$ x'CA' b'01';"
        );
        let mut scanner = Scanner::new(input);
        let mut tokens = Vec::new();
        while let Some(token) = scanner.next_token().expect("valid token") {
            tokens.push((token.kind, &input[token.range]));
        }
        assert_eq!(
            tokens,
            [
                (TokenKind::Word, "name"),
                (TokenKind::QuotedIdentifier, "`name;₿`"),
                (TokenKind::QuotedIdentifier, "\"name\""),
                (TokenKind::QuotedIdentifier, "“name”"),
                (TokenKind::StringLiteral, "'name'"),
                (TokenKind::StringLiteral, "‘name’"),
                (TokenKind::StringLiteral, "$tag$name;$tag$"),
                (TokenKind::StringLiteral, "x'CA'"),
                (TokenKind::StringLiteral, "b'01'"),
                (TokenKind::Separator, ";"),
            ]
        );
    }

    #[test]
    fn exposes_the_same_nontrivia_tokens_to_preflight() {
        let input = "ALTER /* comment */ TABLE \"ON CLUSTER\" ADD COLUMN on$cluster String";
        let mut scanner = Scanner::new(input);
        let mut tokens = Vec::new();
        while let Some(token) = scanner.next_token().expect("valid token") {
            tokens.push((token.kind, &input[token.range]));
        }
        assert_eq!(
            tokens,
            [
                (TokenKind::Word, "ALTER"),
                (TokenKind::Word, "TABLE"),
                (TokenKind::QuotedIdentifier, "\"ON CLUSTER\""),
                (TokenKind::Word, "ADD"),
                (TokenKind::Word, "COLUMN"),
                (TokenKind::Word, "on$cluster"),
                (TokenKind::Word, "String"),
            ]
        );
    }
}
