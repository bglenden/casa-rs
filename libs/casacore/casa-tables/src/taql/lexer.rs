// SPDX-License-Identifier: LGPL-3.0-or-later
//! Peekable wrapper around the logos-generated lexer.
//!
//! [`Lexer`] adds single-token lookahead, span tracking, and
//! source-position computation (line/column) for error messages.

use logos::Logos;
use std::ops::Range;

use super::error::{SourcePos, TaqlError};
use super::token::Token;

/// A peekable wrapper around the logos-generated lexer.
///
/// Provides `peek()`, `next_token()`, `expect()`, `eat_if()` and
/// position tracking for parser error messages.
pub struct Lexer<'src> {
    inner: logos::Lexer<'src, Token>,
    peeked: Option<Option<(Token, Range<usize>)>>,
    source: &'src str,
    invalid: Option<(SourcePos, String)>,
}

impl<'src> Lexer<'src> {
    /// Creates a new lexer over the given TaQL source string.
    pub fn new(source: &'src str) -> Self {
        Self {
            inner: Token::lexer(source),
            peeked: None,
            invalid: None,
            source,
        }
    }

    /// Peeks at the next token without consuming it.
    ///
    /// Returns `None` at end-of-input or on a lex error.
    pub fn peek(&mut self) -> Option<&Token> {
        if self.peeked.is_none() {
            self.peeked = Some(self.advance());
        }
        self.peeked.as_ref().unwrap().as_ref().map(|(t, _)| t)
    }

    /// Peeks at a copy of the next token and its byte span without consuming it.
    pub fn peek_with_span(&mut self) -> Option<(Token, Range<usize>)> {
        if self.peeked.is_none() {
            self.peeked = Some(self.advance());
        }
        self.peeked.as_ref().unwrap().clone()
    }

    /// Consumes and returns the next token and its span.
    pub fn next_token(&mut self) -> Option<(Token, Range<usize>)> {
        if let Some(peeked) = self.peeked.take() {
            peeked
        } else {
            self.advance()
        }
    }

    /// Returns the slice of source text for the given span.
    pub fn slice(&self, span: &Range<usize>) -> &'src str {
        &self.source[span.clone()]
    }

    /// Consumes the next token if it matches `expected`, returning its span.
    pub fn eat_if(&mut self, expected: &Token) -> Option<Range<usize>> {
        if self.peek() == Some(expected) {
            self.next_token().map(|(_, s)| s)
        } else {
            None
        }
    }

    /// Consumes the next token, requiring it to match `expected`.
    pub fn expect(&mut self, expected: &Token) -> Result<Range<usize>, TaqlError> {
        match self.next_token() {
            Some((ref tok, span)) if tok == expected => Ok(span),
            Some((tok, span)) => Err(TaqlError::parse(
                self.position(span.start),
                format!("expected {expected}, found {tok}"),
            )),
            None => Err(self.unexpected_end(format!("expected {expected}"))),
        }
    }

    /// Returns true if the lexer has been exhausted (or halted on a lex error).
    pub fn is_eof(&mut self) -> bool {
        self.peek().is_none()
    }

    /// Takes a recorded lexical error, if the lexer encountered an invalid token.
    pub(super) fn take_lex_error(&mut self) -> Option<TaqlError> {
        self.invalid
            .take()
            .map(|(pos, message)| TaqlError::LexError { pos, message })
    }

    /// Returns the pending lexical error if one occurred, or an unexpected-end error.
    pub(super) fn unexpected_end(&mut self, message: impl Into<String>) -> TaqlError {
        self.take_lex_error()
            .unwrap_or_else(|| TaqlError::unexpected_end(message))
    }

    /// Scans a context-sensitive TaQL regex literal (`p/pattern/flags` or `m/pattern/flags`)
    /// immediately after a regex-match operator (`=~`, `!~`, or infix `~`).
    ///
    /// Supports `\/` to escape a literal slash inside the pattern. Returns `Ok(None)` when the
    /// next non-whitespace token does not begin with `p/` or `m/`.
    pub(super) fn scan_regex_literal(&mut self) -> Result<Option<(String, String)>, TaqlError> {
        if self.invalid.is_some() || self.peeked.is_some() {
            return Ok(None);
        }
        let rem = self.inner.remainder();
        let bytes = rem.as_bytes();
        let mut i = 0;
        loop {
            while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\r' | b'\n' | b'\x0c') {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'#' {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            } else {
                break;
            }
        }
        if i + 2 > bytes.len() || !matches!(bytes[i], b'p' | b'm') || bytes[i + 1] != b'/' {
            return Ok(None);
        }
        let base_offset = self.source.len() - rem.len();
        let start_offset = base_offset + i;
        let mut j = i + 2;
        let mut pattern = String::new();
        let mut closed = false;
        while j < bytes.len() {
            if bytes[j] == b'\\' && j + 1 < bytes.len() {
                if bytes[j + 1] == b'/' {
                    pattern.push('/');
                    j += 2;
                } else {
                    let next = rem[j + 1..].chars().next().unwrap();
                    pattern.push('\\');
                    pattern.push(next);
                    j += 1 + next.len_utf8();
                }
            } else if bytes[j] == b'/' {
                j += 1;
                closed = true;
                break;
            } else {
                let ch = rem[j..].chars().next().unwrap();
                pattern.push(ch);
                j += ch.len_utf8();
            }
        }
        if !closed {
            let pos = self.position(start_offset);
            let message = "unterminated regex literal".to_string();
            self.invalid = Some((pos, message.clone()));
            return Err(TaqlError::LexError { pos, message });
        }
        let flags_start = j;
        while j < bytes.len() && matches!(bytes[j], b'i' | b'g') {
            j += 1;
        }
        let flags = rem[flags_start..j].to_string();
        self.inner.bump(j);
        Ok(Some((pattern, flags)))
    }

    /// Computes (1-based) line and column for a byte offset.
    pub fn position(&self, offset: usize) -> SourcePos {
        let mut clamped = offset.min(self.source.len());
        while clamped > 0 && !self.source.is_char_boundary(clamped) {
            clamped -= 1;
        }
        let prefix = &self.source[..clamped];
        let line = prefix.matches('\n').count() + 1;
        let col = prefix.rfind('\n').map_or(clamped, |nl| clamped - nl - 1) + 1;
        SourcePos { line, col }
    }

    /// Advances the inner logos lexer by one token.
    fn advance(&mut self) -> Option<(Token, Range<usize>)> {
        if self.invalid.is_some() {
            return None;
        }
        let result = self.inner.next()?;
        let span = self.inner.span();
        match result {
            Ok(token) => Some((token, span)),
            Err(()) => {
                let pos = self.position(span.start);
                let snippet = self.source.get(span.start..).unwrap_or("");
                let message = if snippet.starts_with('\'') || snippet.starts_with('"') {
                    "unterminated string literal".to_string()
                } else {
                    match snippet.chars().next() {
                        Some(ch) => format!("unexpected character '{ch}'"),
                        None => "invalid token".to_string(),
                    }
                };
                self.invalid = Some((pos, message));
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_token_latches_first_error_and_reports_lex_error() {
        let mut lex = Lexer::new("SELECT @ foo $");
        assert_eq!(lex.next_token().map(|(t, _)| t), Some(Token::Select));
        assert_eq!(lex.peek(), None);
        assert_eq!(lex.next_token(), None);
        // Subsequent reads stay latched at None and do not skip past '@' to 'foo' or '$'.
        assert_eq!(lex.next_token(), None);
        let err = lex.take_lex_error().expect("expected latched lex error");
        match err {
            TaqlError::LexError { pos, message } => {
                assert_eq!(pos, SourcePos { line: 1, col: 8 });
                assert!(message.contains('@'), "unexpected message: {message}");
            }
            other => panic!("expected LexError, got {other:?}"),
        }
    }

    #[test]
    fn unterminated_string_reports_lex_error_in_expect() {
        let mut lex = Lexer::new("'unterminated");
        let err = lex.expect(&Token::StringLiteral).unwrap_err();
        match err {
            TaqlError::LexError { pos, message } => {
                assert_eq!(pos, SourcePos { line: 1, col: 1 });
                assert!(message.contains("unterminated string"));
            }
            other => panic!("expected LexError, got {other:?}"),
        }
    }

    #[test]
    fn position_clamps_oob_and_mid_utf8_boundaries() {
        // 'α' is 2 bytes (indices 0..2), '\n' is index 2, 'β' is 2 bytes (indices 3..5).
        let lex = Lexer::new("α\nβ");
        // Mid-character byte offset 1 clamps back to boundary 0 -> line 1, col 1.
        assert_eq!(lex.position(1), SourcePos { line: 1, col: 1 });
        // Mid-character byte offset 4 clamps back to boundary 3 -> line 2, col 1.
        assert_eq!(lex.position(4), SourcePos { line: 2, col: 1 });
        // Out-of-bounds offset clamps consistently for both line and col.
        assert_eq!(lex.position(999), SourcePos { line: 2, col: 3 });
    }

    #[test]
    fn scan_regex_literal_handles_escapes_utf8_and_unterminated() {
        let mut lex = Lexer::new("=~ m/a\\/b\\\\/ig");
        assert_eq!(lex.next_token().map(|(t, _)| t), Some(Token::EqTilde));
        let (pattern, flags) = lex.scan_regex_literal().unwrap().unwrap();
        assert_eq!(pattern, "a/b\\\\");
        assert_eq!(flags, "ig");
        assert!(lex.is_eof());

        let mut bad = Lexer::new("=~ p/unterminated");
        assert_eq!(bad.next_token().map(|(t, _)| t), Some(Token::EqTilde));
        assert!(matches!(
            bad.scan_regex_literal(),
            Err(TaqlError::LexError {
                pos: SourcePos { line: 1, col: 4 },
                ..
            })
        ));
    }
}
