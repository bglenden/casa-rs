// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

impl<'src> Parser<'src> {
    /// Parse an expression at minimum binding power 0.
    pub fn parse_expr(&mut self) -> Result<Expr, TaqlError> {
        self.parse_expr_bp(0)
    }

    pub(super) fn parse_expr_list(&mut self) -> Result<Vec<Expr>, TaqlError> {
        let mut exprs = vec![self.parse_expr()?];
        while self.lexer.eat_if(&Token::Comma).is_some() {
            exprs.push(self.parse_expr()?);
        }
        Ok(exprs)
    }

    /// Pratt parser: parse an expression with minimum binding power `min_bp`.
    pub(super) fn parse_expr_bp(&mut self, min_bp: u8) -> Result<Expr, TaqlError> {
        self.with_depth(|this| {
            let lhs = this.parse_prefix()?;
            this.parse_expr_bp_from(lhs, min_bp)
        })
    }

    fn parse_expr_bp_from(&mut self, mut lhs: Expr, min_bp: u8) -> Result<Expr, TaqlError> {
        loop {
            lhs = match self.lexer.peek() {
                // Postfix: IS [NOT] NULL
                Some(Token::Is) => {
                    let bp = 8;
                    if bp < min_bp {
                        break;
                    }
                    self.lexer.next_token();
                    let negated = self.lexer.eat_if(&Token::Not).is_some();
                    self.lexer.expect(&Token::Null)?;
                    Expr::IsNull {
                        expr: Box::new(lhs),
                        negated,
                    }
                }
                // Postfix: NOT BETWEEN / NOT IN / NOT LIKE / NOT ILIKE
                Some(Token::Not) => {
                    let bp = 8;
                    if bp < min_bp {
                        break;
                    }
                    self.lexer.next_token();
                    match self.lexer.peek() {
                        Some(Token::Between) => self.parse_between_tail(lhs, true)?,
                        Some(Token::In) => self.parse_in_tail(lhs, true)?,
                        Some(Token::Like) => self.parse_like_tail(lhs, true, false)?,
                        Some(Token::Ilike) => self.parse_like_tail(lhs, true, true)?,
                        Some(tok) => {
                            let tok_str = tok.to_string();
                            let (_, span) = self.lexer.next_token().unwrap();
                            return Err(TaqlError::parse(
                                self.lexer.position(span.start),
                                format!(
                                    "expected BETWEEN, IN, LIKE, or ILIKE after NOT; found {tok_str}"
                                ),
                            ));
                        }
                        None => {
                            return Err(self
                                .lexer
                                .unexpected_end("expected BETWEEN, IN, LIKE, or ILIKE after NOT"));
                        }
                    }
                }
                Some(Token::Between) => {
                    let bp = 8;
                    if bp < min_bp {
                        break;
                    }
                    self.parse_between_tail(lhs, false)?
                }
                Some(Token::In) => {
                    let bp = 8;
                    if bp < min_bp {
                        break;
                    }
                    self.parse_in_tail(lhs, false)?
                }
                Some(Token::Like) => {
                    let bp = 8;
                    if bp < min_bp {
                        break;
                    }
                    self.parse_like_tail(lhs, false, false)?
                }
                Some(Token::Ilike) => {
                    let bp = 8;
                    if bp < min_bp {
                        break;
                    }
                    self.parse_like_tail(lhs, false, true)?
                }
                // Regex match: =~, !~, or infix ~ (C++ TaQL compatibility)
                Some(Token::EqTilde | Token::BangTilde | Token::Tilde) => {
                    let bp = 8;
                    if bp < min_bp {
                        break;
                    }
                    let negated = self.lexer.peek() == Some(&Token::BangTilde);
                    self.lexer.next_token();
                    let pattern = if let Some((pattern, flags)) = self.lexer.scan_regex_literal()? {
                        Expr::Literal(Literal::Regex { pattern, flags })
                    } else {
                        self.parse_expr_bp(9)?
                    };
                    Expr::RegexMatch {
                        expr: Box::new(lhs),
                        pattern: Box::new(pattern),
                        negated,
                    }
                }
                // Array indexing: expr[...]
                Some(Token::LBracket) => {
                    let bp = 24;
                    if bp < min_bp {
                        break;
                    }
                    self.lexer.next_token();
                    let indices = self.parse_index_elements()?;
                    self.lexer.expect(&Token::RBracket)?;
                    Expr::ArrayIndex {
                        array: Box::new(lhs),
                        indices,
                    }
                }
                // Infix operators
                Some(tok) => {
                    if let Some((l_bp, r_bp)) = infix_binding_power(tok) {
                        if l_bp < min_bp {
                            break;
                        }
                        let op = infix_op(tok);
                        self.lexer.next_token();
                        let rhs = self.parse_expr_bp(r_bp)?;
                        Expr::Binary {
                            left: Box::new(lhs),
                            op,
                            right: Box::new(rhs),
                        }
                    } else {
                        break;
                    }
                }
                None => break,
            };
        }

        Ok(lhs)
    }

    fn parse_like_tail(
        &mut self,
        lhs: Expr,
        negated: bool,
        case_insensitive: bool,
    ) -> Result<Expr, TaqlError> {
        self.lexer.next_token();
        let pattern = self.parse_expr_bp(10)?;
        Ok(Expr::Like {
            expr: Box::new(lhs),
            pattern: Box::new(pattern),
            negated,
            case_insensitive,
        })
    }

    fn apply_numeric_suffix(value: f64, suffix: NumericSuffix) -> Expr {
        match suffix {
            NumericSuffix::Unit(unit) => Expr::Literal(Literal::Quantity { value, unit }),
            NumericSuffix::Imaginary => {
                Expr::Literal(Literal::Complex(num_complex::Complex64::new(0., value)))
            }
        }
    }

    /// Parse a prefix expression (atom or unary operator).
    pub(super) fn parse_prefix(&mut self) -> Result<Expr, TaqlError> {
        match self.lexer.peek() {
            Some(Token::IntLiteral) => {
                let (_, span) = self.lexer.next_token().unwrap();
                let s = self.lexer.slice(&span);
                if let Some(suffix) = self.parse_optional_quantity_unit(span.end)? {
                    let v: f64 = s.parse().map_err(|_| {
                        TaqlError::parse(self.lexer.position(span.start), "invalid numeric literal")
                    })?;
                    return Ok(Self::apply_numeric_suffix(v, suffix));
                }
                let n: i64 = s.parse().map_err(|_| {
                    TaqlError::parse(self.lexer.position(span.start), "invalid integer literal")
                })?;
                Ok(Expr::Literal(Literal::Int(n)))
            }
            Some(Token::FloatLiteral) => {
                let (_, span) = self.lexer.next_token().unwrap();
                let s = self.lexer.slice(&span);
                let v: f64 = s.parse().map_err(|_| {
                    TaqlError::parse(self.lexer.position(span.start), "invalid float literal")
                })?;
                match self.parse_optional_quantity_unit(span.end)? {
                    Some(suffix) => Ok(Self::apply_numeric_suffix(v, suffix)),
                    None => Ok(Expr::Literal(Literal::Float(v))),
                }
            }
            Some(Token::LBracket) => {
                self.lexer.next_token();
                if self.peek_starts_subquery() {
                    return self.parse_subquery(Token::RBracket);
                }
                let mut values = Vec::new();
                if self.lexer.peek() != Some(&Token::RBracket) {
                    loop {
                        values.push(self.parse_expr()?);
                        if self.lexer.eat_if(&Token::Comma).is_none() {
                            break;
                        }
                    }
                }
                self.lexer.expect(&Token::RBracket)?;
                Ok(Expr::ArrayLiteral(values))
            }
            Some(Token::StringLiteral) => {
                let (_, span) = self.lexer.next_token().unwrap();
                let s = self.lexer.slice(&span);
                Ok(Expr::Literal(Literal::String(
                    s[1..s.len() - 1].to_string(),
                )))
            }
            Some(Token::True) => {
                self.lexer.next_token();
                Ok(Expr::Literal(Literal::Bool(true)))
            }
            Some(Token::False) => {
                self.lexer.next_token();
                Ok(Expr::Literal(Literal::Bool(false)))
            }
            Some(Token::Null) => {
                self.lexer.next_token();
                Ok(Expr::Literal(Literal::Null))
            }
            Some(Token::Rowid) => {
                let (_, span) = self.lexer.next_token().unwrap();
                if self.lexer.eat_if(&Token::LParen).is_some() {
                    self.lexer.expect(&Token::RParen)?;
                    Ok(Expr::RowNumber)
                } else {
                    self.parse_column_or_dotted(self.lexer.slice(&span).to_owned())
                }
            }
            // Unary plus (identity on numeric expressions; binds looser than `**`).
            Some(Token::Plus) => {
                self.lexer.next_token();
                self.parse_expr_bp(21)
            }
            // Unary minus (binds looser than `**`, so `-2 ** 2 == -(2 ** 2)`).
            Some(Token::Minus) => {
                self.lexer.next_token();
                if let Some((Token::IntLiteral, span)) = self.lexer.peek_with_span()
                    && self.lexer.slice(&span) == "9223372036854775808"
                {
                    self.lexer.next_token();
                    if let Some(suffix) = self.parse_optional_quantity_unit(span.end)? {
                        let lit = Self::apply_numeric_suffix(9_223_372_036_854_775_808.0, suffix);
                        let operand = self.parse_expr_bp_from(lit, 21)?;
                        return Ok(Expr::Unary {
                            op: UnaryOp::Negate,
                            operand: Box::new(operand),
                        });
                    }
                    if !matches!(self.lexer.peek(), Some(Token::DoubleStar | Token::LBracket)) {
                        return Ok(Expr::Literal(Literal::Int(i64::MIN)));
                    }
                    return Err(TaqlError::parse(
                        self.lexer.position(span.start),
                        "invalid integer literal",
                    ));
                }
                let operand = self.parse_expr_bp(21)?;
                Ok(Expr::Unary {
                    op: UnaryOp::Negate,
                    operand: Box::new(operand),
                })
            }
            // Unary logical NOT (binds looser than comparisons and IN/BETWEEN/LIKE/IS).
            Some(Token::Not | Token::Bang) => {
                self.lexer.next_token();
                let operand = self.parse_expr_bp(7)?;
                Ok(Expr::Unary {
                    op: UnaryOp::Not,
                    operand: Box::new(operand),
                })
            }
            // Bitwise NOT
            Some(Token::Tilde) => {
                self.lexer.next_token();
                let operand = self.parse_expr_bp(21)?;
                Ok(Expr::Unary {
                    op: UnaryOp::BitNot,
                    operand: Box::new(operand),
                })
            }
            // Parenthesized expression or subquery
            Some(Token::LParen) => {
                self.lexer.next_token();
                if self.peek_starts_subquery() {
                    self.parse_subquery(Token::RParen)
                } else {
                    let expr = self.parse_expr()?;
                    self.lexer.expect(&Token::RParen)?;
                    Ok(expr)
                }
            }
            // Identifier or allowed keyword (including count/sum/avg/min/max as columns or aggregates)
            Some(Token::Ident) => self.parse_ident_expr(),
            Some(tok) if tok.is_keyword() && is_allowed_column_keyword(tok) => {
                self.parse_ident_expr()
            }
            Some(tok) => {
                let msg = format!("unexpected token in expression: {tok}");
                let (_, span) = self.lexer.next_token().unwrap();
                Err(TaqlError::parse(self.lexer.position(span.start), msg))
            }
            None => Err(self.lexer.unexpected_end("expected an expression")),
        }
    }

    pub(super) fn parse_optional_quantity_unit(
        &mut self,
        number_end: usize,
    ) -> Result<Option<NumericSuffix>, TaqlError> {
        let Some((token, span)) = self.lexer.peek_with_span() else {
            return Ok(None);
        };
        let slice = self.lexer.slice(&span);
        let (unit, start) = match token {
            Token::Ident => {
                self.lexer.next_token();
                if span.start == number_end && matches!(slice, "i" | "j") {
                    return Ok(Some(NumericSuffix::Imaginary));
                }
                (slice.to_string(), span.start)
            }
            Token::StringLiteral => {
                self.lexer.next_token();
                (slice[1..slice.len() - 1].to_string(), span.start)
            }
            Token::Min if slice == "min" => {
                self.lexer.next_token();
                ("min".to_string(), span.start)
            }
            Token::True if span.start == number_end && slice == "T" => {
                self.lexer.next_token();
                ("T".to_string(), span.start)
            }
            Token::False if span.start == number_end && slice == "F" => {
                self.lexer.next_token();
                ("F".to_string(), span.start)
            }
            Token::Count if span.start == number_end && slice == "count" => {
                self.lexer.next_token();
                ("count".to_string(), span.start)
            }
            _ => return Ok(None),
        };
        Unit::new(&unit).map_err(|_| {
            TaqlError::parse(
                self.lexer.position(start),
                format!("invalid unit literal '{unit}'"),
            )
        })?;
        Ok(Some(NumericSuffix::Unit(unit)))
    }

    /// Parse an identifier expression: aggregate call, function call, or column reference.
    pub(super) fn parse_ident_expr(&mut self) -> Result<Expr, TaqlError> {
        let name = self.parse_ident_string()?;

        if self.lexer.peek() == Some(&Token::LParen) {
            if let Some(agg) = aggregate_from_name(&name) {
                self.lexer.next_token(); // consume (
                let arg = if self.lexer.peek() == Some(&Token::RParen) {
                    if matches!(agg, AggregateFunc::Count | AggregateFunc::RowId) {
                        Expr::Star
                    } else {
                        return Err(TaqlError::parse(
                            self.lexer
                                .peek_with_span()
                                .map_or(SourcePos { line: 1, col: 1 }, |(_, s)| {
                                    self.lexer.position(s.start)
                                }),
                            format!("aggregate {name} requires an argument"),
                        ));
                    }
                } else if self.lexer.peek() == Some(&Token::Star) {
                    self.lexer.next_token();
                    Expr::Star
                } else {
                    self.parse_expr()?
                };
                if (name.eq_ignore_ascii_case("min") || name.eq_ignore_ascii_case("max"))
                    && self.lexer.eat_if(&Token::Comma).is_some()
                {
                    let mut args = vec![arg];
                    loop {
                        args.push(self.parse_expr()?);
                        if self.lexer.eat_if(&Token::Comma).is_none() {
                            break;
                        }
                    }
                    self.lexer.expect(&Token::RParen)?;
                    return Ok(Expr::FunctionCall {
                        name: if agg == AggregateFunc::Min {
                            "min"
                        } else {
                            "max"
                        }
                        .into(),
                        args,
                    });
                }
                self.lexer.expect(&Token::RParen)?;
                return Ok(Expr::Aggregate {
                    func: agg,
                    arg: Box::new(arg),
                });
            }

            self.lexer.next_token();
            let args = if self.lexer.peek() == Some(&Token::RParen) {
                vec![]
            } else {
                self.parse_expr_list()?
            };
            self.lexer.expect(&Token::RParen)?;
            return Ok(Expr::FunctionCall { name, args });
        }

        self.parse_column_or_dotted(name)
    }

    fn parse_column_or_dotted(&mut self, name: String) -> Result<Expr, TaqlError> {
        if self.lexer.eat_if(&Token::Dot).is_some() {
            let suffix = self.parse_ident_string()?;
            if self.lexer.eat_if(&Token::LParen).is_some() {
                let dotted_name = format!("{name}.{suffix}");
                let args = if self.lexer.peek() == Some(&Token::RParen) {
                    vec![]
                } else {
                    self.parse_expr_list()?
                };
                self.lexer.expect(&Token::RParen)?;
                return Ok(Expr::FunctionCall {
                    name: dotted_name,
                    args,
                });
            }
            return Ok(Expr::ColumnRef(ColumnRef {
                table: Some(name),
                column: suffix,
            }));
        }

        Ok(Expr::ColumnRef(ColumnRef {
            table: None,
            column: name,
        }))
    }

    pub(super) fn parse_between_tail(
        &mut self,
        lhs: Expr,
        negated: bool,
    ) -> Result<Expr, TaqlError> {
        self.lexer.expect(&Token::Between)?;
        let low = self.parse_expr_bp(10)?;
        self.lexer.expect(&Token::And)?;
        let high = self.parse_expr_bp(10)?;
        Ok(Expr::Between {
            expr: Box::new(lhs),
            low: Box::new(low),
            high: Box::new(high),
            negated,
        })
    }

    fn parse_subquery(&mut self, close: Token) -> Result<Expr, TaqlError> {
        let style = self.parse_using_style()?;
        let mut sel = self.parse_select()?;
        if style != IndexStyle::Glish {
            sel.style = style;
        }
        self.lexer.expect(&close)?;
        Ok(Expr::Subquery(Box::new(sel)))
    }

    pub(super) fn parse_in_tail(&mut self, lhs: Expr, negated: bool) -> Result<Expr, TaqlError> {
        self.lexer.expect(&Token::In)?;
        // Bracket syntax: IN [], IN [a, b, c], IN [a:b[:s]], or IN [SELECT ...]
        if self.lexer.eat_if(&Token::LBracket).is_some() {
            if self.peek_starts_subquery() {
                let sub = self.parse_subquery(Token::RBracket)?;
                return Ok(Expr::In {
                    expr: Box::new(lhs),
                    values: vec![sub],
                    negated,
                });
            }
            let elements = if self.lexer.peek() == Some(&Token::RBracket) {
                vec![]
            } else {
                self.parse_in_set_elements()?
            };
            self.lexer.expect(&Token::RBracket)?;
            return Ok(Expr::InSet {
                expr: Box::new(lhs),
                elements,
                negated,
            });
        }
        // Parenthesized syntax: IN (a, b, c) or IN ([USING STYLE ...] SELECT ...)
        self.lexer.expect(&Token::LParen)?;
        if self.peek_starts_subquery() {
            let sub = self.parse_subquery(Token::RParen)?;
            return Ok(Expr::In {
                expr: Box::new(lhs),
                values: vec![sub],
                negated,
            });
        }
        let values = self.parse_expr_list()?;
        self.lexer.expect(&Token::RParen)?;
        Ok(Expr::In {
            expr: Box::new(lhs),
            values,
            negated,
        })
    }

    /// Parse comma-separated IN set elements (values and/or ranges).
    pub(super) fn parse_in_set_elements(&mut self) -> Result<Vec<InSetElement>, TaqlError> {
        let mut elements = vec![self.parse_in_set_element()?];
        while self.lexer.eat_if(&Token::Comma).is_some() {
            elements.push(self.parse_in_set_element()?);
        }
        Ok(elements)
    }

    /// Parse a single IN set element: either a value or a range (`[start]:[end][:step]`).
    pub(super) fn parse_in_set_element(&mut self) -> Result<InSetElement, TaqlError> {
        match self.parse_range_or_expr()? {
            RangeOrExpr::Single(expr) => Ok(InSetElement::Value(expr)),
            RangeOrExpr::Range { start, end, step } => Ok(InSetElement::Range { start, end, step }),
        }
    }

    /// Parse comma-separated index elements for array subscripts.
    pub(super) fn parse_index_elements(&mut self) -> Result<Vec<IndexElement>, TaqlError> {
        let mut elements = if self.lexer.peek() == Some(&Token::Comma) {
            vec![IndexElement::Slice {
                start: None,
                end: None,
                step: None,
            }]
        } else {
            vec![self.parse_index_element()?]
        };
        while self.lexer.eat_if(&Token::Comma).is_some() {
            // Empty dimension after comma (e.g. `[1:2,]` or `[1,,3]`) means "all elements".
            if matches!(self.lexer.peek(), Some(Token::RBracket | Token::Comma)) {
                elements.push(IndexElement::Slice {
                    start: None,
                    end: None,
                    step: None,
                });
            } else {
                elements.push(self.parse_index_element()?);
            }
        }
        Ok(elements)
    }

    /// Parse a single index element: value or slice (`[start]:[end][:step]`).
    pub(super) fn parse_index_element(&mut self) -> Result<IndexElement, TaqlError> {
        match self.parse_range_or_expr()? {
            RangeOrExpr::Single(expr) => Ok(IndexElement::Single(expr)),
            RangeOrExpr::Range { start, end, step } => Ok(IndexElement::Slice { start, end, step }),
        }
    }

    fn parse_range_or_expr(&mut self) -> Result<RangeOrExpr, TaqlError> {
        let start = if self.lexer.peek() == Some(&Token::Colon) {
            None
        } else {
            let expr = self.parse_expr()?;
            if self.lexer.peek() != Some(&Token::Colon) {
                return Ok(RangeOrExpr::Single(expr));
            }
            Some(expr)
        };
        self.lexer.expect(&Token::Colon)?;
        let end = if matches!(
            self.lexer.peek(),
            Some(Token::Colon | Token::Comma | Token::RBracket)
        ) {
            None
        } else {
            Some(self.parse_expr()?)
        };
        let step = if self.lexer.eat_if(&Token::Colon).is_some() {
            Some(self.parse_expr()?)
        } else {
            None
        };
        Ok(RangeOrExpr::Range { start, end, step })
    }
}

enum RangeOrExpr {
    Single(Expr),
    Range {
        start: Option<Expr>,
        end: Option<Expr>,
        step: Option<Expr>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_ok(sql: &str) -> Statement {
        Parser::new(sql)
            .parse_statement()
            .unwrap_or_else(|e| panic!("failed to parse {sql:?}: {e}"))
    }

    fn parse_expr_ok(expr: &str) -> Expr {
        match parse_ok(&format!("CALC {expr}")) {
            Statement::Calc(c) => c.expr,
            other => panic!("expected Calc, got {other:?}"),
        }
    }

    fn assert_roundtrip(sql: &str) {
        let ast1 = parse_ok(sql);
        let displayed = ast1.to_string();
        let ast2 = parse_ok(&displayed);
        assert_eq!(
            ast1, ast2,
            "roundtrip mismatch:\n  input:     {sql}\n  displayed: {displayed}"
        );
    }

    // F1: Lex errors must never silently truncate statements.
    #[test]
    fn lex_errors_never_truncate_statements() {
        for bad in [
            "DELETE FROM t WHERE id = 1 $ AND flag = T",
            "SELECT * WHERE name = 'ok' 'unterminated",
            "SELECT * ; DROP TABLE foo",
            "SELECT * @garbage",
            "@bad",
        ] {
            let err = Parser::new(bad).parse_statement().unwrap_err();
            assert!(
                matches!(err, TaqlError::LexError { .. }),
                "expected LexError for {bad:?}, got {err:?}"
            );
        }
    }

    // F2: Regex literals only trigger after =~, !~, ~ and do not hijack division or paths.
    #[test]
    fn division_and_paths_not_hijacked_by_regex_literal() {
        match parse_ok("SELECT p/a, m/b") {
            Statement::Select(s) => {
                assert_eq!(s.columns.len(), 2);
                assert!(matches!(
                    s.columns[0].expr,
                    Expr::Binary {
                        op: BinaryOp::Div,
                        ..
                    }
                ));
                assert!(matches!(
                    s.columns[1].expr,
                    Expr::Binary {
                        op: BinaryOp::Div,
                        ..
                    }
                ));
            }
            other => panic!("expected Select, got {other:?}"),
        }

        // p/2/i must parse as (p / 2) / i, NOT a RegexLiteral!
        assert!(matches!(
            parse_expr_ok("p/2/i"),
            Expr::Binary {
                op: BinaryOp::Div,
                ..
            }
        ));

        match parse_ok("SELECT * FROM /tmp/m/obs.ms") {
            Statement::Select(s) => assert_eq!(s.from.unwrap().name, "/tmp/m/obs.ms"),
            other => panic!("expected Select, got {other:?}"),
        }

        // Escaped slash inside regex literal round-trips cleanly.
        assert_roundtrip("SELECT * WHERE path =~ m/foo\\/bar/i");
        assert_roundtrip("SELECT * WHERE path ~ p/a\\/b/g");
    }

    // F3: Recursion depth guard prevents stack overflow on deeply nested inputs.
    #[test]
    fn deep_nesting_returns_parse_error_instead_of_stack_overflow() {
        let deep_parens = format!("CALC {}1{}", "(".repeat(250), ")".repeat(250));
        assert!(matches!(
            Parser::new(&deep_parens).parse_statement(),
            Err(TaqlError::ParseError { .. })
        ));

        let deep_unary = format!("CALC {}1", "-".repeat(250));
        assert!(matches!(
            Parser::new(&deep_unary).parse_statement(),
            Err(TaqlError::ParseError { .. })
        ));

        let deep_power = format!("CALC {}2", "2 ** ".repeat(250));
        assert!(matches!(
            Parser::new(&deep_power).parse_statement(),
            Err(TaqlError::ParseError { .. })
        ));

        // Flat left-associative chains stay O(1) depth and succeed.
        let wide_sum = format!("CALC 1{}", " + 1".repeat(300));
        assert!(Parser::new(&wide_sum).parse_statement().is_ok());
    }

    // F4: Casacore TaQL operator precedence & unary plus.
    #[test]
    fn operator_precedence_matches_casacore_taql() {
        // Bitwise operators bind tighter than comparisons and AND.
        assert!(matches!(
            parse_expr_ok("FLAG & 2 == 0"),
            Expr::Binary {
                op: BinaryOp::Eq,
                left,
                ..
            } if matches!(*left, Expr::Binary { op: BinaryOp::BitAnd, .. })
        ));
        assert!(matches!(
            parse_expr_ok("a | b AND c"),
            Expr::Binary {
                op: BinaryOp::And,
                left,
                ..
            } if matches!(*left, Expr::Binary { op: BinaryOp::BitOr, .. })
        ));
        // Bitwise precedence: & > ^ > |
        assert!(matches!(
            parse_expr_ok("a | b ^ c & d"),
            Expr::Binary {
                op: BinaryOp::BitOr,
                right,
                ..
            } if matches!(
                *right,
                Expr::Binary {
                    op: BinaryOp::BitXor,
                    right: ref inner,
                    ..
                } if matches!(**inner, Expr::Binary { op: BinaryOp::BitAnd, .. })
            )
        ));

        // Prefix NOT binds looser than IN / BETWEEN / LIKE / IS NULL.
        assert!(matches!(
            parse_expr_ok("NOT x IN (1, 2)"),
            Expr::Unary {
                op: UnaryOp::Not,
                operand,
            } if matches!(*operand, Expr::In { negated: false, .. })
        ));
        assert!(matches!(
            parse_expr_ok("NOT name LIKE 'a%'"),
            Expr::Unary {
                op: UnaryOp::Not,
                operand,
            } if matches!(*operand, Expr::Like { negated: false, .. })
        ));
        assert!(matches!(
            parse_expr_ok("NOT x BETWEEN 1 AND 10"),
            Expr::Unary {
                op: UnaryOp::Not,
                operand,
            } if matches!(*operand, Expr::Between { negated: false, .. })
        ));
        assert!(matches!(
            parse_expr_ok("NOT x IS NULL"),
            Expr::Unary {
                op: UnaryOp::Not,
                operand,
            } if matches!(*operand, Expr::IsNull { negated: false, .. })
        ));

        // Power binds tighter than unary minus: -2 ** 2 == -(2 ** 2), and 2 ** -3 == 2 ** (-3).
        assert!(matches!(
            parse_expr_ok("-2 ** 2"),
            Expr::Unary {
                op: UnaryOp::Negate,
                operand,
            } if matches!(*operand, Expr::Binary { op: BinaryOp::Power, .. })
        ));
        assert!(matches!(
            parse_expr_ok("2 ** -3"),
            Expr::Binary {
                op: BinaryOp::Power,
                right,
                ..
            } if matches!(*right, Expr::Unary { op: UnaryOp::Negate, .. })
        ));

        // Unary plus supported.
        assert_eq!(parse_expr_ok("+42"), Expr::Literal(Literal::Int(42)));
        assert!(matches!(
            parse_expr_ok("x BETWEEN -10 AND +10"),
            Expr::Between { .. }
        ));
        assert!(matches!(
            parse_expr_ok("2 ** +3"),
            Expr::Binary {
                op: BinaryOp::Power,
                ..
            }
        ));
    }

    // F5 & F6: ALTER TABLE with explicit table name and ADD ROW error propagation.
    #[test]
    fn alter_table_with_name_and_add_row_errors() {
        for sql in [
            "ALTER TABLE mytab ADD COLUMN c INT32",
            "ALTER TABLE mytab DROP COLUMN c",
            "ALTER TABLE mytab RENAME COLUMN a TO b",
            "ALTER TABLE mytab ADD ROW 5",
            "ALTER TABLE mytab SET KEYWORD k = 1",
        ] {
            match parse_ok(sql) {
                Statement::AlterTable(a) => {
                    assert_eq!(a.table.as_ref().unwrap().name, "mytab", "for {sql}");
                    assert_eq!(a.table.as_ref().unwrap().alias, None, "for {sql}");
                }
                other => panic!("expected AlterTable for {sql}, got {other:?}"),
            }
        }

        // Malformed ADD ROW expression must error, not silently default to None.
        assert!(
            Parser::new("ALTER TABLE ADD ROW (1 +")
                .parse_statement()
                .is_err()
        );
        assert!(
            Parser::new("ALTER TABLE ADD ROW -")
                .parse_statement()
                .is_err()
        );

        // Unexpected token after ADD / ALTER TABLE returns ParseError, not UnexpectedEnd.
        assert!(matches!(
            Parser::new("ALTER TABLE ADD FOOBAR").parse_statement(),
            Err(TaqlError::ParseError { .. })
        ));
        assert!(matches!(
            Parser::new("ALTER TABLE mytab FOOBAR").parse_statement(),
            Err(TaqlError::ParseError { .. })
        ));
    }

    // F7: Aggregate keywords usable as column names and rowid.col.
    #[test]
    fn aggregate_keywords_and_rowid_work_as_columns() {
        match parse_ok("SELECT count, sum, avg, min, max, rowid.x FROM stats") {
            Statement::Select(s) => {
                assert_eq!(s.columns.len(), 6);
                assert!(matches!(&s.columns[0].expr, Expr::ColumnRef(c) if c.column == "count"));
                assert!(matches!(&s.columns[3].expr, Expr::ColumnRef(c) if c.column == "min"));
                assert!(matches!(
                    &s.columns[5].expr,
                    Expr::ColumnRef(c) if c.table.as_deref() == Some("rowid") && c.column == "x"
                ));
            }
            other => panic!("expected Select, got {other:?}"),
        }

        // Multi-arg MIN/MAX still parse as FunctionCall.
        assert!(matches!(
            parse_expr_ok("MIN(a, b)"),
            Expr::FunctionCall { name, args } if name == "min" && args.len() == 2
        ));
        // Zero-arg non-count aggregate rejected cleanly.
        assert!(Parser::new("SELECT SUM()").parse_statement().is_err());
    }

    // F8: Keyword units (min, T, F, count), i64::MIN, and large-integer quantities.
    #[test]
    fn quantity_keyword_units_and_i64_min() {
        assert!(matches!(
            parse_expr_ok("5min"),
            Expr::Literal(Literal::Quantity { value, unit })
                if (value - 5.0).abs() < 1e-12 && unit == "min"
        ));
        assert!(matches!(
            parse_expr_ok("5 min"),
            Expr::Literal(Literal::Quantity { value, unit })
                if (value - 5.0).abs() < 1e-12 && unit == "min"
        ));
        assert!(matches!(
            parse_expr_ok("5T"),
            Expr::Literal(Literal::Quantity { value, unit })
                if (value - 5.0).abs() < 1e-12 && unit == "T"
        ));
        assert!(matches!(
            parse_expr_ok("10F"),
            Expr::Literal(Literal::Quantity { value, unit })
                if (value - 10.0).abs() < 1e-12 && unit == "F"
        ));
        assert!(matches!(
            parse_expr_ok("100000000000000000000Hz"),
            Expr::Literal(Literal::Quantity { value, unit })
                if (value - 1e20).abs() / 1e20 < 1e-12 && unit == "Hz"
        ));
        assert_eq!(
            parse_expr_ok("-9223372036854775808"),
            Expr::Literal(Literal::Int(i64::MIN))
        );
        assert_roundtrip("CALC -9223372036854775808");
    }

    // F9: Leading empty array dimension, empty IN [], open IN [:], bitwise in slices.
    #[test]
    fn array_leading_empty_slice_and_in_set_edges() {
        match parse_expr_ok("DATA[, 1]") {
            Expr::ArrayIndex { indices, .. } => {
                assert_eq!(indices.len(), 2);
                assert!(matches!(
                    indices[0],
                    IndexElement::Slice {
                        start: None,
                        end: None,
                        step: None
                    }
                ));
                assert!(matches!(indices[1], IndexElement::Single(_)));
            }
            other => panic!("expected ArrayIndex, got {other:?}"),
        }
        assert!(matches!(
            parse_expr_ok("DATA[,]"),
            Expr::ArrayIndex { indices, .. } if indices.len() == 2
        ));
        assert!(matches!(
            parse_expr_ok("x IN []"),
            Expr::InSet { elements, .. } if elements.is_empty()
        ));
        assert!(matches!(
            parse_expr_ok("x IN [:]"),
            Expr::InSet { elements, .. }
                if matches!(
                    elements.as_slice(),
                    [InSetElement::Range { start: None, end: None, step: None }]
                )
        ));
        assert!(matches!(
            parse_expr_ok("x IN [::2]"),
            Expr::InSet { elements, .. }
                if matches!(
                    elements.as_slice(),
                    [InSetElement::Range { start: None, end: None, step: Some(_) }]
                )
        ));
        assert!(matches!(
            parse_expr_ok("arr[a & 3 : b | 1]"),
            Expr::ArrayIndex { .. }
        ));
    }

    // F10: parse_table_name rejects bare clause keywords and accepts //, +, ~ paths.
    #[test]
    fn table_name_rejects_clause_keywords_and_accepts_paths() {
        assert!(
            Parser::new("SELECT * FROM WHERE")
                .parse_statement()
                .is_err()
        );
        assert!(
            Parser::new("SELECT * FROM WHERE x > 1")
                .parse_statement()
                .is_err()
        );
        for path in [
            "/tmp//foo.ms",
            "//server/data.ms",
            "J1234+5678.ms",
            "~/data/obs.ms",
            "where/data.ms",
        ] {
            match parse_ok(&format!("SELECT * FROM {path}")) {
                Statement::Select(s) => assert_eq!(s.from.unwrap().name, path),
                other => panic!("expected Select for {path}, got {other:?}"),
            }
        }
    }

    // F11 & F12 & F13: Display round-trips, parenthesized USING STYLE subqueries, stray *, postfix NOT error.
    #[test]
    fn display_roundtrips_subqueries_and_star_rejection() {
        for sql in [
            "USING STYLE PYTHON COUNT SELECT * WHERE arr[0] > 0",
            "CREATE TABLE \"my table\" (a INT32)",
            "DROP TABLE \"my table\"",
            "SELECT * FROM \"WHERE\"",
            "CALC \"O'Brien\"",
            "CALC 5min",
            "CALC 5T",
            "CALC 1 'm.s-1'",
            "CALC 1 \"'\"",
            "CALC 2i",
            "SELECT * WHERE id IN [USING STYLE PYTHON SELECT id FROM t]",
            "SELECT * WHERE id IN (USING STYLE PYTHON SELECT id FROM t)",
            "SELECT * WHERE x IN []",
            "SELECT * WHERE x IN [:]",
        ] {
            assert_roundtrip(sql);
        }

        // Prefix '*' is rejected in general expression positions.
        assert!(Parser::new("CALC 2 * * 3").parse_statement().is_err());
        assert!(Parser::new("SELECT 1 + *").parse_statement().is_err());
        assert!(
            Parser::new("SELECT * WHERE * > 1")
                .parse_statement()
                .is_err()
        );

        // Unexpected token after postfix NOT returns ParseError (not UnexpectedEnd).
        assert!(matches!(
            Parser::new("SELECT * WHERE a NOT b").parse_statement(),
            Err(TaqlError::ParseError { .. })
        ));
    }
}
