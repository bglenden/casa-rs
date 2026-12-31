// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::{ArrayValue, PrimitiveType, ScalarValue, Value};
use casa_tables::ColumnSchema;
use ndarray::{ArrayD, IxDyn};
use num_complex::Complex32;

use super::{Result, invalid};

const SCHEMAS: &str = include_str!("tables.txt");

pub(super) struct Field<'a> {
    pub name: &'a str,
    kind: PrimitiveType,
    array: bool,
}

pub(super) fn read_schema(name: &str) -> Result<Vec<Field<'static>>> {
    let row = SCHEMAS
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .filter_map(|line| line.split_once(' '))
        .find_map(|(root, columns)| (root == name).then_some(columns))
        .ok_or_else(|| invalid(format!("unsupported table {name}")))?;
    row.split_ascii_whitespace()
        .map(|spec| {
            let (name, ty) = spec
                .split_once(':')
                .ok_or_else(|| invalid("incorrect built-in field schema"))?;
            let (kind, array) = match ty {
                "B" => (PrimitiveType::Bool, false),
                "I" => (PrimitiveType::Int32, false),
                "R" => (PrimitiveType::Float32, false),
                "D" => (PrimitiveType::Float64, false),
                "A" => (PrimitiveType::String, false),
                "b" => (PrimitiveType::Bool, true),
                "i" => (PrimitiveType::Int32, true),
                "r" => (PrimitiveType::Float32, true),
                "d" => (PrimitiveType::Float64, true),
                "x" => (PrimitiveType::Complex32, true),
                "a" => (PrimitiveType::String, true),
                _ => return Err(invalid(format!("incorrect built-in type {ty}"))),
            };
            Ok(Field { name, kind, array })
        })
        .collect()
}

impl Field<'_> {
    pub(super) fn column(&self) -> ColumnSchema {
        if self.array {
            ColumnSchema::array_variable(self.name, self.kind, None)
        } else {
            ColumnSchema::scalar(self.name, self.kind)
        }
    }

    pub(super) fn scalar_default(&self) -> Option<Value> {
        if self.array {
            return None;
        }
        use ScalarValue as S;
        Some(Value::Scalar(match self.kind {
            PrimitiveType::Bool => S::Bool(false),
            PrimitiveType::Int32 => S::Int32(0),
            PrimitiveType::Float32 => S::Float32(0.0),
            PrimitiveType::Float64 => S::Float64(0.0),
            PrimitiveType::String => S::String(String::new()),
            _ => unreachable!("ASDM schema declares no other scalars"),
        }))
    }

    pub(super) fn value(&self, text: &str) -> Result<Value> {
        let text = text.trim();
        if self.array {
            return self.array_value(text).map(Value::Array);
        }
        use ScalarValue as S;
        Ok(Value::Scalar(match self.kind {
            PrimitiveType::Bool => S::Bool(self.parse_boolean(text)?),
            PrimitiveType::Int32 => S::Int32(self.parse(text)?),
            PrimitiveType::Float32 => S::Float32(self.parse(text)?),
            PrimitiveType::Float64 => S::Float64(self.parse(text)?),
            PrimitiveType::String => S::String(text.into()),
            _ => unreachable!("ASDM schema declares no other scalars"),
        }))
    }

    fn array_value(&self, text: &str) -> Result<ArrayValue> {
        let mut tokens = Tokens(text);
        let rank: usize = self.parse(tokens.next()?)?;
        if !(1..=4).contains(&rank) {
            return Err(invalid(format!("{}: invalid array rank {rank}", self.name)));
        }
        let shape = (0..rank)
            .map(|_| self.parse(tokens.next()?))
            .collect::<Result<Vec<usize>>>()?;
        let count = shape
            .iter()
            .try_fold(1_usize, |size, len| size.checked_mul(*len))
            .ok_or_else(|| invalid(format!("{}: array shape overflows", self.name)))?;
        let malformed = || {
            invalid(format!(
                "{}: array dimensions do not match value count",
                self.name
            ))
        };
        let tokens_per_element = if self.kind == PrimitiveType::Complex32 {
            2_usize
        } else {
            1_usize
        };
        let required_tokens = count
            .checked_mul(tokens_per_element)
            .ok_or_else(|| invalid(format!("{}: array shape overflows", self.name)))?;
        let remaining_bytes = tokens.0.trim().len();
        if required_tokens > remaining_bytes.div_ceil(2) {
            return Err(malformed());
        }
        const MAX_PREALLOC: usize = 4096;
        macro_rules! build {
            ($variant:ident, $read:expr) => {{
                let mut values = Vec::with_capacity(count.min(MAX_PREALLOC));
                for _ in 0..count {
                    values.push($read?);
                }
                ArrayValue::$variant(
                    ArrayD::from_shape_vec(IxDyn(&shape), values).map_err(|_| malformed())?,
                )
            }};
        }
        let data = match self.kind {
            PrimitiveType::Bool => build!(Bool, self.parse_boolean(tokens.next()?)),
            PrimitiveType::Int32 => build!(Int32, self.parse(tokens.next()?)),
            PrimitiveType::Float32 => build!(Float32, self.parse(tokens.next()?)),
            PrimitiveType::Float64 => build!(Float64, self.parse(tokens.next()?)),
            PrimitiveType::String => build!(
                String,
                Ok::<String, super::AsdmTableError>(tokens.next()?.into())
            ),
            PrimitiveType::Complex32 => build!(
                Complex32,
                Ok::<Complex32, super::AsdmTableError>(Complex32::new(
                    self.parse(tokens.next()?)?,
                    self.parse(tokens.next()?)?
                ))
            ),
            _ => unreachable!("ASDM schema declares no other arrays"),
        };
        if !tokens.0.trim().is_empty() {
            return Err(malformed());
        }
        Ok(data)
    }

    fn parse<T: std::str::FromStr>(&self, value: &str) -> Result<T> {
        value
            .parse()
            .map_err(|_| invalid(format!("{}: invalid value '{value}'", self.name)))
    }

    fn parse_boolean(&self, value: &str) -> Result<bool> {
        match value {
            "true" | "1" => Ok(true),
            "false" | "0" => Ok(false),
            _ => Err(invalid(format!("{}: invalid boolean '{value}'", self.name))),
        }
    }
}

struct Tokens<'a>(&'a str);

impl<'a> Tokens<'a> {
    fn next(&mut self) -> Result<&'a str> {
        let rest = self.0.trim_start();
        if let Some(quoted) = rest.strip_prefix('"') {
            let (token, remainder) = quoted
                .split_once('"')
                .ok_or_else(|| invalid("unclosed quoted array element"))?;
            if !remainder.is_empty() && !remainder.starts_with(char::is_whitespace) {
                return Err(invalid(
                    "unexpected character after closing quote in array element",
                ));
            }
            self.0 = remainder;
            return Ok(token);
        }
        if rest.is_empty() {
            return Err(invalid("missing array element"));
        }
        let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        let (token, remainder) = rest.split_at(end);
        self.0 = remainder;
        Ok(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_schema_ignores_comment_lines() {
        assert!(read_schema("#").is_err());
        assert!(read_schema("ScanTable").is_ok());
    }

    #[test]
    fn array_value_rejects_oversized_padded_and_glued_quoted_inputs() {
        let str_arr = Field {
            name: "fieldName",
            kind: PrimitiveType::String,
            array: true,
        };
        let padded = format!("1 50000 {}", " ".repeat(100_000));
        assert!(str_arr.value(&padded).is_err());
        assert!(str_arr.value(r#"1 2 "target one"garbage"#).is_err());
        assert!(str_arr.value(r#"1 2 "a""b""#).is_err());
        assert_eq!(
            str_arr.value(r#"1 2 "" """#).unwrap(),
            Value::Array(ArrayValue::from_string_vec(vec![
                String::new(),
                String::new()
            ]))
        );
        assert_eq!(
            str_arr.value("1 0").unwrap(),
            Value::Array(ArrayValue::from_string_vec(Vec::new()))
        );
        assert!(str_arr.value("1 0 extra").is_err());

        let cpx_arr = Field {
            name: "polResponse",
            kind: PrimitiveType::Complex32,
            array: true,
        };
        assert!(cpx_arr.value("1 1 1.0").is_err());
        assert_eq!(
            cpx_arr.value("1 1 1.5 -2.5").unwrap(),
            Value::Array(ArrayValue::Complex32(
                ArrayD::from_shape_vec(IxDyn(&[1]), vec![Complex32::new(1.5, -2.5)]).unwrap()
            ))
        );
    }
}
