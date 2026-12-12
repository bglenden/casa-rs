// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn upper(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    match &args[0] {
        ExprValue::Null => Ok(ExprValue::Null),
        ExprValue::String(s) => Ok(ExprValue::String(s.to_uppercase())),
        other => Err(TaqlError::TypeError {
            message: format!("upper() requires String, got {}", other.type_name()),
        }),
    }
}

pub(super) fn lower(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    match &args[0] {
        ExprValue::Null => Ok(ExprValue::Null),
        ExprValue::String(s) => Ok(ExprValue::String(s.to_lowercase())),
        other => Err(TaqlError::TypeError {
            message: format!("lower() requires String, got {}", other.type_name()),
        }),
    }
}

pub(super) fn trim(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    match &args[0] {
        ExprValue::Null => Ok(ExprValue::Null),
        ExprValue::String(s) => Ok(ExprValue::String(s.trim().to_string())),
        other => Err(TaqlError::TypeError {
            message: format!("trim() requires String, got {}", other.type_name()),
        }),
    }
}

pub(super) fn ltrim(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    match &args[0] {
        ExprValue::Null => Ok(ExprValue::Null),
        ExprValue::String(s) => Ok(ExprValue::String(s.trim_start().to_string())),
        other => Err(TaqlError::TypeError {
            message: format!("ltrim() requires String, got {}", other.type_name()),
        }),
    }
}

pub(super) fn rtrim(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    match &args[0] {
        ExprValue::Null => Ok(ExprValue::Null),
        ExprValue::String(s) => Ok(ExprValue::String(s.trim_end().to_string())),
        other => Err(TaqlError::TypeError {
            message: format!("rtrim() requires String, got {}", other.type_name()),
        }),
    }
}

pub(super) fn length(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    match &args[0] {
        ExprValue::Null => Ok(ExprValue::Null),
        ExprValue::String(s) => Ok(ExprValue::Int(s.len() as i64)),
        other => Err(TaqlError::TypeError {
            message: format!("length() requires String, got {}", other.type_name()),
        }),
    }
}

pub(super) fn substr(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // substr(string, start [, length])
    if args.len() < 2 || args.len() > 3 {
        return Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "2-3".to_string(),
            got: args.len(),
        });
    }
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let s = match &args[0] {
        ExprValue::String(s) => s.as_str(),
        other => {
            return Err(TaqlError::TypeError {
                message: format!(
                    "substr() requires String as first arg, got {}",
                    other.type_name()
                ),
            });
        }
    };
    let start = args[1].to_int()? as usize;
    let start = start.min(s.len());
    if args.len() == 3 {
        let len = args[2].to_int()? as usize;
        let end = (start + len).min(s.len());
        Ok(ExprValue::String(s[start..end].to_string()))
    } else {
        Ok(ExprValue::String(s[start..].to_string()))
    }
}

pub(super) fn replace(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 3)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    match (&args[0], &args[1], &args[2]) {
        (ExprValue::String(s), ExprValue::String(from), ExprValue::String(to)) => {
            Ok(ExprValue::String(s.replace(from.as_str(), to.as_str())))
        }
        _ => Err(TaqlError::TypeError {
            message: "replace() requires three String arguments".to_string(),
        }),
    }
}

pub(super) fn capitalize(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    match &args[0] {
        ExprValue::Null => Ok(ExprValue::Null),
        ExprValue::String(s) => {
            let capitalized = s
                .split_whitespace()
                .map(|word| {
                    let mut chars = word.chars();
                    match chars.next() {
                        Some(c) => {
                            let upper: String = c.to_uppercase().collect();
                            format!("{upper}{}", chars.as_str())
                        }
                        None => String::new(),
                    }
                })
                .collect::<Vec<_>>()
                .join(" ");
            Ok(ExprValue::String(capitalized))
        }
        other => Err(TaqlError::TypeError {
            message: format!("capitalize() requires String, got {}", other.type_name()),
        }),
    }
}

pub(super) fn sreverse(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    match &args[0] {
        ExprValue::Null => Ok(ExprValue::Null),
        ExprValue::String(s) => Ok(ExprValue::String(s.chars().rev().collect())),
        other => Err(TaqlError::TypeError {
            message: format!("sreverse() requires String, got {}", other.type_name()),
        }),
    }
}

pub(super) fn pattern(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Convert a shell-style glob pattern to a regex pattern.
    check_arity(name, args, 1)?;
    let s = args[0].to_string_val()?;
    Ok(ExprValue::String(glob_to_regex(&s)))
}

pub(super) fn sqlpattern(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Convert a SQL LIKE pattern (% and _) to a regex pattern.
    check_arity(name, args, 1)?;
    let s = args[0].to_string_val()?;
    Ok(ExprValue::String(sql_like_to_regex(&s)))
}
