// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed accessor for frequency columns in the SPECTRAL_WINDOW subtable.
//!
//! Returns channel frequencies as [`MFrequency`] values with the correct
//! reference frame, determined by the MEAS_FREQ_REF column.
//!
//! Cf. C++ `MSSpWindowColumns::chanFreqMeas()`.

use casa_core::measures::MeasFrame;
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::quanta::Quantity;
use casa_core::quanta::casacore::{casacore_unit, frequency_hz};
use casa_core::{ArrayValue, PrimitiveType, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnType, Table};
use ndarray::ArrayD;

use crate::error::{MsError, MsResult};
use crate::subtables::{get_array, get_f64, get_i32, get_string};

const MAX_OFFSET_DEPTH: usize = 128;

/// A frequency measure and any nested reference offset preserved from the
/// column's measure metadata. The stored frequency value is relative to its
/// reference frame (in Hz).
#[derive(Debug, Clone)]
pub struct MetadataFrequency {
    /// The frequency value (in Hz) and reference frame.
    pub frequency: MFrequency,
    /// A stored offset measure, including any offset in its own reference.
    pub offset: Option<Box<MetadataFrequency>>,
}

impl MetadataFrequency {
    /// Wrap a frequency measure with no reference offset.
    pub fn new(frequency: MFrequency) -> Self {
        Self {
            frequency,
            offset: None,
        }
    }

    /// Apply any stored measure offsets in the supplied observation frame.
    ///
    /// # Errors
    ///
    /// Returns an error if an offset cannot be converted to its parent
    /// frequency's reference frame.
    pub fn resolve_offset(&self, frame: &MeasFrame) -> MsResult<MFrequency> {
        let Some(offset) = &self.offset else {
            return Ok(self.frequency.clone());
        };
        let refer = self.frequency.refer();
        let offset_hz = offset.resolve_offset(frame)?.convert_to(refer, frame)?.hz();
        Ok(MFrequency::new(self.frequency.hz() + offset_hz, refer))
    }
}

/// Typed accessor for channel frequencies.
pub struct ChanFreqColumn<'a> {
    table: &'a Table,
    channels_reference: FrequencyReference<'a>,
    centre_reference: FrequencyReference<'a>,
}

#[derive(Clone, Copy)]
enum BorrowedCodes<'a> {
    Int32(&'a ArrayD<i32>),
    UInt32(&'a ArrayD<u32>),
    Int64(&'a ArrayD<i64>),
}

impl<'a> BorrowedCodes<'a> {
    fn from_value(value: &'a Value) -> Option<Self> {
        match value {
            Value::Array(ArrayValue::Int32(values)) => Some(Self::Int32(values)),
            Value::Array(ArrayValue::UInt32(values)) => Some(Self::UInt32(values)),
            Value::Array(ArrayValue::Int64(values)) => Some(Self::Int64(values)),
            _ => None,
        }
    }

    fn len(self) -> usize {
        match self {
            Self::Int32(values) => values.len(),
            Self::UInt32(values) => values.len(),
            Self::Int64(values) => values.len(),
        }
    }

    fn all_fit_i32(self) -> bool {
        match self {
            Self::Int32(_) => true,
            Self::UInt32(values) => values.iter().all(|&v| i32::try_from(v).is_ok()),
            Self::Int64(values) => values.iter().all(|&v| i32::try_from(v).is_ok()),
        }
    }

    fn position(self, code: i32) -> Option<usize> {
        match self {
            Self::Int32(values) => values.iter().position(|&v| v == code),
            Self::UInt32(values) => values
                .iter()
                .position(|&v| i32::try_from(v).ok() == Some(code)),
            Self::Int64(values) => values
                .iter()
                .position(|&v| i32::try_from(v).ok() == Some(code)),
        }
    }

    fn has_negative(self) -> bool {
        match self {
            Self::Int32(values) => values.iter().any(|&v| v < 0),
            Self::UInt32(_) => false,
            Self::Int64(values) => values.iter().any(|&v| v < 0),
        }
    }

    fn max(self) -> Option<i32> {
        let mut result: Option<i32> = None;
        let mut visit = |v: i32| {
            result = Some(result.map_or(v, |m| m.max(v)));
        };
        match self {
            Self::Int32(values) => values.iter().copied().for_each(visit),
            Self::UInt32(values) => {
                for &v in values.iter() {
                    visit(i32::try_from(v).ok()?);
                }
            }
            Self::Int64(values) => {
                for &v in values.iter() {
                    visit(i32::try_from(v).ok()?);
                }
            }
        }
        result
    }
}

enum BorrowedRef<'a> {
    Fixed(&'a str),
    VariableString(&'a str),
    VariableInt {
        ref_column: &'a str,
        tab_ref_types: Option<&'a ArrayD<String>>,
        tab_ref_codes: Option<BorrowedCodes<'a>>,
    },
    Incomplete,
}

enum FrequencyReference<'a> {
    Missing,
    Invalid(String),
    WrongMeasureType(&'a str),
    Present {
        info: &'a RecordValue,
        refer: BorrowedRef<'a>,
    },
}

struct VisitedColumn<'a> {
    name: &'a str,
    prev: Option<&'a VisitedColumn<'a>>,
}

impl VisitedColumn<'_> {
    fn contains(&self, name: &str) -> bool {
        self.name == name || self.prev.is_some_and(|prev| prev.contains(name))
    }
}

impl<'a> FrequencyReference<'a> {
    fn read(table: &'a Table, column: &str) -> Self {
        let Some(info_value) = table
            .column_keywords(column)
            .and_then(|keywords| keywords.get("MEASINFO"))
        else {
            return Self::Missing;
        };
        let Value::Record(info) = info_value else {
            return Self::Invalid(invalid_measinfo(column, "expected record"));
        };
        let Some(Value::Scalar(ScalarValue::String(measure_type))) = info.get("type") else {
            return Self::Invalid(invalid_measinfo(column, "missing or non-string 'type'"));
        };
        if !measure_type.eq_ignore_ascii_case("frequency") {
            return Self::WrongMeasureType(measure_type.as_str());
        }
        let fixed_ref = match info.get("Ref") {
            None => None,
            Some(Value::Scalar(ScalarValue::String(refer))) => Some(refer.as_str()),
            Some(_) => return Self::Invalid(invalid_measinfo(column, "'Ref' must be a string")),
        };
        let refer = match info.get("VarRefCol") {
            Some(Value::Scalar(ScalarValue::String(ref_column))) => {
                match read_var_ref(table, column, info, ref_column.as_str()) {
                    Ok(refer) => refer,
                    Err(message) => return Self::Invalid(message),
                }
            }
            Some(_) => {
                return Self::Invalid(invalid_measinfo(column, "'VarRefCol' must be a string"));
            }
            None => match fixed_ref {
                Some(refer) => BorrowedRef::Fixed(refer),
                // casacore gives a frequency measure with no Ref its code-zero
                // default (REST); it does not consult MEAS_FREQ_REF here.
                None => BorrowedRef::Incomplete,
            },
        };
        Self::Present { info, refer }
    }

    fn or<'b>(&'b self, other: &'b Self) -> &'b Self {
        if matches!(self, Self::Missing) {
            other
        } else {
            self
        }
    }
}

fn read_var_ref<'a>(
    table: &Table,
    column: &str,
    info: &'a RecordValue,
    ref_column: &'a str,
) -> Result<BorrowedRef<'a>, String> {
    match (info.get("TabRefTypes"), info.get("TabRefCodes")) {
        (Some(types_value), Some(codes_value)) => {
            let Value::Array(ArrayValue::String(types)) = types_value else {
                return Err(invalid_measinfo(
                    column,
                    "'TabRefTypes' must be a string array",
                ));
            };
            let Some(codes) = BorrowedCodes::from_value(codes_value) else {
                return Err(invalid_measinfo(
                    column,
                    "'TabRefCodes' must be an integer array",
                ));
            };
            if types.is_empty() || types.len() != codes.len() {
                return Err(invalid_measinfo(
                    column,
                    "'TabRefTypes' and 'TabRefCodes' must be non-empty and equal length",
                ));
            }
            if !codes.all_fit_i32() {
                return Err(invalid_measinfo(
                    column,
                    "'TabRefCodes' entry exceeds Int32 range",
                ));
            }
            check_scalar_column(table, column, ref_column, &[PrimitiveType::Int32])?;
            Ok(BorrowedRef::VariableInt {
                ref_column,
                tab_ref_types: Some(types),
                tab_ref_codes: Some(codes),
            })
        }
        (None, None) => match check_scalar_column(
            table,
            column,
            ref_column,
            &[PrimitiveType::Int32, PrimitiveType::String],
        )? {
            Some(PrimitiveType::Int32) => Ok(BorrowedRef::VariableInt {
                ref_column,
                tab_ref_types: None,
                tab_ref_codes: None,
            }),
            // Match TableMeasDesc::reconstruct when schema metadata is absent.
            Some(PrimitiveType::String) | None => Ok(BorrowedRef::VariableString(ref_column)),
            Some(_) => unreachable!("checked Int32 or String"),
        },
        _ => Err(invalid_measinfo(
            column,
            "'TabRefTypes' and 'TabRefCodes' must appear together",
        )),
    }
}

fn check_scalar_column(
    table: &Table,
    meas_column: &str,
    target_column: &str,
    expected: &[PrimitiveType],
) -> Result<Option<PrimitiveType>, String> {
    let Some(schema) = table.schema() else {
        return Ok(None);
    };
    let Some(col) = schema.column(target_column) else {
        return Err(invalid_measinfo(
            meas_column,
            &format!("column '{target_column}' not found"),
        ));
    };
    if *col.column_type() != ColumnType::Scalar {
        return Err(invalid_measinfo(
            meas_column,
            &format!("column '{target_column}' must be scalar"),
        ));
    }
    let data_type = col.data_type();
    if !data_type.is_some_and(|dt| expected.contains(&dt)) {
        return Err(invalid_measinfo(
            meas_column,
            &format!("column '{target_column}' has invalid data type {data_type:?}"),
        ));
    }
    Ok(data_type)
}

impl<'a> ChanFreqColumn<'a> {
    /// Create a channel frequency column accessor over the SPECTRAL_WINDOW subtable.
    pub fn new(table: &'a Table) -> Self {
        let channels_reference = FrequencyReference::read(table, "CHAN_FREQ");
        let centre_reference = FrequencyReference::read(table, "REF_FREQUENCY");
        Self {
            table,
            channels_reference,
            centre_reference,
        }
    }

    /// Read channel frequencies as [`MFrequency`] values for a spectral window row.
    ///
    /// Uses the MEAS_FREQ_REF column to determine the reference frame.
    pub fn get_frequencies(&self, row: usize) -> MsResult<Vec<MFrequency>> {
        let refer = self.frequency_reference(row)?;
        let arr = get_array(self.table, row, "CHAN_FREQ")?;

        match arr {
            ArrayValue::Float64(a) => Ok(a.iter().map(|&hz| MFrequency::new(hz, refer)).collect()),
            other => Err(MsError::ColumnTypeMismatch {
                column: "CHAN_FREQ".to_string(),
                table: "SPECTRAL_WINDOW".to_string(),
                expected: "Float64 array".to_string(),
                found: format!("{:?}", other.primitive_type()),
            }),
        }
    }

    /// Read the reference frequency as an [`MFrequency`], converting column
    /// units to Hz and resolving same-frame offsets.
    ///
    /// # Errors
    ///
    /// Returns an error if the measure metadata, units, or offset chain are
    /// invalid, or if a cross-frame offset cannot be resolved without a frame.
    pub fn get_ref_frequency(&self, row: usize) -> MsResult<MFrequency> {
        read_ref_frequency_measure(
            self.table,
            &self.centre_reference,
            &self.channels_reference,
            row,
        )?
        .resolve_offset(&MeasFrame::new())
    }

    /// Read `REF_FREQUENCY` for `row` with its declared units converted to Hz,
    /// its per-row reference frame, and any fixed (`RefOffMsr`) or variable
    /// (`RefOffCol`) offset chain preserved without mutating across rows.
    ///
    /// Note: CASA 6.7.6.14's `ScalarMeasColumn` shares a reference handle across
    /// rows when a variable-offset column has integer references, so multi-row
    /// `msmetadata.reffreq()` calls can leak the last row's offset frame onto
    /// earlier rows (#3323). This reader always resolves each row independently.
    ///
    /// # Errors
    ///
    /// Returns an error if `MEASINFO`, `QuantumUnits`, or any fixed or variable
    /// offset descriptor is malformed, cyclic, or unreadable.
    pub fn ref_frequency_measure(table: &Table, row: usize) -> MsResult<MetadataFrequency> {
        let centre_reference = FrequencyReference::read(table, "REF_FREQUENCY");
        if matches!(centre_reference, FrequencyReference::Missing) {
            let channels_reference = FrequencyReference::read(table, "CHAN_FREQ");
            return read_ref_frequency_measure(table, &centre_reference, &channels_reference, row);
        }
        read_ref_frequency_measure(table, &centre_reference, &FrequencyReference::Missing, row)
    }

    /// Resolve the row's frequency frame using its table-specific measure
    /// reference mapping, including codes inferred by casacore for old tables.
    /// Without measure metadata, use the standard `MEAS_FREQ_REF` codes.
    ///
    /// # Errors
    ///
    /// The reference column or its measure mapping is invalid or unreadable.
    pub fn frequency_reference(&self, row: usize) -> MsResult<FrequencyRef> {
        resolve_reference(
            self.table,
            row,
            self.channels_reference.or(&self.centre_reference),
            "CHAN_FREQ",
        )
    }

    /// The visibility frame for a channel column whose frequency measure
    /// descriptor lacks a reference. CASA's visibility iterator reads the
    /// measurement-frame column in that case, while the measure accessor's
    /// default remains REST.
    pub fn visibility_frequency_reference(&self, row: usize) -> MsResult<FrequencyRef> {
        if matches!(
            self.channels_reference.or(&self.centre_reference),
            FrequencyReference::Present {
                refer: BorrowedRef::Incomplete,
                ..
            }
        ) {
            let code = get_i32(self.table, row, "MEAS_FREQ_REF")?;
            FrequencyRef::from_casacore_code(code)
                .ok_or_else(|| invalid_code("MEAS_FREQ_REF", code))
        } else {
            self.frequency_reference(row)
        }
    }

    /// Resolve the reference-frequency column's frame, which can be distinct
    /// from the channel-frequency column's frame.
    ///
    /// # Errors
    ///
    /// The reference column or its measure mapping is invalid or unreadable.
    pub fn reference_frequency_reference(&self, row: usize) -> MsResult<FrequencyRef> {
        resolve_reference(
            self.table,
            row,
            self.centre_reference.or(&self.channels_reference),
            "REF_FREQUENCY",
        )
    }
}

fn read_ref_frequency_measure(
    table: &Table,
    centre_reference: &FrequencyReference<'_>,
    channels_reference: &FrequencyReference<'_>,
    row: usize,
) -> MsResult<MetadataFrequency> {
    let effective = centre_reference.or(channels_reference);
    let refer = resolve_reference(table, row, effective, "REF_FREQUENCY")?;
    // Require QuantumUnits when REF_FREQUENCY carries MEASINFO (matching
    // CASA's ScalarQuantColumn/MVFrequency); keep Hz fallback for legacy tables.
    let require_units = matches!(centre_reference, FrequencyReference::Present { .. });
    let unit = read_frequency_unit(table, "REF_FREQUENCY", require_units, true)?;
    let raw = get_f64(table, row, "REF_FREQUENCY")?;
    let hz = frequency_value_hz(raw, unit, "REF_FREQUENCY")?;
    let offset = match centre_reference {
        FrequencyReference::Present { info, .. } => {
            let visited = VisitedColumn {
                name: "REF_FREQUENCY",
                prev: None,
            };
            read_frequency_offset(table, info, row, "REF_FREQUENCY", &visited, 0)?
        }
        _ => None,
    };
    Ok(MetadataFrequency {
        frequency: MFrequency::new(hz, refer),
        offset,
    })
}

fn read_frequency_column_row(
    table: &Table,
    column: &str,
    row: usize,
    visited: &VisitedColumn<'_>,
    depth: usize,
) -> MsResult<MetadataFrequency> {
    if depth > MAX_OFFSET_DEPTH {
        return Err(MsError::InvalidInput(
            "frequency offsets are too deeply nested".to_string(),
        ));
    }
    let reference = FrequencyReference::read(table, column);
    if matches!(reference, FrequencyReference::Missing) {
        return Err(table_storage_error(invalid_measinfo(
            column,
            "missing MEASINFO",
        )));
    }
    let refer = resolve_reference(table, row, &reference, column)?;
    let unit = read_frequency_unit(table, column, true, false)?;
    let raw = get_f64(table, row, column)?;
    let hz = frequency_value_hz(raw, unit, column)?;
    let offset = match reference {
        FrequencyReference::Present { info, .. } => {
            read_frequency_offset(table, info, row, column, visited, depth)?
        }
        _ => None,
    };
    Ok(MetadataFrequency {
        frequency: MFrequency::new(hz, refer),
        offset,
    })
}

fn read_frequency_offset(
    table: &Table,
    info: &RecordValue,
    row: usize,
    column: &str,
    visited: &VisitedColumn<'_>,
    depth: usize,
) -> MsResult<Option<Box<MetadataFrequency>>> {
    if depth > MAX_OFFSET_DEPTH {
        return Err(MsError::InvalidInput(
            "frequency offsets are too deeply nested".to_string(),
        ));
    }
    let fixed = match info.get("RefOffMsr") {
        None => None,
        Some(Value::Record(offset)) => Some(offset),
        Some(_) => {
            return Err(table_storage_error(invalid_measinfo(
                column,
                "'RefOffMsr' must be a record",
            )));
        }
    };
    let per_element = match info.get("RefOffvarPerArr") {
        None => None,
        Some(Value::Scalar(ScalarValue::Bool(value))) => Some(*value),
        Some(_) => {
            return Err(table_storage_error(invalid_measinfo(
                column,
                "'RefOffvarPerArr' must be a bool",
            )));
        }
    };
    match info.get("RefOffCol") {
        None => fixed
            .map(|offset| parse_frequency_offset_record(offset, depth + 1).map(Box::new))
            .transpose(),
        Some(Value::Scalar(ScalarValue::String(offset_column))) => {
            // TableMeasOffsetDesc validates RefOffMsr even when RefOffCol takes
            // precedence in ScalarMeasColumn.
            if let Some(offset) = fixed {
                let _ = parse_frequency_offset_record(offset, depth + 1)?;
            }
            if per_element == Some(true) {
                return Err(MsError::InvalidInput(format!(
                    "offset column '{offset_column}' for SPECTRAL_WINDOW.{column} must be a scalar measure column"
                )));
            }
            if visited.contains(offset_column) {
                return Err(MsError::InvalidInput(format!(
                    "cyclic frequency offset column '{offset_column}' for SPECTRAL_WINDOW.{column}"
                )));
            }
            check_scalar_column(table, column, offset_column, &[PrimitiveType::Float64])
                .map_err(table_storage_error)?;
            let next_visited = VisitedColumn {
                name: offset_column.as_str(),
                prev: Some(visited),
            };
            read_frequency_column_row(table, offset_column, row, &next_visited, depth + 1)
                .map(|offset| Some(Box::new(offset)))
        }
        Some(_) => Err(table_storage_error(invalid_measinfo(
            column,
            "'RefOffCol' must be a string",
        ))),
    }
}

fn parse_frequency_offset_record(
    record: &RecordValue,
    depth: usize,
) -> MsResult<MetadataFrequency> {
    if depth > MAX_OFFSET_DEPTH {
        return Err(MsError::InvalidInput(
            "frequency offsets are too deeply nested".to_string(),
        ));
    }
    let Some(Value::Scalar(ScalarValue::String(kind))) = record.get("type") else {
        return Err(MsError::InvalidInput(
            "frequency offset missing or non-string field 'type'".to_string(),
        ));
    };
    if !kind.eq_ignore_ascii_case("frequency") {
        return Err(MsError::InvalidInput(format!(
            "expected frequency offset type 'frequency', got '{kind}'"
        )));
    }
    let Some(Value::Scalar(ScalarValue::String(refer))) = record.get("refer") else {
        return Err(MsError::InvalidInput(
            "frequency offset missing or non-string field 'refer'".to_string(),
        ));
    };
    let refer: FrequencyRef = refer.parse()?;
    let Some(Value::Record(m0)) = record.get("m0") else {
        return Err(MsError::InvalidInput(
            "frequency offset missing or non-record field 'm0'".to_string(),
        ));
    };
    if matches!(record.get("m1"), Some(Value::Record(_))) {
        return Err(MsError::InvalidInput(
            "frequency offset takes only one quantity".to_string(),
        ));
    }
    let value = match m0.get("value") {
        Some(Value::Scalar(ScalarValue::Float64(v))) => *v,
        Some(Value::Scalar(ScalarValue::Float32(v))) => f64::from(*v),
        Some(Value::Scalar(ScalarValue::Int32(v))) => f64::from(*v),
        _ => {
            return Err(MsError::InvalidInput(
                "frequency offset m0 missing numeric scalar 'value'".to_string(),
            ));
        }
    };
    let Some(Value::Scalar(ScalarValue::String(unit))) = m0.get("unit") else {
        return Err(MsError::InvalidInput(
            "frequency offset m0 missing or non-string 'unit'".to_string(),
        ));
    };
    let hz = frequency_value_hz(value, unit, "RefOffMsr")?;
    let offset = match record.get("offset") {
        Some(Value::Record(nested)) => {
            Some(Box::new(parse_frequency_offset_record(nested, depth + 1)?))
        }
        Some(_) => {
            return Err(MsError::InvalidInput(
                "frequency offset field 'offset' must be a record".to_string(),
            ));
        }
        None => None,
    };
    Ok(MetadataFrequency {
        frequency: MFrequency::new(hz, refer),
        offset,
    })
}

fn read_frequency_unit<'a>(
    table: &'a Table,
    column: &str,
    require_present: bool,
    require_single: bool,
) -> MsResult<&'a str> {
    let Some(units) = table
        .column_keywords(column)
        .and_then(|keywords| keywords.get("QuantumUnits"))
    else {
        return if require_present {
            Err(MsError::InvalidInput(format!(
                "missing QuantumUnits for SPECTRAL_WINDOW.{column}"
            )))
        } else {
            Ok("Hz")
        };
    };
    match units {
        Value::Scalar(ScalarValue::String(unit)) => Ok(unit.as_str()),
        Value::Array(ArrayValue::String(values)) => {
            if require_single && values.len() > 1 {
                return Err(MsError::InvalidInput(format!(
                    "SPECTRAL_WINDOW.{column} has {} QuantumUnits, expected 1",
                    values.len()
                )));
            }
            values.iter().next().map(String::as_str).ok_or_else(|| {
                MsError::InvalidInput(format!("empty QuantumUnits for SPECTRAL_WINDOW.{column}"))
            })
        }
        _ => Err(MsError::InvalidInput(format!(
            "invalid QuantumUnits for SPECTRAL_WINDOW.{column}"
        ))),
    }
}

fn frequency_value_hz(value: f64, unit: &str, column: &str) -> MsResult<f64> {
    match unit {
        "Hz" => return Ok(value),
        "kHz" => return Ok(value * 1.0e3),
        "MHz" => return Ok(value * 1.0e6),
        "GHz" => return Ok(value * 1.0e9),
        _ => {}
    }
    let parsed = casacore_unit(unit)
        .map_err(|error| MsError::InvalidInput(format!("SPECTRAL_WINDOW.{column}: {error}")))?;
    frequency_hz(&Quantity::with_unit(value, parsed)).ok_or_else(|| {
        MsError::InvalidInput(format!(
            "SPECTRAL_WINDOW.{column}: unit '{unit}' is not compatible with frequency"
        ))
    })
}

fn resolve_reference(
    table: &Table,
    row: usize,
    reference: &FrequencyReference<'_>,
    column: &str,
) -> MsResult<FrequencyRef> {
    match reference {
        FrequencyReference::Invalid(message) => Err(table_storage_error(message.clone())),
        FrequencyReference::WrongMeasureType(found) => Err(MsError::ColumnTypeMismatch {
            column: column.to_string(),
            table: "SPECTRAL_WINDOW".to_string(),
            expected: "frequency measure".to_string(),
            found: (*found).to_string(),
        }),
        FrequencyReference::Present {
            refer: BorrowedRef::Incomplete,
            ..
        } => Ok(FrequencyRef::REST),
        FrequencyReference::Present {
            refer: BorrowedRef::Fixed(refer),
            ..
        } => Ok(refer.parse()?),
        FrequencyReference::Present {
            refer: BorrowedRef::VariableString(ref_column),
            ..
        } => Ok(get_string(table, row, ref_column)?.parse()?),
        FrequencyReference::Present {
            refer:
                BorrowedRef::VariableInt {
                    ref_column,
                    tab_ref_types,
                    tab_ref_codes,
                },
            ..
        } => {
            let code = get_i32(table, row, ref_column)?;
            match (tab_ref_types, tab_ref_codes) {
                (Some(types), Some(codes)) => resolve_borrowed_frequency_code(types, *codes, code)
                    .ok_or_else(|| invalid_code(ref_column, code)),
                _ => FrequencyRef::from_casacore_code(code)
                    .ok_or_else(|| invalid_code(ref_column, code)),
            }
        }
        FrequencyReference::Missing => {
            let code = get_i32(table, row, "MEAS_FREQ_REF")?;
            FrequencyRef::from_casacore_code(code)
                .ok_or_else(|| invalid_code("MEAS_FREQ_REF", code))
        }
    }
}

fn resolve_borrowed_frequency_code(
    types: &ArrayD<String>,
    codes: BorrowedCodes<'_>,
    code: i32,
) -> Option<FrequencyRef> {
    if types.len() != codes.len() || types.is_empty() {
        return None;
    }
    if let Some(index) = codes.position(code) {
        let name = types.iter().nth(index)?;
        let frame: FrequencyRef = name.parse().ok()?;
        return (frame.as_str() == name).then_some(frame);
    }
    if codes.has_negative() {
        return None;
    }
    let mut max_code = codes.max()?;
    for frame in FrequencyRef::ALL
        .into_iter()
        .chain(std::iter::once(FrequencyRef::Undefined))
    {
        if !types.iter().any(|name| name == frame.as_str()) {
            max_code = max_code.checked_add(1)?;
            if max_code == code {
                return Some(frame);
            }
        }
    }
    None
}

fn invalid_measinfo(column: &str, detail: &str) -> String {
    format!("invalid MEASINFO for SPECTRAL_WINDOW.{column}: {detail}")
}

fn table_storage_error(message: String) -> MsError {
    MsError::Table(casa_tables::TableError::Storage(message))
}

fn invalid_code(column: &str, code: i32) -> MsError {
    MsError::InvalidMeasureCode {
        table: "SPECTRAL_WINDOW".to_string(),
        column: column.to_string(),
        code,
    }
}

#[cfg(test)]
#[path = "frequency_columns_tests.rs"]
mod tests;
