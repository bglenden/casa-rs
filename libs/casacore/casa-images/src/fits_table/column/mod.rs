// SPDX-License-Identifier: LGPL-3.0-or-later

use std::ffi::{CStr, c_char};
use std::ops::Range;
use std::ptr;

use casa_core::{ArrayValue, PrimitiveType, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnOptions, ColumnSchema};
use fitsio::sys;
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use num_complex::{Complex32, Complex64};

use super::{FitsTableError, Reader, Result, cards::Header, fits_status, probe_extent, try_vec};

mod listing;

pub(super) struct Column {
    pub name: String,
    number: i32,
    code: u32,
    repeat: usize,
    ascii_width: i64,
    primitive: PrimitiveType,
    promoted: bool,
    heap: bool,
    shape: Option<Vec<usize>>,
    row_shape: Option<usize>,
    text_start: Option<i64>,
}

impl Column {
    pub fn read(fits: &mut Reader, header: &Header, row_size: i64) -> Result<Vec<Self>> {
        let (mut ncols, mut status) = (0, 0);
        // SAFETY: Ptr has exclusive use and ncols/status are writable.
        unsafe { sys::ffgncl(fits.ptr, &mut ncols, &mut status) };
        fits_status(status)?;
        let mut cols = Vec::new();
        let mut first_byte = 1_i64;
        for number in 1..=ncols {
            let mut column = Self::describe_for(fits, header, number, false)?;
            if fits.ascii_table {
                let tbcol = header.int64(&format!("TBCOL{number}")).unwrap_or(0);
                let offset = tbcol.checked_sub(1).unwrap_or(-1);
                let end = offset.checked_add(column.ascii_width).ok_or_else(|| {
                    invalid_column(&column.name, "FITS column extends beyond the table row")
                })?;
                if offset < 0 || end > row_size {
                    return Err(invalid_column(
                        &column.name,
                        "FITS column extends beyond the table row",
                    ));
                }
            } else {
                if column.code == sys::TSTRING && !column.heap {
                    column.text_start = Some(first_byte);
                }
                first_byte = first_byte
                    .checked_add(column.binary_row_bytes(header)?)
                    .ok_or_else(|| invalid_column(&column.name, "row width out of bounds"))?;
                if first_byte - 1 > row_size {
                    return Err(invalid_column(
                        &column.name,
                        "FITS column extends beyond the table row",
                    ));
                }
            }
            cols.push(column);
        }
        let row_shapes = cols
            .iter()
            .enumerate()
            .filter_map(|(i, col)| {
                if col.primitive != PrimitiveType::String {
                    return None;
                }
                let digits = col.name.strip_prefix("TDIM")?;
                let refers_to = parse_ascii_usize(digits)?.checked_sub(1)?;
                (refers_to < cols.len()).then_some((refers_to, i))
            })
            .collect::<Vec<_>>();
        for (target, shaping) in row_shapes {
            cols[target].row_shape = Some(shaping);
        }
        Ok(cols)
    }

    fn describe_for(
        fits: &mut Reader,
        header: &Header,
        number: i32,
        listing: bool,
    ) -> Result<Self> {
        let (mut code, mut repeat, mut width, mut status) = (0, 0, 0, 0);
        // SAFETY: Ptr has exclusive use and all outputs are writable.
        unsafe {
            sys::ffgtclll(
                fits.ptr,
                number,
                &mut code,
                &mut repeat,
                &mut width,
                &mut status,
            )
        };
        fits_status(status)?;
        let heap = code < 0;
        // CFITSIO may narrow an ASCII I field by its width. FITSTabular
        // exposes every ASCII I as Int, F/E as Float, and D as Double.
        let code = if fits.ascii_table {
            match header
                .text(&format!("TFORM{number}"))
                .and_then(|form| form.trim_start().as_bytes().first())
                .map(u8::to_ascii_uppercase)
            {
                Some(b'I') => sys::TINT,
                Some(b'F' | b'E') => sys::TFLOAT,
                Some(b'D') => sys::TDOUBLE,
                _ => code.unsigned_abs(),
            }
        } else {
            code.unsigned_abs()
        };
        let name = header
            .text(&format!("TTYPE{number}"))
            .unwrap_or("")
            .to_owned();
        if fits.ascii_table && width < 0 {
            return Err(invalid_column(&name, "invalid ASCII field width"));
        }
        let repeat = usize::try_from(if code == sys::TSTRING && fits.ascii_table {
            width
        } else {
            repeat
        })
        .map_err(|_| invalid_column(&name, "invalid column length"))?;
        use PrimitiveType::*;
        let mut primitive = match code {
            sys::TBIT | sys::TLOGICAL => Bool,
            sys::TBYTE => UInt8,
            sys::TSHORT => Int16,
            sys::TLONG | sys::TINT => Int32,
            sys::TLONGLONG if listing => Int64,
            sys::TFLOAT => Float32,
            sys::TDOUBLE => Float64,
            sys::TCOMPLEX => Complex32,
            sys::TDBLCOMPLEX => Complex64,
            sys::TSTRING => String,
            _ => {
                return Err(invalid_column(
                    &name,
                    &format!("unsupported FITS field type {code}"),
                ));
            }
        };
        let promoted = !listing
            && matches!(primitive, UInt8 | Int16 | Int32)
            && (header.number(&format!("TSCAL{number}")).unwrap_or(1.0) != 1.0
                || header.number(&format!("TZERO{number}")).unwrap_or(0.0) != 0.0);
        if promoted {
            primitive = Float64;
        }
        let shape = if listing || heap || primitive == String {
            None
        } else if let Some(spec) = header.text(&format!("TDIM{number}")) {
            let shape = parse_shape(spec)?;
            if checked_product(&shape)? != repeat {
                return Err(invalid_column(
                    &name,
                    "TDIM product differs from the column length",
                ));
            }
            (shape != [1]).then_some(shape)
        } else if repeat != 1 {
            Some(vec![repeat])
        } else {
            None
        };
        Ok(Self {
            name,
            number,
            code,
            repeat,
            ascii_width: if fits.ascii_table { width } else { 0 },
            primitive,
            promoted,
            heap,
            shape,
            row_shape: None,
            text_start: None,
        })
    }

    fn binary_row_bytes(&self, header: &Header) -> Result<i64> {
        if self.heap {
            let format = header.text(&format!("TFORM{}", self.number)).unwrap_or("");
            let descriptor_bytes = if format.bytes().any(|b| b.eq_ignore_ascii_case(&b'Q')) {
                16_i64
            } else {
                8_i64
            };
            i64::try_from(self.repeat)
                .ok()
                .and_then(|repeat| repeat.checked_mul(descriptor_bytes))
                .ok_or_else(|| invalid_column(&self.name, "row width out of bounds"))
        } else {
            self.value_bytes(self.repeat)
        }
    }

    fn value_bytes(&self, len: usize) -> Result<i64> {
        let overflow = || invalid_column(&self.name, "column byte length out of bounds");
        let length = i64::try_from(len).map_err(|_| overflow())?;
        Ok(match self.code {
            sys::TBIT => i64::try_from(len.div_ceil(8)).map_err(|_| overflow())?,
            sys::TLOGICAL | sys::TSTRING | sys::TBYTE => length,
            sys::TSHORT => length.checked_mul(2).ok_or_else(overflow)?,
            sys::TLONG | sys::TINT | sys::TFLOAT => length.checked_mul(4).ok_or_else(overflow)?,
            sys::TLONGLONG | sys::TDOUBLE | sys::TCOMPLEX => {
                length.checked_mul(8).ok_or_else(overflow)?
            }
            sys::TDBLCOMPLEX => length.checked_mul(16).ok_or_else(overflow)?,
            _ => return Err(invalid_column(&self.name, "field type cannot be listed")),
        })
    }

    fn variable(&self) -> bool {
        self.row_shape.is_some() || (self.heap && self.primitive != PrimitiveType::String)
    }

    pub fn schema(&self) -> Result<ColumnSchema> {
        if self.variable() {
            Ok(ColumnSchema::array_variable(
                &self.name,
                self.primitive,
                None,
            ))
        } else if let Some(shape) = &self.shape {
            Ok(
                ColumnSchema::array_fixed(&self.name, self.primitive, shape.clone()).with_options(
                    ColumnOptions {
                        direct: true,
                        undefined: false,
                    },
                )?,
            )
        } else {
            Ok(ColumnSchema::scalar(&self.name, self.primitive))
        }
    }

    pub fn keywords(&self, header: &Header) -> RecordValue {
        let mut keys = RecordValue::default();
        for (suffix, key) in [("TUNIT", "UNIT"), ("TDISP", "DISP")] {
            if let Some(value) = header
                .text(&format!("{suffix}{}", self.number))
                .filter(|value| !value.is_empty())
            {
                keys.upsert(key, Value::Scalar(ScalarValue::String(value.to_owned())));
            }
        }
        if !self.promoted
            && !self.heap
            && matches!(self.code, sys::TBYTE | sys::TSHORT | sys::TINT | sys::TLONG)
            && let Some(value @ ScalarValue::Int32(_)) =
                header.value(&format!("TNULL{}", self.number))
        {
            keys.upsert("NULL", Value::Scalar(value.clone()));
        }
        keys
    }

    pub fn value(&self, fits: &mut Reader, cols: &[Self], row: i64) -> Result<Value> {
        if self.primitive == PrimitiveType::String {
            return Ok(Value::Scalar(ScalarValue::String(self.text(fits, row)?)));
        }
        let available = self.row_length(fits, row)?;
        let row_shape = self
            .row_shape
            .map(|shape| cols[shape].text(fits, row))
            .transpose()?
            .map(|shape| parse_shape(&shape))
            .transpose()?;
        let heap_shape =
            (self.heap && self.primitive != PrimitiveType::String).then_some([available]);
        let shape = row_shape
            .as_deref()
            .or(self.shape.as_deref())
            .or(heap_shape.as_ref().map(|s| s.as_slice()));
        let len = shape.map_or(Ok(1), checked_product)?;
        if len > available && self.primitive != PrimitiveType::String {
            return Err(invalid_column(
                &self.name,
                "row TDIM exceeds the available FITS values",
            ));
        }
        macro_rules! value {
            ($variant:ident, $vec:expr) => {{
                let mut values = $vec;
                if let Some(shape) = shape {
                    let array = ArrayD::from_shape_vec(IxDyn(shape).f(), values)
                        .map_err(|error| invalid_column(&self.name, &error.to_string()))?;
                    Value::Array(ArrayValue::$variant(array))
                } else {
                    Value::Scalar(ScalarValue::$variant(
                        values
                            .pop()
                            .ok_or_else(|| invalid_column(&self.name, "missing scalar"))?,
                    ))
                }
            }};
        }
        Ok(match self.primitive {
            PrimitiveType::Bool => value!(Bool, self.logical(fits, row, len)?),
            PrimitiveType::UInt8 => value!(UInt8, self.numbers::<u8>(fits, row, len, sys::TBYTE)?),
            PrimitiveType::Int16 => {
                value!(Int16, self.numbers::<i16>(fits, row, len, sys::TSHORT)?)
            }
            PrimitiveType::Int32 => value!(Int32, self.numbers::<i32>(fits, row, len, sys::TINT)?),
            PrimitiveType::Float32 => {
                value!(Float32, self.numbers::<f32>(fits, row, len, sys::TFLOAT)?)
            }
            PrimitiveType::Float64 => {
                value!(Float64, self.numbers::<f64>(fits, row, len, sys::TDOUBLE)?)
            }
            PrimitiveType::Complex32 => value!(
                Complex32,
                self.numbers::<[f32; 2]>(fits, row, len, sys::TCOMPLEX)?
                    .into_iter()
                    .map(|[re, im]| Complex32::new(re, im))
                    .collect::<Vec<_>>()
            ),
            PrimitiveType::Complex64 => value!(
                Complex64,
                self.numbers::<[f64; 2]>(fits, row, len, sys::TDBLCOMPLEX)?
                    .into_iter()
                    .map(|[re, im]| Complex64::new(re, im))
                    .collect::<Vec<_>>()
            ),
            _ => unreachable!("FITS description constrains the primitive type"),
        })
    }

    fn row_length(&self, fits: &mut Reader, row: i64) -> Result<usize> {
        if !self.heap {
            return Ok(self.repeat);
        }
        let heap = fits.heap.clone();
        self.validated_heap(fits, row, &heap).map(|(len, _, _)| len)
    }

    fn validated_heap(
        &self,
        fits: &mut Reader,
        row: i64,
        heap: &Range<i64>,
    ) -> Result<(usize, i64, i64)> {
        let (len, offset) = self.descriptor(fits, row)?;
        let out_of_bounds =
            || invalid_column(&self.name, "descriptor extends beyond the FITS heap");
        if offset < 0 || heap.start > heap.end {
            return Err(out_of_bounds());
        }
        let byte_len = self.value_bytes(len)?;
        let value_offset = heap.start.checked_add(offset).ok_or_else(out_of_bounds)?;
        let cell_end = value_offset
            .checked_add(byte_len)
            .ok_or_else(out_of_bounds)?;
        if cell_end > heap.end {
            return Err(out_of_bounds());
        }
        if byte_len > 0 {
            probe_extent(fits.ptr, cell_end)?;
        }
        Ok((len, offset, value_offset))
    }

    fn descriptor(&self, fits: &mut Reader, row: i64) -> Result<(usize, i64)> {
        let (mut len, mut offset, mut status) = (0, 0, 0);
        // SAFETY: The cursor is on this binary table and the outputs are writable.
        unsafe {
            sys::ffgdesll(
                fits.ptr,
                self.number,
                row,
                &mut len,
                &mut offset,
                &mut status,
            )
        };
        fits_status(status)?;
        usize::try_from(len)
            .map(|len| (len, offset))
            .map_err(|_| invalid_column(&self.name, "invalid heap descriptor length"))
    }

    fn numbers<T: Default + Clone>(
        &self,
        fits: &mut Reader,
        row: i64,
        len: usize,
        read_as: u32,
    ) -> Result<Vec<T>> {
        let count = i64::try_from(len)
            .map_err(|_| invalid_column(&self.name, "column length out of bounds"))?;
        let (mut any_null, mut status) = (0, 0);
        let mut buffer = try_vec::<T>(len)?;
        if len > 0 {
            // SAFETY: The call sites supply a C-compatible T with exactly the
            // layout specified by read_as (a pair of floats for complex).
            // The buffer is writable for all len elements; NULL nulval keeps
            // FITS null sentinels instead of substituting an arbitrary value.
            unsafe {
                sys::ffgcv(
                    fits.ptr,
                    read_as as i32,
                    self.number,
                    row,
                    1,
                    count,
                    ptr::null_mut(),
                    buffer.as_mut_ptr().cast(),
                    &mut any_null,
                    &mut status,
                );
            }
            fits_status(status)?;
        }
        Ok(buffer)
    }

    fn logical(&self, fits: &mut Reader, row: i64, len: usize) -> Result<Vec<bool>> {
        Ok(self
            .logical_bytes(fits, row, len)?
            .into_iter()
            .map(|value| value == 1)
            .collect())
    }

    fn logical_bytes(&self, fits: &mut Reader, row: i64, len: usize) -> Result<Vec<c_char>> {
        let count = i64::try_from(len)
            .map_err(|_| invalid_column(&self.name, "column length out of bounds"))?;
        let mut data: Vec<c_char> = try_vec(len)?;
        let mut status = 0;
        if len > 0 {
            // SAFETY: Both CFITSIO calls write len C chars; the live buffer
            // and current table cursor stay exclusively borrowed.
            unsafe {
                if self.code == sys::TBIT {
                    sys::ffgcx(
                        fits.ptr,
                        self.number,
                        row,
                        1,
                        count,
                        data.as_mut_ptr(),
                        &mut status,
                    );
                } else {
                    sys::ffgcl(
                        fits.ptr,
                        self.number,
                        row,
                        1,
                        count,
                        data.as_mut_ptr(),
                        &mut status,
                    );
                }
            }
            fits_status(status)?;
        }
        Ok(data)
    }

    fn text(&self, fits: &mut Reader, row: i64) -> Result<String> {
        if self.heap {
            // Read variable-length strings directly via ffgextn after validating
            // heap bounds: CFITSIO's ffgcvs/ffgcls2 overflows its 28,800-byte
            // stack buffer on -TSTRING cells wider than DBUFFSIZE.
            let heap = fits.heap.clone();
            let (width, _, value_offset) = self.validated_heap(fits, row, &heap)?;
            if width == 0 {
                return Ok(String::new());
            }
            let count = i64::try_from(width)
                .map_err(|_| invalid_column(&self.name, "text width out of bounds"))?;
            let mut bytes = try_vec::<u8>(width)?;
            let mut status = 0;
            // SAFETY: value_offset..value_offset+count is within the validated
            // and probed FITS heap, and bytes holds `width` writable bytes.
            unsafe {
                sys::ffgextn(
                    fits.ptr,
                    value_offset,
                    count,
                    bytes.as_mut_ptr().cast(),
                    &mut status,
                );
            }
            fits_status(status)?;
            let visible = bytes.split(|&byte| byte == 0).next().unwrap_or_default();
            return Ok(String::from_utf8_lossy(visible)
                .trim_end_matches(' ')
                .to_owned());
        }
        let width = self.repeat;
        if width == 0 {
            return Ok(String::new());
        }
        let count = i64::try_from(width)
            .map_err(|_| invalid_column(&self.name, "text width out of bounds"))?;
        let len = width
            .checked_add(1)
            .ok_or_else(|| invalid_column(&self.name, "text width out of bounds"))?;
        let mut buffer = try_vec::<c_char>(len)?;
        let mut status = 0;
        if let Some(start) = self.text_start {
            // FITSTable takes the full character field. With TDIM or rAw,
            // ffgcvs would stop at the first substring and drop the rest.
            // SAFETY: start is the one-based field offset in this binary
            // row. The buffer holds width bytes and a trailing zero.
            unsafe {
                sys::ffgtbb(
                    fits.ptr,
                    row,
                    start,
                    count,
                    buffer.as_mut_ptr().cast(),
                    &mut status,
                );
            }
        } else {
            let mut strings = [buffer.as_mut_ptr()];
            let mut any_null = 0;
            // SAFETY: one ASCII table string field plus a trailing terminator.
            unsafe {
                sys::ffgcvs(
                    fits.ptr,
                    self.number,
                    row,
                    1,
                    1,
                    ptr::null_mut(),
                    strings.as_mut_ptr(),
                    &mut any_null,
                    &mut status,
                );
            }
        }
        fits_status(status)?;
        // SAFETY: both paths leave a NUL terminator in the buffer.
        let s = unsafe { CStr::from_ptr(buffer.as_ptr()) }.to_string_lossy();
        Ok(s.trim_end_matches(' ').to_owned())
    }
}

fn invalid_column(name: &str, note: &str) -> FitsTableError {
    FitsTableError::Fits(format!("FITS column {name}: {note}"))
}

fn parse_ascii_usize(text: &str) -> Option<usize> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn parse_shape(text: &str) -> Result<Vec<usize>> {
    let bad = || FitsTableError::Fits(format!("invalid FITS TDIM '{text}'"));
    text.trim()
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(bad)?
        .split(',')
        .map(|dim| parse_ascii_usize(dim.trim()).ok_or_else(bad))
        .collect()
}

fn checked_product(shape: &[usize]) -> Result<usize> {
    shape
        .iter()
        .try_fold(1_usize, |size, axis| size.checked_mul(*axis))
        .ok_or_else(|| FitsTableError::Fits("FITS TDIM product is too large".into()))
}
