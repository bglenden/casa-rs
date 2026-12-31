// SPDX-License-Identifier: LGPL-3.0-or-later

use std::ffi::c_char;
use std::fmt::{Display, Write};
use std::ops::Range;

use fitsio::sys;

use super::{Column, Header, Reader, Result, fits_status, invalid_column, probe_extent, try_vec};
use crate::fits_table::listing::real;

impl Column {
    pub(in crate::fits_table) fn describe_listing(
        fits: &mut Reader,
        header: &Header,
        number: i32,
    ) -> Result<Self> {
        let column = Self::describe_for(fits, header, number, true)?;
        let scale = header.number(&format!("TSCAL{number}")).unwrap_or(1.0);
        let zero = header.number(&format!("TZERO{number}")).unwrap_or(0.0);
        if scale != 1.0 || zero != 0.0 {
            let mut status = 0;
            // SAFETY: The table cursor has exclusive use of the open handle.
            // CASA shows the stored fields before scaling. Leave unscaled
            // columns alone because CFITSIO presents tiled images as images
            // for scaling even though the on-disk columns remain readable.
            unsafe { sys::fftscl(fits.ptr, number, 1.0, 0.0, &mut status) };
            fits_status(status)?;
        }
        Ok(column)
    }

    pub(in crate::fits_table) fn listing_description(&self, header: &Header, out: &mut String) {
        let number = self.number;
        let unit = header.text(&format!("TUNIT{number}")).unwrap_or("");
        let (repeat, kind) = if self.heap {
            (1, "VADESC")
        } else {
            (
                self.repeat,
                match self.code {
                    sys::TLOGICAL => "LOGICAL",
                    sys::TBIT => "BIT",
                    sys::TSTRING => "CHAR",
                    sys::TBYTE => "BYTE",
                    sys::TSHORT => "SHORT",
                    sys::TLONG | sys::TINT => "LONG",
                    sys::TLONGLONG => "LONGLONG",
                    sys::TFLOAT => "FLOAT",
                    sys::TDOUBLE => "DOUBLE",
                    sys::TCOMPLEX => "COMPLEX",
                    sys::TDBLCOMPLEX => "DCOMPLEX",
                    _ => "UNKNOWN",
                },
            )
        };
        let _ = writeln!(
            out,
            "Col {}: {repeat} {kind} {} {unit}",
            number - 1,
            self.name
        );
    }

    pub(in crate::fits_table) fn listing_cell(
        &self,
        fits: &mut Reader,
        row: i64,
        row_offset: i64,
        heap: &Range<i64>,
        out: &mut String,
    ) -> Result<()> {
        let (len, value_offset) = if self.heap {
            let (len, offset, value_offset) = self.validated_heap(fits, row, heap)?;
            let _ = write!(out, "[{len},{offset}]  VA: ");
            (len, value_offset)
        } else {
            let disk_bytes = if fits.ascii_table {
                self.ascii_width
            } else {
                self.value_bytes(self.repeat)?
            };
            let cell_end = row_offset
                .checked_add(disk_bytes)
                .ok_or_else(|| invalid_column(&self.name, "row offset out of bounds"))?;
            if disk_bytes > 0 {
                probe_extent(fits.ptr, cell_end)?;
            }
            (self.repeat, row_offset)
        };
        if len == 0 {
            return Ok(());
        }
        match self.code {
            sys::TSTRING => {
                // The string readers trim spaces. The listing shows the
                // stored bytes up to the first NUL, as casacore does.
                let count = i64::try_from(len)
                    .map_err(|_| invalid_column(&self.name, "column length out of bounds"))?;
                let mut bytes = try_vec::<u8>(len)?;
                let mut status = 0;
                // SAFETY: This HDU-relative offset is within the table row or
                // its validated heap, and bytes holds the requested length.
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
                out.push_str(&String::from_utf8_lossy(visible));
            }
            sys::TBIT => self.listing_bits(fits, row, len, out)?,
            sys::TLOGICAL => self.listing_logicals(fits, row, len, out)?,
            sys::TBYTE => join(out, self.numbers::<u8>(fits, row, len, sys::TBYTE)?),
            sys::TSHORT => join(out, self.numbers::<i16>(fits, row, len, sys::TSHORT)?),
            sys::TLONG | sys::TINT => join(out, self.numbers::<i32>(fits, row, len, sys::TINT)?),
            sys::TLONGLONG => join(out, self.numbers::<i64>(fits, row, len, sys::TLONGLONG)?),
            sys::TFLOAT | sys::TDOUBLE => {
                let values = self.numbers::<f64>(fits, row, len, sys::TDOUBLE)?;
                join(out, values.into_iter().map(real));
            }
            sys::TCOMPLEX | sys::TDBLCOMPLEX => {
                let values = self.numbers::<[f64; 2]>(fits, row, len, sys::TDBLCOMPLEX)?;
                join(
                    out,
                    values
                        .into_iter()
                        .map(|[re, im]| format!("({},{})", real(re), real(im))),
                );
            }
            _ => return Err(invalid_column(&self.name, "field type cannot be listed")),
        }
        if !self.heap {
            out.push(' ');
        }
        Ok(())
    }

    pub(in crate::fits_table) fn listing_row_bytes(
        &self,
        header: &Header,
        ascii: bool,
    ) -> Result<i64> {
        if ascii {
            return Ok(self.ascii_width);
        }
        self.binary_row_bytes(header)
    }

    fn listing_bits(
        &self,
        fits: &mut Reader,
        row: i64,
        len: usize,
        out: &mut String,
    ) -> Result<()> {
        let bits = self.logical_bytes(fits, row, len)?;
        if self.heap {
            join(
                out,
                bits.into_iter()
                    .enumerate()
                    .map(|(index, bit)| u8::from(bit != 0) << (7 - index % 8)),
            );
        } else {
            out.extend(bits.into_iter().map(|bit| if bit == 1 { '1' } else { '0' }));
        }
        Ok(())
    }

    fn listing_logicals(
        &self,
        fits: &mut Reader,
        row: i64,
        len: usize,
        out: &mut String,
    ) -> Result<()> {
        let count = i64::try_from(len)
            .map_err(|_| invalid_column(&self.name, "column length out of bounds"))?;
        let mut values: Vec<c_char> = try_vec(len)?;
        let mut undefined: Vec<c_char> = try_vec(len)?;
        let (mut any_null, mut status) = (0, 0);
        // SAFETY: Each output buffer can hold len values. CFITSIO records
        // undefined values separately so they retain their displayed type.
        unsafe {
            sys::ffgcfl(
                fits.ptr,
                self.number,
                row,
                1,
                count,
                values.as_mut_ptr(),
                undefined.as_mut_ptr(),
                &mut any_null,
                &mut status,
            );
        }
        fits_status(status)?;
        join(
            out,
            values.into_iter().zip(undefined).map(|pair| match pair {
                (1, 0) => "True",
                (0, 0) => "False",
                _ => "Undefined",
            }),
        );
        Ok(())
    }
}

fn join(out: &mut String, values: impl IntoIterator<Item = impl Display>) {
    for (index, value) in values.into_iter().enumerate() {
        if index != 0 {
            out.push_str(", ");
        }
        let _ = write!(out, "{value}");
    }
}
