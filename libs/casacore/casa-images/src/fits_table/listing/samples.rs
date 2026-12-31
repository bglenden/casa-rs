// SPDX-License-Identifier: LGPL-3.0-or-later

use std::ffi::c_long;
use std::fmt::Write;

use fitsio::sys;

use super::{Debug, Error, FitsListingMessage, Info, integer, real};
use crate::fits_table::{
    FitsTableError, Reader, Result, cards::Header, column::Column, fits_status, table_heap,
};

pub(super) fn image(
    reader: &mut Reader,
    axes: &[i64],
    messages: &mut Vec<FitsListingMessage>,
) -> Result<()> {
    let pixels = axes
        .iter()
        .copied()
        .reduce(i64::saturating_mul)
        .unwrap_or(0);
    if pixels > 0 {
        let mut pixel = 0.0;
        let (mut any_null, mut status) = (0, 0);
        // SAFETY: Read one pixel into pixel to validate the declared image
        // extent without loading the full image.
        unsafe {
            sys::ffgpvd(
                reader.ptr,
                1,
                pixels,
                1,
                0.0,
                &mut pixel,
                &mut any_null,
                &mut status,
            )
        };
        if status != 0 {
            messages.push(Error("Error occured during construction process".into()));
            return Ok(());
        }
    }
    let &[width, height] = axes else {
        return Ok(());
    };
    let axis0 = c_long::try_from(width)
        .map_err(|_| FitsTableError::Fits("FITS image axis is too large".into()))?;
    let axis1 = c_long::try_from(height)
        .map_err(|_| FitsTableError::Fits("FITS image axis is too large".into()))?;
    let width = width.min(60) as usize;
    let height = height.min(60) as usize;
    if width == 0 || height == 0 {
        return Ok(());
    }
    let mut pixels = vec![0.0; width * height];
    let mut start = [1, 1];
    let mut end = [width as c_long, height as c_long];
    let mut step = [1, 1];
    let (mut any_null, mut status) = (0, 0);
    // SAFETY: Two-axis vectors describe the explicitly bounded subset;
    // pixels has an f64 for each requested position.
    unsafe {
        sys::ffgsvd(
            reader.ptr,
            1,
            2,
            [axis0, axis1].as_mut_ptr(),
            start.as_mut_ptr(),
            end.as_mut_ptr(),
            step.as_mut_ptr(),
            0.0,
            pixels.as_mut_ptr(),
            &mut any_null,
            &mut status,
        );
    }
    fits_status(status)?;
    let mut display = String::new();
    for x in 0..width {
        for y in 0..height {
            let _ = writeln!(display, "({x},{y}) = {}", real(pixels[y * width + x]));
        }
    }
    messages.push(Info(display));
    Ok(())
}

pub(super) fn groups(
    reader: &mut Reader,
    header: &Header,
    axes: &[i64],
    messages: &mut Vec<FitsListingMessage>,
) -> Result<()> {
    let group_count = integer(header, "GCOUNT");
    let parameter_count = c_long::try_from(integer(header, "PCOUNT"))
        .map_err(|_| FitsTableError::Fits("FITS PCOUNT is too large".into()))?;
    let len = axes
        .get(1..)
        .unwrap_or_default()
        .iter()
        .copied()
        .reduce(i64::saturating_mul)
        .unwrap_or(0)
        .min(18);
    let mut display =
        format!("{group_count} groups total, display first 6 elements of the first 2 groups\n");
    for group in 1..=group_count.min(2) as c_long {
        let _ = write!(display, "Group {} parms: ", group - 1);
        group_parameters(reader, header, group, parameter_count, &mut display)?;
        let _ = write!(display, "\nGroup {} data: ", group - 1);
        if len > 0 {
            let mut data = [0.0; 18];
            let (mut any_null, mut status) = (0, 0);
            // SAFETY: len is bounded by data and only an existing group is read.
            unsafe {
                sys::ffgpvd(
                    reader.ptr,
                    group,
                    1,
                    len,
                    0.0,
                    data.as_mut_ptr(),
                    &mut any_null,
                    &mut status,
                )
            };
            fits_status(status)?;
            for &value in &data[..len as usize] {
                let _ = write!(display, " {}", real(value));
            }
        }
        display.push_str("... \n");
    }
    messages.push(Info(display));
    Ok(())
}

fn group_parameters(
    reader: &mut Reader,
    header: &Header,
    group: c_long,
    count: c_long,
    display: &mut String,
) -> Result<()> {
    let mut values = [0.0; 64];
    for start in (1..=count).step_by(values.len()) {
        let len = (count - start + 1).min(values.len() as c_long);
        let mut status = 0;
        // SAFETY: len is bounded by the buffer and the group's parameter count.
        unsafe {
            sys::ffggpd(
                reader.ptr,
                group,
                start,
                len,
                values.as_mut_ptr(),
                &mut status,
            )
        };
        fits_status(status)?;
        for (index, &raw) in (start..).zip(&values[..len as usize]) {
            let scale = header.number(&format!("PSCAL{index}")).unwrap_or(1.0);
            let zero = header.number(&format!("PZERO{index}")).unwrap_or(0.0);
            let _ = write!(display, " {}", real(raw * scale + zero));
        }
    }
    Ok(())
}

pub(super) fn table(
    reader: &mut Reader,
    header: &Header,
    axes: &[i64],
    bytes: u64,
    messages: &mut Vec<FitsListingMessage>,
) -> Result<()> {
    let rows = axes.get(1).copied().unwrap_or(0);
    let (mut ncols, mut status) = (0, 0);
    // SAFETY: `reader.ptr` is live with exclusive use and outputs are writable.
    unsafe { sys::ffgncl(reader.ptr, &mut ncols, &mut status) };
    fits_status(status)?;
    let columns = i64::from(ncols.max(0));
    let row_size = axes.first().copied().unwrap_or(0);
    let main_bytes = row_size
        .checked_mul(rows)
        .ok_or_else(|| FitsTableError::Fits("FITS table is too large".into()))?;
    let end =
        i64::try_from(bytes).map_err(|_| FitsTableError::Fits("FITS table is too large".into()))?;
    let heap = table_heap(header, main_bytes, end)?;
    messages.push(Info(format!(
        "{rows} rows, {columns} cols, {bytes} bytes total\n"
    )));
    let mut description = String::from("\nTable Data\n");
    let mut displayed = Vec::new();
    let mut next_offset = 0i64;
    for index in 1..=ncols {
        let column = Column::describe_listing(reader, header, index)?;
        column.listing_description(header, &mut description);
        if index <= 20 {
            let offset = if reader.ascii_table {
                integer(header, &format!("TBCOL{index}"))
                    .checked_sub(1)
                    .unwrap_or(-1)
            } else {
                next_offset
            };
            let row_bytes = column.listing_row_bytes(header, reader.ascii_table)?;
            next_offset = offset.checked_add(row_bytes).ok_or_else(|| {
                FitsTableError::Fits("FITS column extends beyond the table row".into())
            })?;
            if offset < 0 || row_bytes < 0 || next_offset > row_size {
                return Err(FitsTableError::Fits(
                    "FITS column extends beyond the table row".into(),
                ));
            }
            displayed.push((column, offset));
        }
    }
    messages.push(Debug(description));
    messages.push(Info("the first 20 cols of the first 5 rows:\n".into()));
    let mut preview = String::new();
    for row in 1..=rows.min(5) {
        let _ = write!(preview, "{}: | ", row - 1);
        for (index, (column, offset)) in displayed.iter().enumerate() {
            if index > 0 {
                preview.push_str("| ");
            }
            let data_offset = (row - 1)
                .checked_mul(row_size)
                .and_then(|base| base.checked_add(*offset))
                .ok_or_else(|| FitsTableError::Fits("FITS table offset out of bounds".into()))?;
            column.listing_cell(reader, row, data_offset, &heap, &mut preview)?;
        }
        preview.push_str(if columns > 20 { "| ...\n" } else { "|\n" });
    }
    if !preview.is_empty() {
        messages.push(Info(preview));
    }
    Ok(())
}
