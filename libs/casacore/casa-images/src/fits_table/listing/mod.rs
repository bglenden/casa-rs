// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read-only FITS listings for `ms.listfits`.

mod samples;

use std::ffi::CStr;
use std::fmt::Write;

use casa_core::ScalarValue;
use fitsio::sys;

use super::{
    FitsTableError, OpenFile, Reader, Result,
    cards::{Card, Header},
    fits_status, path_to_cstring,
};

const MAX_FITS_NAXIS: i64 = 999;

/// A message in a FITS listing. Callers supply their own log sink.
#[derive(std::fmt::Debug, PartialEq, Eq)]
pub enum FitsListingMessage {
    /// HDU headers and samples.
    Info(String),
    /// HDU types, dimensions and column descriptions.
    Debug(String),
    /// Recoverable read diagnostics.
    Warning(String),
    /// Traversal stopped because the input cannot be read.
    Error(String),
}

use FitsListingMessage::{Debug, Error, Info, Warning};

/// List a FITS file's HDU headers and a bounded preview of their data.
///
/// The listing samples the first two random groups, the first 60 pixels of
/// each axis of a 2-D image, and the first five rows and 20 columns of each
/// table. Read errors are part of the listing, including when the file cannot
/// be opened. The input file is opened read-only and is never converted.
pub fn list_fits(path: &CStr) -> Vec<FitsListingMessage> {
    let mut messages = vec![Info(format!("read fitsfile={}", path.to_string_lossy()))];
    let file = match OpenFile::open(path) {
        Ok(file) => file,
        Err(error) => {
            messages.push(Error(format!("Open file error! {error}")));
            messages.push(Warning("Error opening FITS input.".into()));
            messages.push(Error("Too many errors.  Processing terminated.".into()));
            return messages;
        }
    };
    messages.push(Debug("FitsInput object created ok.".into()));
    match visit_hdus(file.as_ptr(), &mut messages) {
        Ok(()) => messages.push(Info("finish processing of Header-Data Units.".into())),
        Err(error) => {
            messages.push(Warning(format!("Bad Record encountered: {error}")));
            messages.push(Error("Too many errors.  Processing terminated.".into()));
        }
    }
    messages
}

/// Validate that `path` exists as a regular file and list its FITS HDUs.
///
/// # Errors
/// Returns an error if `path` is empty, missing, not a readable file, or contains NUL bytes.
pub fn list_fits_path(path: &std::path::Path) -> Result<Vec<FitsListingMessage>> {
    if path.as_os_str().is_empty() || !path.is_file() {
        return Err(FitsTableError::Fits(format!(
            "fits file not found - please verify the name ({})",
            path.display()
        )));
    }
    let c_path = path_to_cstring(path)?;
    Ok(list_fits(&c_path))
}

fn visit_hdus(ptr: *mut sys::fitsfile, messages: &mut Vec<FitsListingMessage>) -> Result<()> {
    for index in 1..=i32::MAX {
        let (mut kind, mut status) = (0, 0);
        // SAFETY: The FITS handle is live and the outputs are writable.
        unsafe { sys::ffmahd(ptr, index, &mut kind, &mut status) };
        if status == sys::END_OF_FILE as i32 {
            break;
        }
        fits_status(status)?;
        let mut reader = Reader {
            ptr,
            ascii_table: kind as u32 == sys::ASCII_TBL,
            heap: 0..0,
        };
        list_hdu(&mut reader, index == 1, messages)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum HduKind {
    PrimaryArray,
    PrimaryGroup,
    PrimaryTable,
    ImageExtension,
    BinaryTable,
    AsciiTable,
    UnknownExtension,
}

impl HduKind {
    fn from_header(header: &Header, primary: bool) -> Self {
        if primary {
            return match (
                integer(header, "NAXIS"),
                integer(header, "NAXIS1"),
                integer(header, "NAXIS2"),
            ) {
                (2, 777777701, 0) => Self::PrimaryTable,
                (1.., 0, _) => Self::PrimaryGroup,
                _ => Self::PrimaryArray,
            };
        }
        match header.text("XTENSION").map(str::trim_end) {
            Some("IMAGE") => Self::ImageExtension,
            Some("BINTABLE" | "A3DTABLE") => Self::BinaryTable,
            Some("TABLE") => Self::AsciiTable,
            _ => Self::UnknownExtension,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::PrimaryArray => "Primary Array HDU",
            Self::PrimaryGroup => "Primary Group HDU",
            Self::PrimaryTable => "Primary Table HDU",
            Self::ImageExtension => "Image Extension HDU",
            Self::BinaryTable => "Binary Table HDU",
            Self::AsciiTable => "Ascii Table HDU",
            Self::UnknownExtension => "Unknown Extension HDU",
        }
    }
}

fn list_hdu(
    reader: &mut Reader,
    primary: bool,
    messages: &mut Vec<FitsListingMessage>,
) -> Result<()> {
    let mut display = String::new();
    let header = Header::visit_listing(reader, |raw, card| display_card(&mut display, raw, card))?;
    let kind = HduKind::from_header(&header, primary);
    let bitpix = header.number("BITPIX").unwrap_or(0.0) as i32;
    let data_type = match bitpix {
        8 => "BYTE",
        16 => "SHORT",
        32 => "LONG",
        -32 => "FLOAT",
        -64 => "DOUBLE",
        _ => {
            if primary {
                messages.push(Warning("Error reading initial record -- exiting.".into()));
            }
            return Err(FitsTableError::Fits("Invalid value of BITPIX".into()));
        }
    };
    let name = kind.name();
    messages.push(Info(format!("{name} ------>>>")));
    if !matches!(kind, HduKind::UnknownExtension) {
        let naxis = integer(&header, "NAXIS");
        if naxis > MAX_FITS_NAXIS {
            return Err(FitsTableError::Fits("Invalid value of NAXIS".into()));
        }
        let axes = (1..=naxis)
            .map(|axis| integer(&header, &format!("NAXIS{axis}")))
            .collect::<Vec<_>>();
        let bytes = data_size(&header, &axes, kind, bitpix);
        let described_axes = match kind {
            HduKind::PrimaryGroup => &axes[axes.len().min(1)..],
            HduKind::PrimaryTable => &[],
            _ => &axes[..],
        };
        messages.push(Debug(format!(
            "Data type   {data_type}\nData size   {bytes}\nDimensions  {}",
            described_axes.len()
        )));
        for (axis, size) in described_axes.iter().enumerate() {
            messages.push(Debug(format!("Axis {} size {size}", axis + 1)));
        }
        display.push_str("END\n");
        messages.push(Info(display));
        match kind {
            HduKind::PrimaryArray | HduKind::ImageExtension => {
                samples::image(reader, &axes, messages)?
            }
            HduKind::PrimaryGroup => samples::groups(reader, &header, &axes, messages)?,
            HduKind::BinaryTable | HduKind::AsciiTable => {
                samples::table(reader, &header, &axes, bytes, messages)?
            }
            HduKind::PrimaryTable => {}
            HduKind::UnknownExtension => unreachable!("handled above"),
        }
    }
    messages.push(Info(format!("<<<------ {name}")));
    Ok(())
}

fn data_size(header: &Header, axes: &[i64], kind: HduKind, bitpix: i32) -> u64 {
    let axes = if matches!(kind, HduKind::PrimaryGroup) {
        &axes[axes.len().min(1)..]
    } else {
        axes
    };
    let count = axes.first().map_or(0, |_| {
        axes.iter()
            .fold(1u64, |n, &axis| n.saturating_mul(axis as u64))
    });
    let parameters = integer(header, "PCOUNT") as u64;
    let groups = header.number("GCOUNT").unwrap_or(1.0).max(0.0) as u64;
    count
        .saturating_add(parameters)
        .saturating_mul(groups)
        .saturating_mul(u64::from(bitpix.unsigned_abs() / 8))
}

fn integer(header: &Header, key: &str) -> i64 {
    header
        .int64(key)
        .unwrap_or_else(|| header.number(key).unwrap_or(0.0) as i64)
        .max(0)
}

fn display_card(out: &mut String, raw: &str, card: Option<&Card>) {
    let Some(Card {
        name,
        scalar: Some(value),
        comment,
        exact_int: _,
    }) = card
    else {
        let _ = writeln!(out, "{}", if raw.is_empty() { "        " } else { raw });
        return;
    };
    let value = match value {
        ScalarValue::String(value) => format!("'{value:<8}'"),
        ScalarValue::Bool(value) => format!("{:>22}", if *value { "T" } else { "F" }),
        ScalarValue::Int32(value) => format!("{value:>22}"),
        ScalarValue::Float32(value) => format!("{:>22}", real(f64::from(*value))),
        ScalarValue::Float64(value) => format!("{:>22}", real(*value)),
        _ => unreachable!("the card parser only yields FITS header values"),
    };
    let _ = write!(out, "{name:<8}= {value}");
    if !comment.is_empty() {
        let _ = write!(out, " /{comment}");
    }
    out.push('\n');
}

// FITSReader uses the default six significant digits of a C++ stream.
pub(super) fn real(value: f64) -> String {
    if value.is_nan() {
        return if value.is_sign_negative() {
            "-nan"
        } else {
            "nan"
        }
        .into();
    }
    if !value.is_finite() {
        return value.to_string();
    }
    let scientific = format!("{value:.5e}");
    let (significand, exponent) = scientific.split_once('e').expect("scientific format");
    let exponent: i32 = exponent.parse().expect("formatted integer exponent");
    if !(-4..6).contains(&exponent) {
        format!("{}e{exponent:+03}", trim_decimal(significand))
    } else {
        let decimals = (5 - exponent) as usize;
        trim_decimal(&format!("{value:.decimals$}")).into()
    }
}

fn trim_decimal(text: &str) -> &str {
    text.split_once('.')
        .map_or(text, |_| text.trim_end_matches('0').trim_end_matches('.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fits_hdu(cards: &[&str], data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for card in cards.iter().copied().chain(std::iter::once("END")) {
            let bytes = card.as_bytes();
            assert!(bytes.len() <= 80);
            out.extend_from_slice(bytes);
            out.resize(out.len() + (80 - bytes.len()), b' ');
        }
        let header_pad = (2880 - (out.len() % 2880)) % 2880;
        out.resize(out.len() + header_pad, b' ');
        if !data.is_empty() {
            out.extend_from_slice(data);
            let data_pad = (2880 - (data.len() % 2880)) % 2880;
            out.resize(out.len() + data_pad, 0);
        }
        out
    }

    #[test]
    fn list_fits_path_rejects_empty_missing_and_directory() {
        assert!(list_fits_path(std::path::Path::new("")).is_err());
        let tmp = tempfile::tempdir().unwrap();
        assert!(list_fits_path(tmp.path()).is_err());
        assert!(list_fits_path(&tmp.path().join("missing.fits")).is_err());
    }

    #[test]
    fn list_fits_handles_zero_element_random_groups_without_overread() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("zero_data_groups.fits");
        let mut data = Vec::new();
        for value in [1.0_f32, 2.0, 3.0, 4.0] {
            data.extend_from_slice(&value.to_be_bytes());
        }
        let bytes = fits_hdu(
            &[
                "SIMPLE  =                    T",
                "BITPIX  =                  -32",
                "NAXIS   =                    1",
                "NAXIS1  =                    0",
                "GROUPS  =                    T",
                "PCOUNT  =                    2",
                "GCOUNT  =                    2",
            ],
            &data,
        );
        std::fs::write(&path, bytes).unwrap();
        let messages = list_fits_path(&path).unwrap();
        assert!(
            messages.iter().any(
                |m| matches!(m, Info(text) if text == "finish processing of Header-Data Units.")
            ),
            "expected clean finish, got: {messages:?}"
        );
        assert!(
            messages
                .iter()
                .any(|m| matches!(m, Info(text) if text.contains("Group 0 parms:  1 2\nGroup 0 data: ..."))),
            "expected empty group data line, got: {messages:?}"
        );
    }

    #[test]
    fn list_fits_rejects_corrupt_oom_table_and_bad_theap_cleanly() {
        let tmp = tempfile::tempdir().unwrap();
        let primary = fits_hdu(
            &[
                "SIMPLE  =                    T",
                "BITPIX  =                    8",
                "NAXIS   =                    0",
                "EXTEND  =                    T",
            ],
            &[],
        );

        // Corrupt huge PCOUNT + heap descriptor on tiny file.
        let bad_heap = tmp.path().join("list_bad_heap.fits");
        let mut bytes = primary.clone();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                    8",
                "NAXIS2  =                    1",
                "PCOUNT  =           8000000000",
                "GCOUNT  =                    1",
                "TFIELDS =                    1",
                "TTYPE1  = 'DATA    '",
                "TFORM1  = '1PD     '",
            ],
            &[0x3b, 0x9a, 0xca, 0x00, 0, 0, 0, 0],
        ));
        std::fs::write(&bad_heap, bytes).unwrap();
        let messages = list_fits_path(&bad_heap).unwrap();
        assert!(messages.iter().any(|m| matches!(m, Error(_))));

        // Corrupt THEAP < main_bytes.
        let bad_theap = tmp.path().join("list_bad_theap.fits");
        let mut bytes = primary.clone();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                    8",
                "NAXIS2  =                    2",
                "PCOUNT  =                    8",
                "GCOUNT  =                    1",
                "TFIELDS =                    1",
                "TTYPE1  = 'DATA    '",
                "TFORM1  = '1PE     '",
                "THEAP   =                    4",
            ],
            &[0u8; 24],
        ));
        std::fs::write(&bad_theap, bytes).unwrap();
        let messages = list_fits_path(&bad_theap).unwrap();
        assert!(
            messages
                .iter()
                .any(|m| matches!(m, Warning(t) if t.contains("THEAP"))),
            "expected THEAP warning, got: {messages:?}"
        );

        // Corrupt huge fixed column on tiny file (probed EOF without OOM).
        let huge_fixed = tmp.path().join("list_huge_fixed.fits");
        let mut bytes = primary.clone();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =           8000000000",
                "NAXIS2  =                    1",
                "PCOUNT  =                    0",
                "GCOUNT  =                    1",
                "TFIELDS =                    1",
                "TTYPE1  = 'BIG     '",
                "TFORM1  = '1000000000D'",
            ],
            &[],
        ));
        std::fs::write(&huge_fixed, bytes).unwrap();
        let messages = list_fits_path(&huge_fixed).unwrap();
        assert!(messages.iter().any(|m| matches!(m, Error(_))));

        // Leading-space ASCII TFORM lists cleanly.
        let ascii = tmp.path().join("list_ascii_space.fits");
        let mut bytes = primary.clone();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'TABLE   '",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                    8",
                "NAXIS2  =                    1",
                "PCOUNT  =                    0",
                "GCOUNT  =                    1",
                "TFIELDS =                    2",
                "TFORM1  = ' A4     '",
                "TFORM2  = ' I4     '",
                "TBCOL1  =                    1",
                "TBCOL2  =                    5",
            ],
            b"ok    12",
        ));
        std::fs::write(&ascii, bytes).unwrap();
        let messages = list_fits_path(&ascii).unwrap();
        assert!(
            messages
                .iter()
                .any(|m| matches!(m, Info(t) if t == "finish processing of Header-Data Units.")),
            "expected clean finish, got: {messages:?}"
        );

        // Valid tiled compressed image (ZIMAGE=T with 1PB heap) lists cleanly.
        let tiled = tmp.path().join("list_tiled.fits");
        let mut tiled_data = Vec::new();
        for row in 0..4u32 {
            tiled_data.extend_from_slice(&3u32.to_be_bytes());
            tiled_data.extend_from_slice(&(3 * row).to_be_bytes());
        }
        for row in 0..4i16 {
            tiled_data.extend_from_slice(&(2 * row).to_be_bytes());
            tiled_data.push(25);
        }
        let mut bytes = primary;
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                    8",
                "NAXIS2  =                    4",
                "PCOUNT  =                   12",
                "GCOUNT  =                    1",
                "TFIELDS =                    1",
                "TTYPE1  = 'COMPRESSED_DATA'",
                "TFORM1  = '1PB(3)  '",
                "ZIMAGE  =                    T",
                "ZBITPIX =                   16",
                "ZNAXIS  =                    2",
                "ZNAXIS1 =                    2",
                "ZNAXIS2 =                    4",
                "ZTILE1  =                    2",
                "ZTILE2  =                    1",
                "ZCMPTYPE= 'RICE_1  '",
                "ZNAME1  = 'BLOCKSIZE'",
                "ZVAL1   =                   32",
                "ZNAME2  = 'BYTEPIX '",
                "ZVAL2   =                    2",
            ],
            &tiled_data,
        ));
        std::fs::write(&tiled, bytes).unwrap();
        let messages = list_fits_path(&tiled).unwrap();
        assert!(
            messages
                .iter()
                .any(|m| matches!(m, Info(t) if t == "finish processing of Header-Data Units.")),
            "expected clean finish for tiled image, got: {messages:?}"
        );
    }
}
