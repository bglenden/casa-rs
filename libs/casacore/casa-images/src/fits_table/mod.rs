// SPDX-License-Identifier: LGPL-3.0-or-later
//! Convert binary or ASCII FITS extensions to native casacore tables.

mod cards;
mod column;
pub mod listing;

use std::ffi::{CStr, CString};
use std::ops::Range;
use std::path::Path;
use std::ptr::{self, NonNull};

use casa_core::{RecordField, RecordValue, Value};
use casa_tables::{Table, TableSchema};
use fitsio::sys;

use cards::Header;
use column::Column;

const INVALID_HDU: &str =
    "The indicated FITS file does not have a valid binary table at HDU requested";
const MAX_ZERO_WIDTH_ROWS: usize = 1_000_000;

/// Failure to read a FITS table or represent it in a casacore table.
#[derive(Debug, thiserror::Error)]
pub enum FitsTableError {
    /// FITS data could not be read.
    #[error("{0}")]
    Fits(String),
    /// The derived table schema is not valid.
    #[error(transparent)]
    Schema(#[from] casa_tables::SchemaError),
    /// A converted table row violates the schema.
    #[error(transparent)]
    Table(#[from] casa_tables::TableError),
}

type Result<T> = std::result::Result<T, FitsTableError>;

fn fits_status(status: i32) -> Result<()> {
    fitsio::errors::check_status(status).map_err(|error| FitsTableError::Fits(error.to_string()))
}

// CFITSIO's ffdkopn opens literal OS byte paths without interpreting `[...]`
// extended-filename syntax or requiring UTF-8 filenames.
struct OpenFile(NonNull<sys::fitsfile>);

impl OpenFile {
    fn open(path: &CStr) -> Result<Self> {
        if path.is_empty() {
            return Err(FitsTableError::Fits("No filename was specified".into()));
        }
        let (mut ptr, mut status) = (ptr::null_mut(), 0);
        // SAFETY: The filename is NUL-terminated. The output pointers are live.
        // A FITS filename is a literal path, including any brackets in its name.
        unsafe { sys::ffdkopn(&mut ptr, path.as_ptr(), sys::READONLY as i32, &mut status) };
        fits_status(status)?;
        NonNull::new(ptr)
            .map(Self)
            .ok_or_else(|| FitsTableError::Fits("Missing FITS handle".into()))
    }

    fn as_ptr(&self) -> *mut sys::fitsfile {
        self.0.as_ptr()
    }
}

impl Drop for OpenFile {
    fn drop(&mut self) {
        let mut status = 0;
        // SAFETY: This is the exclusively owned handle from a successful open.
        unsafe { sys::ffclos(self.0.as_ptr(), &mut status) };
    }
}

fn path_to_cstring(path: &Path) -> Result<CString> {
    #[cfg(unix)]
    let bytes = {
        use std::os::unix::ffi::OsStrExt;
        path.as_os_str().as_bytes()
    };
    #[cfg(not(unix))]
    let bytes = path
        .to_str()
        .ok_or_else(|| FitsTableError::Fits("FITS path is not valid UTF-8".into()))?
        .as_bytes();
    CString::new(bytes).map_err(|_| FitsTableError::Fits("FITS path contains NUL byte".into()))
}

/// Probe the final byte of a declared HDU data extent before allocating memory.
fn probe_extent(ptr: *mut sys::fitsfile, end_byte: i64) -> Result<()> {
    if end_byte <= 0 {
        return Ok(());
    }
    let (mut headstart, mut datastart, mut dataend, mut status) = (0, 0, 0, 0);
    // SAFETY: `ptr` is a live HDU handle and all outputs are writable.
    unsafe {
        sys::ffghadll(
            ptr,
            &mut headstart,
            &mut datastart,
            &mut dataend,
            &mut status,
        );
    }
    fits_status(status)?;
    let last_pos = datastart
        .checked_add(end_byte - 1)
        .ok_or_else(|| FitsTableError::Fits("FITS data offset out of bounds".into()))?;
    // SAFETY: `REPORT_EOF` (0) checks EOF without zero-filling beyond the file end.
    unsafe { sys::ffmbyt(ptr, last_pos, 0, &mut status) };
    fits_status(status)
}

fn table_heap(header: &Header, main_bytes: i64, end_bytes: i64) -> Result<Range<i64>> {
    let heap_start = if header.value("THEAP").is_some() {
        let offset = header
            .int64("THEAP")
            .ok_or_else(|| FitsTableError::Fits("invalid FITS THEAP keyword".into()))?;
        if offset < main_bytes {
            return Err(FitsTableError::Fits(
                "FITS THEAP precedes the end of the main table".into(),
            ));
        }
        offset
    } else {
        main_bytes
    };
    Ok(heap_start..end_bytes)
}

fn try_vec<T: Default + Clone>(len: usize) -> Result<Vec<T>> {
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(len)
        .map_err(|_| FitsTableError::Fits("FITS cell allocation is too large".into()))?;
    buffer.resize(len, T::default());
    Ok(buffer)
}

/// Read the requested FITS table extension (the first extension is HDU 1).
///
/// Reads table values, units, display formats and null markers, FITS
/// keywords, and fixed or per-row array shapes. With `sdfits`, header
/// keywords except the reserved table-wide fields become constant
/// columns, and the TDIM pseudo-columns are consumed but not emitted.
pub fn read_fits_table(path: &Path, hdu: usize, sdfits: bool) -> Result<Table> {
    if hdu == 0 {
        return Err(FitsTableError::Fits(
            "whichHDU is not valid, must be >= 1".into(),
        ));
    }
    if std::fs::File::open(path).is_err() {
        return Err(FitsTableError::Fits(format!(
            "{} is not readable",
            path.display()
        )));
    }
    let invalid_hdu = || FitsTableError::Fits(INVALID_HDU.into());
    let c_path = path_to_cstring(path).map_err(|_| invalid_hdu())?;
    let file = OpenFile::open(&c_path).map_err(|_| invalid_hdu())?;
    let index = i32::try_from(hdu)
        .ok()
        .and_then(|index| index.checked_add(1))
        .ok_or_else(invalid_hdu)?;
    let ptr = file.as_ptr();
    let (mut kind, mut num_rows, mut status) = (0, 0, 0);
    // SAFETY: Ptr has exclusive use here and the output pointers are live.
    unsafe {
        sys::ffmahd(ptr, index, &mut kind, &mut status);
        sys::ffgnrwll(ptr, &mut num_rows, &mut status);
    }
    if status != 0 || (kind as u32 != sys::ASCII_TBL && kind as u32 != sys::BINARY_TBL) {
        return Err(invalid_hdu());
    }
    let rows_i64 = num_rows;
    let num_rows = usize::try_from(num_rows).map_err(|_| invalid_hdu())?;
    let mut fits = Reader {
        ptr,
        ascii_table: kind as u32 == sys::ASCII_TBL,
        heap: 0..0,
    };
    let header = Header::read(&mut fits)?;
    let row_size = header.int64("NAXIS1").unwrap_or(0);
    let pcount = header.int64("PCOUNT").unwrap_or(0);
    if row_size < 0 || pcount < 0 {
        return Err(FitsTableError::Fits("invalid FITS table dimensions".into()));
    }
    let main_bytes = row_size
        .checked_mul(rows_i64)
        .ok_or_else(|| FitsTableError::Fits("FITS table is too large".into()))?;
    let end_bytes = main_bytes
        .checked_add(pcount)
        .ok_or_else(|| FitsTableError::Fits("FITS table is too large".into()))?;
    fits.heap = table_heap(&header, main_bytes, end_bytes)?;
    let columns = Column::read(&mut fits, &header, row_size)?;
    if row_size == 0 && num_rows > MAX_ZERO_WIDTH_ROWS {
        return Err(FitsTableError::Fits(
            "zero-width FITS table exceeds row limit".into(),
        ));
    }
    probe_extent(fits.ptr, main_bytes)?;
    convert(&mut fits, &header, &columns, num_rows, sdfits)
}

struct Reader {
    ptr: *mut sys::fitsfile,
    ascii_table: bool,
    heap: Range<i64>,
}

fn convert(
    fits: &mut Reader,
    header: &Header,
    cols: &[Column],
    rows: usize,
    sdfits: bool,
) -> Result<Table> {
    let mut columns = Vec::new();
    let mut sources = Vec::new();
    let mut keywords = RecordValue::default();
    let mut constants = Vec::new();
    for col in cols {
        if !sdfits || !col.name.starts_with("TDIM") {
            columns.push(col.schema()?);
            sources.push(col);
        }
    }
    for card in header.keywords() {
        let Some(value) = &card.scalar else { continue };
        if sdfits && card.is_column() && !cols.iter().any(|column| column.name == card.name) {
            let schema = casa_tables::ColumnSchema::scalar(&card.name, value.primitive_type())
                .with_comment(&card.comment);
            let field = RecordField::new(&card.name, Value::Scalar(value.clone()));
            if let Some(pos) = constants
                .iter()
                .position(|existing: &RecordField| existing.name == card.name)
            {
                columns[sources.len() + pos] = schema;
                constants[pos] = field;
            } else {
                columns.push(schema);
                constants.push(field);
            }
        } else {
            keywords.upsert(&card.name, Value::Scalar(value.clone()));
        }
    }
    let mut table = Table::with_schema(TableSchema::new(columns)?);
    *table.keywords_mut() = keywords;
    for column in &sources {
        let keywords = column.keywords(header);
        if !keywords.fields().is_empty() {
            table.set_column_keywords(&column.name, keywords);
        }
    }
    for row in 1..=rows {
        let mut fields = Vec::with_capacity(sources.len() + constants.len());
        for column in &sources {
            fields.push(RecordField::new(
                &column.name,
                column.value(fits, cols, row as i64)?,
            ));
        }
        fields.extend(constants.iter().cloned());
        table.add_row(RecordValue::new(fields))?;
    }
    Ok(table)
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::ScalarValue;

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

    fn primary_hdu() -> Vec<u8> {
        fits_hdu(
            &[
                "SIMPLE  =                    T",
                "BITPIX  =                    8",
                "NAXIS   =                    0",
                "EXTEND  =                    T",
            ],
            &[],
        )
    }

    fn cell<'a>(table: &'a Table, column: &str, row: usize) -> &'a Value {
        table.rows().unwrap()[row].get(column).unwrap()
    }

    #[test]
    fn heap_string_wider_than_cfitsio_stack_buffer_reads_safely() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("long_heap_string.fits");
        let payload = format!("{}END   ", "A".repeat(40_000));
        let mut data = Vec::new();
        data.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        data.extend_from_slice(&0u32.to_be_bytes());
        data.extend_from_slice(payload.as_bytes());
        let pcount = format!("PCOUNT  = {:>20}", payload.len());
        let mut bytes = primary_hdu();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                    8",
                "NAXIS2  =                    1",
                &pcount,
                "GCOUNT  =                    1",
                "TFIELDS =                    1",
                "TTYPE1  = 'LONGSTR '",
                "TFORM1  = '1PA     '",
            ],
            &data,
        ));
        std::fs::write(&path, bytes).unwrap();
        let table = read_fits_table(&path, 1, false).unwrap();
        assert_eq!(
            cell(&table, "LONGSTR", 0),
            &Value::Scalar(ScalarValue::String(format!("{}END", "A".repeat(40_000))))
        );
    }

    #[test]
    fn rejects_corrupt_heap_descriptors_oom_bombs_and_zero_width_sigfpe() {
        let tmp = tempfile::tempdir().unwrap();

        // 1. Corrupt 1PE descriptor length exceeds PCOUNT (OOM bomb).
        let oom_heap = tmp.path().join("bad_heap.fits");
        let mut bytes = primary_hdu();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                    8",
                "NAXIS2  =                    1",
                "PCOUNT  =                   16",
                "GCOUNT  =                    1",
                "TFIELDS =                    1",
                "TTYPE1  = 'DATA    '",
                "TFORM1  = '1PE     '",
            ],
            &[0x7f, 0xff, 0xff, 0xff, 0, 0, 0, 0],
        ));
        std::fs::write(&oom_heap, bytes).unwrap();
        assert!(read_fits_table(&oom_heap, 1, false).is_err());

        // 2. Corrupt 1QE descriptor with huge PCOUNT on tiny file (probed EOF).
        let oom_q = tmp.path().join("bad_q_heap.fits");
        let mut q_row = Vec::new();
        q_row.extend_from_slice(&1_000_000_000_i64.to_be_bytes());
        q_row.extend_from_slice(&0_i64.to_be_bytes());
        let mut bytes = primary_hdu();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                   16",
                "NAXIS2  =                    1",
                "PCOUNT  =           8000000000",
                "GCOUNT  =                    1",
                "TFIELDS =                    1",
                "TTYPE1  = 'DATA    '",
                "TFORM1  = '1QD     '",
            ],
            &q_row,
        ));
        std::fs::write(&oom_q, bytes).unwrap();
        assert!(read_fits_table(&oom_q, 1, false).is_err());

        // 3. NAXIS1 == 0 with 8A column would SIGFPE inside CFITSIO ffgtbb.
        let zero_row = tmp.path().join("zero_naxis1.fits");
        let mut bytes = primary_hdu();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                    0",
                "NAXIS2  =                    1",
                "PCOUNT  =                    0",
                "GCOUNT  =                    1",
                "TFIELDS =                    1",
                "TTYPE1  = 'LABEL   '",
                "TFORM1  = '8A      '",
            ],
            &[],
        ));
        std::fs::write(&zero_row, bytes).unwrap();
        assert!(read_fits_table(&zero_row, 1, false).is_err());

        // 4. Huge declared fixed column on tiny file (probed EOF).
        let huge_fixed = tmp.path().join("huge_fixed.fits");
        let mut bytes = primary_hdu();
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
        assert!(read_fits_table(&huge_fixed, 1, false).is_err());

        // 5. Zero-width table with huge NAXIS2.
        let huge_zero_rows = tmp.path().join("huge_zero_rows.fits");
        let mut bytes = primary_hdu();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                    0",
                "NAXIS2  =              5000000",
                "PCOUNT  =                    0",
                "GCOUNT  =                    1",
                "TFIELDS =                    0",
            ],
            &[],
        ));
        std::fs::write(&huge_zero_rows, bytes).unwrap();
        assert!(read_fits_table(&huge_zero_rows, 1, false).is_err());

        // 6. THEAP precedes main table end.
        let bad_theap = tmp.path().join("bad_theap.fits");
        let mut bytes = primary_hdu();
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
        let err = read_fits_table(&bad_theap, 1, false).unwrap_err();
        assert!(err.to_string().contains("THEAP"), "unexpected error: {err}");

        // 7. ASCII table NAXIS1 == 0 with huge A1000000000 bypasses CFITSIO ffainit.
        let ascii_zero = tmp.path().join("ascii_zero_naxis1.fits");
        let mut bytes = primary_hdu();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'TABLE   '",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                    0",
                "NAXIS2  =                    1",
                "PCOUNT  =                    0",
                "GCOUNT  =                    1",
                "TFIELDS =                    1",
                "TTYPE1  = 'HUGE    '",
                "TFORM1  = 'A1000000000'",
                "TBCOL1  =                    1",
            ],
            &[],
        ));
        std::fs::write(&ascii_zero, bytes).unwrap();
        let err = read_fits_table(&ascii_zero, 1, false).unwrap_err();
        assert!(
            err.to_string().contains("extends beyond the table row"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn opens_literal_bracketed_and_non_utf8_paths_and_handles_q_descriptor_and_dup_sdfits() {
        let tmp = tempfile::tempdir().unwrap();
        // 16-byte '1QE(2)' descriptor followed by '4A' (4 bytes) = 20-byte row + 8-byte heap.
        // Note: CFITSIO ffrdef itself rejects lowercase '1qe(2)' with BAD_TFORM.
        let mut data = Vec::new();
        data.extend_from_slice(&2_i64.to_be_bytes());
        data.extend_from_slice(&0_i64.to_be_bytes());
        data.extend_from_slice(b"OK! ");
        data.extend_from_slice(&1.5_f32.to_be_bytes());
        data.extend_from_slice(&2.5_f32.to_be_bytes());
        let mut fits_bytes = primary_hdu();
        fits_bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                   20",
                "NAXIS2  =                    1",
                "PCOUNT  =                    8",
                "GCOUNT  =                    1",
                "TFIELDS =                    2",
                "TTYPE1  = 'VLA     '",
                "TFORM1  = '1QE(2)  '",
                "TTYPE2  = 'TAG     '",
                "TFORM2  = '4A      '",
                "OBJECT  = 'FIRST   '",
                "OBJECT  = 'SECOND  '",
            ],
            &data,
        ));
        let bracketed = tmp.path().join("sample[3].fits");
        std::fs::write(&bracketed, &fits_bytes).unwrap();
        let table = read_fits_table(&bracketed, 1, true).unwrap();
        assert_eq!(
            cell(&table, "TAG", 0),
            &Value::Scalar(ScalarValue::String("OK!".into()))
        );
        assert_eq!(
            cell(&table, "OBJECT", 0),
            &Value::Scalar(ScalarValue::String("SECOND".into()))
        );

        #[cfg(unix)]
        {
            use std::ffi::OsStr;
            use std::os::unix::ffi::OsStrExt;
            let raw_name = OsStr::from_bytes(b"table_\xff_badutf8.fits");
            let non_utf8 = tmp.path().join(raw_name);
            std::fs::write(&non_utf8, &fits_bytes).unwrap();
            let table2 = read_fits_table(&non_utf8, 1, false).unwrap();
            assert_eq!(
                cell(&table2, "TAG", 0),
                &Value::Scalar(ScalarValue::String("OK!".into()))
            );
        }
    }

    #[test]
    fn handles_lowercase_trimmed_ascii_tform_and_rejects_signed_tdim() {
        let tmp = tempfile::tempdir().unwrap();
        let ascii = tmp.path().join("ascii_lower.fits");
        let mut bytes = primary_hdu();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'TABLE   '",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                   16",
                "NAXIS2  =                    1",
                "PCOUNT  =                    0",
                "GCOUNT  =                    1",
                "TFIELDS =                    3",
                "TTYPE1  = 'NAME    '",
                "TFORM1  = ' a4     '",
                "TBCOL1  =                    1",
                "TTYPE2  = 'ID      '",
                "TFORM2  = ' i4     '",
                "TBCOL2  =                    5",
                "TTYPE3  = 'VAL     '",
                "TFORM3  = ' f8.2   '",
                "TBCOL3  =                    9",
            ],
            b"ok    12    1.25",
        ));
        std::fs::write(&ascii, bytes).unwrap();
        let table = read_fits_table(&ascii, 1, false).unwrap();
        assert_eq!(
            cell(&table, "NAME", 0),
            &Value::Scalar(ScalarValue::String("ok".into()))
        );
        assert_eq!(
            cell(&table, "ID", 0),
            &Value::Scalar(ScalarValue::Int32(12))
        );
        assert_eq!(
            cell(&table, "VAL", 0),
            &Value::Scalar(ScalarValue::Float32(1.25))
        );

        let bad_tdim = tmp.path().join("bad_tdim.fits");
        let mut bytes = primary_hdu();
        bytes.extend_from_slice(&fits_hdu(
            &[
                "XTENSION= 'BINTABLE'",
                "BITPIX  =                    8",
                "NAXIS   =                    2",
                "NAXIS1  =                   16",
                "NAXIS2  =                    1",
                "PCOUNT  =                    0",
                "GCOUNT  =                    1",
                "TFIELDS =                    1",
                "TTYPE1  = 'DATA    '",
                "TFORM1  = '4E      '",
                "TDIM1   = '(+2,2)  '",
            ],
            &[0u8; 16],
        ));
        std::fs::write(&bad_tdim, bytes).unwrap();
        assert!(read_fits_table(&bad_tdim, 1, false).is_err());
    }
}
