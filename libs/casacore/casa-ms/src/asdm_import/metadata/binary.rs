// SPDX-License-Identifier: LGPL-3.0-or-later
//! The ASDM table serialization used by POINTING and SYSPOWER is separate
//! from BDF. Validate its ordered attributes before consuming any binary row.
use quick_xml::{Reader, XmlVersion, events::Event};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

use super::xml::{Interval, lookup, tag_id};
use super::{ArchiveMetadata, ImportOptions, Joins, Result, invalid, row, unsupported};
use crate::subtable_rows::{b, f, f32_array, f64_array, i, s};

const POINTING: &[&str] = &[
    "antennaId",
    "timeInterval",
    "numSample",
    "encoder",
    "pointingTracking",
    "usePolynomials",
    "timeOrigin",
    "numTerm",
    "pointingDirection",
    "target",
    "offset",
    "pointingModelId",
    "overTheTop",
    "sourceOffset",
    "sourceOffsetReferenceCode",
    "sourceOffsetEquinox",
    "sampledTimeInterval",
    "atmosphericCorrection",
];
const POWER: &[&str] = &[
    "antennaId",
    "spectralWindowId",
    "feedId",
    "timeInterval",
    "numReceptor",
    "switchedPowerDifference",
    "switchedPowerSum",
    "requantizerGain",
];
const HEADER_LIMIT: usize = 64 * 1024;

struct BinaryTable {
    input: BufReader<File>,
    little: bool,
    boundary: String,
    rows: usize,
    limit: usize,
}
impl BinaryTable {
    fn open(
        path: &Path,
        name: &str,
        expected: &[&str],
        declared: usize,
        budget: usize,
    ) -> Result<Self> {
        let mut input = BufReader::with_capacity(256 * 1024, File::open(path)?);
        let mut header = Vec::new();
        loop {
            let start = header.len();
            let remain = HEADER_LIMIT - start;
            if remain == 0
                || input
                    .by_ref()
                    .take(remain as u64)
                    .read_until(b'\n', &mut header)?
                    == 0
            {
                return Err(invalid("missing binary-table MIME payload"));
            }
            if header[start..]
                .trim_ascii()
                .eq_ignore_ascii_case(b"Content-ID: <content.bin>")
            {
                break;
            }
        }
        let mut blank = Vec::new();
        if input.by_ref().take(3).read_until(b'\n', &mut blank)? == 0
            || !blank.trim_ascii().is_empty()
        {
            return Err(invalid("malformed binary table part"));
        }
        let header =
            std::str::from_utf8(&header).map_err(|_| invalid("invalid ASDM MIME header"))?;
        let boundary = header
            .lines()
            .find(|s| s.starts_with("--"))
            .ok_or_else(|| invalid("missing MIME boundary"))?
            .trim()
            .to_string();
        let xml = header
            .split_once("<?xml")
            .and_then(|(_, tail)| tail.split_once(&boundary))
            .ok_or_else(|| invalid("missing binary table XML descriptor"))?
            .0;
        let little = layout(&format!("<?xml{xml}"), name, expected)?;
        let mut this = Self {
            input,
            little,
            boundary,
            rows: declared,
            limit: budget,
        };
        for expected_type in [format!("{name}Table"), "ASDM".into()] {
            let _uid = this.text()?;
            let _encrypted = this.text()?;
            if this.text()? != expected_type {
                return Err(invalid("binary table entity type mismatch"));
            }
            let _schema = this.text()?;
            let _document = this.text()?;
        }
        let count = this.i32()?;
        if count != -1 && usize::try_from(count).ok() != Some(declared) {
            return Err(invalid(format!(
                "{name} manifest/binary row count mismatch"
            )));
        }
        Ok(this)
    }
    fn bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut b = [0; N];
        self.input.read_exact(&mut b)?;
        Ok(b)
    }
    fn i32(&mut self) -> Result<i32> {
        let b = self.bytes()?;
        Ok(if self.little {
            i32::from_le_bytes(b)
        } else {
            i32::from_be_bytes(b)
        })
    }
    fn i64(&mut self) -> Result<i64> {
        let b = self.bytes()?;
        Ok(if self.little {
            i64::from_le_bytes(b)
        } else {
            i64::from_be_bytes(b)
        })
    }
    fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_bits(self.i64()? as u64))
    }
    fn bool(&mut self) -> Result<bool> {
        match self.bytes()? {
            [0] => Ok(false),
            [1] => Ok(true),
            _ => Err(invalid("invalid binary boolean")),
        }
    }
    fn count(&mut self) -> Result<usize> {
        self.i32()?
            .try_into()
            .map_err(|_| invalid("negative binary extent"))
    }
    fn size(&mut self, n: usize, elem: usize) -> Result<usize> {
        n.checked_mul(elem)
            .filter(|&bytes| bytes <= self.limit)
            .ok_or_else(|| invalid("binary metadata exceeds byte budget"))
    }
    fn text(&mut self) -> Result<String> {
        let n = self.count()?;
        if n > HEADER_LIMIT {
            return Err(invalid("binary string exceeds header limit"));
        }
        let mut b = vec![0; n];
        self.input.read_exact(&mut b)?;
        String::from_utf8(b).map_err(|_| invalid("invalid binary string"))
    }
    fn interval(&mut self) -> Result<Interval> {
        let mid = self.i64()?;
        let duration = self.i64()?;
        if duration <= 0 {
            return Err(invalid("invalid binary time interval"));
        }
        Ok(Interval { mid, duration })
    }
    fn skip(&mut self, n: usize) -> Result<()> {
        self.input.seek_relative(
            i64::try_from(n).map_err(|_| invalid("binary table offset overflow"))?,
        )?;
        Ok(())
    }
    fn angles(&mut self, n: usize, keep: bool) -> Result<Vec<[f64; 2]>> {
        if self.count()? != n || self.count()? != 2 {
            return Err(invalid("inconsistent binary pointing direction shape"));
        }
        let bytes = self.size(n, 16)?;
        if !keep {
            self.skip(bytes)?;
            return Ok(vec![]);
        }
        (0..n).map(|_| Ok([self.f64()?, self.f64()?])).collect()
    }
    fn finish(mut self) -> Result<()> {
        let mut rest = Vec::new();
        self.input
            .by_ref()
            .take((HEADER_LIMIT + 1) as u64)
            .read_to_end(&mut rest)?;
        let ending = format!("{}--", self.boundary);
        if rest.trim_ascii() != ending.as_bytes() {
            return Err(invalid(
                "binary table row count or closing boundary mismatch",
            ));
        }
        Ok(())
    }
}
fn layout(header: &str, name: &str, expected: &[&str]) -> Result<bool> {
    let mut r = Reader::from_str(header);
    let mut in_attrs = false;
    let mut fields = vec![];
    let mut order = None;
    let root = format!("{name}Table");
    let mut valid = false;
    loop {
        match r.read_event()? {
            Event::Start(e) if e.local_name().as_ref() == root => valid = true,
            Event::Start(e) if e.local_name().as_ref() == "Attributes" => in_attrs = true,
            Event::End(e) if e.local_name().as_ref() == "Attributes" => in_attrs = false,
            Event::Empty(e) if in_attrs => fields.push(e.local_name().into_inner().to_owned()),
            Event::Empty(e) if e.local_name().as_ref() == "BulkStoreRef" => {
                for a in e.attributes() {
                    let a = a.map_err(|e| invalid(e.to_string()))?;
                    if a.key.local_name().as_ref() == "byteOrder" {
                        order = Some(a.normalized_value(XmlVersion::Implicit1_0)?.into_owned());
                    }
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    if !valid || fields != expected {
        return Err(unsupported(format!("{name} binary attribute layout")));
    }
    match order.as_deref() {
        Some("Big_Endian") => Ok(false),
        Some("Little_Endian") => Ok(true),
        _ => Err(unsupported("binary table byte order")),
    }
}

fn point_direction([az, el]: [f64; 2], [da, de]: [f64; 2]) -> [f64; 2] {
    // Resolve the offset unit vector in the target's local tangent frame.
    let (sa, ca) = az.sin_cos();
    let (se, ce) = el.sin_cos();
    let (sd, cd) = da.sin_cos();
    let (su, cu) = de.sin_cos();
    let radial = cd * cu * ce - su * se;
    let tangential = sd * cu;
    let x = radial * ca - tangential * sa;
    let y = radial * sa + tangential * ca;
    let z = cd * cu * se + su * ce;
    [y.atan2(x), z.atan2(x.hypot(y))]
}

fn pointing(
    input: &mut BinaryTable,
    ranges: &[(i64, i64)],
    last: &mut BTreeMap<usize, f64>,
    j: &Joins,
    out: &mut ArchiveMetadata,
) -> Result<()> {
    let raw = tag_id(&input.text()?, "Antenna")?;
    let antenna = *lookup(&j.antennas, "Antenna", raw)?;
    let time = input.interval()?;
    let selected = time.selected(ranges);
    let n = input.count()?;
    if n == 0 {
        return Err(invalid("empty pointing sample array"));
    }
    let previous_limit = out.limit;
    if selected {
        // Encoder, target and offset are two-angle vectors. Optional sampled
        // intervals retain two i64s and can grow geometrically.
        let scratch = input.size(n, 3 * size_of::<[f64; 2]>() + 2 * size_of::<Interval>())?;
        out.admit(scratch)?;
        out.limit -= scratch;
    }
    let encoder = input.angles(n, selected)?;
    let tracking = input.bool()?;
    let polynomial = input.bool()?;
    let _origin = input.i64()?;
    let terms = input.i32()?;
    if polynomial || terms != 1 {
        return Err(unsupported("polynomial POINTING directions"));
    }
    input.angles(n, false)?;
    let target = input.angles(n, selected)?;
    let offset = input.angles(n, selected)?;
    let _model = input.i32()?;
    let top = if input.bool()? { input.bool()? } else { false };
    if input.bool()? {
        input.angles(n, false)?;
    }
    if input.bool()? {
        input.text()?;
    }
    if input.bool()? {
        input.i64()?;
    }
    let mut samples = vec![];
    if input.bool()? {
        if input.count()? != n {
            return Err(invalid("sampledTimeInterval count mismatch"));
        }
        if selected {
            for _ in 0..n {
                samples.push(input.interval()?);
            }
        } else {
            let bytes = input.size(n, 16)?;
            input.skip(bytes)?;
        }
    }
    if input.bool()? {
        input.angles(n, false)?;
    }
    if !selected {
        return Ok(());
    }
    let dt = time.seconds() / n as f64;
    let first = time.bounds().0 as f64 / 1e9 + dt / 2.0;
    let compare = |k: usize| {
        samples
            .get(k)
            .map_or(first + k as f64 * dt, |t| t.bounds().0 as f64 / 1e9)
    };
    let previous = last.insert(antenna, compare(n - 1)).unwrap_or(0.0);
    let skip = (compare(0) - previous).abs() <= 1e-13 * compare(0).abs().max(previous.abs());
    for k in usize::from(skip)..n {
        let (mid, interval) = samples
            .get(k)
            .map_or((first + k as f64 * dt, dt), |t| (t.time(), t.seconds()));
        let direction = point_direction(target[k], offset[k]);
        out.push(
            "POINTING",
            row([
                ("ANTENNA_ID", i(antenna as i32)),
                ("TIME", f(mid)),
                ("INTERVAL", f(interval)),
                ("TIME_ORIGIN", f(0.0)),
                ("NUM_POLY", i(0)),
                ("TRACKING", b(tracking)),
                ("NAME", s("")),
                ("DIRECTION", f64_array(&direction, vec![2, 1])),
                ("TARGET", f64_array(&target[k], vec![2, 1])),
                ("POINTING_OFFSET", f64_array(&offset[k], vec![2, 1])),
                ("ENCODER", f64_array(&encoder[k], vec![2])),
                ("OVER_THE_TOP", b(top)),
                ("ON_SOURCE", b(false)),
            ]),
        )?;
    }
    out.limit = previous_limit;
    Ok(())
}

fn power(
    input: &mut BinaryTable,
    ranges: &[(i64, i64)],
    j: &Joins,
    out: &mut ArchiveMetadata,
) -> Result<()> {
    let ant = tag_id(&input.text()?, "Antenna")?;
    let spw = tag_id(&input.text()?, "SpectralWindow")?;
    let feed = input.i32()?;
    let time = input.interval()?;
    let n = input.count()?;
    let selected = time.selected(ranges);
    let bytes = input.size(n, size_of::<f32>())?;
    if selected {
        out.admit(bytes.saturating_mul(4))?;
    }
    let mut cols = vec![
        (
            "ANTENNA_ID",
            i(*lookup(&j.antennas, "Antenna", ant)? as i32),
        ),
        ("FEED_ID", i(feed)),
        (
            "SPECTRAL_WINDOW_ID",
            i(*lookup(&j.windows, "SpectralWindow", spw)? as i32),
        ),
        ("TIME", f(time.time())),
        ("INTERVAL", f(time.seconds())),
    ];
    for ms in ["SWITCHED_DIFF", "SWITCHED_SUM", "REQUANTIZER_GAIN"] {
        if input.bool()? {
            if input.count()? != n {
                return Err(invalid("system power receptor array count mismatch"));
            }
            if selected {
                let v = (0..n)
                    .map(|_| Ok(f32::from_bits(input.i32()? as u32)))
                    .collect::<Result<Vec<_>>>()?;
                cols.push((ms, f32_array(&v, vec![n])));
            } else {
                input.skip(bytes)?;
            }
        }
    }
    if selected {
        out.push("SYSPOWER", row(cols))?;
    }
    Ok(())
}
pub(super) fn read(
    root: &Path,
    ranges: &[(i64, i64)],
    counts: &BTreeMap<String, usize>,
    j: &Joins,
    out: &mut ArchiveMetadata,
    opts: &ImportOptions,
) -> Result<()> {
    for (name, enabled, fields) in [
        ("Pointing", opts.process_pointing, POINTING),
        ("SysPower", opts.process_syspower, POWER),
    ] {
        let declared = counts.get(name).copied().unwrap_or_default();
        if !enabled || declared == 0 {
            continue;
        }
        let path = root.join(format!("{name}.bin"));
        if !path.is_file() {
            return Err(unsupported(format!("expected binary {name} metadata")));
        }
        let mut input = BinaryTable::open(&path, name, fields, declared, opts.memory_bytes)?;
        let mut last = BTreeMap::new();
        for _ in 0..input.rows {
            if name == "Pointing" {
                pointing(&mut input, ranges, &mut last, j, out)?;
            } else {
                power(&mut input, ranges, j, out)?;
            }
        }
        input.finish()?;
    }
    Ok(())
}
