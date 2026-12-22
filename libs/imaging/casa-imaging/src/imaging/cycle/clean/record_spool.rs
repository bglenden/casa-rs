// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded RAM spill for minor-cycle diagnostic records (`PlaneCycleRow` and
//! `TracedComponent`). Keeps at most [`RECORD_DETAIL_RAM_CAP`] bytes resident
//! during the major/minor cycle loop, spilling older cycles to an anonymous
//! file under the run's spill directory and restoring them once cleaning ends.

use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::path::{Path, PathBuf};

use casa_imaging_deconvolution::PlaneStop;
use casa_imaging_model::ModelCell;
use casa_imaging_runtime::{PlaneCycleRow, Reservation, TracedComponent};

use super::super::ImagingOutcome;

/// Maximum resident bytes of `PlaneCycleRow` + `TracedComponent` payloads kept
/// across minor cycles before older cycles spill to disk (a single cycle may
/// exceed this if its own payload is larger).
pub(in crate::imaging) const RECORD_DETAIL_RAM_CAP: u64 = 4 * 1024 * 1024;

pub(super) struct CleanRecordSpool {
    spill_dir: PathBuf,
    file: Option<File>,
    spilled_cycles: usize,
    spilled_bytes: u64,
    cap: u64,
}

impl CleanRecordSpool {
    pub(super) fn new(spill_dir: &Path) -> Self {
        Self::with_cap(spill_dir, RECORD_DETAIL_RAM_CAP)
    }

    pub(super) fn with_cap(spill_dir: &Path, cap: u64) -> Self {
        Self {
            spill_dir: spill_dir.to_path_buf(),
            file: None,
            spilled_cycles: 0,
            spilled_bytes: 0,
            cap,
        }
    }

    pub(super) fn spilled_bytes(&self) -> u64 {
        self.spilled_bytes
    }

    pub(super) fn spill_if_needed(
        &mut self,
        outcome: &mut ImagingOutcome,
        detail_held: &mut Reservation,
        incoming_bytes: u64,
    ) -> io::Result<()> {
        if self.spilled_cycles >= outcome.minor_cycles.len()
            || detail_held.memory().saturating_add(incoming_bytes) <= self.cap
        {
            return Ok(());
        }
        let file = match self.file.as_mut() {
            Some(file) => file,
            None => self.file.insert(tempfile::tempfile_in(&self.spill_dir)?),
        };
        let mut writer = BufWriter::new(file);
        for index in self.spilled_cycles..outcome.minor_cycles.len() {
            let trace = std::mem::take(&mut outcome.minor_cycles[index].recorded_components);
            let planes = std::mem::take(&mut outcome.plane_rows.cycles[index]);
            let bytes = (std::mem::size_of_val(trace.as_slice())
                + std::mem::size_of_val(planes.as_slice())) as u64;
            write_cycle(&mut writer, &trace, &planes)?;
            self.spilled_bytes = self.spilled_bytes.saturating_add(bytes);
        }
        writer.flush()?;
        drop(writer);
        self.spilled_cycles = outcome.minor_cycles.len();
        *detail_held = Reservation::none();
        Ok(())
    }

    pub(super) fn restore(self, outcome: &mut ImagingOutcome) -> io::Result<()> {
        let Some(mut file) = self.file else {
            return Ok(());
        };
        file.rewind()?;
        let mut reader = BufReader::new(file);
        for index in 0..self.spilled_cycles {
            let (trace, planes) = read_cycle(&mut reader)?;
            outcome.minor_cycles[index].recorded_components = trace;
            outcome.plane_rows.cycles[index] = planes;
        }
        Ok(())
    }
}

fn write_cycle(
    writer: &mut impl Write,
    trace: &[TracedComponent],
    planes: &[PlaneCycleRow],
) -> io::Result<()> {
    writer.write_all(&(trace.len() as u64).to_le_bytes())?;
    for item in trace {
        let pixel = item.cell.pixel();
        let mut buf = [0u8; 56];
        buf[0..8].copy_from_slice(&(item.cell.domain() as u64).to_le_bytes());
        buf[8..16].copy_from_slice(&(item.cell.coefficient() as u64).to_le_bytes());
        buf[16..24].copy_from_slice(&(item.cell.polarization() as u64).to_le_bytes());
        buf[24..32].copy_from_slice(&(pixel[0] as u64).to_le_bytes());
        buf[32..40].copy_from_slice(&(pixel[1] as u64).to_le_bytes());
        buf[40..48].copy_from_slice(&item.flux.to_le_bytes());
        buf[48..56].copy_from_slice(&item.scale_px.to_le_bytes());
        writer.write_all(&buf)?;
    }
    writer.write_all(&(planes.len() as u64).to_le_bytes())?;
    for row in planes {
        let mut buf = [0u8; 89];
        buf[0..8].copy_from_slice(&(row.domain as u64).to_le_bytes());
        buf[8..16].copy_from_slice(&(row.channel as u64).to_le_bytes());
        buf[16..24].copy_from_slice(&(row.polarization as u64).to_le_bytes());
        buf[24..32].copy_from_slice(&(row.polarizations as u64).to_le_bytes());
        buf[32..40].copy_from_slice(&(row.iterations as u64).to_le_bytes());
        buf[40..48].copy_from_slice(&row.start_peak.to_le_bytes());
        buf[48..56].copy_from_slice(&row.peak.to_le_bytes());
        buf[56..64].copy_from_slice(&row.start_peak_no_mask.to_le_bytes());
        buf[64..72].copy_from_slice(&row.peak_no_mask.to_le_bytes());
        buf[72..80].copy_from_slice(&row.model_flux.to_le_bytes());
        buf[80..88].copy_from_slice(&(row.mask_sum as u64).to_le_bytes());
        buf[88] = encode_stop(row.stop);
        writer.write_all(&buf)?;
    }
    Ok(())
}

fn read_u64(reader: &mut impl Read) -> io::Result<u64> {
    let mut b = [0u8; 8];
    reader.read_exact(&mut b)?;
    Ok(u64::from_le_bytes(b))
}

fn u64_at(buf: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(buf[off..off + 8].try_into().expect("8 bytes"))
}

fn f64_at(buf: &[u8], off: usize) -> f64 {
    f64::from_le_bytes(buf[off..off + 8].try_into().expect("8 bytes"))
}

fn read_cycle(reader: &mut impl Read) -> io::Result<(Vec<TracedComponent>, Vec<PlaneCycleRow>)> {
    let trace_len = read_u64(reader)? as usize;
    let mut trace = Vec::with_capacity(trace_len);
    for _ in 0..trace_len {
        let mut buf = [0u8; 56];
        reader.read_exact(&mut buf)?;
        trace.push(TracedComponent {
            cell: ModelCell::new(
                u64_at(&buf, 0) as usize,
                u64_at(&buf, 8) as usize,
                u64_at(&buf, 16) as usize,
                [u64_at(&buf, 24) as usize, u64_at(&buf, 32) as usize],
            ),
            flux: f64_at(&buf, 40),
            scale_px: f64_at(&buf, 48),
        });
    }
    let planes_len = read_u64(reader)? as usize;
    let mut planes = Vec::with_capacity(planes_len);
    for _ in 0..planes_len {
        let mut buf = [0u8; 89];
        reader.read_exact(&mut buf)?;
        planes.push(PlaneCycleRow {
            domain: u64_at(&buf, 0) as usize,
            channel: u64_at(&buf, 8) as usize,
            polarization: u64_at(&buf, 16) as usize,
            polarizations: u64_at(&buf, 24) as usize,
            iterations: u64_at(&buf, 32) as usize,
            start_peak: f64_at(&buf, 40),
            peak: f64_at(&buf, 48),
            start_peak_no_mask: f64_at(&buf, 56),
            peak_no_mask: f64_at(&buf, 64),
            model_flux: f64_at(&buf, 72),
            mask_sum: u64_at(&buf, 80) as usize,
            stop: decode_stop(buf[88])?,
        });
    }
    Ok((trace, planes))
}

fn encode_stop(stop: PlaneStop) -> u8 {
    stop.code() as u8
}

fn decode_stop(code: u8) -> io::Result<PlaneStop> {
    match code {
        0 => Ok(PlaneStop::ZeroMask),
        1 => Ok(PlaneStop::Iterations),
        2 => Ok(PlaneStop::CycleThreshold),
        3 => Ok(PlaneStop::ZeroIterations),
        4 => Ok(PlaneStop::Diverged),
        5 => Ok(PlaneStop::Exited),
        6 => Ok(PlaneStop::NSigma),
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected spilled PlaneStop code {other}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_spool_round_trips_spilled_cycles_bit_for_bit() {
        let dir = tempfile::tempdir().unwrap();
        let mut file = tempfile::tempfile_in(dir.path()).unwrap();
        let make_trace = |cycle: usize| {
            vec![TracedComponent {
                cell: ModelCell::new(0, cycle, 1, [3 + cycle, 7 + cycle]),
                flux: 1.25 + cycle as f64 * 0.5,
                scale_px: cycle as f64,
            }]
        };
        let make_planes = |cycle: usize| {
            vec![
                PlaneCycleRow {
                    domain: 0,
                    channel: 0,
                    polarization: 0,
                    polarizations: 1,
                    iterations: 10 + cycle,
                    start_peak: 2.5,
                    peak: 0.75,
                    start_peak_no_mask: 3.0,
                    peak_no_mask: 0.8,
                    model_flux: 1.25,
                    mask_sum: 42,
                    stop: PlaneStop::CycleThreshold,
                },
                PlaneCycleRow {
                    domain: 0,
                    channel: 1,
                    polarization: 0,
                    polarizations: 1,
                    iterations: 0,
                    start_peak: 0.0,
                    peak: 0.0,
                    start_peak_no_mask: 0.1,
                    peak_no_mask: 0.1,
                    model_flux: 0.0,
                    mask_sum: 0,
                    stop: PlaneStop::ZeroMask,
                },
            ]
        };
        {
            let mut writer = BufWriter::new(&mut file);
            for cycle in 0..3 {
                write_cycle(&mut writer, &make_trace(cycle), &make_planes(cycle)).unwrap();
            }
            writer.flush().unwrap();
        }
        file.rewind().unwrap();
        let mut reader = BufReader::new(file);
        for cycle in 0..3 {
            let (trace, planes) = read_cycle(&mut reader).unwrap();
            assert_eq!(trace, make_trace(cycle));
            assert_eq!(planes, make_planes(cycle));
        }
    }
}
