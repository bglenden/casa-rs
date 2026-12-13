// SPDX-License-Identifier: LGPL-3.0-or-later
//! Frequency envelopes and matching contiguous channels for CASA MSUtil.
//! Retains one entry per distinct epoch and data description plus one
//! spectral window's channels. No visibility arrays are needed.

use crate::{
    MeasurementSet, MsError, MsResult, SubtableId,
    columns::{main_ids, time_columns::TimeColumn},
    derived::engine::MsCalEngine,
    ephemeris::AttachedFieldEphemeris,
};
use casa_core::measures::{
    EpochRef, MeasFrame,
    doppler::{DopplerRef, MDoppler},
    frequency::{FrequencyRef, MFrequencyConverter},
    radial_velocity::{MRadialVelocity, RadialVelocityRef},
};
use casa_measures::PlanetaryEphemeris;
use std::{collections::BTreeSet, path::Path};

/// Which direction to convert.
pub enum Request<'a> {
    /// Frequency envelope of a CASA spectral-window selection.
    Frequencies(&'a str),
    /// Windows matched by two channel centres and a channel width in Hz.
    Channels([f64; 2], f64),
}
/// Result of a channel selection query.
pub enum Advice {
    /// Inclusive bottom and top spectral edges, Hz.
    Frequencies([f64; 2]),
    /// Window, start and count, all zero based.
    Channels(Vec<[i64; 3]>),
}

enum Source {
    Fixed(FrequencyRef),
    External(AttachedFieldEphemeris),
    Planet(Box<PlanetaryEphemeris>),
}

fn invalid(e: impl ToString) -> MsError {
    MsError::InvalidInput(e.to_string())
}

impl Source {
    fn new(
        ms: &MeasurementSet,
        field: usize,
        frame: &str,
        table: &str,
        channels: bool,
    ) -> MsResult<Self> {
        let target = if frame == "SOURCE" {
            FrequencyRef::REST
        } else {
            frame.parse().map_err(invalid)?
        };
        if (channels && target != FrequencyRef::REST) || (table.is_empty() && frame != "SOURCE") {
            return Ok(Self::Fixed(target));
        }
        let path = match table {
            "" => return Err(invalid("SOURCE requires an ephemeris")),
            "TRACKFIELD" => {
                let id = ms
                    .field()?
                    .ephemeris_id(field)?
                    .ok_or_else(|| invalid("No attached field ephemeris"))?;
                let base = ms.path().ok_or_else(|| invalid("Missing MS path"))?;
                let field_path =
                    crate::strict_subtable_path(ms.main_table(), base, SubtableId::Field)?
                        .unwrap_or_else(|| base.join("FIELD"));
                crate::find_ephemeris_in_field(&field_path, id).map_err(invalid)?
            }
            name if Path::new(name).is_dir() => Path::new(name).to_owned(),
            name => {
                return Ok(Self::Planet(Box::new(
                    PlanetaryEphemeris::open_discovered(name).map_err(invalid)?,
                )));
            }
        };
        let table = casa_measures::CometTable::open(&path).map_err(invalid)?;
        Ok(Self::External(AttachedFieldEphemeris::Apparent(
            std::sync::Arc::new(table),
        )))
    }

    fn shift(&self, frame: &MeasFrame, to_observer: bool) -> MsResult<MDoppler> {
        let mjd = frame
            .epoch()
            .expect("MS frame has epoch")
            .convert_to(EpochRef::UT1, frame)?
            .value()
            .as_mjd();
        let v = match self {
            Self::External(table) => table.radial_velocity(mjd)?,
            Self::Planet(body) => MRadialVelocity::new(
                body.radial_velocity_ms(frame).map_err(invalid)?,
                RadialVelocityRef::GEO,
            ),
            Self::Fixed(_) => unreachable!("fixed frequency frame"),
        };
        let observer =
            MRadialVelocity::new(0., RadialVelocityRef::TOPO).convert_to(v.refer(), frame)?;
        let relative = (v.ms() - observer.ms()) / 299_792_458.;
        Ok(MDoppler::new(
            if to_observer { relative } else { -relative },
            DopplerRef::BETA,
        ))
    }
}

struct Observation {
    engine: MsCalEngine,
    field: usize,
    source: Source,
    first: f64,
    epochs: Vec<(f64, usize, usize)>,
}

impl Observation {
    fn read(ms: &MeasurementSet, source: Source, field: usize) -> MsResult<Self> {
        let engine = MsCalEngine::for_spectral_rewrite(ms)?;
        let main = ms.main_table();
        let time = TimeColumn::new(main);
        let first = time.get_mjd_seconds(0)?;
        let fields = main_ids::field_id(main);
        let ids = main_ids::data_desc_id(main);
        let dd = ms.data_description()?;
        let mut seen = BTreeSet::new();
        let mut epochs = vec![];
        for row in 0..ms.row_count() {
            let t = time.get_mjd_seconds(row)?;
            let id = ids.get(row)?;
            if seen.insert((t.to_bits(), id)) {
                let spw = dd.spectral_window_id(id as usize)?;
                epochs.push((t, fields.get(row)? as usize, spw as usize));
            }
        }
        epochs.sort_by(|a, b| a.0.total_cmp(&b.0));
        Ok(Self {
            source,
            engine,
            first,
            epochs,
            field,
        })
    }

    // MSUtil computes a single interval over observing epochs before
    // applying MSSpwIndex to every window, including unused ones.
    fn observed_band(&self, ms: &MeasurementSet, edges: [f64; 2]) -> MsResult<[f64; 2]> {
        let windows = ms.spectral_window()?;
        let first_dd = main_ids::data_desc_id(ms.main_table()).get(0)?;
        let first_spw = ms
            .data_description()?
            .spectral_window_id(first_dd as usize)?;
        let mut native = windows.frequency_reference(first_spw as usize)?;
        let direction = self
            .engine
            .reference_phase_direction(self.field, self.first)?;
        let Source::Fixed(target) = self.source else {
            if native != FrequencyRef::TOPO {
                return Err(invalid(
                    "SOURCE channel selection requires topocentric data (#2752)",
                ));
            }
            let frame = self
                .engine
                .spectral_frame_observatory_direction(self.first, direction)?;
            let shift = self.source.shift(&frame, true)?;
            return Ok(edges.map(|f| shift.shift_frequency_hz(f)));
        };
        let mut result = if native == target {
            edges
        } else {
            [f64::INFINITY, f64::NEG_INFINITY]
        };
        let mut converter = MFrequencyConverter::new(target, native);
        let mut previous = None;
        for &(t, field, id) in &self.epochs {
            if previous.replace(t) == Some(t) || field != self.field {
                continue;
            }
            let current = windows.frequency_reference(id)?;
            if current != native {
                native = current;
                converter = MFrequencyConverter::new(target, native);
            }
            if native == target {
                continue;
            }
            let frame = self
                .engine
                .spectral_frame_observatory_direction(t, direction.clone())?;
            result[0] = result[0].min(converter.convert_hz(edges[0], &frame)?.hz());
            result[1] = result[1].max(converter.convert_hz(edges[1], &frame)?.hz());
        }
        Ok(result)
    }

    fn convert(&self, window: usize, native: FrequencyRef, edges: [f64; 2]) -> MsResult<[f64; 2]> {
        let mut result = [f64::INFINITY, f64::NEG_INFINITY];
        let target = match self.source {
            Source::Fixed(frame)
                if native == FrequencyRef::REST
                    || (native == frame && native != FrequencyRef::TOPO) =>
            {
                return Ok(edges);
            }
            Source::Fixed(frame) => frame,
            _ if native == FrequencyRef::REST => {
                return Err(invalid("Cannot convert REST to SOURCE"));
            }
            _ => FrequencyRef::TOPO,
        };
        let mut converter = MFrequencyConverter::new(native, target);
        for &(t, field, id) in &self.epochs {
            if id != window {
                continue;
            }
            let converted = if matches!(self.source, Source::Fixed(_)) {
                if field != self.field {
                    continue;
                }
                let dir = self.engine.reference_phase_direction(field, self.first)?;
                let frame = self.engine.spectral_frame_observatory_direction(t, dir)?;
                [
                    converter.convert_hz(edges[0], &frame)?.hz(),
                    converter.convert_hz(edges[1], &frame)?.hz(),
                ]
            } else {
                let frame = self.engine.spectral_frame_observatory(t, field)?;
                let shift = self.source.shift(&frame, false)?;
                [
                    shift.shift_frequency_hz(converter.convert_hz(edges[0], &frame)?.hz()),
                    shift.shift_frequency_hz(converter.convert_hz(edges[1], &frame)?.hz()),
                ]
            };
            result[0] = result[0].min(converted[0]);
            result[1] = result[1].max(converted[1]);
        }
        Ok(result)
    }
}

/// Find the selected-channel envelope or invert a frequency selection.
/// Flux and visibility columns are never sampled.
pub fn advise(
    path: &Path,
    field: usize,
    frame: &str,
    ephemeris: &str,
    request: Request<'_>,
) -> MsResult<Advice> {
    let ms = MeasurementSet::open(path)?;
    let obs = Observation::read(
        &ms,
        Source::new(
            &ms,
            field,
            frame,
            ephemeris,
            matches!(request, Request::Channels(..)),
        )?,
        field,
    )?;
    let windows = ms.spectral_window()?;
    match request {
        Request::Frequencies(expr) => {
            let selected = ms.resolve_spw_selector(if expr.is_empty() { "*" } else { expr })?;
            let mut band = [f64::INFINITY, f64::NEG_INFINITY];
            for range in selected.channel_list() {
                if range.start < 0 {
                    continue;
                }
                let id = range.spw_id;
                let centres = windows.chan_freq(id)?;
                let widths = windows.chan_width(id)?;
                let mut edges = [f64::INFINITY, f64::NEG_INFINITY];
                for i in range.start as usize..=range.stop as usize {
                    let centre = centres
                        .get(i)
                        .ok_or_else(|| invalid("channel out of range"))?;
                    let half = widths
                        .get(i)
                        .ok_or_else(|| invalid("missing channel width"))?
                        .abs()
                        * 0.5;
                    edges[0] = edges[0].min(centre - half);
                    edges[1] = edges[1].max(centre + half);
                }
                let [lo, hi] = obs.convert(id, windows.frequency_reference(id)?, edges)?;
                band[0] = band[0].min(lo);
                band[1] = band[1].max(hi);
            }
            if band[0] > band[1] {
                return Err(invalid("No selected frequency range"));
            }
            Ok(Advice::Frequencies(band))
        }
        Request::Channels(edges, width) => Ok(Advice::Channels(obs.channels(&ms, edges, width)?)),
    }
}

/// Return window, first channel and count for each requested frequency
/// interval in Hz. Read observing epochs once for all partitions.
pub fn channel_intervals(
    ms: &MeasurementSet,
    field: usize,
    frame: &str,
    bands: &[[f64; 2]],
) -> MsResult<Vec<Vec<[i64; 3]>>> {
    let obs = Observation::read(ms, Source::new(ms, field, frame, "", true)?, field)?;
    bands
        .iter()
        .map(|&edges| obs.channels(ms, edges, 0.))
        .collect()
}

impl Observation {
    fn channels(
        &self,
        ms: &MeasurementSet,
        mut edges: [f64; 2],
        width: f64,
    ) -> MsResult<Vec<[i64; 3]>> {
        let windows = ms.spectral_window()?;
        edges.sort_by(f64::total_cmp);
        let [lo, hi] = self.observed_band(ms, edges)?;
        let mut ranges = vec![];
        for id in 0..windows.row_count() {
            let centres = windows.chan_freq(id)?;
            let widths = windows.chan_width(id)?;
            if let Some((start, end)) = overlap(
                &centres,
                &widths,
                lo - width.abs() * 0.5,
                hi + width.abs() * 0.5,
            )? {
                ranges.push([id as i64, start as i64, (end - start + 1) as i64]);
            }
        }
        Ok(ranges)
    }
}

// MSSpwIndex's double-precision overload uses strict comparisons at both
// the window and channel boundaries. Channel order may be descending.
fn overlap(centres: &[f64], widths: &[f64], lo: f64, hi: f64) -> MsResult<Option<(usize, usize)>> {
    if centres.len() != widths.len() {
        return Err(invalid("Inconsistent CHAN_WIDTH length"));
    }
    if centres.is_empty() || lo > hi {
        return Ok(None);
    }
    let min = centres.iter().copied().fold(f64::INFINITY, f64::min);
    let max = centres.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    if lo < min && hi > max {
        return Ok(Some((0, centres.len() - 1)));
    }
    if ![lo, hi].iter().any(|x| *x > min && *x < max) {
        return Ok(None);
    }
    let mut hits = centres
        .iter()
        .zip(widths)
        .enumerate()
        .filter_map(|(i, (&centre, &width))| {
            let half = width.abs() * 0.5;
            (centre + half > lo && centre - half < hi).then_some(i)
        });
    Ok(hits
        .next()
        .map(|first| (first, hits.next_back().unwrap_or(first))))
}

#[cfg(test)]
mod tests {
    use super::overlap;
    #[test]
    fn descending_channels_overlap_only_by_positive_width() {
        let select = |lo, hi| overlap(&[4., 3., 2., 1.], &[-1.; 4], lo, hi).unwrap();
        assert_eq!(select(1.5, 3.5), Some((1, 2)));
        assert_eq!(select(1.49, 3.5), Some((1, 3)));
        assert_eq!(select(0., 5.), Some((0, 3)));
        assert_eq!(select(5., 6.), None);
    }
}
