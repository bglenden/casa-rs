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
        let is_source = frame.eq_ignore_ascii_case("SOURCE");
        let target = if is_source {
            FrequencyRef::REST
        } else {
            frame.parse().map_err(invalid)?
        };
        if (channels && target != FrequencyRef::REST) || (table.is_empty() && !is_source) {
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

fn non_negative_index(value: i32, column: &str) -> MsResult<usize> {
    usize::try_from(value).map_err(|_| invalid(format!("Negative {column} value {value}")))
}

impl Observation {
    fn read(ms: &MeasurementSet, source: Source, field: usize) -> MsResult<Self> {
        if ms.row_count() == 0 {
            return Err(invalid("MeasurementSet has no MAIN rows"));
        }
        let engine = MsCalEngine::for_spectral_rewrite(ms)?;
        let main = ms.main_table();
        let time = TimeColumn::new(main);
        let first = time.get_mjd_seconds(0)?;
        if !first.is_finite() {
            return Err(invalid("MAIN TIME row 0 is not finite"));
        }
        let fields = main_ids::field_id(main);
        let ids = main_ids::data_desc_id(main);
        let dd = ms.data_description()?;
        let mut seen = BTreeSet::new();
        let mut epochs = vec![];
        for row in 0..ms.row_count() {
            let t = time.get_mjd_seconds(row)?;
            if !t.is_finite() {
                return Err(invalid(format!("MAIN TIME row {row} is not finite")));
            }
            let id = non_negative_index(ids.get(row)?, "DATA_DESC_ID")?;
            let field_id = non_negative_index(fields.get(row)?, "FIELD_ID")?;
            if seen.insert((t.to_bits(), field_id, id)) {
                let spw = non_negative_index(dd.spectral_window_id(id)?, "SPECTRAL_WINDOW_ID")?;
                epochs.push((t, field_id, spw));
            }
        }
        epochs.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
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
        let first_dd = non_negative_index(
            main_ids::data_desc_id(ms.main_table()).get(0)?,
            "DATA_DESC_ID",
        )?;
        let first_spw = non_negative_index(
            ms.data_description()?.spectral_window_id(first_dd)?,
            "SPECTRAL_WINDOW_ID",
        )?;
        let mut native = windows.frequency_reference(first_spw)?;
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
            if field != self.field {
                continue;
            }
            let current = windows.frequency_reference(id)?;
            if previous.replace((t.to_bits(), current)) == Some((t.to_bits(), current)) {
                continue;
            }
            if current == target {
                result[0] = result[0].min(edges[0]);
                result[1] = result[1].max(edges[1]);
                continue;
            }
            if current != native {
                native = current;
                converter = MFrequencyConverter::new(target, native);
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
///
/// # Errors
///
/// Returns an error if the MeasurementSet cannot be opened or has no MAIN rows,
/// if `frame`, `ephemeris`, `field`, or `request` is invalid, or if any
/// frequency conversion fails.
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
                let Some(channels) = range.channels() else {
                    continue;
                };
                let id = range.spw_id;
                let centres = windows.chan_freq(id)?;
                let widths = windows.chan_width(id)?;
                let mut edges = [f64::INFINITY, f64::NEG_INFINITY];
                for i in channels {
                    let centre = *centres
                        .get(i)
                        .ok_or_else(|| invalid("channel out of range"))?;
                    let width = *widths
                        .get(i)
                        .ok_or_else(|| invalid("missing channel width"))?;
                    if !centre.is_finite() || !width.is_finite() {
                        return Err(invalid("non-finite spectral window channel metadata"));
                    }
                    let half = width.abs() * 0.5;
                    edges[0] = edges[0].min(centre - half);
                    edges[1] = edges[1].max(centre + half);
                }
                if edges[0] > edges[1] {
                    continue;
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
///
/// # Errors
///
/// Returns an error if the MeasurementSet has no MAIN rows, if `frame`,
/// `field`, or any requested frequency interval is invalid, or if any
/// frequency conversion fails.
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
        if !edges[0].is_finite() || !edges[1].is_finite() || !width.is_finite() {
            return Err(invalid("frequency range and width must be finite"));
        }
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
    if lo.is_nan() || hi.is_nan() {
        return Err(invalid("Non-finite frequency bounds"));
    }
    if centres.iter().chain(widths).any(|value| !value.is_finite()) {
        return Err(invalid("Non-finite spectral window channel metadata"));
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
    use super::{Advice, Request, Source, advise, channel_intervals, overlap};
    use crate::{MeasurementSet, MeasurementSetBuilder, MsError};
    use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};

    fn make_record(columns: &[crate::column_def::ColumnDef]) -> RecordValue {
        RecordValue::new(
            columns
                .iter()
                .map(|c| RecordField::new(c.name, crate::test_helpers::default_value_for_def(c)))
                .collect(),
        )
    }

    fn build_two_field_ms(spw_frames: &[i32]) -> MeasurementSet {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let mut ant = make_record(crate::schema::antenna::REQUIRED_COLUMNS);
        ant.upsert("NAME", Value::Scalar(ScalarValue::String("A0".into())));
        ant.upsert(
            "POSITION",
            Value::Array(ArrayValue::Float64(
                ndarray::arr1(&[-1_601_185.4, -5_041_977.5, 3_554_875.9]).into_dyn(),
            )),
        );
        ms.subtable_mut(crate::SubtableId::Antenna)
            .unwrap()
            .add_row(ant)
            .unwrap();

        let mut obs = make_record(crate::schema::observation::REQUIRED_COLUMNS);
        for col in ["LOG", "SCHEDULE"] {
            obs.upsert(
                col,
                Value::Array(ArrayValue::String(
                    ndarray::ArrayD::from_shape_vec(vec![0], vec![]).unwrap(),
                )),
            );
        }
        obs.upsert(
            "TELESCOPE_NAME",
            Value::Scalar(ScalarValue::String("VLA".into())),
        );
        ms.observation_mut()
            .unwrap()
            .table_mut()
            .add_row(obs)
            .unwrap();

        for (i, ra) in [0.2_f64, 1.5_f64].into_iter().enumerate() {
            let mut field = make_record(crate::schema::field::REQUIRED_COLUMNS);
            field.upsert("NAME", Value::Scalar(ScalarValue::String(format!("F{i}"))));
            for col in ["DELAY_DIR", "PHASE_DIR", "REFERENCE_DIR"] {
                field.upsert(
                    col,
                    Value::Array(ArrayValue::Float64(
                        ndarray::arr2(&[[ra], [0.3]]).into_dyn(),
                    )),
                );
            }
            ms.field_mut().unwrap().table_mut().add_row(field).unwrap();
        }

        let mut pol = make_record(crate::schema::polarization::REQUIRED_COLUMNS);
        pol.upsert("NUM_CORR", Value::Scalar(ScalarValue::Int32(1)));
        pol.upsert(
            "CORR_TYPE",
            Value::Array(ArrayValue::Int32(ndarray::arr1(&[9]).into_dyn())),
        );
        pol.upsert(
            "CORR_PRODUCT",
            Value::Array(ArrayValue::Int32(ndarray::arr2(&[[0], [0]]).into_dyn())),
        );
        ms.polarization_mut()
            .unwrap()
            .table_mut()
            .add_row(pol)
            .unwrap();

        for (spw_id, &freq_ref) in spw_frames.iter().enumerate() {
            let base = 1.0e9 + spw_id as f64 * 1.0e7;
            let mut spw = make_record(crate::schema::spectral_window::REQUIRED_COLUMNS);
            spw.upsert("NUM_CHAN", Value::Scalar(ScalarValue::Int32(4)));
            spw.upsert("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(freq_ref)));
            spw.upsert("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(base)));
            spw.upsert(
                "CHAN_FREQ",
                Value::Array(ArrayValue::Float64(
                    ndarray::arr1(&[base, base + 1.0e6, base + 2.0e6, base + 3.0e6]).into_dyn(),
                )),
            );
            for col in ["CHAN_WIDTH", "EFFECTIVE_BW", "RESOLUTION"] {
                spw.upsert(
                    col,
                    Value::Array(ArrayValue::Float64(ndarray::arr1(&[1.0e6; 4]).into_dyn())),
                );
            }
            ms.spectral_window_mut()
                .unwrap()
                .table_mut()
                .add_row(spw)
                .unwrap();

            let mut dd = make_record(crate::schema::data_description::REQUIRED_COLUMNS);
            dd.upsert(
                "SPECTRAL_WINDOW_ID",
                Value::Scalar(ScalarValue::Int32(spw_id as i32)),
            );
            dd.upsert("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0)));
            ms.data_description_mut()
                .unwrap()
                .table_mut()
                .add_row(dd)
                .unwrap();
        }
        ms
    }

    fn add_main_row(ms: &mut MeasurementSet, time: f64, field_id: i32, ddid: i32) {
        let mut row = make_record(crate::schema::main_table::REQUIRED_COLUMNS);
        row.upsert("TIME", Value::Scalar(ScalarValue::Float64(time)));
        row.upsert("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(time)));
        row.upsert("FIELD_ID", Value::Scalar(ScalarValue::Int32(field_id)));
        row.upsert("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(ddid)));
        ms.main_table_mut().add_row(row).unwrap();
    }

    #[test]
    fn descending_channels_overlap_only_by_positive_width() {
        let select = |lo, hi| overlap(&[4., 3., 2., 1.], &[-1.; 4], lo, hi).unwrap();
        assert_eq!(select(1.5, 3.5), Some((1, 2)));
        assert_eq!(select(1.49, 3.5), Some((1, 3)));
        assert_eq!(select(0., 5.), Some((0, 3)));
        assert_eq!(select(5., 6.), None);
    }

    #[test]
    fn overlap_rejects_non_finite_inputs_and_empty_inverted_band() {
        assert!(overlap(&[1.0, 2.0], &[1.0, 1.0], f64::NAN, 2.0).is_err());
        assert!(overlap(&[1.0, f64::NAN], &[1.0, 1.0], 1.0, 2.0).is_err());
        assert!(overlap(&[1.0, 2.0], &[1.0, f64::INFINITY], 1.0, 2.0).is_err());
        assert_eq!(
            overlap(&[1.0, 2.0], &[1.0, 1.0], f64::INFINITY, f64::NEG_INFINITY).unwrap(),
            None
        );
    }

    #[test]
    fn empty_ms_and_non_finite_bands_fail_closed() {
        let empty = build_two_field_ms(&[5]);
        assert!(matches!(
            channel_intervals(&empty, 0, "LSRK", &[[1.0e9, 1.003e9]]),
            Err(MsError::InvalidInput(_))
        ));

        let mut ms = build_two_field_ms(&[1]);
        add_main_row(&mut ms, 5_184_000_000.0, 0, 0);
        assert!(matches!(
            channel_intervals(&ms, 0, "LSRK", &[[f64::NAN, 1.003e9]]),
            Err(MsError::InvalidInput(_))
        ));
        assert!(matches!(
            Source::new(&ms, 0, "source", "", false),
            Err(MsError::InvalidInput(_))
        ));
    }

    #[test]
    fn simultaneous_fields_and_mixed_frames_are_not_skipped_in_observed_band() {
        // SPW 0 = TOPO (5), SPW 1 = LSRK (1).
        let mut ms = build_two_field_ms(&[5, 1]);
        let t = 5_184_000_000.0;
        // Field 0 at t precedes field 1 at the exact same timestamp t and DDID 0,
        // and field 1 also observes SPW 1 (LSRK == target).
        add_main_row(&mut ms, t, 0, 0);
        add_main_row(&mut ms, t, 1, 0);
        add_main_row(&mut ms, t, 1, 1);

        let intervals = channel_intervals(&ms, 1, "LSRK", &[[1.010_5e9, 1.012_5e9]]).unwrap();
        assert_eq!(intervals.len(), 1);
        assert!(
            intervals[0].iter().any(|&[spw, ..]| spw == 1),
            "field 1 LSRK SPW must not be skipped: {intervals:?}"
        );

        // Verify field 1 also converts its TOPO SPW 0 at the shared timestamp t.
        let mut topo_only = build_two_field_ms(&[5]);
        add_main_row(&mut topo_only, t, 0, 0);
        add_main_row(&mut topo_only, t, 1, 0);
        let intervals =
            channel_intervals(&topo_only, 1, "LSRK", &[[1.000_5e9, 1.002_5e9]]).unwrap();
        assert!(
            !intervals[0].is_empty(),
            "field 1 must not be skipped when field 0 shares timestamp t"
        );
    }

    #[test]
    fn frequencies_request_respects_channel_step() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("step.ms");
        let mut ms = build_two_field_ms(&[1]); // LSRK: channels 1.000..1.003 GHz, width 1 MHz
        add_main_row(&mut ms, 5_184_000_000.0, 0, 0);
        ms.save_as(&path).unwrap();

        let Advice::Frequencies([lo, hi]) =
            advise(&path, 0, "LSRK", "", Request::Frequencies("0:0~3^2")).unwrap()
        else {
            panic!("expected Frequencies advice");
        };
        // Selected channels are 0 (1.000 GHz) and 2 (1.002 GHz), NOT 3 (1.003 GHz).
        assert!((lo - 0.999_5e9).abs() < 1.0);
        assert!((hi - 1.002_5e9).abs() < 1.0);
    }
}
