// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration and calibration records for single-dish MeasurementSets.

use std::cmp::Ordering;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};

use casa_core::Complex32;
use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use ndarray::{Array2, ArrayD, ShapeBuilder};

use super::metadata::{direction_cell, insert, state_row, without};
use super::{Basis, Direction, Integration, Plane, Weather};
use casa_ms::schema::{self, SubtableId};
use casa_ms::subtable_rows::{
    b, bool_array, complex_array, f, f32_array, i, i32_array, row_from_defs, string_array,
    subtable_mut,
};
use casa_ms::{MeasurementSet, MsError, MsResult, OptionalMainColumn};

#[derive(Clone, Copy)]
struct OrderedF64(f64);

impl OrderedF64 {
    fn new(value: f64) -> Self {
        Self(if value == 0.0 { 0.0 } else { value })
    }
}

impl PartialEq for OrderedF64 {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0) == Ordering::Equal
    }
}

impl Eq for OrderedF64 {}

impl PartialOrd for OrderedF64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedF64 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

fn canonical_f32_bits(value: f32) -> u32 {
    if value == 0.0 {
        0.0_f32.to_bits()
    } else if value.is_nan() {
        f32::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

impl PartialEq for Weather {
    fn eq(&self, other: &Self) -> bool {
        self.0
            .iter()
            .zip(other.0)
            .all(|(&a, b)| canonical_f32_bits(a) == canonical_f32_bits(b))
    }
}

impl Eq for Weather {}

impl Hash for Weather {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for value in self.0 {
            canonical_f32_bits(value).hash(state);
        }
    }
}

struct UniqueSpans<T> {
    entries: Vec<(T, TimeSpan)>,
    buckets: HashMap<u64, Vec<usize>>,
}

impl<T> Default for UniqueSpans<T> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            buckets: HashMap::new(),
        }
    }
}

impl<T: Eq + Hash> UniqueSpans<T> {
    fn update(&mut self, value: T, span: TimeSpan) {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        let key = hasher.finish();
        if let Some(indices) = self.buckets.get(&key)
            && let Some(&index) = indices
                .iter()
                .find(|&&index| self.entries[index].0 == value)
        {
            let previous = &mut self.entries[index].1;
            let lower = previous.time - previous.interval / 2.;
            let upper = previous.time + previous.interval / 2.;
            let start = lower.min(span.time - span.interval / 2.);
            let end = upper.max(span.time + span.interval / 2.);
            if start != lower || end != upper {
                *previous = TimeSpan {
                    time: (start + end) / 2.,
                    interval: end - start,
                };
            }
            return;
        }
        let index = self.entries.len();
        self.entries.push((value, span));
        self.buckets.entry(key).or_default().push(index);
    }
}

pub(super) struct Writer {
    pub(super) ms: MeasurementSet,
    column: OptionalMainColumn,
    descriptions: HashMap<(i32, i32), i32>,
    polarizations: HashMap<Vec<i32>, i32>,
    states: HashMap<(&'static str, i32), i32>,
    feeds: HashMap<(i32, i32, i32, Basis), i32>,
    reference_feed: Option<i32>,
    pointing: BTreeMap<(i32, OrderedF64), (Direction, f64)>,
    weather: UniqueSpans<(i32, Weather)>,
    calibration: UniqueSpans<Calibration>,
}

#[derive(Clone, Copy)]
struct TimeSpan {
    time: f64,
    interval: f64,
}

struct Temperatures {
    spectral: bool,
    width: usize,
    count: usize,
    values: Vec<f32>,
}

impl PartialEq for Temperatures {
    fn eq(&self, other: &Self) -> bool {
        self.spectral == other.spectral
            && self.width == other.width
            && self.count == other.count
            && self.values.len() == other.values.len()
            && self
                .values
                .iter()
                .zip(&other.values)
                .all(|(&a, &b)| canonical_f32_bits(a) == canonical_f32_bits(b))
    }
}

impl Eq for Temperatures {}

impl Hash for Temperatures {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.spectral.hash(state);
        self.width.hash(state);
        self.count.hash(state);
        self.values.len().hash(state);
        for &value in &self.values {
            canonical_f32_bits(value).hash(state);
        }
    }
}

#[derive(Eq, Hash, PartialEq)]
struct Calibration {
    antenna: i32,
    feed: i32,
    window: i32,
    system: Temperatures,
    calibration: Option<Temperatures>,
}

impl Writer {
    pub(super) fn new(ms: MeasurementSet, column: OptionalMainColumn) -> Self {
        Self {
            ms,
            column,
            descriptions: HashMap::new(),
            polarizations: HashMap::new(),
            states: HashMap::new(),
            feeds: HashMap::new(),
            reference_feed: None,
            pointing: BTreeMap::new(),
            weather: UniqueSpans::default(),
            calibration: UniqueSpans::default(),
        }
    }

    pub(super) fn write(
        &mut self,
        row: &Integration,
        planes: BTreeMap<usize, Plane>,
        channels: usize,
    ) -> MsResult<()> {
        let indices = planes.keys().copied().collect::<Vec<_>>();
        let correlations = row.basis.correlations(&indices)?;
        if planes.values().any(|plane| {
            plane.data.len() != channels
                || plane
                    .flag
                    .as_ref()
                    .is_some_and(|flags| flags.len() != channels)
        }) {
            return Err(MsError::InvalidInput(format!(
                "Imported spectral window {} expects {channels} channels",
                row.window
            )));
        }
        let codes = correlations
            .iter()
            .map(|&(code, _)| code)
            .collect::<Vec<_>>();
        let polarization = self.polarization_id(&codes)?;
        let description = self.description_id(row.window, polarization)?;
        self.record_feed(row)?;
        self.record_pointing(row);
        self.record_conditions(row, &correlations, &planes, channels);
        let state = match self.states.get(&row.state) {
            Some(&state) => state,
            None => {
                let state = state_row(&mut self.ms, row.state.0, row.state.1)?;
                self.states.insert(row.state, state);
                state
            }
        };
        let data = main_row(
            row,
            description,
            state,
            &correlations,
            &planes,
            channels,
            self.column,
        )?;
        self.ms.main_table_mut().add_row(data)?;
        Ok(())
    }

    fn polarization_id(&mut self, codes: &[i32]) -> MsResult<i32> {
        if let Some(&id) = self.polarizations.get(codes) {
            return Ok(id);
        }
        let n = codes.len();
        let num_corr = i32::try_from(n)
            .map_err(|_| MsError::InvalidInput("Imported polarization count exceeds i32".into()))?;
        let pairs = codes
            .iter()
            .map(|&code| match code {
                6 | 10 => [0, 1], // RL and XY
                7 | 11 => [1, 0], // LR and YX
                8 | 12 => [1, 1], // LL and YY
                _ => [0, 0],
            })
            .collect::<Vec<_>>();
        let receptors = (0..2)
            .flat_map(|receptor| pairs.iter().map(move |pair| pair[receptor]))
            .collect::<Vec<_>>();
        let id = insert(
            &mut self.ms,
            SubtableId::Polarization,
            &[
                ("CORR_TYPE", i32_array(codes, vec![n])),
                ("CORR_PRODUCT", i32_array(&receptors, vec![2, n])),
                ("NUM_CORR", i(num_corr)),
            ],
        )?;
        self.polarizations.insert(codes.to_vec(), id);
        Ok(id)
    }

    fn description_id(&mut self, window: i32, polarization: i32) -> MsResult<i32> {
        if let Some(&id) = self.descriptions.get(&(window, polarization)) {
            return Ok(id);
        }
        let id = insert(
            &mut self.ms,
            SubtableId::DataDescription,
            &[
                ("POLARIZATION_ID", i(polarization)),
                ("SPECTRAL_WINDOW_ID", i(window)),
            ],
        )?;
        self.descriptions.insert((window, polarization), id);
        Ok(id)
    }

    fn record_feed(&mut self, row: &Integration) -> MsResult<()> {
        let basis = if row.basis == Basis::Circular {
            Basis::Circular
        } else {
            Basis::Linear
        };
        let key = (row.antenna, row.feed, row.window, basis);
        if let std::collections::hash_map::Entry::Vacant(entry) = self.feeds.entry(key) {
            let id = insert(
                &mut self.ms,
                SubtableId::Feed,
                &[
                    ("ANTENNA_ID", i(row.antenna)),
                    ("FEED_ID", i(row.feed)),
                    ("NUM_RECEPTORS", i(2)),
                    ("SPECTRAL_WINDOW_ID", i(row.window)),
                    (
                        "BEAM_OFFSET",
                        casa_ms::subtable_rows::f64_array(&[0.; 4], vec![2, 2]),
                    ),
                    ("POLARIZATION_TYPE", string_array(&basis.feeds(), vec![2])),
                    (
                        "POL_RESPONSE",
                        complex_array(&[Complex32::default(); 4], vec![2, 2]),
                    ),
                    (
                        "RECEPTOR_ANGLE",
                        casa_ms::subtable_rows::f64_array(&[0.; 2], vec![2]),
                    ),
                ],
            )?;
            entry.insert(id);
        }
        self.reference_feed.get_or_insert(row.feed);
        Ok(())
    }

    fn record_pointing(&mut self, row: &Integration) {
        if self.reference_feed == Some(row.feed) {
            self.pointing
                .entry((row.antenna, OrderedF64::new(row.time)))
                .or_insert((row.direction, row.interval));
        }
    }

    fn record_conditions(
        &mut self,
        row: &Integration,
        correlations: &[(i32, usize)],
        planes: &BTreeMap<usize, Plane>,
        channels: usize,
    ) {
        let time = TimeSpan {
            time: row.time,
            interval: row.interval,
        };
        if let Some(weather) = row.weather {
            self.weather.update((row.antenna, weather), time);
        }
        if !row.basis.has_parallel_hands() {
            return;
        }
        let hand_indices = correlations
            .iter()
            .map(|&(_, index)| index)
            .filter(|&index| index < 2);
        let hands = hand_indices
            .map(|index| &planes[&index])
            .collect::<Vec<_>>();
        let system = temperatures(&hands, channels, |plane| &plane.system_temperature);
        if let Some(system) = system {
            let mut calibration = Calibration {
                antenna: row.antenna,
                feed: row.feed,
                window: row.window,
                system,
                calibration: temperatures(&hands, channels, |plane| &plane.calibration_temperature),
            };
            if correlations.len() != hands.len() {
                calibration.system.reduce_to_scalars();
                if let Some(temperature) = &mut calibration.calibration {
                    temperature.reduce_to_scalars();
                }
            }
            self.calibration.update(calibration, time);
        }
    }

    pub(super) fn finish(mut self) -> MsResult<MeasurementSet> {
        let pointing = subtable_mut(&mut self.ms, SubtableId::Pointing)?;
        for ((antenna, time), (direction, interval)) in self.pointing {
            let (degree, direction) = direction_cell(direction);
            let record = row_from_defs(
                schema::pointing::REQUIRED_COLUMNS,
                &[
                    ("ANTENNA_ID", i(antenna)),
                    ("TIME", f(time.0)),
                    ("INTERVAL", f(interval)),
                    ("NUM_POLY", i(degree)),
                    ("DIRECTION", direction),
                ],
            );
            pointing.add_row(without(record, &["TARGET"]))?;
        }
        let weather = subtable_mut(&mut self.ms, SubtableId::Weather)?;
        for ((antenna, sample), span) in self.weather.entries {
            let mut row = row_from_defs(
                schema::weather::REQUIRED_COLUMNS,
                &[
                    ("ANTENNA_ID", i(antenna)),
                    ("TIME", f(span.time)),
                    ("INTERVAL", f(span.interval)),
                ],
            );
            for (name, value) in [
                "TEMPERATURE",
                "PRESSURE",
                "REL_HUMIDITY",
                "WIND_SPEED",
                "WIND_DIRECTION",
            ]
            .into_iter()
            .zip(sample.0)
            {
                row.upsert(name, Value::Scalar(ScalarValue::Float32(value)));
            }
            weather.add_row(row)?;
        }
        let syscal = subtable_mut(&mut self.ms, SubtableId::SysCal)?;
        for (sample, span) in self.calibration.entries {
            let mut row = row_from_defs(
                schema::syscal::REQUIRED_COLUMNS,
                &[
                    ("ANTENNA_ID", i(sample.antenna)),
                    ("TIME", f(span.time)),
                    ("INTERVAL", f(span.interval)),
                    ("FEED_ID", i(sample.feed)),
                    ("SPECTRAL_WINDOW_ID", i(sample.window)),
                ],
            );
            sample.system.add_cell(&mut row, "TSYS", "TSYS_SPECTRUM");
            if let Some(temperature) = sample.calibration {
                temperature.add_cell(&mut row, "TCAL", "TCAL_SPECTRUM");
            }
            syscal.add_row(row)?;
        }
        Ok(self.ms)
    }
}

fn main_row(
    row: &Integration,
    description: i32,
    state: i32,
    correlations: &[(i32, usize)],
    planes: &BTreeMap<usize, Plane>,
    channels: usize,
    column: OptionalMainColumn,
) -> MsResult<RecordValue> {
    let ordered = correlations
        .iter()
        .map(|&(_, plane)| &planes[&plane])
        .collect::<Vec<_>>();
    let count = ordered.len();
    let full = count == 4 && row.basis.has_parallel_hands();
    let data = visibility_data(&ordered, channels, full, column)?;
    let flags = if ordered.iter().all(|plane| plane.flag.is_none()) {
        Array2::<bool>::default((count, channels).f()).into_dyn()
    } else {
        let flagged =
            |plane: &Plane, channel| plane.flag.as_ref().is_some_and(|flags| flags[channel]);
        channel_major(&ordered, channels, |plane, channel| {
            if full && plane.index >= 2 {
                flagged(ordered[1], channel) || flagged(ordered[2], channel)
            } else {
                flagged(plane, channel)
            }
        })?
    };
    let noise = f32_array(&[1.; 4][..count], vec![count]);
    let mut record = row_from_defs(
        schema::main_table::REQUIRED_COLUMNS,
        &[
            ("TIME", f(row.time)),
            ("TIME_CENTROID", f(row.time)),
            ("INTERVAL", f(row.interval)),
            ("EXPOSURE", f(row.interval)),
            ("SCAN_NUMBER", i(row.scan)),
            ("ANTENNA1", i(row.antenna)),
            ("ANTENNA2", i(row.antenna)),
            ("FIELD_ID", i(row.field)),
            ("FEED1", i(row.feed)),
            ("FEED2", i(row.feed)),
            ("DATA_DESC_ID", i(description)),
            ("STATE_ID", i(state)),
            ("FLAG_ROW", b(planes.values().any(|plane| plane.flag_row))),
            ("FLAG_CATEGORY", bool_array(&[], vec![0, 0, 0])),
            ("WEIGHT", noise.clone()),
            ("SIGMA", noise),
        ],
    );
    record.upsert("FLAG", Value::Array(ArrayValue::Bool(flags)));
    record.upsert(column.name(), data);
    Ok(record)
}

fn visibility_data(
    planes: &[&Plane],
    channels: usize,
    full: bool,
    column: OptionalMainColumn,
) -> MsResult<Value> {
    if column == OptionalMainColumn::FloatData {
        if full {
            return Err(MsError::InvalidInput(
                "Full-polarization cross-hand spectra require complex DATA column".into(),
            ));
        }
        let data = channel_major(planes, channels, |plane, channel| plane.data[channel])?;
        return Ok(Value::Array(ArrayValue::Float32(data)));
    }
    let data = channel_major(planes, channels, |plane, channel| {
        match (full, plane.index) {
            (true, 2) => Complex32::new(planes[1].data[channel], planes[2].data[channel]),
            (true, 3) => Complex32::new(planes[1].data[channel], -planes[2].data[channel]),
            _ => Complex32::new(plane.data[channel], 0.),
        }
    })?;
    Ok(Value::Array(ArrayValue::Complex32(data)))
}

/// Construct contiguous casacore-order cells directly from the input planes.
fn channel_major<T>(
    planes: &[&Plane],
    channels: usize,
    sample: impl Fn(&Plane, usize) -> T,
) -> MsResult<ArrayD<T>> {
    let total = planes
        .len()
        .checked_mul(channels)
        .ok_or_else(|| MsError::InvalidInput("Visibility cell size overflow".into()))?;
    let mut values = Vec::new();
    values
        .try_reserve_exact(total)
        .map_err(|_| MsError::InvalidInput("Cannot allocate visibility cell".into()))?;
    for channel in 0..channels {
        values.extend(planes.iter().map(|plane| sample(plane, channel)));
    }
    Array2::from_shape_vec((planes.len(), channels).f(), values)
        .map(Array2::into_dyn)
        .map_err(|error| MsError::InvalidInput(error.to_string()))
}

fn temperatures(
    hands: &[&Plane],
    channels: usize,
    extract: impl Fn(&Plane) -> &[f32],
) -> Option<Temperatures> {
    let inputs = hands.iter().map(|plane| extract(plane)).collect::<Vec<_>>();
    if channels > 1
        && !inputs
            .iter()
            .any(|values| values.iter().any(|&value| value > 0.))
    {
        return None;
    }
    let spectral = channels == 1
        || inputs
            .iter()
            .any(|values| values.len() == channels && values[1..].iter().any(|&value| value > 0.));
    let width = if spectral { channels } else { 1 };
    let values = inputs
        .into_iter()
        .flat_map(|input| {
            (0..width).map(move |channel| {
                if channel == 0 || input.len() == channels {
                    input.get(channel).copied().unwrap_or(-1.)
                } else {
                    -1.
                }
            })
        })
        .collect::<Vec<_>>();
    if values.iter().all(|&value| value == 0.) || values.iter().all(|&value| value == 1.) {
        return None;
    }
    Some(Temperatures {
        spectral,
        width,
        count: hands.len(),
        values,
    })
}

impl Temperatures {
    fn add_cell(self, row: &mut RecordValue, scalar: &str, array: &str) {
        if self.spectral {
            row.upsert(array, f32_array(&self.values, vec![self.count, self.width]));
        } else {
            row.upsert(scalar, f32_array(&self.values, vec![self.count]));
        }
    }

    fn reduce_to_scalars(&mut self) {
        self.values = self.values.iter().step_by(self.width).copied().collect();
        self.spectral = false;
        self.width = 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::single_dish_import::{Antenna, ImportHeader, Window, metadata};

    fn test_writer(column: OptionalMainColumn) -> Writer {
        let mut windows = BTreeMap::new();
        windows.insert(
            0,
            Window {
                channels: 2,
                frame: 1,
                reference_channel: 0.0,
                reference_frequency: 1.0e11,
                increment: 1.0e6,
            },
        );
        let header = ImportHeader {
            antenna: vec![Antenna {
                name: String::from("NRO-BEAM0"),
                station: String::new(),
                position: [0.0; 3],
                diameter: 45.0,
            }],
            direction_frame: "J2000",
            telescope: String::from("NRO"),
            observer: String::new(),
            project: String::new(),
            range: [-200.0, 50.0],
            data_unit: String::from("K"),
            windows,
        };
        let ms = metadata::create(&header, column, &[], &[]).unwrap();
        Writer::new(ms, column)
    }

    fn integration(time: f64, weather: Option<Weather>) -> Integration {
        Integration {
            time,
            interval: 2.0,
            scan: 1,
            antenna: 0,
            field: 0,
            feed: 0,
            window: 0,
            basis: Basis::Linear,
            state: ("OBSERVE_TARGET#ON_SOURCE,POSITION_SWITCH", 1),
            direction: Direction {
                position: [1.0, 0.5],
                rate: [0.0, 0.0],
            },
            weather,
        }
    }

    fn plane(index: usize, value: f32) -> Plane {
        Plane {
            index,
            data: vec![value, value + 1.0],
            flag: None,
            flag_row: false,
            system_temperature: vec![100.0],
            calibration_temperature: Vec::new(),
        }
    }

    #[test]
    fn pointing_orders_negative_and_zero_timestamps_chronologically() {
        let mut writer = test_writer(OptionalMainColumn::FloatData);
        for time in [50.0, -10.0, -0.0, -200.0, 0.0] {
            let planes = BTreeMap::from([(0, plane(0, 1.0))]);
            writer.write(&integration(time, None), planes, 2).unwrap();
        }
        let ms = writer.finish().unwrap();
        let pointing = ms.pointing().unwrap();
        assert_eq!(pointing.row_count(), 4);
        let times = (0..pointing.row_count())
            .map(|row| {
                match pointing
                    .table()
                    .row_accessor()
                    .row(row)
                    .unwrap()
                    .get("TIME")
                {
                    Some(Value::Scalar(ScalarValue::Float64(v))) => *v,
                    other => panic!("unexpected TIME cell: {other:?}"),
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(times, vec![-200.0, -10.0, 0.0, 50.0]);
    }

    #[test]
    fn unique_spans_merges_canonical_floats_and_preserves_insertion_order() {
        let mut spans = UniqueSpans::default();
        let w_pos = (0, Weather([0.0, 1000.0, 50.0, f32::NAN, 1.0]));
        let w_neg = (0, Weather([-0.0, 1000.0, 50.0, f32::NAN, 1.0]));
        let w_other = (0, Weather([10.0, 1000.0, 50.0, 2.0, 1.0]));
        spans.update(
            w_pos,
            TimeSpan {
                time: 10.0,
                interval: 2.0,
            },
        );
        spans.update(
            w_other,
            TimeSpan {
                time: 12.0,
                interval: 2.0,
            },
        );
        spans.update(
            w_neg,
            TimeSpan {
                time: 20.0,
                interval: 2.0,
            },
        );
        assert_eq!(spans.entries.len(), 2);
        assert_eq!(spans.entries[0].0, w_pos);
        assert_eq!(spans.entries[0].1.time, 15.0);
        assert_eq!(spans.entries[0].1.interval, 12.0);
        assert_eq!(spans.entries[1].0, w_other);
    }

    #[test]
    fn writer_rejects_full_cross_hands_in_float_data_column() {
        let mut writer = test_writer(OptionalMainColumn::FloatData);
        let planes = BTreeMap::from([
            (0, plane(0, 1.0)),
            (1, plane(1, 2.0)),
            (2, plane(2, 3.0)),
            (3, plane(3, 4.0)),
        ]);
        assert!(writer.write(&integration(10.0, None), planes, 2).is_err());
    }
}
