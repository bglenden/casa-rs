// SPDX-License-Identifier: LGPL-3.0-or-later
//! The MSv2 adapter's pointing: the `POINTING` rows of the requested
//! antennas over the requested times (and each antenna's nearest row on
//! either side), read once as the production selected-observation source
//! reads them (`selected_pointing.rs`), as the boundary's series.

use casa_core::measures::direction::DirectionRef;
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_observation::{ObservationError, PointingDirection, PointingRequest, PointingSeries};
use casa_tables::Table;

use super::{Msv2Observation, catalogue, invalid, metadata, storage};
use crate::selected_pointing::SCALAR_SCAN_BYTES_PER_ROW;
use crate::subtables::direction_radians;
use crate::{MsError, PointingDirectionColumn, PointingReadPlan, SelectedPointingQueryDomain};

/// The most rows of `POINTING` scanned per block while reading. Each block
/// re-reads the storage manager's index (#949), so blocks are as large as a
/// sixteenth of the request's budget allows, up to this.
const SCAN_ROWS: usize = 1 << 16;

/// The polynomial terms a `POINTING` row may have (`NUM_POLY` + 1): the
/// bound the production imaging source plans with.
pub(crate) const POLYNOMIAL_TERMS: usize = 4;

/// The rows of `POINTING` scanned per block for a request of `budget`
/// bytes: a sixteenth of it, up to [`SCAN_ROWS`].
pub(crate) fn scan_rows(budget: usize) -> usize {
    (budget / 16 / SCALAR_SCAN_BYTES_PER_ROW).clamp(1, SCAN_ROWS)
}

/// Resolve per-axis radian conversion factors for `POINTING`'s direction
/// column, refusing malformed or non-angular `QuantumUnits`.
fn pointing_direction_radians(table: &Table, column: &str) -> Result<[f64; 2], ObservationError> {
    catalogue::require_no_measure_offset(table, column)?;
    if let Some(units) = table
        .column_keywords(column)
        .and_then(|keywords| keywords.get("QuantumUnits"))
    {
        match units {
            Value::Scalar(ScalarValue::String(unit)) if !unit.is_empty() => {}
            Value::Array(ArrayValue::String(values))
                if !values.is_empty() && values.iter().all(|unit| !unit.is_empty()) => {}
            _ => {
                return Err(invalid(format!(
                    "POINTING {column} QuantumUnits is empty or not a string array"
                )));
            }
        }
    }
    let scales = direction_radians(table, column)
        .map_err(|error| invalid(format!("POINTING {column}: {error}")))?;
    if !scales.iter().all(|scale| scale.is_finite() && *scale > 0.0) {
        return Err(invalid(format!(
            "POINTING {column} QuantumUnits produced a non-finite angular scale"
        )));
    }
    Ok(scales)
}

impl Msv2Observation {
    /// The most bytes a pointing query of this observation holds while it
    /// is read and once it is answered, whatever its antennas and times
    /// ([`casa_observation::Observation::pointing_bytes`]): every `POINTING`
    /// row taken as a candidate at four polynomial terms (the production
    /// source's bound), with one scan block of at most every row, and the
    /// series it gives. A [`PointingRequest`] with this budget is never
    /// refused for its size, and reads `POINTING` in blocks as large as a
    /// query may scan. Zero without a populated `POINTING` table. Also the
    /// rows of the scan block it holds: `POINTING`'s, up to [`SCAN_ROWS`].
    pub(super) fn pointing_bound(&self) -> Result<(usize, usize), ObservationError> {
        if self
            .ms
            .subtable(crate::SubtableId::Pointing)
            .is_none_or(|table| table.row_count() == 0)
        {
            return Ok((0, 1));
        }
        let mut domain = SelectedPointingQueryDomain::builder();
        for antenna in 0..self.catalogue.antennas.len() {
            let id = i32::try_from(antenna).map_err(|_| ObservationError::InvalidStore {
                reason: format!("antenna {antenna} beyond the MSv2 identifier range"),
            })?;
            domain.observe_row(id, id, 0.0).map_err(storage)?;
        }
        let Some(domain) = domain.finish().map_err(storage)? else {
            return Ok((0, 1));
        };
        let (catalog, scan_bytes_per_row) = self
            .ms
            .selected_pointing_catalog_requirements(&domain, POLYNOMIAL_TERMS)
            .map_err(storage)?;
        // A scan block holds at most the table's rows.
        let rows = SCAN_ROWS.min(catalog.source_rows_scanned()).max(1);
        // The series holds a time, an interval, an origin and two
        // coefficients a term per retained row. An AW query may additionally
        // hold the table row, coverage half-interval and nonpositive index.
        // The admitted catalog footprint covers those values.
        let bytes = catalog
            .construction_peak_bytes()
            .saturating_add(rows.saturating_mul(scan_bytes_per_row))
            .saturating_add(catalog.retained_bytes());
        Ok((bytes, rows))
    }

    /// [`casa_observation::Observation::pointing`]: an MSv2's times are its
    /// `TIME` values (its partitions' time origin is MJD 0), so the
    /// request's times are `POINTING`'s.
    pub(super) fn read_pointing(
        &self,
        request: &PointingRequest,
        aw_coverage: bool,
    ) -> Result<PointingSeries, ObservationError> {
        self.partition(request.partition)?;
        let (start, end) = (*request.times.start(), *request.times.end());
        if !(start.is_finite() && end.is_finite() && start <= end) {
            return Err(ObservationError::InvalidRequest {
                reason: format!("pointing times {start}..={end} s are not a finite span"),
            });
        }
        let mut domain = SelectedPointingQueryDomain::builder();
        for antenna in &request.antennas {
            let id = i32::try_from(antenna.0)
                .ok()
                .filter(|_| {
                    usize::try_from(antenna.0)
                        .ok()
                        .is_some_and(|idx| idx < self.catalogue.antennas.len())
                })
                .ok_or_else(|| ObservationError::InvalidRequest {
                    reason: format!("no antenna {antenna:?}"),
                })?;
            for time in [start, end] {
                domain.observe_row(id, id, time).map_err(storage)?;
            }
        }
        let pointing_table = self.ms.subtable(crate::SubtableId::Pointing);
        let store_has_pointing = pointing_table.is_some_and(|table| table.row_count() > 0);
        let Some(domain) = domain.finish().map_err(storage)? else {
            return Ok(PointingSeries {
                store_has_pointing,
                ..PointingSeries::empty(DirectionRef::J2000)
            });
        };
        let Some(pointing_table) = pointing_table.filter(|table| table.row_count() > 0) else {
            return Ok(PointingSeries {
                store_has_pointing: false,
                ..PointingSeries::empty(DirectionRef::J2000)
            });
        };
        let (column, column_name) = match request.direction {
            PointingDirection::Beam => (PointingDirectionColumn::Direction, "DIRECTION"),
            PointingDirection::Target => (PointingDirectionColumn::Target, "TARGET"),
        };
        for time_column in ["TIME", "INTERVAL", "TIME_ORIGIN"] {
            catalogue::require_units(pointing_table, time_column, "s")?;
        }
        for epoch_column in ["TIME", "TIME_ORIGIN"] {
            if metadata::epoch_scale(pointing_table, epoch_column)? != self.time_scale() {
                return Err(ObservationError::Unsupported {
                    what: "MSv2 POINTING times in a different epoch reference from MAIN",
                });
            }
        }
        let radians_per_unit = pointing_direction_radians(pointing_table, column_name)?;
        // A budget holding the whole bound holds its scan block, every row
        // up to `SCAN_ROWS`; a smaller one, a sixteenth of itself.
        let (bound, rows) = self.pointing_bound()?;
        let scan = if request.budget_bytes >= bound {
            rows
        } else {
            scan_rows(request.budget_bytes)
        };
        let plan = PointingReadPlan::new(scan, POLYNOMIAL_TERMS, request.budget_bytes.max(1))
            .map_err(storage)?
            .with_aw_coverage(aw_coverage);
        let series = self
            .ms
            .prepare_selected_pointing_catalog(column, &domain, plan)
            .map_err(|error| match error {
                MsError::OverBudget { required, .. } => ObservationError::OverBudget {
                    what: "an MSv2 pointing query",
                    required,
                    budget: request.budget_bytes,
                },
                error => ObservationError::InvalidStore {
                    reason: format!("POINTING: {error}"),
                },
            })?
            .series(aw_coverage, radians_per_unit)?;
        if series.antennas.values().any(|antenna| {
            antenna
                .coefficients()
                .iter()
                .any(|value| !value.is_finite())
        }) {
            return Err(invalid(format!(
                "POINTING.{column_name} contains a non-finite polynomial coefficient"
            )));
        }
        Ok(PointingSeries {
            store_has_pointing,
            ..series
        })
    }
}

#[cfg(test)]
mod tests {
    use casa_core::ArrayValue;
    use casa_observation::{AntennaId, PartitionId, PointingDirection, PointingRequest};

    use crate::MeasurementSet;
    use crate::observation_io::{OpenOptions, open};
    use casa_simulation::synthetic::{Antenna, Field, ObservationRequest, generate_unflagged};

    /// A simulated MSv2 whose `POINTING` rows differ by antenna: antenna 0's
    /// have a rate term, antenna 1's no interval, antenna 2's intervals
    /// that overlap, so a time between two rows is covered by both.
    fn fixture(root: &std::path::Path) -> std::path::PathBuf {
        let mut request = ObservationRequest::vla_ppdisk(
            root.join("unused.fits"),
            root.join("pointing.ms"),
            vec![
                Antenna::vla("VLA01", "N01", [-1_601_185.4, -5_041_977.5, 3_554_875.9]),
                Antenna::vla("VLA02", "N02", [-1_601_085.4, -5_041_977.5, 3_554_875.9]),
                Antenna::vla("VLA03", "N03", [-1_601_185.4, -5_041_877.5, 3_554_875.9]),
            ],
        );
        request.predict_model = false;
        request.duration_seconds = 60.0;
        request.integration_seconds = 10.0;
        // Fields of their own give a `POINTING` row per antenna and
        // integration.
        request.fields = vec![Field {
            name: "target".to_string(),
            phase_center_rad: [1.23, -0.45],
        }];
        generate_unflagged(&request).expect("simulate");
        let mut ms = MeasurementSet::open(&request.output_ms).expect("ms");
        {
            let mut pointing = ms.pointing_mut().expect("POINTING");
            for row in 0..pointing.row_count() {
                let antenna = pointing.as_ref().i32(row, "ANTENNA_ID").expect("antenna");
                match antenna {
                    0 => {
                        let [ra, dec] = match pointing.as_ref().array(row, "DIRECTION") {
                            Ok(ArrayValue::Float64(values)) => [values[[0, 0]], values[[1, 0]]],
                            other => panic!("DIRECTION is {other:?}"),
                        };
                        let terms = ndarray::arr2(&[[ra, 1e-6], [dec, -2e-6]]).into_dyn();
                        pointing.set_i32(row, "NUM_POLY", 1).expect("NUM_POLY");
                        pointing
                            .set_array(row, "DIRECTION", ArrayValue::Float64(terms))
                            .expect("DIRECTION");
                    }
                    1 => pointing.set_f64(row, "INTERVAL", 0.0).expect("INTERVAL"),
                    _ => pointing.set_f64(row, "INTERVAL", 25.0).expect("INTERVAL"),
                }
            }
        }
        ms.save().expect("save");
        request.output_ms
    }

    /// The covered cases come from CASA 6.7.6.14's VisBufferUtil AW
    /// lookup, with RA encoding the selected physical row. Each query has
    /// its own selection span, including zero-interval rows whose defining
    /// neighbour lies outside it. AW lookup is independent of query order.
    #[test]
    fn aw_covering_uses_casa_table_order_and_inferred_intervals() {
        use crate::SubtableId;
        use casa_core::{RecordField, RecordValue, ScalarValue, Value};

        let root = tempfile::tempdir().expect("root");
        let path = fixture(root.path());
        let mut ms = MeasurementSet::open(&path).expect("MS");
        let original_time = ms.pointing().unwrap().f64(0, "TIME").unwrap();
        let pointing = ms.subtable_mut(SubtableId::Pointing).unwrap();
        let old_rows: Vec<_> = (0..pointing.row_count()).collect();
        pointing
            .remove_rows(&old_rows)
            .expect("clear pointing fixture");
        let rows = [
            (0, 20.0, 30.0),
            (1, 100.0, -1.0),
            (0, 10.0, 30.0),
            (2, 30.0, 0.0),
            (1, 200.0, -1.0),
            (2, 0.0, 0.0),
            (2, 10.0, 0.0),
            (1, 160.0, 20.0),
        ];
        let ra = |row: usize| 0.5 + row as f64 / 100.0;
        for (row, (antenna, offset, interval)) in rows.into_iter().enumerate() {
            let time = original_time + offset;
            let direction = || {
                Value::Array(ArrayValue::Float64(
                    ndarray::arr2(&[[ra(row)], [0.0]]).into_dyn(),
                ))
            };
            let record = RecordValue::new(vec![
                RecordField::new("ANTENNA_ID", Value::Scalar(ScalarValue::Int32(antenna))),
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
                RecordField::new("TIME_ORIGIN", Value::Scalar(ScalarValue::Float64(time))),
                RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(interval))),
                RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("test".into()))),
                RecordField::new("TRACKING", Value::Scalar(ScalarValue::Bool(true))),
                RecordField::new("DIRECTION", direction()),
                RecordField::new("TARGET", direction()),
            ]);
            pointing.add_row(record).expect("add pointing row");
        }
        ms.save().expect("save");
        let observation = open(&path, &OpenOptions::default()).expect("open");
        // A shared scan must preserve both the physical-order coverage
        // and the nearest endpoints of each separate field query.
        let shared = observation
            .aw_pointing(&PointingRequest {
                partition: PartitionId(0),
                direction: PointingDirection::Beam,
                antennas: vec![AntennaId(0), AntennaId(1), AntennaId(2)],
                times: original_time + 5.0..=original_time + 195.0,
                budget_bytes: observation.pointing_bytes().expect("pointing bound"),
            })
            .unwrap();
        for (antenna, offset, covering, before, after) in [
            (0, 11.0, Some(0), Some(2), Some(0)),
            (1, 195.0, Some(4), Some(7), Some(4)),
            (2, 18.0, Some(6), Some(6), Some(3)),
            (2, 5.0, Some(5), Some(5), Some(6)),
            (1, 155.0, Some(7), Some(1), Some(7)),
            (2, 80.0, None, Some(3), None),
            (0, 11.0, Some(0), Some(2), Some(0)),
        ] {
            let time = original_time + offset;
            let antenna = AntennaId(antenna);
            let series = observation
                .aw_pointing(&PointingRequest {
                    partition: PartitionId(0),
                    direction: PointingDirection::Beam,
                    antennas: vec![antenna],
                    times: time..=time,
                    budget_bytes: observation.pointing_bytes().expect("pointing bound"),
                })
                .expect("aw pointing");
            let bracket = series.bracket(antenna, time).expect("bracket");
            let values = |bracket: casa_observation::PointingBracket| {
                [bracket.covering, bracket.before, bracket.after]
                    .map(|candidate| candidate.map(|candidate| candidate.direction_rad[0]))
            };
            let actual = values(bracket);
            assert_eq!(values(shared.bracket(antenna, time).unwrap()), actual);
            assert_eq!(
                actual,
                [covering, before, after].map(|row| row.map(ra)),
                "{antenna:?} at {offset}"
            );
        }
    }

    /// A lone zero or negative interval is usable at an arbitrary epoch.
    #[test]
    fn aw_lone_nonpositive_pointing_covers_the_entire_span() {
        let root = tempfile::tempdir().expect("root");
        let path = fixture(root.path());
        let mut ms = MeasurementSet::open(&path).expect("MS");
        let original_time = ms.pointing().unwrap().f64(0, "TIME").unwrap();
        let rows = (0..ms.pointing().unwrap().row_count())
            .filter(|&row| row > 0)
            .collect::<Vec<_>>();
        ms.subtable_mut(crate::SubtableId::Pointing)
            .unwrap()
            .remove_rows(&rows)
            .unwrap();
        let antenna_id = ms.pointing().unwrap().i32(0, "ANTENNA_ID").unwrap() as u32;
        let antenna = AntennaId(antenna_id);
        for interval in [0.0, -1.0] {
            ms.pointing_mut()
                .unwrap()
                .set_f64(0, "INTERVAL", interval)
                .unwrap();
            ms.save().unwrap();
            let observation = open(&path, &OpenOptions::default()).unwrap();
            let start = original_time - 1000.0;
            let end = original_time + 1000.0;
            let series = observation
                .aw_pointing(&PointingRequest {
                    partition: PartitionId(0),
                    direction: PointingDirection::Beam,
                    antennas: vec![antenna],
                    times: start..=end,
                    budget_bytes: observation.pointing_bytes().unwrap(),
                })
                .unwrap();
            for time in [start, end] {
                let covering = series.bracket(antenna, time).unwrap().covering.unwrap();
                assert_eq!(covering.time_s, original_time);
            }
        }
    }

    /// One `POINTING` row as the table states it.
    struct Row {
        antenna: i32,
        time_s: f64,
        interval_s: f64,
        origin_s: f64,
        /// `DIRECTION`'s terms, `[2, NUM_POLY + 1]`.
        terms: ndarray::Array2<f64>,
    }

    /// Every `POINTING` row of `path`, in table order.
    fn table_rows(path: &std::path::Path) -> Vec<Row> {
        let ms = MeasurementSet::open(path).expect("ms");
        let pointing = ms.pointing().expect("POINTING");
        (0..pointing.row_count())
            .map(|row| {
                let ArrayValue::Float64(terms) =
                    pointing.array(row, "DIRECTION").expect("DIRECTION").clone()
                else {
                    panic!("DIRECTION is Float64");
                };
                Row {
                    antenna: pointing.i32(row, "ANTENNA_ID").expect("ANTENNA_ID"),
                    time_s: pointing.f64(row, "TIME").expect("TIME"),
                    interval_s: pointing.f64(row, "INTERVAL").expect("INTERVAL"),
                    origin_s: pointing.f64(row, "TIME_ORIGIN").expect("TIME_ORIGIN"),
                    terms: terms.into_dimensionality().expect("[2, terms]"),
                }
            })
            .collect()
    }

    /// `row`'s direction at `time_s`: its polynomial about `TIME_ORIGIN`.
    fn direction_at(row: &Row, time_s: f64) -> [f64; 2] {
        let dt = time_s - row.origin_s;
        [0, 1].map(|axis| {
            row.terms
                .row(axis)
                .iter()
                .rev()
                .fold(0.0, |sum, term| sum * dt + term)
        })
    }

    /// `antenna`'s bracket at `time_s` read from `rows` one by one, as the
    /// boundary defines it ([`casa_observation::PointingBracket`]): the row
    /// whose interval holds the time, nearest it and then first in time
    /// order; the first row of the latest time at or before it; and the
    /// first row at or after it. Each is its time and its direction there.
    fn table_bracket(rows: &[Row], antenna: i32, time_s: f64) -> [Option<(f64, [f64; 2])>; 3] {
        let mut own: Vec<&Row> = rows.iter().filter(|row| row.antenna == antenna).collect();
        own.sort_by(|left, right| left.time_s.total_cmp(&right.time_s));
        let covering = own
            .iter()
            .filter(|row| {
                row.interval_s > 0.0 && (row.time_s - time_s).abs() <= 0.5 * row.interval_s
            })
            .min_by(|left, right| {
                (left.time_s - time_s)
                    .abs()
                    .total_cmp(&(right.time_s - time_s).abs())
            });
        let latest = own
            .iter()
            .rfind(|row| row.time_s <= time_s)
            .map(|row| row.time_s);
        let before = latest.and_then(|latest| own.iter().find(|row| row.time_s == latest));
        let after = own.iter().find(|row| row.time_s >= time_s);
        [covering, before, after].map(|row| row.map(|row| (row.time_s, direction_at(row, time_s))))
    }

    /// The boundary's MSv2 pointing brackets each (antenna, time) as the
    /// table states it, read row by row: the same covering, preceding and
    /// following rows, evaluated at the time to the same directions. The
    /// rows here are in time order for each antenna.
    #[test]
    fn brackets_are_the_tables_rows() {
        let root = tempfile::tempdir().expect("root");
        let path = fixture(root.path());
        let observation = open(&path, &OpenOptions::default()).expect("open");
        let grid = observation.grid(PartitionId(0), "base").expect("grid");
        let mut queries: Vec<f64> = grid
            .times_s
            .iter()
            .flat_map(|time| [time - 7.0, time - 5.0, *time, time + 3.0, time + 5.0])
            .collect();
        queries.extend([
            grid.times_s[0] - 30.0,
            grid.times_s[grid.times_s.len() - 1] + 30.0,
        ]);
        queries.sort_by(f64::total_cmp);
        let antennas: Vec<AntennaId> = (0..3).map(AntennaId).collect();
        let series = observation
            .pointing(&PointingRequest {
                partition: PartitionId(0),
                direction: PointingDirection::Beam,
                antennas: antennas.clone(),
                times: queries[0]..=queries[queries.len() - 1],
                budget_bytes: 1 << 20,
            })
            .expect("pointing");
        assert_eq!(series.terms, 2);
        let rows = table_rows(&path);
        let mut covered = [0; 3];
        for antenna in antennas {
            for time in &queries {
                let boundary = series.bracket(antenna, *time).expect("boundary");
                let boundary = [boundary.covering, boundary.before, boundary.after]
                    .map(|candidate| candidate.map(|c| (c.time_s, c.direction_rad)));
                let table = table_bracket(&rows, antenna.0 as i32, *time);
                for (got, want) in boundary.iter().zip(&table) {
                    match (got, want) {
                        (Some((got_time, got)), Some((want_time, want))) => {
                            assert_eq!(got_time, want_time, "{antenna:?} at {time}");
                            for (got, want) in got.iter().zip(want) {
                                assert!(
                                    (got - want).abs() <= 1e-15,
                                    "{antenna:?} at {time}: {got} against {want}"
                                );
                            }
                        }
                        (None, None) => {}
                        _ => panic!("{antenna:?} at {time}: {boundary:?} against {table:?}"),
                    }
                }
                covered[antenna.0 as usize] += usize::from(table[0].is_some());
            }
        }
        assert!(
            covered[0] > 0 && covered[2] > 0,
            "rows cover queries: {covered:?}"
        );
        assert_eq!(covered[1], 0, "rows of no interval cover nothing");
    }

    #[test]
    fn pointing_converts_deg_and_refuses_bad_units_offsets_scale_nan_and_zero_budget() {
        use crate::SubtableId;
        use casa_core::{RecordField, RecordValue, ScalarValue, Value};
        use casa_observation::ObservationError;

        let root = tempfile::tempdir().expect("root");
        let path = fixture(root.path());

        let set_kw = |ms: &mut MeasurementSet, column: &str, key: &str, value: Value| {
            let pointing = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
            let mut kw = pointing
                .column_keywords(column)
                .cloned()
                .unwrap_or_default();
            kw.upsert(key, value);
            pointing.set_column_keywords(column, kw);
        };

        // Verify degree QuantumUnits converts to radians accurately.
        {
            let before_obs = open(&path, &OpenOptions::default()).expect("open rad");
            let mut ms = MeasurementSet::open(&path).expect("open");
            let t0 = ms.pointing().unwrap().f64(0, "TIME").unwrap();
            {
                let pointing = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
                let rad_dir = match pointing
                    .cell_accessor(0, "DIRECTION")
                    .expect("dir")
                    .array()
                    .expect("array")
                {
                    ArrayValue::Float64(arr) => arr.clone(),
                    other => panic!("unexpected DIRECTION: {other:?}"),
                };
                let deg_dir = rad_dir.mapv(f64::to_degrees);
                pointing
                    .cell_accessor_mut(0, "DIRECTION")
                    .expect("dir mut")
                    .set(Value::Array(ArrayValue::Float64(deg_dir)))
                    .expect("set deg");
                // Keep only row 0 so every row matches the converted unit.
                let extra: Vec<_> = (1..pointing.row_count()).collect();
                pointing.remove_rows(&extra).expect("keep row 0");
            }
            let expected = before_obs
                .pointing(&PointingRequest {
                    partition: PartitionId(0),
                    direction: PointingDirection::Beam,
                    antennas: vec![AntennaId(0)],
                    times: t0..=t0,
                    budget_bytes: before_obs.pointing_bytes().expect("bound"),
                })
                .expect("rad pointing")
                .bracket(AntennaId(0), t0)
                .unwrap()
                .before
                .unwrap()
                .direction_rad;
            drop(before_obs);
            set_kw(
                &mut ms,
                "DIRECTION",
                "QuantumUnits",
                Value::Array(ArrayValue::String(
                    ndarray::ArrayD::from_shape_vec(
                        vec![2],
                        vec!["deg".to_string(), "deg".to_string()],
                    )
                    .expect("shape"),
                )),
            );
            ms.save().expect("save");

            let obs = open(&path, &OpenOptions::default()).expect("open deg");
            let zero_budget = obs.pointing(&PointingRequest {
                partition: PartitionId(0),
                direction: PointingDirection::Beam,
                antennas: vec![AntennaId(0)],
                times: t0..=t0,
                budget_bytes: 0,
            });
            assert!(
                matches!(
                    zero_budget,
                    Err(ObservationError::OverBudget { budget: 0, .. })
                ),
                "budget_bytes=0 must report budget=0, got {zero_budget:?}"
            );
            let series = obs
                .pointing(&PointingRequest {
                    partition: PartitionId(0),
                    direction: PointingDirection::Beam,
                    antennas: vec![AntennaId(0)],
                    times: t0..=t0,
                    budget_bytes: obs.pointing_bytes().expect("bound"),
                })
                .expect("deg pointing");
            let got = series.bracket(AntennaId(0), t0).unwrap().before.unwrap();
            assert!((got.direction_rad[0] - expected[0]).abs() < 1e-12);
            assert!((got.direction_rad[1] - expected[1]).abs() < 1e-12);
        }

        // Malformed QuantumUnits, non-angular QuantumUnits, RefOffMsr, TIME unit,
        // epoch-scale mismatch, and NaN coefficients are all refused.
        let check_refused = |mutate: &dyn Fn(&mut MeasurementSet)| {
            let dir = tempfile::tempdir().expect("dir");
            let ms_path = fixture(dir.path());
            let mut ms = MeasurementSet::open(&ms_path).expect("open");
            let t0 = ms.pointing().unwrap().f64(0, "TIME").unwrap();
            mutate(&mut ms);
            ms.save().expect("save");
            let obs = open(&ms_path, &OpenOptions::default()).expect("obs");
            obs.pointing(&PointingRequest {
                partition: PartitionId(0),
                direction: PointingDirection::Beam,
                antennas: vec![AntennaId(0)],
                times: t0..=t0,
                budget_bytes: obs.pointing_bytes().expect("bound"),
            })
            .expect_err("invalid POINTING metadata/value must be refused")
        };

        let _ = check_refused(&|ms| {
            set_kw(
                ms,
                "DIRECTION",
                "QuantumUnits",
                Value::Scalar(ScalarValue::Int32(7)),
            );
        });
        let _ = check_refused(&|ms| {
            set_kw(
                ms,
                "DIRECTION",
                "QuantumUnits",
                Value::Scalar(ScalarValue::String("m".into())),
            );
        });
        let _ = check_refused(&|ms| {
            set_kw(
                ms,
                "DIRECTION",
                "MEASINFO",
                Value::Record(RecordValue::new(vec![
                    RecordField::new(
                        "type",
                        Value::Scalar(ScalarValue::String("direction".into())),
                    ),
                    RecordField::new("Ref", Value::Scalar(ScalarValue::String("J2000".into()))),
                    RecordField::new(
                        "RefOffCol",
                        Value::Scalar(ScalarValue::String("OFF".into())),
                    ),
                ])),
            );
        });
        let _ = check_refused(&|ms| {
            set_kw(
                ms,
                "TIME",
                "QuantumUnits",
                Value::Scalar(ScalarValue::String("d".into())),
            );
        });
        let _ = check_refused(&|ms| {
            set_kw(
                ms,
                "TIME",
                "MEASINFO",
                Value::Record(RecordValue::new(vec![
                    RecordField::new("type", Value::Scalar(ScalarValue::String("epoch".into()))),
                    RecordField::new("Ref", Value::Scalar(ScalarValue::String("TAI".into()))),
                ])),
            );
        });
        let _ = check_refused(&|ms| {
            let mut pointing = ms.pointing_mut().unwrap();
            let bad = ndarray::arr2(&[[f64::NAN, 0.0], [0.0, 0.0]]).into_dyn();
            pointing
                .set_array(0, "DIRECTION", ArrayValue::Float64(bad))
                .unwrap();
        });

        // A 0-row POINTING table reports 0 pointing_bytes and answers budget=0.
        let empty_dir = tempfile::tempdir().expect("empty dir");
        let empty_path = fixture(empty_dir.path());
        let mut ms = MeasurementSet::open(&empty_path).expect("open");
        let all_rows: Vec<_> = (0..ms.pointing().unwrap().row_count()).collect();
        ms.subtable_mut(SubtableId::Pointing)
            .unwrap()
            .remove_rows(&all_rows)
            .expect("clear POINTING");
        ms.save().expect("save");
        let obs = open(&empty_path, &OpenOptions::default()).expect("open empty");
        assert_eq!(obs.pointing_bytes().expect("bound"), 0);
        let series = obs
            .pointing(&PointingRequest {
                partition: PartitionId(0),
                direction: PointingDirection::Beam,
                antennas: vec![AntennaId(0)],
                times: 0.0..=10.0,
                budget_bytes: 0,
            })
            .expect("empty POINTING succeeds at budget 0");
        assert!(!series.store_has_pointing);
        assert!(series.antennas.is_empty());
    }
}
