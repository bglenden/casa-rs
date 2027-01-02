// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::measures::direction::{DirectionRef, MDirection};

use casa_ms::MeasurementSet;
use casa_ms::derived::engine::MsCalEngine;

use super::clip_time::{read_clip_times, sort_iterator_rows};
use super::geometry::{GeometricFlagTarget, apply_geometric_flags, phase_center};
use super::{Cancellation, ChangeSet, FlaggingError, check_cancelled};

pub(super) fn apply(
    ms: &mut MeasurementSet,
    selected: &[usize],
    limits: [f64; 2],
    target: GeometricFlagTarget<'_>,
    path: &str,
) -> Result<ChangeSet, FlaggingError> {
    let outside = rows_outside_limits(ms, selected, limits, path, target.cancellation)?;
    apply_geometric_flags(ms, &outside, target)
}

fn rows_outside_limits(
    ms: &MeasurementSet,
    selected: &[usize],
    [lower, upper]: [f64; 2],
    path: &str,
    cancellation: Option<&Cancellation>,
) -> Result<Vec<usize>, FlaggingError> {
    if selected.is_empty() {
        return Ok(Vec::new());
    }
    let fail = |reason: String| FlaggingError::MutateFlags {
        path: path.to_owned(),
        reason,
    };
    let engine = MsCalEngine::new(ms)
        .and_then(|engine| engine.with_field_ephemerides(ms))
        .map_err(|error| fail(error.to_string()))?;
    let mut ordered = read_clip_times(ms, selected, path, cancellation)?;
    sort_iterator_rows(&mut ordered);
    let mut center: Option<(usize, MDirection)> = None;
    let mut cached_time: Option<u64> = None;
    let mut elevations = vec![None::<f64>; engine.num_antennas()];
    let mut outside = Vec::new();
    for row in ordered {
        check_cancelled(cancellation)?;
        let field = usize::try_from(row.field())
            .map_err(|_| fail(format!("negative FIELD_ID at row {}", row.row)))?;
        let time = row.time();
        let time_bits = if time == 0.0 {
            0.0_f64.to_bits()
        } else {
            time.to_bits()
        };
        // The visibility iterator refreshes the phase center on a field
        // change using its first selected timestamp. Every antenna frame
        // still uses the actual TIME of its visibility row.
        if center
            .as_ref()
            .is_none_or(|(previous, _)| *previous != field)
        {
            let direction =
                phase_center(ms, &engine, field, time).map_err(|error| fail(error.to_string()))?;
            center = Some((field, direction));
            elevations.fill(None);
        }
        if cached_time != Some(time_bits) {
            cached_time = Some(time_bits);
            elevations.fill(None);
        }
        let (_, direction) = center.as_ref().expect("current field has a phase center");
        let mut elevation = |antenna| -> Result<f64, FlaggingError> {
            let antenna = usize::try_from(antenna)
                .map_err(|_| fail(format!("negative antenna ID at row {}", row.row)))?;
            let slot = elevations.get_mut(antenna).ok_or_else(|| {
                fail(format!(
                    "antenna ID {antenna} exceeds antenna count {} at row {}",
                    engine.num_antennas(),
                    row.row
                ))
            })?;
            if let Some(value) = *slot {
                return Ok(value);
            }
            let frame = engine
                .antenna_frame(time, antenna)
                .map_err(|error| fail(error.to_string()))?;
            let angle = direction
                .convert_to(DirectionRef::AZEL, &frame)
                .map_err(|error| fail(error.to_string()))?;
            let degrees = angle.latitude_rad().to_degrees();
            *slot = Some(degrees);
            Ok(degrees)
        };
        let [first, second] = row.antennas();
        let left = elevation(first)?;
        let right = elevation(second)?;
        if left < lower || right < lower || left > upper || right > upper {
            outside.push(row.row);
        }
    }
    outside.sort_unstable();
    Ok(outside)
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{ScalarValue, Value};
    use tempfile::TempDir;

    use super::super::tile_scan_tests::build_fixture_ms;

    #[test]
    fn elevation_caches_by_timestamp_and_rejects_out_of_range_antenna() {
        let tmp = TempDir::new().unwrap();
        let ms_path = build_fixture_ms(tmp.path(), "elev_cache.ms", false);
        let mut ms = MeasurementSet::open(&ms_path).unwrap();
        let rows: Vec<usize> = (0..ms.row_count()).collect();
        let path = ms_path.display().to_string();

        // Full horizon [-90, 90] flags nothing; inverted [90, -90] flags everything.
        assert!(
            rows_outside_limits(&ms, &rows, [-90.0, 90.0], &path, None)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            rows_outside_limits(&ms, &rows, [90.0, -90.0], &path, None).unwrap(),
            rows
        );

        // Out-of-range antenna ID returns a clean MutateFlags error.
        let mut writer = ms
            .main_table_mut()
            .row_accessor_mut()
            .prepare(&["ANTENNA2"])
            .unwrap();
        let slot = writer.column_index("ANTENNA2").unwrap();
        writer.seek(0).unwrap();
        writer
            .set_value_at(slot, Value::Scalar(ScalarValue::Int32(99)))
            .unwrap();
        drop(writer);
        let err = rows_outside_limits(&ms, &[0], [0.0, 90.0], &path, None).unwrap_err();
        assert!(err.to_string().contains("exceeds antenna count"), "{err}");
    }
}
