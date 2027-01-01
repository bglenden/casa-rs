// SPDX-License-Identifier: LGPL-3.0-or-later
//! Linear interpolation for EOP values.
//!
//! Interpolate the daily drift of UT1−UTC without spreading a leap second
//! over the preceding day.

use std::path::Path;

use super::{EopEntry, EopTable, EopValues, MeasuresDataError, RuntimeTable};

/// How `interpolate` resolves the boundary where a measured entry is followed
/// by a predicted entry.
#[derive(Debug, Clone, Copy)]
pub(crate) enum PredictedHandoff {
    /// Single-series table (e.g. `finals2000A.data`): bracket adjacent rows directly.
    SingleSeries,
    /// Separate measured and predicted IERS tables retaining the overlapping
    /// predicted entry matching the last measured MJD.
    Entry(EopEntry),
    /// Separate measured and predicted IERS tables without a predicted bracket
    /// covering the last measured MJD (matching casacore's `MeasIERS::get`).
    Missing,
}

pub(super) fn load_eop_from(root: &Path) -> Result<EopTable, MeasuresDataError> {
    let measured = RuntimeTable::open(&root.join("geodetic/IERSeop97"))?;
    let predicted = RuntimeTable::open(&root.join("geodetic/IERSpredict"))?;
    let measured_corrections = RuntimeTable::open(&root.join("geodetic/IERSeop2000"))?;
    let predicted_corrections = RuntimeTable::open(&root.join("geodetic/IERSpredict2000"))?;

    let measured_rows = eop_entries_from_table(&measured, &measured_corrections, false)?;
    let predicted_rows = eop_entries_from_table(&predicted, &predicted_corrections, true)?;
    let (combined, handoff) = combine_series(measured_rows, predicted_rows)?;
    EopTable::from_entries(combined, handoff)
}

fn eop_entries_from_table(
    table: &RuntimeTable,
    correction_table: &RuntimeTable,
    is_predicted: bool,
) -> Result<Vec<EopEntry>, MeasuresDataError> {
    let mjd = table.scalar_f64("MJD")?;
    let x = table.scalar_f64("x")?;
    let y = table.scalar_f64("y")?;
    let dut1 = table.scalar_f64("dUT1")?;
    let lod = table.scalar_f64("LOD")?;
    let correction_mjd = correction_table.scalar_f64("MJD")?;
    let dx = correction_table.scalar_f64("dX")?;
    let dy = correction_table.scalar_f64("dY")?;
    build_eop_entries(
        EopColumns {
            mjd: &mjd,
            x: &x,
            y: &y,
            dut1: &dut1,
            lod: &lod,
            correction_mjd: &correction_mjd,
            dx: &dx,
            dy: &dy,
        },
        is_predicted,
    )
}

struct EopColumns<'a> {
    mjd: &'a [f64],
    x: &'a [f64],
    y: &'a [f64],
    dut1: &'a [f64],
    lod: &'a [f64],
    correction_mjd: &'a [f64],
    dx: &'a [f64],
    dy: &'a [f64],
}

fn build_eop_entries(
    cols: EopColumns<'_>,
    is_predicted: bool,
) -> Result<Vec<EopEntry>, MeasuresDataError> {
    if cols.correction_mjd != cols.mjd {
        return Err(MeasuresDataError::TableRead(
            "legacy and IAU-2000 EOP tables have different MJD rows".to_string(),
        ));
    }
    let row_count = cols.mjd.len();
    if cols.x.len() != row_count
        || cols.y.len() != row_count
        || cols.dut1.len() != row_count
        || cols.lod.len() != row_count
        || cols.dx.len() != row_count
        || cols.dy.len() != row_count
    {
        return Err(MeasuresDataError::TableRead(
            "EOP column lengths do not match MJD row count".to_string(),
        ));
    }
    let mut entries = Vec::with_capacity(row_count);
    for row in 0..row_count {
        let day = cols.mjd[row];
        if !day.is_finite()
            || !cols.x[row].is_finite()
            || !cols.y[row].is_finite()
            || !cols.dut1[row].is_finite()
            || !cols.lod[row].is_finite()
            || !cols.dx[row].is_finite()
            || !cols.dy[row].is_finite()
        {
            return Err(MeasuresDataError::TableRead(format!(
                "non-finite EOP value at row {row}"
            )));
        }
        // MeasIERS::initMeas requires contiguous daily spacing so day offsets
        // index rows uniquely with no interior duplicates, swaps, or gaps.
        if row > 0 && day - cols.mjd[row - 1] != 1.0 {
            return Err(MeasuresDataError::TableRead(
                "EOP MJD span does not match the daily row count".to_string(),
            ));
        }
        entries.push(EopEntry {
            mjd: day,
            x_arcsec: cols.x[row],
            y_arcsec: cols.y[row],
            dut1_seconds: cols.dut1[row],
            lod_seconds: cols.lod[row],
            dx_mas: cols.dx[row] * 1000.0,
            dy_mas: cols.dy[row] * 1000.0,
            is_predicted,
        });
    }
    Ok(entries)
}

/// Combine measured and predicted daily series while retaining the overlapping
/// predicted entry at the last measured UTC day for `MeasIERS::get`-style handoff.
pub(crate) fn combine_series(
    mut measured: Vec<EopEntry>,
    predicted: Vec<EopEntry>,
) -> Result<(Vec<EopEntry>, PredictedHandoff), MeasuresDataError> {
    let Some(last_measured) = measured.last() else {
        return Ok((predicted, PredictedHandoff::SingleSeries));
    };
    let last_mjd = last_measured.mjd;
    if predicted
        .first()
        .is_some_and(|entry| entry.mjd > last_mjd + 1.0)
    {
        return Err(MeasuresDataError::TableRead(
            "predicted EOP table leaves a gap after measured EOP data".to_string(),
        ));
    }
    let handoff = match (
        find_daily_row(&predicted, last_mjd),
        find_daily_row(&predicted, last_mjd + 1.0),
    ) {
        (Some(entry), Some(_)) => PredictedHandoff::Entry(entry),
        _ => PredictedHandoff::Missing,
    };
    for entry in predicted {
        if entry.mjd > last_mjd {
            measured.push(entry);
        }
    }
    Ok((measured, handoff))
}

/// Look up an exact integer-day entry in a validated daily-spaced slice.
fn find_daily_row(entries: &[EopEntry], mjd: f64) -> Option<EopEntry> {
    let first = entries.first()?.mjd;
    if !mjd.is_finite() || mjd < first {
        return None;
    }
    let offset = mjd - first;
    if offset.fract() != 0.0 {
        return None;
    }
    let entry = entries.get(offset as usize)?;
    (entry.mjd == mjd).then_some(*entry)
}

/// Linearly interpolate EOP values at a given MJD from consecutive entries.
///
/// On the last measured UTC day of a two-table IERS snapshot, switch the lower
/// bracket to the overlapping predicted row (matching casacore's `MeasIERS::get`)
/// so the preceding day stays purely measured and the handoff day stays purely
/// predicted. Returns `None` if `mjd` is outside the table range or lacks a
/// required predicted handoff row.
pub(crate) fn interpolate(
    entries: &[EopEntry],
    handoff: &PredictedHandoff,
    mjd: f64,
) -> Option<EopValues> {
    if entries.is_empty() || !mjd.is_finite() {
        return None;
    }

    let first_mjd = entries[0].mjd;
    let last_mjd = entries[entries.len() - 1].mjd;

    if !(first_mjd..=last_mjd).contains(&mjd) {
        return None;
    }

    if mjd == last_mjd || entries.len() == 1 {
        // At the final entry — return it directly unless a two-table load
        // lacked a predicted bracket for the last measured UTC day.
        let e = &entries[entries.len() - 1];
        if !e.is_predicted && matches!(handoff, PredictedHandoff::Missing) {
            return None;
        }
        return Some(EopValues {
            dut1_seconds: e.dut1_seconds,
            x_arcsec: e.x_arcsec,
            y_arcsec: e.y_arcsec,
            dx_mas: e.dx_mas,
            dy_mas: e.dy_mas,
            is_predicted: e.is_predicted,
        });
    }

    // Fast O(1) hint for contiguous daily tables, with binary-search fallback
    // for non-daily finals2000A series or boundary rounding.
    let hint = ((mjd - first_mjd) as usize).min(entries.len() - 2);
    let idx = if entries[hint].mjd <= mjd && mjd < entries[hint + 1].mjd {
        hint
    } else {
        let next = entries.partition_point(|entry| entry.mjd <= mjd);
        if next == 0 || next >= entries.len() {
            return None;
        }
        next - 1
    };

    let e0 = &entries[idx];
    let e1 = &entries[idx + 1];
    let e0 = if !e0.is_predicted && e1.is_predicted {
        match handoff {
            PredictedHandoff::SingleSeries => e0,
            PredictedHandoff::Entry(predicted) => predicted,
            PredictedHandoff::Missing => return None,
        }
    } else {
        e0
    };

    let span = e1.mjd - e0.mjd;
    if !(span > 0.0 && span.is_finite()) {
        return None;
    }
    // Fractional position between the two entries
    let t = (mjd - e0.mjd) / span;

    // As in casacore's MeasIERS::get, remove the signed one-second step
    // from the upper sample. The new offset takes effect at midnight.
    let mut upper = e1.dut1_seconds;
    let change = upper - e0.dut1_seconds;
    if change.abs() > 0.5 {
        std::hint::cold_path();
        upper -= change.signum();
    }

    Some(EopValues {
        dut1_seconds: lerp(e0.dut1_seconds, upper, t),
        x_arcsec: lerp(e0.x_arcsec, e1.x_arcsec, t),
        y_arcsec: lerp(e0.y_arcsec, e1.y_arcsec, t),
        dx_mas: lerp(e0.dx_mas, e1.dx_mas, t),
        dy_mas: lerp(e0.dy_mas, e1.dy_mas, t),
        is_predicted: e0.is_predicted || e1.is_predicted,
    })
}

#[inline]
fn lerp(a: f64, b: f64, t: f64) -> f64 {
    a + t * (b - a)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_entry(mjd: f64, dut1: f64, is_predicted: bool) -> EopEntry {
        EopEntry {
            mjd,
            x_arcsec: 0.1,
            y_arcsec: 0.2,
            dut1_seconds: dut1,
            lod_seconds: 0.0,
            dx_mas: 0.0,
            dy_mas: 0.0,
            is_predicted,
        }
    }

    fn make_entries(dut1s: &[(f64, f64)]) -> Vec<EopEntry> {
        dut1s
            .iter()
            .map(|&(mjd, dut1)| make_entry(mjd, dut1, false))
            .collect()
    }

    #[test]
    fn interpolate_midpoint() {
        let entries = make_entries(&[(51544.0, 0.3), (51545.0, 0.5)]);
        let v = interpolate(&entries, &PredictedHandoff::SingleSeries, 51544.5).unwrap();
        assert!((v.dut1_seconds - 0.4).abs() < 1e-10);
    }

    #[test]
    fn interpolate_at_entry() {
        let entries = make_entries(&[(51544.0, 0.3), (51545.0, 0.5)]);
        let v = interpolate(&entries, &PredictedHandoff::SingleSeries, 51544.0).unwrap();
        assert!((v.dut1_seconds - 0.3).abs() < 1e-10);
    }

    #[test]
    fn interpolate_outside_range() {
        let entries = make_entries(&[(51544.0, 0.3), (51545.0, 0.5)]);
        assert!(interpolate(&entries, &PredictedHandoff::SingleSeries, 51543.0).is_none());
        assert!(interpolate(&entries, &PredictedHandoff::SingleSeries, 51546.0).is_none());
    }

    #[test]
    fn dut1_keeps_the_daily_drift_until_the_leap_takes_effect() {
        // IERSeop97 on 2016-12-31 and 2017-01-01. Only the 0.9464 ms
        // decrease is spread over the day. The extra second starts at midnight.
        let entries = make_entries(&[(57_753.0, -0.4077859), (57_754.0, 0.5912677)]);
        for (mjd, expected) in [
            (57_753.25, -0.4080225),
            (57_753.5, -0.4082591),
            (57_753.75, -0.4084957),
            (57_754.0, 0.5912677),
        ] {
            let value = interpolate(&entries, &PredictedHandoff::SingleSeries, mjd).unwrap();
            assert!(
                (value.dut1_seconds - expected).abs() < 1e-12,
                "{mjd}: {value:?}"
            );
        }
    }

    #[test]
    fn dut1_removes_a_negative_step_with_the_opposite_sign() {
        let entries = make_entries(&[(51_544.0, 0.8), (51_545.0, -0.202)]);
        let value = interpolate(&entries, &PredictedHandoff::SingleSeries, 51_544.75).unwrap();
        assert!((value.dut1_seconds - 0.7985).abs() < 1e-12);
    }

    #[test]
    fn interpolate_polar_motion() {
        let mut entries = make_entries(&[(51544.0, 0.3), (51545.0, 0.5)]);
        entries[0].x_arcsec = 0.1;
        entries[1].x_arcsec = 0.3;
        let v = interpolate(&entries, &PredictedHandoff::SingleSeries, 51544.5).unwrap();
        assert!((v.x_arcsec - 0.2).abs() < 1e-10);
    }

    #[test]
    fn predicted_handoff_preserves_measured_day_and_switches_at_midnight() {
        let entries = vec![
            make_entry(61_039.0, 0.074_452_1, false),
            make_entry(61_040.0, 0.074_166_3, false),
            make_entry(61_041.0, 0.077_543_4, true),
        ];
        let handoff = PredictedHandoff::Entry(make_entry(61_040.0, 0.076_827_8, true));

        let prev_mid = interpolate(&entries, &handoff, 61_039.5).unwrap();
        assert!(!prev_mid.is_predicted);
        assert!((prev_mid.dut1_seconds - 0.5 * (0.074_452_1 + 0.074_166_3)).abs() < 1e-12);

        let before_midnight = interpolate(&entries, &handoff, 61_040.0_f64.next_down()).unwrap();
        assert!(!before_midnight.is_predicted);
        assert!((before_midnight.dut1_seconds - 0.074_166_3).abs() < 1e-10);

        let at_handoff = interpolate(&entries, &handoff, 61_040.0).unwrap();
        assert!(at_handoff.is_predicted);
        assert!((at_handoff.dut1_seconds - 0.076_827_8).abs() < 1e-12);

        let handoff_mid = interpolate(&entries, &handoff, 61_040.5).unwrap();
        assert!(handoff_mid.is_predicted);
        assert!((handoff_mid.dut1_seconds - 0.5 * (0.076_827_8 + 0.077_543_4)).abs() < 1e-12);

        let last_row = interpolate(&entries, &handoff, 61_041.0).unwrap();
        assert!(last_row.is_predicted);
        assert!((last_row.dut1_seconds - 0.077_543_4).abs() < 1e-12);
        assert!(interpolate(&entries, &handoff, 61_041.5).is_none());
    }

    #[test]
    fn missing_predicted_handoff_returns_none_without_mixing_measured_and_predicted() {
        let entries = vec![
            make_entry(61_039.0, 0.074_452_1, false),
            make_entry(61_040.0, 0.074_166_3, false),
            make_entry(61_041.0, 0.077_543_4, true),
        ];
        let prev = interpolate(&entries, &PredictedHandoff::Missing, 61_039.5).unwrap();
        assert!(!prev.is_predicted);
        assert!(interpolate(&entries, &PredictedHandoff::Missing, 61_040.0).is_none());
        assert!(interpolate(&entries, &PredictedHandoff::Missing, 61_040.5).is_none());
        let next = interpolate(&entries, &PredictedHandoff::Missing, 61_041.0).unwrap();
        assert!(next.is_predicted);

        let measured_only = vec![
            make_entry(61_039.0, 0.074_452_1, false),
            make_entry(61_040.0, 0.074_166_3, false),
        ];
        assert!(interpolate(&measured_only, &PredictedHandoff::Missing, 61_039.5).is_some());
        assert!(interpolate(&measured_only, &PredictedHandoff::Missing, 61_040.0).is_none());
    }

    #[test]
    fn single_series_interpolates_across_measured_to_predicted_seam() {
        let entries = vec![
            make_entry(61_040.0, 0.074_166_3, false),
            make_entry(61_041.0, 0.077_543_4, true),
        ];
        let mid = interpolate(&entries, &PredictedHandoff::SingleSeries, 61_040.5).unwrap();
        assert!(mid.is_predicted);
        assert!((mid.dut1_seconds - 0.5 * (0.074_166_3 + 0.077_543_4)).abs() < 1e-12);
    }

    #[test]
    fn predicted_handoff_applies_leap_second_step_adjustment() {
        let entries = vec![
            make_entry(57_753.0, -0.407_785_9, false),
            make_entry(57_754.0, 0.591_267_7, true),
        ];
        let handoff = PredictedHandoff::Entry(make_entry(57_753.0, -0.407_700_0, true));
        let mid = interpolate(&entries, &handoff, 57_753.5).unwrap();
        assert!(mid.is_predicted);
        assert!((mid.dut1_seconds - 0.5 * (-0.407_700_0 + (0.591_267_7 - 1.0))).abs() < 1e-12);
    }

    #[test]
    fn interpolate_brackets_non_daily_gaps_accurately() {
        let two = make_entries(&[(51_544.0, 0.2), (51_546.0, 0.6)]);
        let mid = interpolate(&two, &PredictedHandoff::SingleSeries, 51_545.0).unwrap();
        assert!((mid.dut1_seconds - 0.4).abs() < 1e-12);

        let three = make_entries(&[(51_544.0, 0.2), (51_546.0, 0.6), (51_547.0, 0.9)]);
        let gap = interpolate(&three, &PredictedHandoff::SingleSeries, 51_545.0).unwrap();
        assert!((gap.dut1_seconds - 0.4).abs() < 1e-12);
        let next = interpolate(&three, &PredictedHandoff::SingleSeries, 51_546.5).unwrap();
        assert!((next.dut1_seconds - 0.75).abs() < 1e-12);
    }

    #[test]
    fn interpolate_rejects_non_finite_and_duplicate_mjd_brackets() {
        let entries = make_entries(&[(51_544.0, 0.2), (51_545.0, 0.4)]);
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(interpolate(&entries, &PredictedHandoff::SingleSeries, bad).is_none());
        }
        let dup = make_entries(&[(51_544.0, 0.2), (51_544.0, 0.4), (51_545.0, 0.6)]);
        let mid = interpolate(&dup, &PredictedHandoff::SingleSeries, 51_544.5).unwrap();
        assert!((mid.dut1_seconds - 0.5).abs() < 1e-12);
    }

    #[test]
    fn build_eop_entries_rejects_interior_duplicate_gap_swaps_and_non_finite() {
        let zeros3 = [0.0; 3];
        let dup_gap = [51_544.0, 51_544.0, 51_546.0];
        let err = build_eop_entries(
            EopColumns {
                mjd: &dup_gap,
                x: &zeros3,
                y: &zeros3,
                dut1: &zeros3,
                lod: &zeros3,
                correction_mjd: &dup_gap,
                dx: &zeros3,
                dy: &zeros3,
            },
            false,
        )
        .unwrap_err();
        assert!(err.to_string().contains("daily row count"), "{err}");

        let zeros4 = [0.0; 4];
        let swapped = [51_544.0, 51_546.0, 51_545.0, 51_547.0];
        assert!(
            build_eop_entries(
                EopColumns {
                    mjd: &swapped,
                    x: &zeros4,
                    y: &zeros4,
                    dut1: &zeros4,
                    lod: &zeros4,
                    correction_mjd: &swapped,
                    dx: &zeros4,
                    dy: &zeros4,
                },
                false,
            )
            .is_err()
        );

        let daily2 = [51_544.0, 51_545.0];
        let zeros2 = [0.0; 2];
        let nan_dut1 = [0.1, f64::NAN];
        assert!(
            build_eop_entries(
                EopColumns {
                    mjd: &daily2,
                    x: &zeros2,
                    y: &zeros2,
                    dut1: &nan_dut1,
                    lod: &zeros2,
                    correction_mjd: &daily2,
                    dx: &zeros2,
                    dy: &zeros2,
                },
                false,
            )
            .is_err()
        );
    }
}
