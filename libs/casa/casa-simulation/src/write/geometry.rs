// SPDX-License-Identifier: LGPL-3.0-or-later
//! The geometry of one integration: uvw, elevation and shadowing.
//!
//! As `NewMSSimulator::observe` does it, at the integration's centre with
//! the stored TIME read as UT1 (CASA's convention, so stored uvw agree with
//! CASA's at equal TIME):
//! - each antenna's uvw is that of the baseline from the observatory to the
//!   antenna (`UvwFrame`), and a row's is the second antenna's minus the
//!   first's;
//! - an antenna is flagged when the field is below the elevation limit at
//!   its position, or when another dish shadows it. Shadowing is charged to
//!   the antenna behind, where CASA's simulator charges the one in front
//!   (recorded in `docs/CASA (C++) bugs.md`);
//! - for `tsys-manual` noise, each antenna's airmass at the phase centre
//!   (`crate::corrupt::airmass`), as CASA's `VisIter::azel` gives the
//!   corruptor.

use std::sync::Arc;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MEpoch, MPosition, MeasFrame, MeasuresProvider, UvwFrame};
use casa_flagging::shadowing::{ProjectedBaseline, ShadowedAntenna, shadowed_antennas};

use crate::corrupt::{RowNoise, airmass};
use crate::session::array::Antenna;
use crate::session::error::{SimulatorError, SimulatorResult};
use crate::session::observe::PlannedScan;

/// The array's fixed geometry for a session.
pub(crate) struct ArrayGeometry<'a> {
    antennas: &'a [Antenna],
    positions: Vec<MPosition>,
    /// Unit geocentric zenith vector (`pos / |pos|`) for each antenna, or
    /// `[0.0; 3]` for a degenerate origin position.
    zeniths: Vec<[f64; 3]>,
    observatory: MPosition,
    measures: Arc<dyn MeasuresProvider>,
    /// Whether rows need their antennas' airmasses (`tsys-manual` noise).
    airmass: bool,
}

/// One MAIN row's geometry and weights.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct RowGeometry {
    pub(crate) antenna1: usize,
    pub(crate) antenna2: usize,
    pub(crate) uvw_m: [f64; 3],
    pub(crate) flagged: bool,
    pub(crate) sigma: f32,
    pub(crate) weight: f32,
    /// TIME, seconds: where gains and leakage take their solution.
    pub(crate) time_s: f64,
    /// The airmasses of ANTENNA1 and ANTENNA2 at the phase centre, when the
    /// geometry computes them ([`ArrayGeometry::with_airmass`]); NaN
    /// otherwise.
    pub(crate) airmass: [f32; 2],
    /// EXPOSURE, seconds.
    pub(crate) exposure_s: f64,
}

impl RowGeometry {
    /// What the row gives a noise term's σ, its antennas' dishes from
    /// `antennas`.
    pub(crate) fn noise(&self, antennas: &[Antenna]) -> RowNoise {
        RowNoise {
            time_s: self.time_s,
            antennas: [self.antenna1, self.antenna2],
            diameters_m: [
                antennas[self.antenna1].diameter_m,
                antennas[self.antenna2].diameter_m,
            ],
            airmass: self.airmass,
            exposure_s: self.exposure_s,
        }
    }
}

impl<'a> ArrayGeometry<'a> {
    /// The geometry of `antennas`, with uvw referred to `telescope`'s
    /// observatory, or to the first antenna for an unknown telescope.
    pub(crate) fn new(
        telescope: &str,
        antennas: &'a [Antenna],
        measures: Arc<dyn MeasuresProvider>,
    ) -> SimulatorResult<Self> {
        let positions = antennas
            .iter()
            .map(|antenna| {
                let [x, y, z] = antenna.position_itrf_m;
                MPosition::new_itrf(x, y, z)
            })
            .collect::<Vec<_>>();
        let zeniths = positions
            .iter()
            .map(|position| {
                let [x, y, z] = position.as_itrf();
                let radius = (x * x + y * y + z * z).sqrt();
                if radius == 0.0 {
                    [0.0; 3]
                } else {
                    [x / radius, y / radius, z / radius]
                }
            })
            .collect::<Vec<_>>();
        let observatory = MPosition::from_observatory_name(telescope, measures.as_ref())
            .ok()
            .flatten()
            .or_else(|| positions.first().cloned())
            .ok_or_else(|| SimulatorError::raised("no antennas"))?;
        Ok(Self {
            antennas,
            positions,
            zeniths,
            observatory,
            measures,
            airmass: false,
        })
    }

    /// The geometry, computing each row's airmasses when `airmass`.
    pub(crate) fn with_airmass(self, airmass: bool) -> Self {
        Self { airmass, ..self }
    }

    /// The rows of one integration of `scan` at stored TIME `time_s`, in
    /// CASA's order: antenna 1 ascending, then antenna 2 from antenna 1
    /// (autocorrelations written) or the next. `rows` holds the scan's
    /// [`PlannedRows::baseline_count`](crate::session::observe::PlannedRows::baseline_count)
    /// rows.
    ///
    /// The result depends only on the arguments, so integrations can be
    /// computed on any thread in any order.
    pub(crate) fn integration_rows(
        &self,
        scan: PlannedScan<'_>,
        time_s: f64,
        rows: &mut [RowGeometry],
    ) -> SimulatorResult<()> {
        let planned = scan.rows;
        debug_assert_eq!(rows.len(), planned.baseline_count());
        let count = planned.antenna_count;
        let antennas = &self.antennas[..count];
        // NewMSSimulator constructs MEpoch from Quantity(TIME, "s"). Its
        // precomputed seconds-to-days factor can differ from division by
        // one MJD ulp, enough to move a long baseline by a micrometre.
        let epoch = MEpoch::from_mjd_seconds(time_s, EpochRef::UT1);
        // At the pointing direction, as `NewMSSimulator` computes a moved
        // pointing's UVW, though its DATA is phased on the field (#884).
        let direction = self.feed_direction(scan, &epoch)?;
        let antenna_uvw: &[[f64; 3]] = if count == 1 {
            // A single dish only correlates with itself. Its projected
            // position cancels, so no UVW frame is needed.
            &[[0.0; 3]]
        } else {
            let frame = UvwFrame::new(
                direction,
                epoch.clone(),
                &self.observatory,
                self.measures.clone(),
            )
            .map_err(|error| SimulatorError::raised(format!("uvw at {time_s} s: {error}")))?;
            let observatory = self.observatory.as_itrf();
            &antennas
                .iter()
                .map(|antenna| {
                    let position = antenna.position_itrf_m;
                    frame.baseline_uvw([
                        observatory[0] - position[0],
                        observatory[1] - position[1],
                        observatory[2] - position[2],
                    ])
                })
                .collect::<Vec<_>>()
        };
        let largest_diameter = antennas
            .iter()
            .map(|antenna| antenna.diameter_m)
            .fold(0.0_f64, f64::max);
        let with_autocorrelations = planned.autocorrelation_weight > 0.0;
        let baselines = (0..count).flat_map(|antenna1| {
            let first = if with_autocorrelations {
                antenna1
            } else {
                antenna1 + 1
            };
            (first..count).map(move |antenna2| (antenna1, antenna2))
        });
        for (row, (antenna1, antenna2)) in rows.iter_mut().zip(baselines) {
            let uvw_m = [
                antenna_uvw[antenna2][0] - antenna_uvw[antenna1][0],
                antenna_uvw[antenna2][1] - antenna_uvw[antenna1][1],
                antenna_uvw[antenna2][2] - antenna_uvw[antenna1][2],
            ];
            let diameters = antennas[antenna1].diameter_m * antennas[antenna2].diameter_m;
            let sigma = (largest_diameter * largest_diameter / diameters) as f32;
            let mut weight = 1.0 / (sigma * sigma);
            if antenna1 == antenna2 {
                weight *= planned.autocorrelation_weight;
            }
            *row = RowGeometry {
                antenna1,
                antenna2,
                uvw_m,
                flagged: false,
                sigma,
                weight,
                time_s,
                airmass: [f32::NAN; 2],
                exposure_s: planned.integration_s,
            };
        }
        let shadowed = shadowed_antennas(
            count,
            rows.iter()
                .filter(|row| row.antenna1 != row.antenna2)
                .map(|row| ProjectedBaseline {
                    antenna1: row.antenna1,
                    antenna2: row.antenna2,
                    uvw_m: row.uvw_m,
                    diameter1_m: antennas[row.antenna1].diameter_m,
                    diameter2_m: antennas[row.antenna2].diameter_m,
                }),
            planned.shadow_fraction_limit,
            ShadowedAntenna::Behind,
        );
        // The elevation limit is applied where the antennas point
        // (`NewMSSimulator`'s per-antenna `azel`).
        let pointing = self.elevations(scan.scan.pointing_rad, &epoch, count)?;
        let limit = scan.rows.elevation_limit_rad;
        for row in rows.iter_mut() {
            row.flagged = shadowed[row.antenna1]
                || shadowed[row.antenna2]
                || pointing[row.antenna1] < limit
                || pointing[row.antenna2] < limit;
        }
        if self.airmass {
            // The corruptor's airmass is at the phase centre, which a moved
            // pointing leaves (#884).
            let airmasses: Vec<f32> = if scan.scan.phase_center_rad == scan.scan.pointing_rad {
                pointing
                    .iter()
                    .map(|&elevation| airmass(elevation))
                    .collect()
            } else {
                self.airmasses(scan.scan.phase_center_rad, time_s, count)?
            };
            for row in rows.iter_mut() {
                row.airmass = [airmasses[row.antenna1], airmasses[row.antenna2]];
            }
        }
        Ok(())
    }

    /// Rotate each feed's fixed antenna-frame offset at the current epoch.
    /// Recomputing from that fixed offset corrects CASA's accidental repeated
    /// rotation of the previous integration's offset.
    fn feed_direction(&self, scan: PlannedScan<'_>, epoch: &MEpoch) -> SimulatorResult<[f64; 2]> {
        let [mut x, mut y] = scan.rows.feed_offset_rad;
        if x == 0. && y == 0. {
            return Ok(scan.scan.pointing_rad);
        }
        let direction = MDirection::from_angles(
            scan.scan.pointing_rad[0],
            scan.scan.pointing_rad[1],
            DirectionRef::J2000,
        );
        if matches!(self.antennas[0].mount.as_str(), "alt-az" | "ALT-AZ") {
            let frame = MeasFrame::new()
                .with_epoch(epoch.clone())
                .with_position(self.positions[0].clone())
                .with_measures(self.measures.clone());
            let angle = direction
                .parallactic_angle(&frame)
                .map_err(|e| SimulatorError::raised(format!("feed rotation: {e}")))?;
            let (s, c) = angle.sin_cos();
            (x, y) = (c * x - s * y, s * x + c * y);
        }
        let shifted = casa_core::measures::ephemeris::offset_true_angle(&direction, [-x, y])
            .map_err(|e| SimulatorError::raised(format!("feed pointing: {e}")))?;
        let (longitude, latitude) = shifted.as_angles();
        Ok([longitude, latitude])
    }

    /// The airmass ([`airmass`]) of J2000 `direction_rad` at each of the
    /// first `count` antennas at stored TIME `time_s`, as `VisIter::azel`
    /// gives `AtmosCorruptor::simPar` its elevations.
    pub(crate) fn airmasses(
        &self,
        direction_rad: [f64; 2],
        time_s: f64,
        count: usize,
    ) -> SimulatorResult<Vec<f32>> {
        let epoch = MEpoch::from_mjd_seconds(time_s, EpochRef::UT1);
        Ok(self
            .elevations(direction_rad, &epoch, count)?
            .into_iter()
            .map(airmass)
            .collect())
    }

    /// The elevation (AZEL) of J2000 `direction_rad` at each of the first
    /// `count` antennas' positions at `epoch`, radians.
    fn elevations(
        &self,
        direction_rad: [f64; 2],
        epoch: &MEpoch,
        count: usize,
    ) -> SimulatorResult<Vec<f64>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let [ra, dec] = direction_rad;
        let direction = MDirection::from_angles(ra, dec, DirectionRef::J2000);
        let ref_pos = &self.positions[0];
        let ref_itrf = ref_pos.as_itrf();
        if ref_itrf == [0.0; 3] || self.zeniths[..count].contains(&[0.0; 3]) {
            return self.elevations_per_antenna(&direction, epoch, count);
        }
        // Convert J2000 -> ITRF once at antenna 0 so epoch/EOP lookups,
        // ephemeris, aberration, precession, nutation, and GAST run once per
        // integration instead of once per antenna. Using antenna 0 rather than
        // `self.observatory` keeps fresh sessions and `open_from_ms` (whose
        // telescope name resets to `"Unknown"`) bitwise identical. Longitude
        // cancels across HADEC <-> ITRF, leaving only each antenna's diurnal
        // aberration shift relative to antenna 0.
        const DIURNAL_ABERRATION_PER_M: f64 =
            2.0 * std::f64::consts::PI * 1.002_737_909_35 / (86_400.0 * 299_792_458.0);
        let frame = MeasFrame::new()
            .with_epoch(epoch.clone())
            .with_position(ref_pos.clone())
            .with_measures(self.measures.clone());
        let itrf = direction
            .convert_to(DirectionRef::ITRF, &frame)
            .map_err(|error| SimulatorError::raised(format!("elevation: {error}")))?
            .cosines();
        Ok(self.positions[..count]
            .iter()
            .zip(&self.zeniths[..count])
            .map(|(position, zenith)| {
                let pos = position.as_itrf();
                let shifted = [
                    itrf[0] + DIURNAL_ABERRATION_PER_M * (pos[0] - ref_itrf[0]),
                    itrf[1] + DIURNAL_ABERRATION_PER_M * (pos[1] - ref_itrf[1]),
                    itrf[2] + DIURNAL_ABERRATION_PER_M * (pos[2] - ref_itrf[2]),
                ];
                let inv_norm =
                    (shifted[0] * shifted[0] + shifted[1] * shifted[1] + shifted[2] * shifted[2])
                        .sqrt()
                        .recip();
                let unit = [
                    shifted[0] * inv_norm,
                    shifted[1] * inv_norm,
                    shifted[2] * inv_norm,
                ];
                let up = unit[0] * zenith[0] + unit[1] * zenith[1] + unit[2] * zenith[2];
                let hx = unit[0] - up * zenith[0];
                let hy = unit[1] - up * zenith[1];
                let hz = unit[2] - up * zenith[2];
                up.atan2((hx * hx + hy * hy + hz * hz).sqrt())
            })
            .collect())
    }

    fn elevations_per_antenna(
        &self,
        direction: &MDirection,
        epoch: &MEpoch,
        count: usize,
    ) -> SimulatorResult<Vec<f64>> {
        self.positions[..count]
            .iter()
            .map(|position| {
                let frame = MeasFrame::new()
                    .with_epoch(epoch.clone())
                    .with_position(position.clone())
                    .with_measures(self.measures.clone());
                let azel = direction
                    .convert_to(DirectionRef::AZEL, &frame)
                    .map_err(|error| SimulatorError::raised(format!("elevation: {error}")))?;
                Ok(azel.as_angles().1)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hoisted_itrf_elevations_match_per_antenna_azel_across_earth_baselines() {
        let antennas = [
            Antenna {
                name: "VLA1".into(),
                station: "W01".into(),
                mount: "ALT-AZ".into(),
                position_itrf_m: [-1_601_185.0, -5_041_977.0, 3_554_875.0],
                diameter_m: 25.0,
            },
            Antenna {
                name: "VLA2".into(),
                station: "W36".into(),
                mount: "ALT-AZ".into(),
                position_itrf_m: [-1_619_800.0, -5_050_100.0, 3_537_200.0],
                diameter_m: 25.0,
            },
            Antenna {
                name: "ALMA".into(),
                station: "A001".into(),
                mount: "ALT-AZ".into(),
                position_itrf_m: [2_225_061.0, -5_440_057.0, -2_481_681.0],
                diameter_m: 12.0,
            },
            Antenna {
                name: "EU".into(),
                station: "E1".into(),
                mount: "ALT-AZ".into(),
                position_itrf_m: [4_033_947.0, 486_990.0, 4_900_430.0],
                diameter_m: 100.0,
            },
        ];
        let measures = casa_test_support::deterministic_measures_provider();
        let geometry = ArrayGeometry::new("VLA", &antennas, measures).unwrap();
        let epoch = MEpoch::from_mjd_seconds(5_184_000_000.0, EpochRef::UT1);
        for direction_rad in [[0.0, 0.5], [2.6, 0.58], [4.1, -0.4], [1.2, 1.48]] {
            let direction =
                MDirection::from_angles(direction_rad[0], direction_rad[1], DirectionRef::J2000);
            let hoisted = geometry
                .elevations(direction_rad, &epoch, antennas.len())
                .unwrap();
            let reference = geometry
                .elevations_per_antenna(&direction, &epoch, antennas.len())
                .unwrap();
            for (index, (got, want)) in hoisted.iter().zip(&reference).enumerate() {
                assert!(
                    (got - want).abs() < 1e-11,
                    "antenna {index} dir {direction_rad:?}: hoisted={got} ref={want} diff={}",
                    (got - want).abs()
                );
            }
        }
    }
}
