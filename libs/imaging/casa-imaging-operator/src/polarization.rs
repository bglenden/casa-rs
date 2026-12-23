// SPDX-License-Identifier: LGPL-3.0-or-later
//! Correlation-to-grid polarization routing and the image-domain Stokes
//! basis, pinned to CASA (`FTMachine::initMaps`, `StokesImageUtil`,
//! `CStokesVector`).

use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use num_complex::Complex64;

use crate::error::OperatorError;

/// Feed basis of the selected correlations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedBasis {
    /// Values are already Stokes parameters.
    Stokes,
    /// Orthogonal X/Y receptors.
    Linear,
    /// Orthogonal R/L receptors.
    Circular,
}

/// One grid polarization plane in CASA's complex-image representation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GridPolarization {
    /// One correlation (or one Stokes parameter when the data are Stokes).
    Correlation(Correlation),
    /// Stokes I gridded directly: both parallel hands feed one plane and
    /// their weights both count in its `sumwt` (CASA `isIOnly`).
    StokesI,
}

/// Correlation routing in both directions of the operator.
///
/// The adjoint grids each selected correlation into the grid plane
/// [`PolarizationRouting::pol_map`] names and converts the complex image
/// planes to the requested coordinates with
/// [`PolarizationRouting::to_requested`] (CASA `StokesImageUtil::To`,
/// real part taken). The forward transform expands requested model planes
/// to grid planes with [`PolarizationRouting::from_requested`]
/// (`StokesImageUtil::From`). A requested plane's `sumwt` follows
/// `StokesImageUtil::ToStokesSumWt` ([`SumwtSource`]). A grid plane no
/// selected correlation feeds stays empty, as CASA images Stokes Q and U of
/// parallel-hand data: zero planes with zero `sumwt`.
#[derive(Clone, Debug, PartialEq)]
pub struct PolarizationRouting {
    correlations: Vec<Correlation>,
    requested: Vec<PolarizationCoordinate>,
    grid: Vec<GridPolarization>,
    pol_map: Vec<Option<u8>>,
    feed: FeedBasis,
    to_requested: Vec<Complex64>,
    to_requested_psf: Vec<Complex64>,
    from_requested: Vec<Complex64>,
    sumwt_source: Vec<SumwtSource>,
}

/// The grid planes whose weight sums give a requested plane's `sumwt`, as
/// `StokesImageUtil::ToStokesSumWt` (with coordinates) forms it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SumwtSource {
    /// One grid plane's.
    Plane(usize),
    /// The smaller of two grid planes'.
    Min(usize, usize),
}

impl SumwtSource {
    /// This source's `sumwt` from each grid plane's, `plane`.
    pub fn sumwt(self, plane: impl Fn(usize) -> f64) -> f64 {
        match self {
            Self::Plane(gpol) => plane(gpol),
            Self::Min(first, second) => plane(first).min(plane(second)),
        }
    }
}

impl PolarizationRouting {
    /// Route the selected `correlations` (block order) to the `requested`
    /// image coordinates.
    ///
    /// Requested coordinates are all Stokes or all correlations, the
    /// selected correlations share one feed basis, every grid plane CASA's
    /// representation needs receives at least one selected correlation, and
    /// requested correlations must be selected.
    pub fn compile(
        correlations: &[Correlation],
        requested: &[PolarizationCoordinate],
    ) -> Result<Self, OperatorError> {
        Self::compile_planes(correlations, requested, true)
    }

    /// Route visibilities through saved Fourier planes in image order.
    /// A stored plane can be absent from the selected visibility products.
    pub fn from_saved_planes(
        correlations: &[Correlation],
        saved_planes: &[PolarizationCoordinate],
    ) -> Result<Self, OperatorError> {
        Self::compile_planes(correlations, saved_planes, false)
    }

    fn compile_planes(
        correlations: &[Correlation],
        requested: &[PolarizationCoordinate],
        require_all: bool,
    ) -> Result<Self, OperatorError> {
        let feed = feed_basis(correlations)?;
        if requested.is_empty() {
            return Err(OperatorError::Polarization {
                reason: "no polarization coordinate requested",
            });
        }
        if requested
            .iter()
            .enumerate()
            .any(|(index, coordinate)| requested[..index].contains(coordinate))
        {
            return Err(OperatorError::Polarization {
                reason: "requested polarization coordinates repeat",
            });
        }
        let stokes_requested = requested.iter().all(|coordinate| is_stokes(*coordinate));
        if !stokes_requested && requested.iter().any(|coordinate| is_stokes(*coordinate)) {
            return Err(OperatorError::Polarization {
                reason: "requested coordinates mix Stokes parameters and correlations",
            });
        }
        use PolarizationCoordinate::{StokesI, StokesU};
        // Legacy GridFT retains both Stokes planes. FTMachine::initMaps
        // finds I anywhere on that axis, then routes both parallel
        // hands to plane zero.
        let saved_iu = !require_all && matches!(requested, [StokesI, StokesU] | [StokesU, StokesI]);
        let parallel_iu = saved_iu && feed != FeedBasis::Stokes;
        let grid = if parallel_iu {
            requested
                .iter()
                .map(|&coordinate| {
                    if coordinate == StokesI {
                        GridPolarization::StokesI
                    } else {
                        GridPolarization::Correlation(Correlation::U)
                    }
                })
                .collect()
        } else if !stokes_requested {
            requested
                .iter()
                .map(|coordinate| {
                    let correlation = correlation_of(*coordinate);
                    (!require_all || correlations.contains(&correlation))
                        .then_some(GridPolarization::Correlation(correlation))
                        .ok_or(OperatorError::Polarization {
                            reason: "requested correlation is not selected",
                        })
                })
                .collect::<Result<Vec<_>, _>>()?
        } else if feed == FeedBasis::Stokes {
            requested
                .iter()
                .map(|coordinate| {
                    let correlation = correlation_of(*coordinate);
                    (!require_all || correlations.contains(&correlation))
                        .then_some(GridPolarization::Correlation(correlation))
                        .ok_or(OperatorError::Polarization {
                            reason: "requested Stokes parameter is not selected",
                        })
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            casa_correlation_representation(feed, requested)
        };
        let pol_map = correlations
            .iter()
            .map(|correlation| {
                if parallel_iu {
                    return correlation.is_parallel_hand().then_some(0);
                }
                grid.iter()
                    .position(|plane| match plane {
                        GridPolarization::Correlation(target) => target == correlation,
                        GridPolarization::StokesI => correlation.is_parallel_hand(),
                    })
                    .map(|index| index as u8)
            })
            .collect::<Vec<_>>();
        if (require_all || saved_iu) && pol_map.iter().all(Option::is_none) {
            return Err(OperatorError::Polarization {
                reason: "selected correlations feed no grid polarization",
            });
        }
        let coefficient_basis = if parallel_iu { FeedBasis::Stokes } else { feed };
        let to_requested = requested
            .iter()
            .flat_map(|coordinate| {
                grid.iter()
                    .map(|plane| to_coefficient(coefficient_basis, *coordinate, *plane))
            })
            .collect();
        let to_requested_psf = requested
            .iter()
            .flat_map(|coordinate| {
                grid.iter()
                    .map(|plane| psf_coefficient(coefficient_basis, requested, *coordinate, *plane))
            })
            .collect();
        let from_requested = grid
            .iter()
            .flat_map(|plane| {
                requested
                    .iter()
                    .map(|coordinate| from_coefficient(coefficient_basis, *plane, *coordinate))
            })
            .collect();
        let sumwt_source = requested
            .iter()
            .enumerate()
            .map(|(index, coordinate)| {
                if parallel_iu {
                    SumwtSource::Plane(index)
                } else if stokes_requested {
                    stokes_sumwt_source(feed, requested, index, grid.len())
                } else {
                    SumwtSource::Plane(
                        grid.iter()
                            .position(|plane| {
                                *plane == GridPolarization::Correlation(correlation_of(*coordinate))
                            })
                            .expect("requested correlations are grid planes"),
                    )
                }
            })
            .collect();
        Ok(Self {
            correlations: correlations.to_vec(),
            requested: requested.to_vec(),
            grid,
            pol_map,
            feed,
            to_requested,
            to_requested_psf,
            from_requested,
            sumwt_source,
        })
    }

    /// Selected correlations in block order.
    #[must_use]
    pub fn correlations(&self) -> &[Correlation] {
        &self.correlations
    }

    /// Requested image coordinates in output order.
    #[must_use]
    pub fn requested(&self) -> &[PolarizationCoordinate] {
        &self.requested
    }

    /// Grid polarization planes.
    #[must_use]
    pub fn grid(&self) -> &[GridPolarization] {
        &self.grid
    }

    /// Number of grid polarization planes.
    #[must_use]
    pub fn grid_pols(&self) -> usize {
        self.grid.len()
    }

    /// Grid plane fed by each selected correlation (`None`: not gridded).
    #[must_use]
    pub fn pol_map(&self) -> &[Option<u8>] {
        &self.pol_map
    }

    /// Feed basis of the selected correlations.
    #[must_use]
    pub const fn feed(&self) -> FeedBasis {
        self.feed
    }

    /// Coefficient of grid plane `gpol` in requested plane `requested`; the
    /// requested image is the real part of the sum.
    #[must_use]
    pub fn to_requested(&self, requested: usize, gpol: usize) -> Complex64 {
        self.to_requested[requested * self.grid.len() + gpol]
    }

    /// Coefficient of grid plane `gpol` in the PSF image of requested plane
    /// `requested` (CASA `StokesImageUtil::ToStokesPSF`): with one or two
    /// requested Stokes parameters every plane takes the parallel-hand sum,
    /// or the cross-hand sum for U and V on linear feeds and Q and U on
    /// circular feeds; with three or four, every plane takes the first
    /// parameter's conversion; a single-correlation grid, a Stokes grid or a
    /// request with a non-Stokes coordinate takes the data conversion.
    ///
    /// The operator forms its weight image with these coefficients too,
    /// whereas CASA applies `ToStokesPSF` to the PSF only; no kernel set
    /// with a weight image is installed before the AW and mosaic operators.
    #[must_use]
    pub fn to_requested_psf(&self, requested: usize, gpol: usize) -> Complex64 {
        self.to_requested_psf[requested * self.grid.len() + gpol]
    }

    /// Coefficient of requested model plane `requested` in grid plane `gpol`.
    #[must_use]
    pub fn from_requested(&self, gpol: usize, requested: usize) -> Complex64 {
        self.from_requested[gpol * self.requested.len() + requested]
    }

    /// The grid planes whose weight sums give requested plane `requested`'s
    /// `sumwt`.
    #[must_use]
    pub fn sumwt_source(&self, requested: usize) -> SumwtSource {
        self.sumwt_source[requested]
    }

    /// Whether every grid polarization plane transforms to a real-valued sky
    /// distribution and all polarization conversions are purely real, so
    /// the uv grid is Hermitian-symmetric.
    #[must_use]
    pub fn is_hermitian_real(&self) -> bool {
        let real_planes = self.grid.iter().all(|plane| match plane {
            GridPolarization::StokesI => true,
            GridPolarization::Correlation(correlation) => !matches!(
                correlation,
                Correlation::XY | Correlation::YX | Correlation::RL | Correlation::LR
            ),
        });
        real_planes
            && self
                .to_requested
                .iter()
                .chain(&self.to_requested_psf)
                .chain(&self.from_requested)
                .all(|coefficient| coefficient.im == 0.0)
    }

    /// Involution mapping each grid polarization `g` to its conjugate partner
    /// `p` under Hermitian half-plane reflection `u -> -u` (`M_p(l, m) =
    /// conj(M_g(l, m))`), or `None` when the routing is not closed under sky
    /// conjugation (e.g., a single cross-hand correlation `[RL]` or separate
    /// uncoupled cross-hand correlation images `[RL, LR]`).
    ///
    /// Returns `[0, 1, 2, 3]` for real-only routings, `[0, 2, 1, 3]` for
    /// 4-plane full-Stokes `IQUV`, and `[1, 0, 2, 3]` for 2-plane cross-hand
    /// Stokes pairs (`QU`, `UV`, `Q`, `U`, `V`). Unused lanes `>= grid_pols()`
    /// hold their own index.
    #[must_use]
    pub fn conj_partner(&self) -> Option<[u8; 4]> {
        if self.grid.len() > 4 {
            return None;
        }
        let mut partner = [0_u8, 1, 2, 3];
        for (g, &plane) in self.grid.iter().enumerate() {
            let expected = conjugate_grid_plane(plane);
            let p = self.grid.iter().position(|&other| other == expected)?;
            partner[g] = p as u8;
        }
        for g in 0..self.grid.len() {
            let p = usize::from(partner[g]);
            if usize::from(partner[p]) != g {
                return None;
            }
            for s in 0..self.requested.len() {
                if self.from_requested(p, s) != self.from_requested(g, s).conj()
                    || self.to_requested(s, p) != self.to_requested(s, g).conj()
                    || self.to_requested_psf(s, p) != self.to_requested_psf(s, g).conj()
                {
                    return None;
                }
            }
        }
        Some(partner)
    }

    /// Whether the polarization routing supports Hermitian half-plane gridding
    /// (either real-only self-conjugate planes or conjugate cross-hand pairs).
    #[must_use]
    pub fn has_hermitian_conjugation(&self) -> bool {
        self.conj_partner().is_some()
    }

    /// Whether Hermitian half-plane gridding couples at least one distinct
    /// conjugate cross-hand pair (`conj_partner[g] != g`).
    #[must_use]
    pub fn has_cross_hand_conjugation(&self) -> bool {
        self.conj_partner()
            .is_some_and(|partner| (0..self.grid.len()).any(|g| usize::from(partner[g]) != g))
    }
}

const fn conjugate_grid_plane(plane: GridPolarization) -> GridPolarization {
    use Correlation::{LR, RL, XY, YX};
    match plane {
        GridPolarization::StokesI => GridPolarization::StokesI,
        GridPolarization::Correlation(RL) => GridPolarization::Correlation(LR),
        GridPolarization::Correlation(LR) => GridPolarization::Correlation(RL),
        GridPolarization::Correlation(XY) => GridPolarization::Correlation(YX),
        GridPolarization::Correlation(YX) => GridPolarization::Correlation(XY),
        GridPolarization::Correlation(other) => GridPolarization::Correlation(other),
    }
}

/// `StokesImageUtil::ToStokesSumWt` for requested Stokes plane `index` of
/// `requested` over `grid_planes` grid planes, on physical feeds: one Stokes
/// parameter from two planes takes their smaller weight sum; two take
/// `min(c0, c1)` and `c1` (CASA's own pairing); four take
/// `min(RR, LL)` for I and V and `min(RL, LR)` for Q and U on circular feeds,
/// `min(XX, YY)` for I and Q and `min(XY, YX)` for U and V on linear ones.
/// One grid plane, data already in Stokes, and the combinations CASA's
/// function leaves unset take grid plane 0's.
fn stokes_sumwt_source(
    feed: FeedBasis,
    requested: &[PolarizationCoordinate],
    index: usize,
    grid_planes: usize,
) -> SumwtSource {
    use PolarizationCoordinate::{StokesI, StokesQ, StokesV};
    if feed == FeedBasis::Stokes {
        return SumwtSource::Plane(0);
    }
    match (requested.len(), grid_planes) {
        (1, 2) => SumwtSource::Min(0, 1),
        (2, 2) if index == 0 => SumwtSource::Min(0, 1),
        (2, 2) => SumwtSource::Plane(1),
        (4, 4) => match (feed, requested[index]) {
            (FeedBasis::Circular, StokesI | StokesV) | (FeedBasis::Linear, StokesI | StokesQ) => {
                SumwtSource::Min(0, 3)
            }
            _ => SumwtSource::Min(1, 2),
        },
        _ => SumwtSource::Plane(0),
    }
}

fn feed_basis(correlations: &[Correlation]) -> Result<FeedBasis, OperatorError> {
    let Some(first) = correlations.first() else {
        return Err(OperatorError::Polarization {
            reason: "no correlation selected",
        });
    };
    let feed = basis_of(*first)?;
    for (index, correlation) in correlations.iter().enumerate() {
        if basis_of(*correlation)? != feed {
            return Err(OperatorError::Polarization {
                reason: "selected correlations mix feed bases",
            });
        }
        if correlations[..index].contains(correlation) {
            return Err(OperatorError::Polarization {
                reason: "selected correlations repeat",
            });
        }
    }
    Ok(feed)
}

fn basis_of(correlation: Correlation) -> Result<FeedBasis, OperatorError> {
    match correlation {
        Correlation::I | Correlation::Q | Correlation::U | Correlation::V => Ok(FeedBasis::Stokes),
        Correlation::XX | Correlation::XY | Correlation::YX | Correlation::YY => {
            Ok(FeedBasis::Linear)
        }
        Correlation::RR | Correlation::RL | Correlation::LR | Correlation::LL => {
            Ok(FeedBasis::Circular)
        }
        _ => Err(OperatorError::Polarization {
            reason: "selected correlation is not a Stokes, linear or circular product",
        }),
    }
}

const fn is_stokes(coordinate: PolarizationCoordinate) -> bool {
    matches!(
        coordinate,
        PolarizationCoordinate::StokesI
            | PolarizationCoordinate::StokesQ
            | PolarizationCoordinate::StokesU
            | PolarizationCoordinate::StokesV
    )
}

const fn correlation_of(coordinate: PolarizationCoordinate) -> Correlation {
    match coordinate {
        PolarizationCoordinate::StokesI => Correlation::I,
        PolarizationCoordinate::StokesQ => Correlation::Q,
        PolarizationCoordinate::StokesU => Correlation::U,
        PolarizationCoordinate::StokesV => Correlation::V,
        PolarizationCoordinate::LinearXx => Correlation::XX,
        PolarizationCoordinate::LinearXy => Correlation::XY,
        PolarizationCoordinate::LinearYx => Correlation::YX,
        PolarizationCoordinate::LinearYy => Correlation::YY,
        PolarizationCoordinate::CircularRr => Correlation::RR,
        PolarizationCoordinate::CircularRl => Correlation::RL,
        PolarizationCoordinate::CircularLr => Correlation::LR,
        PolarizationCoordinate::CircularLl => Correlation::LL,
    }
}

/// CASA `StokesImageUtil::changeLabelsStokesToCorrStokes`: the complex
/// grid planes that serve a Stokes request on linear or circular feeds.
fn casa_correlation_representation(
    feed: FeedBasis,
    requested: &[PolarizationCoordinate],
) -> Vec<GridPolarization> {
    use Correlation::{LL, LR, RL, RR, XX, XY, YX, YY};
    use PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
    let planes = |list: &[Correlation]| {
        list.iter()
            .map(|correlation| GridPolarization::Correlation(*correlation))
            .collect::<Vec<_>>()
    };
    let all = match feed {
        FeedBasis::Linear => planes(&[XX, XY, YX, YY]),
        FeedBasis::Circular | FeedBasis::Stokes => planes(&[RR, RL, LR, LL]),
    };
    match (feed, requested) {
        (_, [StokesI]) => vec![GridPolarization::StokesI],
        (FeedBasis::Circular, [StokesQ] | [StokesU] | [StokesQ, StokesU]) => planes(&[RL, LR]),
        (FeedBasis::Circular, [StokesV] | [StokesI, StokesV]) => planes(&[RR, LL]),
        (FeedBasis::Linear, [StokesQ] | [StokesI, StokesQ]) => planes(&[XX, YY]),
        (FeedBasis::Linear, [StokesU] | [StokesV] | [StokesU, StokesV]) => planes(&[XY, YX]),
        _ => all,
    }
}

/// `StokesImageUtil::To` (`CStokesVector::applySlinInv` / `applyScircInv`):
/// the coefficient of one grid plane in one requested plane.
fn to_coefficient(
    feed: FeedBasis,
    requested: PolarizationCoordinate,
    plane: GridPolarization,
) -> Complex64 {
    use Correlation::{LL, LR, RL, RR, XX, XY, YX, YY};
    use PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
    let one = Complex64::new(1.0, 0.0);
    let half = Complex64::new(0.5, 0.0);
    let half_i = Complex64::new(0.0, 0.5);
    let correlation = match plane {
        GridPolarization::StokesI => {
            return if requested == StokesI {
                one
            } else {
                Complex64::default()
            };
        }
        GridPolarization::Correlation(correlation) => correlation,
    };
    if !is_stokes(requested) || feed == FeedBasis::Stokes {
        return if correlation_of(requested) == correlation {
            one
        } else {
            Complex64::default()
        };
    }
    match (feed, requested, correlation) {
        (FeedBasis::Linear, StokesI, XX | YY)
        | (FeedBasis::Linear, StokesQ, XX)
        | (FeedBasis::Linear, StokesU, XY | YX)
        | (FeedBasis::Circular, StokesI, RR | LL)
        | (FeedBasis::Circular, StokesQ, RL | LR)
        | (FeedBasis::Circular, StokesV, RR) => half,
        (FeedBasis::Linear, StokesQ, YY) | (FeedBasis::Circular, StokesV, LL) => -half,
        (FeedBasis::Linear, StokesV, YX) | (FeedBasis::Circular, StokesU, LR) => half_i,
        (FeedBasis::Linear, StokesV, XY) | (FeedBasis::Circular, StokesU, RL) => -half_i,
        _ => Complex64::default(),
    }
}

/// `StokesImageUtil::ToStokesPSF` on physical feeds: with one or two
/// requested Stokes parameters, every PSF plane comes from one Stokes row
/// of the data conversion (CASA applies the cross-hand rule to both planes
/// whenever either requested parameter is a cross-hand one); with more, every
/// plane is the first requested parameter's PSF (`sv(outMap(0))`), since the
/// grid holds more than one correlation.
fn psf_coefficient(
    feed: FeedBasis,
    requested_all: &[PolarizationCoordinate],
    requested: PolarizationCoordinate,
    plane: GridPolarization,
) -> Complex64 {
    use PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
    if feed == FeedBasis::Stokes
        || plane == GridPolarization::StokesI
        || !requested_all
            .iter()
            .all(|coordinate| is_stokes(*coordinate))
    {
        return to_coefficient(feed, requested, plane);
    }
    if requested_all.len() > 2 {
        return to_coefficient(feed, requested_all[0], plane);
    }
    let cross_hand = |coordinate: &PolarizationCoordinate| match feed {
        FeedBasis::Linear => matches!(coordinate, StokesU | StokesV),
        FeedBasis::Circular | FeedBasis::Stokes => matches!(coordinate, StokesQ | StokesU),
    };
    let row = if requested_all.iter().any(cross_hand) {
        match feed {
            FeedBasis::Linear => StokesU,
            FeedBasis::Circular | FeedBasis::Stokes => StokesQ,
        }
    } else {
        StokesI
    };
    to_coefficient(feed, row, plane)
}

/// `StokesImageUtil::From` (`CStokesVector::applySlin` / `applyScirc`): the
/// coefficient of one requested model plane in one grid plane.
fn from_coefficient(
    feed: FeedBasis,
    plane: GridPolarization,
    requested: PolarizationCoordinate,
) -> Complex64 {
    use Correlation::{LL, LR, RL, RR, XX, XY, YX, YY};
    use PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
    let one = Complex64::new(1.0, 0.0);
    let i = Complex64::new(0.0, 1.0);
    let correlation = match plane {
        GridPolarization::StokesI => {
            return if requested == StokesI {
                one
            } else {
                Complex64::default()
            };
        }
        GridPolarization::Correlation(correlation) => correlation,
    };
    if !is_stokes(requested) || feed == FeedBasis::Stokes {
        return if correlation_of(requested) == correlation {
            one
        } else {
            Complex64::default()
        };
    }
    match (feed, correlation, requested) {
        (FeedBasis::Linear, XX, StokesI | StokesQ)
        | (FeedBasis::Linear, YY, StokesI)
        | (FeedBasis::Linear, XY | YX, StokesU)
        | (FeedBasis::Circular, RR, StokesI | StokesV)
        | (FeedBasis::Circular, LL, StokesI)
        | (FeedBasis::Circular, RL | LR, StokesQ) => one,
        (FeedBasis::Linear, YY, StokesQ) | (FeedBasis::Circular, LL, StokesV) => -one,
        (FeedBasis::Linear, XY, StokesV) | (FeedBasis::Circular, RL, StokesU) => i,
        (FeedBasis::Linear, YX, StokesV) | (FeedBasis::Circular, LR, StokesU) => -i,
        _ => Complex64::default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Correlation::{LL, LR, RL, RR, XX, XY, YX, YY};
    use PolarizationCoordinate::{
        CircularLl, CircularRl, CircularRr, LinearXx, LinearXy, LinearYy, StokesI, StokesQ,
        StokesU, StokesV,
    };

    #[test]
    fn hermitian_real_identifies_real_image_plane_routings() {
        let real_cases = [
            (vec![XX, YY], vec![StokesI]),
            (vec![RR, LL], vec![StokesI]),
            (vec![XX, XY, YX, YY], vec![StokesI]),
            (vec![Correlation::I], vec![StokesI]),
            (vec![XX, YY], vec![StokesI, StokesQ]),
            (vec![RR, LL], vec![StokesI, StokesV]),
            (vec![XX, YY], vec![LinearXx, LinearYy]),
            (vec![RR, LL], vec![CircularRr, CircularLl]),
        ];
        for (corrs, req) in real_cases {
            let routing = PolarizationRouting::compile(&corrs, &req).expect("routing");
            assert!(
                routing.is_hermitian_real(),
                "expected hermitian-real for {corrs:?} -> {req:?}"
            );
        }

        let complex_cases = [
            (
                vec![XX, XY, YX, YY],
                vec![StokesI, StokesQ, StokesU, StokesV],
            ),
            (
                vec![RR, RL, LR, LL],
                vec![StokesI, StokesQ, StokesU, StokesV],
            ),
            (vec![XX, XY, YX, YY], vec![StokesU]),
            (vec![XX, XY, YX, YY], vec![StokesV]),
            (vec![RR, RL, LR, LL], vec![StokesQ]),
            (vec![RR, RL, LR, LL], vec![StokesU]),
            (vec![XX, XY, YX, YY], vec![LinearXy]),
            (vec![RR, RL, LR, LL], vec![CircularRl]),
        ];
        for (corrs, req) in complex_cases {
            let routing = PolarizationRouting::compile(&corrs, &req).expect("routing");
            assert!(
                !routing.is_hermitian_real(),
                "expected non-hermitian for {corrs:?} -> {req:?}"
            );
        }
    }

    #[test]
    fn conj_partner_identifies_real_paired_and_unsupported_cross_hand_routings() {
        use PolarizationCoordinate::{CircularLr, LinearYx};
        // Real-only routings: identity involution, no cross-hand swap.
        for (corrs, req) in [
            (vec![XX, YY], vec![StokesI]),
            (vec![RR, LL], vec![StokesI, StokesV]),
            (vec![XX, YY], vec![LinearXx, LinearYy]),
        ] {
            let routing = PolarizationRouting::compile(&corrs, &req).expect("routing");
            assert_eq!(routing.conj_partner(), Some([0, 1, 2, 3]));
            assert!(routing.has_hermitian_conjugation());
            assert!(!routing.has_cross_hand_conjugation());
        }

        // Full-Stokes IQUV and 3-Stokes / cross-hand pairs: conjugate swap involution.
        let paired_cases = [
            (
                vec![RR, RL, LR, LL],
                vec![StokesI, StokesQ, StokesU, StokesV],
                [0, 2, 1, 3],
            ),
            (
                vec![XX, XY, YX, YY],
                vec![StokesI, StokesQ, StokesU, StokesV],
                [0, 2, 1, 3],
            ),
            (vec![RR, RL, LR, LL], vec![StokesQ, StokesU], [1, 0, 2, 3]),
            (vec![RR, RL, LR, LL], vec![StokesQ], [1, 0, 2, 3]),
            (vec![RR, RL, LR, LL], vec![StokesU], [1, 0, 2, 3]),
            (vec![XX, XY, YX, YY], vec![StokesU, StokesV], [1, 0, 2, 3]),
            (vec![XX, XY, YX, YY], vec![StokesU], [1, 0, 2, 3]),
            (vec![XX, XY, YX, YY], vec![StokesV], [1, 0, 2, 3]),
            (vec![RR, RL, LR, LL], vec![StokesI, StokesQ], [0, 2, 1, 3]),
        ];
        for (corrs, req, expected) in paired_cases {
            let routing = PolarizationRouting::compile(&corrs, &req).expect("routing");
            assert_eq!(
                routing.conj_partner(),
                Some(expected),
                "unexpected conj_partner for {corrs:?} -> {req:?}"
            );
            assert!(routing.has_hermitian_conjugation());
            assert!(routing.has_cross_hand_conjugation());
        }

        // Single cross-hand or uncoupled correlation-space cross-hands must return None.
        let unsupported = [
            (vec![RR, RL, LR, LL], vec![CircularRl]),
            (vec![XX, XY, YX, YY], vec![LinearXy]),
            (vec![RR, RL, LR, LL], vec![CircularRl, CircularLr]),
            (vec![XX, XY, YX, YY], vec![LinearXy, LinearYx]),
        ];
        for (corrs, req) in unsupported {
            let routing = PolarizationRouting::compile(&corrs, &req).expect("routing");
            assert_eq!(
                routing.conj_partner(),
                None,
                "expected None conj_partner for {corrs:?} -> {req:?}"
            );
            assert!(!routing.has_hermitian_conjugation());
            assert!(!routing.has_cross_hand_conjugation());
        }
    }
}
