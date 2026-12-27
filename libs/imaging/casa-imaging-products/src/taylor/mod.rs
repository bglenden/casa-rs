// SPDX-License-Identifier: LGPL-3.0-or-later

//! Product-local completion of one released MT-MFS normal family.

use casa_imaging_deconvolution::invert_taylor_hessian;
use casa_imaging_deconvolution::{FinalNormalDomainState, PlaneShape};
use casa_imaging_model::{
    ProductBlankingPolicy, ProductNormalization, ProductRole, ProductSupportComparison,
    ProductTerm, ProductValidityRule, TaylorSupportReference,
};

use crate::AnalyticPrimaryBeamModel;
use crate::beam::{PlaneBeam, RestoringBeam, fit_plane_beam, settle_beams};
use crate::error::ProductsError;
use crate::normalization::{
    MosaicSensitivity, ResidualFamily, normalize_plane, normalized_psf_value, psf_peak,
};
use crate::restore::{
    RestorationFft, can_skip_model_convolution, rescale_residual_to_beam_with_fft,
    restore_model_plane,
};
use crate::source::ContinuumProductInputs;

mod blank;

/// The products of a Taylor reconstruction: one family per polarization,
/// in the reconstruction's order. CASA cleans and restores each Stokes
/// plane as a Taylor family of its own (`SDAlgorithmMSMFS::restore` loops
/// over polarization planes), so each has its own beam.
pub(crate) struct TaylorProducts {
    shape: [usize; 2],
    planes: Vec<TaylorPlane>,
}

/// One polarization's Taylor family of products.
struct TaylorPlane {
    psf: Vec<Vec<f32>>,
    principal_psf_peak: f32,
    residual: Vec<Vec<f32>>,
    model: Vec<Vec<f32>>,
    restored: Vec<Vec<f32>>,
    weight: Vec<Vec<f32>>,
    sensitivity: Vec<f32>,
    sum_weights: Vec<f32>,
    primary_beam: Vec<Vec<f32>>,
    pb_corrected: Vec<Vec<f32>>,
    /// `None` unless the products publish one: CASA's
    /// `SIImageStoreMultiTerm::calculateAlphaBeta` forms it only for two
    /// terms or more of a Stokes I image.
    spectral_index: Option<SpectralIndexProducts>,
    primary_beam_validity: Vec<bool>,
    clean_mask: Vec<f32>,
    fitted_beam: Option<RestoringBeam>,
    restoring_beam: Option<RestoringBeam>,
}

/// The spectral index of a family of two or more Taylor terms, its error,
/// its PB correction (zero unless published) and its support.
struct SpectralIndexProducts {
    alpha: Vec<f32>,
    alpha_pbcor: Vec<f32>,
    alpha_error: Vec<f32>,
    alpha_validity: Vec<bool>,
}

fn primary_beam_correct_spectral_index(
    alpha: &[f32],
    principal_sensitivity: &[f32],
    weight_moments: &[Vec<f32>],
    inverse_normal: &[f64],
    terms: usize,
    alpha_validity: &[bool],
    primary_beam_validity: &[bool],
) -> Result<Vec<f32>, ProductsError> {
    let cells = alpha.len();
    debug_assert!(
        terms >= 2
            && principal_sensitivity.len() == cells
            && weight_moments.len() >= terms
            && inverse_normal.len() == terms * terms
            && alpha_validity.len() == cells
            && primary_beam_validity.len() == cells
            && weight_moments
                .iter()
                .take(terms)
                .all(|moment| moment.len() == cells),
        "one Taylor family's planes share its shape"
    );

    let mut corrected = vec![0.0; cells];
    for cell in 0..cells {
        if !alpha_validity[cell] || !primary_beam_validity[cell] {
            continue;
        }
        let sensitivity_moment = |moment: usize| {
            if moment == 0 {
                principal_sensitivity[cell]
            } else {
                weight_moments[moment][cell]
            }
        };
        let power_taylor0 = (0..terms)
            .map(|moment| inverse_normal[moment] * f64::from(sensitivity_moment(moment)))
            .sum::<f64>();
        let power_taylor1 = (0..terms)
            .map(|moment| inverse_normal[terms + moment] * f64::from(sensitivity_moment(moment)))
            .sum::<f64>();
        if !(power_taylor0.is_finite()
            && power_taylor0 > 0.0
            && power_taylor1.is_finite()
            && alpha[cell].is_finite())
        {
            return Err(ProductsError::GeneratedNonfinite);
        }
        // Mosaic sensitivity is a power response. Its fitted voltage/power-beam
        // Taylor ratio is therefore half the fitted power-response ratio.
        let primary_beam_alpha = 0.5 * power_taylor1 / power_taylor0;
        let value = f64::from(alpha[cell]) - primary_beam_alpha;
        corrected[cell] = value
            .is_finite()
            .then_some(value as f32)
            .ok_or(ProductsError::GeneratedNonfinite)?;
    }
    Ok(corrected)
}

/// The Taylor family read from the final normal state: PSF and weight
/// moments with their sums of weights, and each term's residual and model
/// in the units CASA publishes them in.
struct TaylorFamily {
    psf: Vec<Vec<f32>>,
    weight: Vec<Vec<f32>>,
    sum_weights: Vec<f32>,
    residual: Vec<Vec<f32>>,
    model: Vec<Vec<f32>>,
}

impl TaylorFamily {
    /// Polarization `polarization`'s family in `domain`.
    fn read(
        inputs: &ContinuumProductInputs<'_>,
        (domain, polarization): (FinalNormalDomainState<'_>, usize),
        primary_beam_model: Option<AnalyticPrimaryBeamModel>,
        directional: Option<MosaicSensitivity<'_>>,
        residual_sum_weight: Option<f64>,
    ) -> Result<Self, ProductsError> {
        let owner = domain.owner();
        let principal_sum_weight = domain
            .normal_moment(0, polarization)
            .expect("the zeroth normal moment")
            .sum_weight();
        let moments = owner.normal_moment_count();
        let mut psf = Vec::with_capacity(moments);
        let mut weight = Vec::with_capacity(moments);
        let mut sum_weights = Vec::with_capacity(moments);
        for moment in 0..moments {
            let source = domain
                .normal_moment(moment, polarization)
                .expect("every normal moment");
            let published = domain
                .published_sum_weight(moment, polarization)
                .expect("every normal moment's published sum of weights");
            let approximation = source
                .normal_approximation()
                .iter()
                .map(|value| value.re as f32)
                .collect::<Vec<_>>();
            psf.push(normalize_plane(&approximation, principal_sum_weight));
            // CASA divides only weight.tt0 by the principal sum weight; the
            // higher Taylor weight images keep their raw Σ W·s^m moments. Its
            // multi-term loop over every term is never called:
            // `SIImageStoreMultiTerm` declares `divideWeightBySumWt()`
            // (capital W), which does not override the base class's virtual
            // `divideWeightBySumwt()` that `SynthesisNormalizer` calls, so
            // the base body divides `weight()`, term 0, alone (CASA 6.7.6.14;
            // `docs/CASA (C++) bugs.md`). CASA's values on
            // `refim_alma_mosaic` agree: weight.ttN / sumwt.ttN is 0.6913
            // for N = 0, 1 and 2.
            let scale = if moment == 0
                && primary_beam_model == Some(AnalyticPrimaryBeamModel::MosaicSensitivity)
            {
                principal_sum_weight
            } else {
                1.0
            };
            weight.push(
                source
                    .sensitivity()
                    .iter()
                    .map(|value| (*value / scale) as f32)
                    .collect(),
            );
            if !published.is_finite() {
                return Err(ProductsError::GeneratedNonfinite);
            }
            sum_weights.push(published as f32);
        }
        let products = inputs.problem().products();
        let (normalization, policy) =
            (products.normalization(), products.validity().primary_beam());
        let term_count = owner.coefficient_term_count();
        let residual = (0..term_count)
            .map(|term| {
                let residual = domain
                    .coefficient_term(term, polarization)
                    .expect("every coefficient term")
                    .residual();
                match (residual_sum_weight, directional) {
                    (None, _) => Ok(residual.iter().map(|value| value.re as f32).collect()),
                    (Some(residual_sum_weight), Some(response)) => residual
                        .iter()
                        .enumerate()
                        .map(|(index, value)| {
                            Ok(response.normalize_weighted_residual_sample(
                                value.re,
                                index,
                                normalization,
                                ResidualFamily::Taylor,
                                residual_sum_weight,
                                policy,
                            )? as f32)
                        })
                        .collect(),
                    (Some(residual_sum_weight), None) => Ok(normalize_plane(
                        &residual
                            .iter()
                            .map(|value| value.re as f32)
                            .collect::<Vec<_>>(),
                        residual_sum_weight,
                    )),
                }
            })
            .collect::<Result<Vec<_>, ProductsError>>()?;
        let domain_ordinal = domain.ordinal();
        let mut model = (0..term_count)
            .map(|term| model_term(inputs, (domain_ordinal, term, polarization), domain.shape()))
            .collect::<Result<Vec<_>, _>>()?;
        // CASA restores and publishes the flat-noise and pbsquare model in
        // apparent units, through the PB (flat noise) or PB² (pbsquare)
        // (`SynthesisNormalizer::multiplyModelByWeight`). A restore-only
        // continuation reads both saved residuals and model in image units
        // (`SDAlgorithmMSMFS::restore` and `SIImageStore::restore`).
        if let (Some(response), Some(_)) = (directional, residual_sum_weight) {
            for plane in &mut model {
                for (index, value) in plane.iter_mut().enumerate() {
                    *value = response.physical_to_apparent(
                        f64::from(*value),
                        index,
                        normalization,
                        policy,
                    )? as f32;
                }
            }
        }
        Ok(Self {
            psf,
            weight,
            sum_weights,
            residual,
            model,
        })
    }
}

/// The Taylor normal block at the PSF peak, inverted, and the principal
/// solution's residuals it gives. Direct AW restoration selects the peak
/// in the central patch used by `MatrixCleaner::validatePsf`. An off-axis
/// grating lobe can be brighter than the central peak.
///
/// CASA forms the block from the published PSFs, every term divided by the
/// term-0 PSF's peak (`SIImageStore::normPSF`, then
/// `SDAlgorithmMSMFS::restore`), as the minor cycle does. The sum-weight
/// normalized PSF peaks at one only for a gridder whose PSF peak is its
/// sum of weights; a mosaic's does not.
fn principal_residuals(
    psf: &[Vec<f32>],
    residual: &[Vec<f32>],
    central_patch: Option<PlaneShape>,
    psf_divisor: f32,
) -> Result<(Vec<f64>, Vec<Vec<f32>>), ProductsError> {
    let terms = residual.len();
    let peak = if let Some(shape) = central_patch {
        casa_imaging_deconvolution::psf_peak(&psf[0], shape)
            .filter(|&peak| psf[0][peak].is_finite() && psf[0][peak] > 0.0)
            .ok_or_else(|| {
                ProductsError::BeamFitFailed("no positive central Taylor PSF peak".into())
            })?
    } else {
        psf[0]
            .iter()
            .enumerate()
            .max_by(|(_, left), (_, right)| left.abs().total_cmp(&right.abs()))
            .map(|(index, _)| index)
            .expect("a PSF plane has pixels")
    };
    let psf_scale = f64::from(psf_divisor);
    let mut normal = vec![0.0; terms * terms];
    for row in 0..terms {
        for column in 0..terms {
            normal[row * terms + column] = f64::from(psf[row + column][peak]) / psf_scale;
        }
    }
    let inverse = invert_taylor_hessian(&normal, terms)
        .map_err(|_| ProductsError::BeamFitFailed("singular Taylor normal block".into()))?;
    let cells = residual[0].len();
    let mut principal = vec![vec![0.0; cells]; terms];
    for cell in 0..cells {
        for row in 0..terms {
            principal[row][cell] = (0..terms)
                .map(|column| inverse[row * terms + column] * f64::from(residual[column][cell]))
                .sum::<f64>() as f32;
        }
    }
    Ok((inverse, principal))
}

/// Each term's model convolved with the restoring beam, plus its principal
/// residual. CASA restores every Taylor term with `SIImageStore::restore`,
/// whose `rescaleResolution` first brings a residual from the PSF's fitted
/// beam to a restoring beam the request gives; with the fitted beam itself
/// the residual is added as it is.
fn restored_terms(
    model: &[Vec<f32>],
    principal_residual: &[Vec<f32>],
    (fitted, beam): (RestoringBeam, RestoringBeam),
    shape: [usize; 2],
    cell_size_rad: [f64; 2],
    make_fft: impl Fn() -> RestorationFft,
    restore_fft: &mut Option<RestorationFft>,
) -> Result<Vec<Vec<f32>>, ProductsError> {
    model
        .iter()
        .zip(principal_residual)
        .map(|(model, residual)| {
            let residual = if beam == fitted {
                residual.clone()
            } else {
                rescale_residual_to_beam_with_fft(
                    residual,
                    shape,
                    cell_size_rad,
                    fitted,
                    beam,
                    || RestorationFft::cached(restore_fft, shape, || false, &make_fft),
                )?
                .into_values()
            };
            if can_skip_model_convolution(model, &residual) {
                return Ok(residual);
            }
            let fft = RestorationFft::cached(restore_fft, shape, || false, &make_fft)?;
            Ok(restore_model_plane(
                model,
                residual,
                &beam,
                cell_size_rad,
                fft,
            ))
        })
        .collect()
}

/// The mosaic's direction-dependent response a flat-noise or flat-sky
/// Taylor family is normalized by: the residual divides by the weight image
/// and the model is published in apparent units (CASA
/// `divideResidualByWeight`, `multiplyModelByWeight`). Unit-response
/// products keep the scalar sum-weight division whatever beam they publish.
fn directional_response<'a>(
    inputs: &ContinuumProductInputs<'_>,
    primary_beam_model: Option<AnalyticPrimaryBeamModel>,
    principal_sensitivity: &'a [f64],
    principal_sum_weight: f64,
) -> Result<Option<MosaicSensitivity<'a>>, ProductsError> {
    let directional = primary_beam_model == Some(AnalyticPrimaryBeamModel::MosaicSensitivity)
        && matches!(
            inputs.problem().products().normalization(),
            ProductNormalization::FlatNoise
                | ProductNormalization::FlatSky
                | ProductNormalization::PbSquare
        );
    directional
        .then(|| {
            MosaicSensitivity::new(principal_sensitivity)?
                .with_normal_sum_weight(principal_sum_weight)
        })
        .transpose()
}

/// The spectral index, its error and its support.
type SpectralIndexPlanes = (Vec<f32>, Vec<f32>, Vec<bool>);

/// Which cells contribute to the MT-MFS residual peak threshold without
/// allocating an extra full-plane mask buffer.
#[derive(Clone, Copy)]
enum ResidualPeakMask<'a> {
    All,
    Mask(&'a [bool]),
    MaskedAbove {
        mask: &'a [bool],
        pb: &'a [f32],
        cutoff: f32,
    },
}

impl ResidualPeakMask<'_> {
    fn includes(self, cell: usize) -> bool {
        match self {
            Self::All => true,
            Self::Mask(mask) => mask[cell],
            Self::MaskedAbove { mask, pb, cutoff } => mask[cell] && pb[cell] > cutoff,
        }
    }
}

/// The spectral index, its error and its support, from the principal
/// residuals and restored images of terms 0 and 1.
fn spectral_index(
    validity: casa_imaging_model::ProductValidityPolicies,
    principal_residual: &[Vec<f32>],
    restored: &[Vec<f32>],
    peak_mask: ResidualPeakMask<'_>,
) -> Result<SpectralIndexPlanes, ProductsError> {
    let policy = validity.taylor();
    if policy.reference() != TaylorSupportReference::PrincipalResidualTaylor0PositiveMaximum
        || policy.comparison() != ProductSupportComparison::StrictlyGreater
        || policy.blanking() != ProductBlankingPolicy::Zero
    {
        return Err(ProductsError::UnsupportedProblem);
    }
    Ok(taylor_alpha_products(
        &principal_residual[0],
        &principal_residual[1],
        &restored[0],
        &restored[1],
        policy.peak_fraction(),
        peak_mask,
    ))
}

/// Term 0's PB support, and every term's restored image divided by the PB
/// inside it.
fn primary_beam_corrected(
    validity: casa_imaging_model::ProductValidityPolicies,
    pb0: &[f32],
    restored: &[Vec<f32>],
) -> Result<(Vec<bool>, Vec<Vec<f32>>), ProductsError> {
    let policy = validity.primary_beam();
    if policy.comparison() != ProductSupportComparison::StrictlyGreater
        || policy.blanking() != ProductBlankingPolicy::Zero
    {
        return Err(ProductsError::UnsupportedProblem);
    }
    let support = pb0
        .iter()
        .map(|value| value.is_finite() && *value > policy.cutoff())
        .collect::<Vec<_>>();
    let corrected = restored
        .iter()
        .map(|image| {
            image
                .iter()
                .zip(pb0)
                .zip(&support)
                .map(|((value, pb), valid)| if *valid { *value / *pb } else { 0.0 })
                .collect()
        })
        .collect();
    Ok((support, corrected))
}

/// Whether the product list publishes a role matching `role`.
fn publishes(inputs: &ContinuumProductInputs<'_>, role: impl Fn(ProductRole) -> bool) -> bool {
    let list = inputs.problem().product_list();
    list.publication()
        .members()
        .iter()
        .any(|id| role(list.entries()[id.ordinal()].role()))
}

/// Taylor term 0's PB: the telescope's analytic beam at the first output
/// channel, or the mosaic's weight image.
fn principal_primary_beam(
    inputs: &ContinuumProductInputs<'_>,
    domain_role: &casa_imaging_model::ImageDomainRole,
    primary_beam_model: Option<AnalyticPrimaryBeamModel>,
    directional: Option<MosaicSensitivity<'_>>,
    weight0: &[f32],
) -> Result<Vec<f32>, ProductsError> {
    if let Some(beam) = inputs.taylor_primary_beam() {
        return Ok(beam.to_vec());
    }
    if let Some(beam) = primary_beam_model.and_then(|model| inputs.analytic_primary_beam(model)) {
        return beam.plane(domain_role, 0);
    }
    Ok(match primary_beam_model {
        Some(_) => match directional {
            Some(response) => response
                .weighted_primary_beam(inputs.problem().products().validity().primary_beam())?,
            None => MosaicSensitivity::primary_beam_from_weight(weight0)?,
        },
        None => {
            assert!(
                !publishes(inputs, |role| matches!(
                    role,
                    ProductRole::PrimaryBeam(_) | ProductRole::PbCorrectedImage(_)
                )),
                "planning refuses a PB product without a primary-beam model"
            );
            MosaicSensitivity::primary_beam_from_weight(weight0)?
        }
    })
}

/// One polarization's Taylor family, read and solved for its principal
/// residuals, with its fitted beam: what restoring it needs.
struct SolvedFamily<'a> {
    psf_divisor: f32,
    polarization: usize,
    family: TaylorFamily,
    directional: Option<MosaicSensitivity<'a>>,
    sensitivity: Vec<f32>,
    inverse: Vec<f64>,
    principal_residual: Vec<Vec<f32>>,
    fit: PlaneBeam,
}

impl<'a> SolvedFamily<'a> {
    /// Read polarization `polarization`'s family from `domain`, solve its
    /// principal residuals and fit its PSF's beam when a member records one.
    fn read(
        inputs: &ContinuumProductInputs<'_>,
        domain: FinalNormalDomainState<'a>,
        polarization: usize,
        planned: &crate::PlannedContinuumGeneration,
    ) -> Result<Self, ProductsError> {
        let primary_beam_model = planned.primary_beam_model;
        let principal_normal = domain
            .normal_moment(0, polarization)
            .expect("the zeroth normal moment");
        let principal_sum_weight = principal_normal.sum_weight();
        // Direct CASA AW Taylor completion keeps two principal sums: the
        // WTCF normal sum scales PSF/sensitivity products, while the CFS
        // publication sum scales dirty/residual image products. They are
        // equal for non-AW direct Taylor reconstruction.
        let published_sum_weight = domain
            .published_sum_weight(0, polarization)
            .expect("the zeroth published sum of weights");
        let residual_sum_weight = if domain.ordinal() == 0 {
            inputs
                .taylor_residual_sum_weight()
                .unwrap_or(published_sum_weight)
        } else {
            published_sum_weight
        };
        // Every Stokes plane of a Taylor term has the first correlation's
        // sum of weights (`MultiTermFTNew`). With none, CASA writes every
        // plane as zeros, whatever the other correlations hold; casa-rs
        // refuses (#1109, `docs/CASA (C++) bugs.md`).
        for sum_weight in [
            principal_sum_weight,
            published_sum_weight,
            residual_sum_weight,
        ] {
            if !(sum_weight.is_finite() && sum_weight > 0.0) {
                return Err(ProductsError::PrincipalSumWeight { sum_weight });
            }
        }
        let directional = directional_response(
            inputs,
            primary_beam_model,
            principal_normal.sensitivity(),
            principal_sum_weight,
        )?;
        let family = TaylorFamily::read(
            inputs,
            (domain, polarization),
            primary_beam_model,
            directional,
            planned
                .saved_residual_mask_read_bytes
                .is_none()
                .then_some(residual_sum_weight),
        )?;
        let sensitivity = principal_normal
            .sensitivity()
            .iter()
            .map(|value| *value as f32)
            .collect::<Vec<_>>();
        let [nx, ny] = domain.shape();
        let central_patch = inputs
            .problem()
            .science()
            .measurement_equation()
            .aw_projection()
            .map(|_| PlaneShape::new(nx, ny));
        // SDINT replaces the imager's PSF with the weighted sum of
        // feathered channels. Its published peak need not be unity.
        // Use the same scale for the Hessian and the on-disk moments.
        let psf_divisor = if planned.taylor_reduction == crate::plan::TaylorReduction::Mvc {
            psf_peak(family.psf[0].iter().copied())?
        } else {
            1.0
        };
        let (inverse, principal_residual) =
            principal_residuals(&family.psf, &family.residual, central_patch, psf_divisor)?;
        let list = inputs.problem().product_list();
        let needs_beam = list.publication().members().iter().any(|id| {
            let entry = &list.entries()[id.ordinal()];
            entry.axes().domain() == domain.role()
                && entry.beam() != casa_imaging_model::ProductBeamRule::None
        });
        let fit = if !needs_beam {
            PlaneBeam::Blank
        } else if let Some(saved) = inputs.saved_psf_beams(domain.ordinal()) {
            PlaneBeam::Fitted(saved[polarization])
        } else {
            fit_plane_beam(
                &family.psf[0],
                domain.shape(),
                inputs.cell_size_rad_for_domain(domain.role()),
                planned.psf_cutoff,
            )?
        };
        Ok(Self {
            polarization,
            family,
            directional,
            sensitivity,
            inverse,
            principal_residual,
            psf_divisor,
            fit,
        })
    }

    /// Form the PB, PB-corrected, spectral-index and CLEAN-mask planes from
    /// already-restored terms.
    #[allow(clippy::too_many_arguments)]
    fn finish(
        self,
        inputs: &ContinuumProductInputs<'_>,
        domain: FinalNormalDomainState<'_>,
        fitted_beam: Option<RestoringBeam>,
        restoring_beam: Option<RestoringBeam>,
        restored: Vec<Vec<f32>>,
        planned: &crate::PlannedContinuumGeneration,
        output: &crate::CasaImageWriter,
    ) -> Result<TaylorPlane, ProductsError> {
        let Self {
            polarization,
            family,
            directional,
            sensitivity,
            inverse,
            principal_residual,
            psf_divisor,
            fit: _,
        } = self;
        let domain_role = domain.role();
        let primary_beam_model = planned.primary_beam_model;
        let shape = domain.shape();
        let cells = shape[0] * shape[1];
        let terms = domain.owner().coefficient_term_count();

        let saved_beam = (domain.ordinal() == 0)
            .then(|| inputs.saved_mosaic_beam())
            .flatten();
        let (pb0, primary_beam_validity, pb_corrected) = if let Some(beam) =
            saved_beam.filter(|_| {
                publishes(inputs, |role| {
                    matches!(role, ProductRole::PbCorrectedImage(_))
                })
            }) {
            // SIImageStore::pbcor divides by positive saved PB values and
            // copies the saved pixel mask independently of pblimit.
            let pb = beam.read_values(0, polarization)?;
            let mask = beam.read_mask(0, polarization)?;
            let corrected = restored
                .iter()
                .map(|image| crate::plane::correct_primary_beam(image, &pb, 0.0))
                .collect::<Result<_, _>>()?;
            (pb, mask, corrected)
        } else {
            let pb = principal_primary_beam(
                inputs,
                domain_role,
                primary_beam_model,
                directional,
                &family.weight[0],
            )?;
            let (mut mask, corrected) =
                primary_beam_corrected(inputs.problem().products().validity(), &pb, &restored)?;
            if let Some(beam) = saved_beam {
                mask = beam.read_mask(0, polarization)?;
            }
            (pb, mask, corrected)
        };
        let mut primary_beam = vec![vec![0.0; cells]; terms];
        primary_beam[0] = pb0;

        let spectral_index = publishes(inputs, |role| role == ProductRole::SpectralIndex)
            .then(|| {
                // The residual lattice's masked maximum sets the cutoff
                // in SIImageStoreMultiTerm::calculateAlphaBeta. The alpha
                // support itself comes from the restored intensity.
                let saved_peak_mask = if planned.saved_residual_mask_read_bytes.is_some() {
                    output.saved_residual_mask(domain_role, ProductTerm::Taylor(0), false, false)?
                } else {
                    None
                };
                let validity_policies = inputs.problem().products().validity();
                let refresh_mvc_mask =
                    inputs.taylor_primary_beam().is_some() && saved_beam.is_some();
                let peak_mask = if planned.saved_residual_mask_read_bytes.is_some() {
                    saved_peak_mask
                        .as_deref()
                        .map_or(ResidualPeakMask::All, ResidualPeakMask::Mask)
                } else if validity_policies.uncorrected_mask()
                    == casa_imaging_model::UncorrectedImageMaskPolicy::PrimaryBeam
                {
                    if refresh_mvc_mask {
                        ResidualPeakMask::MaskedAbove {
                            mask: &primary_beam_validity,
                            pb: &primary_beam[0],
                            cutoff: validity_policies.primary_beam().cutoff(),
                        }
                    } else {
                        ResidualPeakMask::Mask(&primary_beam_validity)
                    }
                } else {
                    ResidualPeakMask::All
                };
                let (alpha, alpha_error, alpha_validity) =
                    spectral_index(validity_policies, &principal_residual, &restored, peak_mask)?;
                drop(saved_peak_mask);
                let alpha_pbcor =
                    if publishes(inputs, |role| role == ProductRole::PbCorrectedSpectralIndex) {
                        if primary_beam_model != Some(AnalyticPrimaryBeamModel::MosaicSensitivity) {
                            return Err(ProductsError::UnsupportedProblem);
                        }
                        primary_beam_correct_spectral_index(
                            &alpha,
                            &sensitivity,
                            &family.weight,
                            &inverse,
                            terms,
                            &alpha_validity,
                            &primary_beam_validity,
                        )?
                    } else {
                        vec![0.0; cells]
                    };
                Ok(SpectralIndexProducts {
                    alpha,
                    alpha_pbcor,
                    alpha_error,
                    alpha_validity,
                })
            })
            .transpose()?;

        Ok(TaylorPlane {
            principal_psf_peak: psf_divisor,
            psf: family.psf,
            residual: family.residual,
            model: family.model,
            restored,
            weight: family.weight,
            sensitivity,
            sum_weights: family.sum_weights,
            primary_beam,
            pb_corrected,
            spectral_index,
            primary_beam_validity,
            // A Taylor family is one channel.
            clean_mask: crate::plane::reconstruction_support_plane(
                inputs,
                domain_role,
                (0, polarization),
                cells,
            ),
            fitted_beam,
            restoring_beam,
        })
    }
}

impl TaylorProducts {
    pub(crate) fn build(
        inputs: &ContinuumProductInputs<'_>,
        domain_ordinal: usize,
        planned: &crate::PlannedContinuumGeneration,
        storage_plan: crate::ProductStoragePlan,
        output: &crate::CasaImageWriter,
    ) -> Result<Self, ProductsError> {
        let primary_beam_model = planned.primary_beam_model;
        let state = inputs.normal_state();
        let state = &state.read_window(state.slab().core_range())?;
        let domain = state
            .domain(domain_ordinal)
            .expect("a canonical image domain");
        if domain_ordinal == 0
            && inputs.taylor_primary_beam().is_some()
            && inputs.taylor_residual_sum_weight() == Some(1.0)
            && state.polarization_count() == 1
            && domain.published_sum_weight(0, 0) == Some(0.0)
        {
            return blank::build(inputs, domain, primary_beam_model);
        }
        let solved = (0..state.polarization_count())
            .map(|polarization| SolvedFamily::read(inputs, domain, polarization, planned))
            .collect::<Result<Vec<_>, _>>()?;
        // The restoring-beam policy applies across the polarizations as
        // across any image's planes: each its own, one enclosing them all,
        // or the one the request gives.
        let fits = solved.iter().map(|family| family.fit).collect::<Vec<_>>();
        let fitted = settle_beams(&fits, fits.len());
        let restoring = crate::generation::restoring_beams(inputs, &fitted)?;
        let fft_threads = storage_plan.fft_threads(1);
        let shape = domain.shape();
        let cells = shape[0] * shape[1];
        let terms = state.coefficient_term_count();
        let direction = inputs.problem().geometry().domains()[domain_ordinal].direction();
        let cell_size = direction.increment_rad().map(f64::abs);
        let mut restoration_fft = None;
        let restored_by_polarization = solved
            .iter()
            .enumerate()
            .map(|(polarization, family)| {
                let beam = restoring.get(polarization).copied().flatten();
                match fitted[polarization].zip(beam) {
                    Some(beams) => restored_terms(
                        &family.family.model,
                        &family.principal_residual,
                        beams,
                        shape,
                        cell_size,
                        || RestorationFft::new(shape, direction.reference_pixel(), 1, fft_threads),
                        &mut restoration_fft,
                    ),
                    None => Ok(vec![vec![0.0; cells]; terms]),
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        // Drop the restoration FFT and cached beam spectra before PB, alpha
        // and mask construction allocate their planes.
        drop(restoration_fft);
        let planes = solved
            .into_iter()
            .zip(restored_by_polarization)
            .enumerate()
            .map(|(polarization, (family, restored))| {
                let beam = restoring.get(polarization).copied().flatten();
                family.finish(
                    inputs,
                    domain,
                    fitted[polarization],
                    beam,
                    restored,
                    planned,
                    output,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { shape, planes })
    }

    /// Each polarization's fitted beam, in the reconstruction's order.
    pub(crate) fn fitted_beams(&self) -> Box<[Option<RestoringBeam>]> {
        self.planes.iter().map(|plane| plane.fitted_beam).collect()
    }

    /// Each polarization's restoring beam, in the reconstruction's order.
    pub(crate) fn restoring_beams(&self) -> Box<[Option<RestoringBeam>]> {
        self.planes
            .iter()
            .map(|plane| plane.restoring_beam)
            .collect()
    }

    /// `role`'s values in storage order: x-major, the polarization fastest
    /// (a Taylor image's axes are direction, polarization and its one
    /// channel).
    pub(crate) fn payload(&self, role: ProductRole) -> Result<Vec<f32>, ProductsError> {
        Ok(interleave(
            self.planes
                .iter()
                .map(|plane| plane.payload(role))
                .collect::<Result<_, _>>()?,
        ))
    }

    /// The pixels `rule` holds valid, in [`Self::payload`]'s order.
    pub(crate) fn validity(
        &self,
        role: ProductRole,
        rule: ProductValidityRule,
        refresh_mvc_mask: bool,
    ) -> Result<Vec<bool>, ProductsError> {
        Ok(interleave(
            self.planes
                .iter()
                .map(|plane| plane.validity(role, rule, self.shape, refresh_mvc_mask))
                .collect::<Result<_, _>>()?,
        ))
    }
}

/// One plane per polarization merged into storage order: a cell's
/// polarizations side by side.
fn interleave<T: Copy>(mut planes: Vec<Vec<T>>) -> Vec<T> {
    if planes.len() == 1 {
        return planes.pop().expect("one plane");
    }
    let cells = planes.first().map_or(0, Vec::len);
    (0..cells)
        .flat_map(|cell| planes.iter().map(move |plane| plane[cell]))
        .collect()
}

impl TaylorPlane {
    /// The spectral index's support; planning names it only for a family of
    /// two or more terms.
    fn spectral_index_validity(&self) -> Result<&[bool], ProductsError> {
        self.spectral_index
            .as_ref()
            .map(|index| index.alpha_validity.as_slice())
            .ok_or(ProductsError::UnsupportedProblem)
    }

    /// CASA's `SIImageStoreMultiTerm::calculateAlphaBeta` spectral curvature.
    /// Use the same support as alpha and form the payload only when publishing.
    fn spectral_curvature(&self) -> Option<Vec<f32>> {
        let spectral_index = self.spectral_index.as_ref()?;
        let taylor0 = self.restored.first()?;
        let taylor2 = self.restored.get(2)?;
        Some(
            taylor0
                .iter()
                .zip(taylor2)
                .zip(
                    spectral_index
                        .alpha
                        .iter()
                        .zip(&spectral_index.alpha_validity),
                )
                .map(|((&image0, &image2), (&alpha, &valid))| {
                    if valid {
                        image2 / image0 - 0.5 * alpha * (alpha - 1.0)
                    } else {
                        0.0
                    }
                })
                .collect(),
        )
    }

    fn payload(&self, role: ProductRole) -> Result<Vec<f32>, ProductsError> {
        let term = |term: ProductTerm| match term {
            ProductTerm::Taylor(term) => Ok(term),
            ProductTerm::Single => Err(ProductsError::UnsupportedProductRole { role }),
        };
        match role {
            ProductRole::Psf(value) => {
                // Keep the solver/restoration Hessian's sum-weight normalization.
                // Fuse publication-only peak normalization into the payload copy.
                return Ok(self.psf[term(value)?]
                    .iter()
                    .map(|value| normalized_psf_value(*value, self.principal_psf_peak))
                    .collect());
            }
            ProductRole::Residual(value) => self.residual.get(term(value)?),
            ProductRole::Model(value) => self.model.get(term(value)?),
            ProductRole::RestoredImage(value) => self.restored.get(term(value)?),
            ProductRole::Weight(value) => self.weight.get(term(value)?),
            ProductRole::PrimaryBeam(value) => self.primary_beam.get(term(value)?),
            ProductRole::PbCorrectedImage(value) => self.pb_corrected.get(term(value)?),
            ProductRole::SpectralIndex => self.spectral_index.as_ref().map(|index| &index.alpha),
            ProductRole::SpectralCurvature => {
                return self
                    .spectral_curvature()
                    .ok_or(ProductsError::UnsupportedProductRole { role });
            }
            ProductRole::PbCorrectedSpectralIndex => {
                self.spectral_index.as_ref().map(|index| &index.alpha_pbcor)
            }
            ProductRole::SpectralIndexError => {
                self.spectral_index.as_ref().map(|index| &index.alpha_error)
            }
            ProductRole::CleanMask => return Ok(self.clean_mask.clone()),
            ProductRole::Sensitivity => return Ok(self.sensitivity.clone()),
            ProductRole::SumWeights(value) => return Ok(vec![self.sum_weights[term(value)?]]),
            _ => None,
        }
        .cloned()
        .ok_or(ProductsError::UnsupportedProductRole { role })
    }

    fn validity(
        &self,
        role: ProductRole,
        rule: ProductValidityRule,
        shape: [usize; 2],
        refresh_mvc_mask: bool,
    ) -> Result<Vec<bool>, ProductsError> {
        match rule {
            ProductValidityRule::All | ProductValidityRule::FinalNormalState => {
                Ok(vec![true; shape[0] * shape[1]])
            }
            ProductValidityRule::PrimaryBeam(policy)
                if refresh_mvc_mask
                    && matches!(
                        role,
                        ProductRole::Residual(_) | ProductRole::RestoredImage(_)
                    ) =>
            {
                // MVC's cube2tt recreates each residual and applies the
                // current cutoff to the saved PB lattice. Restore copies
                // this mask; pbcor separately uses the saved PB mask.
                Ok(self
                    .primary_beam_validity
                    .iter()
                    .zip(&self.primary_beam[0])
                    .map(|(&valid, &pb)| valid && pb > policy.cutoff())
                    .collect())
            }
            ProductValidityRule::PrimaryBeam(_) => Ok(self.primary_beam_validity.clone()),
            ProductValidityRule::Taylor(_) => Ok(self.spectral_index_validity()?.to_vec()),
            ProductValidityRule::TaylorAndPrimaryBeam { .. } => Ok(self
                .spectral_index_validity()?
                .iter()
                .zip(&self.primary_beam_validity)
                .map(|(taylor, pb)| *taylor && *pb)
                .collect()),
        }
    }
}

fn taylor_alpha_products(
    principal_residual_taylor0: &[f32],
    principal_residual_taylor1: &[f32],
    restored_taylor0: &[f32],
    restored_taylor1: &[f32],
    peak_fraction: f32,
    peak_mask: ResidualPeakMask<'_>,
) -> (Vec<f32>, Vec<f32>, Vec<bool>) {
    let cells = restored_taylor0.len();
    let mut alpha = vec![0.0; cells];
    let mut alpha_error = vec![0.0; cells];
    let mut validity = vec![false; cells];
    let Some(positive_maximum) = principal_residual_taylor0
        .iter()
        .copied()
        .enumerate()
        .filter_map(|(index, value)| {
            (value.is_finite() && value > 0.0 && peak_mask.includes(index)).then_some(value)
        })
        .reduce(f32::max)
    else {
        return (alpha, alpha_error, validity);
    };
    let threshold = positive_maximum * peak_fraction;
    for cell in 0..cells {
        let image0 = restored_taylor0[cell];
        if !(image0.is_finite() && image0 > threshold) {
            continue;
        }
        let image1 = restored_taylor1[cell];
        let residual0 = principal_residual_taylor0[cell];
        let residual1 = principal_residual_taylor1[cell];
        alpha[cell] = image1 / image0;
        alpha_error[cell] =
            ((image1 * residual0 / image0.powi(2)).powi(2) + (residual1 / image0).powi(2)).sqrt();
        validity[cell] = true;
    }
    (alpha, alpha_error, validity)
}

/// Model term `coefficient` of polarization `polarization` in domain `domain`,
/// x-major.
fn model_term(
    inputs: &ContinuumProductInputs<'_>,
    (domain, coefficient, polarization): (usize, usize, usize),
    shape: [usize; 2],
) -> Result<Vec<f32>, ProductsError> {
    let mut plane = vec![0.0; shape[0] * shape[1]];
    let samples = inputs
        .final_model()
        .read_plane(domain, coefficient, polarization)?;
    for y in 0..shape[1] {
        for x in 0..shape[0] {
            plane[x * shape[1] + y] = samples[y * shape[0] + x].value().value() as f32;
        }
    }
    Ok(plane)
}

/// Two restored Taylor coefficients and the derived spectral index planes.
pub struct RestoredTaylorPair {
    /// Intensity and first moment in x-major order.
    pub images: Vec<Vec<f32>>,
    /// Spectral index on the positive-intensity support.
    pub alpha: Vec<f32>,
    /// Propagated residual uncertainty.
    pub error: Vec<f32>,
    /// Shared alpha and error support.
    pub valid: Vec<bool>,
}

/// Restore normalized saved two-term CLEAN planes without modifying their residuals.
/// The three PSF moments and two model and residual terms use x-major order.
///
/// # Errors
/// Returns an error for incomplete planes, a singular normal block, or
/// an odd-sized Taylor plane requiring convolution (#2960).
pub fn restore_taylor_pair(
    psf: &[Vec<f32>],
    residual: &[Vec<f32>],
    model: &[Vec<f32>],
    shape: [usize; 2],
    cell: [f64; 2],
    beam: RestoringBeam,
) -> Result<RestoredTaylorPair, ProductsError> {
    let cells = shape[0]
        .checked_mul(shape[1])
        .ok_or(ProductsError::UnsupportedProblem)?;
    if cells == 0
        || psf.len() != 3
        || residual.len() != 2
        || model.len() != 2
        || psf
            .iter()
            .chain(residual)
            .chain(model)
            .any(|v| v.len() != cells)
    {
        return Err(ProductsError::UnsupportedProblem);
    }
    let (_, principal) =
        principal_residuals(psf, residual, None, psf_peak(psf[0].iter().copied())?)?;
    let images = restored_terms(
        model,
        &principal,
        (beam, beam),
        shape,
        cell,
        || RestorationFft::new(shape, shape.map(|n| n as f64 / 2.0), 1, 1),
        &mut None,
    )?;
    let (alpha, error, valid) = taylor_alpha_products(
        &principal[0],
        &principal[1],
        &images[0],
        &images[1],
        0.1,
        ResidualPeakMask::All,
    );
    Ok(RestoredTaylorPair {
        images,
        alpha,
        error,
        valid,
    })
}

#[cfg(test)]
mod tests {
    use casa_imaging_model::ProductNormalization;

    use super::ResidualFamily;

    #[test]
    fn mosaic_primary_beam_takes_casa_abs_of_the_weight() {
        // `SIImageStore::makePBFromWeight`: sqrt(abs(weight)) / pbmax.
        let beam = super::MosaicSensitivity::primary_beam_from_weight(&[-0.25, 0.0, 1.0, 0.25])
            .expect("positive mosaic support");
        assert_eq!(beam, vec![0.5, 0.0, 1.0, 0.5]);
    }

    #[test]
    fn aw_taylor_normalization_keeps_residual_and_sensitivity_sum_weights_distinct() {
        let sensitivity = crate::MosaicSensitivity::new(&[16.0, 4.0, 1.0, 0.0])
            .expect("AW sensitivity")
            .with_normal_sum_weight(8.0)
            .expect("WTCF sum of weights");
        let open = casa_imaging_model::PrimaryBeamValidityPolicy::new(
            1.0e-6,
            casa_imaging_model::ProductSupportComparison::StrictlyGreater,
            casa_imaging_model::ProductBlankingPolicy::Zero,
        )
        .expect("PB policy");
        let raw = [32.0, 16.0, 8.0, 4.0];
        // CASA divides residuals by CFS sumwt=4, then uses weight=S/WTCF_sumwt
        // with WTCF_sumwt=8 for its direction-dependent denominator.
        for (normalization, expected) in [
            (ProductNormalization::FlatNoise, [4.0, 4.0, 4.0, 0.0]),
            (ProductNormalization::FlatSky, [4.0, 8.0, 16.0, 0.0]),
            // Every pixel ÷ PBScale² = 16 / 8 = 2, with no cutoff.
            (ProductNormalization::PbSquare, [4.0, 2.0, 1.0, 0.5]),
        ] {
            let normalized = raw
                .iter()
                .enumerate()
                .map(|(index, value)| {
                    sensitivity
                        .normalize_weighted_residual_sample(
                            *value,
                            index,
                            normalization,
                            ResidualFamily::Taylor,
                            4.0,
                            open,
                        )
                        .expect("separate AW normalization sums")
                })
                .collect::<Vec<_>>();
            for (actual, expected) in normalized.iter().zip(expected) {
                // CASA's Float stages round √weight·PBScale.
                assert!(
                    (actual - expected).abs() <= 1.0e-6 * expected,
                    "{normalization:?}: {actual} != {expected}"
                );
            }
        }
    }

    #[test]
    fn mosaic_alpha_pbcor_uses_raw_scale_invariant_sensitivity_moments() {
        let inverse = [25.0 / 23.0, -10.0 / 23.0, -10.0 / 23.0, 50.0 / 23.0];
        let published_weights = [vec![0.44, 0.36, 0.0], vec![1.8, -0.2, 0.0]];
        let corrected = super::primary_beam_correct_spectral_index(
            &[1.0, -0.5, 7.0],
            &[4.4, 3.6, 0.0],
            &published_weights,
            &inverse,
            2,
            &[true, true, false],
            &[true, true, false],
        )
        .expect("PB spectral correction");
        assert_eq!(corrected, [0.75, -0.25, 0.0]);

        let scaled = super::primary_beam_correct_spectral_index(
            &[1.0, -0.5, 7.0],
            &[44.0, 36.0, 0.0],
            &[vec![0.44, 0.36, 0.0], vec![18.0, -2.0, 0.0]],
            &inverse,
            2,
            &[true, true, false],
            &[true, true, false],
        )
        .expect("scale-invariant PB spectral correction");
        assert_eq!(scaled, corrected);
    }

    #[test]
    fn aw_principal_taylor_solution_uses_the_central_psf_patch() {
        let shape = super::PlaneShape::new(100, 100);
        let mut psf = vec![vec![0.0; shape.len()]; 3];
        let central = shape.index(49, 50);
        let outer = shape.index(9, 50);
        for (moment, (inner, outside)) in
            psf.iter_mut().zip([(0.5, 1.0), (0.125, 0.0), (0.25, 0.5)])
        {
            moment[central] = inner;
            moment[outer] = outside;
        }
        let residual = vec![vec![1.5; shape.len()], vec![1.25; shape.len()]];
        let (_, restored) = super::principal_residuals(&psf, &residual, Some(shape), 1.0).unwrap();
        assert_eq!(restored[0][central], 2.0);
        assert_eq!(restored[1][central], 4.0);
    }

    #[test]
    fn supplied_psf_amplitude_is_preserved_in_taylor_restoration() {
        let psf = [vec![0.75], vec![0.0], vec![0.25]];
        let residual = [vec![1.5], vec![1.0]];
        let (_, sky) = super::principal_residuals(&psf, &residual, None, 1.0).unwrap();
        assert_eq!(sky, [vec![2.0], vec![4.0]]);
        let (_, normalized) = super::principal_residuals(&psf, &residual, None, 0.75).unwrap();
        assert_eq!(normalized, [vec![1.5], vec![3.0]]);
    }

    #[test]
    fn restoring_rejects_a_nearly_dependent_taylor_normal_block() {
        // The second pivot is positive, but CASA's spectral row-spread
        // check rejects this block before its principal residual solve.
        let psf = [vec![1.0], vec![0.1], vec![0.010_000_001]];
        let residual = [vec![1.0], vec![0.0]];
        let error = super::principal_residuals(&psf, &residual, None, 1.0).unwrap_err();
        assert!(matches!(
            error,
            crate::ProductsError::BeamFitFailed(reason) if reason == "singular Taylor normal block"
        ));
    }

    #[test]
    fn saved_taylor_mask_changes_the_peak_but_does_not_mask_alpha() {
        let (alpha, _, validity) = super::taylor_alpha_products(
            &[10.0, 5.0, 0.75, 0.5],
            &[2.0; 4],
            &[10.0, 5.0, 0.75, 0.5],
            &[2.0; 4],
            0.1,
            super::ResidualPeakMask::Mask(&[false, true, true, true]),
        );
        assert_eq!(validity, [true, true, true, false]);
        assert_eq!(alpha[0], 0.2);
        assert_eq!(alpha[3], 0.0);
    }

    #[test]
    fn mvc_masked_above_cutoff_excludes_below_cutoff_peak() {
        let (alpha, _, validity) = super::taylor_alpha_products(
            &[10.0, 5.0, 4.0, 0.45],
            &[2.0; 4],
            &[10.0, 0.42, 0.45, 0.35],
            &[2.0; 4],
            0.1,
            super::ResidualPeakMask::MaskedAbove {
                mask: &[true, false, true, true],
                pb: &[0.1, 0.9, 0.5, 0.5],
                cutoff: 0.2,
            },
        );
        // Cell 0 is excluded by pb <= cutoff and cell 1 by mask == false, so
        // the peak is 4.0 at cell 2 (cutoff 0.40). Both unmasked cells 1 and 2
        // (0.42, 0.45 > 0.40, though <= 0.50 and <= 1.0) remain valid; cell 3
        // (0.35 <= 0.40) does not.
        assert_eq!(validity, [true, true, true, false]);
        assert_eq!(alpha[0], 0.2);
        assert_eq!(alpha[1], 2.0 / 0.42);
        assert_eq!(alpha[2], 2.0 / 0.45);
        assert_eq!(alpha[3], 0.0);
    }

    #[test]
    fn negative_only_principal_residual_has_no_taylor_support_or_payload() {
        let (alpha, alpha_error, validity) = super::taylor_alpha_products(
            &[f32::NEG_INFINITY, f32::NAN, -4.0, -1.0, 0.0],
            &[1.0; 5],
            &[8.0, 4.0, 2.0, 1.0, 0.5],
            &[2.0; 5],
            0.1,
            super::ResidualPeakMask::All,
        );
        assert!(validity.iter().all(|valid| !valid));
        assert!(alpha.iter().all(|value| *value == 0.0));
        assert!(alpha_error.iter().all(|value| *value == 0.0));
    }
}
