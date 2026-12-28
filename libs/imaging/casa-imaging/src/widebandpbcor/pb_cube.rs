// SPDX-License-Identifier: LGPL-3.0-or-later

//! Primary-beam cube generation and Taylor polynomial fitting for `widebandpbcor`.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_coordinates::{
    CoordinateModel, CoordinateSystem, CoordinateType, SpectralCoordinate, StokesCoordinate,
    StokesType,
};
use casa_core::Correlation;
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::{FrequencyRef, MFrequencyConverter};
use casa_images::{ImageError, ImageInfo, PagedImage};
use casa_imaging_model::{
    AxisOrder, CompiledProblem, CorrelationProduct, DeclaredInnerProducts, DirectionCoordinateSpec,
    DopplerConvention, FacetLayout, FiniteValuePolicy, FlagPolicy, FrequencyFrame, GeometryInput,
    IdSelection, ImageAxis, ImageDomainRole, ImageDomainSpec, ImageShape, InstrumentResponse,
    IntentSelection, MeasurementEquationContract, ModelBounds, ModelColumnWrite, ModelInnerProduct,
    ModelLifecycleRequirements, NumericPrecision, NumericalStage, NumericsContract,
    ObservationSelection, ObservationSnapshotInput, ObservationSourceInput,
    ObservationSourceProvenance, ObservationTransactionRequirements, PartitionSelection,
    PhaseCentreLaw, PointingCentreLaw, PolarizationContract, PolarizationCoordinate,
    PrimaryBeamValidityPolicy, ProblemInput, ProblemSpecification, ProductBlankingPolicy,
    ProductKind, ProductNormalization, ProductRequirements, ProductSupportComparison,
    ProductValidityPolicies, ReconstructionAlgorithm, ReconstructionBasis, ReconstructionContract,
    ReconstructionControls, ReductionPolicy, RestFrequency, RestoringBeamPolicy, RowSelection,
    ScientificContract, SelectedColumns, SpectralContract, SpectralCoordinateSpec,
    SpectralCoupling, SpectralFrameAnchor, SpectralSamplingLaw, SpectralWcs,
    SpectralWindowSelection, StageErrorBudget, TaylorSupportReference, TaylorValidityPolicy,
    UncorrectedImageMaskPolicy, UvSelection, UvwCoordinateLaw, VisibilityColumn,
    VisibilityInnerProduct, WeightColumn, WeightDensityScope, WeightingContract, WeightingScheme,
    compile_observation,
};
use casa_imaging_products::{AnalyticPrimaryBeam, PrimaryBeamCentres, SavedRadialPrimaryBeam};
use casa_ms::derived::engine::MsCalEngine;
use casa_ms::observation_io::PartitionScheme;
use casa_numerics::PrimaryBeam;
use casa_observation::{Catalogue, PartitionId};
use ndarray::{ArrayD, IxDyn};

use crate::RunContext;
use crate::compile::direction::pointing_pixel;
use crate::compile::opening::open_observation;

use super::WidebandPbcorRequest;
use super::run::{CACHE_BYTES, WidebandPbcorError, write_staged_image};

pub(super) struct ComputedPbTaylor {
    pub(super) pb_taylor: Vec<Vec<f32>>,
    pub(super) pb_alpha_path: Option<PathBuf>,
    pub(super) pb_taylor_paths: Vec<PathBuf>,
    pub(super) pb_cube_path: PathBuf,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_pb_cube_and_taylor(
    request: &WidebandPbcorRequest,
    context: &RunContext,
    shape: [usize; 2],
    coordinates: &CoordinateSystem,
    direction_spec: DirectionCoordinateSpec,
    template_info: &ImageInfo,
    template_units: &str,
    template_mask: Option<&ArrayD<bool>>,
    reffreq_hz: f64,
) -> Result<ComputedPbTaylor, WidebandPbcorError> {
    let (pb_cube, lsrk_freqs_hz) =
        evaluate_pb_planes(request, context, shape, coordinates, direction_spec)?;

    let pb_taylor = fit_pb_taylor(
        request.nterms,
        &pb_cube,
        &lsrk_freqs_hz,
        &request.weightlist,
        reffreq_hz,
        request.pbmin,
    )?;

    write_pb_workdirectory(
        request,
        shape,
        coordinates,
        template_info,
        template_units,
        template_mask,
        &pb_cube,
        &lsrk_freqs_hz,
        pb_taylor,
    )
}

fn evaluate_pb_planes(
    request: &WidebandPbcorRequest,
    context: &RunContext,
    shape: [usize; 2],
    coordinates: &CoordinateSystem,
    direction_spec: DirectionCoordinateSpec,
) -> Result<(Vec<Vec<f32>>, Vec<f64>), WidebandPbcorError> {
    let measures = casa_ms::open_measures_runtime()?;
    let opened = open_observation(
        &request.vis,
        PartitionScheme {
            fields: true,
            ..PartitionScheme::default()
        },
        (&context.host, &context.policy),
    )?;
    let catalogue = opened.value.catalogue();
    let engine = MsCalEngine::from_catalogue(catalogue, Arc::clone(&measures))?;
    let anchor_time = opened.value.earliest_time_mjd_seconds().unwrap_or(0.0);

    let selected_fields = resolve_selected_fields(catalogue, &request.field)?;
    let dir_idx = coordinates
        .find_coordinate(CoordinateType::Direction)
        .ok_or_else(|| WidebandPbcorError::InvalidImage {
            reason: "template image has no direction coordinate".into(),
        })?;
    let dir_coord = coordinates.coordinate(dir_idx);
    let image_dir_ref = direction_spec.reference_direction().frame().direction_ref();
    let ref_dir = direction_spec.reference_direction();
    let image_centre = casa_core::measures::direction::MDirection::from_angles(
        ref_dir.longitude_rad(),
        ref_dir.latitude_rad(),
        image_dir_ref,
    );

    let telescope = resolve_telescope(catalogue)?;

    let [nx, ny] = shape;
    let cells = nx * ny;
    let mut pb_cube = Vec::with_capacity(request.spwlist.len());
    let mut lsrk_freqs_hz = Vec::with_capacity(request.spwlist.len());

    for (&spw_id, &chan_id) in request.spwlist.iter().zip(&request.chanlist) {
        if context.cancel.is_cancelled() {
            return Err(WidebandPbcorError::Cancelled);
        }
        let spw_partitions: Vec<_> = catalogue
            .partitions
            .iter()
            .filter(|entry| entry.window.0 as usize == spw_id)
            .collect();
        let Some(first_part) = spw_partitions.first() else {
            return Err(WidebandPbcorError::InvalidSpwOrChannel {
                spw: spw_id,
                channel: chan_id,
            });
        };
        let Some(&native_freq_hz) = first_part.frequencies_hz.get(chan_id) else {
            return Err(WidebandPbcorError::InvalidSpwOrChannel {
                spw: spw_id,
                channel: chan_id,
            });
        };
        let source_ref = first_part.frequency_frame;
        let lsrk_freq_hz = if matches!(source_ref, FrequencyRef::LSRK | FrequencyRef::REST) {
            native_freq_hz
        } else {
            let frame =
                engine.spectral_frame_observatory_direction(anchor_time, image_centre.clone())?;
            let mut converter = MFrequencyConverter::new(source_ref, FrequencyRef::LSRK);
            converter.convert_hz(native_freq_hz, &frame)?.hz()
        };
        if !lsrk_freq_hz.is_finite() || lsrk_freq_hz <= 0.0 {
            return Err(WidebandPbcorError::InvalidSpwOrChannel {
                spw: spw_id,
                channel: chan_id,
            });
        }

        let mut active_fields = BTreeSet::new();
        for part in &spw_partitions {
            for field in &part.fields {
                let fid = field.0 as usize;
                if selected_fields.contains(&fid) {
                    active_fields.insert(fid);
                }
            }
        }
        if active_fields.is_empty() {
            active_fields = selected_fields.clone();
        }

        let mut centres: Vec<[f64; 2]> = Vec::with_capacity(active_fields.len());
        for fid in active_fields {
            let pointing = engine.field_direction_j2000(fid)?;
            let converted = if image_dir_ref == DirectionRef::J2000 {
                pointing.clone()
            } else {
                let frame =
                    engine.spectral_frame_observatory_direction(anchor_time, pointing.clone())?;
                pointing.convert_to(image_dir_ref, &frame)?
            };
            let (lon, lat) = converted.as_angles();
            if let Some(pixel) = pointing_pixel(dir_coord, [lon, lat]).map_err(|source| {
                WidebandPbcorError::InvalidImage {
                    reason: format!("cannot project FIELD {fid} pointing onto image: {source}"),
                }
            })? {
                centres.push(pixel);
            }
        }

        let primary_beam = resolve_primary_beam(catalogue, &telescope, lsrk_freq_hz)?;
        let saved_beam = SavedRadialPrimaryBeam::new(primary_beam);
        let problem_1ch =
            build_single_channel_pb_problem(shape, direction_spec, lsrk_freq_hz, cells)?;
        let pb_centres: PrimaryBeamCentres =
            [(ImageDomainRole::Main, centres)].into_iter().collect();
        let analytic =
            AnalyticPrimaryBeam::from_saved(&problem_1ch, Some(&pb_centres), &saved_beam)?;
        let plane = analytic.plane(&ImageDomainRole::Main, 0)?;
        pb_cube.push(plane);
        lsrk_freqs_hz.push(lsrk_freq_hz);
    }

    Ok((pb_cube, lsrk_freqs_hz))
}

fn write_work_mask(
    image: &mut PagedImage<f32>,
    mask: Option<&ArrayD<bool>>,
) -> Result<(), ImageError> {
    if let Some(mask) = mask {
        image.put_mask_slice("mask0", mask, &[0; 4])?;
        image.set_default_mask("mask0")?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn write_pb_workdirectory(
    request: &WidebandPbcorRequest,
    shape: [usize; 2],
    coordinates: &CoordinateSystem,
    template_info: &ImageInfo,
    template_units: &str,
    template_mask: Option<&ArrayD<bool>>,
    pb_cube: &[Vec<f32>],
    lsrk_freqs_hz: &[f64],
    pb_taylor: Vec<Vec<f32>>,
) -> Result<ComputedPbTaylor, WidebandPbcorError> {
    let cells = shape[0] * shape[1];
    let work_dir = PathBuf::from(format!(
        "{}.pbcor.workdirectory",
        request.imagename.display()
    ));
    if work_dir.exists() {
        fs::remove_dir_all(&work_dir).map_err(|source| WidebandPbcorError::Io {
            operation: "removing existing workdirectory",
            path: work_dir.clone(),
            source,
        })?;
    }
    fs::create_dir_all(&work_dir).map_err(|source| WidebandPbcorError::Io {
        operation: "creating workdirectory",
        path: work_dir.clone(),
        source,
    })?;

    let base_name = request
        .imagename
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("image");

    let pb_cube_path = work_dir.join(format!("{base_name}.pb.cube"));
    write_pb_cube(
        &pb_cube_path,
        shape,
        coordinates,
        template_info,
        template_units,
        pb_cube,
        lsrk_freqs_hz,
    )?;

    let mut pb_taylor_paths = Vec::with_capacity(request.nterms);
    for (term, plane) in pb_taylor.iter().enumerate() {
        let path = work_dir.join(format!("{base_name}.pb.tt{term}"));
        write_staged_image(
            &path,
            shape,
            coordinates,
            template_info,
            template_units,
            plane,
            |image| write_work_mask(image, template_mask),
        )?;
        pb_taylor_paths.push(path);
    }

    let pb_alpha_path = if request.nterms > 1 {
        let alpha_path = work_dir.join(format!("{base_name}.pb.alpha"));
        let thresh = request.pbmin as f32;
        let mut pb_alpha = vec![0.0_f32; cells];
        let mut pb_mask = ArrayD::from_elem(IxDyn(&[shape[0], shape[1], 1, 1]), false);
        for (c, valid) in pb_mask.iter_mut().enumerate() {
            let p0 = pb_taylor[0][c];
            if p0 > thresh && p0 > 0.0 {
                pb_alpha[c] = pb_taylor[1][c] / p0;
                *valid = true;
            } else if p0 >= thresh && p0 > 0.0 {
                pb_alpha[c] = pb_taylor[1][c] / p0;
            }
        }
        write_staged_image(
            &alpha_path,
            shape,
            coordinates,
            template_info,
            "",
            &pb_alpha,
            |image| write_work_mask(image, Some(&pb_mask)),
        )?;
        Some(alpha_path)
    } else {
        None
    };

    Ok(ComputedPbTaylor {
        pb_taylor,
        pb_alpha_path,
        pb_taylor_paths,
        pb_cube_path,
    })
}

fn resolve_selected_fields(
    catalogue: &Catalogue,
    selector: &str,
) -> Result<BTreeSet<usize>, WidebandPbcorError> {
    if catalogue.fields.is_empty() {
        return Err(WidebandPbcorError::InvalidImage {
            reason: "MeasurementSet has no FIELD rows".into(),
        });
    }
    if selector.trim().is_empty() {
        return Ok((0..catalogue.fields.len()).collect());
    }
    let rows: Vec<_> = catalogue
        .fields
        .iter()
        .map(|field| casa_ms::FieldSelectorRow {
            name: &field.name,
            code: field.code.as_deref(),
            flagged: field.flagged.unwrap_or(false),
        })
        .collect();
    let ids = casa_ms::resolve_field_selector_rows(&rows, selector)?;
    if ids.is_empty() {
        return Ok((0..catalogue.fields.len()).collect());
    }
    Ok(ids.into_iter().map(|id| id as usize).collect())
}

fn resolve_telescope(catalogue: &Catalogue) -> Result<String, WidebandPbcorError> {
    catalogue
        .observations
        .first()
        .map(|obs| obs.telescope.clone())
        .filter(|name| !name.is_empty())
        .ok_or_else(|| WidebandPbcorError::InvalidImage {
            reason: "MeasurementSet OBSERVATION table has no telescope name".into(),
        })
}

fn resolve_primary_beam(
    catalogue: &Catalogue,
    telescope: &str,
    beam_ref_freq_hz: f64,
) -> Result<PrimaryBeam, WidebandPbcorError> {
    let trimmed = telescope.trim();
    if trimmed == "ALMA" {
        let metres = casa_core::quanta::Unit::new("m").expect("metres unit");
        let first_diameter = catalogue
            .antennas
            .first()
            .and_then(|ant| ant.dish_diameter.get_value_in(&metres).ok());
        if first_diameter.is_some_and(|d| d < 12.0) {
            return Ok(PrimaryBeam::ACA);
        }
    }
    PrimaryBeam::for_telescope(trimmed, beam_ref_freq_hz).ok_or_else(|| {
        WidebandPbcorError::UnsupportedTelescope {
            telescope: telescope.to_owned(),
        }
    })
}

fn build_single_channel_pb_problem(
    shape: [usize; 2],
    direction: DirectionCoordinateSpec,
    lsrk_freq_hz: f64,
    cells: usize,
) -> Result<CompiledProblem, WidebandPbcorError> {
    let sky = direction.reference_direction();
    let science = ScientificContract::new(
        SpectralContract::new(SpectralSamplingLaw::NEAREST, SpectralCoupling::Independent),
        MeasurementEquationContract::new(
            InstrumentResponse::Scalar,
            DeclaredInnerProducts::new(
                ModelInnerProduct::HermitianEuclidean,
                VisibilityInnerProduct::HermitianEuclidean,
            ),
        ),
    );
    let specification = ProblemSpecification::new(
        science,
        ReconstructionContract::new(
            ReconstructionBasis::Constant,
            ReconstructionAlgorithm::Hogbom,
            ReconstructionControls::new(0, 0.1, 0.0),
            PolarizationContract::new(vec![PolarizationCoordinate::StokesI]),
        ),
        WeightingContract::new(WeightingScheme::Natural, WeightDensityScope::NotApplicable),
        ProductRequirements::new(
            vec![ProductKind::PrimaryBeam],
            ProductNormalization::UnitResponse,
            RestoringBeamPolicy::None,
            ProductValidityPolicies::new(
                PrimaryBeamValidityPolicy::new(
                    0.2,
                    ProductSupportComparison::StrictlyGreater,
                    ProductBlankingPolicy::Zero,
                )?,
                TaylorValidityPolicy::new(
                    TaylorSupportReference::PrincipalResidualTaylor0PositiveMaximum,
                    0.1,
                    ProductSupportComparison::StrictlyGreater,
                    ProductBlankingPolicy::Zero,
                )?,
            )
            .with_uncorrected_mask(UncorrectedImageMaskPolicy::None),
        ),
        ObservationTransactionRequirements::new(ModelColumnWrite::Disabled)
            .with_corrected_data_write(casa_imaging_model::CorrectedDataWrite::Disabled),
        NumericsContract::new(
            vec![NumericPrecision::F64],
            ReductionPolicy::UnorderedWithinBudget,
            FiniteValuePolicy::RejectUnflaggedInput,
            NumericalStage::ALL
                .into_iter()
                .map(|stage| (stage, StageErrorBudget::new(1.0e-7, 1.0e-3)))
                .collect(),
        ),
    );
    let domain = ImageDomainSpec::new(
        ImageDomainRole::Main,
        ImageShape::new(shape[0], shape[1]),
        direction,
        FacetLayout::Single,
        AxisOrder::new([
            ImageAxis::DirectionLongitude,
            ImageAxis::DirectionLatitude,
            ImageAxis::Polarization,
            ImageAxis::Spectral,
        ]),
    );
    let spectral_wcs = SpectralWcs::Linear {
        channels: 1,
        reference_pixel: 0.0,
        reference_frequency_hz: lsrk_freq_hz,
        increment_hz: 1.0e6,
    };
    let spectral = SpectralCoordinateSpec::new(
        FrequencyFrame::Lsrk,
        FrequencyFrame::Lsrk,
        SpectralFrameAnchor::NotApplicable,
        spectral_wcs,
        RestFrequency::Line {
            hertz: lsrk_freq_hz,
        },
        DopplerConvention::Radio,
    );
    let geometry = GeometryInput::new(
        vec![domain],
        casa_imaging_model::CentreLaws::new(
            PhaseCentreLaw::Fixed(sky),
            PointingCentreLaw::PhaseTrackingCentre,
        ),
        UvwCoordinateLaw::PhaseTrackingCentre,
        spectral,
    );
    let spw = SpectralWindowSelection::new(0, vec![0]);
    let partition = PartitionSelection::new(
        PartitionId(0),
        0,
        vec![CorrelationProduct::new(0, Correlation::I)],
    );
    let row_sel = RowSelection::new(
        IdSelection::Only(vec![0]),
        UvSelection::All,
        IntentSelection::All,
    );
    let source = ObservationSourceInput::new(
        ObservationSourceProvenance::new("__widebandpbcor__".to_string()),
        ObservationSelection::new(1, row_sel, vec![partition], vec![spw]),
        SelectedColumns::new(
            VisibilityColumn::Data,
            FlagPolicy::FlagOrFlagRow,
            WeightColumn::Weight,
        ),
        true,
    );
    let observation = compile_observation(ObservationSnapshotInput::new(vec![source]))?;
    let model_lifecycle = ModelLifecycleRequirements::new(
        ModelBounds::new(cells.max(1), cells.max(1), f64::MAX, f64::MAX)?,
        NumericPrecision::F64,
    );
    Ok(casa_imaging_model::compile(ProblemInput::new(
        specification,
        geometry,
        observation,
        model_lifecycle,
    ))?)
}

fn fit_pb_taylor(
    nterms: usize,
    pb_cube: &[Vec<f32>],
    lsrk_freqs_hz: &[f64],
    weights: &[f64],
    reffreq_hz: f64,
    pbmin: f64,
) -> Result<Vec<Vec<f32>>, WidebandPbcorError> {
    let n_chan = pb_cube.len();
    let cells = pb_cube[0].len();
    let reffreq_ghz = reffreq_hz / 1.0e9;
    let freqs: Vec<f64> = lsrk_freqs_hz
        .iter()
        .map(|&hz| (f64::from((hz / 1.0e9) as f32) - reffreq_ghz) / reffreq_ghz)
        .collect();

    let mut hess = vec![0.0_f64; nterms * nterms];
    for ii in 0..nterms {
        for jj in 0..nterms {
            let sum: f64 = freqs
                .iter()
                .zip(weights)
                .map(|(&f, &w)| f.powi((ii + jj) as i32) * w)
                .sum();
            hess[ii * nterms + jj] = sum / n_chan as f64;
        }
    }
    let normval = hess[0];
    if !normval.is_finite() || normval <= 0.0 {
        return Err(WidebandPbcorError::SingularFrequencySystem);
    }
    for entry in &mut hess {
        *entry /= normval;
    }
    let inv_hess =
        invert_square_matrix(&hess, nterms).ok_or(WidebandPbcorError::SingularFrequencySystem)?;

    let mut ptays = vec![vec![0.0_f32; cells]; nterms];
    let pbthresh = pbmin as f32;
    let mut rhs = vec![0.0_f64; nterms];

    for cell in 0..cells {
        if pb_cube[0][cell] > pbthresh {
            for (ii, rhs_slot) in rhs.iter_mut().enumerate() {
                let sum: f64 = freqs
                    .iter()
                    .zip(pb_cube.iter().zip(weights))
                    .map(|(&f, (plane, &w))| f.powi(ii as i32) * f64::from(plane[cell]) * w)
                    .sum();
                *rhs_slot = (sum / n_chan as f64) / normval;
            }
            for tt in 0..nterms {
                let mut val = 0.0_f64;
                for jj in 0..nterms {
                    val += inv_hess[tt * nterms + jj] * rhs[jj];
                }
                ptays[tt][cell] = val as f32;
            }
        }
    }

    for cell in 0..cells {
        if ptays[0][cell] < pbthresh {
            for plane in &mut ptays {
                plane[cell] = 0.0;
            }
        }
    }

    Ok(ptays)
}

fn invert_square_matrix(matrix: &[f64], n: usize) -> Option<Vec<f64>> {
    let mut aug = vec![0.0_f64; n * (2 * n)];
    for r in 0..n {
        for c in 0..n {
            aug[r * (2 * n) + c] = matrix[r * n + c];
        }
        aug[r * (2 * n) + n + r] = 1.0;
    }
    for col in 0..n {
        let mut pivot_row = col;
        let mut pivot_abs = aug[col * (2 * n) + col].abs();
        for row in (col + 1)..n {
            let cand = aug[row * (2 * n) + col].abs();
            if cand > pivot_abs {
                pivot_abs = cand;
                pivot_row = row;
            }
        }
        if !pivot_abs.is_finite() || pivot_abs <= 1.0e-15 {
            return None;
        }
        if pivot_row != col {
            for c in 0..(2 * n) {
                aug.swap(col * (2 * n) + c, pivot_row * (2 * n) + c);
            }
        }
        let diag = aug[col * (2 * n) + col];
        for c in 0..(2 * n) {
            aug[col * (2 * n) + c] /= diag;
        }
        for row in 0..n {
            if row == col {
                continue;
            }
            let factor = aug[row * (2 * n) + col];
            if factor != 0.0 {
                for c in 0..(2 * n) {
                    aug[row * (2 * n) + c] -= factor * aug[col * (2 * n) + c];
                }
            }
        }
    }
    let mut inv = vec![0.0_f64; n * n];
    for r in 0..n {
        for c in 0..n {
            inv[r * n + c] = aug[r * (2 * n) + n + c];
        }
    }
    Some(inv)
}

fn write_pb_cube(
    path: &Path,
    shape: [usize; 2],
    template_coords: &CoordinateSystem,
    template_info: &ImageInfo,
    units: &str,
    planes: &[Vec<f32>],
    lsrk_freqs_hz: &[f64],
) -> Result<(), WidebandPbcorError> {
    let [nx, ny] = shape;
    let nchan = planes.len();
    let mut coords = CoordinateSystem::new();
    let dir_idx = template_coords
        .find_coordinate(CoordinateType::Direction)
        .ok_or_else(|| WidebandPbcorError::InvalidImage {
            reason: "template image lacks direction coordinate".into(),
        })?;
    coords.add_coordinate(template_coords.coordinate(dir_idx).clone());
    if let Some(stokes_idx) = template_coords.find_coordinate(CoordinateType::Stokes) {
        coords.add_coordinate(template_coords.coordinate(stokes_idx).clone());
    } else {
        coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
    }
    let rest_freq_hz = template_coords
        .find_coordinate(CoordinateType::Spectral)
        .and_then(|idx| match template_coords.coordinate(idx) {
            CoordinateModel::Spectral(spec) => spec.rest_frequencies().first().copied(),
            _ => None,
        })
        .unwrap_or(lsrk_freqs_hz[0]);
    let spectral = if nchan <= 1 {
        SpectralCoordinate::new(
            FrequencyRef::LSRK,
            lsrk_freqs_hz[0],
            1.0e6,
            0.0,
            rest_freq_hz,
        )
    } else {
        let inc = (lsrk_freqs_hz[nchan - 1] - lsrk_freqs_hz[0]) / (nchan - 1) as f64;
        SpectralCoordinate::from_tabular(
            FrequencyRef::LSRK,
            (0..nchan).map(|i| i as f64).collect(),
            lsrk_freqs_hz.to_vec(),
            lsrk_freqs_hz[0],
            inc,
            0.0,
            rest_freq_hz,
        )?
    };
    coords.add_coordinate(spectral);
    *coords.obs_info_mut() = template_coords.obs_info().clone();

    let mut data = ArrayD::zeros(IxDyn(&[nx, ny, 1, nchan]));
    let mut mask = ArrayD::from_elem(IxDyn(&[nx, ny, 1, nchan]), false);
    for (ch, plane) in planes.iter().enumerate() {
        for x in 0..nx {
            for y in 0..ny {
                let v = plane[x * ny + y];
                data[[x, y, 0, ch]] = v;
                mask[[x, y, 0, ch]] = v > 0.1;
            }
        }
    }

    let mut img = PagedImage::<f32>::create_with_tile_shape_and_cache(
        vec![nx, ny, 1, nchan],
        vec![nx, ny, 1, 1],
        coords,
        path,
        CACHE_BYTES,
    )?;
    img.put_slice(&data, &[0, 0, 0, 0])?;
    img.put_mask_slice("mask0", &mask, &[0, 0, 0, 0])?;
    img.set_default_mask("mask0")?;
    img.set_units(units)?;
    img.set_image_info(&ImageInfo {
        beam_set: casa_images::ImageBeamSet::default(),
        ..template_info.clone()
    })?;
    img.save()?;
    Ok(())
}
