// SPDX-License-Identifier: LGPL-3.0-or-later
//! Attachment and visibility-equation state shared by calibrater operations.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use casa_components::ComponentList;
use casa_core::{RecordValue, ScalarValue, Value};
use casa_ms::{MeasurementSet, MsSelection, SubtableId};
use casa_tables::RequiredScalarColumnValues;

use crate::attachment::OpenedMs;
use crate::bandpass::{BandpassFrequencyInterval, BandpassSolveControls, GatherFrequencyLayout};
use crate::execute::{ApplyTermCounts, LibraryApplyRegistration};
use crate::listing::{CalibrationListingReport, list_calibration, publish_listing};

use crate::{
    apply::ApplyCalibrationTableSpec,
    attachment::{AttachmentError, AttachmentMode, AttachmentOptions, CalibrationAttachment},
    model_columns::{delete_calibration_model, reset_calibration_set},
    models::{VisibilityFitRequest, fit_visibility_component},
    output::CalibrationOutputMode,
    solve::{
        CalibrationDataset, CalibrationError, CalibrationSolveRequest, CalibrationSolveResult,
        GainNormalization, GainSolveMode, GainSolveModelSource, point_model_stokes,
    },
};

mod apply;
pub(crate) mod ep_cache;
mod leakage;
pub(crate) mod legacy_ep;
mod state;
mod table_tools;
mod traditional_apply;
mod weights;

use legacy_ep::LegacyEpSolver;

/// State shared by the calibrater's model, apply and solve operations.
#[derive(Default)]
pub struct CalibraterLifecycle {
    legacy_iterator: bool,
    equation: Option<VisibilityEquation>,
    last_activity: Option<RecordValue>,
    last_solve_stats: Option<RecordValue>,
    correlation_dependent_flags: Option<bool>,
    using_callibrary: bool,
}

struct VisibilityEquation {
    attachment: CalibrationAttachment,
    model: CalibraterModel,
    apply: ApplyTerms,
    solve: Option<ConfiguredSolve>,
    solve_description: Option<String>,
    opacity_spectral_windows: Option<usize>,
}

impl VisibilityEquation {
    fn check_opacity_parameters(&self) -> Result<(), CalibraterLifecycleError> {
        if self.apply.tableless_opacity.is_empty() {
            return Ok(());
        }
        let failure = CalibraterLifecycleError::ApplyConfiguration;
        if !self.apply.tables.is_empty() {
            let ms = MeasurementSet::open(self.attachment.path()).map_err(AttachmentError::from)?;
            let request = crate::apply::ApplyPlanRequest {
                selection: self.attachment.selection().clone(),
                apply_mode: crate::apply::ApplyMode::Trial,
                parang: self.apply.parang_terms > 0,
                calibration_tables: self.apply.tables.clone(),
            };
            let (plan, _) = crate::plan::plan_with_visibility_metadata(&ms, &request, None)
                .map_err(|error| failure(error.to_string()))?;
            if !crate::execute::has_usable_apply_rows(&plan) {
                return Ok(());
            }
        }
        Err(failure("Error in TOpac::calcPar()".into()))
    }
}

enum ConfiguredSolve {
    Task {
        request: Box<CalibrationSolveRequest>,
        mode: CalibrationOutputMode,
        invalid_mode: bool,
        bandpass: BandpassSolveControls,
        spline_mode: Option<SplineMode>,
        tf: Option<crate::solve::TfSolveSettings>,
    },
    LegacyEp(Box<LegacyEpSolver>),
    SingleDish(Box<crate::sd_solver::tool::Solver>),
    GatherOnly {
        request: Box<crate::solve::GainSolveRequest>,
        mode: CalibrationOutputMode,
        subtype: &'static str,
        channelized: bool,
        parameters: usize,
        frequency: Option<BandpassFrequencyInterval>,
    },
    Polarization {
        request: Box<crate::solve::grouping::leakage::LeakageSolveRequest>,
        invalid_mode: bool,
    },
}

enum SplineMode {
    SelectedFields(String),
    AllFields(String),
}

impl SplineMode {
    fn options(&self) -> crate::solve::gspline::ToolOptions<'_> {
        let (mode, all_fields) = match self {
            Self::SelectedFields(mode) => (mode.as_str(), false),
            Self::AllFields(mode) => (mode.as_str(), true),
        };
        crate::solve::gspline::ToolOptions { mode, all_fields }
    }
}

#[derive(Default)]
struct ApplyTerms {
    tables: Vec<ApplyCalibrationTableSpec>,
    table_snapshots: BTreeMap<PathBuf, traditional_apply::RegisteredApplySnapshot>,
    library_tables: Vec<LibraryApplyRegistration>,
    counts: ApplyTermCounts,
    parang_terms: usize,
    parang_calwt: bool,
    tableless_opacity: Vec<traditional_apply::TablelessOpacity>,
    additive: crate::execute::additive::ToolState,
}

#[derive(Clone, Copy, Default)]
enum CalibraterModel {
    #[default]
    FromMeasurementSet,
    Point([f32; 4]),
}

/// A stateful calibrater operation failed.
#[derive(Debug, thiserror::Error)]
pub enum CalibraterLifecycleError {
    /// The operation needs an attached MeasurementSet.
    #[error("calibrater has no open MeasurementSet")]
    Unattached,
    /// No solver is configured in the current visibility equation.
    #[error("Please run setsolve before attempting to solve.")]
    NoSolver,
    /// The requested amplitude/phase solve mode is rejected during execution.
    #[error("unrecognized amplitude/phase solve mode")]
    InvalidSolveMode,
    /// The installed CASA tool executes the spline solver via VI1.
    #[error("gain spline solves require the legacy visibility iterator")]
    SplineNeedsLegacyIterator,
    /// The specialized setter could not parse a reference antenna selection.
    #[error("{0}")]
    ReferenceAntennaSelection(String),
    /// Delay solving requires an explicit reference antenna.
    #[error("specify a reference antenna explicitly")]
    DelayNeedsReference,
    /// The image setter requires a configured solver.
    #[error("Calibrater::setmodel() called before Calibrater::setsolve()")]
    ImageNeedsSolver,
    /// Only the legacy EP solver can own an image model.
    #[error("Internal error: setModel() not yet supported for non EPJones type.")]
    ImageNeedsEp,
    /// The EP solver uses the original visibility iterator.
    #[error("Error in Calibrater::setsolve.")]
    EpNeedsLegacyIterator,
    /// The pinned opacity types configure but cannot produce a solve product.
    #[error("The configured opacity type cannot solve a calibration table.")]
    OpacityCannotSolve,
    /// A gathered direct solve reached an unavailable fitting stage.
    #[error("The configured {0} type cannot solve a calibration table.")]
    GatherOnlyCannotSolve(&'static str),
    /// The polarization solve could not be configured or completed.
    #[error("{0}")]
    LeakageSolve(String),
    /// A single-dish calibration could not be configured or completed.
    #[error("{0}")]
    SingleDishSolve(String),
    /// A point model must contain at most four finite CASA Stokes values.
    #[error("a point model requires up to four finite Stokes values")]
    InvalidPointModel,
    /// CASA 6.7.6 uses the SPW selector for channel selection.
    #[error(
        "Error in Calibrater::selectvis(): Old-fashioned chanmode selection is no longer supported!"
    )]
    ObsoleteChannelMode,
    /// The legacy iterator's velocity selector is disabled in pinned CASA.
    #[error("Error in Calibrater::selectvis(): Exception: Method not implemented.")]
    LegacyVelocityMode,
    /// The legacy channel window lies outside a selected spectral window.
    #[error(
        "Error in Calibrater::selectvis(): Failed AlwaysAssert start >= 0 && start + channelGroupSize_p <= nChan_p"
    )]
    LegacyChannelBounds,
    /// CASA's visibility component fitter uses the legacy iterator.
    #[error("Calibrater::modelfit not implemented")]
    FitNeedsLegacyIterator,
    /// The attached tool could not initialize its visibility weights.
    #[error("Error in Calibrater::initWeights.")]
    InitWeights(#[source] casa_ms::MsError),
    /// The newer CASA visibility iterator does not implement accumulation.
    #[error("Calibrater::accumulate not implemented")]
    AccumulateNeedsLegacyIterator,
    /// CASA reports a generic accumulation failure after logging its cause.
    #[error("Error in Calibrater::accumulate.")]
    Accumulate(#[source] casa_ms::MsError),
    /// Creating a calibration table failed.
    #[error("{0}")]
    CreateTable(String),
    /// Creating or updating the calibration table from supplied parameters failed.
    #[error("Error in Calibrater::specifycal.")]
    Specify(#[source] Box<crate::gencal::GencalError>),
    /// Transferring a flux scale using the attached dataset failed.
    #[error("{0}")]
    FluxScale(String),
    /// Smoothing an attached calibration table failed.
    #[error("Error in Calibrater::smooth.")]
    Smooth(#[source] casa_ms::MsError),
    /// Re-referencing an attached calibration table failed.
    #[error("Error in Calibrater::reRefant.")]
    Rereference(#[source] casa_ms::MsError),
    /// MeasurementSet attachment or visibility selection failed.
    #[error(transparent)]
    Attachment(#[from] AttachmentError),
    /// A tool apply term could not be configured.
    #[error("{0}")]
    ApplyConfiguration(String),
    /// The configured solver could not complete.
    #[error(transparent)]
    Solve(#[from] CalibrationError),
}

impl CalibraterLifecycle {
    /// Transfer a flux scale and record the direct tool's HISTORY entries.
    ///
    /// # Errors
    /// Returns an error without an attachment, valid selection or writable product.
    pub fn fluxscale_tool(
        &self,
        mut request: crate::fluxscale::FluxScaleRequest,
    ) -> Result<crate::fluxscale::FluxScaleReport, CalibraterLifecycleError> {
        let path = self.equation()?.attachment.path();
        request.options.measurement_set = Some(path.to_owned());
        crate::fluxscale::fluxscale_tool(&request, path)
            .map_err(CalibraterLifecycleError::FluxScale)
    }

    /// Create or update a prior table using the attached dataset's axes.
    ///
    /// # Errors
    /// Returns an error without an attachment or if the prescription fails.
    pub fn specify_calibration(
        &self,
        specification: crate::gencal::CalibrationSpecification<'_>,
    ) -> Result<(), CalibraterLifecycleError> {
        let attachment = &self.equation()?.attachment;
        specification
            .write(
                attachment.path(),
                self.legacy_iterator,
                attachment.selection(),
            )
            .map_err(|error| {
                tracing::error!(%error, "Calibration specification failed");
                CalibraterLifecycleError::Specify(Box::new(error))
            })
    }

    /// Choose the visibility iterator before opening a MeasurementSet.
    ///
    /// Returns false when a MeasurementSet is already attached.
    #[must_use]
    pub fn set_legacy_iterator(&mut self, legacy: bool) -> bool {
        if self.equation.is_some() {
            return false;
        }
        self.legacy_iterator = legacy;
        true
    }

    /// Whether the calibrater is configured to open the legacy iterator.
    #[must_use]
    pub fn legacy_iterator(&self) -> bool {
        self.legacy_iterator
    }

    /// Attach a MeasurementSet and start a new visibility equation.
    ///
    /// The equation reads its model from the attached MeasurementSet until an
    /// explicit point model is installed.
    ///
    /// # Errors
    ///
    /// Returns an error when the MeasurementSet cannot be opened.
    pub fn open(&mut self, path: &Path) -> Result<(), CalibraterLifecycleError> {
        self.open_with_scratch(path, false, false, false)
    }

    /// Attach a writable MeasurementSet, initializing requested scratch
    /// columns that are absent. Existing columns retain their values.
    ///
    /// # Errors
    /// The MeasurementSet cannot be opened for update or scratch cannot be
    /// initialized.
    pub fn open_with_scratch(
        &mut self,
        path: &Path,
        compress: bool,
        add_corrected: bool,
        add_model: bool,
    ) -> Result<(), CalibraterLifecycleError> {
        self.equation = None;
        let attachment = if casa_ms::observation_io::is_msv4_store(path) {
            if compress || add_corrected || add_model || self.legacy_iterator {
                return Err(AttachmentError::from(casa_ms::MsError::InvalidInput(
                    "MSv4 calibrater requires the modern iterator, compress=False, addcorr=False and addmodel=False (#2597)".into()
                )).into());
            }
            CalibrationAttachment::open_observation(path)?
        } else {
            let attachment = CalibrationAttachment::attach(
                path,
                AttachmentMode::Open,
                AttachmentOptions::default(),
                MsSelection::default(),
            )?;
            std::fs::OpenOptions::new()
                .write(true)
                .open(attachment.path().join("table.dat"))
                .map_err(|error| {
                    AttachmentError::from(casa_ms::MsError::InvalidInput(format!(
                        "cannot open {} for update: {error}",
                        attachment.path().display(),
                    )))
                })?;
            if add_corrected || add_model {
                let opened = OpenedMs::open(attachment.path())
                    .and_then(|opened| {
                        opened.initialize_calibrater(compress, add_corrected, add_model)
                    })
                    .map_err(AttachmentError::from)?;
                opened.release().map_err(AttachmentError::from)?;
            }
            attachment
        };
        self.equation = Some(VisibilityEquation {
            attachment,
            model: CalibraterModel::FromMeasurementSet,
            apply: ApplyTerms::default(),
            solve: None,
            solve_description: None,
            opacity_spectral_windows: None,
        });
        Ok(())
    }

    /// The path of the currently attached MeasurementSet.
    #[must_use]
    pub fn dataset_path(&self) -> Option<&Path> {
        self.equation
            .as_ref()
            .map(|equation| equation.attachment.path())
    }

    /// List calibration solutions using the attached MeasurementSet's
    /// antenna, field and spectral-window selections. A nonempty listfile
    /// is created atomically and refused when it already exists.
    ///
    /// # Errors
    ///
    /// The tool is detached, a table or selector is invalid, or a listing
    /// file cannot be published.
    pub fn list_calibration(
        &self,
        caltable: &Path,
        field: &str,
        antenna: &str,
        spw: &str,
        listfile: &str,
        page_rows: i32,
    ) -> Result<CalibrationListingReport, String> {
        let Some(dataset) = self.dataset_path() else {
            return Err(if caltable.exists() {
                "MSSelection::getTEN() called without setting the MS".into()
            } else {
                format!("Table {} does not exist.", caltable.display())
            });
        };
        #[cfg(unix)]
        let ms = MeasurementSet::open_retained_read(dataset);
        #[cfg(not(unix))]
        let ms = MeasurementSet::open(dataset);
        let ms = ms.map_err(|error| error.to_string())?;
        let listing = list_calibration(&ms, caltable, field, antenna, spw, page_rows)?;
        if listfile.is_empty() {
            return Ok(CalibrationListingReport {
                listing: Some(listing),
                listfile: None,
            });
        }
        if let Some(error) = listing.error {
            return Err(error);
        }
        publish_listing(Path::new(listfile), &listing.lines())?;
        Ok(CalibrationListingReport {
            listing: None,
            listfile: Some(listfile.into()),
        })
    }

    /// Release the current equation and attachment. The iterator choice is
    /// retained for the next call to `open`.
    pub fn close(&mut self) {
        self.equation = None;
        self.last_activity = None;
        self.last_solve_stats = None;
        self.correlation_dependent_flags = None;
        self.using_callibrary = false;
    }

    /// Replace the selected rows and channels and reset apply and solve.
    ///
    /// A successful selection keeps the installed point model. A selection
    /// error reinitializes the equation over the same MeasurementSet.
    ///
    /// # Errors
    ///
    /// Returns an error without an open dataset or if a selector fails.
    pub fn select(&mut self, selection: MsSelection) -> Result<(), CalibraterLifecycleError> {
        self.select_with_channel_mode(selection, "none", [1, 0, 1])
    }

    /// Select data with the Python tool's channel mode and legacy channel
    /// count, start and step. The modern iterator uses the SPW expression.
    ///
    /// # Errors
    /// The dataset or selector is invalid, or the removed channel-mode
    /// selector was requested.
    pub fn select_with_channel_mode(
        &mut self,
        mut selection: MsSelection,
        channel_mode: &str,
        legacy_channels: [i64; 3],
    ) -> Result<(), CalibraterLifecycleError> {
        let legacy_iterator = self.legacy_iterator;
        let equation = self.equation_mut()?;
        let selected = equation
            .attachment
            .select(selection.clone())
            .map_err(Into::into)
            .and_then(|()| match channel_mode {
                "none" => Ok(()),
                _ if !legacy_iterator => Err(CalibraterLifecycleError::ObsoleteChannelMode),
                "velocity" | "opticalvelocity" => Err(CalibraterLifecycleError::LegacyVelocityMode),
                mode => {
                    selection.spw = Some(legacy_spw_expression(
                        &equation.attachment,
                        (mode == "channel").then_some(legacy_channels),
                    )?);
                    equation.attachment.select(selection).map_err(Into::into)
                }
            });
        equation.apply = ApplyTerms::default();
        equation.solve = None;
        if let Err(error) = selected {
            equation.attachment.reset_selection();
            equation.model = CalibraterModel::FromMeasurementSet;
            return Err(error);
        }
        Ok(())
    }

    /// Install an explicit constant Stokes model. Empty and four-zero
    /// vectors both install zero flux.
    ///
    /// # Errors
    ///
    /// Returns an error without an open dataset or for an invalid vector.
    pub fn set_point_model(&mut self, stokes: &[f64]) -> Result<(), CalibraterLifecycleError> {
        let equation = self.equation_mut()?;
        let stokes =
            point_model_stokes(stokes).ok_or(CalibraterLifecycleError::InvalidPointModel)?;
        equation.model = CalibraterModel::Point(stokes);
        Ok(())
    }

    /// Append an applied calibration term in call order.
    ///
    /// # Errors
    ///
    /// Returns an error without an open dataset.
    pub fn add_apply(
        &mut self,
        apply: ApplyCalibrationTableSpec,
    ) -> Result<(), CalibraterLifecycleError> {
        self.equation_mut()?.apply.tables.push(apply);
        Ok(())
    }

    /// Set the parallactic-angle apply term in the current equation.
    ///
    /// # Errors
    ///
    /// Returns an error without an open dataset.
    pub fn set_parallactic_angle(&mut self, apply: bool) -> Result<(), CalibraterLifecycleError> {
        let terms = &mut self.equation_mut()?.apply;
        terms.parang_terms = usize::from(apply);
        terms.parang_calwt = false;
        Ok(())
    }

    /// Reset the selected scratch calibration columns with the iterator
    /// that opened this MeasurementSet.
    ///
    /// # Errors
    ///
    /// Returns an error without an open dataset, when the iterator does not
    /// support the operation, or when the scratch update fails.
    pub fn init_cal_set(&self, calset: i64) -> Result<(), CalibraterLifecycleError> {
        let equation = self.equation()?;
        let mut opened =
            OpenedMs::open(equation.attachment.path()).map_err(AttachmentError::from)?;
        opened.lock = reset_calibration_set(
            &mut opened.measurement_set,
            equation.attachment.selection(),
            calset,
            self.legacy_iterator,
            opened.lock,
        )
        .map_err(AttachmentError::from)?;
        opened.release().map_err(AttachmentError::from)?;
        Ok(())
    }

    /// Delete model data on the actual attachment. The explicit field and
    /// SPW expressions address virtual models. Scratch removal is global.
    ///
    /// # Errors
    /// The MeasurementSet is missing, a selector is invalid, or a write fails.
    pub fn delete_model(
        &self,
        field: Option<&str>,
        spw: Option<&str>,
        virtual_model: bool,
        scratch: bool,
    ) -> Result<(), CalibraterLifecycleError> {
        let equation = self.equation()?;
        if !virtual_model && !scratch {
            return Ok(());
        }
        let mut opened =
            OpenedMs::open(equation.attachment.path()).map_err(AttachmentError::from)?;
        delete_calibration_model(
            &mut opened.measurement_set,
            field,
            spw,
            virtual_model,
            scratch,
            &mut opened.lock,
        )
        .map_err(AttachmentError::from)?;
        opened.release().map_err(AttachmentError::from)?;
        Ok(())
    }

    /// Describe the existing MAIN and SOURCE virtual model field records.
    ///
    /// # Errors
    /// The tool has no open MeasurementSet or its model records cannot be read.
    pub fn model_header_lines(&self) -> Result<Vec<String>, CalibraterLifecycleError> {
        let equation = self.equation()?;
        equation
            .attachment
            .with_write(|ms, _, _| {
                let main = ms.main_table();
                if main.row_count() == 0 {
                    return Ok(Vec::new());
                }
                let mut fields = std::collections::BTreeSet::new();
                for rows in (0..main.row_count()).step_by(65_536) {
                    let end = (rows + 65_536).min(main.row_count());
                    let indices = (rows..end).collect::<Vec<_>>();
                    let columns =
                        main.required_scalar_columns_owned_for_rows(&["FIELD_ID"], &indices)?;
                    let Some(RequiredScalarColumnValues::Int32(ids)) = columns.get("FIELD_ID")
                    else {
                        return Err(casa_ms::MsError::InvalidInput(
                            "FIELD_ID must be Int32".into(),
                        )
                        .into());
                    };
                    fields.extend(ids.iter().filter_map(|&id| usize::try_from(id).ok()));
                }
                let field = ms.field()?;
                let mut lines = vec!["MS Header field records:".into()];
                let mut has_pointer = false;
                for table in [Some(main), ms.subtable(SubtableId::Source)]
                    .into_iter()
                    .flatten()
                {
                    let keywords = table.keywords();
                    for &id in &fields {
                        if let Some(Value::Scalar(ScalarValue::String(key))) =
                            keywords.get(&format!("definedmodel_field_{id}"))
                        {
                            has_pointer = true;
                            if keywords.get(key).is_some() {
                                lines.push(format!(" {} (id = {id})", field.name(id)?));
                            }
                        }
                    }
                }
                if !has_pointer {
                    lines.push(" None.".into());
                }
                Ok(lines)
            })
            .map_err(Into::into)
    }

    /// Fit a visibility component using the tool's current selection.
    ///
    /// # Errors
    /// The dataset or selection is invalid, the fit fails, or the requested
    /// component table cannot be written.
    pub fn fit_model(
        &self,
        request: VisibilityFitRequest<'_>,
        output: Option<&Path>,
    ) -> Result<Vec<f64>, CalibraterLifecycleError> {
        if !self.legacy_iterator {
            return Err(CalibraterLifecycleError::FitNeedsLegacyIterator);
        }
        let equation = self.equation()?;
        equation
            .attachment
            .with_write(|ms, selection, _| {
                let fit = fit_visibility_component(ms, selection, request)?;
                if let Some(path) = output {
                    ComponentList::from(vec![fit.component])
                        .write_table(path)
                        .map_err(|error| casa_ms::MsError::InvalidInput(error.to_string()))?;
                }
                Ok(fit.parameters)
            })
            .map_err(Into::into)
    }

    /// Configure the solver for the current visibility equation.
    ///
    /// # Errors
    ///
    /// Returns an error without an open dataset.
    pub fn set_solve(
        &mut self,
        request: CalibrationSolveRequest,
        mode: CalibrationOutputMode,
    ) -> Result<(), CalibraterLifecycleError> {
        self.configure_solve(
            request,
            mode,
            Some(GainSolveMode::AmplitudePhase),
            GainNormalization::Mean,
            -1.,
            None,
        )
    }

    /// Return whether CASA recognizes this calibration factory name.
    #[must_use]
    pub fn recognizes_calibration_type(kind: &str) -> bool {
        traditional_apply::calibration_factory_type(kind).is_some()
    }

    /// Resolve CASA factory spellings before reading solver-specific options.
    #[must_use]
    pub fn direct_solve_factory_alias(kind: &str) -> Option<&'static str> {
        match traditional_apply::calibration_factory_type(kind) {
            Some("KAntPos Jones") => Some("KANTPOS"),
            Some("Fringe Jones") => Some("FRINGE"),
            Some("Accor Jones") => Some("ACCOR"),
            Some(alias @ ("SDSKY_PS" | "SDSKY_RASTER" | "SDGAIN_OTFD")) => Some(alias),
            None if kind.to_ascii_uppercase().contains("SDSKY_OTF") => Some("SDSKY_OTF"),
            _ => None,
        }
    }

    /// Set the Python tool's solve configuration, including modes validated
    /// only when CASA actually attempts a fit.
    ///
    /// # Errors
    /// Returns an error without an open dataset or a required reference antenna.
    pub fn set_tool_solve(
        &mut self,
        request: CalibrationSolveRequest,
        mode: CalibrationOutputMode,
        visibility_mode: Option<GainSolveMode>,
        normalization: GainNormalization,
        preaverage_seconds: f64,
    ) -> Result<(), CalibraterLifecycleError> {
        let equation = self.equation()?;
        if let CalibrationSolveRequest::Gain(gain) = &request
            && gain.gain_type.is_delay()
        {
            let ms =
                MeasurementSet::open(equation.attachment.path()).map_err(AttachmentError::from)?;
            let refants = crate::solve::grouping::resolve_refants(&ms, &gain.refant)
                .map_err(CalibrationError::from)?;
            if !refants.first().is_some_and(|&id| id >= 0) {
                return Err(CalibraterLifecycleError::DelayNeedsReference);
            }
        }
        self.configure_solve(
            request,
            mode,
            visibility_mode,
            normalization,
            preaverage_seconds,
            None,
        )
    }

    /// Configure the dedicated legacy gain spline solver and its literal mode.
    /// The mode selects fitted components and is preserved in the table.
    ///
    /// # Errors
    /// Returns an error when no MeasurementSet is open.
    pub fn set_tool_spline(
        &mut self,
        gain: crate::solve::GainSolveRequest,
        controls: crate::solve::GainSplineControls,
        mode: CalibrationOutputMode,
        spline_mode: String,
    ) -> Result<(), CalibraterLifecycleError> {
        self.configure_solve(
            CalibrationSolveRequest::GainSpline { gain, controls },
            mode,
            Some(GainSolveMode::AmplitudePhase),
            GainNormalization::Mean,
            -1.,
            Some(SplineMode::SelectedFields(spline_mode)),
        )
    }

    /// Configure the generic GSPLINE solver. Its legacy output includes all
    /// FIELD IDs in the attached MS, using only the selected inputs for fitting.
    /// # Errors
    /// Returns an error when no MeasurementSet is open.
    pub fn set_tool_generic_spline(
        &mut self,
        gain: crate::solve::GainSolveRequest,
        mode: CalibrationOutputMode,
        spline_mode: String,
    ) -> Result<(), CalibraterLifecycleError> {
        let controls = crate::solve::GainSplineControls {
            splinetime: 7200.,
            npointaver: 2,
            phasewrap: 0.,
        };
        self.configure_solve(
            CalibrationSolveRequest::GainSpline { gain, controls },
            mode,
            Some(GainSolveMode::AmplitudePhase),
            GainNormalization::Mean,
            -1.,
            Some(SplineMode::AllFields(spline_mode)),
        )
    }

    /// Configure the Tf Jones factory with the scalar gain fitter.
    ///
    /// # Errors
    /// Returns an error when no MeasurementSet is open.
    pub fn set_tool_tf(
        &mut self,
        mut gain: crate::solve::GainSolveRequest,
        mode: CalibrationOutputMode,
        frequency: Option<crate::bandpass::BandpassFrequencyInterval>,
        invalid_mode: bool,
    ) -> Result<(), CalibraterLifecycleError> {
        let equation = self.equation_mut()?;
        gain.gain_type = crate::solve::GainType::T;
        equation.solve = Some(ConfiguredSolve::Task {
            request: Box::new(CalibrationSolveRequest::Gain(gain)),
            mode,
            invalid_mode,
            bandpass: BandpassSolveControls::default(),
            spline_mode: None,
            tf: Some(crate::solve::TfSolveSettings { frequency }),
        });
        equation.solve_description = None;
        Ok(())
    }

    /// Resolve the primary reference antenna before replacing the previous
    /// solve configuration. Use this for families that consume at most one
    /// reference antenna.
    ///
    /// # Errors
    /// Returns an error if the attached MS or antenna selection is invalid.
    pub fn resolve_primary_tool_refant(
        &self,
        reference: crate::solve::RefAntSelector,
    ) -> Result<crate::solve::RefAntSelector, CalibraterLifecycleError> {
        use crate::solve::RefAntSelector;

        let RefAntSelector::Expression { selection, .. } = reference else {
            return Ok(reference);
        };
        let ms = MeasurementSet::open(self.equation()?.attachment.path())
            .map_err(AttachmentError::from)?;
        let antennas = ms.resolve_reference_antennas(&selection).map_err(|error| {
            let casa_ms::MsError::InvalidInput(detail) = error else {
                return CalibraterLifecycleError::ReferenceAntennaSelection(error.to_string());
            };
            let detail = detail
                .strip_prefix(&format!("antenna selection {selection:?}: "))
                .unwrap_or(&detail);
            let message = if detail.starts_with("Antenna Expression: No match found") {
                format!("{detail}  ")
            } else if detail.starts_with("No match found for the antenna specificion") {
                format!("{detail} ")
            } else {
                detail.replacen(" (near char.", "\n(near char.", 1)
            };
            CalibraterLifecycleError::ReferenceAntennaSelection(message)
        })?;
        Ok(antennas.first().map_or(RefAntSelector::Unspecified, |&id| {
            RefAntSelector::AntennaId(id as i32)
        }))
    }

    fn configure_solve(
        &mut self,
        request: CalibrationSolveRequest,
        mode: CalibrationOutputMode,
        visibility_mode: Option<GainSolveMode>,
        normalization: GainNormalization,
        preaverage_seconds: f64,
        spline_mode: Option<SplineMode>,
    ) -> Result<(), CalibraterLifecycleError> {
        let equation = self.equation_mut()?;
        equation.solve = Some(ConfiguredSolve::Task {
            request: Box::new(request),
            mode,
            invalid_mode: visibility_mode.is_none(),
            bandpass: BandpassSolveControls {
                solve_mode: visibility_mode.unwrap_or(GainSolveMode::AmplitudePhase),
                normalization,
                preaverage_seconds,
                modern_polynomial: false,
            },
            spline_mode,
            tf: None,
        });
        equation.solve_description = None;
        Ok(())
    }

    /// Configure the EP solver and its disk cache on the legacy iterator.
    /// # Errors
    /// The iterator is not legacy, no dataset is attached, or the cache
    /// configuration fails.
    pub fn set_ep_solve(
        &mut self,
        table: &Path,
        cache: &Path,
        angle_deg: f64,
    ) -> Result<(), CalibraterLifecycleError> {
        self.set_tool_ep_solve(
            table,
            cache,
            angle_deg,
            ("", -1.),
            CalibrationOutputMode::Replace,
            crate::solve::RefAntSelector::Unspecified,
        )
    }

    /// Configure legacy EP with the public tool's interval, table mode, and reference list.
    /// # Errors
    /// The legacy iterator, an attached dataset, a valid interval, and a writable cache are required.
    pub fn set_tool_ep_solve(
        &mut self,
        table: &Path,
        cache: &Path,
        angle_deg: f64,
        timing: (&str, f64),
        mode: CalibrationOutputMode,
        reference: crate::solve::RefAntSelector,
    ) -> Result<(), CalibraterLifecycleError> {
        let legacy_iterator = self.legacy_iterator;
        let equation = self.equation_mut()?;
        if !legacy_iterator {
            tracing::error!("EP not yet supported via EPJones(msmc)");
            return Err(CalibraterLifecycleError::EpNeedsLegacyIterator);
        }
        let (solver, interval_label) =
            LegacyEpSolver::new(table, cache, angle_deg, timing, mode, reference)
                .map_err(AttachmentError::from)?;
        equation.solve = Some(ConfiguredSolve::LegacyEp(Box::new(solver)));
        self.record_solve_description(&interval_label, "", "flex", None);
        Ok(())
    }

    /// Prepare the configured EP solver's Fourier model and convolution.
    /// # Errors
    /// No EP solver is configured or model and convolution preparation fail.
    pub fn set_image_model(&mut self, path: &Path) -> Result<(), CalibraterLifecycleError> {
        let Some(equation) = self.equation.as_mut() else {
            return Err(CalibraterLifecycleError::ImageNeedsSolver);
        };
        match equation.solve.as_mut() {
            Some(ConfiguredSolve::LegacyEp(solver)) => {
                solver.set_model(&equation.attachment, path)?
            }
            Some(
                ConfiguredSolve::Task { .. }
                | ConfiguredSolve::Polarization { .. }
                | ConfiguredSolve::SingleDish(_)
                | ConfiguredSolve::GatherOnly { .. },
            ) => {
                return Err(CalibraterLifecycleError::ImageNeedsEp);
            }
            None => return Err(CalibraterLifecycleError::ImageNeedsSolver),
        }
        Ok(())
    }

    /// Clear the requested terms in the current visibility equation.
    ///
    /// # Errors
    ///
    /// Returns an error without an open dataset.
    pub fn reset(&mut self, apply: bool, solve: bool) -> Result<(), CalibraterLifecycleError> {
        let equation = self.equation_mut()?;
        if apply {
            equation.apply = ApplyTerms::default();
        }
        if solve {
            equation.solve = None;
            equation.solve_description = None;
        }
        Ok(())
    }

    /// Run the configured solver using this equation's model, selection and
    /// prior calibration terms.
    ///
    /// # Errors
    ///
    /// Returns an error without an open dataset or configured solver, or
    /// when the solve fails.
    pub fn solve(&self) -> Result<CalibrationSolveResult, CalibraterLifecycleError> {
        self.solve_configured(None, crate::solve::control::SolveControl::default())
    }

    /// Configure a direct total-power sky or double-circle gain solve.
    ///
    /// # Errors
    /// Returns an error for an invalid radius, unknown family, or a family
    /// that CASA's active iterator rejects during setup.
    pub fn set_tool_single_dish_solve(
        &mut self,
        family: &str,
        request: crate::solve::GainSolveRequest,
        mode: CalibrationOutputMode,
        controls: crate::sd_solver::SingleDishSolveControls,
    ) -> Result<(), CalibraterLifecycleError> {
        let solver = crate::sd_solver::tool::Solver::new(
            family,
            request,
            mode,
            controls,
            self.legacy_iterator,
        )
        .map_err(CalibraterLifecycleError::SingleDishSolve)?;
        let equation = self.equation_mut()?;
        equation.solve = Some(ConfiguredSolve::SingleDish(Box::new(solver)));
        equation.solve_description = None;
        Ok(())
    }

    /// Retain the direct scalar or spectral opacity solve configuration.
    ///
    /// # Errors
    /// Returns an error without an attached MeasurementSet.
    pub fn set_tool_opacity_solve(
        &mut self,
        request: crate::solve::GainSolveRequest,
        mode: CalibrationOutputMode,
        channelized: bool,
    ) -> Result<(), CalibraterLifecycleError> {
        self.set_tool_gather_only_solve(
            if channelized { "TfOpac" } else { "TOpac" },
            request,
            mode,
            None,
        )
    }

    /// Resolve the canonical CASA factory name for a gather-only solve.
    #[must_use]
    pub fn gather_only_solve_type(name: &str) -> Option<(&'static str, bool)> {
        let subtype = traditional_apply::calibration_factory_type(name)?;
        gather_only_shape(subtype).map(|(channelized, _)| (subtype, channelized))
    }

    /// Configure the gather stage of a direct calibration family whose
    /// fitting stage does not produce a calibration table.
    /// # Errors
    /// Returns an error for an unsupported type, iterator, or attachment.
    pub fn set_tool_gather_only_solve(
        &mut self,
        subtype: &'static str,
        mut request: crate::solve::GainSolveRequest,
        mode: CalibrationOutputMode,
        frequency: Option<BandpassFrequencyInterval>,
    ) -> Result<(), CalibraterLifecycleError> {
        let (channelized, parameters) = gather_only_shape(subtype)
            .ok_or(CalibraterLifecycleError::GatherOnlyCannotSolve(subtype))?;
        if subtype == "EPowerCurve" && !self.legacy_iterator {
            return Err(CalibraterLifecycleError::GatherOnlyCannotSolve(subtype));
        }
        let equation = self.equation_mut()?;
        if subtype == "G EVLASWPOW" {
            let path = equation.attachment.path();
            let ms = MeasurementSet::open(path).map_err(AttachmentError::from)?;
            let setup_error = |_| CalibraterLifecycleError::GatherOnlyCannotSolve(subtype);
            let (power, device) =
                crate::gencal::switched_power_input_paths(&ms, path).map_err(setup_error)?;
            for extension in [power, device] {
                casa_tables::Table::open(casa_tables::TableOptions::new(extension))
                    .map_err(|_| CalibraterLifecycleError::GatherOnlyCannotSolve(subtype))?;
            }
        }
        request.gain_type = crate::solve::GainType::T;
        equation.solve = Some(ConfiguredSolve::GatherOnly {
            request: Box::new(request),
            mode,
            subtype,
            channelized,
            parameters,
            frequency,
        });
        equation.solve_description = None;
        Ok(())
    }

    fn solve_configured(
        &self,
        activity: Option<&mut crate::solve_stats::ToolSolveActivity>,
        control: crate::solve::control::SolveControl<'_>,
    ) -> Result<CalibrationSolveResult, CalibraterLifecycleError> {
        let equation = self.equation()?;
        let (mut request, mode, mut bandpass, spline_mode, invalid_mode, tf) =
            match equation.solve.as_ref() {
                Some(ConfiguredSolve::Task {
                    request,
                    mode,
                    invalid_mode,
                    bandpass,
                    spline_mode,
                    tf,
                }) => {
                    if *invalid_mode
                        && !(activity.is_some()
                            && matches!(**request, CalibrationSolveRequest::Accor(_)))
                    {
                        return Err(CalibraterLifecycleError::InvalidSolveMode);
                    }
                    (
                        (**request).clone(),
                        *mode,
                        *bandpass,
                        spline_mode.as_ref().map(SplineMode::options),
                        *invalid_mode,
                        *tf,
                    )
                }
                Some(ConfiguredSolve::LegacyEp(solver)) => {
                    equation.check_opacity_parameters()?;
                    let solution_row_count = equation
                        .attachment
                        .with_write(|ms, selected, _| Ok(solver.fit_attached(ms, selected)?))?;
                    return Ok(CalibrationSolveResult::LegacyEp {
                        output_table: solver.output_path().to_owned(),
                        solution_row_count,
                    });
                }
                Some(ConfiguredSolve::SingleDish(_)) => {
                    return Err(CalibraterLifecycleError::SingleDishSolve(
                        "execute a direct single-dish configuration with solve_tool".into(),
                    ));
                }
                Some(ConfiguredSolve::GatherOnly { subtype, .. }) => {
                    return Err(gather_only_failure(subtype));
                }
                Some(ConfiguredSolve::Polarization { .. }) => {
                    return Err(CalibraterLifecycleError::LeakageSolve(
                        "execute a direct leakage configuration with solve_tool".into(),
                    ));
                }
                None => return Err(CalibraterLifecycleError::NoSolver),
            };
        equation.check_opacity_parameters()?;
        if activity.is_some() && !self.legacy_iterator {
            if matches!(&request, CalibrationSolveRequest::GainSpline { .. }) {
                return Err(CalibraterLifecycleError::SplineNeedsLegacyIterator);
            }
            bandpass.modern_polynomial = true;
        }
        let (model_source, stokes) = match equation.model {
            CalibraterModel::FromMeasurementSet => {
                (GainSolveModelSource::FromMeasurementSet, [1., 0., 0., 0.])
            }
            CalibraterModel::Point(stokes) => (GainSolveModelSource::PointSource, stokes),
        };
        let selection = equation.attachment.selection().clone();
        let apply = equation.apply.tables.clone();
        match &mut request {
            CalibrationSolveRequest::Gain(gain)
            | CalibrationSolveRequest::GainSpline { gain, .. }
            | CalibrationSolveRequest::Fringe { gain, .. }
            | CalibrationSolveRequest::FringeTool { gain, .. }
            | CalibrationSolveRequest::Accor(gain)
            | CalibrationSolveRequest::AdditiveMueller(gain)
            | CalibrationSolveRequest::AdditiveMuellerPolynomial { gain, .. }
            | CalibrationSolveRequest::Baseline { gain, .. } => {
                gain.selection = selection;
                gain.model_source = model_source;
                gain.smodel = stokes;
                gain.correlation_dependent_flags = self
                    .correlation_dependent_flags
                    .unwrap_or(gain.correlation_dependent_flags);
                gain.prior_calibration_tables = apply;
                gain.parang = equation.apply.parang_terms > 0;
            }
            CalibrationSolveRequest::Bandpass(bandpass) => {
                bandpass.selection = selection;
                bandpass.model_source = model_source;
                bandpass.smodel = stokes;
                bandpass.correlation_dependent_flags = self
                    .correlation_dependent_flags
                    .unwrap_or(bandpass.correlation_dependent_flags);
                bandpass.prior_calibration_tables = apply;
                bandpass.parang = equation.apply.parang_terms > 0;
            }
        }
        Ok(crate::session::solve_calibration_with_activity(
            CalibrationDataset::path(equation.attachment.path()),
            request,
            mode,
            activity,
            crate::session::ToolSolveOptions {
                bandpass,
                spline_mode,
                legacy_iterator: self.legacy_iterator,
                invalid_mode,
                tf,
                control,
            },
        )?)
    }

    /// Set the engine's pre-solve correlation flag handling.
    pub fn set_correlation_dependent_flags(&mut self, enabled: bool) {
        self.correlation_dependent_flags = Some(enabled);
    }

    /// Execute the attached tool solver and retain its result records.
    ///
    /// # Errors
    /// Returns an error if the current equation cannot be solved.
    pub fn solve_tool(
        &mut self,
        options: crate::solve::SolveExecutionOptions<'_>,
    ) -> Result<(), CalibraterLifecycleError> {
        let equation = self.equation()?;
        if let Some(ConfiguredSolve::SingleDish(solver)) = &equation.solve {
            if !self.legacy_iterator && solver.gain_controls().is_some() {
                self.last_solve_stats = None;
            }
            return self.solve_single_dish_tool();
        }
        if matches!(equation.solve, Some(ConfiguredSolve::GatherOnly { .. })) {
            if !self.legacy_iterator {
                self.last_solve_stats = None;
            }
            return self.solve_gather_only_tool();
        }
        if matches!(equation.solve, Some(ConfiguredSolve::Polarization { .. })) {
            self.last_solve_stats = None;
            return match self.solve_polarization_tool() {
                Ok(()) => Ok(()),
                Err(error) => {
                    self.reset(true, true)?;
                    Err(error)
                }
            };
        }
        let observation = casa_ms::observation_io::is_msv4_store(equation.attachment.path());
        let generic = matches!(&equation.solve, Some(ConfiguredSolve::Task { request, invalid_mode, .. })
            if !invalid_mode || matches!(**request, CalibrationSolveRequest::Accor(_)));
        if generic {
            self.last_solve_stats = None;
        }
        let mut activity = crate::solve_stats::ToolSolveActivity::default();
        let solved = match self.solve_configured(
            (!observation).then_some(&mut activity),
            crate::solve::control::SolveControl::from_options(options),
        ) {
            Ok(solved) => solved,
            Err(error) => {
                self.reset(true, true)?;
                return Err(error);
            }
        };
        let stats = match &solved {
            CalibrationSolveResult::Gain(gain) => &gain.solve_stats,
            CalibrationSolveResult::Bandpass(bandpass) => &bandpass.solve_stats,
            CalibrationSolveResult::LegacyEp { .. } => return Ok(()),
        };
        if !self.legacy_iterator && !stats.windows.is_empty() {
            self.last_solve_stats = Some(crate::solve_stats::solvestats_record(stats));
        }
        if let Some(record) = activity.record() {
            self.last_activity = Some(record);
        }
        Ok(())
    }

    fn solve_single_dish_tool(&mut self) -> Result<(), CalibraterLifecycleError> {
        let equation = self.equation()?;
        let Some(ConfiguredSolve::SingleDish(solver)) = &equation.solve else {
            unreachable!("single-dish dispatch requires a configured solver");
        };
        let mut activity = crate::solve_stats::ToolSolveActivity::default();
        let solve = (|| {
            if !self.legacy_iterator && solver.gain_controls().is_some() {
                equation.check_opacity_parameters()?;
            }
            solver
                .solve(
                    equation.attachment.path(),
                    crate::apply::ApplyPlanRequest {
                        selection: equation.attachment.selection().clone(),
                        apply_mode: crate::apply::ApplyMode::CalFlag,
                        parang: equation.apply.parang_terms > 0,
                        calibration_tables: equation.apply.tables.clone(),
                    },
                    self.legacy_iterator,
                    self.correlation_dependent_flags.unwrap_or_default(),
                    &mut activity,
                )
                .map_err(CalibraterLifecycleError::SingleDishSolve)
        })();
        match solve {
            Ok(stats) => {
                if let Some(stats) = &stats {
                    self.last_solve_stats = Some(crate::solve_stats::solvestats_record(stats));
                }
                if let Some(record) = activity.record() {
                    self.last_activity = Some(record);
                }
                Ok(())
            }
            Err(error) => {
                self.reset(true, true)?;
                Err(error)
            }
        }
    }

    fn solve_gather_only_tool(&mut self) -> Result<(), CalibraterLifecycleError> {
        let equation = self.equation()?;
        let Some(ConfiguredSolve::GatherOnly {
            request,
            mode,
            subtype,
            parameters,
            channelized,
            frequency,
        }) = &equation.solve
        else {
            unreachable!("gather-only dispatch requires a configured solver");
        };
        let mut request = (**request).clone();
        request.selection = equation.attachment.selection().clone();
        request.prior_calibration_tables = equation.apply.tables.clone();
        request.parang = equation.apply.parang_terms > 0;
        request.correlation_dependent_flags = self.correlation_dependent_flags.unwrap_or_default();
        if let CalibraterModel::Point(stokes) = equation.model {
            request.model_source = GainSolveModelSource::PointSource;
            request.smodel = stokes;
        }
        let mut activity = crate::solve_stats::ToolSolveActivity::default();
        let gathered = (|| {
            equation.check_opacity_parameters()?;
            let ms =
                MeasurementSet::open(equation.attachment.path()).map_err(AttachmentError::from)?;
            crate::solve::gather_only_tool_solve(
                &ms,
                &request,
                &mut activity,
                crate::solve::GatherOnlySolveSettings {
                    parameters: *parameters,
                    check_append: !self.legacy_iterator && *mode == CalibrationOutputMode::Append,
                    legacy: self.legacy_iterator,
                    layout: if *channelized {
                        GatherFrequencyLayout::Channelized(*frequency)
                    } else if *subtype == "F Jones" {
                        GatherFrequencyLayout::WidthWeighted
                    } else {
                        GatherFrequencyLayout::Collapsed
                    },
                },
            )
            .map_err(|_| gather_only_failure(subtype))
        })();
        match gathered {
            Ok(stats) => {
                if !self.legacy_iterator {
                    self.last_solve_stats = Some(crate::solve_stats::solvestats_record(&stats));
                }
                self.last_activity = activity.record();
                Ok(())
            }
            Err(error) => {
                self.reset(true, true)?;
                Err(error)
            }
        }
    }

    fn equation(&self) -> Result<&VisibilityEquation, CalibraterLifecycleError> {
        self.equation
            .as_ref()
            .ok_or(CalibraterLifecycleError::Unattached)
    }

    fn equation_mut(&mut self) -> Result<&mut VisibilityEquation, CalibraterLifecycleError> {
        self.equation
            .as_mut()
            .ok_or(CalibraterLifecycleError::Unattached)
    }
}

fn gather_only_shape(subtype: &str) -> Option<(bool, usize)> {
    Some(match subtype {
        "TOpac" | "F Jones" => (false, 1),
        "TfOpac" => (true, 1),
        "J Jones" | "G EVLASWPOW" => (false, 4),
        "Jf Jones" | "A Noise" => (true, 4),
        "B TSYS" => (true, 2),
        "EGainCurve" | "EPowerCurve" => (false, 8),
        _ => return None,
    })
}

fn gather_only_failure(subtype: &'static str) -> CalibraterLifecycleError {
    if subtype.ends_with("Opac") {
        CalibraterLifecycleError::OpacityCannotSolve
    } else {
        CalibraterLifecycleError::GatherOnlyCannotSolve(subtype)
    }
}

fn legacy_spw_expression(
    attachment: &CalibrationAttachment,
    channels: Option<[i64; 3]>,
) -> Result<String, CalibraterLifecycleError> {
    let selected = attachment.resolve()?;
    let windows: BTreeSet<_> = selected
        .selected_rows
        .iter()
        .map(|row| row.spectral_window_id)
        .collect();
    let Some([count, start, step]) = channels else {
        return Ok(windows
            .into_iter()
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(","));
    };
    let ms = MeasurementSet::open(attachment.path()).map_err(AttachmentError::from)?;
    let spw = ms.spectral_window().map_err(AttachmentError::from)?;
    let window_channels = |id| {
        spw.num_chan(id as usize)
            .map(i64::from)
            .map_err(AttachmentError::from)
    };
    let count = if step < 1 {
        1
    } else if count < 1 || start < 0 {
        window_channels(*windows.first().ok_or(AttachmentError::EmptySelection)?)?
    } else {
        count
    };
    let stop = start
        .checked_add(count)
        .ok_or(CalibraterLifecycleError::LegacyChannelBounds)?;
    let mut expressions = Vec::new();
    for id in windows {
        if start < 0 || stop > window_channels(id)? {
            return Err(CalibraterLifecycleError::LegacyChannelBounds);
        }
        expressions.push(format!("{id}:{start}~{}", stop - 1));
    }
    Ok(expressions.join(","))
}
