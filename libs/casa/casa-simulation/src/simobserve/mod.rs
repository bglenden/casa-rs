// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `simobserve` task (simulation Phase 5c, #841): CASA 6.7.6's
//! `task_simobserve.py`, ported as its specification (ADR-0017) onto the
//! simulator session ([`Simulator`]) and the `simutil` helpers
//! ([`crate::simutil`]).
//!
//! [`simobserve`] runs the task's stages in CASA's order, each in its own
//! module:
//! - the run itself: the mode, the project directory and the files' stem
//!   `<project>.<configuration>` (`Run`);
//! - the sky model: `modifymodel` and `flatimage` of `skymodel`, or the
//!   component-only `.compskymodel` (`sky`);
//! - the antenna list: ALMA resolution strings, the search through the
//!   project directory, the path given and CASA's `alma/simmos`, the primary
//!   beam and the resolution (`antennas`);
//! - the pointings: laid out or read, written to `<stem>.ptg.txt`, and
//!   checked against the model (`pointings`);
//! - the calibrator and the observing schedule (`schedule`);
//! - the observation: the session's setters, `observe`, `predict` and the
//!   rest frequencies (`observe`);
//! - leakage and thermal noise on copies of the MeasurementSet (`noise`).
//!
//! The files are CASA's: `<stem>.skymodel` and `.skymodel.flat` (or
//! `.compskymodel` and `.compskymodel.flat`), `.ptg.txt`, `.cal.cclist`,
//! `.ms` (or `.sd.ms`), `.fullpol.ms` and `.fullpol.cal`, and `.noisy.ms`,
//! `.noisier.ms` or `.noisy.sd.ms`. [`simobserve_with_plot_sink`] also prepares
//! complete model/observation figures for the Python renderer to display
//! or save as `.skymodel.png` and `.observe.png`. A headless caller using
//! [`simobserve()`] gets a warning that PNG rendering needs the host.
//! Interferometric graphics write the numerical `.quick.psf` through the
//! native imaging application in either case.
//!
//! Where CASA raises, the task returns [`SimobserveError`] with CASA's
//! message. Where CASA's task does something physically wrong, casa-rs
//! departs from it, each departure recorded in `docs/CASA (C++) bugs.md`:
//! - **A calibrator's last pass.** With a calibrator, CASA observes each
//!   pass over the map only when it completes, so a `totaltime` that ends
//!   inside a pass drops that pass, and one shorter than a pass observes the
//!   calibrator alone. casa-rs observes the pointings the time allows.
//! - **The calibrator's scans.** CASA selects the map's fields before
//!   predicting (`setdata(fieldid=range(nfld))`), which leaves the
//!   calibrator's scans unpredicted. casa-rs predicts every scan.
//! - **Two component lists.** With a calibrator and a `complist`, CASA
//!   predicts from the two lists' names joined by a comma, which is not a
//!   table, so its `predict` fails and the MeasurementSet is left
//!   unpredicted. casa-rs predicts both lists.
//! - **Failed frequency conversions.** CASA ignores `predict=False` for
//!   Undefined output frames and REST component predictions, leaving a
//!   successful-looking zero MS. casa-rs reports the simulator's cause
//!   before publishing that unpredicted MS; REST images remain supported.
//! - **`<stem>.noisier.T.cal`.** CASA deletes the Tsys table `tsys-atm`
//!   writes beside `.noisy.ms` and `.noisy.sd.ms` but leaves the one beside
//!   `.noisier.ms`; casa-rs writes none.
//! - **Pointings of no length.** Pointing times summing to zero (an
//!   `integration` of `0s`) make CASA's observing loop run forever; casa-rs
//!   refuses them.
//! - **A total-power MeasurementSet.** Corrupting an existing
//!   MeasurementSet, CASA takes it for total power when any UVW value is
//!   zero (`uvw.all() == 0`); casa-rs when every one is, as was meant.
//! - **A sky model the task writes.** A `skymodel` that is the
//!   `<stem>.skymodel` the task writes is deleted by CASA before it is read;
//!   casa-rs refuses it.
//! - **A project path.** CASA names the files `<project>.<cfg>` inside the
//!   directory `<project>`, which nests a path inside itself; casa-rs names
//!   them by the directory's last component.
//! - **A link in the project.** CASA writes the pointing file through a
//!   symbolic link in the project directory, replacing or creating the file
//!   outside the project that it names, and fails on a link to a table it replaces
//!   (`shutil.rmtree` refuses links). casa-rs replaces the link itself
//!   (`make_way`) and counts a dangling link as an existing file.
//! - **RA=0h pointing overlap wrap.** CASA's `nearzero` check repeats
//!   `abs(mra - 360) < 10` instead of checking `ra`, falsely rejecting valid
//!   pointings near RA=24h when the model sits past RA=10°. casa-rs computes
//!   the shortest signed RA separation via `wrap_angle`.
//!
//! A predicted model under the primary beam holds one grid per field
//! (the session's [`Simulator::predict`]), so a mosaic of many pointings
//! over a large model can need more memory than the session's budget,
//! which refuses it before it starts.

pub(crate) mod antennas;
mod noise;
mod observe;
mod parameters;
mod pointings;
mod quick_psf;
mod schedule;
mod sky;
#[cfg(test)]
mod tests;
mod uvw;

pub use uvw::visit_simulation_uvw;

pub use parameters::SimobserveParameters;

use std::path::{Path, PathBuf};

pub use casa_imaging::Cancel;

use thiserror::Error;

use crate::plot_sink::{SimobservePlotInput, SimulationPlotSink};
use crate::readantenna::ReadAntennaError;
use crate::session::{Simulator, SimulatorOptions};
use crate::simutil::SimutilError;
use crate::simutil::skymodel::SkyModelError;
use crate::{SimulatorError, simutil};

/// A `simobserve` run: CASA's parameters and what CASA's task takes from
/// its environment.
#[derive(Clone)]
pub struct SimobserveRequest {
    /// The task workspace for antenna and pointing files. Library callers
    /// using relative paths in the process working directory can omit it.
    pub workspace: Option<PathBuf>,
    /// The task's parameters.
    pub parameters: SimobserveParameters,
    /// CASA's data directories, which `ctsys.resolve("alma/simmos")`
    /// searches for the antenna configurations: the first holding
    /// `alma/simmos` is the repository. With none, CASA's unresolved
    /// `alma/simmos` is taken relative to the working directory.
    pub data_roots: Vec<PathBuf>,
    /// The sessions' measures data, resources and clock.
    pub options: SimulatorOptions,
}

impl SimobserveRequest {
    fn input_path(&self, path: impl AsRef<Path>) -> PathBuf {
        path_at(self.workspace.as_deref(), path.as_ref())
    }
}

pub(crate) fn path_at(workspace: Option<&Path>, path: &Path) -> PathBuf {
    workspace.map_or_else(|| path.to_path_buf(), |workspace| workspace.join(path))
}

/// What a run wrote.
#[derive(Debug, Clone, PartialEq)]
pub struct SimobserveOutcome {
    /// The project directory (`project`).
    pub directory: PathBuf,
    /// `<project>.<configuration>`, the stem of the files' names.
    pub stem: String,
    /// The files written, in the order they were written; a file written
    /// twice is listed once.
    pub products: Vec<PathBuf>,
    /// What the run did not do that it was asked to, such as graphics.
    pub warnings: Vec<String>,
}

/// What `simobserve` refuses.
#[derive(Debug, Error)]
pub enum SimobserveError {
    /// What CASA's task raises, with its message.
    #[error("{0}")]
    Raised(String),
    /// A requested parameter cannot represent the selected workflow.
    #[error("{reason}")]
    Parameter {
        /// The public parameter.
        name: &'static str,
        /// The unsupported input or output feature.
        reason: &'static str,
    },
    /// A quantity or direction the `simutil` helpers refuse.
    #[error(transparent)]
    Simutil(#[from] SimutilError),
    /// A sky model that cannot be prepared.
    #[error(transparent)]
    SkyModel(#[from] SkyModelError),
    /// An antenna configuration that cannot be read.
    #[error(transparent)]
    Antennas(#[from] ReadAntennaError),
    /// What a simulator session refuses.
    #[error(transparent)]
    Simulator(#[from] SimulatorError),
    /// A table the task reads or rewrites.
    #[error("{table}: {reason}")]
    Table {
        /// The table.
        table: PathBuf,
        /// The failure.
        reason: String,
    },
    /// A file-system operation that failed.
    #[error("{}: {source}", path.display())]
    Io {
        /// The path.
        path: PathBuf,
        /// The failure.
        source: std::io::Error,
    },
}

impl SimobserveError {
    /// What CASA raises with `message`.
    pub(crate) fn raised(message: impl Into<String>) -> Self {
        Self::Raised(message.into())
    }

    /// A file-system failure at `path`.
    pub(crate) fn io(path: &Path) -> impl FnOnce(std::io::Error) -> Self + '_ {
        move |source| Self::Io {
            path: path.to_path_buf(),
            source,
        }
    }
}

/// `simobserve(...)`: run CASA's task (see the module documentation).
///
/// # Errors
///
/// What CASA raises, with its message, and what the sky-model helpers, the
/// antenna-list reader and the simulator sessions refuse.
pub fn simobserve(request: &SimobserveRequest) -> Result<SimobserveOutcome, SimobserveError> {
    simobserve_with_controls(request, None, &Cancel::new())
}

/// Simulate and emit complete figure inputs through `sink`.
///
/// # Errors
///
/// Simulation failures or any error reported by `sink`.
pub fn simobserve_with_plot_sink(
    request: &SimobserveRequest,
    sink: &mut dyn SimulationPlotSink,
) -> Result<SimobserveOutcome, SimobserveError> {
    simobserve_with_controls(request, Some(sink), &Cancel::new())
}

/// Simulate using the caller's cancellation token and optional figure sink.
///
/// # Errors
/// Simulation errors, cancellation at a phase boundary, or figure sink errors.
pub fn simobserve_with_controls<'a, 'b>(
    request: &SimobserveRequest,
    plot_sink: Option<&'a mut (dyn SimulationPlotSink + 'b)>,
    cancel: &Cancel,
) -> Result<SimobserveOutcome, SimobserveError> {
    simobserve_with_stem(request, plot_sink, cancel, None)
}

/// Run a child observation using the file stem selected by its parent plan.
pub(crate) fn simobserve_with_stem<'a, 'b>(
    request: &SimobserveRequest,
    plot_sink: Option<&'a mut (dyn SimulationPlotSink + 'b)>,
    cancel: &Cancel,
    output_stem: Option<&str>,
) -> Result<SimobserveOutcome, SimobserveError> {
    check_cancel(cancel)?;
    if let Some(reason) = request.parameters.output_format_refusal() {
        return Err(SimobserveError::raised(reason));
    }
    if !request.parameters.leakage.is_finite() {
        return Err(SimobserveError::raised(format!(
            "leakage must be finite, not {}",
            request.parameters.leakage
        )));
    }
    let graphics_requested = matches!(
        request.parameters.graphics.as_str(),
        "file" | "screen" | "both"
    );
    let render_plots = graphics_requested && plot_sink.is_some();
    let mut run = Run::start(request, render_plots, output_stem)?;
    let input = sky::prepare(&mut run)?;
    let array = antennas::resolve(&mut run, &input)?;
    let sky = sky::complete(&mut run, input, &array)?;
    let pointings = pointings::prepare(&mut run, &sky, &array)?;
    let calibrator = schedule::calibrator(&mut run)?;
    check_cancel(cancel)?;
    if run.predict {
        observe::observe(
            &mut run,
            &sky,
            &array,
            &pointings,
            calibrator.as_ref(),
            cancel,
        )?;
    } else if !run.parameters.thermalnoise.is_empty() || run.parameters.leakage > 0.0 {
        let ms = run.measurement_set();
        if !ms.exists() {
            return Err(SimobserveError::raised(format!(
                "Couldn't find {}",
                ms.display()
            )));
        }
        if run.parameters.outformat == crate::SimulatorFormat::Msv2 {
            run.uvmode = !noise::is_total_power(&ms)?;
        }
    }
    check_cancel(cancel)?;
    quick_psf::prepare(&mut run, &sky, cancel)?;
    if render_plots && let Some(sink) = plot_sink {
        let offsets = pointings::relative_offsets(&pointings.pointings, &sky)?;
        let pointing_centre = if run.predict {
            simutil::direction::median_direction(&pointings.pointings)?.centre
        } else {
            String::new()
        };
        let specrefval_ghz = simutil::qa::value_in(&sky.model.specrefval, "GHz")?;
        let refdate_mjd = run.observed_reference_mjd.unwrap_or(0.0);
        let config = &array.config;
        let antenna_positions: Vec<[f64; 3]> = config
            .x
            .iter()
            .zip(&config.y)
            .zip(&config.z)
            .map(|((&x, &y), &z)| [x, y, z])
            .collect();
        sink.record_simobserve(SimobservePlotInput {
            graphics_mode: run.parameters.graphics.as_str(),
            directory: &run.directory,
            stem: run.output_stem(),
            predict: run.predict,
            uvmode: run.uvmode,
            components_only: sky.components_only,
            complist: &run.parameters.complist,
            sky_flat: &sky.flat,
            sky_refdir: &sky.model.refdir,
            sky_specrefval_ghz: specrefval_ghz,
            pointing_offsets_deg: offsets,
            pointing_centre,
            primary_beam_arcsec: array.primary_beam_arcsec,
            antenna_positions,
            antenna_diameters: &config.dish_diameter,
            antenna_names: &config.pad_names,
            observatory: &config.observatory,
            measures: run.request.options.measures.clone(),
            refdate_mjd,
            measurement_set: run.measurement_set(),
            observed_time_range_s: run.observed_time_range_s,
            quick_psf: run.file(".quick.psf"),
            resources: run.request.options.resources,
        })?;
    }
    check_cancel(cancel)?;
    noise::corrupt(&mut run, &sky, &array, cancel)?;
    run.clean_up(&sky)?;
    Ok(SimobserveOutcome {
        directory: run.directory,
        stem: run.output_stem.unwrap_or(run.stem),
        products: run.products,
        warnings: run.warnings,
    })
}

pub(crate) fn check_cancel(cancel: &Cancel) -> Result<(), SimobserveError> {
    if cancel.is_cancelled() {
        return Err(SimobserveError::raised("simulation was interrupted"));
    }
    Ok(())
}

/// One run's state, as CASA's task keeps it in its variables.
struct Run<'a> {
    request: &'a SimobserveRequest,
    parameters: &'a SimobserveParameters,
    /// `fileroot`: the project directory.
    directory: PathBuf,
    /// Logical `<project>.<cfg>` for observation identity and input lookup.
    stem: String,
    /// A parent task's distinct output names, when needed.
    output_stem: Option<String>,
    /// `predict`: `obsmode` observes (`int` or `sd`).
    predict: bool,
    /// `uvmode`: an interferometer.
    uvmode: bool,
    /// `antennalist`, as the run resolves it.
    antennalist: String,
    /// The exact published clean directory used for a fresh noisy dish.
    fresh_dish_source: Option<std::fs::File>,
    /// The session's declared CASA OBSERVATION extent in UTC MJD seconds.
    observed_time_range_s: Option<[f64; 2]>,
    /// The scheduled reference date at 00:00 UTC, MJD days.
    observed_reference_mjd: Option<f64>,
    /// The files written.
    products: Vec<PathBuf>,
    /// The outcome's warnings.
    warnings: Vec<String>,
}

impl<'a> Run<'a> {
    /// The mode, the project directory and the stem, and the checks CASA
    /// makes before reading the sky model.
    fn start(
        request: &'a SimobserveRequest,
        render_plots: bool,
        output_stem: Option<&str>,
    ) -> Result<Self, SimobserveError> {
        let parameters = &request.parameters;
        let obsmode = parameters.obsmode.as_str();
        tracing::info!("Requested obsmode is \"{obsmode}\"");
        let predict = obsmode.starts_with('i') || obsmode.starts_with('s');
        let mut antennalist = parameters.antennalist.clone();
        let uvmode = if predict {
            let uvmode = obsmode.starts_with('i');
            if !uvmode {
                antennalist.clone_from(&parameters.sdantlist);
            }
            uvmode
        } else if !parameters.sdantlist.is_empty() {
            if !antennalist.is_empty() {
                return Err(SimobserveError::raised(
                    "Both antennalist and sdantlist are defined. Define only one of them.",
                ));
            }
            antennalist.clone_from(&parameters.sdantlist);
            false
        } else {
            true
        };
        let directory = PathBuf::from(&parameters.project);
        if parameters.project.is_empty() {
            return Err(SimobserveError::raised(
                "[Errno 2] No such file or directory: ''",
            ));
        }
        if !directory.exists() {
            std::fs::create_dir(&directory).map_err(SimobserveError::io(&directory))?;
        }
        // CASA names the files `project.<cfg>` inside the directory
        // `project`, which works for a plain name; casa-rs names them by the
        // directory's last component, so a project may be a path.
        let name = directory.file_name().map_or_else(
            || parameters.project.clone(),
            |name| name.to_string_lossy().into_owned(),
        );
        let stem = antennas::stem(&name, &antennalist)?;
        let mut run = Self {
            request,
            parameters,
            directory,
            stem,
            output_stem: output_stem.map(str::to_owned),
            predict,
            uvmode,
            antennalist,
            fresh_dish_source: None,
            observed_time_range_s: None,
            observed_reference_mjd: None,
            products: Vec::new(),
            warnings: Vec::new(),
        };
        run.check_overwrite()?;
        run.check_sky_inputs()?;
        if !render_plots && !matches!(parameters.graphics.as_str(), "none" | "") {
            let warning = format!(
                "graphics='{}' needs the Python plotting host for PNG rendering (#1025): \
                 no .png is written by this headless invocation",
                parameters.graphics
            );
            tracing::warn!("{warning}");
            run.warnings.push(warning);
        }
        Ok(run)
    }

    /// CASA's refusal of an existing MeasurementSet without `overwrite`.
    fn check_overwrite(&self) -> Result<(), SimobserveError> {
        if self.parameters.overwrite || !self.predict {
            return Ok(());
        }
        let ms = self.measurement_set();
        if entry_exists(&ms) {
            return Err(SimobserveError::raised(format!(
                "{} exists but overwrite=F",
                ms.display()
            )));
        }
        Ok(())
    }

    /// CASA's checks that a sky model exists, and its refusal of a
    /// component list in a single-dish simulation (CAS-5095).
    fn check_sky_inputs(&self) -> Result<(), SimobserveError> {
        let skymodel = self.skymodel();
        let complist = &self.parameters.complist;
        if !exists(&skymodel) && !exists(complist) {
            if !skymodel.is_empty() {
                tracing::warn!("Your skymodel '{skymodel}' could not be found.");
            }
            if !complist.is_empty() {
                tracing::warn!("Your complist '{complist}' could not be found.");
            }
            return Err(SimobserveError::raised(
                if skymodel.is_empty() && complist.is_empty() {
                    "At least one of skymodel or complist must be set."
                } else {
                    "No sky input found.  At least one of skymodel or complist must exist."
                },
            ));
        }
        if self.parameters.obsmode.starts_with('s') && exists(complist) {
            return Err(SimobserveError::raised(
                "Single dish simulation has a flux recovery issue when using a components list \
                 as an input.\nPlease generate compskymodel image first by obsmode='' and use \
                 the image as the skymodel input.\nSorry for the inconvenience.",
            ));
        }
        Ok(())
    }

    /// `skymodel` with `$project` replaced by the stem.
    fn skymodel(&self) -> String {
        self.parameters.skymodel.replace("$project", &self.stem)
    }

    fn output_stem(&self) -> &str {
        self.output_stem.as_deref().unwrap_or(&self.stem)
    }

    /// `fileroot + "/" + output_stem + suffix`.
    fn file(&self, suffix: &str) -> PathBuf {
        let stem = self.output_stem();
        self.directory.join(format!("{stem}{suffix}"))
    }

    /// The observation store, with an `.sd` marker for a single dish.
    fn measurement_set(&self) -> PathBuf {
        let suffix = match self.parameters.outformat {
            crate::SimulatorFormat::Msv4 if self.parameters.obsmode == "sd" => ".sd.ps.zarr",
            crate::SimulatorFormat::Msv4 => ".ps.zarr",
            crate::SimulatorFormat::Msv2 if self.uvmode => ".ms",
            crate::SimulatorFormat::Msv2 => ".sd.ms",
        };
        self.file(suffix)
    }

    /// Record `path` as written.
    fn wrote(&mut self, path: &Path) {
        if !self.products.iter().any(|known| known == path) {
            self.products.push(path.to_path_buf());
        }
    }

    /// CASA's clean-up: the regridded flat model and the Tsys tables
    /// `tsys-atm` leaves.
    fn clean_up(&mut self, sky: &sky::Sky) -> Result<(), SimobserveError> {
        let mut regrid = sky.flat.clone().into_os_string();
        regrid.push(".regrid");
        for path in [
            PathBuf::from(regrid),
            self.file(".noisy.T.cal"),
            self.file(".noisy.sd.T.cal"),
        ] {
            remove(&path)?;
            self.products.retain(|known| *known != path);
        }
        Ok(())
    }
}

/// `os.path.exists` of a path given as a string; `''` does not exist.
fn exists(path: &str) -> bool {
    !path.is_empty() && Path::new(path).exists()
}

/// Whether `a` and `b` resolve to the same existing file-system entry.
fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// Whether the project has an entry at `path`, a symbolic link counted as
/// itself, dangling or not (`os.path.lexists`): what `overwrite=False`
/// keeps.
fn entry_exists(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok()
}

/// Make way for a file or table the task writes at `path` in the project.
/// A symbolic link there is removed, the link itself and never what it
/// points to, so the write makes a new entry in the project rather than
/// replacing a file outside it: `overwrite` replaces the project's own
/// files only (the owner's decision of 2026-10-26). A file or table of the
/// project's own is left for the write to replace; [`remove`], which the
/// copies use, never follows a link either.
fn make_way(path: &Path) -> Result<(), SimobserveError> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            std::fs::remove_file(path).map_err(SimobserveError::io(path))
        }
        _ => Ok(()),
    }
}

/// `shutil.rmtree` or `os.remove` of `path` when it exists; a symbolic link
/// is removed itself.
fn remove(path: &Path) -> Result<(), SimobserveError> {
    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return Ok(());
    };
    if metadata.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    }
    .map_err(SimobserveError::io(path))
}

/// `shutil.copytree(from, to)`: copy the directory `from`, a table, to
/// `to`, which must not exist. Uses `casa_tables`'s table tree copy so
/// regular files are copy-on-write cloned on APFS and `table.lock` gets a
/// fresh request list without disturbing source locks.
fn copy_tree(from: &Path, to: &Path) -> Result<(), SimobserveError> {
    casa_tables::publication::copy_locked_table_tree(from, to).map_err(SimobserveError::io(to))
}

/// A simulator session on the new MeasurementSet `path`.
fn open_session(run: &Run<'_>, path: &Path) -> Simulator {
    Simulator::open_with_format(path, run.request.options.clone(), run.parameters.outformat)
}

/// Python's `str(x)` of a float, as CASA writes numbers into messages and
/// quantities.
fn python(value: f64) -> String {
    simutil::python_float(value)
}
