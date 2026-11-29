// SPDX-License-Identifier: LGPL-3.0-or-later
//! The simulator session: CASA's `sm` tool in Rust.
//!
//! A [`Simulator`] holds what the `sm` setters describe, as CASA's
//! `Simulator` and `NewMSSimulator` would have written it to the subtables,
//! and the scans `observe` plans. It writes nothing until
//! [`Simulator::close`], which creates the MeasurementSet in one streamed
//! pass (plan §4, deferred single-pass execution), so no reader can see an
//! intermediate state. The steps that change DATA (`predict`, `corrupt`) are
//! recorded in a plan of which scans each covers, and applied as `close`
//! writes each row (`plan`, `prediction`, `corruption`); `predict` prepares
//! its model's grids when it is called.
//!
//! A session [`Simulator::open_from_ms`] opens on an existing MeasurementSet
//! (`sm.openfromms`) reads its state back, takes its rows as scans already
//! observed, and patches their DATA in place at `close` (`from_ms`).
//!
//! The session runs within its [`SessionResources`]: `predict` admits its
//! model's grids, and `close` what it holds, against the imaging runtime's
//! resource policy, and `close` computes each write batch's geometry,
//! prediction and noise on the runtime's worker team, so the MeasurementSet
//! is bitwise the same for any budget or worker count. A model is predicted
//! on the CPU or the host's Metal device ([`SessionResources`]), whose
//! predictions agree with the CPU's to `1e-4` of the largest; noise is
//! drawn on the CPU on either.
//!
//! The setters keep CASA's semantics, including order-dependent ones:
//! `setfield` records the reference time and first spectral window in force
//! when it is called, `setconfig` and `setfeed` append, and `observe` reads
//! the limits, autocorrelation weight and antennas defined at that moment.
//! Where CASA crashes, writes garbage or corrupts data, the session refuses
//! or diverges, as recorded in `docs/CASA (C++) bugs.md`.

mod apply;
pub mod array;
mod corruption;
pub mod error;
mod feeds;
pub mod fields;
pub(crate) mod focus;
mod from_ms;
pub(crate) mod from_observation;
mod gains;
mod later_noise;
mod mosaic;
mod noise_tables;
pub mod observe;
mod offline_noise;
pub(crate) mod plan;
pub(crate) mod prediction;
pub mod resources;
pub(crate) mod selection;
mod single_dish;
pub mod spectral;
mod test_trop;
#[cfg(test)]
mod tests;
mod troposphere;
mod tsys_atm;
pub(crate) mod voltage_patterns;

pub use apply::ApplySpec;
pub use corruption::{AtmosphereSpec, DEFAULT_SEED, NoiseSpec, TsysParameters};
pub use gains::{GainSpec, LeakageSpec};
pub use prediction::{PredictSpec, PredictionOptions, VoltagePatternSpec};
pub use resources::{BackendRequest, ExecutionControls, SessionResources, UnknownBackend};
pub use troposphere::TroposphereSpec;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MEpoch, MeasFrame, MeasuresProvider};
use casa_imaging_operator::PaddingFactor;

use crate::corrupt::jones::HeldTerm;
use crate::predict::SingleDishKernel;
use crate::write;
use array::{Antenna, ArrayConfig};
use error::{SimulatorError, SimulatorResult};
use feeds::Feed;
use fields::Field;
use observe::{Observation, ObserveManySpec, ObserveSpec, Scan, StateSpec, Times};
use plan::{DataPlan, NoiseTerm};
use spectral::{DataDescription, SpectralWindow, SpectralWindowSpec};

/// Controls CASA's `sm` lacks: the session's measures data, its resources
/// and the clock that stands for "now".
#[derive(Clone)]
pub struct SimulatorOptions {
    /// Measures data (Earth orientation, observatories).
    pub measures: Arc<dyn MeasuresProvider>,
    /// The host, memory budget, workers and backend `close` runs with.
    pub resources: SessionResources,
    /// The time the session opens, UTC: CASA's reference time until
    /// `settimes`.
    pub now: MEpoch,
}

impl SimulatorOptions {
    /// The production options: the discovered measures data, `resources`,
    /// and the system clock as "now".
    ///
    /// # Errors
    ///
    /// No measures data was found.
    pub fn from_system(resources: SessionResources) -> SimulatorResult<Self> {
        let measures = casa_ms::open_measures_runtime()
            .map_err(|error| SimulatorError::raised(format!("measures data: {error}")))?;
        Ok(Self {
            measures,
            resources,
            now: system_now(),
        })
    }
}

/// The system clock as a UTC epoch.
fn system_now() -> MEpoch {
    /// MJD of the Unix epoch, 1970-01-01.
    const UNIX_EPOCH_MJD: f64 = 40_587.0;
    let since_unix_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_secs_f64());
    MEpoch::from_mjd(UNIX_EPOCH_MJD + since_unix_s / 86_400.0, EpochRef::UTC)
}

// A session moves between threads, so the Python tool can release the GIL
// while it writes (ADR-0017).
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<Simulator>();
};

/// The storage format of a new simulated observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SimulatorFormat {
    /// CASA MeasurementSet v2, the simulator's default.
    #[default]
    Msv2,
    /// An XRADIO processing set.
    Msv4,
}

/// A simulator session writing one new MeasurementSet.
pub struct Simulator {
    /// The path given, which `name` reports.
    name: PathBuf,
    /// That path made absolute when the session was opened: the
    /// MeasurementSet `close` writes, whatever the working directory is by
    /// then, as CASA's simulator holds the table it opened.
    destination: PathBuf,
    options: SimulatorOptions,
    format: SimulatorFormat,
    /// The task's published model reference, when different from the first
    /// visibility channel. Prediction still reads the original window.
    output_reference_frequency_hz: Option<f64>,
    telescope: String,
    antennas: Vec<Antenna>,
    feeds: Vec<Feed>,
    /// Whether `setfeed` was called (CASA's `feedsHaveBeenSet`).
    feeds_set: bool,
    spectral_windows: Vec<SpectralWindow>,
    polarizations: Arc<Vec<Vec<i32>>>,
    data_descriptions: Arc<Vec<DataDescription>>,
    description_memory: Option<Arc<casa_imaging_runtime::Reservation>>,
    fields: Vec<Field>,
    times: Times,
    elevation_limit_rad: f64,
    shadow_fraction_limit: f64,
    autocorrelation_weight: f32,
    observations: Vec<Observation>,
    states: Vec<StateSpec>,
    scans: Vec<Scan>,
    /// The seed of noise terms set from now on (`setseed`).
    seed: i32,
    /// The noise terms `setnoise` set, until `reset`.
    noise_terms: Vec<NoiseTerm>,
    /// Saved A Noise fields requested by setnoise, retained across reset.
    offline_tables: Vec<(PathBuf, Arc<crate::corrupt::offline::OfflineNoise>)>,
    /// Parameter snapshots for the optional Tsys calibration tables.
    noise_tables: Vec<noise_tables::NoiseTable>,
    /// The antenna-based terms `setgain`, `setleakage` and `setapply` set,
    /// in the order they were set, until `reset`.
    jones_terms: Vec<apply::JonesSource>,
    /// The calibration tables `close` writes, each with its term (a
    /// `table` given to `setgain` or `setleakage`); `reset` keeps them.
    jones_tables: Vec<(PathBuf, Arc<HeldTerm>)>,
    /// `predict`'s `GridFT` grid padding (`setoptions`).
    padding: PaddingFactor,
    grid_box: bool,
    joint_grid: bool,
    ft_refusal: Option<&'static str>,
    /// FTMachine direction-conversion position, independent of the array.
    prediction_location_itrf_m: [f64; 3],
    /// `setoptions(ftmachine='wproject', wprojplanes=…)`: the planes
    /// `predict` projects through, as given, or `None` for `GridFT`.
    w_projection_planes: Option<i64>,
    /// `setoptions(ftmachine='mosaic')`: `predict` degrids a model image
    /// through `MosaicFTNew`.
    mosaic: bool,
    /// `setoptions(ftmachine='sd', gridfunction=…)`: the kernel `predict`
    /// samples total power with, or `None` for an interferometric
    /// FTMachine.
    single_dish: Option<SingleDishKernel>,
    /// Whether `predict` applies the primary beam (`setvp(dovp)`).
    voltage_pattern: bool,
    /// Saved VPManager table, read when prediction prepares its beam.
    voltage_pattern_table: Option<Arc<casa_imaging_runtime::Admitted<String>>>,
    /// Whether that beam squints (`setvp(dosquint)`), as CASA's VLA and
    /// EVLA patterns then do for a component list.
    squint: bool,
    /// BeamSkyJones's threshold for refreshing the feed angle.
    beam_angle_increment_rad: f64,
    /// The DATA steps (`predict`, `corrupt`), applied at `close`.
    data_plan: DataPlan,
    /// The MeasurementSet `openfromms` opened, whose rows `close` patches;
    /// `None` when `close` creates the MeasurementSet.
    opened: Option<from_ms::OpenedMs>,
    pub(crate) packed_generation: Option<
        Result<
            casa_ms::observation_io::Msv2PackedGeneration,
            casa_ms::observation_io::Msv2PackedError,
        >,
    >,
    opened_observation: Option<from_observation::OpenedObservation>,
    scan_memory: Option<casa_imaging_runtime::Reservation>,
    /// Original MAIN rows preceding a separately rendered append segment.
    noise_row_offset: u64,
    existing_array_id: i32,
}

impl Simulator {
    /// `sm.open(ms)`: a session that will create `path`, replacing any table
    /// there, at [`close`](Self::close).
    pub fn open(path: impl AsRef<Path>, options: SimulatorOptions) -> Self {
        Self::open_with_format(path, options, SimulatorFormat::Msv2)
    }

    /// Create a session for the requested format. The session publishes at
    /// close. MSv4 creation requires a fresh destination.
    pub fn open_with_format(
        path: impl AsRef<Path>,
        options: SimulatorOptions,
        format: SimulatorFormat,
    ) -> Self {
        let times = Times::defaults(options.now.clone());
        let path = path.as_ref().to_path_buf();
        Self {
            // Without a working directory a relative path stays as given.
            destination: std::path::absolute(&path).unwrap_or_else(|_| path.clone()),
            name: path,
            options,
            format,
            output_reference_frequency_hz: None,
            // NewMSSimulator's telescope until setconfig.
            telescope: "Unknown".to_string(),
            antennas: Vec::new(),
            feeds: Vec::new(),
            feeds_set: false,
            spectral_windows: Vec::new(),
            polarizations: Arc::default(),
            data_descriptions: Arc::default(),
            description_memory: None,
            fields: Vec::new(),
            times,
            elevation_limit_rad: 8.0_f64.to_radians(),
            shadow_fraction_limit: casa_flagging::shadowing::CASA_SHADOW_FRACTION_LIMIT,
            autocorrelation_weight: 1.0,
            observations: Vec::new(),
            states: Vec::new(),
            scans: Vec::new(),
            scan_memory: None,
            seed: DEFAULT_SEED,
            noise_terms: Vec::new(),
            offline_tables: Vec::new(),
            noise_tables: Vec::new(),
            jones_terms: Vec::new(),
            jones_tables: Vec::new(),
            padding: PaddingFactor::SIMULATOR,
            grid_box: false,
            joint_grid: false,
            ft_refusal: None,
            prediction_location_itrf_m: [0.; 3],
            w_projection_planes: None,
            mosaic: false,
            single_dish: None,
            voltage_pattern: false,
            voltage_pattern_table: None,
            squint: false,
            beam_angle_increment_rad: std::f64::consts::TAU,
            data_plan: DataPlan::default(),
            opened: None,
            packed_generation: None,
            opened_observation: None,
            noise_row_offset: 0,
            existing_array_id: 0,
        }
    }

    /// `sm.name()`: the MeasurementSet's path, as given to `open`; after
    /// `openfromms`, the absolute path, as CASA's `Table::tableName` gives
    /// it.
    pub fn name(&self) -> &Path {
        &self.name
    }

    /// The number of scans: those `observe` has planned, or the runs of
    /// MAIN rows of one scan, field and spectral window in the
    /// MeasurementSet `openfromms` opened. DATA is written only at
    /// [`close`](Self::close); a session dropped without it writes nothing.
    pub fn scan_count(&self) -> usize {
        let mut count = 0;
        let mut previous = None;
        for scan in &self.scans {
            if matches!(scan.rows, observe::ScanRows::OnDisk(_)) {
                let key = (
                    scan.array_id,
                    scan.observation_id,
                    scan.scan_number,
                    scan.field_id,
                    scan.data_description_id,
                );
                if previous != Some(key) {
                    count += 1;
                }
                previous = Some(key);
            } else {
                count += 1;
                previous = None;
            }
        }
        count
    }

    /// `sm.setconfig(...)`: append the antennas.
    ///
    /// # Errors
    ///
    /// Coordinates or per-antenna lists of different lengths, or
    /// `longlat` coordinates.
    pub fn set_config(&mut self, config: &ArrayConfig) -> SimulatorResult<()> {
        self.refuse_after_openfromms("setconfig")?;
        let antennas = config.antennas()?;
        match config.coordinate_system {
            array::CoordinateSystem::Global => {
                tracing::info!("Using global coordinates for the antennas");
            }
            _ => tracing::info!("Using local coordinates for the antennas"),
        }
        self.telescope.clone_from(&config.telescope);
        self.antennas.extend(antennas);
        tracing::info!("Added rows to ANTENNA table");
        Ok(())
    }

    /// `sm.setfeed(mode, x, y, pol)`: append perfect or list-position feeds.
    ///
    /// # Errors
    ///
    /// A mode other than `perfect R L`, `perfect X Y` or `list` (CASA
    /// returns `False`), no antennas yet, or mismatched list coordinates
    /// and receptor labels.
    pub fn set_feed(
        &mut self,
        mode: &str,
        x: &[f64],
        y: &[f64],
        pol: &[String],
    ) -> SimulatorResult<()> {
        self.refuse_after_openfromms("setfeed")?;
        let feeds = feeds::feeds(mode, x, y, pol, self.antennas.len())?;
        self.feeds.extend(feeds);
        self.feeds_set = true;
        tracing::info!("Added rows to FEED table");
        Ok(())
    }

    /// `sm.setspwindow(...)`: add a spectral window and its polarization.
    ///
    /// # Errors
    ///
    /// No channels (CASA returns `False`).
    pub fn set_spectral_window(&mut self, spec: &SpectralWindowSpec) -> SimulatorResult<()> {
        self.refuse_after_openfromms("setspwindow")?;
        let window = SpectralWindow::new(spec)?;
        tracing::info!(
            "Creating new spectral window {}, ID {}",
            window.name,
            self.spectral_windows.len() + 1
        );
        Arc::make_mut(&mut self.data_descriptions).push(DataDescription {
            window: self.spectral_windows.len(),
            polarization: self.polarizations.len(),
        });
        Arc::make_mut(&mut self.polarizations).push(window.correlations.clone());
        self.spectral_windows.push(window);
        Ok(())
    }

    /// `sm.setfield(sourcename, sourcedirection, calcode, distance)`: add a
    /// field and its source.
    ///
    /// # Errors
    ///
    /// An empty name (CASA returns `False`), or a direction that cannot be
    /// converted to J2000 without an epoch and position.
    pub fn set_field(
        &mut self,
        name: &str,
        direction: &MDirection,
        calcode: &str,
        distance_m: f64,
    ) -> SimulatorResult<()> {
        self.refuse_after_openfromms("setfield")?;
        if name.is_empty() {
            return Err(SimulatorError::refused("must provide a source name"));
        }
        let direction_rad = self.j2000_rad(direction, "source direction")?;
        self.fields.push(Field {
            polynomial: false,
            name: name.to_string(),
            code: calcode.to_string(),
            direction_rad,
            distance_m,
            source_time_s: self.times.reference_utc_s(),
            rest_frequency_hz: self
                .spectral_windows
                .first()
                .map(|window| window.reference_frequency_hz),
        });
        Ok(())
    }

    /// `sm.setmosaicfield(sourcename, calcode, fieldcenter, xmosp, ymosp,
    /// mosspacing, distance)`: add an `nx × ny` grid of fields, named
    /// `{name}_{k}` with `k` counting down each column (y fastest) and then
    /// across, `spacing_rad` apart in latitude and in longitude at the
    /// centre's latitude, centred on `centre` and in its frame.
    ///
    /// **Divergence** (plan §4, `docs/CASA (C++) bugs.md`).
    /// - CASA tests an odd count as `nx/2 != floor(nx/2)` in integer
    ///   arithmetic, so every grid takes its even-count offsets. Those count
    ///   from zero where one was meant, so CASA's grids sit off their centre.
    /// - Over a pole, CASA sets the longitude to `|π − α|`, where crossing
    ///   the pole moves it by π.
    ///
    /// casa-rs centres each grid on `centre`: offsets `(i − (n − 1)/2)` times
    /// the spacing. It crosses a pole as the sphere does.
    ///
    /// # Errors
    ///
    /// As [`set_field`](Self::set_field), for any of the fields.
    pub fn set_mosaic_field(
        &mut self,
        name: &str,
        calcode: &str,
        centre: &MDirection,
        (nx, ny): (usize, usize),
        spacing_rad: f64,
        distance_m: f64,
    ) -> SimulatorResult<()> {
        use std::f64::consts::{FRAC_PI_2, PI, TAU};
        self.refuse_after_openfromms("setmosaicfield")?;
        let (ra0, dec0) = centre.as_angles();
        let offset = |index: usize, count: usize| index as f64 - (count as f64 - 1.0) / 2.0;
        let mut k = 0;
        for i in 0..nx {
            for j in 0..ny {
                let mut ra = ra0 + offset(i, nx) * spacing_rad / dec0.cos();
                let mut dec = dec0 + offset(j, ny) * spacing_rad;
                if ra > TAU {
                    ra -= TAU;
                }
                if dec.abs() > FRAC_PI_2 {
                    dec = dec.signum() * (PI - dec.abs());
                    ra = (ra + PI).rem_euclid(TAU);
                }
                let direction = MDirection::from_angles(ra, dec, centre.refer());
                self.set_field(&format!("{name}_{k}"), &direction, calcode, distance_m)?;
                k += 1;
            }
        }
        Ok(())
    }

    /// `sm.settimes(integrationtime, usehourangle, referencetime)`.
    ///
    /// A reference epoch in another time scale is converted to UTC, which
    /// the session works in.
    ///
    /// # Errors
    ///
    /// A negative integration time (CASA's assertion raises), or a
    /// reference epoch that does not convert to UTC.
    pub fn set_times(
        &mut self,
        integration_s: f64,
        use_hour_angle: bool,
        reference: MEpoch,
    ) -> SimulatorResult<()> {
        if integration_s < 0.0 {
            return Err(SimulatorError::raised(
                "Failed AlwaysAssert qIntTime.getValue(\"s\")>=0",
            ));
        }
        let reference = if reference.refer() == EpochRef::UTC {
            reference
        } else {
            let frame = MeasFrame::new().with_measures(self.options.measures.clone());
            reference
                .convert_to(EpochRef::UTC, &frame)
                .map_err(|error| {
                    SimulatorError::raised(format!(
                        "Could not convert the {} reference time to UTC: {error}",
                        reference.refer()
                    ))
                })?
        };
        tracing::info!("Times");
        tracing::info!("     Integration time {integration_s}s");
        if use_hour_angle {
            tracing::info!("     Times will be interpreted as hour angles for first source");
        }
        self.times = Times {
            integration_s,
            use_hour_angle,
            reference,
            set: true,
            hour_angle_offset_s: None,
        };
        Ok(())
    }

    /// `sm.setlimits(shadowlimit, elevationlimit)`.
    pub fn set_limits(&mut self, shadow_fraction_limit: f64, elevation_limit_rad: f64) {
        self.shadow_fraction_limit = shadow_fraction_limit;
        self.elevation_limit_rad = elevation_limit_rad;
    }

    /// `sm.setauto(autocorrwt)`: autocorrelation rows are written when the
    /// weight is positive, with WEIGHT multiplied by it.
    pub fn set_auto(&mut self, autocorrelation_weight: f32) {
        self.autocorrelation_weight = autocorrelation_weight;
    }

    /// `sm.observe(...)`: plan one scan, as `observemany` plans one pointing
    /// with no direction.
    ///
    /// # Errors
    ///
    /// No antennas, spectral window or field, or none of the given names
    /// (CASA logs the error and returns `False`).
    pub fn observe(&mut self, spec: &ObserveSpec) -> SimulatorResult<()> {
        let _request = if self.opened_observation.is_some() {
            // The one-pointing request owns copies while the common planner
            // admits the separate metadata that the session will retain.
            let bytes = [
                size_of::<observe::Pointing>(),
                spec.source.len(),
                spec.spectral_window.len(),
                spec.state.obs_mode.len(),
                spec.observer.len(),
                spec.project.len(),
            ]
            .into_iter()
            .fold(0_usize, usize::saturating_add);
            let resources = &self.options.resources;
            Some(
                casa_imaging_runtime::admit(
                    resources.host(),
                    resources.policy(),
                    &casa_imaging_runtime::Demand {
                        phase: "the MSv4 simulator's appended scan plan request",
                        memory: bytes as u64,
                    },
                )
                .map_err(SimulatorError::admission)?,
            )
        } else {
            None
        };
        self.observe_many(&ObserveManySpec::from(spec))
    }

    /// `sm.observemany(...)`: plan `spec`'s pointings in order, a scan for
    /// each run of pointings of one field, each pointing's phase centre its
    /// direction where given ([`Pointing`](observe::Pointing)).
    ///
    /// # Errors
    ///
    /// As [`observe`](Self::observe), for any pointing's field; no
    /// pointings; or a direction that cannot be converted to J2000 without
    /// an epoch and position.
    pub fn observe_many(&mut self, spec: &ObserveManySpec) -> SimulatorResult<()> {
        if self.opened_observation.is_some() {
            self.plan_observation_append(spec)
        } else {
            self.prepare_existing_append()?;
            self.plan_pointings(spec)
        }
    }

    /// `sm.setdata(spwid, fieldid, msselect)`: select the rows the next
    /// `predict` and `corrupt` act on, until the next `observe`, which drops
    /// CASA's selection.
    ///
    /// CASA's selection works on the rows observed so far:
    /// - their FIELD_ID must be among `field_ids`, when there are any;
    /// - their DATA_DESC_ID must be one of the windows `spectral_window_ids`
    ///   names, when it names any (casa-rs's data description `w` is
    ///   window `w`);
    /// - then the TaQL `msselect` applies;
    /// - empty field/window results revert to all rows; an empty TaQL result
    ///   retains the field/window selection, with a warning.
    ///
    /// Each DATA operation retains the selection in force at that call;
    /// later selections leave earlier operations unchanged.
    ///
    /// # Errors
    ///
    /// Header predicates stream through the existing row plan. Stored scalar
    /// and numeric/Boolean array cells, row-number functions, bounded numeric
    /// and string expressions, ORDERBY, GROUPBY, scalar HAVING, LIMIT and
    /// OFFSET are captured against the current logical MeasurementSet.
    /// Selecting pending DATA renders a private preview through the existing
    /// writer, including a copy of an opened MS. Aggregates, joins and stored
    /// string columns are not yet implemented. Invalid predicates return
    /// CASA's `False` after installing the field/window selection.
    pub fn set_data(
        &mut self,
        spectral_window_ids: &[i64],
        field_ids: &[i64],
        ms_select: &str,
    ) -> SimulatorResult<()> {
        if self.opened_observation.is_some() && !ms_select.trim().is_empty() {
            return Err(SimulatorError::not_yet_implemented(
                "openfromms on MSv4 does not yet support a simulator TaQL selection (#1055)",
            ));
        }
        tracing::info!("Selecting data");
        let windows: Vec<usize> = (0..self.spectral_windows.len())
            .filter(|window| {
                spectral_window_ids.contains(&(*window as i64))
                    && self
                        .data_descriptions
                        .iter()
                        .any(|description| description.window == *window)
            })
            .collect();
        let selected = |scan: &Scan| {
            (field_ids.is_empty() || field_ids.contains(&(scan.field_id as i64)))
                && (windows.is_empty() || windows.contains(&scan.spectral_window_id))
        };
        let kept = self.scans.iter().filter(|scan| selected(scan)).count();
        if kept == 0 {
            tracing::warn!("Selection is empty: reverting to original MeasurementSet");
        }
        let selection = if kept == 0 || kept == self.scans.len() {
            selection::DataSelection::All
        } else {
            selection::DataSelection::fields(field_ids, windows)
        };
        // CASA installs the field/window selection before parsing TaQL.
        self.data_plan.select(selection.clone());
        if !ms_select.is_empty() && !ms_select.chars().all(|ch| ch == ' ') {
            let parsed = match selection::RowQuery::parse(ms_select) {
                Ok(query) => query,
                Err(error) if error.outcome() == error::CasaOutcome::NotYetImplemented => {
                    if let Some(captured) = selection::capture(self, selection, ms_select)? {
                        self.data_plan.select(captured);
                    }
                    return Ok(());
                }
                Err(error) => return Err(error),
            };
            let query = selection::DataSelection::Query {
                base: Arc::new(selection),
                query: Arc::new(parsed),
            };
            if self.query_keeps_rows(&query)? {
                self.data_plan.select(query);
            } else {
                tracing::warn!(
                    "Selection string results in empty MS: reverting to original MeasurementSet"
                );
            }
        }
        Ok(())
    }

    /// `sm.close()` / `sm.done()`: write the MeasurementSet, or, after
    /// `openfromms`, patch the selected DATA and append observations. Appending
    /// publishes a private copy atomically and currently copies the existing
    /// data as well as the new rows. Then write the requested calibration tables.
    ///
    /// # Errors
    ///
    /// A failure to create, read or write the MeasurementSet or a
    /// calibration table.
    pub fn close(self) -> SimulatorResult<()> {
        self.close_with_report().map(drop)
    }

    /// Close as in [Self::close], returning the information the requested
    /// format could not persist.
    ///
    /// # Errors
    ///
    /// A failure to create, read or write the observation or a side table.
    pub fn close_with_report(
        mut self,
    ) -> SimulatorResult<Vec<casa_ms::observation_io::creation::Loss>> {
        let appending = (self.opened_observation.is_some() || self.opened.is_some())
            && self.scans.iter().any(|scan| scan.planned().is_some());
        let simple_noise_and_components = appending
            && self
                .data_plan
                .prepare_append_simple_noise_and_components(self.scans.len());
        let losses = if let Some(source) = self.opened_observation.take() {
            if appending {
                self.write_observation_append(source, simple_noise_and_components)?
            } else {
                write::patch_observation(&self, source)?;
                Vec::new()
            }
        } else if self.opened.is_some() {
            if appending {
                self.append_existing()?;
            } else {
                write::patch_measurement_set(&self)?;
            }
            Vec::new()
        } else {
            match self.format {
                SimulatorFormat::Msv2 => {
                    write::write_measurement_set(&self)?;
                    Vec::new()
                }
                SimulatorFormat::Msv4 => write::write_processing_set(&self)?,
            }
        };
        self.write_jones_tables()?;
        self.write_noise_tables()?;
        self.write_offline_tables()?;
        Ok(losses)
    }

    pub(crate) fn noise_row_offset(&self) -> u64 {
        self.noise_row_offset
    }

    /// `direction` in J2000, as `[ra, dec]` radians with the longitude in
    /// (−π, π] as casacore's `MVDirection` keeps it; `what` names it in the
    /// error.
    fn j2000_rad(&self, direction: &MDirection, what: &str) -> SimulatorResult<[f64; 2]> {
        let j2000 = if direction.refer() == DirectionRef::J2000 {
            direction.clone()
        } else {
            let frame = MeasFrame::new().with_measures(self.options.measures.clone());
            direction
                .convert_to(DirectionRef::J2000, &frame)
                .map_err(|error| {
                    SimulatorError::raised(format!(
                        "Could not convert {what} to a J2000 Direction Measure: {error}"
                    ))
                })?
        };
        let (ra, dec) = j2000.as_angles();
        Ok([ra.sin().atan2(ra.cos()), dec])
    }

    /// The absolute path of the MeasurementSet `close` writes.
    pub(crate) fn path(&self) -> &Path {
        &self.destination
    }

    pub(crate) fn options(&self) -> &SimulatorOptions {
        &self.options
    }

    pub(crate) fn set_output_reference_frequency(&mut self, hz: f64) {
        self.output_reference_frequency_hz = Some(hz);
    }

    pub(crate) fn output_reference_frequency(&self, original_hz: f64) -> f64 {
        self.output_reference_frequency_hz.unwrap_or(original_hz)
    }

    pub(crate) fn telescope(&self) -> &str {
        &self.telescope
    }

    pub(crate) fn antennas(&self) -> &[Antenna] {
        &self.antennas
    }

    pub(crate) fn feeds(&self) -> &[Feed] {
        &self.feeds
    }

    pub(crate) fn spectral_windows(&self) -> &[SpectralWindow] {
        &self.spectral_windows
    }

    pub(crate) fn polarizations(&self) -> &[Vec<i32>] {
        &self.polarizations
    }
    pub(crate) fn data_descriptions(&self) -> &[DataDescription] {
        &self.data_descriptions
    }
    pub(crate) fn shared_descriptions(&self) -> Arc<Vec<DataDescription>> {
        Arc::clone(&self.data_descriptions)
    }
    pub(crate) fn correlations_for_scan(&self, scan: &Scan) -> &[i32] {
        &self.polarizations[scan.polarization_id]
    }

    pub(crate) fn fields(&self) -> &[Field] {
        &self.fields
    }

    pub(crate) fn observations(&self) -> &[Observation] {
        &self.observations
    }

    pub(crate) fn states(&self) -> &[StateSpec] {
        &self.states
    }

    pub(crate) fn scans(&self) -> &[Scan] {
        &self.scans
    }

    pub(crate) fn data_plan(&self) -> &DataPlan {
        &self.data_plan
    }
}
