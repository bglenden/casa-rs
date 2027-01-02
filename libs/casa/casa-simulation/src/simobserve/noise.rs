// SPDX-License-Identifier: LGPL-3.0-or-later
//! Corruption: polarization leakage on a copy of the MeasurementSet,
//! `<stem>.fullpol.ms`, with its table `<stem>.fullpol.cal`; then thermal
//! noise on a copy of that or of the observed one, `<stem>.noisier.ms`,
//! `<stem>.noisy.ms` or `<stem>.noisy.sd.ms`.

use std::fs::File;
use std::path::{Path, PathBuf};

use casa_imaging::Cancel;
use casa_ms::observation_io::{copy_held_msv4, is_msv4_store};

use super::antennas::Array;
use super::parameters::SimobserveParameters;
use super::sky::Sky;
use super::{
    Run, SimobserveError, check_cancel, copy_tree, entry_exists, make_way, python, remove,
};
use crate::session::Simulator;
use crate::session::from_observation::verify_directory;
use crate::simutil::analysis::{self, AnalysisError};
use crate::simutil::receivers::noise_temperature;
use crate::{
    AtmosphereSpec, LeakageSpec, NoiseSpec, SessionResources, SimulatorError, SimulatorFormat,
    TsysParameters,
};

/// The cosmic background's temperature `simobserve` uses, K.
const CMB_K: f64 = 2.725;

/// The telescopes whose thermal noise CASA models.
const KNOWN_TELESCOPES: [&str; 6] = ["ALMASD", "ALMA", "ACA", "SMA", "EVLA", "VLA"];

/// The relative humidity `setnoise` takes by default, %.
const RELATIVE_HUMIDITY_PERCENT: f64 = 20.0;

/// Leakage, then thermal noise, as `leakage` and `thermalnoise` ask.
pub(super) fn corrupt(
    run: &mut Run<'_>,
    sky: &Sky,
    array: &Array,
    cancel: &Cancel,
) -> Result<(), SimobserveError> {
    let parameters = run.parameters;
    if !parameters.leakage.is_finite() {
        return Err(SimobserveError::raised(format!(
            "leakage must be finite, not {}",
            parameters.leakage
        )));
    }
    if !run.uvmode && parameters.leakage > 0. {
        tracing::warn!("Can't corrupt SD data with polarization leakage");
    }
    let fullpol = (parameters.leakage > 0. && run.uvmode && run.predict)
        .then(|| leak(run))
        .transpose()?;
    if !parameters.thermalnoise.is_empty() {
        add_noise(run, sky, array, fullpol.as_deref(), cancel)?;
    }
    Ok(())
}

/// Validate thermal-noise numeric parameters and RNG seed before deleting or
/// copying an existing MeasurementSet.
fn validate_noise_parameters(parameters: &SimobserveParameters) -> Result<i32, SimobserveError> {
    let check = |name: &str, value: f64| -> Result<(), SimobserveError> {
        if !value.is_finite() {
            return Err(SimobserveError::raised(format!(
                "{name} must be finite, not {value}"
            )));
        }
        Ok(())
    };
    check("t_ground", parameters.t_ground)?;
    if parameters.thermalnoise == "tsys-manual" {
        check("tau0", parameters.tau0)?;
        check("t_sky", parameters.t_sky)?;
    } else {
        check("user_pwv", parameters.user_pwv)?;
    }
    i32::try_from(parameters.seed).map_err(|_| {
        SimobserveError::raised(format!(
            "seed {} does not fit a 32-bit integer",
            parameters.seed
        ))
    })
}

/// Copy the MeasurementSet to `<stem>.fullpol.ms` and corrupt it by
/// leakages of amplitude `leakage`, written to `<stem>.fullpol.cal`.
fn leak(run: &mut Run<'_>) -> Result<PathBuf, SimobserveError> {
    let ms = run.measurement_set();
    let fullpol = run.file(".fullpol.ms");
    if ms.exists() {
        tracing::warn!(
            "Copying {} to {} and adding polarization leakage ...",
            ms.display(),
            fullpol.display()
        );
        remove(&fullpol)?;
        copy_tree(&ms, &fullpol)?;
        let table = run.file(".fullpol.cal");
        make_way(&table)?;
        let mut sm = Simulator::open_from_ms(&fullpol, run.request.options.clone())?;
        sm.set_data(&[], &[], "")?;
        sm.set_leakage(&LeakageSpec {
            table: table.display().to_string(),
            amplitude: vec![run.parameters.leakage],
            offset: vec![0.0],
        })?;
        sm.corrupt()?;
        sm.close()?;
        run.wrote(&fullpol);
        run.wrote(&table);
    }
    tracing::info!("Created {}", ms.display());
    Ok(fullpol)
}

/// Copy the MeasurementSet (the leaked one when there is one) and add
/// `thermalnoise`'s noise to the copy: Tsys from the receiver and
/// efficiencies `noisetemp` gives, and the atmosphere `tsys-manual` gives
/// or ATM's (`tsys-atm`).
fn add_noise(
    run: &mut Run<'_>,
    sky: &Sky,
    array: &Array,
    fullpol: Option<&Path>,
    cancel: &Cancel,
) -> Result<(), SimobserveError> {
    let seed = validate_noise_parameters(run.parameters)?;
    let msv4 = run.parameters.outformat == SimulatorFormat::Msv4;
    let fresh_dish = run.predict && !run.uvmode;
    tracing::warn!("Applying thermal noise ...");
    let (source, noisy) = if msv4 {
        let suffix = if fresh_dish {
            ".noisy.sd.ps.zarr"
        } else {
            ".noisy.ps.zarr"
        };
        (run.measurement_set(), run.file(suffix))
    } else if !run.uvmode {
        (run.file(".sd.ms"), run.file(".noisy.sd.ms"))
    } else if let Some(fullpol) = fullpol {
        (fullpol.to_path_buf(), run.file(".noisier.ms"))
    } else {
        (run.file(".ms"), run.file(".noisy.ms"))
    };
    if !source.exists() {
        return Err(SimobserveError::raised(format!(
            "Couldn't find {}",
            source.display()
        )));
    }
    if msv4 && !run.parameters.overwrite && entry_exists(&noisy) {
        return Err(SimobserveError::raised(format!(
            "{} exists but overwrite=F",
            noisy.display()
        )));
    }
    tracing::warn!(
        "Copying {} to {} and adding thermal noise ...",
        source.display(),
        noisy.display()
    );
    if msv4 {
        let held_dish = if fresh_dish {
            Some(run.fresh_dish_source.as_ref().ok_or_else(|| {
                SimobserveError::raised("the fresh single-dish observation has no held source")
            })?)
        } else {
            None
        };
        stage_msv4_noise(
            &source,
            &noisy,
            run.parameters.overwrite,
            held_dish,
            &run.request.options.resources,
            |destination, interferometric| {
                apply_noise(run, sky, array, destination, &noisy, interferometric, seed)?;
                check_cancel(cancel)
            },
        )?;
    } else {
        remove(&noisy)?;
        copy_tree(&source, &noisy)?;
        apply_noise(run, sky, array, &noisy, &noisy, run.uvmode, seed)?;
    }
    run.wrote(&noisy);
    if run.parameters.verbose {
        tracing::info!("done corrupting with thermal noise");
    }
    Ok(())
}

fn stage_msv4_noise(
    source: &Path,
    destination: &Path,
    overwrite: bool,
    fresh_dish: Option<&File>,
    resources: &SessionResources,
    apply: impl FnOnce(&Path, bool) -> Result<(), SimobserveError>,
) -> Result<(), SimobserveError> {
    let directory;
    let held = if let Some(held) = fresh_dish {
        verify_directory(source, held)?;
        held
    } else {
        directory = casa_tables::publication::open_directory_identity(source)
            .map_err(SimobserveError::io(source))?;
        &directory
    };
    let refuse = || {
        SimulatorError::not_yet_implemented(
            "MSv4 simobserve thermal noise requires an existing interferometric processing set (#1055)",
        )
    };
    if !is_msv4_store(source) {
        return Err(refuse().into());
    }
    super::observe::publish_msv4(destination, overwrite, |stage| {
        copy_held_msv4(held, stage, false).map_err(|error| SimobserveError::Table {
            table: source.to_path_buf(),
            reason: error.to_string(),
        })?;
        if !is_msv4_store(stage)
            || (fresh_dish.is_none() && !super::uvw::has_nonzero_uvw(stage, resources)?)
        {
            return Err(refuse().into());
        }
        apply(stage, fresh_dish.is_none())?;
        Ok(verify_directory(source, held)?)
    })
}

fn apply_noise(
    run: &Run<'_>,
    sky: &Sky,
    array: &Array,
    destination: &Path,
    product: &Path,
    interferometric: bool,
    seed: i32,
) -> Result<(), SimobserveError> {
    let mut sm = Simulator::open_from_ms(destination, run.request.options.clone())?;
    if !interferometric && run.parameters.outformat == SimulatorFormat::Msv4 {
        sm.validate_single_dish_noise_source()?;
    }
    let telescope = if run.predict {
        array.config.telescope.as_str()
    } else {
        let telescope = sm
            .observations()
            .first()
            .map(|observation| observation.telescope.as_str())
            .ok_or_else(|| SimobserveError::Table {
                table: product.join("OBSERVATION"),
                reason: "no observing telescope".into(),
            })?;
        tracing::info!("telescopename read from {}: {telescope}", product.display());
        telescope
    };
    let parameters = run.parameters;
    if !KNOWN_TELESCOPES.contains(&telescope) {
        tracing::warn!("thermal noise only works properly for ALMA/ACA, (E)VLA, and SMA");
    }
    let correlator = Some(parameters.correlator.as_str()).filter(|name| !name.is_empty());
    let receiver = noise_temperature(telescope, &sky.model.specrefval, None, None, correlator)?;
    let antenna = receiver.antenna();
    // `senscoeff`: 1/√2 (CASA's default, asked for by -1) for an
    // interferometer, 1 for a single dish.
    let sensitivity = if interferometric { -1.0 } else { 1.0 };
    if parameters.verbose {
        tracing::info!("antenna efficiency    = {}", python(antenna));
        tracing::info!("spillover efficiency  = {}", python(receiver.spillover));
        tracing::info!("correlator name       = {}", parameters.correlator);
        tracing::info!("correlator efficiency = {}", python(receiver.correlator));
    }
    let tsys = TsysParameters {
        tau: parameters.tau0,
        atmosphere_k: parameters.t_sky,
        antenna_efficiency: antenna,
        spillover_efficiency: receiver.spillover,
        correlator_efficiency: receiver.correlator,
        receiver_k: receiver.receiver_temperature_k,
        ground_k: parameters.t_ground,
        cmb_k: CMB_K,
        sensitivity,
        receiver_type: 0,
    };
    // `tsys-atm` names a table, `<noisy>.T.cal`, which CASA deletes for
    // `.noisy` and `.noisy.sd` and leaves for `.noisier`; casa-rs writes
    // none.
    let spec = if parameters.thermalnoise == "tsys-manual" {
        NoiseSpec::tsys_manual(tsys)
    } else {
        let defaults = TsysParameters::default();
        NoiseSpec::tsys_atm(
            TsysParameters {
                tau: defaults.tau,
                atmosphere_k: defaults.atmosphere_k,
                ..tsys
            },
            parameters.user_pwv,
            AtmosphereSpec {
                relative_humidity_percent: RELATIVE_HUMIDITY_PERCENT,
                ..AtmosphereSpec::default()
            },
        )
    };
    sm.set_data(&[], &[], "")?;
    sm.set_seed(seed);
    sm.set_noise(&spec)?;
    sm.corrupt()?;
    sm.close()?;
    Ok(())
}

/// `simutil.ismstp` ([`analysis::is_total_power`]).
pub(super) fn is_total_power(ms: &Path) -> Result<bool, SimobserveError> {
    analysis::is_total_power(ms).map_err(|error| match error {
        AnalysisError::Table { table, reason } => SimobserveError::Table { table, reason },
        other => SimobserveError::Table {
            table: ms.to_path_buf(),
            reason: other.to_string(),
        },
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::super::observe::tests::install_fixture;
    use super::*;
    use crate::ExecutionControls;

    fn dish_options() -> crate::SimulatorOptions {
        use crate::SimulatorOptions;
        use casa_core::measures::{EpochRef, MEpoch};

        SimulatorOptions {
            measures: casa_test_support::deterministic_measures_provider(),
            resources: SessionResources::from_controls(&ExecutionControls::default()).unwrap(),
            now: MEpoch::from_mjd(60_000.0, EpochRef::UTC),
        }
    }

    fn write_dish(path: &Path, options: &crate::SimulatorOptions, integrations: u32) {
        use casa_core::measures::direction::{DirectionRef, MDirection};
        use casa_core::measures::frequency::FrequencyRef;

        use crate::{ArrayConfig, CoordinateSystem, ObserveSpec, SpectralWindowSpec, StateSpec};

        let mut sm = Simulator::open_with_format(path, options.clone(), SimulatorFormat::Msv4);
        sm.set_config(&ArrayConfig {
            telescope: "VLA".into(),
            x: vec![-1_601_185.],
            y: vec![-5_041_977.],
            z: vec![3_554_875.],
            dish_diameter: vec![25.],
            offset: vec![],
            mount: vec!["ALT-AZ".into()],
            antenna_names: vec!["A1".into()],
            pad_names: vec!["P1".into()],
            coordinate_system: CoordinateSystem::Global,
        })
        .unwrap();
        sm.set_feed("perfect R L", &[], &[], &[]).unwrap();
        sm.set_spectral_window(&SpectralWindowSpec {
            name: "L".into(),
            start_frequency_hz: 1.4e9,
            channel_width_hz: 1e6,
            resolution_hz: 1e6,
            frame: FrequencyRef::LSRK,
            channel_count: 1,
            stokes: "RR LL".into(),
        })
        .unwrap();
        sm.set_times(10.0, false, options.now.clone()).unwrap();
        sm.set_field(
            "field",
            &MDirection::from_angles(2.6, 0.58, DirectionRef::J2000),
            "",
            0.0,
        )
        .unwrap();
        sm.set_auto(1.0);
        sm.observe(&ObserveSpec {
            source: "field".into(),
            spectral_window: "L".into(),
            start_s: 0.0,
            stop_s: f64::from(integrations) * 10.0,
            add_observation: false,
            state: StateSpec {
                sig: true,
                reference: false,
                cal: 0.0,
                load: 0.0,
                sub_scan: 0,
                obs_mode: "OBSERVE_TARGET.ON_SOURCE".into(),
            },
            observer: "tester".into(),
            project: "dish".into(),
        })
        .unwrap();
        sm.close().unwrap();
    }

    #[test]
    fn single_dish_noise_refuses_zero_uvw_without_an_occupied_acquisition() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("clean.sd.ps.zarr");
        let noisy = root.path().join("noisy.sd.ps.zarr");
        let options = dish_options();
        write_dish(&source, &options, 2);
        Simulator::open_from_ms(&source, options.clone())
            .unwrap()
            .validate_single_dish_noise_source()
            .unwrap();
        let dataset = fs::read_dir(&source)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.is_dir())
            .unwrap();
        let weights = dataset.join("WEIGHT/c");
        assert!(weights.is_dir() && dataset.join("UVW/c").is_dir());
        fs::remove_dir_all(&weights).unwrap();
        install_fixture(&noisy, "ms_trial.ps.zarr");
        fs::write(noisy.join("sentinel"), "previous noisy set").unwrap();

        let held = casa_tables::publication::open_directory_identity(&source).unwrap();
        let result = stage_msv4_noise(
            &source,
            &noisy,
            true,
            Some(&held),
            &options.resources,
            |stage, interferometric| {
                assert!(!interferometric);
                Simulator::open_from_ms(stage, options.clone())?
                    .validate_single_dish_noise_source()?;
                panic!("a stage with only padding must not reach corruption");
            },
        );
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("occupied one-antenna observation")
        );
        assert_eq!(
            fs::read_to_string(noisy.join("sentinel")).unwrap(),
            "previous noisy set"
        );
        assert!(dataset.join("UVW/c").is_dir() && !weights.exists());
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 2);
    }

    #[test]
    fn single_dish_noise_validates_each_native_chunk_in_one_batch_when_admitted() {
        use casa_observation::PartitionId;

        use crate::session::from_observation::{open_storage, plan_dish_noise_read};

        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("long.sd.ps.zarr");
        let options = dish_options();
        write_dish(&source, &options, 1_024);
        let opened = open_storage(&source, options.resources).unwrap();
        let partition = PartitionId(0);
        let (_, one_time, decode) = plan_dish_noise_read(&opened.value, partition, 0).unwrap();
        assert_eq!(one_time.samples(), 1_024);
        assert_eq!(one_time.batches(), 1_024);
        assert_eq!(one_time.decode_units(), 2_048);
        assert!(decode > 0);
        let available = 1 << 20;
        let (_, large, large_decode) =
            plan_dish_noise_read(&opened.value, partition, available).unwrap();
        assert_eq!(large.samples(), 1_024);
        assert_eq!(large.batches(), 1);
        assert_eq!(large.decode_units(), 2);
        assert_eq!(large_decode, decode);
        assert!(large.peak_held_bytes() + large_decode <= available);
        Simulator::open_from_ms(&source, options)
            .unwrap()
            .validate_single_dish_noise_source()
            .unwrap();
    }

    #[test]
    fn fresh_single_dish_noise_refuses_a_same_layout_replacement_before_staging() {
        use casa_tables::publication::open_directory_identity;

        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("clean.sd.ps.zarr");
        let noisy = root.path().join("noisy.sd.ps.zarr");
        let foreign = root.path().join("incoming.sd.ps.zarr");
        let displaced = root.path().join("retained.sd.ps.zarr");
        let options = dish_options();
        let held = super::super::observe::publish_msv4(&source, false, |stage| {
            write_dish(stage, &options, 2);
            fs::write(stage.join("sentinel"), "original").unwrap();
            open_directory_identity(stage).map_err(SimobserveError::io(stage))
        })
        .unwrap();
        copy_tree(&source, &foreign).unwrap();
        copy_tree(&source, &noisy).unwrap();
        fs::write(noisy.join("sentinel"), "previous noisy set").unwrap();
        fs::write(foreign.join("sentinel"), "replacement").unwrap();
        fs::rename(&source, &displaced).unwrap();
        fs::rename(&foreign, &source).unwrap();
        let result = stage_msv4_noise(
            &source,
            &noisy,
            true,
            Some(&held),
            &options.resources,
            |_, _| panic!("a replaced clean path must not reach corruption"),
        );
        assert!(result.unwrap_err().to_string().contains("MSv4 changed"));
        for (path, marker) in [
            (&source, "replacement"),
            (&noisy, "previous noisy set"),
            (&displaced, "original"),
        ] {
            assert_eq!(fs::read_to_string(path.join("sentinel")).unwrap(), marker);
        }
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 3);
    }

    #[test]
    fn noisy_publication_refuses_a_source_replaced_after_survey() {
        let root = tempfile::tempdir().unwrap();
        let path = |name: &str| root.path().join(format!("{name}.ps.zarr"));
        let source = path("original");
        let noisy = path("noisy");
        let foreign = path("foreign");
        let displaced = path("displaced");
        for (path, marker) in [
            (&source, "original"),
            (&noisy, "previous"),
            (&foreign, "foreign"),
        ] {
            install_fixture(path, "ms_trial.ps.zarr");
            fs::write(path.join("sentinel"), marker).unwrap();
        }
        let resources = SessionResources::from_controls(&ExecutionControls::default()).unwrap();
        let failure = stage_msv4_noise(
            &source,
            &noisy,
            true,
            None,
            &resources,
            |stage, interferometric| {
                assert!(interferometric);
                assert_eq!(
                    fs::read_to_string(stage.join("sentinel")).unwrap(),
                    "original"
                );
                fs::rename(&source, &displaced).unwrap();
                fs::rename(&foreign, &source).unwrap();
                Ok(())
            },
        )
        .unwrap_err();
        assert!(failure.to_string().contains("MSv4 changed"));
        for (path, marker) in [
            (&source, "foreign"),
            (&noisy, "previous"),
            (&displaced, "original"),
        ] {
            assert_eq!(fs::read_to_string(path.join("sentinel")).unwrap(), marker);
        }
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 3);
    }

    #[test]
    fn validate_noise_parameters_rejects_non_finite_floats_and_out_of_range_seed() {
        let mut params = SimobserveParameters::default();
        assert_eq!(validate_noise_parameters(&params).unwrap(), 11_111);

        params.thermalnoise = "tsys-manual".into();
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(
                validate_noise_parameters(&SimobserveParameters {
                    tau0: bad,
                    ..params.clone()
                })
                .is_err()
            );
            assert!(
                validate_noise_parameters(&SimobserveParameters {
                    t_sky: bad,
                    ..params.clone()
                })
                .is_err()
            );
            assert!(
                validate_noise_parameters(&SimobserveParameters {
                    t_ground: bad,
                    ..params.clone()
                })
                .is_err()
            );
        }
        params.thermalnoise = "tsys-atm".into();
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(
                validate_noise_parameters(&SimobserveParameters {
                    user_pwv: bad,
                    ..params.clone()
                })
                .is_err()
            );
        }
        assert!(
            validate_noise_parameters(&SimobserveParameters {
                seed: i64::from(i32::MAX) + 1,
                ..params
            })
            .is_err()
        );
    }
}
