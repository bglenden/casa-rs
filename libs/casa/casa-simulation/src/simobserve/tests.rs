// SPDX-License-Identifier: LGPL-3.0-or-later
//! The run's checks before it reads the sky model.

use super::*;

fn request(parameters: SimobserveParameters) -> SimobserveRequest {
    let resources = crate::SessionResources::from_controls(&crate::ExecutionControls::default())
        .expect("session resources");
    SimobserveRequest {
        workspace: None,
        parameters,
        data_roots: Vec::new(),
        options: SimulatorOptions {
            measures: casa_test_support::deterministic_measures_provider(),
            resources,
            now: casa_core::measures::MEpoch::from_mjd(
                60_000.0,
                casa_core::measures::EpochRef::UTC,
            ),
        },
    }
}

fn refusal(parameters: SimobserveParameters) -> String {
    match simobserve(&request(parameters)) {
        Ok(outcome) => panic!("expected a refusal, got {outcome:?}"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn the_defaults_are_casas() {
    let defaults = SimobserveParameters::default();
    assert_eq!(defaults.project, "sim");
    assert_eq!(defaults.compwidth, "\"8GHz\"");
    assert_eq!(defaults.mapsize, ["", ""]);
    assert_eq!(defaults.thermalnoise, "tsys-atm");
    assert!(defaults.overwrite);
}

#[test]
fn a_run_needs_an_antenna_list_and_a_sky() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let project = |name: &str| directory.path().join(name).display().to_string();
    let message = refusal(SimobserveParameters {
        project: project("a"),
        ..SimobserveParameters::default()
    });
    assert_eq!(
        message,
        "The name of antenna list (antennalist/sdantlist) is not specified"
    );
    let message = refusal(SimobserveParameters {
        project: project("b"),
        antennalist: "alma.out01.cfg".to_string(),
        ..SimobserveParameters::default()
    });
    assert_eq!(message, "At least one of skymodel or complist must be set.");
    let message = refusal(SimobserveParameters {
        project: project("c"),
        antennalist: "alma.out01.cfg".to_string(),
        skymodel: "missing.image".to_string(),
        ..SimobserveParameters::default()
    });
    assert_eq!(
        message,
        "No sky input found.  At least one of skymodel or complist must exist."
    );
    let message = refusal(SimobserveParameters {
        project: project("d"),
        obsmode: String::new(),
        antennalist: "alma.out01.cfg".to_string(),
        ..SimobserveParameters::default()
    });
    assert_eq!(
        message,
        "Both antennalist and sdantlist are defined. Define only one of them."
    );
}

#[test]
fn an_existing_measurement_set_needs_overwrite() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let project = directory.path().join("p");
    std::fs::create_dir_all(project.join("p.alma.out01.ms")).expect("an MS directory");
    let message = refusal(SimobserveParameters {
        project: project.display().to_string(),
        antennalist: "alma.out01.cfg".to_string(),
        overwrite: false,
        ..SimobserveParameters::default()
    });
    assert_eq!(
        message,
        format!(
            "{}/p.alma.out01.ms exists but overwrite=F",
            project.display()
        )
    );
}

#[test]
fn an_msv4_continuation_keeps_the_interferometric_store_name() {
    let directory = tempfile::tempdir().unwrap();
    let model = directory.path().join("model.image");
    std::fs::create_dir(&model).unwrap();
    let request = request(SimobserveParameters {
        project: directory.path().join("p").display().to_string(),
        skymodel: model.display().to_string(),
        antennalist: "single.cfg".to_string(),
        sdantlist: String::new(),
        obsmode: String::new(),
        thermalnoise: "tsys-manual".to_string(),
        graphics: "none".to_string(),
        outformat: crate::SimulatorFormat::Msv4,
        ..SimobserveParameters::default()
    });
    let mut run = Run::start(&request, false, None).unwrap();
    // Resolving a supplied one-dish configuration can change planning mode.
    run.uvmode = false;
    assert_eq!(
        run.measurement_set(),
        directory.path().join("p/p.single.ps.zarr")
    );
}

#[test]
fn a_child_output_stem_keeps_logical_sky_input_substitution() {
    let directory = tempfile::tempdir().unwrap();
    let project = directory.path().join("p");
    let model = directory.path().join("p.aca.tp.image");
    std::fs::create_dir(&model).unwrap();
    let request = request(SimobserveParameters {
        project: project.display().to_string(),
        skymodel: directory
            .path()
            .join("$project.image")
            .display()
            .to_string(),
        obsmode: "sd".to_owned(),
        sdantlist: "aca.tp.cfg".to_owned(),
        outformat: crate::SimulatorFormat::Msv4,
        ..SimobserveParameters::default()
    });
    let run = Run::start(&request, false, Some("p.aca.tp.Ant1")).unwrap();
    assert_eq!(run.stem, "p.aca.tp");
    assert_eq!(run.skymodel(), model.display().to_string());
    assert_eq!(
        run.measurement_set(),
        project.join("p.aca.tp.Ant1.sd.ps.zarr")
    );
    assert_eq!(run.file(".ptg.txt"), project.join("p.aca.tp.Ant1.ptg.txt"));
}
