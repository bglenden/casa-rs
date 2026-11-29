// SPDX-License-Identifier: LGPL-3.0-or-later
//! Project MS discovery and simanalyze's diameter-squared concat weights.
use super::{Parameters, failure};
use crate::SessionResources;
use crate::session::from_observation::{open_storage, verify_directory};
use crate::simobserve::{SimobserveError, visit_simulation_uvw};
use crate::simutil::analysis;
use casa_core::ScalarValue;
use casa_ms::MeasurementSet;
use casa_ms::observation_io::{is_msv4_store, msv2_total_power_antenna};
use std::path::{Path, PathBuf};

pub(super) struct Inputs {
    pub synthesis: Vec<PathBuf>,
    pub total_power: Option<PathBuf>,
    pub msv4: Option<Msv4ImagingInput>,
    pub maximum_uv_m: Option<f64>,
}

/// The stored axes and identity for the supported single MSv4.
pub(super) struct Msv4ImagingInput {
    pub channels: i32,
    pub directory: std::fs::File,
}

pub(super) fn discover(
    p: &Parameters<'_>,
    directory: &Path,
    candidates: &[PathBuf],
    resources: SessionResources,
) -> Result<Inputs, SimobserveError> {
    let requested = p.strings("vis");
    let default = requested.is_empty() || requested == ["default"];
    let mut sets = if default {
        candidates
            .iter()
            .filter(|path| path.to_string_lossy().ends_with(".ms"))
            .filter(|path| {
                let name = path.file_name().unwrap().to_string_lossy();
                let noisy = if name.ends_with(".sd.ms") {
                    name.replace(".sd.ms", ".noisy.sd.ms")
                } else {
                    name.replace(".ms", ".noisy.ms")
                };
                name.contains(".noisy.") || !directory.join(noisy).exists()
            })
            .cloned()
            .collect::<Vec<_>>()
    } else {
        requested
            .iter()
            .flat_map(|value| value.split(','))
            .map(|value| p.locate(directory, value.trim()))
            .collect()
    };
    let discover_processing_sets = default && sets.is_empty();
    if discover_processing_sets {
        sets = default_processing_sets(candidates);
    }
    let includes_msv4 = sets.iter().any(|path| is_msv4_store(path));
    if default
        && ((includes_msv4 && !discover_processing_sets)
            || (sets.is_empty() && candidates.iter().any(|path| is_msv4_store(path))))
    {
        return Err(msv4_input_refusal(
            "MSv4 simanalyze default discovery requires a .ps.zarr input; name other inputs explicitly (#1055)",
        ));
    }
    let mut result = Inputs {
        synthesis: Vec::new(),
        total_power: None,
        msv4: None,
        maximum_uv_m: None,
    };
    if includes_msv4 {
        if sets.len() != 1
            || !p.flag("image")
            || p.flag("analyze")
            || !matches!(p.text("graphics"), "" | "none")
        {
            return Err(msv4_input_refusal(
                "MSv4 simanalyze requires one vis, image=True, analyze=False and graphics='none' (#1055)",
            ));
        }
        let (input, maximum) = msv4_imaging_input(&sets[0], resources)?;
        result.msv4 = Some(input);
        result.maximum_uv_m = Some(maximum);
        result.synthesis = sets;
        return Ok(result);
    }
    sets.retain(|path| path.exists());
    if !default
        && p.flag("image")
        && let [path] = sets.as_slice()
    {
        if msv2_total_power_antenna(path).map_err(failure)? {
            result.total_power = Some(path.clone());
            return Ok(result);
        }
        let (maximum, nonzero) = uv_geometry(path, resources)?;
        if nonzero {
            result.maximum_uv_m = Some(maximum);
            result.synthesis = sets;
        } else {
            result.total_power = Some(path.clone());
        }
        return Ok(result);
    }
    for path in sets {
        if analysis::is_total_power(&path).map_err(failure)? {
            if result.total_power.replace(path).is_some() {
                return Err(failure(
                    "CASA silently discards extra total-power MS inputs; select one with vis (#841)",
                ));
            }
        } else {
            result.synthesis.push(path);
        }
    }
    // A previous concatenation is an output, not another independent input.
    let combined = directory.join(format!(
        "{}.concat.ms",
        directory.file_name().unwrap().to_string_lossy()
    ));
    if default && result.synthesis.len() > 1 {
        result.synthesis.retain(|path| path != &combined);
    }
    if result.synthesis.is_empty() && result.total_power.is_none() && p.flag("image") {
        return Err(failure("No MS found to image"));
    }
    Ok(result)
}

fn default_processing_sets(candidates: &[PathBuf]) -> Vec<PathBuf> {
    candidates
        .iter()
        .filter_map(|path| {
            let stem = path.file_name()?.to_str()?.strip_suffix(".ps.zarr")?;
            if !is_msv4_store(path) {
                return None;
            }
            let has_noisy_sibling = !stem.ends_with(".noisy")
                && is_msv4_store(&path.with_file_name(format!("{stem}.noisy.ps.zarr")));
            (!has_noisy_sibling).then(|| path.clone())
        })
        .collect()
}

fn msv4_imaging_input(
    path: &Path,
    resources: SessionResources,
) -> Result<(Msv4ImagingInput, f64), SimobserveError> {
    let directory = casa_tables::publication::open_directory_identity(path).map_err(failure)?;
    let stored = open_storage(path, resources)?;
    let catalogue = stored.value.catalogue();
    if catalogue.fields.len() != 1
        || catalogue.fields[0].ephemeris.is_some()
        || catalogue.windows.len() != 1
    {
        return Err(msv4_input_refusal(
            "MSv4 simanalyze requires one fixed field and one spectral window (#1055)",
        ));
    }
    if catalogue.antennas.len() < 2 || catalogue.antennas[0].name.contains("TP") {
        return Err(msv4_input_refusal(
            "MSv4 simanalyze requires interferometric visibilities (#1055)",
        ));
    }
    let channels = i32::try_from(catalogue.partitions[0].frequencies_hz.len()).map_err(failure)?;
    drop(stored);
    verify_directory(path, &directory)?;
    let (maximum_uv_m, _) = uv_geometry(path, resources)?;
    verify_directory(path, &directory)?;
    if maximum_uv_m <= 0.0 {
        return Err(msv4_input_refusal(
            "MSv4 simanalyze needs positive u or v in the interferometric data (#1055)",
        ));
    }
    Ok((
        Msv4ImagingInput {
            channels,
            directory,
        },
        maximum_uv_m,
    ))
}

pub(super) fn uv_geometry(
    path: &Path,
    resources: SessionResources,
) -> Result<(f64, bool), SimobserveError> {
    casa_imaging_runtime::charge_process_caches(resources.host(), resources.policy())
        .map_err(failure)?;
    let mut maximum = 0.0_f64;
    let mut nonzero = false;
    visit_simulation_uvw(path, &resources, &mut |[u, v, w]| {
        maximum = maximum.max(u).max(v);
        nonzero |= [u, v, w].into_iter().any(|value| value != 0.0);
        Ok(())
    })?;
    Ok((maximum, nonzero))
}

fn msv4_input_refusal(reason: &'static str) -> SimobserveError {
    SimobserveError::Parameter {
        name: "vis",
        reason,
    }
}

pub(super) fn concat_weights(inputs: &[PathBuf]) -> Result<Vec<f64>, SimobserveError> {
    let mut weights = Vec::with_capacity(inputs.len());
    let mut reference = None;
    for path in inputs {
        let ms = MeasurementSet::open(path).map_err(failure)?;
        let antennas = ms.antenna().map_err(failure)?;
        let diameter = antennas.dish_diameter(0).map_err(failure)?;
        if ms.spectral_window().map_err(failure)?.row_count() != 1 {
            return Err(failure(
                "concat weights require one spectral window per MS; concatenate manually",
            ));
        }
        for row in 0..antennas.row_count() {
            if antennas.dish_diameter(row).map_err(failure)? != diameter {
                return Err(failure(
                    "concat weights require one antenna diameter per MS; concatenate manually",
                ));
            }
        }
        let interval = ms
            .main_table()
            .column_accessor("INTERVAL")
            .map_err(failure)?;
        let ScalarValue::Float64(integration) = interval.scalar_cell(0).map_err(failure)? else {
            return Err(failure("invalid MS integration interval"));
        };
        let integration = *integration;
        for row in 0..ms.main_table().row_count() {
            if interval.scalar_cell(row).map_err(failure)? != &ScalarValue::Float64(integration) {
                return Err(failure(
                    "concat weights require constant integration time; concatenate manually",
                ));
            }
        }
        let (first_diameter, first_integration) = *reference.get_or_insert((diameter, integration));
        if integration != first_integration {
            return Err(failure(
                "concat weights require matching integration times; concatenate manually",
            ));
        }
        weights.push((diameter / first_diameter).powi(2));
    }
    Ok(weights)
}
