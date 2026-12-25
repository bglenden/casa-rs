// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared MSv2 and MSv4 creation workloads and memory checks.

use std::path::{Path, PathBuf};

use casa_ms::observation_io::creation::{
    CreationInput, CreationOptions, CreationPlan, Destination, LossKind, MemoryCharges, PaddingRows,
};
use casa_observation::{MergeTolerance, ObservationError};
use casa_simulation::synthetic::{
    Field, ObservationRequest, generate_unflagged, tutorial_vla_a_antennas,
};

use super::heap;

/// What the charges leave out: paths and messages.
pub(super) const ALLOWANCE: u64 = 64 << 10;

/// Every loss creating the fixture takes.
pub(super) const ACCEPT: [LossKind; 4] = [
    LossKind::Sigma,
    LossKind::Tables,
    LossKind::Columns,
    LossKind::Defaulted,
];

pub(super) fn options(batch_bytes: usize, memory_bytes: usize) -> CreationOptions {
    CreationOptions {
        copy_pointing: true,
        data_groups: None,
        accept: ACCEPT.to_vec(),
        batch_bytes,
        memory_bytes,
        padding: PaddingRows::Omitted,
        tolerance: MergeTolerance::default(),
        history: Vec::new(),
        creation_date: "2026-10-29T00:00:00".to_string(),
    }
}

/// A VLA-A track `name` of `integrations` ten-second integrations of
/// `channels` channels towards one field, `offset_s` after the first
/// input, so `POINTING` holds a row per antenna and integration; created
/// again with `CORRECTED_DATA` (from `DATA`) and `MODEL_DATA` (the initial
/// model) for three data groups.
pub(super) fn track(
    root: &Path,
    name: &str,
    (offset_s, integrations, channels): (f64, usize, usize),
) -> PathBuf {
    let synthetic = root.join(format!("synthetic-{name}.ms"));
    let mut request = ObservationRequest::vla_ppdisk(
        root.join("unused.fits"),
        &synthetic,
        tutorial_vla_a_antennas(),
    );
    request.start_time_mjd_seconds += offset_s;
    request.duration_seconds = 10.0 * integrations as f64;
    request.integration_seconds = 10.0;
    request.predict_model = false;
    request.spectral_windows[0].channel_count = channels;
    request.spectral_windows[0].channel_width_hz = 1.0e6;
    request.fields = vec![Field {
        name: request.field_name.clone(),
        phase_center_rad: request.phase_center_rad,
    }];
    generate_unflagged(&request).expect("synthesise the MS");
    let three = root.join(format!("{name}.ms"));
    let groups = ["base", "corrected", "model"].map(String::from).to_vec();
    CreationPlan::new(
        &[CreationInput::new(&synthetic)],
        &CreationOptions {
            data_groups: Some(groups),
            ..options(1 << 24, 1 << 30)
        },
        Destination::New(three.clone()),
    )
    .and_then(CreationPlan::write)
    .expect("three data groups");
    std::fs::remove_dir_all(&synthetic).expect("remove the synthetic MS");
    three
}

/// The plan over `inputs` at `destination`.
pub(super) fn plan(
    inputs: &[CreationInput],
    destination: &Path,
    options: &CreationOptions,
) -> Result<CreationPlan, ObservationError> {
    CreationPlan::new(inputs, options, Destination::New(destination.to_path_buf()))
}

/// Make and write the plan over `inputs` at `destination`, asserting that
/// each holds at most its charge; the charges.
pub(super) fn holds_its_charges(
    inputs: &[CreationInput],
    destination: &Path,
    options: &CreationOptions,
) -> MemoryCharges {
    let (made, planning, before) = heap::measure(|| plan(inputs, destination, options));
    let kept = heap::live().saturating_sub(before);
    let made = made.expect("the plan within its budget");
    let charges = made.charges();
    assert!(
        kept <= charges.kept as u64 + ALLOWANCE,
        "the plan keeps {kept} bytes, beyond its {} charged",
        charges.kept
    );
    let (written, writing, _) = heap::measure(|| made.write());
    let rows = written.expect("written within its budget").rows;
    eprintln!(
        "{rows} rows, batch {} and budget {}: kept {kept} of {}, planning peak {planning} of \
         {}, writing peak {writing} of {} (writer {}, batch {}), least {}",
        options.batch_bytes,
        options.memory_bytes,
        charges.kept,
        charges.planning,
        charges.writing,
        charges.writer,
        charges.batch,
        charges.least
    );
    assert!(
        planning <= charges.planning as u64 + ALLOWANCE,
        "making the plan held {planning} bytes, beyond its {} charged",
        charges.planning
    );
    assert!(
        writing <= charges.writing as u64 + ALLOWANCE,
        "writing held {writing} bytes, beyond its {} charged",
        charges.writing
    );
    assert!(
        charges.kept + charges.writing <= options.memory_bytes
            && charges.planning <= options.memory_bytes
    );
    std::fs::remove_dir_all(destination).expect("remove the output");
    charges
}
