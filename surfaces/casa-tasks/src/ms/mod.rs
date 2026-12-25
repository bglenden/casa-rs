// SPDX-License-Identifier: LGPL-3.0-or-later
//! Feature-gated MeasurementSet task adapters, schemas, and front ends.

pub mod casa_return;
pub mod concat;
pub mod flagmanager;
pub(crate) mod history;
pub(crate) mod importasdm;
pub mod listobs;
pub mod msconvert;
pub mod msexplore;
pub mod task_contract;
pub(crate) mod wave2;

pub use casa_return::*;
pub use concat::{concat_front_end, concat_task_schema_bundle};
pub use task_contract::{
    FlagDataTaskRequest, FlagManagerMutationResult, FlagManagerTaskRequest, FlagManagerTaskResult,
    MsTransformTaskRequest, flagdata_task_schema_bundle, flagmanager_task_schema_bundle,
    mstransform_task_schema_bundle,
};
pub use wave2::{
    MS_WAVE2_TASK_PROTOCOL_NAME, MS_WAVE2_TASK_PROTOCOL_VERSION, MsWave2Outcome, MsWave2Parameters,
    MsWave2TaskRequest, MsWave2TaskResult, ms_wave2_front_end, ms_wave2_task_schema_bundle,
};
