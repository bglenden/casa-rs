// SPDX-License-Identifier: LGPL-3.0-or-later
//! Wave 2 MeasurementSet and flagging task adapters and shared contract.

pub mod asdmsummary;
pub mod conjugatevis;
pub mod contract;
pub mod cvel2;
pub mod defintent;
pub mod fixplanets;
pub mod fixvis;
pub mod flagcmd;
pub mod importfitsidi;
pub mod importuvfits;
pub mod listfits;
pub mod listhistory;
pub mod listsdm;
pub mod listvis;
pub mod msuvbin;
pub mod msuvbinflag;
pub mod phaseshift;
pub mod plotants;
pub mod uvcontsub;
pub mod vishead;
pub mod visstat;

pub use contract::{
    MS_WAVE2_TASK_PROTOCOL_NAME, MS_WAVE2_TASK_PROTOCOL_VERSION, MsWave2Outcome, MsWave2Parameters,
    MsWave2TaskRequest, MsWave2TaskResult, ms_wave2_front_end, ms_wave2_task_schema_bundle,
};
