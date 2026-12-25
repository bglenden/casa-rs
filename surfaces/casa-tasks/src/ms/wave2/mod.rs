// SPDX-License-Identifier: LGPL-3.0-or-later
//! Wave 2 MeasurementSet and flagging task adapters and shared contract.

mod asdmsummary;
mod conjugatevis;
mod contract;
mod cvel2;
mod defintent;
mod fixplanets;
mod fixvis;
mod flagcmd;
mod importfitsidi;
mod importuvfits;
mod listfits;
mod listhistory;
mod listsdm;
mod listvis;
mod msuvbin;
mod msuvbinflag;
mod phaseshift;
mod plotants;
mod uvcontsub;
mod vishead;
mod visstat;

pub use contract::{
    MS_WAVE2_TASK_PROTOCOL_NAME, MS_WAVE2_TASK_PROTOCOL_VERSION, MsWave2Outcome, MsWave2Parameters,
    MsWave2TaskRequest, MsWave2TaskResult, ms_wave2_task_schema_bundle,
};

pub(crate) const TASKS: crate::TaskFamily = crate::TaskFamily {
    contract: ms_wave2_task_schema_bundle,
    handlers: &[
        ("uvcontsub", uvcontsub::run),
        ("phaseshift", phaseshift::run),
        ("fixvis", fixvis::run),
        ("fixplanets", fixplanets::run),
        ("cvel2", cvel2::run),
        ("conjugatevis", conjugatevis::run),
        ("visstat", visstat::run),
        ("vishead", vishead::run),
        ("listvis", listvis::run),
        ("listhistory", listhistory::run),
        ("flagcmd", flagcmd::run),
        ("defintent", defintent::run),
        ("asdmsummary", asdmsummary::run),
        ("listsdm", listsdm::run),
        ("plotants", plotants::run),
        ("importuvfits", importuvfits::run),
        ("importfitsidi", importfitsidi::run),
        ("listfits", listfits::run),
        ("msuvbin", msuvbin::run),
        ("msuvbinflag", msuvbinflag::run),
    ],
};

/// Build a front end for a registered single-surface Wave 2 MeasurementSet binary.
pub fn ms_wave2_front_end(
    program: &str,
) -> Result<crate::TaskFrontEnd<crate::TaskHandler>, String> {
    TASKS.front_end(program)
}
