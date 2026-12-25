// SPDX-License-Identifier: LGPL-3.0-or-later
//! Feature-gated image-analysis task adapters, contracts, and CASA return
//! projections shared between the CLI frontend and Python bindings.

mod casa_return;
mod exportfits;
mod feather;
mod front_end;
mod imbaseline;
mod imcollapse;
mod imcontsub;
mod imdev;
pub mod imexplore;
mod imfit;
mod imhistory;
mod immath;
mod immoments;
mod impbcor;
mod importfits;
mod impv;
mod imrebin;
mod imreframe;
mod imregrid;
mod imsmooth;
mod imsubimage;
mod imtrans;
mod imval;
mod makemask;
mod rmfit;
mod specfit;
mod specflux;
mod specsmooth;
mod spxfit;
mod task_contract;
mod task_parse;

pub use casa_return::{
    ImheadGetError, imhead_get_value, imhead_list_record, imhead_summary_record,
    imstat_planes_record, imstat_record,
};
pub use task_contract::{
    IMAGE_ANALYSIS_TASK_PROTOCOL_NAME, IMAGE_ANALYSIS_TASK_PROTOCOL_VERSION,
    ImageAnalysisTaskRequest, ImageAnalysisTaskResult, ImageTaskOutcome, ImageTaskParameters,
    ImpbcorTaskRequest, ImpvTaskRequest, ImregridTaskOutcome, ImregridTaskRequest,
    ImregridTaskTemplate, ImtransTaskOutcome, ImtransTaskRequest, PbcorTaskBeam, PbcorTaskRegion,
    PvTaskAmount, image_analysis_protocol_descriptor, image_analysis_task_schema_bundle,
};

const IMEXPLORE_SURFACES: [&str; 2] = ["imhead", "imstat"];
pub(crate) const TASKS: crate::TaskFamily = crate::TaskFamily {
    contract: image_analysis_task_schema_bundle,
    handlers: &[
        ("immoments", immoments::run),
        ("impv", impv::run),
        ("imsubimage", imsubimage::run),
        ("imtrans", imtrans::run),
        ("immath", immath::run),
        ("impbcor", impbcor::run),
        ("imregrid", imregrid::run),
        ("feather", feather::run),
        ("exportfits", exportfits::run),
        ("importfits", importfits::run),
        ("makemask", makemask::run),
        ("imfit", imfit::run),
        ("imcontsub", imcontsub::run),
        ("imcollapse", imcollapse::run),
        ("imsmooth", imsmooth::run),
        ("imval", imval::run),
        ("imrebin", imrebin::run),
        ("imreframe", imreframe::run),
        ("imhistory", imhistory::run),
        ("specflux", specflux::run),
        ("specfit", specfit::run),
        ("specsmooth", specsmooth::run),
        ("spxfit", spxfit::run),
        ("rmfit", rmfit::run),
        ("imdev", imdev::run),
        ("imbaseline", imbaseline::run),
    ],
};

/// Build a front end for a registered single-surface image binary.
pub fn image_task_front_end(
    program: &str,
) -> Result<crate::TaskFrontEnd<crate::TaskHandler>, String> {
    TASKS.front_end(program)
}
