// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 iterbotsink signatures.
use crate::tools::surface::{
    Argument::{Bool, EmptyRecord, Int},
    Method, Returns as R, Status, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method("changestopflag", &[("stopflag", Bool(false))], R::Bool).mutating(),
    method(
        "cleanComplete",
        &[
            ("lastcyclecheck", Bool(false)),
            ("reachedMajorLimit", Bool(false)),
        ],
        R::Int,
    )
    .mutating(),
    method("done", &[], R::Bool).mutating(),
    method("endmajorcycle", &[], R::Bool).mutating(),
    method("getiterationdetails", &[], R::Record).mutating(),
    method("getiterationsummary", &[], R::Record).mutating(),
    method("getminorcyclecontrols", &[], R::Record).mutating(),
    method(
        "mergeexecrecord",
        &[("execrecord", EmptyRecord), ("immod", Int(0))],
        R::Bool,
    )
    .mutating(),
    method(
        "mergeinitrecord",
        &[("initrecord", EmptyRecord), ("immod", Int(0))],
        R::Bool,
    )
    .mutating(),
    method("pauseforinteraction", &[], R::Record)
        .status(Status::Partial)
        .mutating(),
    method("resetminorcycleinfo", &[], R::Bool).mutating(),
    method("setupiteration", &[("iterpars", EmptyRecord)], R::Record).mutating(),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "iterbotsink",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
