// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesisnormalizer signatures.
use crate::tools::surface::{
    Argument::{Bool, EmptyRecord, Nullable},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method("dividemodelbyweight", &[], R::Bool).mutating(),
    method("dividepsfbyweight", &[], R::Bool).mutating(),
    method(
        "divideresidualbyweight",
        &[("singledish", Bool(false))],
        R::Bool,
    )
    .mutating(),
    method("divideweightbysumwt", &[], R::Bool).mutating(),
    method("done", &[], R::Bool).mutating(),
    method("gatherpsfweight", &[], R::Bool).mutating(),
    method("gatherresidual", &[], R::Bool).mutating(),
    method("gatherweightdensity", &[], R::Bool).mutating(),
    method("getimstore", &[], R::Any).mutating(),
    method("makepsfbeamset", &[], R::Bool).mutating(),
    method("multiplymodelbyweight", &[], R::Bool).mutating(),
    method("normalizeprimarybeam", &[], R::Bool).mutating(),
    method("scattermodel", &[], R::Bool).mutating(),
    method("scatterweightdensity", &[], R::Text).mutating(),
    method("setimstore", &[("imstore", Nullable(K::Any))], R::Bool).mutating(),
    method("setupnormalizer", &[("normpars", EmptyRecord)], R::Bool).mutating(),
    method("unlockimages", &[], R::Bool).mutating(),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesisnormalizer",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
