// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 `mstransformer` signatures.

use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    method(
        "config",
        &[param("pars", K::Record, D::EmptyRecord)],
        R::Any,
        S::Implemented,
    ),
    method("done", &[], R::Any, S::Implemented),
    method(
        "mergespwtables",
        &[param("filenames", K::Any, D::Empty)],
        R::Any,
        S::Implemented,
    ),
    method("open", &[], R::Any, S::Implemented),
    method("run", &[], R::Any, S::Implemented),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "mstransformer",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &[],
};
