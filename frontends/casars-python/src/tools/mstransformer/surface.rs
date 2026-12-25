// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 `mstransformer` signatures.

use crate::tools::surface::{
    Argument::{Empty, EmptyRecord},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method("config", &[("pars", EmptyRecord)], R::Any),
    method("done", &[], R::Any),
    method("mergespwtables", &[("filenames", Empty(K::Any))], R::Any),
    method("open", &[], R::Any),
    method("run", &[], R::Any),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "mstransformer",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &[],
};
