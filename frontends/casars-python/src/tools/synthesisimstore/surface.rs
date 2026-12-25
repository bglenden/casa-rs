// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesisimstore signatures.
use crate::tools::surface::{Method, Returns as R, ToolSurface, method};

const METHODS: &[Method] = &[method("done", &[], R::Bool).mutating()];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesisimstore",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
