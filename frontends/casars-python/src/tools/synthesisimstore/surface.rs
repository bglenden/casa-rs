// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesisimstore signatures.
use crate::tools::surface::{Method, Returns as R, Status as S, ToolSurface, method};

const METHODS: &[Method] = &[Method {
    mutating: true,
    ..method("done", &[], R::Bool, S::Implemented)
}];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesisimstore",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
