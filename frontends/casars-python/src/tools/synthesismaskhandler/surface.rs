// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesis mask signatures.
use crate::tools::surface::{
    Argument::{Empty, Float, Text},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method("done", &[], R::Bool),
    method(
        "pruneregions",
        &[
            ("inmaskname", Text("")),
            ("prunesize", Float(0.0)),
            ("chanflag", Empty(K::Any)),
            ("outmaskname", Text("")),
        ],
        R::Record,
    )
    .mutating(),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesismaskhandler",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
