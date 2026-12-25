// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 `imagemetadata` signatures.

use crate::tools::surface::{
    Argument::{Bool, Empty, Required, Text},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method(
        "add",
        &[("key", Text("")), ("value", Empty(K::Any))],
        R::Bool,
    )
    .mutating(),
    method("close", &[], R::Bool),
    method("done", &[], R::Bool),
    method("get", &[("key", Text(""))], R::Any),
    method("list", &[("verbose", Bool(true))], R::Record),
    method("open", &[("infile", Required(K::Text))], R::Bool),
    method(
        "remove",
        &[("key", Text("")), ("value", Empty(K::Any))],
        R::Bool,
    )
    .mutating(),
    method(
        "set",
        &[("key", Text("")), ("value", Empty(K::Any))],
        R::Bool,
    )
    .mutating(),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "imagemetadata",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "close", "done"],
};
