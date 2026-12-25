// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 `linearmosaic` signatures.

use crate::tools::surface::{
    Argument::{Empty, Float, Int, Text},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method(
        "defineoutputimage",
        &[
            ("nx", Int(128)),
            ("ny", Int(-1)),
            ("cellx", Empty(K::Any)),
            ("celly", Empty(K::Any)),
            ("imagecenter", Empty(K::Any)),
            ("outputimage", Text("")),
            ("outputweight", Text("")),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "makemosaic",
        &[
            ("images", Empty(K::Any)),
            ("weightimages", Empty(K::Any)),
            ("imageweighttype", Int(1)),
            ("weighttype", Int(1)),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "saultweightimage",
        &[("outputimage", Text("")), ("fracpeak", Float(0.1))],
        R::Bool,
    )
    .mutating(),
    method("setlinmostype", &[("linmostype", Text("optimal"))], R::Bool).mutating(),
    method(
        "setoutputimage",
        &[
            ("outputimage", Text("")),
            ("outputweight", Text("")),
            ("imageweighttype", Int(1)),
            ("weighttype", Int(1)),
        ],
        R::Bool,
    )
    .mutating(),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "linearmosaic",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &[],
};
