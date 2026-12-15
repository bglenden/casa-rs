// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesis mask signatures.
use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    method("done", &[], R::Bool, S::Implemented),
    Method {
        mutating: true,
        ..method(
            "pruneregions",
            &[
                param("inmaskname", K::Text, D::Text("")),
                param("prunesize", K::Float, D::Float(0.0)),
                param("chanflag", K::Any, D::Empty),
                param("outmaskname", K::Text, D::Text("")),
            ],
            R::Record,
            S::Implemented,
        )
    },
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesismaskhandler",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
