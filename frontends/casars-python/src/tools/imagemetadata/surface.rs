// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 `imagemetadata` signatures.

use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    Method {
        mutating: true,
        ..method(
            "add",
            &[
                param("key", K::Text, D::Text("")),
                param("value", K::Any, D::Empty),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    method("close", &[], R::Bool, S::Implemented),
    method("done", &[], R::Bool, S::Implemented),
    method(
        "get",
        &[param("key", K::Text, D::Text(""))],
        R::Any,
        S::Implemented,
    ),
    method(
        "list",
        &[param("verbose", K::Bool, D::Bool(true))],
        R::Record,
        S::Implemented,
    ),
    method(
        "open",
        &[param("infile", K::Text, D::Required)],
        R::Bool,
        S::Implemented,
    ),
    Method {
        mutating: true,
        ..method(
            "remove",
            &[
                param("key", K::Text, D::Text("")),
                param("value", K::Any, D::Empty),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "set",
            &[
                param("key", K::Text, D::Text("")),
                param("value", K::Any, D::Empty),
            ],
            R::Bool,
            S::Implemented,
        )
    },
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "imagemetadata",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "close", "done"],
};
