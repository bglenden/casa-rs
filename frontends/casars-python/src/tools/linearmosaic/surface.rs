// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 `linearmosaic` signatures.

use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    Method {
        mutating: true,
        ..method(
            "defineoutputimage",
            &[
                param("nx", K::Int, D::Int(128)),
                param("ny", K::Int, D::Int(-1)),
                param("cellx", K::Any, D::Empty),
                param("celly", K::Any, D::Empty),
                param("imagecenter", K::Any, D::Empty),
                param("outputimage", K::Text, D::Text("")),
                param("outputweight", K::Text, D::Text("")),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "makemosaic",
            &[
                param("images", K::Any, D::Empty),
                param("weightimages", K::Any, D::Empty),
                param("imageweighttype", K::Int, D::Int(1)),
                param("weighttype", K::Int, D::Int(1)),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "saultweightimage",
            &[
                param("outputimage", K::Text, D::Text("")),
                param("fracpeak", K::Float, D::Float(0.1)),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "setlinmostype",
            &[param("linmostype", K::Text, D::Text("optimal"))],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "setoutputimage",
            &[
                param("outputimage", K::Text, D::Text("")),
                param("outputweight", K::Text, D::Text("")),
                param("imageweighttype", K::Int, D::Int(1)),
                param("weighttype", K::Int, D::Int(1)),
            ],
            R::Bool,
            S::Implemented,
        )
    },
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "linearmosaic",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &[],
};
