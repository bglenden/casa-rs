// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 iterbotsink signatures.
use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    Method {
        mutating: true,
        ..method(
            "changestopflag",
            &[param("stopflag", K::Bool, D::Bool(false))],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "cleanComplete",
            &[
                param("lastcyclecheck", K::Bool, D::Bool(false)),
                param("reachedMajorLimit", K::Bool, D::Bool(false)),
            ],
            R::Int,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method("done", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("endmajorcycle", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("getiterationdetails", &[], R::Record, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("getiterationsummary", &[], R::Record, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("getminorcyclecontrols", &[], R::Record, S::Implemented)
    },
    Method {
        mutating: true,
        ..method(
            "mergeexecrecord",
            &[
                param("execrecord", K::Record, D::EmptyRecord),
                param("immod", K::Int, D::Int(0)),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "mergeinitrecord",
            &[
                param("initrecord", K::Record, D::EmptyRecord),
                param("immod", K::Int, D::Int(0)),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method("pauseforinteraction", &[], R::Record, S::Partial)
    },
    Method {
        mutating: true,
        ..method("resetminorcycleinfo", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method(
            "setupiteration",
            &[param("iterpars", K::Record, D::EmptyRecord)],
            R::Record,
            S::Implemented,
        )
    },
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "iterbotsink",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
