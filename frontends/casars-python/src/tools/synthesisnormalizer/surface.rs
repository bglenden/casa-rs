// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesisnormalizer signatures.
use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    Method {
        mutating: true,
        ..method("dividemodelbyweight", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("dividepsfbyweight", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method(
            "divideresidualbyweight",
            &[param("singledish", K::Bool, D::Bool(false))],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method("divideweightbysumwt", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("done", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("gatherpsfweight", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("gatherresidual", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("gatherweightdensity", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("getimstore", &[], R::Any, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("makepsfbeamset", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("multiplymodelbyweight", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("normalizeprimarybeam", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("scattermodel", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("scatterweightdensity", &[], R::Text, S::Implemented)
    },
    Method {
        mutating: true,
        ..method(
            "setimstore",
            &[param("imstore", K::Any, D::None)],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "setupnormalizer",
            &[param("normpars", K::Record, D::EmptyRecord)],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method("unlockimages", &[], R::Bool, S::Implemented)
    },
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesisnormalizer",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
