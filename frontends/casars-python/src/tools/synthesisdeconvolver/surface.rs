// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesisdeconvolver signatures.
use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    Method {
        mutating: true,
        ..method("checkrestoringbeam", &[], R::Bool, S::Partial)
    },
    Method {
        mutating: true,
        ..method("done", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method(
            "estimatememory",
            &[param("imsize", K::Ints, D::Ints(&[]))],
            R::Int,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method(
            "executeminorcycle",
            &[param("iterbotrecord", K::Record, D::EmptyRecord)],
            R::Record,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method("initminorcycle", &[], R::Record, S::Partial)
    },
    Method {
        mutating: true,
        ..method(
            "interactivegui",
            &[param("iterbotrecord", K::Record, D::EmptyRecord)],
            R::Record,
            S::NotYetImplemented,
        )
    },
    Method {
        mutating: true,
        ..method("pbcor", &[], R::Bool, S::Partial)
    },
    Method {
        mutating: true,
        ..method("restore", &[], R::Bool, S::Partial)
    },
    Method {
        mutating: true,
        ..method(
            "setupdeconvolution",
            &[param("decpars", K::Record, D::EmptyRecord)],
            R::Bool,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method("setupmask", &[], R::Bool, S::Partial)
    },
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesisdeconvolver",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
