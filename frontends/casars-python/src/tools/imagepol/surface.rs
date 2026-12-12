// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 `imagepol` signatures.

use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    method("close", &[], R::Bool, S::Implemented),
    Method {
        mutating: true,
        ..method(
            "complexfraclinpol",
            &[param("outfile", K::Text, D::Required)],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "complexlinpol",
            &[param("outfile", K::Text, D::Required)],
            R::Bool,
            S::Implemented,
        )
    },
    method(
        "depolratio",
        &[
            param("infile", K::Text, D::Required),
            param("debias", K::Bool, D::Bool(false)),
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
        ],
        R::Any,
        S::Implemented,
    ),
    method("done", &[], R::Bool, S::Implemented),
    Method {
        mutating: true,
        ..method(
            "fourierrotationmeasure",
            &[
                param("complex", K::Text, D::Text("")),
                param("amp", K::Text, D::Text("")),
                param("pa", K::Text, D::Text("")),
                param("real", K::Text, D::Text("")),
                param("imag", K::Text, D::Text("")),
                param("zerolag0", K::Bool, D::Bool(false)),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    method(
        "fraclinpol",
        &[
            param("debias", K::Bool, D::Bool(false)),
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
        ],
        R::Any,
        S::Implemented,
    ),
    method(
        "fractotpol",
        &[
            param("debias", K::Bool, D::Bool(false)),
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
        ],
        R::Any,
        S::Implemented,
    ),
    Method {
        mutating: true,
        ..method(
            "imagepoltestimage",
            &[
                param("outfile", K::Text, D::Text("imagepol.iquv")),
                param("rm", K::Floats, D::Floats(&[0.0])),
                param("pa0", K::Float, D::Float(0.0)),
                param("sigma", K::Float, D::Float(0.01)),
                param("nx", K::Int, D::Int(32)),
                param("ny", K::Int, D::Int(32)),
                param("nf", K::Int, D::Int(32)),
                param("f0", K::Float, D::Float(1400000000.0)),
                param("bw", K::Float, D::Float(128000000.0)),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    method(
        "linpolint",
        &[
            param("debias", K::Bool, D::Bool(false)),
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
            param("region", K::Text, D::Text("")),
            param("mask", K::Text, D::Text("")),
            param("stretch", K::Bool, D::Bool(false)),
        ],
        R::Any,
        S::Implemented,
    ),
    method(
        "linpolposang",
        &[
            param("outfile", K::Text, D::Text("")),
            param("region", K::Text, D::Text("")),
            param("mask", K::Text, D::Text("")),
            param("stretch", K::Bool, D::Bool(false)),
        ],
        R::Any,
        S::Implemented,
    ),
    Method {
        mutating: true,
        ..method(
            "makecomplex",
            &[
                param("complex", K::Text, D::Required),
                param("real", K::Text, D::Text("")),
                param("imag", K::Text, D::Text("")),
                param("amp", K::Text, D::Text("")),
                param("phase", K::Text, D::Text("")),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    method(
        "open",
        &[param("image", K::Record, D::EmptyRecord)],
        R::Bool,
        S::Implemented,
    ),
    method(
        "pol",
        &[
            param("which", K::Text, D::Required),
            param("debias", K::Bool, D::Bool(false)),
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
        ],
        R::Any,
        S::Implemented,
    ),
    Method {
        mutating: true,
        ..method(
            "rotationmeasure",
            &[
                param("rm", K::Text, D::Text("")),
                param("rmerr", K::Text, D::Text("")),
                param("pa0", K::Text, D::Text("")),
                param("pa0err", K::Text, D::Text("")),
                param("nturns", K::Text, D::Text("")),
                param("chisq", K::Text, D::Text("")),
                param("sigma", K::Float, D::Float(-1.0)),
                param("rmfg", K::Float, D::Float(0.0)),
                param("rmmax", K::Float, D::Float(0.0)),
                param("maxpaerr", K::Float, D::Float(1e30)),
                param("plotter", K::Text, D::Text("")),
                param("nx", K::Int, D::Int(5)),
                param("ny", K::Int, D::Int(5)),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    method(
        "sigma",
        &[param("clip", K::Float, D::Float(10.0))],
        R::Float,
        S::Implemented,
    ),
    method(
        "sigmadepolratio",
        &[
            param("infile", K::Text, D::Required),
            param("debias", K::Bool, D::Bool(false)),
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
        ],
        R::Any,
        S::Implemented,
    ),
    method(
        "sigmafraclinpol",
        &[
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
        ],
        R::Any,
        S::Implemented,
    ),
    method(
        "sigmafractotpol",
        &[
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
        ],
        R::Any,
        S::Implemented,
    ),
    method(
        "sigmalinpolint",
        &[
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
        ],
        R::Float,
        S::Implemented,
    ),
    method(
        "sigmalinpolposang",
        &[
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
        ],
        R::Any,
        S::Implemented,
    ),
    method(
        "sigmastokes",
        &[
            param("which", K::Text, D::Required),
            param("clip", K::Float, D::Float(10.0)),
        ],
        R::Float,
        S::Implemented,
    ),
    method(
        "sigmastokesi",
        &[param("clip", K::Float, D::Float(10.0))],
        R::Float,
        S::Implemented,
    ),
    method(
        "sigmastokesq",
        &[param("clip", K::Float, D::Float(10.0))],
        R::Float,
        S::Implemented,
    ),
    method(
        "sigmastokesu",
        &[param("clip", K::Float, D::Float(10.0))],
        R::Float,
        S::Implemented,
    ),
    method(
        "sigmastokesv",
        &[param("clip", K::Float, D::Float(10.0))],
        R::Float,
        S::Implemented,
    ),
    method(
        "sigmatotpolint",
        &[
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
        ],
        R::Float,
        S::Implemented,
    ),
    method(
        "stokes",
        &[
            param("which", K::Text, D::Required),
            param("outfile", K::Text, D::Text("")),
        ],
        R::Any,
        S::Implemented,
    ),
    method(
        "stokesi",
        &[param("outfile", K::Text, D::Text(""))],
        R::Any,
        S::Implemented,
    ),
    method(
        "stokesq",
        &[param("outfile", K::Text, D::Text(""))],
        R::Any,
        S::Implemented,
    ),
    method(
        "stokesu",
        &[param("outfile", K::Text, D::Text(""))],
        R::Any,
        S::Implemented,
    ),
    method(
        "stokesv",
        &[param("outfile", K::Text, D::Text(""))],
        R::Any,
        S::Implemented,
    ),
    method("summary", &[], R::Any, S::Implemented),
    method(
        "totpolint",
        &[
            param("debias", K::Bool, D::Bool(false)),
            param("clip", K::Float, D::Float(10.0)),
            param("sigma", K::Float, D::Float(-1.0)),
            param("outfile", K::Text, D::Text("")),
            param("region", K::Text, D::Text("")),
            param("mask", K::Text, D::Text("")),
            param("stretch", K::Bool, D::Bool(false)),
        ],
        R::Any,
        S::Implemented,
    ),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "imagepol",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "close", "done"],
};
