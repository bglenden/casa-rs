// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 `imagepol` signatures.

use crate::tools::surface::{
    Argument::{Bool, EmptyRecord, Float, Floats, Int, Required, Text},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method("close", &[], R::Bool),
    method(
        "complexfraclinpol",
        &[("outfile", Required(K::Text))],
        R::Bool,
    )
    .mutating(),
    method("complexlinpol", &[("outfile", Required(K::Text))], R::Bool).mutating(),
    method(
        "depolratio",
        &[
            ("infile", Required(K::Text)),
            ("debias", Bool(false)),
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
        ],
        R::Any,
    ),
    method("done", &[], R::Bool),
    method(
        "fourierrotationmeasure",
        &[
            ("complex", Text("")),
            ("amp", Text("")),
            ("pa", Text("")),
            ("real", Text("")),
            ("imag", Text("")),
            ("zerolag0", Bool(false)),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "fraclinpol",
        &[
            ("debias", Bool(false)),
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
        ],
        R::Any,
    ),
    method(
        "fractotpol",
        &[
            ("debias", Bool(false)),
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
        ],
        R::Any,
    ),
    method(
        "imagepoltestimage",
        &[
            ("outfile", Text("imagepol.iquv")),
            ("rm", Floats(&[0.0])),
            ("pa0", Float(0.0)),
            ("sigma", Float(0.01)),
            ("nx", Int(32)),
            ("ny", Int(32)),
            ("nf", Int(32)),
            ("f0", Float(1400000000.0)),
            ("bw", Float(128000000.0)),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "linpolint",
        &[
            ("debias", Bool(false)),
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
            ("region", Text("")),
            ("mask", Text("")),
            ("stretch", Bool(false)),
        ],
        R::Any,
    ),
    method(
        "linpolposang",
        &[
            ("outfile", Text("")),
            ("region", Text("")),
            ("mask", Text("")),
            ("stretch", Bool(false)),
        ],
        R::Any,
    ),
    method(
        "makecomplex",
        &[
            ("complex", Required(K::Text)),
            ("real", Text("")),
            ("imag", Text("")),
            ("amp", Text("")),
            ("phase", Text("")),
        ],
        R::Bool,
    )
    .mutating(),
    method("open", &[("image", EmptyRecord)], R::Bool),
    method(
        "pol",
        &[
            ("which", Required(K::Text)),
            ("debias", Bool(false)),
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
        ],
        R::Any,
    ),
    method(
        "rotationmeasure",
        &[
            ("rm", Text("")),
            ("rmerr", Text("")),
            ("pa0", Text("")),
            ("pa0err", Text("")),
            ("nturns", Text("")),
            ("chisq", Text("")),
            ("sigma", Float(-1.0)),
            ("rmfg", Float(0.0)),
            ("rmmax", Float(0.0)),
            ("maxpaerr", Float(1e30)),
            ("plotter", Text("")),
            ("nx", Int(5)),
            ("ny", Int(5)),
        ],
        R::Bool,
    )
    .mutating(),
    method("sigma", &[("clip", Float(10.0))], R::Float),
    method(
        "sigmadepolratio",
        &[
            ("infile", Required(K::Text)),
            ("debias", Bool(false)),
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
        ],
        R::Any,
    ),
    method(
        "sigmafraclinpol",
        &[
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
        ],
        R::Any,
    ),
    method(
        "sigmafractotpol",
        &[
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
        ],
        R::Any,
    ),
    method(
        "sigmalinpolint",
        &[
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
        ],
        R::Float,
    ),
    method(
        "sigmalinpolposang",
        &[
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
        ],
        R::Any,
    ),
    method(
        "sigmastokes",
        &[("which", Required(K::Text)), ("clip", Float(10.0))],
        R::Float,
    ),
    method("sigmastokesi", &[("clip", Float(10.0))], R::Float),
    method("sigmastokesq", &[("clip", Float(10.0))], R::Float),
    method("sigmastokesu", &[("clip", Float(10.0))], R::Float),
    method("sigmastokesv", &[("clip", Float(10.0))], R::Float),
    method(
        "sigmatotpolint",
        &[("clip", Float(10.0)), ("sigma", Float(-1.0))],
        R::Float,
    ),
    method(
        "stokes",
        &[("which", Required(K::Text)), ("outfile", Text(""))],
        R::Any,
    ),
    method("stokesi", &[("outfile", Text(""))], R::Any),
    method("stokesq", &[("outfile", Text(""))], R::Any),
    method("stokesu", &[("outfile", Text(""))], R::Any),
    method("stokesv", &[("outfile", Text(""))], R::Any),
    method("summary", &[], R::Any),
    method(
        "totpolint",
        &[
            ("debias", Bool(false)),
            ("clip", Float(10.0)),
            ("sigma", Float(-1.0)),
            ("outfile", Text("")),
            ("region", Text("")),
            ("mask", Text("")),
            ("stretch", Bool(false)),
        ],
        R::Any,
    ),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "imagepol",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "close", "done"],
};
