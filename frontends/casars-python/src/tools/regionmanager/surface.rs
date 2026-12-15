// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 `regionmanager` signatures.

use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    method(
        "absreltype",
        &[param("absrelvalue", K::Int, D::Int(0))],
        R::Text,
        S::Implemented,
    ),
    method(
        "box",
        &[
            param("blc", K::Floats, D::Floats(&[0.0])),
            param("trc", K::Floats, D::Floats(&[-1.0])),
            param("inc", K::Floats, D::Floats(&[1.0])),
            param("absrel", K::Text, D::Text("abs")),
            param("frac", K::Bool, D::Bool(false)),
            param("comment", K::Text, D::Text("")),
        ],
        R::Record,
        S::Implemented,
    ),
    method(
        "complement",
        &[
            param("region", K::Any, D::Empty),
            param("comment", K::Text, D::Text("")),
        ],
        R::Record,
        S::Implemented,
    ),
    method(
        "concatenation",
        &[
            param("box", K::Any, D::Empty),
            param("regions", K::Any, D::Empty),
            param("comment", K::Text, D::Text("")),
        ],
        R::Record,
        S::Implemented,
    ),
    Method {
        mutating: true,
        ..method(
            "deletefromtable",
            &[
                param("tablename", K::Text, D::Text("")),
                param("regionname", K::Text, D::Text("")),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    method(
        "difference",
        &[
            param("region1", K::Record, D::EmptyRecord),
            param("region2", K::Record, D::EmptyRecord),
            param("comment", K::Text, D::Text("")),
        ],
        R::Record,
        S::Implemented,
    ),
    method("done", &[], R::Bool, S::Implemented),
    method(
        "frombcs",
        &[
            param("csys", K::Record, D::EmptyRecord),
            param("shape", K::Ints, D::Ints(&[0])),
            param("box", K::Text, D::Text("")),
            param("chans", K::Text, D::Text("")),
            param("stokes", K::Text, D::Text("")),
            param("stokescontrol", K::Text, D::Text("a")),
            param("region", K::Any, D::Empty),
        ],
        R::Record,
        S::Implemented,
    ),
    method(
        "fromfiletorecord",
        &[
            param("filename", K::Text, D::Text("")),
            param("verbose", K::Bool, D::Bool(true)),
            param("regionname", K::Text, D::Text("")),
        ],
        R::Record,
        S::Implemented,
    ),
    Method {
        mutating: true,
        ..method(
            "fromrecordtotable",
            &[
                param("tablename", K::Text, D::Text("")),
                param("regionname", K::Any, D::Empty),
                param("regionrec", K::Record, D::EmptyRecord),
                param("asmask", K::Bool, D::Bool(false)),
                param("verbose", K::Bool, D::Bool(true)),
            ],
            R::Text,
            S::Implemented,
        )
    },
    method(
        "fromtabletorecord",
        &[
            param("tablename", K::Text, D::Text("")),
            param("regionname", K::Any, D::Empty),
            param("verbose", K::Bool, D::Bool(true)),
        ],
        R::Record,
        S::Implemented,
    ),
    method(
        "fromtext",
        &[
            param("text", K::Text, D::Text("")),
            param("shape", K::Ints, D::Ints(&[1])),
            param("csys", K::Record, D::EmptyRecord),
        ],
        R::Record,
        S::Implemented,
    ),
    method(
        "fromtextfile",
        &[
            param("filename", K::Text, D::Text("")),
            param("shape", K::Ints, D::Ints(&[0])),
            param("csys", K::Record, D::EmptyRecord),
        ],
        R::Record,
        S::Implemented,
    ),
    method(
        "intersection",
        &[
            param("regions", K::Any, D::Empty),
            param("comment", K::Text, D::Text("")),
        ],
        R::Record,
        S::Implemented,
    ),
    method(
        "ispixelregion",
        &[param("region", K::Record, D::EmptyRecord)],
        R::Bool,
        S::Implemented,
    ),
    method(
        "isworldregion",
        &[param("region", K::Record, D::EmptyRecord)],
        R::Bool,
        S::Implemented,
    ),
    method(
        "makeunion",
        &[
            param("regions", K::Any, D::Empty),
            param("comment", K::Text, D::Text("")),
        ],
        R::Record,
        S::Implemented,
    ),
    method(
        "namesintable",
        &[param("tablename", K::Text, D::Text(""))],
        R::Texts,
        S::Implemented,
    ),
    method(
        "selectedchannels",
        &[
            param("specification", K::Text, D::Text("")),
            param("shape", K::Ints, D::Ints(&[0])),
        ],
        R::Any,
        S::Implemented,
    ),
    Method {
        mutating: true,
        ..method(
            "setcoordinates",
            &[param("csys", K::Record, D::EmptyRecord)],
            R::Bool,
            S::Implemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "tofile",
            &[
                param("filename", K::Text, D::Text("")),
                param("region", K::Record, D::EmptyRecord),
            ],
            R::Bool,
            S::Implemented,
        )
    },
    method(
        "wbox",
        &[
            param("blc", K::Any, D::Empty),
            param("trc", K::Any, D::Empty),
            param("pixelaxes", K::Ints, D::Ints(&[-1])),
            param("csys", K::Record, D::EmptyRecord),
            param("absrel", K::Text, D::Text("abs")),
            param("comment", K::Text, D::Text("")),
        ],
        R::Record,
        S::Implemented,
    ),
    method(
        "wpolygon",
        &[
            param("x", K::Any, D::Empty),
            param("y", K::Any, D::Empty),
            param("pixelaxes", K::Ints, D::Ints(&[-1])),
            param("csys", K::Record, D::EmptyRecord),
            param("absrel", K::Text, D::Text("abs")),
            param("comment", K::Text, D::Text("")),
        ],
        R::Record,
        S::Implemented,
    ),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "regionmanager",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
