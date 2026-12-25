// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 `regionmanager` signatures.

use crate::tools::surface::{
    Argument::{Bool, Empty, EmptyRecord, Floats, Int, Ints, Text},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method("absreltype", &[("absrelvalue", Int(0))], R::Text),
    method(
        "box",
        &[
            ("blc", Floats(&[0.0])),
            ("trc", Floats(&[-1.0])),
            ("inc", Floats(&[1.0])),
            ("absrel", Text("abs")),
            ("frac", Bool(false)),
            ("comment", Text("")),
        ],
        R::Record,
    ),
    method(
        "complement",
        &[("region", Empty(K::Any)), ("comment", Text(""))],
        R::Record,
    ),
    method(
        "concatenation",
        &[
            ("box", Empty(K::Any)),
            ("regions", Empty(K::Any)),
            ("comment", Text("")),
        ],
        R::Record,
    ),
    method(
        "deletefromtable",
        &[("tablename", Text("")), ("regionname", Text(""))],
        R::Bool,
    )
    .mutating(),
    method(
        "difference",
        &[
            ("region1", EmptyRecord),
            ("region2", EmptyRecord),
            ("comment", Text("")),
        ],
        R::Record,
    ),
    method("done", &[], R::Bool),
    method(
        "frombcs",
        &[
            ("csys", EmptyRecord),
            ("shape", Ints(&[0])),
            ("box", Text("")),
            ("chans", Text("")),
            ("stokes", Text("")),
            ("stokescontrol", Text("a")),
            ("region", Empty(K::Any)),
        ],
        R::Record,
    ),
    method(
        "fromfiletorecord",
        &[
            ("filename", Text("")),
            ("verbose", Bool(true)),
            ("regionname", Text("")),
        ],
        R::Record,
    ),
    method(
        "fromrecordtotable",
        &[
            ("tablename", Text("")),
            ("regionname", Empty(K::Any)),
            ("regionrec", EmptyRecord),
            ("asmask", Bool(false)),
            ("verbose", Bool(true)),
        ],
        R::Text,
    )
    .mutating(),
    method(
        "fromtabletorecord",
        &[
            ("tablename", Text("")),
            ("regionname", Empty(K::Any)),
            ("verbose", Bool(true)),
        ],
        R::Record,
    ),
    method(
        "fromtext",
        &[
            ("text", Text("")),
            ("shape", Ints(&[1])),
            ("csys", EmptyRecord),
        ],
        R::Record,
    ),
    method(
        "fromtextfile",
        &[
            ("filename", Text("")),
            ("shape", Ints(&[0])),
            ("csys", EmptyRecord),
        ],
        R::Record,
    ),
    method(
        "intersection",
        &[("regions", Empty(K::Any)), ("comment", Text(""))],
        R::Record,
    ),
    method("ispixelregion", &[("region", EmptyRecord)], R::Bool),
    method("isworldregion", &[("region", EmptyRecord)], R::Bool),
    method(
        "makeunion",
        &[("regions", Empty(K::Any)), ("comment", Text(""))],
        R::Record,
    ),
    method("namesintable", &[("tablename", Text(""))], R::Texts),
    method(
        "selectedchannels",
        &[("specification", Text("")), ("shape", Ints(&[0]))],
        R::Any,
    ),
    method("setcoordinates", &[("csys", EmptyRecord)], R::Bool).mutating(),
    method(
        "tofile",
        &[("filename", Text("")), ("region", EmptyRecord)],
        R::Bool,
    )
    .mutating(),
    method(
        "wbox",
        &[
            ("blc", Empty(K::Any)),
            ("trc", Empty(K::Any)),
            ("pixelaxes", Ints(&[-1])),
            ("csys", EmptyRecord),
            ("absrel", Text("abs")),
            ("comment", Text("")),
        ],
        R::Record,
    ),
    method(
        "wpolygon",
        &[
            ("x", Empty(K::Any)),
            ("y", Empty(K::Any)),
            ("pixelaxes", Ints(&[-1])),
            ("csys", EmptyRecord),
            ("absrel", Text("abs")),
            ("comment", Text("")),
        ],
        R::Record,
    ),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "regionmanager",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
