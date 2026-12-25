// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 WVR signature.

use crate::tools::surface::{
    Argument::{Bool, Float, Int, Ints, Text, Texts},
    Method, Returns as R, ToolSurface, method,
};

const METHODS: &[Method] = &[method(
    "gcal",
    &[
        ("vis", Text("")),
        ("output", Text("")),
        ("toffset", Float(0.0)),
        ("nsol", Int(1)),
        ("segsource", Bool(false)),
        ("reverse", Bool(false)),
        ("reversespw", Ints(&[])),
        ("disperse", Bool(false)),
        ("cont", Bool(false)),
        ("wvrflag", Text("")),
        ("sourceflag", Texts(&[])),
        ("statfield", Texts(&[])),
        ("statsource", Texts(&[])),
        ("tie", Texts(&[])),
        ("smooth", Int(1)),
        ("scale", Float(1.0)),
        ("maxdistm", Float(500.0)),
        ("minnumants", Int(2)),
        ("mingoodfrac", Float(0.8)),
        ("usefieldtab", Bool(false)),
        ("spw", Ints(&[])),
        ("wvrspw", Ints(&[])),
        ("refant", Text("")),
        ("offsets", Text("")),
        ("rseed", Int(0)),
        ("logfile", Text("wvrgcal.log")),
    ],
    R::Int,
)];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "wvr",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &[],
};
