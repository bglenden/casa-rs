// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 calanalysis signatures.

use crate::tools::surface::{
    Argument::{Bool, Empty, Float, Text},
    Kind as K, Method, Parameter, Returns as R, ToolSurface, method,
};

const NAMES: &[Parameter] = &[("name", Bool(true))];
const GET: [Parameter; 10] = [
    ("field", Empty(K::Any)),
    ("antenna", Empty(K::Any)),
    ("timerange", Empty(K::Any)),
    ("spw", Empty(K::Any)),
    ("feed", Empty(K::Any)),
    ("axis", Text("TIME")),
    ("ap", Text("AMPLITUDE")),
    ("norm", Bool(false)),
    ("unwrap", Bool(false)),
    ("jumpmax", Float(0.)),
];
const FIT: &[Parameter] = &[
    GET[0],
    GET[1],
    GET[2],
    GET[3],
    GET[4],
    GET[5],
    GET[6],
    GET[7],
    GET[8],
    GET[9],
    ("order", Text("AVERAGE")),
    ("type", Text("LSQ")),
    ("weight", Bool(false)),
];

const METHODS: &[Method] = &[
    method("antenna", NAMES, R::Texts),
    method("antenna1", NAMES, R::Texts),
    method("antenna2", NAMES, R::Texts),
    method("calname", &[], R::Text),
    method("close", &[], R::Bool),
    method("feed", &[], R::Texts),
    method("field", NAMES, R::Texts),
    method("fit", FIT, R::Record),
    method("freq", &[], R::Record),
    method("get", &GET, R::Record),
    method("msname", &[], R::Text),
    method("numantenna", &[], R::Int),
    method("numantenna1", &[], R::Int),
    method("numantenna2", &[], R::Int),
    method("numchannel", &[], R::Ints),
    method("numfeed", &[], R::Int),
    method("numfield", &[], R::Int),
    method("numspw", &[], R::Int),
    method("numtime", &[], R::Int),
    method("open", &[("caltable", Text(""))], R::Bool),
    method("partype", &[], R::Text),
    method("polbasis", &[], R::Text),
    method("spw", NAMES, R::Texts),
    method("time", &[], R::Floats),
    method("viscal", &[], R::Text),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "calanalysis",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "close"],
};
