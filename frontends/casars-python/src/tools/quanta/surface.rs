// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `quanta` tool's surface: every method of CASA's installed `quanta`
//! binding (57) with its parameters and effective defaults (CASA 6.7.6), in
//! the shared [`crate::tools::surface`] form.
//!
//! `python/tests/test_tools_quanta.py` keeps this table, the pyo3
//! declarations in [`super`] and the installed CASA binding
//! (`python/tests/data/casa_quanta_signatures.json`) in step.

use crate::tools::surface::{
    Argument::{Bool, Empty, Float, Int, Required, Text, Texts},
    Kind as K, Method, Parameter, Returns as R, ToolSurface, method,
};

const V: [Parameter; 1] = [("v", Empty(K::Quantity))];
const V_A: [Parameter; 2] = [("v", Empty(K::Quantity)), ("a", Empty(K::Quantity))];
const QUANTITY: [Parameter; 3] = [
    ("v", Empty(K::Any)),
    ("unitname", Text("")),
    ("keepshape", Bool(false)),
];
const FORMAT: [Parameter; 4] = [
    ("v", Empty(K::Quantity)),
    ("prec", Int(0)),
    ("form", Texts(&[])),
    ("showform", Bool(false)),
];

/// Every public method of CASA's installed `quanta` binding.
const METHODS: &[Method] = &[
    method("abs", &V, R::Record),
    method("acos", &V, R::Record),
    method("add", &V_A, R::Record),
    method("angle", &FORMAT, R::Texts),
    method("asin", &V, R::Record),
    method("atan", &V, R::Record),
    method("atan2", &V_A, R::Record),
    method("canon", &V, R::Record),
    method("canonical", &V, R::Record),
    method("ceil", &V, R::Record),
    method("check", &[("v", Required(K::Text))], R::Bool),
    method("checkfreq", &[("cm", Empty(K::Quantity))], R::Bool),
    method("compare", &V_A, R::Bool),
    method("constants", &[("v", Text("pi"))], R::Record),
    method(
        "convert",
        &[("v", Empty(K::Quantity)), ("outunit", Empty(K::Quantity))],
        R::Record,
    ),
    method(
        "convertdop",
        &[("v", Empty(K::Quantity)), ("outunit", Text("km/s"))],
        R::Record,
    ),
    method(
        "convertfreq",
        &[("v", Empty(K::Quantity)), ("outunit", Text("Hz"))],
        R::Record,
    ),
    method("cos", &V, R::Record),
    method(
        "define",
        &[("name", Required(K::Text)), ("v", Empty(K::Quantity))],
        R::Bool,
    ),
    method("div", &V_A, R::Record),
    method("done", &[("kill", Bool(false))], R::Bool),
    method("eq", &V_A, R::Bool),
    method("exp", &V, R::Record),
    method("fits", &[], R::Bool),
    method("floor", &V, R::Record),
    method(
        "formxxx",
        &[
            ("v", Empty(K::Quantity)),
            ("format", Text("dms")),
            ("prec", Int(2)),
        ],
        R::Text,
    ),
    method("ge", &V_A, R::Bool),
    method("getformat", &[("t", Text(""))], R::Text),
    method("getunit", &[("v", Empty(K::Any))], R::Text),
    method("getvalue", &[("v", Empty(K::Any))], R::Floats),
    method("gt", &V_A, R::Bool),
    method("isangle", &V, R::Bool),
    method("isquantity", &[("v", Empty(K::Any))], R::Bool),
    method("le", &V_A, R::Bool),
    method("log", &V, R::Record),
    method("log10", &V, R::Record),
    method("lt", &V_A, R::Bool),
    method("map", &[("v", Text("all"))], R::Text),
    method("maprec", &[("v", Text("all"))], R::Record),
    method("mul", &V_A, R::Record),
    method("ne", &V_A, R::Bool),
    method("neg", &V, R::Record),
    method(
        "norm",
        &[("v", Empty(K::Quantity)), ("a", Float(-0.5))],
        R::Record,
    ),
    method(
        "pow",
        &[("v", Empty(K::Quantity)), ("a", Int(1))],
        R::Record,
    ),
    method("quantity", &QUANTITY, R::Record),
    method("setformat", &[("t", Text("")), ("v", Text("F"))], R::Bool),
    method("sin", &V, R::Record),
    method("splitdate", &V, R::Record),
    method("sqrt", &V, R::Record),
    method("sub", &V_A, R::Record),
    method("tan", &V, R::Record),
    method("time", &FORMAT, R::Texts),
    method("toangle", &V, R::Record),
    method(
        "tos",
        &[("v", Empty(K::Quantity)), ("prec", Int(9))],
        R::Text,
    ),
    method("totime", &V, R::Record),
    method("type", &[], R::Text),
    method("unit", &QUANTITY, R::Record),
];

/// `casars.tools.quanta`.
pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "quanta",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
