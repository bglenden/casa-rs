// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `measures` tool's surface: every method of CASA's installed
//! `measures` binding (48) with its parameters and effective defaults
//! (CASA 6.7.6), in the shared [`crate::tools::surface`] form.
//!
//! `python/tests/test_tools_measures.py` keeps this table, the pyo3
//! declarations in [`super`] and the installed CASA binding
//! (`python/tests/data/casa_measures_signatures.json`) in step.

use crate::tools::surface::{
    Argument::{Bool, Empty, EmptyRecord, Required, Text},
    Kind as K, Method, Parameter, Returns as R, ToolSurface, method,
};

const OFF: Parameter = ("off", EmptyRecord);
const V: [Parameter; 1] = [("v", Required(K::Record))];
const RF_V0: [Parameter; 2] = [("rf", Required(K::Text)), ("v0", Required(K::Record))];
const PAIR: [Parameter; 2] = [("m1", Required(K::Record)), ("m2", Required(K::Record))];
const RISE: [Parameter; 2] = [("crd", Empty(K::Any)), ("ev", Empty(K::Any))];

/// A measure of three values: `baseline`, `earthmagnetic`, `position`,
/// `uvw`.
const fn three(rf: &'static str) -> [Parameter; 5] {
    [
        ("rf", Text(rf)),
        ("v0", Empty(K::Any)),
        ("v1", Empty(K::Any)),
        ("v2", Empty(K::Any)),
        OFF,
    ]
}

/// A measure of one value: `doppler`, `epoch`, `frequency`,
/// `radialvelocity`.
const fn one(rf: &'static str) -> [Parameter; 3] {
    [("rf", Text(rf)), ("v0", Empty(K::Any)), OFF]
}

const BASELINE: [Parameter; 5] = three("ITRF");
const EARTHMAGNETIC: [Parameter; 5] = three("IGRF");
const POSITION: [Parameter; 5] = three("WGS84");
const UVW: [Parameter; 5] = three("ITRF");
const DOPPLER: [Parameter; 3] = one("RADIO");
const EPOCH: [Parameter; 3] = one("UTC");
const FREQUENCY: [Parameter; 3] = one("LSRK");
const RADIALVELOCITY: [Parameter; 3] = one("LSRK");

/// Every public method of CASA's installed `measures` binding.
const METHODS: &[Method] = &[
    method("addxvalue", &[("a", Required(K::Record))], R::Record),
    method("asbaseline", &[("pos", Required(K::Record))], R::Record),
    method("baseline", &BASELINE, R::Record),
    method("cometangdiam", &[], R::Record),
    method("cometdist", &[], R::Record),
    method("cometname", &[], R::Text),
    method("comettopo", &[], R::Record),
    method("comettype", &[], R::Text),
    method(
        "direction",
        &[
            ("rf", Text("J2000")),
            ("v0", Empty(K::Any)),
            ("v1", Empty(K::Any)),
            OFF,
        ],
        R::Record,
    ),
    method("dirshow", &V, R::Text),
    method("doframe", &V, R::Bool),
    method("done", &[], R::Bool),
    method("doppler", &DOPPLER, R::Record),
    method("earthmagnetic", &EARTHMAGNETIC, R::Record),
    method("epoch", &EPOCH, R::Record),
    method("expand", &[("v", EmptyRecord)], R::Record),
    method("framecomet", &[("v", Text(""))], R::Bool),
    method("framenow", &[], R::Bool),
    method("frequency", &FREQUENCY, R::Record),
    method("getoffset", &V, R::Record),
    method("getref", &V, R::Text),
    method("gettype", &V, R::Text),
    method("getvalue", &V, R::Record),
    method("ismeasure", &V, R::Bool),
    method("linelist", &[], R::Text),
    method("listcodes", &[("ms", Required(K::Record))], R::Record),
    method(
        "measure",
        &[("v", Required(K::Record)), ("rf", Required(K::Text)), OFF],
        R::Record,
    ),
    method("observatory", &[("name", Text("ALMA"))], R::Record),
    method("obslist", &[], R::Texts),
    method("posangle", &PAIR, R::Record),
    method("position", &POSITION, R::Record),
    method("radialvelocity", &RADIALVELOCITY, R::Record),
    method("rise", &RISE, R::Record),
    method("riseset", &RISE, R::Record),
    method("separation", &PAIR, R::Record),
    method(
        "shift",
        &[
            ("v", EmptyRecord),
            ("offset", Empty(K::Quantity)),
            ("pa", Empty(K::Quantity)),
        ],
        R::Record,
    ),
    method(
        "show",
        &[("v", Required(K::Record)), ("refcode", Bool(true))],
        R::Text,
    ),
    method("showframe", &[], R::Text),
    method("source", &[("name", Empty(K::Measure))], R::Record),
    method("sourcelist", &[], R::Text),
    method("spectralline", &[("name", Text("HI"))], R::Record),
    method(
        "todoppler",
        &[
            ("rf", Required(K::Text)),
            ("v0", Required(K::Record)),
            ("rfq", Empty(K::Any)),
        ],
        R::Record,
    ),
    method(
        "tofrequency",
        &[
            ("rf", Required(K::Text)),
            ("v0", Required(K::Record)),
            ("rfq", Required(K::Record)),
        ],
        R::Record,
    ),
    method("toradialvelocity", &RF_V0, R::Record),
    method(
        "torestfrequency",
        &[("v0", Required(K::Record)), ("d0", Required(K::Record))],
        R::Record,
    ),
    method("touvw", &[("v", EmptyRecord)], R::Record),
    method("type", &[], R::Text),
    method("uvw", &UVW, R::Record),
];

/// `casars.tools.measures`.
pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "measures",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
