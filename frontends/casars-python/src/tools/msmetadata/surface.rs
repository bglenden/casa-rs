// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `msmetadata` tool's surface: every method of CASA's installed `msmetadata`
//! binding (103) with its parameters and effective defaults (CASA
//! 6.7.6.14), in the shared [`crate::tools::surface`] form.
//!
//! `python/tests/test_tools_casa_inventory.py` keeps this table, the pyo3
//! declarations in [`super`] and the installed CASA binding
//! (`python/tests/data/casa_msmetadata_signatures.json`) in step.

use crate::tools::surface::{
    Argument::{Bool, Empty, EmptyRecord, Float, Int, Required, Text},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

/// Every public method of CASA's installed `msmetadata` binding.
const METHODS: &[Method] = &[
    method(
        "almaspws",
        &[
            ("chavg", Bool(false)),
            ("fdm", Bool(false)),
            ("sqld", Bool(false)),
            ("tdm", Bool(false)),
            ("wvr", Bool(false)),
            ("complement", Bool(false)),
        ],
        R::Any,
    ),
    method("antennadiameter", &[("antenna", Int(-1))], R::Any),
    method(
        "antennaids",
        &[
            ("name", Text("")),
            ("mindiameter", Text("0m")),
            ("maxdiameter", Text("1pc")),
            ("obsid", Int(-1)),
        ],
        R::Any,
    ),
    method("antennanames", &[("antennaids", Int(-1))], R::Any),
    method("antennaoffset", &[("which", Int(0))], R::Any),
    method("antennaposition", &[("which", Int(0))], R::Any),
    method(
        "antennasforscan",
        &[("scan", Int(-1)), ("obsid", Int(-1)), ("arrayid", Int(-1))],
        R::Any,
    ),
    method(
        "antennastations",
        &[("which", Int(-1)), ("obsid", Int(-1))],
        R::Any,
    ),
    method("bandwidths", &[("spw", Int(-1))], R::Any),
    method("baseband", &[("spw", Required(K::Any))], R::Any),
    method("baselines", &[], R::Any),
    method("chanavgspws", &[], R::Any),
    method(
        "chaneffbws",
        &[
            ("spw", Required(K::Any)),
            ("unit", Text("")),
            ("asvel", Bool(false)),
        ],
        R::Any,
    ),
    method(
        "chanfreqs",
        &[("spw", Required(K::Any)), ("unit", Text("Hz"))],
        R::Any,
    ),
    method(
        "chanres",
        &[
            ("spw", Required(K::Any)),
            ("unit", Text("")),
            ("asvel", Bool(false)),
        ],
        R::Any,
    ),
    method(
        "chanwidths",
        &[("spw", Required(K::Any)), ("unit", Text("Hz"))],
        R::Any,
    ),
    method("close", &[], R::Any),
    method("corrbit", &[("spw", Int(-1))], R::Any),
    method("corrprodsforpol", &[("pol", Int(-1))], R::Any),
    method("corrtypesforpol", &[("pol", Int(-1))], R::Any),
    method("datadescids", &[("spw", Int(-1)), ("pol", Int(-1))], R::Any),
    method("done", &[], R::Any),
    method("effexposuretime", &[], R::Any),
    method(
        "exposuretime",
        &[
            ("scan", Int(0)),
            ("spwid", Int(0)),
            ("polid", Int(-1)),
            ("obsid", Int(0)),
            ("arrayid", Int(0)),
        ],
        R::Any,
    ),
    method("fdmspws", &[], R::Any),
    method("fieldnames", &[], R::Any),
    method(
        "fieldsforintent",
        &[("intent", Text("")), ("asnames", Bool(false))],
        R::Any,
    ),
    method("fieldsforname", &[("name", Text(""))], R::Any),
    method(
        "fieldsforscan",
        &[
            ("scan", Int(-1)),
            ("asnames", Bool(false)),
            ("obsid", Int(-1)),
            ("arrayid", Int(-1)),
        ],
        R::Any,
    ),
    method(
        "fieldsforscans",
        &[
            ("scans", Empty(K::Any)),
            ("asnames", Bool(false)),
            ("obsid", Int(-1)),
            ("arrayid", Int(-1)),
            ("asmap", Bool(false)),
        ],
        R::Any,
    ),
    method(
        "fieldsforsource",
        &[("source", Int(-1)), ("asnames", Bool(false))],
        R::Any,
    ),
    method("fieldsforsources", &[("asnames", Bool(false))], R::Any),
    method(
        "fieldsforspw",
        &[("spw", Int(-1)), ("asnames", Bool(false))],
        R::Any,
    ),
    method(
        "fieldsfortimes",
        &[("time", Float(-1.0)), ("tol", Float(0.0))],
        R::Any,
    ),
    method("intents", &[], R::Any),
    method("intentsforfield", &[("field", Int(0))], R::Any),
    method(
        "intentsforscan",
        &[("scan", Int(-1)), ("obsid", Int(-1)), ("arrayid", Int(-1))],
        R::Any,
    ),
    method("intentsforspw", &[("spw", Int(-1))], R::Any),
    method(
        "meanfreq",
        &[("spw", Required(K::Any)), ("unit", Text("Hz"))],
        R::Any,
    ),
    method("name", &[], R::Any),
    method("namesforfields", &[("fieldids", Text(""))], R::Any),
    method("namesforspws", &[("spwids", Text(""))], R::Any),
    method("nantennas", &[], R::Any),
    method("narrays", &[], R::Any),
    method("nbaselines", &[("ac", Bool(false))], R::Any),
    method("nchan", &[("spw", Required(K::Any))], R::Any),
    method("ncorrforpol", &[("polid", Int(-1))], R::Any),
    method("nfields", &[], R::Any),
    method("nobservations", &[], R::Any),
    method(
        "nrows",
        &[("autoc", Bool(true)), ("flagged", Bool(true))],
        R::Any,
    ),
    method("nscans", &[], R::Any),
    method("nsources", &[], R::Any),
    method("nspw", &[("includewvr", Bool(true))], R::Any),
    method("nstates", &[], R::Any),
    method("observatorynames", &[], R::Any),
    method("observatoryposition", &[("which", Int(0))], R::Any),
    method("observers", &[], R::Any),
    method(
        "open",
        &[("msfile", Text("")), ("maxcache", Float(50.0))],
        R::Any,
    ),
    method(
        "phasecenter",
        &[("fieldid", Int(0)), ("epoch", EmptyRecord)],
        R::Any,
    ),
    method(
        "pointingdirection",
        &[
            ("rownum", Int(0)),
            ("interpolate", Bool(false)),
            ("initialrow", Int(0)),
        ],
        R::Any,
    ),
    method("polidfordatadesc", &[("ddid", Int(-1))], R::Any),
    method("projects", &[], R::Any),
    method("propermotions", &[], R::Any),
    method(
        "refdir",
        &[("field", Int(0)), ("epoch", EmptyRecord)],
        R::Any,
    ),
    method("reffreq", &[("spw", Int(-1))], R::Any),
    method(
        "restfreqs",
        &[("sourceid", Int(0)), ("spw", Int(0))],
        R::Any,
    ),
    method("rxbands", &[("spwids", Text(""))], R::Any),
    method(
        "scannumbers",
        &[("obsid", Int(-1)), ("arrayid", Int(-1))],
        R::Any,
    ),
    method(
        "scansforfield",
        &[
            ("field", Text("")),
            ("obsid", Int(-1)),
            ("arrayid", Int(-1)),
        ],
        R::Any,
    ),
    method(
        "scansforfields",
        &[("obsid", Int(0)), ("arrayid", Int(0))],
        R::Any,
    ),
    method(
        "scansforintent",
        &[
            ("intent", Text("")),
            ("obsid", Int(-1)),
            ("arrayid", Int(-1)),
        ],
        R::Any,
    ),
    method(
        "scansforspw",
        &[("spw", Int(-1)), ("obsid", Int(-1)), ("arrayid", Int(-1))],
        R::Any,
    ),
    method(
        "scansforspws",
        &[("obsid", Int(0)), ("arrayid", Int(0))],
        R::Any,
    ),
    method(
        "scansforstate",
        &[("state", Int(-1)), ("obsid", Int(-1)), ("arrayid", Int(-1))],
        R::Any,
    ),
    method(
        "scansfortimes",
        &[
            ("time", Float(-1.0)),
            ("tol", Float(0.0)),
            ("obsid", Int(-1)),
            ("arrayid", Int(-1)),
        ],
        R::Any,
    ),
    method("schedule", &[("obsid", Int(-1))], R::Any),
    method("sideband", &[("spw", Required(K::Any))], R::Any),
    method("sourcedirs", &[], R::Any),
    method("sourceidforfield", &[("field", Int(-1))], R::Any),
    method("sourceidsfromsourcetable", &[], R::Any),
    method("sourcenames", &[], R::Any),
    method("sourcetimes", &[], R::Any),
    method("spwfordatadesc", &[("ddid", Int(-1))], R::Any),
    method(
        "spwsforbaseband",
        &[("baseband", Int(-1)), ("sqldmode", Text("include"))],
        R::Any,
    ),
    method("spwsforfield", &[("field", Text(""))], R::Any),
    method("spwsforfields", &[], R::Any),
    method("spwsforintent", &[("intent", Text(""))], R::Any),
    method("spwsfornames", &[("spwids", Text(""))], R::Any),
    method(
        "spwsforscan",
        &[("scan", Int(-1)), ("obsid", Int(-1)), ("arrayid", Int(-1))],
        R::Any,
    ),
    method(
        "spwsforscans",
        &[("obsid", Int(0)), ("arrayid", Int(0))],
        R::Any,
    ),
    method(
        "statesforscan",
        &[("scan", Int(-1)), ("obsid", Int(-1)), ("arrayid", Int(-1))],
        R::Any,
    ),
    method(
        "statesforscans",
        &[("obsid", Int(0)), ("arrayid", Int(0))],
        R::Any,
    ),
    method("subwindows", &[("spwids", Text(""))], R::Any),
    method("summary", &[], R::Any),
    method("tdmspws", &[], R::Any),
    method("timerangeforobs", &[("obsid", Int(-1))], R::Any),
    method("timesforfield", &[("field", Int(-1))], R::Any),
    method("timesforintent", &[("intent", Text(""))], R::Any),
    method(
        "timesforscan",
        &[
            ("scan", Int(-1)),
            ("obsid", Int(-1)),
            ("arrayid", Int(-1)),
            ("perspw", Bool(false)),
        ],
        R::Any,
    ),
    method(
        "timesforscans",
        &[("scans", Int(0)), ("obsid", Int(-1)), ("arrayid", Int(-1))],
        R::Any,
    ),
    method("timesforspws", &[("spw", Int(-1))], R::Any),
    method(
        "transitions",
        &[("sourceid", Int(0)), ("spw", Int(0))],
        R::Any,
    ),
    method("wvrspws", &[("complement", Bool(false))], R::Any),
];

/// The `msmetadata` tool's surface.
pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "msmetadata",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "close", "done"],
};
