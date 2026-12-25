// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `simulator` tool's surface: every method of CASA's installed
//! `simulator` binding with its parameters, value kinds and effective
//! defaults (CASA 6.7.6), in the shared [`crate::tools::surface`] form.
//!
//! The pyo3 declarations in [`super`] carry the same names and defaults.
//! `python/tests/test_tools_simulator.py` keeps the three in step: it checks
//! that `inspect.signature` of every method equals this table as the bundle
//! publishes it and matches the CASA parameters of the installed binding
//! (`python/tests/data/casa_simulator_signatures.json`).

use crate::tools::surface::{
    Argument::{Bool, Empty, Float, Floats, Int, Ints, Nullable, Text, Texts},
    Kind as K, Method, Parameter, Returns as R, Status, ToolSurface, method,
};

/// The keyword-only constructor controls CASA lacks (ADR-0017), with
/// casa-rs's defaults: CASA's constructor takes none.
const CONSTRUCTOR: &[Parameter] = &[
    ("memory_budget", Nullable(K::Int)),
    ("backend", Text("auto")),
    ("workers", Nullable(K::Int)),
];

const STATE: [Parameter; 9] = [
    ("add_observation", Bool(false)),
    ("state_sig", Bool(true)),
    ("state_ref", Bool(false)),
    ("state_cal", Float(0.0)),
    ("state_load", Float(0.0)),
    ("state_sub_scan", Int(0)),
    ("state_obs_mode", Text("OBSERVE_TARGET.ON_SOURCE")),
    ("observer", Text("CASA simulator")),
    ("project", Text("CASA simulation")),
];

const OBSERVE: [Parameter; 13] = [
    ("sourcename", Text("")),
    ("spwname", Text("")),
    ("starttime", Empty(K::Quantity)),
    ("stoptime", Empty(K::Quantity)),
    STATE[0],
    STATE[1],
    STATE[2],
    STATE[3],
    STATE[4],
    STATE[5],
    STATE[6],
    STATE[7],
    STATE[8],
];

const OBSERVEMANY: [Parameter; 14] = [
    ("sourcenames", Texts(&[])),
    ("spwname", Text("")),
    ("starttimes", Texts(&["0s"])),
    ("stoptimes", Texts(&["3600s"])),
    ("directions", Texts(&[""])),
    STATE[0],
    STATE[1],
    STATE[2],
    STATE[3],
    STATE[4],
    STATE[5],
    // CASA's observemany default differs from observe's.
    ("state_obs_mode", Text("OBSERVE_TARGET#ON_SOURCE")),
    STATE[7],
    STATE[8],
];

const SETCONFIG: [Parameter; 11] = [
    ("telescopename", Text("VLA")),
    ("x", Floats(&[0.0])),
    ("y", Floats(&[0.0])),
    ("z", Floats(&[0.0])),
    ("dishdiameter", Floats(&[0.0])),
    ("offset", Floats(&[0.0])),
    ("mount", Texts(&["ALT-AZ"])),
    ("antname", Texts(&["A"])),
    ("padname", Texts(&["P"])),
    ("coordsystem", Text("global")),
    ("referencelocation", Empty(K::Measure)),
];

const SETNOISE: [Parameter; 19] = [
    ("mode", Text("simplenoise")),
    ("table", Text("")),
    ("simplenoise", Empty(K::Quantity)),
    ("pground", Empty(K::Quantity)),
    ("relhum", Float(20.0)),
    ("altitude", Empty(K::Quantity)),
    ("waterheight", Empty(K::Quantity)),
    ("pwv", Empty(K::Quantity)),
    ("tatmos", Float(250.0)),
    ("tau", Float(0.1)),
    ("antefficiency", Float(0.8)),
    ("spillefficiency", Float(0.85)),
    ("correfficiency", Float(0.88)),
    ("trx", Float(50.0)),
    ("tground", Float(270.0)),
    ("tcmb", Float(2.73)),
    ("OTF", Bool(true)),
    ("senscoeff", Float(0.0)),
    ("rxtype", Int(0)),
];

const OLDSETNOISE: [Parameter; 10] = [
    ("mode", Text("calculate")),
    ("table", Text("")),
    ("simplenoise", Empty(K::Quantity)),
    ("antefficiency", Float(0.8)),
    ("correfficiency", Float(0.85)),
    ("spillefficiency", Float(0.85)),
    ("tau", Float(0.1)),
    ("trx", Float(50.0)),
    ("tatmos", Float(230.0)),
    ("tcmb", Float(2.7)),
];

const MS: [Parameter; 1] = [("ms", Text(""))];

const CREATE: [Parameter; 2] = [MS[0], ("outformat", Text("msv2"))];

/// Every public method of CASA's installed `simulator` binding, in its
/// order.
const METHODS: &[Method] = &[
    method("open", &CREATE, R::Bool)
        .keyword_only(&["outformat"])
        .mutating(),
    method("openfromms", &MS, R::Bool).mutating(),
    method("close", &[], R::Bool).mutating(),
    method("done", &[], R::Bool).mutating(),
    method("name", &[], R::Text),
    method("summary", &[], R::Bool),
    method("type", &[], R::Text),
    method(
        "settimes",
        &[
            ("integrationtime", Empty(K::Quantity)),
            ("usehourangle", Bool(true)),
            ("referencetime", Empty(K::Measure)),
        ],
        R::Bool,
    ),
    method("observe", &OBSERVE, R::Bool),
    method("observemany", &OBSERVEMANY, R::Bool),
    method(
        "setlimits",
        &[
            ("shadowlimit", Float(1e-6)),
            ("elevationlimit", Empty(K::Quantity)),
        ],
        R::Bool,
    ),
    method("setauto", &[("autocorrwt", Float(0.0))], R::Bool),
    method("setconfig", &SETCONFIG, R::Bool),
    method(
        "setfeed",
        &[
            ("mode", Text("")),
            ("x", Floats(&[0.0])),
            ("y", Floats(&[0.0])),
            ("pol", Texts(&["R"])),
        ],
        R::Bool,
    ),
    method(
        "setfield",
        &[
            ("sourcename", Text("SOURCE")),
            ("sourcedirection", Empty(K::Measure)),
            ("calcode", Text("")),
            ("distance", Empty(K::Quantity)),
        ],
        R::Bool,
    ),
    method(
        "setmosaicfield",
        &[
            ("sourcename", Text("SOURCE")),
            ("calcode", Text("")),
            ("fieldcenter", Empty(K::Measure)),
            ("xmosp", Int(1)),
            ("ymosp", Int(1)),
            ("mosspacing", Empty(K::Quantity)),
            ("distance", Empty(K::Quantity)),
        ],
        R::Bool,
    ),
    method(
        "setspwindow",
        &[
            ("spwname", Text("XBAND")),
            ("freq", Empty(K::Quantity)),
            ("deltafreq", Empty(K::Quantity)),
            ("freqresolution", Empty(K::Quantity)),
            ("refcode", Text("TOPO")),
            ("nchannels", Int(1)),
            ("stokes", Text("RR LL")),
        ],
        R::Bool,
    ),
    method(
        "setdata",
        &[
            ("spwid", Ints(&[0])),
            ("fieldid", Ints(&[0])),
            ("msselect", Text("")),
        ],
        R::Bool,
    ),
    method(
        "predict",
        &[
            ("imagename", Texts(&[])),
            ("complist", Text("")),
            ("incremental", Bool(false)),
        ],
        R::Bool,
    ),
    method(
        "setoptions",
        &[
            ("ftmachine", Text("ft")),
            ("cache", Int(0)),
            ("tile", Int(16)),
            ("gridfunction", Text("SF")),
            ("location", Empty(K::Measure)),
            ("padding", Float(1.3)),
            ("facets", Int(1)),
            ("maxdata", Float(2000.0)),
            ("wprojplanes", Int(1)),
        ],
        R::Bool,
    ),
    method(
        "setvp",
        &[
            ("dovp", Bool(true)),
            ("usedefaultvp", Bool(true)),
            ("vptable", Text("")),
            ("dosquint", Bool(true)),
            ("parangleinc", Empty(K::Quantity)),
            ("skyposthreshold", Empty(K::Quantity)),
            ("pblimit", Float(0.01)),
        ],
        R::Bool,
    ),
    method("corrupt", &[], R::Bool),
    method("reset", &[], R::Bool),
    method(
        "setbandpass",
        &[
            ("mode", Text("calculate")),
            ("table", Text("")),
            ("interval", Empty(K::Quantity)),
            ("amplitude", Floats(&[0.0])),
        ],
        R::Bool,
    )
    .status(Status::DisabledInCasa),
    method(
        "setapply",
        &[
            ("table", Text("")),
            ("type", Text("")),
            ("t", Float(0.0)),
            ("field", Empty(K::Any)),
            ("interp", Text("linear")),
            ("calwt", Bool(false)),
            ("spwmap", Ints(&[-1])),
            ("opacity", Float(0.0)),
        ],
        R::Bool,
    ),
    method(
        "setgain",
        &[
            ("mode", Text("fbm")),
            ("table", Text("")),
            ("interval", Empty(K::Quantity)),
            ("amplitude", Floats(&[0.01])),
        ],
        R::Bool,
    ),
    method(
        "settrop",
        &[
            ("mode", Text("screen")),
            ("table", Text("")),
            ("pwv", Float(3.0)),
            ("deltapwv", Float(0.15)),
            ("beta", Float(1.1)),
            ("windspeed", Float(7.0)),
            ("simint", Float(-1.0)),
        ],
        R::Bool,
    ),
    method(
        "setpointingerror",
        &[
            ("epjtablename", Text("")),
            ("applypointingoffsets", Bool(false)),
            ("dopbcorrection", Bool(false)),
        ],
        R::Bool,
    )
    .status(Status::DisabledInCasa),
    method(
        "setleakage",
        &[
            ("mode", Text("constant")),
            ("table", Text("")),
            ("amplitude", Floats(&[0.01])),
            ("offset", Floats(&[0.0])),
        ],
        R::Bool,
    ),
    method("oldsetnoise", &OLDSETNOISE, R::Bool).status(Status::DeprecatedInCasa),
    method("setnoise", &SETNOISE, R::Bool),
    method(
        "setpa",
        &[
            ("mode", Text("calculate")),
            ("table", Text("")),
            ("interval", Empty(K::Quantity)),
        ],
        R::Bool,
    )
    .status(Status::DisabledInCasa),
    method("setseed", &[("seed", Int(185_349_251))], R::Bool),
];

/// `casars.tools.simulator`.
pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "simulator",
    module: "casars.tools",
    constructor: CONSTRUCTOR,
    methods: METHODS,
    lifecycle: &["open", "close", "done"],
};
