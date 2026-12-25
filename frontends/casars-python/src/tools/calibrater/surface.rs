// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 signatures for the calibrater object contract.

use crate::tools::surface::{
    Argument::{Bool, Empty, EmptyRecord, Float, Floats, Int, Ints, Quantity, Required, Text},
    Kind as K, Method, Returns as R, Status, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method(
        "accumulate",
        &[
            ("tablein", Text("")),
            ("incrtable", Text("")),
            ("tableout", Text("")),
            ("field", Empty(K::Any)),
            ("calfield", Empty(K::Any)),
            ("interp", Text("linear")),
            ("t", Float(-1.0)),
            ("spwmap", Ints(&[-1])),
        ],
        R::Bool,
    )
    .mutating(),
    method("activityrec", &[], R::Any).status(Status::Partial),
    method("close", &[], R::Bool),
    method("correct", &[("applymode", Text(""))], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("corrupt", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method(
        "createcaltable",
        &[
            ("caltable", Required(K::Text)),
            ("partype", Required(K::Text)),
            ("caltype", Required(K::Text)),
            ("singlechan", Required(K::Bool)),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "delmod",
        &[
            ("otf", Bool(false)),
            ("field", Empty(K::Any)),
            ("spw", Empty(K::Any)),
            ("scr", Bool(false)),
        ],
        R::Bool,
    )
    .mutating(),
    method("done", &[], R::Bool),
    method(
        "fluxscale",
        &[
            ("tablein", Required(K::Any)),
            ("reference", Empty(K::Any)),
            ("tableout", Text("")),
            ("transfer", Empty(K::Any)),
            ("listfile", Text("")),
            ("append", Bool(false)),
            ("refspwmap", Ints(&[-1])),
            ("gainthreshold", Float(-1.0)),
            ("antenna", Text("")),
            ("timerange", Text("")),
            ("scan", Text("")),
            ("incremental", Bool(false)),
            ("fitorder", Int(1)),
            ("display", Bool(false)),
        ],
        R::Record,
    )
    .mutating(),
    method("initcalset", &[("calset", Int(0))], R::Bool).mutating(),
    method(
        "initweights",
        &[
            ("wtmode", Text("nyq")),
            ("dowtsp", Bool(false)),
            ("tsystable", Text("")),
            ("gainfield", Text("")),
            ("interp", Text("")),
            ("spwmap", Empty(K::Ints)),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "linpolcor",
        &[
            ("tablein", Text("")),
            ("tableout", Text("")),
            ("fields", Empty(K::Any)),
        ],
        R::Bool,
    ),
    method(
        "listcal",
        &[
            ("caltable", Required(K::Text)),
            ("field", Empty(K::Any)),
            ("antenna", Empty(K::Any)),
            ("spw", Empty(K::Any)),
            ("listfile", Text("")),
            ("pagerows", Int(50)),
        ],
        R::Bool,
    ),
    method(
        "modelfit",
        &[
            ("vary", Required(K::Bools)),
            ("niter", Int(0)),
            ("compshape", Text("P")),
            ("par", Floats(&[1.0, 0.0, 0.0])),
            ("file", Text("")),
        ],
        R::Floats,
    )
    .mutating(),
    method(
        "open",
        &[
            ("filename", Required(K::Text)),
            ("compress", Bool(false)),
            ("addcorr", Bool(true)),
            ("addmodel", Bool(true)),
        ],
        R::Bool,
    )
    .mutating(),
    method("parsecallibfile", &[("filein", Required(K::Text))], R::Any),
    method(
        "plotcal",
        &[
            ("antennas", Required(K::Any)),
            ("fields", Required(K::Any)),
            ("spwids", Required(K::Any)),
            ("plottype", Text("AMP")),
            ("tablename", Text("")),
            ("polarization", Int(1)),
            ("multiplot", Bool(false)),
            ("nx", Int(1)),
            ("ny", Int(1)),
            ("psfile", Text("")),
        ],
        R::Bool,
    ),
    method(
        "posangcal",
        &[
            ("posangcor", Required(K::Any)),
            ("tablein", Required(K::Any)),
            ("tableout", Text("")),
        ],
        R::Bool,
    )
    .status(Status::Partial),
    method(
        "rerefant",
        &[
            ("tablein", Required(K::Text)),
            ("tableout", Required(K::Text)),
            ("refantmode", Text("flexible")),
            ("refant", Empty(K::Any)),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "reset",
        &[("apply", Bool(true)), ("solve", Bool(true))],
        R::Bool,
    ),
    method("returndict", &[], R::Any).status(Status::Partial),
    method(
        "selectvis",
        &[
            ("time", Empty(K::Any)),
            ("spw", Empty(K::Any)),
            ("scan", Empty(K::Any)),
            ("field", Empty(K::Any)),
            ("intent", Empty(K::Any)),
            ("observation", Empty(K::Any)),
            ("baseline", Empty(K::Any)),
            ("uvrange", Empty(K::Any)),
            ("chanmode", Text("none")),
            ("nchan", Int(1)),
            ("start", Int(0)),
            ("step", Int(1)),
            ("mstart", Quantity(0.0, "km/s")),
            ("mstep", Quantity(0.0, "km/s")),
            ("msselect", Text("")),
        ],
        R::Bool,
    ),
    method(
        "setapply",
        &[
            ("type", Text("")),
            ("t", Float(0.0)),
            ("table", Text("")),
            ("field", Empty(K::Any)),
            ("interp", Text("linear")),
            ("select", Text("")),
            ("calwt", Bool(false)),
            ("spwmap", Ints(&[-1])),
            ("opacity", Floats(&[0.0])),
        ],
        R::Bool,
    )
    .status(Status::Partial),
    method("setcallib", &[("callib", EmptyRecord)], R::Bool).status(Status::Partial),
    method(
        "setcorrdepflags",
        &[("corrdepflags", Required(K::Bool))],
        R::Bool,
    ),
    method("setmodel", &[("modelimage", Required(K::Text))], R::Bool).status(Status::Partial),
    method(
        "setptmodel",
        &[("stokes", Floats(&[0.0, 0.0, 0.0, 0.0]))],
        R::Bool,
    ),
    method(
        "setsolve",
        &[
            ("type", Text("MF")),
            ("t", Empty(K::Any)),
            ("table", Text("")),
            ("append", Bool(false)),
            ("preavg", Float(-1.0)),
            ("phaseonly", Bool(false)),
            ("apmode", Text("AP")),
            ("refant", Empty(K::Any)),
            ("refantmode", Text("flex")),
            ("minblperant", Int(4)),
            ("solnorm", Bool(false)),
            ("normtype", Text("mean")),
            ("minsnr", Float(0.0)),
            ("combine", Text("")),
            ("fillgaps", Int(0)),
            ("cfcache", Text("")),
            ("painc", Float(360.0)),
            ("fitorder", Int(0)),
            ("fraction", Float(0.1)),
            ("numedge", Int(-1)),
            ("radius", Text("")),
            ("smooth", Bool(true)),
            ("zerorates", Bool(false)),
            ("globalsolve", Bool(true)),
            ("niter", Int(100)),
            ("corrcomb", Text("none")),
            ("delaywindow", Empty(K::Any)),
            ("ratewindow", Empty(K::Any)),
            ("paramactive", Empty(K::Any)),
            ("concatspws", Bool(true)),
            ("solmode", Text("")),
            ("rmsthresh", Empty(K::Any)),
        ],
        R::Bool,
    )
    .status(Status::Partial),
    method(
        "setsolvebandpoly",
        &[
            ("table", Text("")),
            ("append", Bool(false)),
            ("t", Empty(K::Any)),
            ("combine", Text("")),
            ("degamp", Int(3)),
            ("degphase", Int(3)),
            ("visnorm", Bool(false)),
            ("solnorm", Bool(true)),
            ("maskcenter", Int(0)),
            ("maskedge", Float(5.0)),
            ("refant", Empty(K::Any)),
        ],
        R::Bool,
    ),
    method(
        "setsolvegainspline",
        &[
            ("table", Text("")),
            ("append", Bool(false)),
            ("mode", Text("PHAS")),
            ("splinetime", Float(10800.0)),
            ("preavg", Float(0.0)),
            ("npointaver", Int(10)),
            ("phasewrap", Float(250.0)),
            ("refant", Empty(K::Any)),
        ],
        R::Bool,
    ),
    method(
        "setvi",
        &[("old", Bool(false)), ("quiet", Bool(false))],
        R::Bool,
    ),
    method(
        "smooth",
        &[
            ("tablein", Required(K::Text)),
            ("tableout", Required(K::Text)),
            ("field", Empty(K::Any)),
            ("smoothtype", Text("median")),
            ("smoothtime", Float(60.0)),
            ("ratesmooth", Bool(false)),
        ],
        R::Bool,
    )
    .mutating(),
    method("solve", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method(
        "specifycal",
        &[
            ("caltable", Text("")),
            ("time", Text("")),
            ("spw", Text("")),
            ("antenna", Text("")),
            ("pol", Text("")),
            ("caltype", Text("")),
            ("parameter", Floats(&[1.0])),
            ("infile", Text("")),
            ("uniform", Bool(true)),
        ],
        R::Bool,
    )
    .mutating(),
    method("state", &[], R::Bool),
    method(
        "updatecaltable",
        &[("caltable", Required(K::Text))],
        R::Bool,
    )
    .mutating(),
    method("validatecallib", &[("callib", EmptyRecord)], R::Bool),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "calibrater",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "close", "done"],
};
