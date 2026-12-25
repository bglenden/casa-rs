// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `componentlist` tool's surface: every method of CASA's installed
//! `componentlist` binding (61) with its parameters and effective defaults
//! (CASA 6.7.6), in the shared [`crate::tools::surface`] form.
//!
//! `python/tests/test_tools_componentlist.py` keeps this table, the pyo3
//! declarations in [`super`] and the installed CASA binding
//! (`python/tests/data/casa_componentlist_signatures.json`) in step.

use crate::tools::surface::{
    Argument::{Bool, Empty, EmptyRecord, Floats, Int, Ints, Required, Text},
    Kind as K, Method, Parameter, Returns as R, ToolSurface, method,
};

const WHICH: Parameter = ("which", Required(K::Int));
const WHICH_ALL: Parameter = ("which", Ints(&[-1]));
const LOG: Parameter = ("log", Bool(true));
const KEYWORD: Parameter = ("keyword", Text("metadata"));
const TABULAR_FREQS: Parameter = ("tabularfreqs", Floats(&[100_000_000_000.0]));

/// Every public method of CASA's installed `componentlist` binding.
const METHODS: &[Method] = &[
    method(
        "add",
        &[("thecomponent", Required(K::Record)), ("iknow", Bool(true))],
        R::Bool,
    ),
    method(
        "addcomponent",
        &[
            ("flux", Empty(K::Any)),
            ("fluxunit", Text("Jy")),
            ("polarization", Text("Stokes")),
            ("dir", Empty(K::Any)),
            ("shape", Text("point")),
            ("majoraxis", Empty(K::Any)),
            ("minoraxis", Empty(K::Any)),
            ("positionangle", Empty(K::Any)),
            ("freq", Empty(K::Any)),
            ("spectrumtype", Text("constant")),
            ("index", Empty(K::Any)),
            ("optionalparms", Floats(&[0.0])),
            ("label", Text("")),
        ],
        R::Bool,
    ),
    method(
        "asciitocomponentlist",
        &[
            ("filename", Required(K::Text)),
            ("asciifile", Required(K::Text)),
            ("refer", Text("J2000")),
            ("format", Text("ST")),
            ("direction", EmptyRecord),
            ("spectrum", EmptyRecord),
            ("flux", EmptyRecord),
            LOG,
        ],
        R::Int,
    ),
    method("close", &[LOG], R::Bool),
    method(
        "concatenate",
        &[("list", Empty(K::Any)), WHICH_ALL, LOG],
        R::Bool,
    )
    .mutating(),
    method(
        "convertfluxpol",
        &[WHICH, ("polarization", Text("Stokes"))],
        R::Bool,
    )
    .mutating(),
    method("convertfluxunit", &[WHICH, ("unit", Text("Jy"))], R::Bool),
    method("convertfrequnit", &[WHICH, ("unit", Text("GHz"))], R::Bool),
    method(
        "convertrefdir",
        &[WHICH, ("frame", Required(K::Text))],
        R::Bool,
    )
    .mutating(),
    method(
        "convertshape",
        &[
            WHICH,
            ("majoraxis", Text("arcmin")),
            ("minoraxis", Text("arcmin")),
            ("positionangle", Text("deg")),
        ],
        R::Bool,
    ),
    method("deselect", &[("which", Required(K::Ints))], R::Bool),
    method("done", &[], R::Bool),
    method("edit", &[WHICH, LOG], R::Bool),
    method("fromrecord", &[("record", EmptyRecord)], R::Bool),
    method("getcomponent", &[WHICH, ("iknow", Bool(false))], R::Record),
    method("getfluxerror", &[WHICH], R::Floats),
    method("getfluxpol", &[WHICH], R::Text),
    method("getfluxunit", &[WHICH], R::Text),
    method("getfluxvalue", &[WHICH], R::Floats),
    method("getfreq", &[WHICH], R::Record),
    method("getfreqframe", &[WHICH], R::Text),
    method("getfrequnit", &[WHICH], R::Text),
    method("getfreqvalue", &[WHICH], R::Float),
    method("getkeyword", &[KEYWORD], R::Any),
    method("getlabel", &[WHICH], R::Text),
    method("getrefdir", &[WHICH], R::Record),
    method(
        "getrefdirdec",
        &[WHICH, ("unit", Text("deg")), ("precision", Int(6))],
        R::Text,
    ),
    method("getrefdirframe", &[WHICH], R::Text),
    method(
        "getrefdirra",
        &[WHICH, ("unit", Text("deg")), ("precision", Int(6))],
        R::Text,
    ),
    method("getshape", &[WHICH], R::Record),
    method("getspectrum", &[WHICH], R::Record),
    method("haskeyword", &[KEYWORD], R::Bool),
    method("indices", &[], R::Ints),
    method("iscomponentlist", &[("tool", Empty(K::Any))], R::Bool),
    method("isphysical", &[WHICH_ALL], R::Bool),
    method("length", &[], R::Int),
    method(
        "open",
        &[("filename", Text("")), ("nomodify", Bool(false)), LOG],
        R::Bool,
    ),
    method("purge", &[], R::Bool),
    method("putkeyword", &[KEYWORD, ("value", Empty(K::Any))], R::Any).mutating(),
    method("recover", &[LOG], R::Bool),
    method("remove", &[WHICH_ALL, LOG], R::Bool),
    method("rename", &[("filename", Required(K::Text)), LOG], R::Bool),
    method(
        "replace",
        &[WHICH, ("list", Required(K::Record)), WHICH_ALL_ONES],
        R::Bool,
    ),
    method(
        "sample",
        &[
            ("direction", Empty(K::Any)),
            ("pixellatsize", Empty(K::Any)),
            ("pixellongsize", Empty(K::Any)),
            ("frequency", Empty(K::Any)),
        ],
        R::Floats,
    ),
    method("select", &[("which", Required(K::Ints))], R::Bool),
    method("selected", &[], R::Ints),
    method(
        "setflux",
        &[
            WHICH,
            ("value", Empty(K::Any)),
            ("unit", Text("Jy")),
            ("polarization", Text("Stokes")),
            ("error", Empty(K::Any)),
            LOG,
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "setfreq",
        &[
            WHICH,
            ("value", Required(K::Float)),
            ("unit", Text("GHz")),
            LOG,
        ],
        R::Bool,
    ),
    method(
        "setfreqframe",
        &[WHICH, ("frame", Text("LSRK")), LOG],
        R::Bool,
    ),
    method(
        "setlabel",
        &[WHICH, ("value", Required(K::Text)), LOG],
        R::Bool,
    ),
    method(
        "setrefdir",
        &[
            ("which", Int(1)),
            ("ra", Empty(K::Any)),
            ("dec", Empty(K::Any)),
            LOG,
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "setrefdirframe",
        &[WHICH, ("frame", Required(K::Text)), LOG],
        R::Bool,
    )
    .mutating(),
    method(
        "setshape",
        &[
            WHICH,
            ("type", Text("Point")),
            ("majoraxis", Empty(K::Any)),
            ("minoraxis", Empty(K::Any)),
            ("positionangle", Empty(K::Any)),
            ("majoraxiserror", Empty(K::Any)),
            ("minoraxiserror", Empty(K::Any)),
            ("positionangleerror", Empty(K::Any)),
            ("optionalparms", Floats(&[0.0])),
            LOG,
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "setspectrum",
        &[
            WHICH,
            ("type", Text("spectral index")),
            ("index", Empty(K::Any)),
            TABULAR_FREQS,
            ("tabularflux", Floats(&[1.0])),
            ("tabularframe", Text("LSRK")),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "setstokesspectrum",
        &[
            WHICH,
            ("type", Text("spectral index")),
            ("index", Floats(&[0.0])),
            TABULAR_FREQS,
            ("tabulari", Floats(&[1.0])),
            ("tabularq", Floats(&[0.0])),
            ("tabularu", Floats(&[0.0])),
            ("tabularv", Floats(&[0.0])),
            ("reffreq", Empty(K::Any)),
            ("frame", Text("LSRK")),
        ],
        R::Bool,
    )
    .mutating(),
    method("shapetype", &[WHICH], R::Text),
    method("simulate", &[("howmany", Int(1)), LOG], R::Bool).mutating(),
    method("sort", &[("criteria", Text("Flux")), LOG], R::Bool),
    method("spectrumtype", &[WHICH], R::Text),
    method("summarize", &[("which", Int(-1))], R::Bool),
    method("torecord", &[], R::Record),
];

const WHICH_ALL_ONES: Parameter = ("whichones", Ints(&[-1]));

/// The `componentlist` tool's surface.
pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "componentlist",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "rename", "close", "done"],
};
