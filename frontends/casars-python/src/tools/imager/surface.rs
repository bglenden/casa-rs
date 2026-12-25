// SPDX-License-Identifier: LGPL-3.0-or-later
//! Calibration-facing methods exposed by the legacy imager.

use crate::tools::surface::{
    Argument::{Bool, Empty, Float, Floats, Int, Ints, Text, Texts},
    Kind as K, Method, Returns as R, Status, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method("close", &[], R::Bool),
    method(
        "defineimage",
        &[
            ("nx", Int(128)),
            ("ny", Int(-1)),
            ("cellx", Empty(K::Quantity)),
            ("celly", Empty(K::Quantity)),
            ("stokes", Text("I")),
            ("phasecenter", Empty(K::Any)),
            ("mode", Text("mfs")),
            ("nchan", Int(-1)),
            ("start", Empty(K::Any)),
            ("step", Empty(K::Any)),
            ("spw", Ints(&[0])),
            ("restfreq", Empty(K::Quantity)),
            ("outframe", Text("LSRK")),
            ("veltype", Text("radio")),
            ("facets", Int(1)),
            ("movingsource", Empty(K::Measure)),
            ("distance", Empty(K::Quantity)),
            ("projection", Text("SIN")),
        ],
        R::Bool,
    )
    .status(Status::Partial),
    method("done", &[], R::Bool),
    method(
        "ft",
        &[
            ("model", Texts(&[])),
            ("complist", Text("")),
            ("incremental", Bool(false)),
            ("phasecentertime", Float(-1.0)),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "open",
        &[
            ("thems", Text("")),
            ("compress", Bool(false)),
            ("usescratch", Bool(false)),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "selectvis",
        &[
            ("vis", Text("")),
            ("nchan", Ints(&[-1])),
            ("start", Ints(&[0])),
            ("step", Ints(&[1])),
            ("spw", Empty(K::Any)),
            ("field", Empty(K::Any)),
            ("baseline", Empty(K::Any)),
            ("time", Empty(K::Any)),
            ("scan", Empty(K::Any)),
            ("intent", Text("")),
            ("observation", Empty(K::Any)),
            ("uvrange", Empty(K::Any)),
            ("taql", Text("")),
            ("usescratch", Bool(false)),
            ("datainmemory", Bool(false)),
            ("writeaccess", Bool(true)),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "setjy",
        &[
            ("field", Empty(K::Any)),
            ("spw", Empty(K::Any)),
            ("modimage", Text("")),
            ("fluxdensity", Floats(&[0., 0., 0., 0.])),
            ("standard", Text("SOURCE")),
            ("scalebychan", Bool(false)),
            ("spix", Floats(&[0.])),
            ("reffreq", Empty(K::Quantity)),
            ("polindex", Floats(&[0.])),
            ("polangle", Floats(&[0.])),
            ("rotmeas", Float(0.)),
            ("time", Text("")),
            ("scan", Text("")),
            ("intent", Text("")),
            ("observation", Text("")),
            ("interpolation", Text("nearest")),
        ],
        R::Record,
    )
    .mutating(),
    method(
        "setoptions",
        &[
            ("ftmachine", Text("ft")),
            ("cache", Int(-1)),
            ("tile", Int(16)),
            ("gridfunction", Text("SF")),
            ("location", Empty(K::Measure)),
            ("padding", Float(1.0)),
            ("freqinterp", Text("nearest")),
            ("wprojplanes", Int(-1)),
            ("epjtablename", Text("")),
            ("applypointingoffsets", Bool(false)),
            ("dopbgriddingcorrections", Bool(true)),
            ("cfcachedirname", Text("")),
            ("rotpastep", Float(5.0)),
            ("pastep", Float(360.0)),
            ("pblimit", Float(0.05)),
            ("imagetilevol", Int(0)),
            ("singleprecisiononly", Bool(false)),
            ("numthreads", Int(-1)),
            ("psterm", Bool(true)),
            ("aterm", Bool(true)),
            ("mterm", Bool(true)),
            ("wbawp", Bool(false)),
            ("conjbeams", Bool(true)),
        ],
        R::Bool,
    )
    .status(Status::Partial),
    method(
        "setsdoptions",
        &[
            ("scale", Float(1.0)),
            ("weight", Float(1.0)),
            ("convsupport", Int(-1)),
            ("pointingcolumntouse", Text("DIRECTION")),
            ("truncate", Empty(K::Quantity)),
            ("gwidth", Empty(K::Quantity)),
            ("jwidth", Empty(K::Quantity)),
            ("minweight", Float(0.0)),
            ("clipminmax", Bool(false)),
            ("enablecache", Bool(false)),
            ("convertfirst", Text("NEVER")),
        ],
        R::Bool,
    )
    .status(Status::Partial),
    method(
        "settaylorterms",
        &[("ntaylorterms", Int(2)), ("reffreq", Float(0.0))],
        R::Bool,
    ),
    method(
        "setvp",
        &[
            ("dovp", Bool(false)),
            ("usedefaultvp", Bool(true)),
            ("vptable", Text("")),
            ("dosquint", Bool(false)),
            ("parangleinc", Empty(K::Quantity)),
            ("skyposthreshold", Empty(K::Quantity)),
            ("telescope", Text("")),
            ("verbose", Bool(true)),
        ],
        R::Bool,
    )
    .status(Status::Partial),
    method(
        "predictcomp",
        &[
            ("objname", Text("")),
            ("standard", Text("")),
            ("epoch", Empty(K::Measure)),
            ("freqs", Floats(&[1e11])),
            ("pfx", Text("predictcomp")),
        ],
        R::Text,
    )
    .mutating(),
    method("ssoflux", &[], R::Bool),
    method(
        "uvrange",
        &[("uvmin", Float(0.0)), ("uvmax", Float(0.0))],
        R::Bool,
    ),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "imager",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "close", "done"],
};
