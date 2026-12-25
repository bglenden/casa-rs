// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 single-dish tool signature.

use crate::tools::surface::{
    Argument::{Bool, Empty, EmptyRecord, Float, Int, Ints, Text},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method(
        "apply_baseline_table",
        &[
            ("bltable", Text("")),
            ("datacolumn", Text("data")),
            ("spw", Empty(K::Any)),
            ("updateweight", Bool(false)),
            ("sigmavalue", Text("stddev")),
            ("outfile", Text("")),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "atmcor",
        &[
            ("config", EmptyRecord),
            ("datacolumn", Text("data")),
            ("outfile", Text("")),
        ],
        R::Bool,
    )
    .mutating(),
    method("close", &[], R::Bool),
    method("done", &[], R::Bool),
    method(
        "fit_line",
        &[
            ("datacolumn", Text("data")),
            ("spw", Empty(K::Any)),
            ("pol", Empty(K::Any)),
            ("timebin", Text("")),
            ("timespan", Text("")),
            ("polaverage", Text("")),
            ("fitfunc", Text("gaussian")),
            ("nfit", Text("0")),
            ("linefinding", Bool(false)),
            ("threshold", Float(5.0)),
            ("avg_limit", Int(4)),
            ("minwidth", Int(4)),
            ("edge", Ints(&[0, 0])),
            ("tempfile", Text("")),
            ("tempoutfile", Text("")),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "importasap",
        &[
            ("infile", Text("")),
            ("outfile", Text("")),
            ("parallel", Bool(false)),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "importnro",
        &[
            ("infile", Text("")),
            ("outfile", Text("")),
            ("parallel", Bool(false)),
        ],
        R::Bool,
    )
    .mutating(),
    method("name", &[], R::Text),
    method("open", &[("ms_name", Text(""))], R::Bool),
    method(
        "set_selection",
        &[
            ("spw", Empty(K::Any)),
            ("field", Empty(K::Any)),
            ("antenna", Empty(K::Any)),
            ("timerange", Empty(K::Any)),
            ("scan", Empty(K::Any)),
            ("observation", Empty(K::Any)),
            ("polarization", Empty(K::Any)),
            ("beam", Empty(K::Any)),
            ("intent", Empty(K::Any)),
            ("feed", Empty(K::Any)),
            ("taql", Text("")),
            ("reindex", Bool(true)),
        ],
        R::Bool,
    ),
    method(
        "smooth",
        &[
            ("type", Text("gaussian")),
            ("width", Float(0.0)),
            ("datacolumn", Text("data")),
            ("outfile", Text("")),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "subtract_baseline",
        &[
            ("datacolumn", Text("data")),
            ("outfile", Text("")),
            ("bloutput", Text("")),
            ("dosubtract", Bool(true)),
            ("spw", Empty(K::Any)),
            ("updateweight", Bool(false)),
            ("sigmavalue", Text("stddev")),
            ("blfunc", Text("poly")),
            ("order", Int(5)),
            ("clip_threshold_sigma", Float(3.0)),
            ("num_fitting_max", Int(1)),
            ("linefinding", Bool(false)),
            ("threshold", Float(5.0)),
            ("avg_limit", Int(4)),
            ("minwidth", Int(4)),
            ("edge", Ints(&[0, 0])),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "subtract_baseline_cspline",
        &[
            ("datacolumn", Text("data")),
            ("outfile", Text("")),
            ("bloutput", Text("")),
            ("dosubtract", Bool(true)),
            ("spw", Empty(K::Any)),
            ("updateweight", Bool(false)),
            ("sigmavalue", Text("stddev")),
            ("npiece", Int(5)),
            ("clip_threshold_sigma", Float(3.0)),
            ("num_fitting_max", Int(1)),
            ("linefinding", Bool(false)),
            ("threshold", Float(5.0)),
            ("avg_limit", Int(4)),
            ("minwidth", Int(4)),
            ("edge", Ints(&[0, 0])),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "subtract_baseline_sinusoid",
        &[
            ("datacolumn", Text("data")),
            ("outfile", Text("")),
            ("bloutput", Text("")),
            ("dosubtract", Bool(true)),
            ("spw", Empty(K::Any)),
            ("updateweight", Bool(false)),
            ("sigmavalue", Text("stddev")),
            ("addwn", Text("0")),
            ("rejwn", Text("")),
            ("applyfft", Bool(false)),
            ("fftmethod", Text("fft")),
            ("fftthresh", Empty(K::Any)),
            ("clip_threshold_sigma", Float(3.0)),
            ("num_fitting_max", Int(1)),
            ("linefinding", Bool(false)),
            ("threshold", Float(5.0)),
            ("avg_limit", Int(4)),
            ("minwidth", Int(4)),
            ("edge", Ints(&[0, 0])),
        ],
        R::Bool,
    )
    .mutating(),
    method(
        "subtract_baseline_variable",
        &[
            ("datacolumn", Text("data")),
            ("outfile", Text("")),
            ("bloutput", Text("")),
            ("dosubtract", Bool(true)),
            ("spw", Empty(K::Any)),
            ("updateweight", Bool(false)),
            ("sigmavalue", Text("stddev")),
            ("blparam", Text("")),
            ("verbose", Bool(false)),
        ],
        R::Bool,
    )
    .mutating(),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "singledishms",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "close", "done"],
};
