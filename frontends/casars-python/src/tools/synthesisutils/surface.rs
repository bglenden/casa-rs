// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesisutils signatures.
use crate::tools::surface::{
    Argument::{Bool, Empty, EmptyRecord, Float, Int, Text},
    Kind as K, Method, Returns as R, Status, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method(
        "advisechansel",
        &[
            ("freqstart", Empty(K::Any)),
            ("freqend", Empty(K::Any)),
            ("freqstep", Empty(K::Any)),
            ("freqframe", Text("LSRK")),
            ("ephemtable", Text("")),
            ("msname", Text("")),
            ("fieldid", Int(0)),
            ("getfreqrange", Bool(false)),
            ("spwselection", Text("")),
        ],
        R::Record,
    )
    .status(Status::Partial),
    method(
        "apply_freq_dep_pb",
        &[
            ("cubename", Text("")),
            ("mtname", Text("")),
            ("pblimit", Float(0.2)),
        ],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method("checkgridparams", &[("gridpars", EmptyRecord)], R::Record).status(Status::Partial),
    method("checkimageparams", &[("impars", EmptyRecord)], R::Record).status(Status::Partial),
    method(
        "checkselectionparams",
        &[("selpars", EmptyRecord)],
        R::Record,
    )
    .status(Status::Partial),
    method(
        "contdatapartition",
        &[("selpars", EmptyRecord), ("npart", Int(1))],
        R::Record,
    )
    .status(Status::Partial),
    method(
        "cube_to_taylor_sum",
        &[
            ("cubename", Text("")),
            ("mtname", Text("")),
            ("nterms", Int(2)),
            ("reffreq", Text("")),
            ("imtype", Int(0)),
            ("pblimit", Float(0.2)),
        ],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method(
        "cubedataimagepartition",
        &[
            ("selpars", EmptyRecord),
            ("incsys", EmptyRecord),
            ("npart", Int(1)),
            ("nchannel", Int(1)),
        ],
        R::Record,
    )
    .status(Status::Partial),
    method(
        "cubedatapartition",
        &[
            ("selpars", EmptyRecord),
            ("npart", Int(1)),
            ("fstart", Empty(K::Any)),
            ("fend", Empty(K::Any)),
            ("frame", Text("LSRK")),
        ],
        R::Record,
    )
    .status(Status::Partial),
    method(
        "cubeimagepartition",
        &[("impars", EmptyRecord), ("npart", Int(1))],
        R::Record,
    )
    .status(Status::Partial),
    method("done", &[], R::Bool).mutating(),
    method(
        "fitPsfBeam",
        &[
            ("imagename", Text("")),
            ("nterms", Int(1)),
            ("psfcutoff", Float(0.35)),
        ],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method("getOptimumSize", &[("size", Int(100))], R::Int),
    method(
        "remove_freq_dep_pb",
        &[
            ("cubename", Text("")),
            ("mtname", Text("")),
            ("pblimit", Float(0.2)),
        ],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method(
        "taylor_coeffs_to_cube",
        &[
            ("cubename", Text("")),
            ("mtname", Text("")),
            ("nterms", Int(2)),
            ("reffreq", Text("")),
        ],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method("updateimpars", &[("impars", EmptyRecord)], R::Record).status(Status::Partial),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesisutils",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
