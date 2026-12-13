// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesisutils signatures.
use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    method(
        "advisechansel",
        &[
            param("freqstart", K::Any, D::Empty),
            param("freqend", K::Any, D::Empty),
            param("freqstep", K::Any, D::Empty),
            param("freqframe", K::Text, D::Text("LSRK")),
            param("ephemtable", K::Text, D::Text("")),
            param("msname", K::Text, D::Text("")),
            param("fieldid", K::Int, D::Int(0)),
            param("getfreqrange", K::Bool, D::Bool(false)),
            param("spwselection", K::Text, D::Text("")),
        ],
        R::Record,
        S::Partial,
    ),
    Method {
        mutating: true,
        ..method(
            "apply_freq_dep_pb",
            &[
                param("cubename", K::Text, D::Text("")),
                param("mtname", K::Text, D::Text("")),
                param("pblimit", K::Float, D::Float(0.2)),
            ],
            R::Bool,
            S::NotYetImplemented,
        )
    },
    method(
        "checkgridparams",
        &[param("gridpars", K::Record, D::EmptyRecord)],
        R::Record,
        S::NotYetImplemented,
    ),
    method(
        "checkimageparams",
        &[param("impars", K::Record, D::EmptyRecord)],
        R::Record,
        S::NotYetImplemented,
    ),
    method(
        "checkselectionparams",
        &[param("selpars", K::Record, D::EmptyRecord)],
        R::Record,
        S::NotYetImplemented,
    ),
    method(
        "contdatapartition",
        &[
            param("selpars", K::Record, D::EmptyRecord),
            param("npart", K::Int, D::Int(1)),
        ],
        R::Record,
        S::NotYetImplemented,
    ),
    Method {
        mutating: true,
        ..method(
            "cube_to_taylor_sum",
            &[
                param("cubename", K::Text, D::Text("")),
                param("mtname", K::Text, D::Text("")),
                param("nterms", K::Int, D::Int(2)),
                param("reffreq", K::Text, D::Text("")),
                param("imtype", K::Int, D::Int(0)),
                param("pblimit", K::Float, D::Float(0.2)),
            ],
            R::Bool,
            S::NotYetImplemented,
        )
    },
    method(
        "cubedataimagepartition",
        &[
            param("selpars", K::Record, D::EmptyRecord),
            param("incsys", K::Record, D::EmptyRecord),
            param("npart", K::Int, D::Int(1)),
            param("nchannel", K::Int, D::Int(1)),
        ],
        R::Record,
        S::NotYetImplemented,
    ),
    method(
        "cubedatapartition",
        &[
            param("selpars", K::Record, D::EmptyRecord),
            param("npart", K::Int, D::Int(1)),
            param("fstart", K::Any, D::Empty),
            param("fend", K::Any, D::Empty),
            param("frame", K::Text, D::Text("LSRK")),
        ],
        R::Record,
        S::NotYetImplemented,
    ),
    method(
        "cubeimagepartition",
        &[
            param("impars", K::Record, D::EmptyRecord),
            param("npart", K::Int, D::Int(1)),
        ],
        R::Record,
        S::NotYetImplemented,
    ),
    Method {
        mutating: true,
        ..method("done", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method(
            "fitPsfBeam",
            &[
                param("imagename", K::Text, D::Text("")),
                param("nterms", K::Int, D::Int(1)),
                param("psfcutoff", K::Float, D::Float(0.35)),
            ],
            R::Bool,
            S::Partial,
        )
    },
    method(
        "getOptimumSize",
        &[param("size", K::Int, D::Int(100))],
        R::Int,
        S::Implemented,
    ),
    Method {
        mutating: true,
        ..method(
            "remove_freq_dep_pb",
            &[
                param("cubename", K::Text, D::Text("")),
                param("mtname", K::Text, D::Text("")),
                param("pblimit", K::Float, D::Float(0.2)),
            ],
            R::Bool,
            S::NotYetImplemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "taylor_coeffs_to_cube",
            &[
                param("cubename", K::Text, D::Text("")),
                param("mtname", K::Text, D::Text("")),
                param("nterms", K::Int, D::Int(2)),
                param("reffreq", K::Text, D::Text("")),
            ],
            R::Bool,
            S::NotYetImplemented,
        )
    },
    method(
        "updateimpars",
        &[param("impars", K::Record, D::EmptyRecord)],
        R::Record,
        S::NotYetImplemented,
    ),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesisutils",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
