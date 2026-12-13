// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesisimager signatures.
use crate::tools::surface::{
    CasaDefault as D, Kind as K, Method, Returns as R, Status as S, ToolSurface, method, param,
};

const METHODS: &[Method] = &[
    Method {
        mutating: true,
        ..method("apparentsens", &[], R::Record, S::NotYetImplemented)
    },
    Method {
        mutating: true,
        ..method(
            "defineimage",
            &[
                param("impars", K::Record, D::EmptyRecord),
                param("gridpars", K::Record, D::EmptyRecord),
            ],
            R::Bool,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method("done", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method(
            "drygridding",
            &[param("cflist", K::Texts, D::Texts(&[""]))],
            R::Bool,
            S::NotYetImplemented,
        )
    },
    Method {
        mutating: true,
        ..method("estimatememory", &[], R::Int, S::NotYetImplemented)
    },
    Method {
        mutating: true,
        ..method(
            "executemajorcycle",
            &[param("controls", K::Record, D::EmptyRecord)],
            R::Bool,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method(
            "fillcfcache",
            &[
                param("cflist", K::Texts, D::Texts(&[""])),
                param("ftmname", K::Text, D::Text("")),
                param("cfcpath", K::Text, D::Text("")),
                param("pstermon", K::Bool, D::Bool(false)),
                param("atermon", K::Bool, D::Bool(true)),
                param("conjbeams", K::Bool, D::Bool(false)),
            ],
            R::Bool,
            S::NotYetImplemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "getImageName",
            &[
                param("facetId", K::Int, D::Int(0)),
                param("imageId", K::Text, D::Text("IMAGE")),
                param("taylorTerm", K::Int, D::Int(0)),
            ],
            R::Text,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method("getcsys", &[], R::Record, S::Partial)
    },
    Method {
        mutating: true,
        ..method(
            "getimstore",
            &[param("id", K::Int, D::Int(0))],
            R::Any,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method("getweightdensity", &[], R::Text, S::NotYetImplemented)
    },
    Method {
        mutating: true,
        ..method("hpg_enabled", &[], R::Bool, S::Implemented)
    },
    Method {
        mutating: true,
        ..method("inithpg", &[], R::Bool, S::NotYetImplemented)
    },
    Method {
        mutating: true,
        ..method("initmpi", &[], R::Bool, S::NotYetImplemented)
    },
    Method {
        mutating: true,
        ..method(
            "makeimage",
            &[
                param("type", K::Text, D::Text("observed")),
                param("image", K::Text, D::Text("")),
                param("compleximage", K::Text, D::Text("")),
                param("model", K::Int, D::Int(0)),
            ],
            R::Bool,
            S::NotYetImplemented,
        )
    },
    Method {
        mutating: true,
        ..method("makepb", &[], R::Bool, S::Partial)
    },
    Method {
        mutating: true,
        ..method("makepsf", &[], R::Bool, S::Partial)
    },
    Method {
        mutating: true,
        ..method("makesdimage", &[], R::Bool, S::NotYetImplemented)
    },
    Method {
        mutating: true,
        ..method("makesdpsf", &[], R::Bool, S::NotYetImplemented)
    },
    Method {
        mutating: true,
        ..method(
            "normalizerinfo",
            &[param("normpars", K::Record, D::EmptyRecord)],
            R::Bool,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method("predictmodel", &[], R::Bool, S::Partial)
    },
    Method {
        mutating: true,
        ..method("releasempi", &[], R::Bool, S::NotYetImplemented)
    },
    Method {
        mutating: true,
        ..method("reloadcfcache", &[], R::Bool, S::NotYetImplemented)
    },
    Method {
        mutating: true,
        ..method(
            "selectdata",
            &[param("selpars", K::Record, D::EmptyRecord)],
            R::Bool,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method(
            "setdata",
            &[
                param("msname", K::Text, D::Text("")),
                param("spw", K::Text, D::Text("")),
                param("freqbeg", K::Text, D::Text("")),
                param("freqend", K::Text, D::Text("")),
                param("freqframe", K::Text, D::Text("LSRK")),
                param("field", K::Text, D::Text("")),
                param("antenna", K::Text, D::Text("")),
                param("timestr", K::Text, D::Text("")),
                param("scan", K::Text, D::Text("")),
                param("obs", K::Text, D::Text("")),
                param("state", K::Text, D::Text("")),
                param("uvdist", K::Text, D::Text("")),
                param("taql", K::Text, D::Text("")),
                param("usescratch", K::Bool, D::Bool(false)),
                param("readonly", K::Bool, D::Bool(false)),
                param("incrmodel", K::Bool, D::Bool(false)),
            ],
            R::Bool,
            S::NotYetImplemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "setimage",
            &[
                param("imagename", K::Text, D::Text("")),
                param("nx", K::Int, D::Int(128)),
                param("ny", K::Int, D::Int(-1)),
                param("cellx", K::Any, D::Empty),
                param("celly", K::Any, D::Empty),
                param("stokes", K::Text, D::Text("I")),
                param("phasecenter", K::Any, D::Empty),
                param("nchan", K::Int, D::Int(-1)),
                param("freqstart", K::Any, D::Empty),
                param("freqstep", K::Any, D::Empty),
                param("restfreq", K::Any, D::Empty),
                param("facets", K::Int, D::Int(1)),
                param("ftmachine", K::Text, D::Text("gridft")),
                param("ntaylorterms", K::Int, D::Int(1)),
                param("reffreq", K::Any, D::Empty),
                param("projection", K::Text, D::Text("SIN")),
                param("distance", K::Any, D::Empty),
                param("freqframe", K::Text, D::Text("LSRK")),
                param("tracksource", K::Bool, D::Bool(false)),
                param("trackdir", K::Any, D::Empty),
                param("overwrite", K::Bool, D::Bool(true)),
                param("padding", K::Float, D::Float(1.0)),
                param("useautocorr", K::Bool, D::Bool(false)),
                param("usedoubleprec", K::Bool, D::Bool(true)),
                param("wprojplanes", K::Int, D::Int(1)),
                param("convfunc", K::Text, D::Text("SF")),
                param("startmodel", K::Text, D::Text("")),
                param("aterm", K::Bool, D::Bool(true)),
                param("psterm", K::Bool, D::Bool(true)),
                param("mterm", K::Bool, D::Bool(false)),
                param("wbawp", K::Bool, D::Bool(true)),
                param("cfcache", K::Text, D::Text("")),
                param("usepointing", K::Bool, D::Bool(false)),
                param("pointingoffsetsigdev", K::Any, D::Empty),
                param("dopbcorr", K::Bool, D::Bool(true)),
                param("conjbeams", K::Bool, D::Bool(false)),
                param("computepastep", K::Float, D::Float(360.0)),
                param("rotatepastep", K::Float, D::Float(5.0)),
            ],
            R::Bool,
            S::NotYetImplemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "setweightdensity",
            &[param("type", K::Text, D::Text(""))],
            R::Bool,
            S::NotYetImplemented,
        )
    },
    Method {
        mutating: true,
        ..method(
            "setweighting",
            &[
                param("type", K::Text, D::Text("natural")),
                param("rmode", K::Text, D::Text("norm")),
                param("noise", K::Any, D::Empty),
                param("robust", K::Float, D::Float(0.0)),
                param("fieldofview", K::Any, D::Empty),
                param("npixels", K::Int, D::Int(0)),
                param("multifield", K::Bool, D::Bool(false)),
                param("usecubebriggs", K::Bool, D::Bool(false)),
                param("uvtaper", K::Any, D::Empty),
            ],
            R::Bool,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method("tuneselectdata", &[], R::Record, S::NotYetImplemented)
    },
    Method {
        mutating: true,
        ..method(
            "unlockimages",
            &[param("imagefieldid", K::Int, D::Int(0))],
            R::Bool,
            S::Partial,
        )
    },
    Method {
        mutating: true,
        ..method("updatenchan", &[], R::Int, S::Partial)
    },
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesisimager",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
