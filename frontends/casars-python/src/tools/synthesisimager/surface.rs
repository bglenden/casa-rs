// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesisimager signatures.
use crate::tools::surface::{
    Argument::{Bool, Empty, EmptyRecord, Float, Int, Text, Texts},
    Kind as K, Method, Returns as R, Status, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method("apparentsens", &[], R::Record)
        .status(Status::Partial)
        .mutating(),
    method(
        "defineimage",
        &[("impars", EmptyRecord), ("gridpars", EmptyRecord)],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method("done", &[], R::Bool).mutating(),
    method("drygridding", &[("cflist", Texts(&[""]))], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("estimatememory", &[], R::Int)
        .status(Status::Partial)
        .mutating(),
    method("executemajorcycle", &[("controls", EmptyRecord)], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method(
        "fillcfcache",
        &[
            ("cflist", Texts(&[""])),
            ("ftmname", Text("")),
            ("cfcpath", Text("")),
            ("pstermon", Bool(false)),
            ("atermon", Bool(true)),
            ("conjbeams", Bool(false)),
        ],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method(
        "getImageName",
        &[
            ("facetId", Int(0)),
            ("imageId", Text("IMAGE")),
            ("taylorTerm", Int(0)),
        ],
        R::Text,
    )
    .status(Status::Partial)
    .mutating(),
    method("getcsys", &[], R::Record)
        .status(Status::Partial)
        .mutating(),
    method("getimstore", &[("id", Int(0))], R::Any)
        .status(Status::Partial)
        .mutating(),
    method("getweightdensity", &[], R::Text)
        .status(Status::Partial)
        .mutating(),
    method("hpg_enabled", &[], R::Bool).mutating(),
    method("inithpg", &[], R::Bool)
        .status(Status::NotYetImplemented)
        .mutating(),
    method("initmpi", &[], R::Bool)
        .status(Status::NotYetImplemented)
        .mutating(),
    method(
        "makeimage",
        &[
            ("type", Text("observed")),
            ("image", Text("")),
            ("compleximage", Text("")),
            ("model", Int(0)),
        ],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method("makepb", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("makepsf", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("makesdimage", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("makesdpsf", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("normalizerinfo", &[("normpars", EmptyRecord)], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("predictmodel", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("releasempi", &[], R::Bool)
        .status(Status::NotYetImplemented)
        .mutating(),
    method("reloadcfcache", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("selectdata", &[("selpars", EmptyRecord)], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method(
        "setdata",
        &[
            ("msname", Text("")),
            ("spw", Text("")),
            ("freqbeg", Text("")),
            ("freqend", Text("")),
            ("freqframe", Text("LSRK")),
            ("field", Text("")),
            ("antenna", Text("")),
            ("timestr", Text("")),
            ("scan", Text("")),
            ("obs", Text("")),
            ("state", Text("")),
            ("uvdist", Text("")),
            ("taql", Text("")),
            ("usescratch", Bool(false)),
            ("readonly", Bool(false)),
            ("incrmodel", Bool(false)),
        ],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method(
        "setimage",
        &[
            ("imagename", Text("")),
            ("nx", Int(128)),
            ("ny", Int(-1)),
            ("cellx", Empty(K::Any)),
            ("celly", Empty(K::Any)),
            ("stokes", Text("I")),
            ("phasecenter", Empty(K::Any)),
            ("nchan", Int(-1)),
            ("freqstart", Empty(K::Any)),
            ("freqstep", Empty(K::Any)),
            ("restfreq", Empty(K::Any)),
            ("facets", Int(1)),
            ("ftmachine", Text("gridft")),
            ("ntaylorterms", Int(1)),
            ("reffreq", Empty(K::Any)),
            ("projection", Text("SIN")),
            ("distance", Empty(K::Any)),
            ("freqframe", Text("LSRK")),
            ("tracksource", Bool(false)),
            ("trackdir", Empty(K::Any)),
            ("overwrite", Bool(true)),
            ("padding", Float(1.0)),
            ("useautocorr", Bool(false)),
            ("usedoubleprec", Bool(true)),
            ("wprojplanes", Int(1)),
            ("convfunc", Text("SF")),
            ("startmodel", Text("")),
            ("aterm", Bool(true)),
            ("psterm", Bool(true)),
            ("mterm", Bool(false)),
            ("wbawp", Bool(true)),
            ("cfcache", Text("")),
            ("usepointing", Bool(false)),
            ("pointingoffsetsigdev", Empty(K::Any)),
            ("dopbcorr", Bool(true)),
            ("conjbeams", Bool(false)),
            ("computepastep", Float(360.0)),
            ("rotatepastep", Float(5.0)),
        ],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method("setweightdensity", &[("type", Text(""))], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method(
        "setweighting",
        &[
            ("type", Text("natural")),
            ("rmode", Text("norm")),
            ("noise", Empty(K::Any)),
            ("robust", Float(0.0)),
            ("fieldofview", Empty(K::Any)),
            ("npixels", Int(0)),
            ("multifield", Bool(false)),
            ("usecubebriggs", Bool(false)),
            ("uvtaper", Empty(K::Any)),
        ],
        R::Bool,
    )
    .status(Status::Partial)
    .mutating(),
    method("tuneselectdata", &[], R::Record)
        .status(Status::Partial)
        .mutating(),
    method("unlockimages", &[("imagefieldid", Int(0))], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("updatenchan", &[], R::Int)
        .status(Status::Partial)
        .mutating(),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesisimager",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
