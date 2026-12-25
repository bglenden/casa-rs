// SPDX-License-Identifier: LGPL-3.0-or-later
//! Installed CASA 6.7.6.14 synthesisdeconvolver signatures.
use crate::tools::surface::{
    Argument::{EmptyRecord, Ints},
    Method, Returns as R, Status, ToolSurface, method,
};

const METHODS: &[Method] = &[
    method("checkrestoringbeam", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("done", &[], R::Bool).mutating(),
    method("estimatememory", &[("imsize", Ints(&[]))], R::Int)
        .status(Status::Partial)
        .mutating(),
    method(
        "executeminorcycle",
        &[("iterbotrecord", EmptyRecord)],
        R::Record,
    )
    .status(Status::Partial)
    .mutating(),
    method("initminorcycle", &[], R::Record)
        .status(Status::Partial)
        .mutating(),
    method(
        "interactivegui",
        &[("iterbotrecord", EmptyRecord)],
        R::Record,
    )
    .status(Status::NotYetImplemented)
    .mutating(),
    method("pbcor", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("restore", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("setupdeconvolution", &[("decpars", EmptyRecord)], R::Bool)
        .status(Status::Partial)
        .mutating(),
    method("setupmask", &[], R::Bool)
        .status(Status::Partial)
        .mutating(),
];

pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "synthesisdeconvolver",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
