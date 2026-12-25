// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `coordsys` tool's surface: every method of CASA's installed `coordsys`
//! binding (69) with its parameters and effective defaults (CASA
//! 6.7.6.14), in the shared [`crate::tools::surface`] form.
//!
//! `python/tests/test_tools_casa_inventory.py` keeps this table, the pyo3
//! declarations in [`super`] and the installed CASA binding
//! (`python/tests/data/casa_coordsys_signatures.json`) in step.

use crate::tools::surface::{
    Argument::{Bool, Bools, Empty, Floats, Int, Ints, Required, Text, Texts},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

/// Every public method of CASA's installed `coordsys` binding.
const METHODS: &[Method] = &[
    method(
        "addcoordinate",
        &[
            ("direction", Bool(false)),
            ("spectral", Bool(false)),
            ("stokes", Empty(K::Any)),
            ("linear", Int(0)),
            ("tabular", Bool(false)),
        ],
        R::Any,
    ),
    method("axesmap", &[("toworld", Bool(true))], R::Any),
    method("axiscoordinatetypes", &[("world", Bool(true))], R::Any),
    method("conversiontype", &[("type", Text("direction"))], R::Any),
    method(
        "convert",
        &[
            ("coordin", Required(K::Any)),
            ("absin", Bools(&[true])),
            ("dopplerin", Text("radio")),
            ("unitsin", Texts(&["Native"])),
            ("absout", Bools(&[true])),
            ("dopplerout", Text("radio")),
            ("unitsout", Texts(&["Native"])),
            ("shape", Ints(&[-1])),
        ],
        R::Any,
    ),
    method("convertdirection", &[("frame", Required(K::Any))], R::Any),
    method(
        "convertmany",
        &[
            ("coordin", Empty(K::Any)),
            ("absin", Bools(&[true])),
            ("dopplerin", Text("radio")),
            ("unitsin", Texts(&["Native"])),
            ("absout", Bools(&[true])),
            ("dopplerout", Text("radio")),
            ("unitsout", Texts(&["Native"])),
            ("shape", Ints(&[-1])),
        ],
        R::Any,
    ),
    method("coordinatetype", &[("which", Int(-1))], R::Any),
    method("copy", &[], R::Any),
    method("done", &[], R::Any),
    method("epoch", &[], R::Any),
    method(
        "findaxis",
        &[("world", Bool(true)), ("axis", Int(0))],
        R::Any,
    ),
    method(
        "findaxisbyname",
        &[("axisname", Text("")), ("allowfriendlyname", Bool(true))],
        R::Any,
    ),
    method(
        "findcoordinate",
        &[("type", Text("direction")), ("which", Int(0))],
        R::Any,
    ),
    method(
        "frequencytofrequency",
        &[
            ("value", Required(K::Any)),
            ("frequnit", Text("")),
            ("velocity", Empty(K::Any)),
        ],
        R::Any,
    ),
    method(
        "frequencytovelocity",
        &[
            ("value", Required(K::Any)),
            ("frequnit", Text("")),
            ("doppler", Text("radio")),
            ("velunit", Text("km/s")),
        ],
        R::Any,
    ),
    method("fromrecord", &[("record", Required(K::Any))], R::Any),
    method(
        "getconversiontype",
        &[("type", Text("")), ("showconversion", Bool(true))],
        R::Any,
    ),
    method(
        "increment",
        &[("format", Text("n")), ("type", Text(""))],
        R::Any,
    ),
    method("lineartransform", &[("type", Required(K::Any))], R::Any),
    method("names", &[("type", Text(""))], R::Any),
    method("naxes", &[("world", Bool(true))], R::Any),
    method("ncoordinates", &[], R::Any),
    method(
        "newcoordsys",
        &[
            ("direction", Bool(false)),
            ("spectral", Bool(false)),
            ("stokes", Empty(K::Any)),
            ("linear", Int(0)),
            ("tabular", Bool(false)),
        ],
        R::Any,
    ),
    method("observer", &[], R::Any),
    method("parentname", &[], R::Any),
    method("projection", &[("type", Text(""))], R::Any),
    method(
        "referencecode",
        &[("type", Text("")), ("list", Bool(false))],
        R::Any,
    ),
    method("referencepixel", &[("type", Text(""))], R::Any),
    method(
        "referencevalue",
        &[("format", Text("n")), ("type", Text(""))],
        R::Any,
    ),
    method("reorder", &[("order", Required(K::Any))], R::Any),
    method(
        "replace",
        &[
            ("csys", Required(K::Any)),
            ("whichin", Required(K::Any)),
            ("whichout", Required(K::Any)),
        ],
        R::Any,
    ),
    method("restfrequency", &[], R::Any),
    method(
        "setconversiontype",
        &[("direction", Text("")), ("spectral", Text(""))],
        R::Any,
    ),
    method(
        "setdirection",
        &[
            ("refcode", Text("")),
            ("proj", Text("")),
            ("projpar", Floats(&[-1.0])),
            ("refpix", Floats(&[-1.0])),
            ("refval", Empty(K::Any)),
            ("incr", Empty(K::Any)),
            ("xform", Empty(K::Any)),
            ("poles", Empty(K::Any)),
        ],
        R::Any,
    ),
    method("setepoch", &[("value", Required(K::Any))], R::Any),
    method(
        "setincrement",
        &[("value", Empty(K::Any)), ("type", Text(""))],
        R::Any,
    ),
    method(
        "setlineartransform",
        &[("type", Text("")), ("value", Empty(K::Any))],
        R::Any,
    ),
    method(
        "setnames",
        &[("value", Required(K::Any)), ("type", Text(""))],
        R::Any,
    ),
    method("setobserver", &[("value", Required(K::Any))], R::Any),
    method("setparentname", &[("imagename", Required(K::Any))], R::Any),
    method(
        "setprojection",
        &[("type", Required(K::Any)), ("parameters", Floats(&[-1.0]))],
        R::Any,
    ),
    method(
        "setreferencecode",
        &[
            ("value", Required(K::Any)),
            ("type", Text("direction")),
            ("adjust", Bool(true)),
        ],
        R::Any,
    ),
    method(
        "setreferencelocation",
        &[
            ("pixel", Ints(&[-1])),
            ("world", Empty(K::Any)),
            ("mask", Bools(&[false])),
        ],
        R::Any,
    ),
    method(
        "setreferencepixel",
        &[("value", Required(K::Any)), ("type", Text(""))],
        R::Any,
    ),
    method(
        "setreferencevalue",
        &[("value", Empty(K::Any)), ("type", Text(""))],
        R::Any,
    ),
    method(
        "setrestfrequency",
        &[
            ("value", Empty(K::Any)),
            ("which", Int(0)),
            ("append", Bool(false)),
        ],
        R::Any,
    ),
    method(
        "setspectral",
        &[
            ("refcode", Text("")),
            ("restfreq", Empty(K::Any)),
            ("frequencies", Empty(K::Any)),
            ("doppler", Text("")),
            ("velocities", Empty(K::Any)),
        ],
        R::Any,
    ),
    method("setstokes", &[("stokes", Required(K::Any))], R::Any),
    method(
        "settabular",
        &[
            ("pixel", Floats(&[-1.0])),
            ("world", Floats(&[-1.0])),
            ("which", Int(0)),
        ],
        R::Any,
    ),
    method("settelescope", &[("value", Required(K::Any))], R::Any),
    method(
        "setunits",
        &[
            ("value", Required(K::Any)),
            ("type", Text("")),
            ("overwrite", Bool(false)),
            ("which", Int(-10)),
        ],
        R::Any,
    ),
    method("stokes", &[], R::Any),
    method(
        "subimage",
        &[("originshft", Empty(K::Any)), ("newshape", Empty(K::Any))],
        R::Any,
    ),
    method(
        "summary",
        &[("doppler", Text("RADIO")), ("list", Bool(true))],
        R::Any,
    ),
    method("telescope", &[], R::Any),
    method(
        "toabs",
        &[("value", Empty(K::Any)), ("isworld", Int(-1))],
        R::Any,
    ),
    method(
        "toabsmany",
        &[("value", Empty(K::Any)), ("isworld", Int(-1))],
        R::Any,
    ),
    method("topixel", &[("value", Empty(K::Any))], R::Any),
    method("topixelmany", &[("value", Empty(K::Any))], R::Any),
    method("torecord", &[], R::Any),
    method(
        "torel",
        &[("value", Empty(K::Any)), ("isworld", Int(-1))],
        R::Any,
    ),
    method(
        "torelmany",
        &[("value", Empty(K::Any)), ("isworld", Int(-1))],
        R::Any,
    ),
    method(
        "toworld",
        &[("value", Empty(K::Any)), ("format", Text("n"))],
        R::Any,
    ),
    method("toworldmany", &[("value", Empty(K::Any))], R::Any),
    method("transpose", &[("order", Required(K::Any))], R::Any),
    method("type", &[], R::Any),
    method("units", &[("type", Text(""))], R::Any),
    method(
        "velocitytofrequency",
        &[
            ("value", Required(K::Any)),
            ("frequnit", Text("")),
            ("doppler", Text("radio")),
            ("velunit", Text("km/s")),
        ],
        R::Any,
    ),
];

/// The `coordsys` tool's surface.
pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "coordsys",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["done"],
};
