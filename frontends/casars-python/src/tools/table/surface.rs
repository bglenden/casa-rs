// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `table` tool's surface: every method of CASA's installed `table`
//! binding (83) with its parameters and effective defaults (CASA
//! 6.7.6.14), in the shared [`crate::tools::surface`] form.
//!
//! `python/tests/test_tools_casa_inventory.py` keeps this table, the pyo3
//! declarations in [`super`] and the installed CASA binding
//! (`python/tests/data/casa_table_signatures.json`) in step.

use crate::tools::surface::{
    Argument::{Bool, Empty, EmptyRecord, Int, Ints, Required, Text},
    Kind as K, Method, Returns as R, ToolSurface, method,
};

/// Every public method of CASA's installed `table` binding.
const METHODS: &[Method] = &[
    method(
        "addcols",
        &[("desc", Required(K::Any)), ("dminfo", EmptyRecord)],
        R::Any,
    ),
    method("addreadmeline", &[("value", Required(K::Any))], R::Any),
    method("addrows", &[("nrow", Int(1))], R::Any),
    method("browse", &[], R::Any),
    method(
        "calc",
        &[
            ("expr", Required(K::Any)),
            ("prefix", Text("using style base0, endincl, fortranorder")),
            ("showtaql", Bool(false)),
        ],
        R::Any,
    ),
    method("clearlocks", &[], R::Any),
    method("close", &[], R::Any),
    method("colarraytype", &[("columnname", Required(K::Any))], R::Any),
    method("coldatatype", &[("columnname", Required(K::Any))], R::Any),
    method(
        "colfieldnames",
        &[("columnname", Required(K::Any)), ("keyword", Text(""))],
        R::Any,
    ),
    method(
        "colkeywordnames",
        &[("columnname", Required(K::Any))],
        R::Any,
    ),
    method("colnames", &[], R::Any),
    method(
        "copy",
        &[
            ("newtablename", Required(K::Any)),
            ("deep", Bool(false)),
            ("valuecopy", Bool(false)),
            ("dminfo", EmptyRecord),
            ("endian", Text("aipsrc")),
            ("memorytable", Bool(false)),
            ("returnobject", Bool(false)),
            ("norows", Bool(false)),
        ],
        R::Any,
    ),
    method(
        "copyrows",
        &[
            ("outtable", Required(K::Any)),
            ("startrowin", Int(0)),
            ("startrowout", Int(-1)),
            ("nrow", Int(-1)),
        ],
        R::Any,
    ),
    method(
        "create",
        &[
            ("tablename", Text("")),
            ("tabledesc", EmptyRecord),
            ("lockoptions", EmptyRecord),
            ("endianformat", Text("")),
            ("memtype", Text("")),
            ("nrow", Int(0)),
            ("dminfo", EmptyRecord),
        ],
        R::Any,
    ),
    method(
        "createmultitable",
        &[
            ("outputTableName", Required(K::Any)),
            ("tables", Required(K::Any)),
            ("subdirname", Required(K::Any)),
        ],
        R::Any,
    ),
    method("datachanged", &[], R::Any),
    method("done", &[], R::Any),
    method("endianformat", &[], R::Any),
    method("fieldnames", &[("keyword", Text(""))], R::Any),
    method("flush", &[], R::Any),
    method(
        "fromASDM",
        &[
            ("tablename", Required(K::Any)),
            ("xmlfile", Required(K::Any)),
        ],
        R::Any,
    ),
    method(
        "fromascii",
        &[
            ("tablename", Required(K::Any)),
            ("asciifile", Required(K::Any)),
            ("headerfile", Text("")),
            ("autoheader", Bool(false)),
            ("autoshape", Ints(&[-1])),
            ("sep", Text("")),
            ("commentmarker", Text("")),
            ("firstline", Int(0)),
            ("lastline", Int(-1)),
            ("nomodify", Bool(true)),
            ("columnnames", Empty(K::Any)),
            ("datatypes", Empty(K::Any)),
        ],
        R::Any,
    ),
    method(
        "fromfits",
        &[
            ("tablename", Required(K::Any)),
            ("fitsfile", Required(K::Any)),
            ("whichhdu", Int(1)),
            ("storage", Text("standard")),
            ("convention", Text("none")),
            ("nomodify", Bool(true)),
            ("ack", Bool(true)),
        ],
        R::Any,
    ),
    method(
        "getcell",
        &[("columnname", Required(K::Any)), ("rownr", Int(0))],
        R::Any,
    ),
    method(
        "getcellslice",
        &[
            ("columnname", Required(K::Any)),
            ("rownr", Required(K::Any)),
            ("blc", Required(K::Any)),
            ("trc", Required(K::Any)),
            ("incr", Ints(&[1])),
        ],
        R::Any,
    ),
    method(
        "getcol",
        &[
            ("columnname", Required(K::Any)),
            ("startrow", Int(0)),
            ("nrow", Int(-1)),
            ("rowincr", Int(1)),
        ],
        R::Any,
    ),
    method("getcoldesc", &[("columnname", Required(K::Any))], R::Any),
    method(
        "getcoliter",
        &[
            ("columnname", Required(K::Any)),
            ("startrow", Int(0)),
            ("nrow", Int(-1)),
            ("rowincr", Int(1)),
            ("torecord", Bool(false)),
        ],
        R::Any,
    ),
    method(
        "getcolkeyword",
        &[("columnname", Required(K::Any)), ("keyword", Empty(K::Any))],
        R::Any,
    ),
    method(
        "getcolkeywords",
        &[("columnname", Required(K::Any))],
        R::Any,
    ),
    method(
        "getcolshapestring",
        &[
            ("columnname", Required(K::Any)),
            ("startrow", Int(0)),
            ("nrow", Int(-1)),
            ("rowincr", Int(1)),
        ],
        R::Any,
    ),
    method(
        "getcolslice",
        &[
            ("columnname", Required(K::Any)),
            ("blc", Required(K::Any)),
            ("trc", Required(K::Any)),
            ("incr", Required(K::Any)),
            ("startrow", Int(0)),
            ("nrow", Int(-1)),
            ("rowincr", Int(1)),
        ],
        R::Any,
    ),
    method("getdesc", &[("actual", Bool(true))], R::Any),
    method("getdminfo", &[], R::Any),
    method("getkeyword", &[("keyword", Empty(K::Any))], R::Any),
    method("getkeywords", &[], R::Any),
    method(
        "getvarcol",
        &[
            ("columnname", Required(K::Any)),
            ("startrow", Int(0)),
            ("nrow", Int(-1)),
            ("rowincr", Int(1)),
        ],
        R::Any,
    ),
    method("haslock", &[("write", Bool(true))], R::Any),
    method("info", &[], R::Any),
    method(
        "iscelldefined",
        &[("columnname", Required(K::Any)), ("rownr", Int(0))],
        R::Any,
    ),
    method("ismultiused", &[("checksubtables", Bool(false))], R::Any),
    method("isopened", &[("tablename", Required(K::Any))], R::Any),
    method("isscalarcol", &[("columnname", Required(K::Any))], R::Any),
    method("isvarcol", &[("columnname", Required(K::Any))], R::Any),
    method("iswritable", &[], R::Any),
    method("keywordnames", &[], R::Any),
    method("listlocks", &[], R::Any),
    method(
        "lock",
        &[("write", Bool(true)), ("nattempts", Int(0))],
        R::Any,
    ),
    method("lockoptions", &[], R::Any),
    method("name", &[], R::Any),
    method("ncols", &[], R::Any),
    method("nrows", &[], R::Any),
    method("ok", &[], R::Any),
    method(
        "open",
        &[
            ("tablename", Text("")),
            ("lockoptions", EmptyRecord),
            ("nomodify", Bool(true)),
        ],
        R::Any,
    ),
    method(
        "putcell",
        &[
            ("columnname", Required(K::Any)),
            ("rownr", Required(K::Any)),
            ("thevalue", Empty(K::Any)),
        ],
        R::Any,
    ),
    method(
        "putcellslice",
        &[
            ("columnname", Required(K::Any)),
            ("rownr", Required(K::Any)),
            ("value", Empty(K::Any)),
            ("blc", Empty(K::Any)),
            ("trc", Empty(K::Any)),
            ("incr", Ints(&[1])),
        ],
        R::Any,
    ),
    method(
        "putcol",
        &[
            ("columnname", Required(K::Any)),
            ("value", Empty(K::Any)),
            ("startrow", Int(0)),
            ("nrow", Int(-1)),
            ("rowincr", Int(1)),
        ],
        R::Any,
    ),
    method(
        "putcolkeyword",
        &[
            ("columnname", Required(K::Any)),
            ("keyword", Empty(K::Any)),
            ("value", Empty(K::Any)),
        ],
        R::Any,
    ),
    method(
        "putcolkeywords",
        &[
            ("columnname", Required(K::Any)),
            ("value", Required(K::Any)),
        ],
        R::Any,
    ),
    method(
        "putcolslice",
        &[
            ("columnname", Required(K::Any)),
            ("value", Empty(K::Any)),
            ("blc", Empty(K::Any)),
            ("trc", Empty(K::Any)),
            ("incr", Ints(&[1])),
            ("startrow", Int(0)),
            ("nrow", Int(-1)),
            ("rowincr", Int(1)),
        ],
        R::Any,
    ),
    method("putinfo", &[("value", Required(K::Any))], R::Any),
    method(
        "putkeyword",
        &[
            ("keyword", Empty(K::Any)),
            ("value", Empty(K::Any)),
            ("makesubrecord", Bool(false)),
        ],
        R::Any,
    ),
    method("putkeywords", &[("value", Required(K::Any))], R::Any),
    method(
        "putvarcol",
        &[
            ("columnname", Required(K::Any)),
            ("value", Required(K::Any)),
            ("startrow", Int(0)),
            ("nrow", Int(-1)),
            ("rowincr", Int(1)),
        ],
        R::Any,
    ),
    method(
        "query",
        &[
            ("query", Text("String")),
            ("name", Text("")),
            ("sortlist", Text("")),
            ("columns", Text("")),
            ("style", Text("")),
        ],
        R::Any,
    ),
    method(
        "removecolkeyword",
        &[("columnname", Required(K::Any)), ("keyword", Empty(K::Any))],
        R::Any,
    ),
    method("removecols", &[("columnames", Required(K::Any))], R::Any),
    method("removekeyword", &[("keyword", Empty(K::Any))], R::Any),
    method("removerows", &[("rownrs", Required(K::Any))], R::Any),
    method(
        "renamecol",
        &[("oldname", Required(K::Any)), ("newname", Required(K::Any))],
        R::Any,
    ),
    method("resync", &[], R::Any),
    method(
        "row",
        &[("columnnames", Empty(K::Any)), ("exclude", Bool(false))],
        R::Any,
    ),
    method(
        "rownumbers",
        &[("tab", EmptyRecord), ("nbytes", Int(0))],
        R::Any,
    ),
    method(
        "selectrows",
        &[("rownrs", Required(K::Any)), ("name", Text(""))],
        R::Any,
    ),
    method(
        "setmaxcachesize",
        &[
            ("columnname", Required(K::Any)),
            ("nbytes", Required(K::Any)),
        ],
        R::Any,
    ),
    method("showcache", &[("verbose", Bool(true))], R::Any),
    method(
        "statistics",
        &[("column", Required(K::Any)), ("complex_value", Text(""))],
        R::Any,
    ),
    method("summary", &[("recurse", Bool(false))], R::Any),
    method("taql", &[("taqlcommand", Text("TaQL expression"))], R::Any),
    method("testincrstman", &[("column", Required(K::Any))], R::Any),
    method(
        "toasciifmt",
        &[
            ("asciifile", Required(K::Any)),
            ("headerfile", Text("")),
            ("columns", Empty(K::Any)),
            ("sep", Text("")),
        ],
        R::Any,
    ),
    method("unlock", &[], R::Any),
];

/// The `table` tool's surface.
pub(crate) const SURFACE: ToolSurface = ToolSurface {
    name: "table",
    module: "casars.tools",
    constructor: &[],
    methods: METHODS,
    lifecycle: &["open", "close", "done"],
};
