#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Publish the upstream inventory with implementation status from the native bindings."""

from __future__ import annotations

import argparse
import json
import runpy
from pathlib import Path

import casa_compat_semantics as semantics

inventory = runpy.run_path(str(Path(__file__).with_name("check-casa-inventory.py")))
PAGE = inventory["REPO_ROOT"] / "docs/casa-coverage.md"
COMPAT = "https://bglenden.github.io/casa-rs/reference/casa-compatibility/"
ISSUES = "https://github.com/bglenden/casa-rs/issues"
STATUS = {
    "implemented": "Implemented",
    "partial": "Partial",
    "not_yet_implemented": "Not implemented",
    "disabled_in_casa": "Disabled in CASA",
    "deprecated_in_casa": "Deprecated in CASA",
}
# These two classes have no method-status record in the object schema.
EXTRA = {
    "tablerow": dict.fromkeys(("get", "iswritable", "put", "done"), "Implemented"),
    "msuvbinner": {"selectdata": "Partial", "setoutputms": "Implemented", "filloutputms": "Implemented"},
}
SCOPE = {
    "imager": "Legacy imager. See also [synthesisimager](#synthesisimager).",
    "msuvbinner": "Import from `casars.tools.msuvbinner`. Selection excludes baseline, scan and UV range.",
    "iterbotsink": "Headless iteration control. Pause is limited to the idle state.",
    "synthesisimager": (
        "Single field, standard, W-projection, mosaic, single-dish and AW-projection "
        "(`awproject`, `I`/`RR`/`LL`/`V`) gridders (`selectdata`/`setdata`, "
        "`defineimage`/`setimage`, `tuneselectdata`, `estimatememory`); natural, uniform or "
        "Briggs weighting; standalone `makeimage`, `makesdimage` and `makesdpsf`; "
        "CASA-compatible CF caches via `drygridding`, `fillcfcache` and `reloadcfcache`. "
        "Continuum density exchange uses one untapered grid. No MPI or HPG."
    ),
    "synthesisnormalizer": (
        "Single-term, multi-term (`mtmfs`), faceted, cube, and multi-map/tapered/Briggs density normalization on matching grids. "
        "No MPI or automatic model regridding."
    ),
    "synthesisdeconvolver": "Högbom, Clark and two-term point-scale MT-MFS. No interactive viewer.",
}


def names(items):
    return ", ".join(f"`{name}`" for name in items)


def explanation(reason):
    parts = reason.split("; ")
    return ". ".join(part if i == 0 or part.startswith("casa-rs") else part[:1].upper() + part[1:]
                     for i, part in enumerate(parts))


def task_rows(index, reasons):
    surfaces = inventory["load_surfaces"]()
    tasks = inventory["load_inventory"]()
    for task in sorted(set(tasks) | set(index["unimplemented_tasks"])):
        if task not in tasks:
            reason = explanation(reasons["tasks"][task]["reason"])
            yield f"| `{task}` | Not implemented | {reason} |"
            continue
        bindings = {b["name"]: b for b in surfaces[task]["bindings"]}
        path = inventory["SEMANTICS"] / f"{task}.json"
        notes = []
        partial = False
        if path.exists():
            params = json.loads(path.read_text(encoding="utf-8"))["parameters"]
            statuses = [semantics.implementation(bindings.get(k), v) for k, v in params.items()]
            partial = any(status != "Implemented" for status in statuses)
            notes.append(f"[Parameter review]({COMPAT}#{task})")
        else:
            notes.append("Entry point verified. Parameter review pending.")
        for conditional, label in [(False, "Default only"), (True, "Conditional limits")]:
            limited = [k for k, b in bindings.items() if b.get("unimplemented")
                       and ("applies_when" in b["unimplemented"]) == conditional]
            if limited:
                partial = True
                notes.append(f"{label} on {names(limited)}.")
        if task == "sdintimaging":
            notes.append("Stokes I. Use an explicit channel count for multi-term MFS.")
        if task == "importasdm":
            notes.append("Eager import of selected fixed-field scans.")
        state = "Partial" if partial else "Implemented" if path.exists() else "Available"
        yield f"| `{task}` | {state} | {' '.join(notes)} |"


def upstream_methods(index):
    methods = {k: set(v["methods"]) for k, v in inventory["load_tool_signatures"]().items()}
    for tool, additional in index["additional_tool_methods"].items():
        methods.setdefault(tool, set()).update(additional)
    expected = set(index["tools"] + index["unimplemented_tools"]) | {"simutil", "msuvbinner"}
    if set(methods) != expected:
        raise ValueError(f"Missing or unexpected classes: {set(methods) ^ expected}")
    return methods


def classify(tool, methods, objects, omitted):
    if tool in omitted:
        return dict.fromkeys(methods, "Not implemented")
    if tool in EXTRA:
        result = EXTRA[tool].copy()
    elif tool == "simutil":
        result = {}
    else:
        result = {k: STATUS[v] for k, v in objects[tool]["method_status"].items() if k in methods}
        if tool == "imager":
            result.update(dict.fromkeys(methods - result.keys(), "Not implemented"))
    review = inventory["SEMANTICS"] / "tools" / f"{tool}.json"
    if review.exists():
        data = json.loads(review.read_text(encoding="utf-8"))
        result.update({k: v["status"] for k, v in data["methods"].items()})
    if methods != result.keys() or set(result.values()) - set(STATUS.values()):
        raise ValueError(f"Unclassified methods for {tool}: {methods ^ result.keys()}")
    return result


def render(objects):
    index = json.loads((inventory["INVENTORY"] / "inventory.json").read_text(encoding="utf-8"))
    omitted = index["unimplemented_tools"]
    reasons = inventory["load_unimplemented_reasons"](index["unimplemented_tasks"], omitted)
    methods = upstream_methods(index)
    tasks = list(task_rows(index, reasons))
    classes = index["tools"] + omitted
    count = sum(len(methods[k]) for k in classes)
    rows, sections = [], []
    for tool in sorted(methods):
        mapping = classify(tool, methods[tool], objects, omitted)
        labels = list(STATUS.values())
        groups = [sorted(k for k, v in mapping.items() if v == label) for label in labels]
        counts = " | ".join(str(len(group)) for group in groups)
        rows.append(f"| [{tool}](#{tool}) | {len(mapping)} | {counts} |")
        sections.extend([f"### {tool}", ""])
        note = reasons["tools"][tool]["reason"] if tool in omitted else SCOPE.get(tool)
        if note:
            sections.extend([explanation(note), ""])
        sections.extend(["| Status | Methods |", "| --- | --- |"])
        for label, group in zip(labels, groups):
            for start in range(0, len(group), 10):
                sections.append(f"| {label} | {names(group[start:start+10])} |")
        sections.append("")
    return "\n".join([
        "# CASA task and tool coverage", "",
        f"CASA {index['casa_version']} · {len(tasks)} tasks including `plotms` · "
        f"{len(classes)} top-level tool classes with {count:,} public methods. "
        "The tables also list the `msuvbinner` submodule and the `simutil` Python helper separately.", "",
        "Use [tasks](#tasks) to check a call or [tools](#tools) to find a method. "
        f"The [compatibility reference]({COMPAT}) gives signatures, reviewed parameters and evidence. "
        "R1.1 covers headless use. MPI, HPG and interactive GUI workflows are outside this profile.", "",
        "- **Implemented** covers the declared behavior of a reviewed task or a supported method. "
        "A method without a separate review uses the binding's declared scope.",
        "- **Partial** means some inputs or modes are unsupported. Default-only parameters reject non-default values.",
        "- **Available** means the task has a native entry point and lacks a full parameter review. "
        "A matching signature alone does not establish scientific equivalence.",
        "- **Not implemented** includes missing entry points and explicit refusals. "
        "Disabled and deprecated methods in CASA are counted separately.", "",
        "## Tasks", "", "| Task | Status | Scope and evidence |", "| --- | --- | --- |", *tasks, "",
        "## Tools", "",
        "Select a class to see every public method grouped by status. "
        "Counts exclude Python internals, constructors and casa-rs extensions.", "",
        "| Class | Total | Implemented | Partial | Not implemented | Disabled in CASA | Deprecated in CASA |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |", *rows, "",
        "## Methods", "", *sections,
        "<!-- Generated with the built package by python scripts/generate-casa-coverage.py --write -->", "",
    ])


if __name__ == "__main__":
    from casars.data import schema_bundle

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    page = render(schema_bundle()["annotations"]["python"]["objects"])
    if args.write:
        PAGE.write_text(page, encoding="utf-8")
    elif page != PAGE.read_text(encoding="utf-8"):
        raise SystemExit("Regenerate docs/casa-coverage.md using --write")
