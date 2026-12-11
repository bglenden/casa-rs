#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check the CASA task inventory and render casa-rs's compatibility report.

The inventory (`resources/casa-compat/casa-6.7.6.14/`) records each CASA task
casa-rs mimics, as `tools/casa-compat/dump_casa_task_inventory.py` read it
from CASA 6.7.6.14 (#931 4a). This script needs no CASA. It checks that the
fixtures are complete and well formed and that every CASA-named casa-rs
surface has a recorded task. The generated report compares each surface
with its CASA task. It also
lists each CASA class casa-rs presents in Python (the tools and `simutil`),
from the signatures `tools/simulation/dump_casa_tool_signatures.py` recorded
from CASA, with the reviewed method status of those that have a file under
`resources/casa-compat/semantics/tools/`.

    python3 scripts/check-casa-inventory.py           # check (CI)
    python3 scripts/check-casa-inventory.py --report  # print Markdown
    python3 scripts/check-casa-inventory.py --write   # refresh the runtime JSON

Comparing the fixtures with an installed CASA, which compatibility
acceptance requires, is `scripts/test-casa-inventory.sh`.
"""

from __future__ import annotations

import argparse
import ast
import json
import sys
from pathlib import Path
from typing import Any

import casa_compat_semantics

REPO_ROOT = Path(__file__).resolve().parents[1]
CASA_VERSION = "6.7.6.14"
INVENTORY = REPO_ROOT / "resources" / "casa-compat" / f"casa-{CASA_VERSION}"
SURFACES = REPO_ROOT / "surfaces" / "casa-contracts" / "resources" / "parameter-surfaces.json"
DIRECT_TYPES = REPO_ROOT / "surfaces" / "casa-tasks" / "resources" / "casa-direct-types.json"
VALUE_RULES = DIRECT_TYPES.with_name("casa-value-rules.json")
TYPE_UNIONS = DIRECT_TYPES.with_name("casa-type-unions.json")
SINGLE_REQUIRED_PATHS = REPO_ROOT / "surfaces" / "casa-tasks" / "resources" / "casa-single-required-paths.json"
SEMANTICS = REPO_ROOT / "resources" / "casa-compat" / "semantics"
TOOL_SIGNATURES = REPO_ROOT / "frontends" / "casars-python" / "python" / "tests" / "data"
# The CASA classes casa-rs presents outside `casars.tools`: `simutil` is a
# Python helper class of CASA's tasks, not a tool.
TOOL_MODULES = {"simutil": "casars.simutil"}

# The CASA task each casa-rs surface mimics is its contract's `casa_task`, or
# its own name. calibrate, msconvert and msexplore are casa-rs tasks with no
# CASA counterpart.
CASA_RS_ONLY = frozenset({"calibrate", "msconvert", "msexplore"})
PENDING: dict[str, str] = {}


class InventoryError(RuntimeError):
    """The inventory is incomplete or malformed."""


def load_inventory() -> dict[str, dict[str, Any]]:
    index_path = INVENTORY / "inventory.json"
    index = json.loads(index_path.read_text(encoding="utf-8"))
    if index.get("casa_version") != CASA_VERSION:
        raise InventoryError(f"{index_path} records CASA {index.get('casa_version')}, not {CASA_VERSION}")
    tasks = {}
    for name in index["tasks"]:
        path = INVENTORY / "tasks" / f"{name}.json"
        record = json.loads(path.read_text(encoding="utf-8"))
        problems = [
            f"{path}: {key} is missing"
            for key in ("casa_version", "task", "source", "parameters", "defaults_call")
            if key not in record
        ]
        if record.get("task") != name or record.get("casa_version") != CASA_VERSION:
            problems.append(f"{path} records {record.get('task')} from CASA {record.get('casa_version')}")
        names = [parameter.get("name") for parameter in record.get("parameters", [])]
        if len(set(names)) != len(names) or not all(names):
            problems.append(f"{path}: parameter names are missing or repeated")
        for parameter in record.get("parameters", []):
            if "default" not in parameter or "schema" not in parameter:
                problems.append(f"{path}: {parameter.get('name')} lacks its default or schema")
        if problems:
            raise InventoryError("\n".join(problems))
        # Generated wrappers can expose Python's **kwargs plumbing as well as
        # the named task parameters. Only named parameters have task bindings.
        named_parameters = [
            parameter for parameter in record["parameters"]
            if parameter["kind"] not in ("VAR_POSITIONAL", "VAR_KEYWORD")
        ]
        record["variadic_wrapper"] = len(named_parameters) != len(record["parameters"])
        record["parameters"] = named_parameters
        tasks[name] = record
    return tasks


def load_unimplemented_tasks() -> list[str]:
    index_path = INVENTORY / "inventory.json"
    index = json.loads(index_path.read_text(encoding="utf-8"))
    unimplemented = index.get("unimplemented_tasks")
    if not isinstance(unimplemented, list) or not all(isinstance(name, str) and name for name in unimplemented):
        raise InventoryError(f"{index_path} lacks a valid unimplemented_tasks list")
    if sorted(unimplemented) != unimplemented or len(set(unimplemented)) != len(unimplemented):
        raise InventoryError(f"{index_path} unimplemented_tasks must be sorted and unique")
    recorded = set(index.get("tasks", []))
    overlap = sorted(recorded & set(unimplemented))
    if overlap:
        raise InventoryError(f"{index_path} lists implemented tasks as unimplemented: {overlap}")
    return unimplemented


def load_surfaces() -> dict[str, dict[str, Any]]:
    document = json.loads(SURFACES.read_text(encoding="utf-8"))
    return {surface["id"]: surface for surface in document["surfaces"]}


def casa_task(surface: dict[str, Any]) -> str | None:
    if surface["id"] in CASA_RS_ONLY:
        return None
    return surface.get("casa_task") or surface["id"]


def casa_default(text: str | None) -> Any:
    """CASA's default as a value, where its `repr` is a literal."""
    if text is None:
        return "required"
    try:
        return ast.literal_eval(text)
    except (ValueError, SyntaxError):
        return text


def plain(value: dict[str, Any]) -> Any:
    """A casa-rs parameter value as a plain value."""
    if value["kind"] == "array":
        return [plain(item) for item in value["value"]]
    return value["value"]


def rs_default(binding: dict[str, Any]) -> Any:
    default = binding["default"]
    if default["kind"] == "required":
        return "required"
    if default["kind"] == "literal":
        return plain(default["value"])
    return f"{default['kind']} (fallback {plain(default['fallback'])!r})"


def same(casa: Any, ours: Any) -> bool:
    if isinstance(casa, (int, float)) and isinstance(ours, (int, float)) and not isinstance(casa, bool):
        return float(casa) == float(ours) and not isinstance(ours, bool)
    if isinstance(casa, (list, tuple)) and isinstance(ours, list):
        return len(casa) == len(ours) and all(same(a, b) for a, b in zip(casa, ours))
    return casa == ours


def compare(surface: dict[str, Any], record: dict[str, Any]) -> dict[str, Any]:
    """How a casa-rs surface stands against its CASA task."""
    bindings = sorted(surface["bindings"], key=lambda binding: binding["order"])
    ours = {binding["name"]: binding for binding in bindings}
    theirs = [parameter["name"] for parameter in record["parameters"]]
    shared = [name for name in theirs if name in ours]
    in_our_order = [binding["name"] for binding in bindings if binding["name"] in set(theirs)]
    defaults = []
    for parameter in record["parameters"]:
        binding = ours.get(parameter["name"])
        if binding is None:
            continue
        casa, mine = casa_default(parameter["default"]), rs_default(binding)
        if not same(casa, mine):
            defaults.append((parameter["name"], parameter["default"], mine))
    return {
        "missing": [name for name in theirs if name not in ours],
        "extra": [binding["name"] for binding in bindings if binding["name"] not in set(theirs)],
        "shared": len(shared),
        "order_holds": shared == in_our_order,
        "defaults": defaults,
        "default_only": [
            (binding["name"], binding["unimplemented"]["issue"])
            for binding in bindings
            if binding.get("unimplemented")
        ],
        "exact": bool(surface.get("casa_task")),
    }


def code(value: Any) -> str:
    text = value if isinstance(value, str) else json.dumps(value)
    return "`" + text.replace("`", "'").replace("|", "\\|") + "`"


def names(items: list[str]) -> str:
    return ", ".join(code(item) for item in items) if items else "none"


def outcome(call: dict[str, Any]) -> str:
    if "raises" in call:
        return f"raises `{call['raises']}`: {call['message']}"
    if "returns" in call:
        return f"returns {code(call['returns'])}"
    return code(call)


def task_section(surface_id: str, record: dict[str, Any], result: dict[str, Any] | None) -> list[str]:
    title = surface_id if record["task"] == surface_id else f"{surface_id} (CASA's {record['task']})"
    lines = [f"### {title}", ""]
    lines.append(f"- CASA source: `{record['source']}`, {len(record['parameters'])} parameters")
    implementation = record.get("implementation")
    if implementation:
        returns = implementation["returns"]
        lines.append(
            f"- Implementation: `{implementation['source']}`, `{implementation['function']}` "
            f"(line {implementation['line']}): {len(returns)} return statements, "
            f"{len(implementation['raises'])} raise statements"
        )
        for entry in returns:
            lines.append(f"  - returns at line {entry['line']}: {code(entry['value'] or 'None')}")
    lines.append(f"- Called with its defaults in an empty directory, CASA {outcome(record['defaults_call'])}")
    if result is None:
        lines.append(f"- casa-rs: {PENDING.get(surface_id, 'no surface')}")
        return [*lines, ""]
    signature = "CASA's named parameters" if record["variadic_wrapper"] else "CASA's signature"
    lines.append(f"- {signature}: {'yes' if result['exact'] else 'not yet'}")
    lines.append(f"- CASA parameters casa-rs lacks: {names(result['missing'])}")
    by_issue: dict[int, list[str]] = {}
    for name, issue in result["default_only"]:
        by_issue.setdefault(issue, []).append(name)
    for issue, pending in sorted(by_issue.items()):
        lines.append(f"- Accepted only at CASA's default until #{issue}: {names(pending)}")
    lines.append(f"- casa-rs parameters CASA lacks: {names(result['extra'])}")
    lines.append(
        f"- Shared parameters: {result['shared']}, in CASA's order: {'yes' if result['order_holds'] else 'no'}"
    )
    if result["defaults"]:
        lines.append("- Defaults that differ (CASA, casa-rs):")
        for name, casa, ours in result["defaults"]:
            lines.append(f"  - {code(name)}: {code(casa or 'required')}, {code(ours)}")
    else:
        lines.append("- Defaults that differ: none")
    return [*lines, ""]


def load_tool_signatures() -> dict[str, dict[str, Any]]:
    """Each CASA class's recorded signatures, by its name."""
    tools = {}
    for path in sorted(TOOL_SIGNATURES.glob("casa_*_signatures.json")):
        record = json.loads(path.read_text(encoding="utf-8"))
        if record.get("casa_version", "").replace("-", ".") != CASA_VERSION:
            raise InventoryError(f"{path} records CASA {record.get('casa_version')}, not {CASA_VERSION}")
        if path.name != f"casa_{record['tool']}_signatures.json":
            raise InventoryError(f"{path} records the class {record['tool']}")
        tools[record["tool"]] = record
    return tools


def render_tools(tools: dict[str, dict[str, Any]]) -> tuple[list[str], list[str]]:
    """The summary rows and the reviewed sections of the CASA classes."""
    statuses = casa_compat_semantics.TOOL_STATUSES
    rows, sections = [], []
    for tool, record in sorted(tools.items()):
        data = casa_compat_semantics.load_tool(REPO_ROOT, tool)
        module = TOOL_MODULES.get(tool, "casars.tools")
        if data is None:
            rows.append(f"| {tool} | `{module}` | {len(record['methods'])} | no |" + " |" * len(statuses))
            continue
        counts = casa_compat_semantics.tool_counts(data)
        rows.append(
            f"| [{tool}](#{tool}) | `{module}` | {len(record['methods'])} | yes | "
            + " | ".join(str(counts[status]) for status in statuses) + " |"
        )
        sections.extend([f"### {tool}", ""])
        sections.extend(casa_compat_semantics.render_tool(data, record))
    return rows, sections


def render(
    tasks: dict[str, dict[str, Any]],
    surfaces: dict[str, dict[str, Any]],
    tools: dict[str, dict[str, Any]],
    unimplemented_tasks: list[str] | None = None,
) -> str:
    rows, sections = [], []
    covered = set()
    for surface_id in sorted(surfaces):
        task = casa_task(surfaces[surface_id])
        if task is None:
            continue
        if task not in tasks:
            raise InventoryError(f"surface {surface_id} mimics CASA's {task}, which the inventory lacks")
        covered.add(task)
        result = None if surface_id in PENDING else compare(surfaces[surface_id], tasks[task])
        sections.extend(task_section(surface_id, tasks[task], result))
        if (SEMANTICS / f"{task}.json").is_file():
            catalog = json.loads((REPO_ROOT / "surfaces/casa-contracts/resources/parameter-catalog.json").read_text())
            concepts = {(item["id"], item["semantic_revision"]): item for item in catalog["concepts"]}
            sections.extend(casa_compat_semantics.render(
                casa_compat_semantics.load(REPO_ROOT, task), tasks[task], surfaces[surface_id], concepts, rs_default,
            ))
        if result is None:
            rows.append(f"| {surface_id} | {task} | pending | {len(tasks[task]['parameters'])} | pending | | | | |")
            continue
        rows.append(
            f"| {surface_id} | {task} | {'yes' if result['exact'] else 'no'} | "
            f"{len(tasks[task]['parameters'])} | {result['shared']} | {len(result['missing'])} | "
            f"{len(result['default_only'])} | {len(result['extra'])} | {len(result['defaults'])} |"
        )
    unused = sorted(set(tasks) - covered)
    if unused:
        raise InventoryError(f"the inventory records tasks no surface mimics: {unused}")
    if unimplemented_tasks is None:
        unimplemented_tasks = load_unimplemented_tasks()
    unimplemented_rows = [
        f"| `{name}` | unimplemented ([#2699](https://github.com/bglenden/casa-rs/issues/2699)) |"
        for name in unimplemented_tasks
    ]
    unimplemented_part = [
        "## Unimplemented CASA tasks",
        "",
        f"CASA {CASA_VERSION} defines {len(tasks) - 1 + len(unimplemented_tasks)} tasks in "
        "`casatasks` (excluding `plotms`, which lives in `casaplotms`). "
        f"`casa-rs` implements {len(tasks) - 1} of those `casatasks` (plus `plotms` and the "
        "`casa-rs`-only tasks `calibrate`, `msconvert` and `msexplore`); the remaining "
        f"{len(unimplemented_tasks)} `casatasks` are not implemented yet. "
        "Valuable missing tasks are tracked in [#2699](https://github.com/bglenden/casa-rs/issues/2699).",
        "",
        "| CASA task | Status |",
        "|---|---|",
        *unimplemented_rows,
        "",
    ]
    tool_rows, tool_sections = render_tools(tools)
    statuses = casa_compat_semantics.TOOL_STATUSES
    tool_part = [
        "## Tools",
        "",
        "Each CASA class casa-rs presents in Python, against the signatures recorded from CASA "
        f"{CASA_VERSION} (`frontends/casars-python/python/tests/data/casa_<class>_signatures.json`), "
        "which the Python tests hold the classes to. A reviewed class has a file under "
        "`resources/casa-compat/semantics/tools/` giving each method's status, scope and "
        "evidence; the others are not reviewed yet. The simulation classes (`simulator`, "
        "`componentlist`, `measures`, `quanta` and `simutil`) are reviewed in #1053, and "
        "`image`, `coordsys`, `table`, `msmetadata` and `ms` in #1025.",
        "",
        "| Class | Python | CASA methods | Reviewed | " + " | ".join(statuses) + " |",
        "|---|---|---:|---|" + "---:|" * len(statuses),
        *tool_rows,
        "",
        *tool_sections,
    ]
    header = [
        "# casa-rs and CASA 6.7.6.14 tasks and tools",
        "",
        "Truth class: generated reference",
        "Generated by: `scripts/check-casa-inventory.py --report`",
        f"Sources: `resources/casa-compat/casa-{CASA_VERSION}/` (read from CASA by "
        "`tools/casa-compat/dump_casa_task_inventory.py`), "
        "`surfaces/casa-contracts/resources/parameter-surfaces.json`, "
        "`parameter-catalog.json`, the CASA class signatures in "
        "`frontends/casars-python/python/tests/data/`, and reviewed `resources/casa-compat/semantics/`",
        "",
        "> This reference is built from the current inventory, task surfaces, "
        "recorded class signatures and reviewed semantics.",
        "",
        "Each casa-rs task that mimics a CASA task (#931) against that task as CASA "
        f"{CASA_VERSION} defines it: whether it presents CASA's signature, the CASA parameters "
        "casa-rs does not take yet, those it takes but accepts only at CASA's default, the "
        "parameters casa-rs takes that CASA does not (casa-rs names for CASA concepts, or "
        "casa-rs-only controls), whether the shared parameters keep CASA's order, and the "
        "defaults that differ. `calibrate`, `msconvert` and `msexplore` are casa-rs tasks with "
        "no CASA counterpart.",
        "",
        "The CASA parameters casa-rs lacks or accepts only at their defaults are tracked by "
        "family: images in #977, MeasurementSet and flagging in #978, calibration in #979 and "
        "`tclean` in #980.",
        "",
        "For direct `cBool`, `cFloat`, `cInt`, `cPath` and `cStr` schemas with the recorded "
        "coercions, a value both implementations reject for type reports CASA's wording, "
        "unless a narrower unimplemented-form diagnostic applies. "
        "Direct `cBoolVec`, `cFloatVec`, `cIntVec`, `cPathVec` and `cStrVec` schemas are "
        "also covered where the recorded vector coercions apply. "
        "Float-shaped `cIntVec` inputs keep the native diagnostic because a JSON integer "
        "outside the native range may lose its original spelling. "
        "For explicit scalar inputs checked by the task, a missing absolute or explicitly "
        "relative path gets CASA's wording when the schema has one direct required path. "
        "Type-only unions report CASA's ordered alternatives when all branches fail. "
        "Combined errors include recorded choice and numeric bounds when both validators refuse a value. "
        "Required paths and variants have task-specific handling (#1099). "
        "CASA accepts booleans as integers and coerces them to floats; where casa-rs refuses "
        "one, it keeps its own message. Exception classes follow the casa-rs Python contract.",
        "",
        "## Summary",
        "",
        "| Surface | CASA task | CASA's signature | CASA parameters | Shared | CASA's casa-rs lacks "
        "| Default only | casa-rs's CASA lacks | Defaults differ |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|",
        *rows,
        "",
        "## Tasks",
        "",
    ]
    return "\n".join([*header, *sections, *unimplemented_part, *tool_part]).rstrip() + "\n"


def type_unions(tasks: dict[str, Any], supported: dict[str, Any]) -> dict[str, dict[str, list[str]]]:
    result: dict[str, dict[str, list[str]]] = {}
    for task_name, task in sorted(tasks.items()):
        for parameter in task["parameters"]:
            schema = parameter["schema"]
            if not isinstance(schema, dict) or set(schema) != {"anyof"}:
                continue
            alternatives = schema["anyof"]
            if not isinstance(alternatives, list) or len(alternatives) < 2:
                continue
            if not all(
                isinstance(item, dict)
                and item.get("type") in supported
                and item.get("coerce") == supported[item["type"]]
                and set(item) <= {"type", "coerce"}
                for item in alternatives
            ):
                continue
            kinds = [item["type"] for item in alternatives]
            result.setdefault(task_name, {})[parameter["name"]] = kinds
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--report", action="store_true", help="print the Markdown compatibility report")
    mode.add_argument("--write", action="store_true", help="regenerate the tracked runtime JSON")
    args = parser.parse_args()
    try:
        tasks = load_inventory()
        # Only the direct validators and coercions the runtime knows.
        # Required paths have a separate validator.
        supported = {"cDict": None, "cVariant": ["to_variant"], "cInt": None, "cBool": None, "cFloat": "to_float",
                     "cStr": "to_str", "cPath": "expand_path",
                     "cStrVec": ["to_list", "to_strvec"],
                     "cFloatVec": ["to_list", "to_floatvec"],
                     "cIntVec": ["to_list", "to_intvec"],
                     "cBoolVec": ["to_list", "to_boolvec"],
                     "cPathVec": ["to_list", "expand_pathvec"]}
        direct_types = {
            name: {parameter["name"]: parameter["schema"]["type"]
                   for parameter in task["parameters"]
                   if isinstance(parameter["schema"], dict)
                   and parameter["schema"].get("type") in supported
                   and parameter["schema"].get("coerce") == supported[parameter["schema"]["type"]]}
            for name, task in sorted(tasks.items())
        }
        direct_types = {name: values for name, values in direct_types.items() if values}
        direct_text = json.dumps(direct_types, indent=2, ensure_ascii=False) + "\n"
        if not args.write and (not DIRECT_TYPES.is_file() or DIRECT_TYPES.read_text(encoding="utf-8") != direct_text):
            raise InventoryError(f"{DIRECT_TYPES.relative_to(REPO_ROOT)} is stale; run scripts/check-casa-inventory.py --write")
        union_text = json.dumps(type_unions(tasks, supported), indent=2, ensure_ascii=False) + "\n"
        if not args.write and (not TYPE_UNIONS.is_file() or TYPE_UNIONS.read_text(encoding="utf-8") != union_text):
            raise InventoryError(f"{TYPE_UNIONS.relative_to(REPO_ROOT)} is stale; run scripts/check-casa-inventory.py --write")

        rules: dict[str, dict[str, Any]] = {}
        for name, task in sorted(tasks.items()):
            for parameter in task["parameters"]:
                key, schema = parameter["name"], parameter["schema"]
                if key not in direct_types.get(name, {}):
                    continue
                limits = {k: schema[k] for k in ("allowed", "min", "max") if k in schema}
                if limits:
                    # The inventory records unary minus as source text.
                    if schema["type"] == "cInt" and "allowed" in limits:
                        limits["allowed"] = list(map(int, limits["allowed"]))
                    for bound in ("min", "max"):
                        if isinstance(limits.get(bound), str):
                            limits[bound] = json.loads(limits[bound])
                    rules.setdefault(name, {})[key] = limits
        rules_text = json.dumps(rules, ensure_ascii=False, indent=2) + "\n"
        if not args.write and (not VALUE_RULES.is_file() or VALUE_RULES.read_text(encoding="utf-8") != rules_text):
            raise InventoryError(f"{VALUE_RULES.relative_to(REPO_ROOT)} is stale; run scripts/check-casa-inventory.py --write")

        def requires_path(schema: Any) -> bool:
            if isinstance(schema, dict):
                return schema.get("type") in ("cReqPath", "cReqPathVec") or any(
                    requires_path(value) for value in schema.values()
                )
            return isinstance(schema, list) and any(requires_path(value) for value in schema)

        # CASA's combined path errors can pair a different parameter and value
        # when several required paths fail, so exclude those task schemas.
        required_paths = {}
        for name, task in sorted(tasks.items()):
            candidates = [parameter for parameter in task["parameters"] if requires_path(parameter["schema"])]
            if len(candidates) == 1:
                candidate = candidates[0]
                if candidate["schema"].get("type") == "cReqPath" and candidate["schema"].get("coerce") == "expand_path":
                    required_paths[name] = candidate["name"]
        required_text = json.dumps(required_paths, indent=2, ensure_ascii=False) + "\n"
        if not args.write and (
            not SINGLE_REQUIRED_PATHS.is_file()
            or SINGLE_REQUIRED_PATHS.read_text(encoding="utf-8") != required_text
        ):
            raise InventoryError(f"{SINGLE_REQUIRED_PATHS.relative_to(REPO_ROOT)} is stale; run scripts/check-casa-inventory.py --write")
        unimplemented_tasks = load_unimplemented_tasks()
        text = render(tasks, load_surfaces(), load_tool_signatures(), unimplemented_tasks)
        if args.write:
            DIRECT_TYPES.write_text(direct_text, encoding="utf-8")
            VALUE_RULES.write_text(rules_text, encoding="utf-8")
            TYPE_UNIONS.write_text(union_text, encoding="utf-8")
            SINGLE_REQUIRED_PATHS.write_text(required_text, encoding="utf-8")
    except (InventoryError, OSError, ValueError, KeyError) as error:
        print(f"casa-inventory: {error}", file=sys.stderr)
        return 1
    if args.report:
        sys.stdout.write(text)
    else:
        print(f"casa-inventory: {len(tasks)} CASA {CASA_VERSION} tasks checked")
    return 0


if __name__ == "__main__":
    sys.exit(main())
