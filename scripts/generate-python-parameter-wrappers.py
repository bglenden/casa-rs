#!/usr/bin/env python3
"""Generate CASA-named Python wrappers and stubs from surface definitions."""

from __future__ import annotations

import argparse
import ast
import json
import keyword
from pathlib import Path
import sys
import textwrap
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACT_ROOT = REPO_ROOT / "surfaces" / "casa-contracts" / "resources"
SURFACES_PATH = CONTRACT_ROOT / "parameter-surfaces.json"
CATALOG_PATH = CONTRACT_ROOT / "parameter-catalog.json"
APPLICATIONS_PATH = CONTRACT_ROOT / "application-catalog.json"
TASK_OUTPUT = REPO_ROOT / "frontends/casars-python/python/casars/tasks/_catalog.py"
TASK_STUB = REPO_ROOT / "frontends/casars-python/python/casars/tasks/_catalog.pyi"
TASK_INIT = REPO_ROOT / "frontends/casars-python/python/casars/tasks/__init__.py"


class GenerationError(RuntimeError):
    """Raised when a surface cannot be projected to a Python signature."""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="fail when committed generated files differ from canonical resources",
    )
    return parser.parse_args()


def load_json(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise GenerationError(f"read {path.relative_to(REPO_ROOT)}: {error}") from error
    if not isinstance(payload, dict):
        raise GenerationError(f"{path.relative_to(REPO_ROOT)} must contain an object")
    return payload


def load_surfaces() -> list[dict[str, Any]]:
    payload = load_json(SURFACES_PATH)
    surfaces = payload.get("surfaces")
    if not isinstance(surfaces, list):
        raise GenerationError("parameter-surfaces.json must contain a surfaces array")
    for surface in surfaces:
        if not isinstance(surface, dict):
            raise GenerationError("every surface must be an object")
        validate_identifier(surface.get("id"), "surface")
        bindings = surface.get("bindings")
        if not isinstance(bindings, list):
            raise GenerationError(f"surface {surface['id']!r} has no bindings array")
        seen: set[str] = set()
        for binding in bindings:
            if not isinstance(binding, dict):
                raise GenerationError(f"surface {surface['id']!r} has a non-object binding")
            name = validate_identifier(binding.get("name"), f"surface {surface['id']!r} parameter")
            if name in seen:
                raise GenerationError(f"surface {surface['id']!r} repeats parameter {name!r}")
            seen.add(name)
            projection = binding.get("projections", {}).get("python", {})
            python_name = validate_identifier(
                projection.get("name"),
                f"surface {surface['id']!r} Python parameter",
            )
            if python_name != name:
                raise GenerationError(
                    f"surface {surface['id']!r} Python name {python_name!r} must retain "
                    f"canonical CASA spelling {name!r}"
                )
    return surfaces


def order_surfaces_by_application_catalog(
    surfaces: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    payload = load_json(APPLICATIONS_PATH)
    applications = payload.get("applications")
    if not isinstance(applications, list):
        raise GenerationError("application-catalog.json must contain an applications array")
    task_ids = [
        application.get("id") for application in applications if isinstance(application, dict)
    ]
    if not all(isinstance(surface_id, str) for surface_id in task_ids):
        raise GenerationError("every task application must have a string id")
    indexed = {surface["id"]: surface for surface in surfaces}
    if set(task_ids) != set(indexed):
        missing = sorted(set(indexed) - set(task_ids))
        extra = sorted(set(task_ids) - set(indexed))
        raise GenerationError(
            f"application catalog/surface mismatch: missing={missing}, extra={extra}"
        )
    return [indexed[surface_id] for surface_id in task_ids]


def load_concepts() -> dict[tuple[str, int], dict[str, Any]]:
    payload = load_json(CATALOG_PATH)
    concepts = payload.get("concepts")
    if not isinstance(concepts, list):
        raise GenerationError("parameter-catalog.json must contain a concepts array")
    indexed: dict[tuple[str, int], dict[str, Any]] = {}
    for concept in concepts:
        if not isinstance(concept, dict):
            raise GenerationError("every parameter concept must be an object")
        concept_id = concept.get("id")
        revision = concept.get("semantic_revision")
        if not isinstance(concept_id, str) or not isinstance(revision, int):
            raise GenerationError("every parameter concept needs an id and semantic_revision")
        key = (concept_id, revision)
        if key in indexed:
            raise GenerationError(f"parameter catalog repeats concept {concept_id!r}@{revision}")
        indexed[key] = concept
    return indexed


def validate_identifier(value: Any, context: str) -> str:
    if not isinstance(value, str) or not value.isidentifier() or keyword.iskeyword(value):
        raise GenerationError(f"{context} name {value!r} is not a Python identifier")
    return value


def ordered_bindings(surface: dict[str, Any]) -> list[dict[str, Any]]:
    return sorted(
        surface["bindings"],
        key=lambda binding: (int(binding.get("order", 0)), str(binding["name"])),
    )


def concept_for_binding(
    binding: dict[str, Any], concepts: dict[tuple[str, int], dict[str, Any]]
) -> dict[str, Any]:
    reference = binding.get("concept", {})
    key = (reference.get("id"), reference.get("semantic_revision"))
    try:
        return concepts[key]
    except KeyError as error:
        raise GenerationError(
            f"binding {binding.get('name')!r} references missing concept "
            f"{key[0]!r}@{key[1]!r}"
        ) from error


def literal_annotation(values: list[str]) -> str:
    if not values:
        raise GenerationError("choice and optional-state domains cannot be empty")
    return f"Literal[{', '.join(repr(value) for value in values)}]"


def domain_annotation(domain: dict[str, Any]) -> str:
    kind = domain.get("kind")
    if kind == "variant":
        return "ParameterData"
    if kind == "bool":
        return "bool"
    if kind == "integer":
        return "int"
    if kind == "float":
        return "float"
    if kind == "string":
        return "str"
    if kind == "path":
        return "StrPath"
    if kind == "choice":
        values = domain.get("values")
        if not isinstance(values, list) or not all(isinstance(value, str) for value in values):
            raise GenerationError("choice domain values must be strings")
        return literal_annotation(values)
    if kind == "quantity":
        # Quantities deliberately remain strings so units and explicit states
        # cannot be confused with dimensionless Python numbers.
        return "str"
    if kind == "array":
        element = domain.get("element")
        if not isinstance(element, dict):
            raise GenerationError("array domain must contain an element domain")
        element_hint = domain_annotation(element)
        containers = f"list[{element_hint}] | tuple[{element_hint}, ...]"
        return (
            f"{element_hint} | {containers}"
            if domain.get("allow_scalar") is True
            else containers
        )
    if kind == "table":
        return "Mapping[str, ParameterData]"
    if kind == "optional":
        inner = domain.get("value")
        states = domain.get("states")
        if not isinstance(inner, dict):
            raise GenerationError("optional domain must contain a value domain")
        if not isinstance(states, list) or not all(isinstance(value, str) for value in states):
            raise GenerationError("optional domain states must be strings")
        inner_hint = domain_annotation(inner)
        if inner.get("kind") == "choice":
            return literal_annotation([*inner["values"], *states])
        if inner_hint == "str":
            return "str"
        return f"{inner_hint} | {literal_annotation(states)}"
    raise GenerationError(f"unsupported parameter domain kind {kind!r}")


def binding_annotation(
    binding: dict[str, Any], concepts: dict[tuple[str, int], dict[str, Any]]
) -> str:
    projection = binding["projections"]["python"]
    explicit = projection.get("type_hint")
    if explicit is not None:
        if not isinstance(explicit, str) or not explicit.strip():
            raise GenerationError(
                f"Python type hint for parameter {binding['name']!r} must be non-empty text"
            )
        annotation = explicit.strip()
    else:
        concept = concept_for_binding(binding, concepts)
        domain = concept.get("value_domain")
        if not isinstance(domain, dict):
            raise GenerationError(f"concept {concept['id']!r} has no value_domain")
        allowed = [
            refinement.get("values")
            for refinement in binding.get("refinements", [])
            if refinement.get("kind") == "allowed_values"
        ]
        if allowed:
            values = allowed[-1]
            if not isinstance(values, list) or not all(
                isinstance(value, str) for value in values
            ):
                raise GenerationError(
                    f"allowed-values refinement for {binding['name']!r} must contain strings"
                )
            if domain.get("kind") == "choice":
                domain = {**domain, "values": values}
            elif (
                domain.get("kind") == "optional"
                and isinstance(domain.get("value"), dict)
                and domain["value"].get("kind") == "choice"
            ):
                domain = {
                    **domain,
                    "value": {**domain["value"], "values": values},
                }
        annotation = domain_annotation(domain)
    try:
        ast.parse(annotation, mode="eval")
    except SyntaxError as error:
        raise GenerationError(
            f"invalid Python type hint {annotation!r} for parameter {binding['name']!r}"
        ) from error
    return annotation


def parameters_block(
    bindings: list[dict[str, Any]],
    concepts: dict[tuple[str, int], dict[str, Any]],
    *,
    stub: bool,
) -> list[str]:
    default = "..." if stub else "_UNSET"
    return [
        f"    {binding['name']}: {binding_annotation(binding, concepts)}"
        f"{' | object' if not stub else ''} = {default},"
        for binding in bindings
    ]


def python_literal(value: dict[str, Any]) -> str:
    """A contract parameter value as Python source, as CASA's signatures
    write their defaults."""

    kind = value.get("kind")
    payload = value.get("value")
    if kind == "bool" and isinstance(payload, bool):
        return repr(payload)
    if kind == "integer" and isinstance(payload, int) and not isinstance(payload, bool):
        return repr(payload)
    if kind == "float" and isinstance(payload, (int, float)) and not isinstance(payload, bool):
        return repr(float(payload))
    if kind == "string" and isinstance(payload, str):
        return repr(payload)
    if kind == "array" and isinstance(payload, list):
        return "[" + ", ".join(python_literal(item) for item in payload) + "]"
    if kind == "table" and isinstance(payload, dict):
        return "{" + ", ".join(f"{key!r}: {python_literal(item)}" for key, item in payload.items()) + "}"
    raise GenerationError(f"cannot write the parameter value {value!r} as Python")


def casa_parameter(
    binding: dict[str, Any],
    concepts: dict[tuple[str, int], dict[str, Any]],
    *,
    stub: bool,
    surface_id: str,
) -> str:
    """One parameter of a CASA signature: CASA's literal default, or, for a
    keyword-only casa-rs control without one, the unset marker."""

    default = binding.get("default", {})
    if default.get("kind") == "literal":
        text = "..." if stub else python_literal(default["value"])
        if not stub and default["value"]["kind"] in ("array", "table"):
            text = f"_{surface_id.upper()}_DEFAULTS[{binding['name']!r}]"
        if not stub and surface_id == "importvla" and binding["name"] == "frequencytol":
            text = f"_ImplicitStringDefault({text})"
        annotation = binding_annotation(binding, concepts)
        return f"    {binding['name']}: {annotation} = {text},"
    if default.get("kind") == "required" and not binding["projections"]["python"].get("keyword_only", False):
        annotation = binding_annotation(binding, concepts)
        return f"    {binding['name']}: {annotation},"
    text = "..." if stub else "_UNSET"
    annotation = binding_annotation(binding, concepts) + ("" if stub else " | object")
    return f"    {binding['name']}: {annotation} = {text},"


def parameter_help(
    bindings: list[dict[str, Any]],
    concepts: dict[tuple[str, int], dict[str, Any]],
) -> list[str]:
    """Include the same first nonempty example as the CLI and task reference."""
    lines = ["", "    Parameters:"]
    for binding in bindings:
        doc = concept_for_binding(binding, concepts)["documentation"]
        explanation = doc["summary"]
        text = f"        {binding['name']}: {explanation}"
        example = next((v for v in doc.get("examples", []) if v.strip()), None)
        if example:
            text += f"\n            Example value: {example}"
        lines.append(text.replace("\\", "\\\\").replace('"""', r'\"""'))
    return lines


def casa_signature_lines(
    surface: dict[str, Any],
    concepts: dict[tuple[str, int], dict[str, Any]],
    *,
    stub: bool,
) -> list[str]:
    """A task that mimics a CASA task: CASA's parameters, positional, in
    CASA's order and with CASA's defaults, then casa-rs's own controls as
    keyword-only arguments; it returns CASA's value (#931)."""

    surface_id = str(surface["id"])
    bindings = ordered_bindings(surface)
    keyword_only = [
        binding
        for binding in bindings
        if binding["projections"]["python"].get("keyword_only", False)
    ]
    positional = [binding for binding in bindings if binding not in keyword_only]
    lines = []
    if not stub:
        # Keep a distinct signature object per parameter. The dispatcher
        # recognizes omission by identity and copies these templates for use.
        defaults = [
            (binding["name"], python_literal(default["value"]))
            for binding in bindings
            if (default := binding.get("default", {})).get("kind") == "literal"
            and default["value"]["kind"] in ("array", "table")
        ]
        if defaults:
            lines.append(f"_{surface_id.upper()}_DEFAULTS: dict[str, Any] = {{")
            lines.extend(f"    {name!r}: {value}," for name, value in defaults)
            lines.extend(["}", ""])
    lines.append(f"def {surface_id}(")
    for binding in positional + keyword_only:
        if keyword_only and binding is keyword_only[0]:
            lines.append("    *,")
        lines.append(casa_parameter(binding, concepts, stub=stub, surface_id=surface_id))
    lines.append(") -> Any:")
    if stub:
        return [*lines, "    ...", ""]
    summary = str(surface.get("summary", "Run the catalog task.")).replace('"""', "")
    casa_task = surface["casa_task"]
    pending: dict[int, list[str]] = {}
    for binding in bindings:
        if binding.get("unimplemented"):
            pending.setdefault(int(binding["unimplemented"]["issue"]), []).append(
                f"``{binding['name']}``"
            )
    notes = [
        f"Only CASA's defaults are accepted for {', '.join(names)} "
        f"where CASA reads them (see #{issue})."
        for issue, names in sorted(pending.items())
    ]
    return [
        *lines,
        f'    """{summary}',
        "",
        f"    CASA's ``{casa_task}``: its parameters, defaults and return value.",
        *(
            f"    {line}"
            for note in notes
            for line in textwrap.wrap(note, width=72, break_on_hyphens=False)
        ),
        *parameter_help(bindings, concepts),
        '    """',
        f"    return _call_casa({surface_id}, locals())",
        "",
    ]


def render_task_module(
    surfaces: list[dict[str, Any]],
    concepts: dict[tuple[str, int], dict[str, Any]],
    *,
    stub: bool,
) -> str:
    tasks = [surface for surface in surfaces if surface.get("kind") == "task"]
    lines = [
        '"""Generated CASA-named wrappers for every catalog task.',
        "",
        "Do not edit by hand; run ``scripts/generate-python-parameter-wrappers.py``.",
        '"""',
        "",
        *([] if stub else ["from __future__ import annotations", ""]),
        "from collections.abc import Mapping",
        "from os import PathLike",
        "from typing import Any, Literal, TypeAlias",
        "",
        "from numpy import floating",
        "from numpy.typing import NDArray",
        "",
        "from ..parameters import ParameterData",
        "from ._runner import TaskCompletion" if stub else "from ._runner import TaskCompletion, _call_casa, _run",
        "",
        "StrPath: TypeAlias = str | PathLike[str]",
    ]
    if not stub:
        lines.extend(
            [
                "_UNSET = object()",
                "",
                "",
                "class _ImplicitStringDefault(str):",
                '    """A default that keeps the signature text and distinguishes explicit strings."""',
                "",
                "",
                "def _explicit(values: Mapping[str, object], names: tuple[str, ...]) -> dict[str, ParameterData]:",
                "    return {name: values[name] for name in names if values[name] is not _UNSET}  # type: ignore[misc]",
            ]
        )
    lines.extend(["", ""])
    for surface in tasks:
        if surface.get("casa_task"):
            lines.extend(casa_signature_lines(surface, concepts, stub=stub))
            continue
        surface_id = str(surface["id"])
        bindings = ordered_bindings(surface)
        names = [str(binding["name"]) for binding in bindings]
        lines.append(f"def {surface_id}(")
        lines.append("    *,")
        # CASA's parameters only: the task runs in the current directory,
        # and a profile is passed as values (`gaincal(**parameters.load(p))`).
        lines.extend(parameters_block(bindings, concepts, stub=stub))
        lines.append(") -> TaskCompletion:")
        if stub:
            lines.extend(["    ...", ""])
            continue
        summary = str(surface.get("summary", "Run the catalog task.")).replace('"""', "")
        tuple_text = repr(tuple(names))
        lines.extend(
            [
                f'    """{summary}',
                *parameter_help(bindings, concepts),
                '    """',
                f'    return _run("{surface_id}", _explicit(locals(), {tuple_text}))',
                "",
            ]
        )
    names = [str(surface["id"]) for surface in tasks]
    lines.extend(
        [
            "TASK_SURFACES: tuple[str, ...]" if stub else f"TASK_SURFACES = {tuple(names)!r}",
            "",
            f"__all__ = {['TASK_SURFACES', *sorted(names)]!r}",
            "",
        ]
    )
    return "\n".join(lines)


def update(path: Path, content: str, *, check: bool) -> None:
    if check:
        try:
            current = path.read_text(encoding="utf-8")
        except OSError as error:
            raise GenerationError(f"read generated file {path.relative_to(REPO_ROOT)}: {error}") from error
        if current != content:
            raise GenerationError(
                f"{path.relative_to(REPO_ROOT)} is stale; run scripts/generate-python-parameter-wrappers.py"
            )
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    print(f"generated {path.relative_to(REPO_ROOT)}")


def render_task_init(surfaces: list[dict[str, Any]]) -> str:
    names = [str(surface["id"]) for surface in surfaces if surface["kind"] == "task"]
    names.sort()
    imports = "\n".join(f"    {name}," for name in names)
    exports = [
        "TASK_SURFACES",
        "TaskCompletion",
        "TaskExecutionError",
        "TaskParameterError",
        "TaskResultError",
        *sorted([*names, "run"]),
    ]
    return "\n".join(
        [
            '"""Generated CASA-named task entry points for casa-rs."""',
            "",
            "from ._catalog import (",
            "    TASK_SURFACES,",
            imports,
            ")",
            "from ._runner import (",
            "    TaskCompletion,",
            "    TaskExecutionError,",
            "    TaskParameterError,",
            "    TaskResultError,",
            "    run,",
            ")",
            "",
            f"__all__ = {exports!r}",
            "",
        ]
    )


def main() -> int:
    args = parse_args()
    try:
        surfaces = order_surfaces_by_application_catalog(load_surfaces())
        concepts = load_concepts()
        outputs = {
            TASK_OUTPUT: render_task_module(surfaces, concepts, stub=False),
            TASK_STUB: render_task_module(surfaces, concepts, stub=True),
            TASK_INIT: render_task_init(surfaces),
        }
        for path, content in outputs.items():
            update(path, content, check=args.check)
    except GenerationError as error:
        print(f"python-parameter-wrappers: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
