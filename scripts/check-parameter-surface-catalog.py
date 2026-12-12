#!/usr/bin/env python3
"""Validate the canonical application catalog against parameter surfaces."""

from __future__ import annotations

import json
import re
import sys
from collections import Counter
from typing import Any
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACT_ROOT = REPO_ROOT / "surfaces" / "casa-contracts" / "resources"
APPLICATIONS_PATH = CONTRACT_ROOT / "application-catalog.json"
SURFACES_PATH = CONTRACT_ROOT / "parameter-surfaces.json"


def fail(message: str) -> None:
    print(f"parameter-surface-catalog: {message}", file=sys.stderr)
    raise SystemExit(1)


def load(path: Path) -> dict[str, object]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        fail(f"cannot load {path.relative_to(REPO_ROOT)}: {error}")
    if not isinstance(value, dict):
        fail(f"{path.relative_to(REPO_ROOT)} must contain an object")
    return value


def check_help(label: str, name: str, summary: object) -> None:
    """Reject blank, boilerplate and label-only help, ignoring punctuation."""
    def normalized(value: str) -> str:
        return re.sub(r"[^a-z0-9]", "", value.casefold())

    key = normalized(name)
    if not isinstance(summary, str) or normalized(summary) in {
        "", "todo", "tbd", "fixme", "placeholder", "description", "help",
        "runthecatalogtask", "taskdescription", "parameterdescription",
        key, f"{key}parameter", f"the{key}parameter", f"run{key}", f"run{key}task",
    }:
        fail(f"{label} needs descriptive help, found {summary!r}")


def check_task_help(definitions: list[dict[str, Any]], concepts: list[dict[str, Any]]) -> None:
    docs = {
        (item["id"], item["semantic_revision"]): item["documentation"]
        for item in concepts
    }
    compact = {"chans", "box", "region", "mask", "field", "spw", "timerange",
               "includepix", "excludepix", "outfile", "imagename", "vis"}
    for task in definitions:
        check_help(task["id"], task["id"], task.get("summary"))
        for binding in task["bindings"]:
            name = binding["name"]
            label = f"{task['id']}.{name}"
            ref = binding["concept"]
            doc = docs.get((ref["id"], ref["semantic_revision"]), {})
            check_help(label, name, doc.get("summary"))
            if name in compact and not any(
                value.strip().lower() not in {"", "none", "[]", "''", "default"}
                for value in doc.get("examples", [])
            ):
                fail(f"{label} needs a concrete example value")


def main() -> int:
    applications = load(APPLICATIONS_PATH)
    surfaces = load(SURFACES_PATH)
    if applications.get("schema_version") != 3:
        fail("application catalog schema_version must be 3")
    if surfaces.get("schema_version") != 1:
        fail("parameter surface schema_version must be 1")

    entries = applications.get("applications")
    definitions = surfaces.get("surfaces")
    if not isinstance(entries, list) or not isinstance(definitions, list):
        fail("catalog arrays are missing")

    ids = [entry.get("id") for entry in entries if isinstance(entry, dict)]
    duplicates = sorted(key for key, count in Counter(ids).items() if count > 1)
    if duplicates:
        fail(f"duplicate application IDs: {duplicates}")

    # Every task surface has one CLI inventory entry.
    task_ids = {entry["id"] for entry in entries if isinstance(entry, dict)}
    fields = {"id", "launch", "dataset_kinds", "include_in_suite"}
    for entry in entries:
        if isinstance(entry, dict) and set(entry) != fields:
            fail(
                f"application {entry.get('id')!r} fields {sorted(entry)} "
                f"are not {sorted(fields)}"
            )
    surface_ids = {
        surface["id"] for surface in definitions if isinstance(surface, dict)
    }
    if task_ids != surface_ids:
        fail(
            f"task/surface mismatch: missing={sorted(surface_ids - task_ids)}, "
            f"extra={sorted(task_ids - surface_ids)}"
        )
    for entry in entries:
        if not isinstance(entry, dict):
            fail("application entries must be objects")
        launch = entry.get("launch")
        if not isinstance(launch, dict) or not all(
            isinstance(launch.get(field), str) and launch[field]
            for field in ("executable", "cargo_package")
        ):
            fail(f"application {entry.get('id')!r} has an incomplete launch descriptor")

    catalog = load(CONTRACT_ROOT / "parameter-catalog.json")
    concepts = catalog.get("concepts")
    if not isinstance(concepts, list):
        fail("missing parameter concepts")
    check_task_help(definitions, concepts)
    print(f"parameter-surface-catalog: {len(task_ids)} task applications validated")
    return 0


if __name__ == "__main__":
    sys.exit(main())
