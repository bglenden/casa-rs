#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Replay the published noninteractive VLA 3C391 continuum script (distinct control).

Replays NRAO's exact published CASA 6.5.4 script (``VLAContinuumTutorial3C391-CASA6.5.4.py``,
verified by SHA-256) as an independent control alongside the canonical Jupytext guide
``tutorials/vla_3c391_continuum_mosaic.py``. Product comparisons delegate to the shared
helpers in ``tools/tutorial-parity/compare_helpers.py``.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import importlib
import json
from pathlib import Path
import sys
import time

_THIS_DIR = Path(__file__).resolve().parent
_PARITY_DIR = _THIS_DIR.parent / "tutorial-parity"
for _dir in (_THIS_DIR, _PARITY_DIR):
    if str(_dir) not in sys.path:
        sys.path.insert(0, str(_dir))

from compare_helpers import (  # noqa: E402
    VLA_3C391_INPUT_MS as INPUT_MS,
    compare_3c391_products,
)
from tclean_compare import compare_product, load_reader  # noqa: E402

SCRIPT_SHA256 = "8f7768c295c7fc2be28ae144f127099d851ffabb1b196f39ff12bb1ab68c9ca9"
NRMS_LIMIT = 1e-3
RUN_MARKER = ".3c391-replay"
TASKS = {
    "listobs", "flagdata", "gencal", "setjy", "gaincal", "bandpass", "fluxscale",
    "applycal", "split", "statwt", "tclean", "impbcor", "imstat", "delmod",
}
DISPLAY_AND_SESSION_CALLS = {"plotants", "plotms", "clearstat"}


def replay(engine, source):
    content = source.read_bytes()
    if hashlib.sha256(content).hexdigest() != SCRIPT_SHA256:
        raise ValueError("The guide script does not match the pinned download")
    tasks = importlib.import_module({"casa": "casatasks", "native": "casars.tasks"}[engine])
    if engine == "casa" and tasks.version_string() != "6.7.6.14":
        raise ValueError("The reference run requires CASA 6.7.6.14")
    if not Path(INPUT_MS).is_dir() or not Path("tclean-1.mask").is_dir():
        raise ValueError("Extract the pinned inputs into this working directory first")
    with Path(RUN_MARKER).open("x") as marker:
        marker.write(f"{engine} {SCRIPT_SHA256}\n")
    for statement in ast.parse(content, filename=str(source)).body:
        call = statement.value
        name = call.func.id
        if name in DISPLAY_AND_SESSION_CALLS:
            print(f"SKIP  {call.lineno} {name}", flush=True)
            continue
        if name not in TASKS:
            raise ValueError(f"Unexpected task {name} at line {call.lineno}")
        args = [ast.literal_eval(arg) for arg in call.args]
        kwargs = {arg.arg: ast.literal_eval(arg.value) for arg in call.keywords}
        print(f"START {call.lineno} {name}", flush=True)
        start = time.monotonic()
        if getattr(tasks, name)(*args, **kwargs) is False:
            raise RuntimeError(f"{name} returned False at line {call.lineno}")
        print(f"DONE  {call.lineno} {name} {time.monotonic() - start:.3f}s", flush=True)


def compare(reference, candidate):
    import casatools
    import numpy as np

    version = casatools.version_string().replace("-", ".")
    if version != "6.7.6.14":
        raise ValueError("Readback requires CASA 6.7.6.14")
    if reference.resolve() == candidate.resolve():
        raise ValueError("Compare separate CASA and native working directories")
    for path, engine in ((reference, "casa"), (candidate, "native")):
        marker = path / RUN_MARKER
        if marker.exists() and marker.read_text().strip() != f"{engine} {SCRIPT_SHA256}":
            raise ValueError(f"Unexpected replay engine or guide script in {path}")
    return compare_3c391_products(
        reference,
        candidate,
        compare_product_fn=compare_product,
        reader=load_reader(),
        casatools=casatools,
        np=np,
        nrms_limit=NRMS_LIMIT,
        script_sha256=SCRIPT_SHA256,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    run = commands.add_parser("replay")
    run.add_argument("engine", choices=("casa", "native"))
    run.add_argument("script", type=Path)
    report = commands.add_parser("compare")
    report.add_argument("reference", type=Path)
    report.add_argument("candidate", type=Path)
    args = parser.parse_args()
    if args.action == "replay":
        replay(args.engine, args.script)
        return 0
    else:
        result = compare(args.reference, args.candidate)
        print(json.dumps(result, indent=2, allow_nan=False))
        return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
