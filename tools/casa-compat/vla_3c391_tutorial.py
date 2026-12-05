#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Replay the published noninteractive VLA 3C391 continuum script."""

from __future__ import annotations

import argparse
import ast
from contextlib import contextmanager
import hashlib
import importlib
import json
import math
from pathlib import Path
import time

from tclean_compare import compare_product, load_reader

SCRIPT_SHA256 = "8f7768c295c7fc2be28ae144f127099d851ffabb1b196f39ff12bb1ab68c9ca9"
NRMS_LIMIT = 1e-3
RUN_MARKER = ".3c391-replay"
TASKS = {
    "listobs", "flagdata", "gencal", "setjy", "gaincal", "bandpass", "fluxscale",
    "applycal", "split", "statwt", "tclean", "impbcor", "imstat", "delmod",
}
DISPLAY_AND_SESSION_CALLS = {"plotants", "plotms", "clearstat"}
INPUT_MS = "3c391_ctm_mosaic_10s_spw0.ms"
TARGET_MS = "3c391_ctm_mosaic_spw0.ms"
IMAGE = "3c391_ctm_spw0_multiscale"
PRODUCTS = [
    f"{IMAGE}.image",
    f"{IMAGE}.pb",
    f"{IMAGE}.pbcorimage",
    f"{IMAGE}.residual",
    "3c391_ctm_spw0_ms_I.image",
    f"{IMAGE}_selfcal1.image",
]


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


@contextmanager
def opened(factory, path):
    tool = factory()
    try:
        if not tool.open(str(path)):
            raise OSError(f"Could not open {path}")
        yield tool
    finally:
        tool.done()


def energy(values):
    import numpy as np

    values = np.asarray(values, dtype=np.complex128)
    return float(np.vdot(values, values).real)


def compare_ms(reference, candidate, columns, check_spectral_weights=False):
    import numpy as np
    from casatools import table

    flags_differ = row_flags_differ = common_valid = 0
    with opened(table, reference) as expected, opened(table, candidate) as actual:
        rows = expected.nrows()
        if rows == 0 or actual.nrows() != rows:
            raise ValueError(f"Row counts differ or are empty for {reference.name}")
        if check_spectral_weights and any(
            "WEIGHT_SPECTRUM" in tool.colnames() and tool.iscelldefined("WEIGHT_SPECTRUM", 0)
            for tool in (expected, actual)
        ):
            columns = (*columns, "WEIGHT_SPECTRUM")
        differences = dict.fromkeys(columns, 0.)
        signal = dict.fromkeys(columns, 0.)
        for start in range(0, rows, 4096):
            count = min(4096, rows - start)
            for key in ("TIME", "ANTENNA1", "ANTENNA2", "DATA_DESC_ID", "FIELD_ID", "SCAN_NUMBER"):
                np.testing.assert_array_equal(
                    actual.getcol(key, start, count), expected.getcol(key, start, count),
                    err_msg=f"{reference.name} {key}, rows starting at {start}",
                )
            left_flag = expected.getcol("FLAG", start, count)
            right_flag = actual.getcol("FLAG", start, count)
            left_row_flag = expected.getcol("FLAG_ROW", start, count)
            right_row_flag = actual.getcol("FLAG_ROW", start, count)
            flags_differ += int(np.count_nonzero(left_flag != right_flag))
            row_flags_differ += int(np.count_nonzero(left_row_flag != right_row_flag))
            valid = ~(left_flag | right_flag | left_row_flag | right_row_flag)
            common_valid += int(np.count_nonzero(valid))
            for key in columns:
                selection = valid.any(axis=1) if key in ("WEIGHT", "SIGMA") else valid
                left = expected.getcol(key, start, count)[selection]
                right = actual.getcol(key, start, count)[selection]
                if not np.all(np.isfinite(left)) or not np.all(np.isfinite(right)):
                    raise ValueError(f"{key} has nonfinite unflagged values at row {start}")
                differences[key] += energy(right.astype(np.complex128) - left)
                signal[key] += energy(left)
    nrms = {key: (differences[key] / signal[key]) ** .5 if signal[key] else None for key in columns}
    return dict(
        rows=rows, flag_disagreements=flags_differ, row_flag_disagreements=row_flags_differ,
        common_unflagged_samples=common_valid, nrms=nrms,
        passed=bool(common_valid and not flags_differ and not row_flags_differ
                    and all(value is not None and value <= NRMS_LIMIT for value in nrms.values())),
    )


def product_report(compare, *args, **kwargs):
    try:
        result = compare(*args, **kwargs)
        nrms = result.get("nrms")
        if isinstance(nrms, float) and not math.isfinite(nrms):
            result.update(nrms=None, passed=False, error="NRMS is nonfinite")
        json.dumps(result, allow_nan=False)
        return result
    except (OSError, RuntimeError, ValueError, AssertionError, IndexError, StopIteration) as error:
        return {"passed": False, "error": str(error) or type(error).__name__}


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
    reader = load_reader()
    measurement_sets = {
        INPUT_MS: product_report(compare_ms, reference / INPUT_MS, candidate / INPUT_MS,
                                 ("CORRECTED_DATA",)),
        TARGET_MS: product_report(compare_ms, reference / TARGET_MS, candidate / TARGET_MS,
                                  ("DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
                                  check_spectral_weights=True),
    }
    images = {
        name: product_report(compare_product, candidate / name, reference / name,
                             name, reader, casatools, np)
        for name in PRODUCTS
    }
    return dict(
        reference=f"CASA {version}",
        script_sha256=SCRIPT_SHA256,
        nrms_limit=NRMS_LIMIT,
        passed=all(product["passed"] for product in (*measurement_sets.values(), *images.values())),
        measurement_sets=measurement_sets,
        images=images,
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
