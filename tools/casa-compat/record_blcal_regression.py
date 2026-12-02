#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record CASA 6.7.6.14 baseline-based solutions for planted non-closing errors."""

import argparse
from contextlib import chdir
import json
from pathlib import Path
import tarfile
import tempfile

import casatasks as casa
import numpy as np

from blcal_oracle import check_frequency_law, copy_ms, selected_inputs, source, weighted_windows
from calibration_smoothcal_oracle import opened
from record_polcal_regression import omit_lock

ROW_KEYS = ("ANTENNA2", "ANTENNA1", "TIME", "SPECTRAL_WINDOW_ID", "FIELD_ID", "OBSERVATION_ID")


def record_case(root, archive, name, vis, options, *, apply=False):
    table_path = root / f"{name}.cal"
    assert casa.blcal(str(vis), str(table_path), field="FLUX", **options) is None
    if name == "frequency":
        check_frequency_law(vis, table_path)
    with opened(table_path) as table:
        order = np.lexsort([table.getcol(key) for key in ROW_KEYS])
        result = {key: table.getcol(key)[..., order] for key in (
            *ROW_KEYS, "CPARAM", "FLAG", "SNR", "PARAMERR", "SCAN_NUMBER", "INTERVAL",
        )}
        result["VisCal"] = table.getkeyword("VisCal")
    if apply:
        corrected = root / f"{name}-corrected.ms"
        copy_ms(vis, corrected)
        assert casa.applycal(str(corrected), field="FLUX", gaintable=[str(table_path)],
                             calwt=True, flagbackup=False) is None
        with opened(corrected) as table:
            for key in ("CORRECTED_DATA", "FLAG", "WEIGHT"):
                result[f"applied_{key}"] = table.getcol(key)
    result["metadata"] = json.dumps({"source": vis.name, "options": options})
    output = root / f"{name}.npz"
    np.savez(output, **result)
    archive.add(output, arcname=output.name)


def record(root, archive):
    vis = source(root)
    full = source(root, "RR RL LR LL")
    selected = selected_inputs(root, vis)
    combined = weighted_windows(root, vis)
    for dataset in (vis, full, selected, combined):
        archive.add(dataset, arcname=dataset.name, filter=omit_lock)
    for case, options in (
        ("scalar", {}),
        ("frequency", {"freqdep": True}),
        ("phase-only", {"calmode": "p"}),
        ("amplitude-only", {"calmode": "a"}),
        ("time-bin", {"solint": "13s"}),
        ("channel-bin", {"solint": "inf,4chan", "freqdep": True}),
        ("normalized", {"freqdep": True, "solnorm": True}),
    ):
        record_case(root, archive, case, vis, options, apply=case in {"scalar", "frequency"})
    record_case(root, archive, "four-correlations", full, {"freqdep": True}, apply=True)
    record_case(root, archive, "intent", selected, {"intent": "*BANDPASS*"})
    record_case(root, archive, "combine-windows", combined, {
        "combine": "spw,obs,scan", "freqdep": True, "solint": "inf",
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if casa.version_string() != "6.7.6.14":
        raise RuntimeError("record this fixture with CASA 6.7.6.14")
    output = args.output.resolve()
    with tempfile.TemporaryDirectory(dir=output.parent) as work:
        with chdir(work), tarfile.open(output, "w:xz") as archive:
            record(Path(work), archive)


if __name__ == "__main__":
    main()
