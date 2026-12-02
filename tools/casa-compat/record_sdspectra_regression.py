#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record CASA 6.7.6.14 smoothing and fitting of synthetic single-dish lines."""

import argparse
from contextlib import chdir
import json
from pathlib import Path
import tarfile
import tempfile

import casatasks as casa
import numpy as np

from calibration_smoothcal_oracle import opened
from record_polcal_regression import omit_lock
from record_sdbaseline_regression import install_linear_polarization
from sdfit_oracle import line_map, timed_spectra
from sdsmooth_oracle import check_pixels


def record_fit(root, archive, name, vis, options):
    report = root / f"{name}.txt"
    result = casa.sdfit(str(vis), outfile=str(report), **options)
    outcome = root / f"{name}.json"
    outcome.write_text(json.dumps({"source": vis.name, "options": options, "result": result}))
    for product in (report, outcome):
        archive.add(product, arcname=product.name)


def record_smooth(root, archive, name, vis, options):
    output = root / f"{name}.ms"
    assert casa.sdsmooth(str(vis), outfile=str(output), **options) is None
    check_pixels(vis, output, options["kernel"], options["kwidth"],
                 column="CORRECTED_DATA" if options.get("datacolumn") else "DATA")
    with opened(output) as table:
        result = {key: table.getcol(key) for key in (
            "TIME", "DATA", "DATA_DESC_ID", "FIELD_ID", "ANTENNA1", "ANTENNA2", "FLAG",
            "FLAG_ROW", "WEIGHT", "SIGMA", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM",
        )}
    result["options"] = json.dumps(options)
    product = root / f"{name}.npz"
    np.savez(product, **result)
    archive.add(product, arcname=product.name)


def record(root, archive):
    lines, _, _ = line_map(root)
    timing = timed_spectra(root, lines)
    install_linear_polarization(root, (lines, timing))
    for vis in (lines, timing):
        archive.add(vis, arcname=vis.name, filter=omit_lock)

    for name, vis, options in (
        ("separate", lines, {"spw": "1:8~44;45~90", "nfit": [1, 1]}),
        ("joint", lines, {"spw": "0:8~90", "nfit": 2}),
        ("lorentzian", lines, {"datacolumn": "CORRECTED", "spw": "0:14~81^2",
                               "pol": "YY", "fitfunc": "lorentzian", "nfit": [1]}),
        ("polarization", timing, {"polaverage": "geometric", "nfit": [1]}),
        ("time-polarization", timing, {"timebin": "8s", "timespan": "scan",
                                      "polaverage": "geometric", "nfit": [1]}),
    ):
        record_fit(root, archive, name, vis, options)
    record_smooth(root, archive, "gaussian", lines, {"kernel": "gaussian", "kwidth": 5})
    record_smooth(root, archive, "boxcar", lines, {
        "kernel": "boxcar", "kwidth": 4, "datacolumn": "CORRECTED",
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
