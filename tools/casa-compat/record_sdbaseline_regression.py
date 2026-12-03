#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record CASA 6.7.6.14 single-dish baseline fits, masks and residuals."""

import argparse
from contextlib import chdir
import json
from pathlib import Path
from shutil import copytree, rmtree
import tarfile
import tempfile

import casatasks as casa
import numpy as np

from calibration_smoothcal_oracle import opened
from record_casa_returns import make_cal_ms
from record_polcal_regression import omit_lock
from sdbaseline_mask_spline_oracle import CASES, one_spectrum, spectral_lines, spline_input
from sdbaseline_sinusoid_oracle import write_spectra
from sdbaseline_variable_oracle import fit_task, set_spectra, write_parameters


def record_case(root, archive, name, source, options, *, parameters=None):
    output, baseline = (root / f"{name}{suffix}" for suffix in (".ms", ".bltable"))
    reports = [str(root / f"{name}.csv"), str(baseline)]
    if parameters:
        variable = {key: value for key, value in options.items() if key != "blfunc"}
        output, baseline = fit_task(casa.sdbaseline, source, parameters, root / name,
                                    reports=True, **variable)
    else:
        assert casa.sdbaseline(str(source), outfile=str(output), bloutput=reports,
                               blformat=["csv", "table"], **options) is None
    with opened(output) as table:
        result = {column: table.getcol(column) for column in (
            "TIME", "DATA_DESC_ID", "ANTENNA1", "FIELD_ID", "FLAG", "FLAG_ROW", "DATA",
            "WEIGHT", "SIGMA",
        )}
    with opened(baseline) as table:
        for column in ("SCANNO", "ANTNO", "IFNO", "FREQ_ID", "TIME", "NCHAN",
                       "APPLY", "FUNC_TYPE", "FUNC_PARAM", "FUNC_FPARAM", "MASKLIST",
                       "RESULT", "RMS", "CLIP_ITERATION"):
            result[f"fit_{column}"] = table.getcol(column)
    result["metadata"] = json.dumps({"source": source.name, "options": options,
                                     "parameters": parameters.name if parameters else None})
    outcome = root / f"{name}.npz"
    np.savez(outcome, **result)
    archive.add(outcome, arcname=outcome.name)
    report = root / f"{name}.csv"
    archive.add(report, arcname=report.name)


def install_linear_polarization(root, fixtures):
    # CASA split leaves an empty on-disk POLARIZATION row on this TP fixture.
    # Install the equivalent linear autocorrelation receptors from a valid MS.
    polarization_source = root / "linear-correlations.ms"
    make_cal_ms(str(polarization_source), stokes="XX YY")
    for fixture in fixtures:
        rmtree(fixture / "POLARIZATION")
        copytree(polarization_source / "POLARIZATION", fixture / "POLARIZATION")


def record(root, archive):
    lines, _, _ = spectral_lines(root)
    spline, _, _, _ = spline_input(root, lines, 3)
    ripple = one_spectrum(lines, root / "ripple.ms")
    write_spectra(ripple)
    mixed = one_spectrum(lines, root / "mixed-input.ms")
    set_spectra(mixed)
    parameters = write_parameters(
        root, "mixed", "0,0,5~39;45~90,1,3,false,,,,,poly,2,,",
        "0,1,3~80,0,,false,,,,,sinusoid,,,[7,0,3,3]",
    )
    install_linear_polarization(root, (lines, spline, ripple, mixed))
    for fixture in (lines, spline, ripple, mixed):
        archive.add(fixture, arcname=fixture.name, filter=omit_lock)
    archive.add(parameters, arcname=parameters.name)

    for family in ("poly", "chebyshev"):
        record_case(root, archive, family, lines, {
            "blfunc": family, "order": 1, "spw": "*:0~29;42~62;72~95",
        })
    for index in (0, 2, 5):
        threshold, average, width, edges, _ = CASES[index]
        record_case(root, archive, f"auto-{index}", lines, {
            "blfunc": "poly", "order": 1, "maskmode": "auto", "thresh": threshold,
            "avg_limit": average, "minwidth": width, "edge": edges,
        })
    record_case(root, archive, "spline", spline, {
        "blfunc": "cspline", "npiece": 3, "spw": "*:0~23;30~62;69~95",
    })
    record_case(root, archive, "sinusoid", ripple, {
        "blfunc": "sinusoid", "applyfft": True, "fftthresh": "top3",
    })
    record_case(root, archive, "mixed", mixed, {
        "blfunc": "variable", "updateweight": True, "sigmavalue": "rms",
    }, parameters=parameters)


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
