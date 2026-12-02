#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record CASA 6.7.6.14 flagging on complex gain and real Tsys solutions."""

import argparse
from contextlib import chdir
import json
from pathlib import Path
from shutil import copytree
import tarfile
import tempfile

import casatasks as casa
import numpy as np

from flagdata_calibration_oracle import fixture, flags
from flagdata_calibration_rfi_oracle import time_fixture
from record_polcal_regression import omit_lock


def controls(column):
    yield "manual", dict(mode="manual", antenna="A1", spw="0:2~3")
    yield "negated-selection", dict(mode="manual", antenna="!A1", spw="0:1~5")
    yield "preview", dict(mode="manual", antenna="A1", action="calculate")
    yield "unflag", dict(mode="unflag", spw="0:0~7")
    yield "summary", dict(mode="summary", spw="0:2~4", spwchan=True, spwcorr=True,
                          basecnt=True, fieldcnt=True)
    yield "clip", dict(mode="clip", datacolumn=column, correlation="ABS_SOL1",
                       clipminmax=[.1, 1.5], spw="0:0~2")
    yield "clip-imaginary", dict(mode="clip", datacolumn=column, correlation="IMAG_ALL",
                                 clipminmax=[.1, 1.5], spw="0:0~2")
    yield "quack", dict(mode="quack", quackinterval=25., quackmode="beg",
                        antenna="A1", spw="0:2~4")
    yield "extend-polarization", dict(mode="extend", extendpols=True, growtime=0., growfreq=0.)
    yield "extend-frequency", dict(mode="extend", extendpols=False, growtime=0.,
                                   growfreq=0., flagnearfreq=True)
    yield "tfcrop", dict(mode="tfcrop", datacolumn=column, timefit="line", freqfit="line",
                         flagdimension="freq", extendflags=False)
    yield "backup", dict(mode="manual", antenna="A2", flagbackup=True)


def interference(column):
    settings = dict(mode="rflag", datacolumn=column, extendflags=False, timedev=.4,
                    timedevscale=1., freqdev=1000.)
    yield "rflag-narrow", dict(settings, winsize=3)
    yield "rflag-wide", dict(settings, winsize=5)
    yield "rflag-other-plane", dict(settings, winsize=3, correlation="SOL2")
    yield "rflag-diagnostics", dict(mode="rflag", action="calculate",
                                    correlation="REAL_SOL1", datacolumn=column)


def record_case(root, archive, family, name, source, column, options):
    path = root / f"{family}-{name}.cal"
    copytree(source, path)
    result = casa.flagdata(str(path), **({"flagbackup": False} | options))
    metadata = {"input": source.name, "column": column, "settings": options, "report": result}
    recorded = root / f"{family}-{name}.npz"
    np.savez(recorded, flags=flags(path), metadata=json.dumps(metadata, default=lambda v: v.tolist()))
    archive.add(recorded, arcname=recorded.name)


def record(root, archive):
    for source, column in fixture(root):
        family = source.stem
        impulse = time_fixture(source, column, root / f"{family}-impulse.cal")
        for path in (source, impulse):
            archive.add(path, arcname=path.name, filter=omit_lock)
        for name, options in controls(column):
            record_case(root, archive, family, name, source, column, options)
        for name, options in interference(column):
            record_case(root, archive, family, name, impulse, column, options)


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
