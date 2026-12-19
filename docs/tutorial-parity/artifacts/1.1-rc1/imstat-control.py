#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Reproduce multi-beam imstat with CASA Python and an installed casars wheel."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import casars
import casatasks
import casatools
import numpy as np
from casars import tasks


def make_cube(name, multi):
    image = casatools.image()
    pixels = np.zeros((9, 9, 1, 4), dtype=np.float32)
    pixels[4, 4, 0, :] = [1, 2, 3, 4]
    try:
        image.fromarray(outfile=name, pixels=pixels)
        image.setbrightnessunit("Jy/beam")
        for channel in range(4 if multi else 1):
            select = {"channel": channel, "polarization": 0} if multi else {}
            image.setrestoringbeam(
                major=f"{180 + 30 * channel}arcsec",
                minor="120arcsec",
                pa="0deg",
                **select,
            )
    finally:
        image.done()


def measure(api, name, options):
    out = api.imstat(imagename=name, **options)
    return {k: np.asarray(out[k]).tolist() if k in out else None for k in ("sum", "rms", "flux")}


def run(root):
    records = {}
    bad = []
    for case in ("single", "multi"):
        name = str(root / f"{case}.image")
        make_cube(name, case == "multi")
        for label, options in (
            ("all", {}),
            ("channel_2", {"chans": "2"}),
            ("planes", {"axes": [0, 1]}),
        ):
            ref = measure(casatasks, name, options)
            actual = measure(tasks, name, options)
            key = f"{case}_{label}"
            records[key] = {"casa": ref, "casars": actual}
            for k in ("sum", "rms", "flux"):
                a, b = ref[k], actual[k]
                if a is None or b is None or np.shape(a) != np.shape(b) or not np.allclose(
                    a, b, rtol=1e-6, atol=1e-12
                ):
                    bad.append(f"{key}.{k}")
    return {
        "casars": casars.__version__,
        "casa": casatasks.version_string(),
        "checks": records,
        "differences": bad,
    }


if __name__ == "__main__":
    with TemporaryDirectory(dir=".") as tmp:
        result = run(Path(tmp))
    print(json.dumps(result, sort_keys=True))
    raise SystemExit(int(bool(result["differences"])))
