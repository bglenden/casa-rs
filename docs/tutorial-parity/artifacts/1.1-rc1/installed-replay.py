#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Replay saved CASA reference values on an installed wheel, without imaging.

Use CASA Python with the installed package exposed to run --prepare once.
Then run with a wheel's own Python from the same writable working directory.
With --irc, supply casa.image and native.image from the IRC noise check.
All file names are relative to a space-free scratch directory.
"""

import argparse
import hashlib
import json
from pathlib import Path
import runpy

import numpy as np


def prepare():
    import casatools

    helper = runpy.run_path(str(Path(__file__).with_name("imstat-control.py")))
    for kind in ("single", "multi"):
        helper["make_cube"](kind + ".image", kind == "multi")
    im = casatools.image()
    try:
        im.fromarray(
            outfile="range.image",
            pixels=np.arange(1, 13, dtype=np.float32).reshape((2, 2, 1, 3), order="F"),
        )
        im.setbrightnessunit("Jy/beam")
        for channel in range(3):
            im.setrestoringbeam(
                major=f"{180 + 30 * channel}arcsec", minor="120arcsec", pa="0deg",
                channel=channel, polarization=0,
            )
    finally:
        im.done()


def recheck(include_irc):
    import casars
    from casars import _core, tasks

    assert casars.__version__ == "1.1.0rc1"
    source = Path(__file__).with_name("imstat-fix.json")
    controls = json.loads(source.read_text())
    actual = {}
    fields = ("sum", "rms", "flux")

    def check(label, image, options, expected):
        observed = tasks.imstat(imagename=image, **options)
        actual[label] = {}
        for field, values in expected.items():
            value = np.asarray(observed[field])
            assert value.shape == np.shape(values), (label, field, value.shape)
            np.testing.assert_allclose(value, values, rtol=1e-6, atol=1e-12)
            actual[label][field] = value.tolist()
        return observed

    for kind in ("single", "multi"):
        for case, kw in (("all", {}), ("channel_2", {"chans": "2"}), ("planes", {"axes": [0, 1]})):
            label = f"{kind}_{case}"
            reference = controls["synthetic"]["checks"][label]["casa"]
            check(label, kind + ".image", kw, {k: reference[k] for k in fields})
    # Independent CASA 6.7.6-14 checks with the first channel fully masked.
    mask = {"mask": '"range.image">=5.0'}
    check("masked", "range.image", mask, {"flux": [1.6697811362750394]})
    check("masked_planes", "range.image", dict(mask, axes=[0, 1]),
          {"flux": [0.0, 3.278014630839394, 4.633347603205682]})
    # CASA fit-half throws on the empty channel. Its nonempty selection
    # chans="1~2" is the comparison for the same eight retained pixels.
    check("masked_fit_half", "range.image", dict(mask, algorithm="fit-half"),
          {"flux": [1.6697811365394684]})
    check("gap", "multi.image", {"chans": "0,2"}, {"flux": [0.10089646975353736]})
    for axes in ([0, 1, 2], [0, 1, 3], [0, 1, 2, 3]):
        result = tasks.imstat(imagename="multi.image", axes=axes)
        assert "flux" not in result
        actual["axes_" + "_".join(map(str, axes))] = {"flux_suppressed": True}
    if include_irc:
        for image, rows in controls["irc10216_noise"].items():
            for label, row in rows.items():
                kw = {} if label == "all" else {"axes": [0, 1]} if label == "planes" else {"chans": label}
                values = check(f"irc_{image}_{label}", image + ".image", kw,
                               {k: v["casa"] for k, v in row.items()})
                if label == "all":
                    actual[f"irc_{image}_all"] = {
                        key: np.asarray(value).tolist()
                        for key, value in values.items()
                        if key not in ("imagename", "messages")
                    }
                for key in ("sum", "rms"):
                    np.testing.assert_array_equal(values[key], row[key]["patched"])
    return {
        "version": casars.__version__,
        "extension_sha256": hashlib.sha256(Path(_core.__file__).read_bytes()).hexdigest(),
        "reference_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "checks": actual,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepare", action="store_true")
    parser.add_argument("--irc", action="store_true")
    args = parser.parse_args()
    if args.prepare:
        prepare()
    else:
        print(json.dumps(recheck(args.irc), indent=2, allow_nan=False))
