# SPDX-License-Identifier: LGPL-3.0-or-later
"""Build signal fixtures and reference products with CASA 6.7.6.14."""

import argparse
import json
import os
from pathlib import Path
import sys

import numpy as np

ORACLES = Path(__file__).resolve().parents[4] / "tools/casa-compat"


def pv_parameters():
    return dict(imagename="pv-input.im", start=[8, 70], end=[182, 70], width=3,
                mask='"pv-input.im" > 0')


def make_pv_input(image):
    x, y, _, channel = np.ogrid[:192, :144, :1, :3]
    pixels = np.where(x % 17 == 0, -1, 5 + x % 13 + y / 32 + channel).astype(np.float32)
    ia = image()
    assert ia.fromarray("pv-input.im", pixels)
    try:
        assert ia.setbrightnessunit("Jy/beam")
        assert ia.setrestoringbeam("5arcsec", "4arcsec", "12deg", log=False)
    finally:
        assert ia.done()


def feather_parameters():
    return dict(highres="high.im", lowres="low.im", effdishdiam=1600.0)


def readback(task, product):
    sys.path.insert(0, str(ORACLES))
    if task == "impv":
        from impv_oracle import snapshot, version_string
    else:
        from feather_oracle import snapshot, version_string
    assert version_string() == "6.7.6.14"
    return snapshot(product)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    os.chdir(args.directory)
    sys.path.insert(0, str(ORACLES))
    from casatasks import feather, impv
    from casatools import image
    from feather_oracle import HIGH_BEAM, LOW_BEAM, make_image, sky

    make_pv_input(image)
    high, low = sky(192, 144)
    make_image("high.im", high, HIGH_BEAM, mask=("highmask", 0.8))
    make_image("low.im", low, LOW_BEAM, longitude_shift=0.25)
    make_image("low-aligned.im", low, LOW_BEAM)
    assert impv(**pv_parameters(), outfile="casa-pv.im") is None
    assert feather(**feather_parameters(), imagename="casa-feather.im") is None
    assert feather(**dict(feather_parameters(), lowres="low-aligned.im"),
                   imagename="casa-feather-aligned.im") is None
    for task, label, name in [
        ("impv", "impv", "casa-pv.im"),
        ("feather", "feather", "casa-feather.im"),
        ("feather", "feather-aligned", "casa-feather-aligned.im"),
    ]:
        Path(f"{label}.json").write_text(json.dumps(readback(task, name), allow_nan=False))


if __name__ == "__main__":
    main()
