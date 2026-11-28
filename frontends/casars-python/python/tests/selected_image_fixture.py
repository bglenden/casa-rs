# SPDX-License-Identifier: LGPL-3.0-or-later
"""Input fixtures usable by CASA or casa-rs for selected-image tests."""

import numpy as np

BOX = "2,3,381,252"
LOWER = [2, 3, 0, 1]
UPPER = [381, 252, 1, 6]
STRIDE = [2, 2, 1, 2]


def make_inputs(api, directory, shape=(384, 256, 2, 8)):
    x, y, stokes, channel = np.ogrid[tuple(slice(n) for n in shape)]
    pixels = (2 + x % 11 + y % 7 + stokes + channel / 2).astype(np.float32)
    beam = np.broadcast_to((5 + x % 7) / 16 + (channel % 3) / 8, shape)
    good = (x + y + stokes + channel) % 47 != 0
    beam_good = (x + 2 * y + stokes + channel) % 53 != 0
    ia = api.image()
    for name, data, mask in (("cube.im", pixels, good), ("beam.im", beam, beam_good)):
        assert ia.fromarray(str(directory / name), np.asarray(data, dtype=np.float32))
        assert ia.setbrightnessunit("Jy/beam")
        assert ia.setmiscinfo({"purpose": "selected image cancellation"})
        assert ia.putregion(pixelmask=np.asarray(mask, dtype=bool))
        assert ia.done()
    if hasattr(api, "regionmanager"):
        rg = api.regionmanager()
        assert rg.tofile(str(directory / "stride.rgn"), rg.box(blc=LOWER, trc=UPPER, inc=STRIDE))
        rg.done()


def case_parameters(case):
    if case == "pbcor":
        return dict(imagename="cube.im", pbimage="beam.im", box=BOX, chans="1~6",
                    cutoff=0.35, mask='"cube.im" > 4')
    if case == "strided":
        return dict(imagename="cube.im", region="stride.rgn", mask='"cube.im" > 4')
    return dict(imagename="cube.im", box=BOX, chans="1~6", mask='"cube.im" > 4')
