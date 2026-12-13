"""Modular minor-cycle and restoration comparisons on saved image stores."""

import numpy as np
import pytest
from casars import tools
from test_synthesisnormalizer import read, write_store


def store(casa, root, case):
    p = write_store(casa, root, False)
    im = casa.image()
    for kind in ["model", "psf", "residual"]:
        im.open(p + "." + kind)
        a = im.getchunk()
        if kind == "psf":
            a /= 8.0 if case == "weak" else 4.0
            if case == "clark":
                im.setrestoringbeam(major="5arcmin", minor="2arcmin", pa="30deg")
            else:
                im.setrestoringbeam(major="3arcmin", minor="3arcmin", pa="0deg")
        else:
            a.fill(0)
            if kind == "residual":
                a[8, 8] = 2.0
                if case == "extended":
                    a[7:10, 6:9] += 0.4
        im.putchunk(a)
        im.done()
    if case == "empty":
        im.fromarray(
            outfile=p + ".mask", pixels=np.zeros((16, 16, 1, 1), dtype=np.float32)
        )
        im.done()
    if case != "arcmin":
        for path in root.glob("im.*"):
            im.open(str(path))
            cs = im.coordsys()
            cs.setunits(["rad", "rad", "", "Hz"])
            im.setcoordsys(cs.torecord())
            cs.done()
            im.done()
    return p


def cycle(api, casa, root, case):
    p = store(casa, root, case)
    dc = api.synthesisdeconvolver()
    try:
        setup = {
            "imagename": p,
            "deconvolver": "clark" if case == "clark" else "hogbom",
            "fullsummary": case != "compact",
            "nsigma": 0.0,
        }
        assert dc.setupdeconvolution(setup) is False
        yield "memory", dc.estimatememory([16, 16, 1, 1])
        yield "initial", dc.initminorcycle()
        assert dc.setupmask()
        yield "masked", dc.initminorcycle()
        assert not dc.setupmask()
        result = dc.executeminorcycle(
            {
                "cycleniter": 0 if case == "zero" else 3,
                "cyclethreshold": 3.0 if case == "threshold" else 0.01,
                "thresholdreached": False,
                "loopgain": 0.1,
                "nsigma": 0.0,
            }
        )
        yield "cycle", result
        yield "next", dc.initminorcycle()
        assert dc.checkrestoringbeam() is False
        assert dc.restore() is False
        assert dc.pbcor() is False
    finally:
        dc.done()
    for kind in ["model", "residual", "mask", "image", "image.pbcor"]:
        pixels, mask = read(casa, p + "." + kind)
        yield kind, pixels
        yield kind + " mask", mask


@pytest.mark.parametrize(
    "case", ["compact", "extended", "empty", "threshold", "zero", "clark", "weak"]
)
def test_cycle(tmp_path, case):
    casa = pytest.importorskip("casatools")
    reference = cycle(casa, casa, tmp_path / "casa", case)
    actual = cycle(tools, casa, tmp_path / "native", case)
    for (key, a), (other, b) in zip(reference, actual, strict=True):
        assert key == other
        if isinstance(a, dict):
            assert a.keys() == b.keys()
            for k, v in a.items():
                np.testing.assert_allclose(
                    b[k], v, rtol=2e-5, atol=1.0e-6, err_msg=key + " " + k
                )
        else:
            np.testing.assert_allclose(b, a, rtol=2e-5, atol=1.0e-6, err_msg=key)


def test_invalid_order():
    dc = tools.synthesisdeconvolver()
    with pytest.raises(RuntimeError):
        dc.setupmask()
    with pytest.raises(RuntimeError):
        dc.setupdeconvolution()
    with pytest.raises(NotImplementedError, match="2755"):
        dc.interactivegui()
    assert dc.done() is False
    assert dc.done() is False


@pytest.mark.parametrize("case", ["compact", "arcmin", "opposite"])
def test_physical_beam(tmp_path, case):
    casa = pytest.importorskip("casatools")
    p = store(casa, tmp_path / case, case)
    im = casa.image()
    im.open(p + ".model")
    model = im.getchunk()
    model[5, 8] = 1.0
    if case == "opposite":
        model[11, 8] = -1.0
    im.putchunk(model)
    im.done()
    dc = tools.synthesisdeconvolver()
    dc.setupdeconvolution({"imagename": p})
    assert dc.initminorcycle()["maxpsfsidelobe"] == pytest.approx(0.157696694)
    dc.restore()
    dc.done()
    signal = read(casa, p + ".image")[0] - read(casa, p + ".residual")[0]
    x, y = np.indices((16, 16))

    def gaussian(center):
        dx = (x - center + 8) % 16 - 8
        return np.exp(-4 * np.log(2) * (dx**2 + (y - 8) ** 2) / 9)

    expected = gaussian(5)
    if case == "opposite":
        expected -= gaussian(11)
    np.testing.assert_allclose(signal[:, :, 0, 0], expected, atol=2e-7)


def test_refresh_image_mask(tmp_path):
    casa = pytest.importorskip("casatools")
    p = store(casa, tmp_path / "masks", "compact")
    dc = tools.synthesisdeconvolver()
    dc.setupdeconvolution({"imagename": p})
    im = casa.image()
    for condition in ["> 0", "== 0", None]:
        im.open(p + ".residual")
        if "mask0" in im.maskhandler("get"):
            im.maskhandler("delete", ["mask0"])
        if condition:
            im.calcmask(f'"{p}.residual" {condition}', name="mask0")
        im.done()
        dc.restore()
        np.testing.assert_array_equal(
            read(casa, p + ".image")[1], read(casa, p + ".residual")[1]
        )
    dc.done()


def test_missing_mask_and_controls(tmp_path):
    casa = pytest.importorskip("casatools")
    p = store(casa, tmp_path / "missing", "compact")
    dc = tools.synthesisdeconvolver()
    for key in ["pbmask", "fracofpeak"]:
        with pytest.raises(RuntimeError, match=key):
            dc.setupdeconvolution({"imagename": p, key: 1.0})
    dc.setupdeconvolution({"imagename": p})
    dc.initminorcycle()
    controls = {
        "cycleniter": 3,
        "loopgain": 0.1,
        "cyclethreshold": 0.01,
        "thresholdreached": False,
        "nsigma": 0.0,
    }
    assert dc.executeminorcycle(controls)["iterdone"] == 0
    assert not read(casa, p + ".model")[0].any()
    with pytest.raises(RuntimeError, match="initminorcycle"):
        dc.executeminorcycle(controls)
    dc.done()


def test_custom_mask_conflict_preserves_image(tmp_path):
    casa = pytest.importorskip("casatools")
    p = store(casa, tmp_path / "conflict", "compact")
    dc = tools.synthesisdeconvolver()
    dc.setupdeconvolution({"imagename": p})
    dc.restore()
    im = casa.image()
    im.open(p + ".image")
    im.calcmask(f'"{p}.image" > 0', name="custom")
    old = im.restoringbeam()
    pixels = im.getchunk()
    im.done()
    im.open(p + ".psf")
    im.setrestoringbeam(major="4arcmin", minor="3arcmin", pa="0deg")
    im.done()
    im.open(p + ".residual")
    im.calcmask(f'"{p}.residual" == 0', name="mask0")
    im.putchunk(np.ones_like(pixels))
    im.done()
    with pytest.raises(RuntimeError, match="custom"):
        dc.restore()
    dc.done()
    im.open(p + ".image")
    assert im.restoringbeam() == old
    np.testing.assert_array_equal(im.getchunk(), pixels)
    assert "custom" in im.maskhandler("get")
    im.done()


def test_fractional_mask_refused(tmp_path):
    casa = pytest.importorskip("casatools")
    p = store(casa, tmp_path / "fractional", "empty")
    im = casa.image()
    im.open(p + ".mask")
    im.putchunk(np.full_like(im.getchunk(), 0.25))
    im.done()
    dc = tools.synthesisdeconvolver()
    dc.setupdeconvolution({"imagename": p})
    with pytest.raises(RuntimeError, match="binary"):
        dc.initminorcycle()
    dc.done()
