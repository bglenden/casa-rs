"""Small saved image stores for the modular cube operations."""

from pathlib import Path

import numpy as np
import pytest
from casars import tools


def store(api, root):
    root.mkdir()
    base = root / "cube"
    mt = root / "wide"
    image = api.image()
    for kind, terms in (("model", 2), ("residual", 2), ("psf", 3), ("pb", 1), ("sumwt", 3)):
        side = 1 if kind == "sumwt" else 8
        data = np.ones((side, side, 1, 3), dtype=np.float32)
        data *= np.array([1, 2, 3], dtype=np.float32)
        if kind == "pb":
            data /= 4
            data[0] = 0.125
        csys = {}
        if kind == "sumwt":
            image.open(f"{base}.psf")
            coords = image.coordsys()
            csys = coords.torecord()
            coords.done()
            image.done()
        image.fromarray(outfile=f"{base}.{kind}", pixels=data, csys=csys)
        image.done()
        for i in range(terms):
            pixels = np.full((side, side, 1, 1), i + 1, dtype=np.float32)
            if kind == "sumwt":
                image.open(f"{mt}.psf.tt0")
                coords = image.coordsys()
                csys = coords.torecord()
                coords.done()
                image.done()
            image.fromarray(outfile=f"{mt}.{kind}.tt{i}", pixels=pixels, csys=csys)
            image.done()
    return {"cubename": str(base), "mtname": str(mt)}


def pixels(api, path):
    image = api.image()
    image.open(str(path))
    try:
        return image.getchunk(), image.getchunk(getmask=True)
    finally:
        image.done()


def exercise(api, root, reader):
    args = store(reader, root)
    su = api.synthesisutils()
    opts = {**args, "nterms": 2, "reffreq": "1.4GHz"}
    assert su.taylor_coeffs_to_cube(**opts)
    yield pixels(reader, root / "cube.model")
    for kind, suffix, count in [(2, "pb", 1), (2, "pb", 1), (0, "psf", 3), (3, "sumwt", 3), (1, "residual", 2)]:
        assert su.cube_to_taylor_sum(**opts, imtype=kind)
        for i in range(count):
            yield pixels(reader, root / f"wide.{suffix}.tt{i}")
    assert su.apply_freq_dep_pb(**args)
    yield pixels(reader, root / "cube.model")
    assert su.remove_freq_dep_pb(**args)
    yield pixels(reader, root / "cube.residual")
    su.done()


def test_cube_products(tmp_path: Path):
    casa = pytest.importorskip("casatools")
    expected = exercise(casa, tmp_path / "reference", casa)
    actual = exercise(tools, tmp_path / "native", casa)
    for (ref, refmask), (got, mask) in zip(expected, actual, strict=True):
        np.testing.assert_allclose(got, ref, rtol=2e-6, atol=1e-7)
        np.testing.assert_array_equal(mask, refmask)


@pytest.mark.parametrize("custom_mask", [True, False])
def test_preflight_leaves_products_unchanged(tmp_path, custom_mask):
    api = pytest.importorskip("casatools")
    root = tmp_path / "test"
    args = store(api, root)
    beam = root / "wide.pb.tt0"
    image = api.image()
    image.open(str(beam))
    try:
        if custom_mask:
            image.calcmask(mask=f'"{beam}" > 0', name="science")
        else:
            data = image.getchunk()
            data[-1] = 0
            image.putchunk(data)
    finally:
        image.done()
    output = beam if custom_mask else root / "wide.residual.tt0"
    before = pixels(api, output)
    with pytest.raises(RuntimeError):
        tools.synthesisutils().cube_to_taylor_sum(
            **args, reffreq="1.4GHz", imtype=2 if custom_mask else 1, pblimit=-0.2
        )
    after = pixels(api, output)
    for original, current in zip(before, after, strict=True):
        np.testing.assert_array_equal(original, current)


def test_masked_channel_is_skipped(tmp_path):
    casa = pytest.importorskip("casatools")

    def run(api, root):
        args = store(casa, root)
        beam = root / "cube.pb"
        image = casa.image()
        image.open(str(beam))
        try:
            image.calcmask(mask=f'"{beam}" > 0.3', name="coverage")
        finally:
            image.done()
        assert api.synthesisutils().apply_freq_dep_pb(**args)
        return pixels(casa, root / "cube.model")[0]

    expected = run(casa, tmp_path / "reference")
    actual = run(tools, tmp_path / "native")
    np.testing.assert_array_equal(actual, expected)


@pytest.mark.parametrize("shift", ["psf", "sumwt"])
def test_store_spectral_grid(tmp_path, shift):
    casa = pytest.importorskip("casatools")
    results = []
    for index, api in enumerate((casa, tools)):
        root = tmp_path / str(index)
        args = store(casa, root)
        image = casa.image()
        image.open(str(root / f"cube.{shift}"))
        coords = image.coordsys()
        values = coords.referencevalue()["numeric"]
        values[-1] += 1e8
        coords.setreferencevalue(values)
        image.setcoordsys(coords.torecord())
        coords.done()
        image.done()
        su = api.synthesisutils()
        opts = {**args, "nterms": 2, "reffreq": "1.4GHz"}
        if shift == "sumwt":
            with pytest.raises(RuntimeError):
                su.taylor_coeffs_to_cube(**opts)
            assert su.cube_to_taylor_sum(**opts, imtype=3)
            result = "wide.sumwt.tt1"
        else:
            assert su.cube_to_taylor_sum(**opts, imtype=2)
            assert su.cube_to_taylor_sum(**opts, imtype=0)
            result = "wide.psf.tt1"
        su.done()
        results.append(pixels(casa, root / result)[0])
    np.testing.assert_allclose(*results, rtol=2e-6)


def test_inconsistent_psf_channels(tmp_path):
    casa = pytest.importorskip("casatools")
    root = tmp_path / "test"
    args = store(casa, root)
    image = casa.image()
    image.fromarray(outfile=str(root / "cube.psf"), pixels=np.ones((8, 8, 1, 2), dtype="f"), overwrite=True)
    image.done()
    with pytest.raises(RuntimeError, match="PSF cube shape"):
        tools.synthesisutils().cube_to_taylor_sum(**args, nterms=2, reffreq="1.4GHz", imtype=3)
