"""Paired raw major-cycle products, before synthesisnormalizer."""

import shutil
from pathlib import Path

import numpy as np
import pytest
import test_synthesis_partitions
from casars import tools
from test_synthesisnormalizer import read

ms_fixture = test_synthesis_partitions.ms


def run(api, reader, vis, root, mode, weighting):
    root.mkdir()
    prefix = str(root / "im")
    si = api.synthesisimager()
    count = 4 if mode == "cube" else 1
    cell = "120arcsec" if mode == "wide" else "10arcsec"
    try:
        assert (
            si.selectdata(
                {
                    "msname": vis,
                    "field": "0",
                    "spw": "0:3~6",
                    "datacolumn": "data",
                    "readonly": True,
                }
            )
            is False
        )
        assert (
            si.defineimage(
                {
                    "imagename": prefix,
                    "imsize": [32, 32],
                    "cell": [cell, cell],
                    "phasecenter": "",
                    "stokes": "I",
                    "specmode": "cube" if mode == "cube" else "mfs",
                    "nchan": count,
                },
                {"gridder": "standard", "imagename": prefix},
            )
            is False
        )
        cs = si.getcsys()["coordsys"]
        for key in ["crpix", "cdelt", "crval"]:
            yield key, cs["direction0"][key]
        for key in ["crpix", "cdelt", "crval"]:
            yield "frequency " + key, cs["spectral2"]["wcs"][key]
        if mode == "cube":
            assert si.normalizerinfo({"imagename": prefix, "pblimit": -0.2})
        assert si.updatenchan() == count
        assert si.setweighting(type=weighting) is False
        assert not list(root.glob("im.*"))
        assert si.makepsf() is False
        assert (
            Path(si.getImageName(0, "PSF")).resolve() == Path(prefix + ".psf").resolve()
        )
        if api is tools:
            si.getimstore().done()
        assert not Path(prefix + ".residual").exists()
        assert si.makepb() is False
        if mode == "model":
            assert si.unlockimages()
            ia = reader.image()
            ia.open(prefix + ".psf")
            cs = ia.coordsys()
            ia.done()
            a = np.zeros((32, 32, 1, 1), dtype=np.float32)
            a[15, 17] = 0.25
            ia.fromarray(outfile=prefix + ".model", pixels=a, csys=cs.torecord())
            ia.setbrightnessunit("Jy/pixel")
            cs.done()
            ia.done()
        assert si.executemajorcycle({"lastcycle": False}) is False
        assert si.unlockimages()
    finally:
        si.done()
    for member in ["sumwt", "psf", "pb", "residual"]:
        data, mask = read(reader, prefix + "." + member)
        yield member, data
        yield member + " validity", mask


@pytest.mark.parametrize(
    ("mode", "weighting"),
    [
        ("mfs", "natural"),
        ("cube", "natural"),
        ("mfs", "briggs"),
        ("wide", "natural"),
        ("model", "natural"),
        ("cube", "briggs"),
    ],
)
def test_major(tmp_path, ms_fixture, mode, weighting):
    casa = pytest.importorskip("casatools")
    vis = str(shutil.copytree(ms_fixture, tmp_path / "tiny.ms"))
    reference = run(casa, casa, vis, tmp_path / "casa", mode, weighting)
    actual = run(tools, casa, vis, tmp_path / "native", mode, weighting)
    for (key, a), (other, b) in zip(reference, actual, strict=True):
        assert key == other
        if key.endswith(" validity"):
            np.testing.assert_array_equal(a, b, err_msg=key)
        elif key in ["sumwt", "psf", "pb", "residual"]:
            assert a.shape == b.shape
            error = np.linalg.norm(a - b) / np.linalg.norm(a)
            assert error < 0.001, (
                key,
                error,
                np.min(a),
                np.max(a),
                np.min(b),
                np.max(b),
            )
        else:
            np.testing.assert_allclose(b, a, rtol=1e-9, atol=1e-11, err_msg=key)


def test_call_order():
    si = tools.synthesisimager()
    assert not si.hpg_enabled()
    for method in (
        si.getcsys,
        si.apparentsens,
        si.getweightdensity,
        si.setweightdensity,
        si.makepsf,
        si.defineimage,
        si.setimage,
        si.tuneselectdata,
        si.estimatememory,
        si.getimstore,
        si.unlockimages,
    ):
        with pytest.raises(RuntimeError):
            method()
    assert si.done() is False
    assert si.done() is False


def test_saved_grid_and_store_lifetime(tmp_path, ms_fixture):
    casa = pytest.importorskip("casatools")
    vis = str(shutil.copytree(ms_fixture, tmp_path / "tiny.ms"))
    prefix = str(tmp_path / "store")
    si = tools.synthesisimager()
    si.selectdata({"msname": vis, "field": "0", "spw": "0:3~6", "datacolumn": "data"})
    field = {"imagename": prefix, "imsize": [32, 32], "cell": ["10arcsec"] * 2}
    grid = {"gridder": "standard", "imagename": prefix}
    with pytest.raises(RuntimeError, match="phasecenter"):
        si.defineimage(field, grid)
    si.defineimage({**field, "phasecenter": ""}, grid)
    si.setweighting()
    si.makepsf()
    handle = si.getimstore()
    with pytest.raises(RuntimeError):
        si.getimstore(1)
    with pytest.raises(TypeError):
        si.executemajorcycle({"lastcycle": "false"})
    # Equal dimensions, but shifted by a pixel. Never regrid a saved member.
    ia = casa.image()
    ia.open(prefix + ".psf")
    cs = ia.coordsys()
    ia.done()
    crpix = cs.referencepixel()["numeric"]
    crpix[0] += 1
    cs.setreferencepixel(crpix)
    ia.fromarray(
        outfile=prefix + ".model",
        pixels=np.ones((32, 32, 1, 1), dtype=np.float32),
        csys=cs.torecord(),
    )
    cs.done()
    ia.done()
    with pytest.raises(RuntimeError, match="coordinate system mismatch"):
        si.executemajorcycle()
    assert not Path(prefix + ".residual").exists()
    si.done()
    sn = tools.synthesisnormalizer()
    assert sn.setimstore(handle)
    handle.done()
    assert sn.gatherpsfweight()
    assert sn.dividepsfbyweight()
    sn.done()
    assert read(casa, prefix + ".psf")[0].max() == pytest.approx(1.0)


def predict(api, casa, root, source, last, cube):
    root.mkdir()
    vis = str(shutil.copytree(source, root / "tiny.ms"))
    prefix = str(root / "predict")
    tb = casa.table()
    tb.open(vis, nomodify=False)
    if "MODEL_DATA" not in tb.colnames():
        desc = tb.getcoldesc("DATA")
        desc["dataManagerGroup"] = "testmodel"
        desc["dataManagerType"] = "StandardStMan"
        tb.addcols({"MODEL_DATA": desc})
    seed = np.full_like(tb.getcol("DATA"), 0.45 + 0.23j)
    tb.putcol("MODEL_DATA", seed)
    seed = tb.getcol("MODEL_DATA")
    fields = tb.getcol("FIELD_ID")
    tb.close()
    si = api.synthesisimager()
    try:
        si.selectdata(
            {
                "msname": vis,
                "field": "0",
                "spw": "0:3~6",
                "datacolumn": "data",
                "readonly": False,
                "usescratch": True,
            }
        )
        si.defineimage(
            {
                "imagename": prefix,
                "imsize": [32, 32],
                "cell": ["10arcsec"] * 2,
                "phasecenter": "",
                "stokes": "I",
                "specmode": "cube" if cube else "mfs",
                "nchan": 4 if cube else 1,
            },
            {"gridder": "standard", "imagename": prefix},
        )
        if cube:
            si.normalizerinfo({"imagename": prefix, "pblimit": -0.2})
        si.setweighting()
        si.makepsf()
        si.unlockimages()
        ia = casa.image()
        ia.open(prefix + ".psf")
        cs = ia.coordsys()
        ia.done()
        pixels = np.zeros((32, 32, 1, 4 if cube else 1), dtype=np.float32)
        pixels[15, 17] = [0.25, 0.5, 0.75, 1.0] if cube else 0.25
        ia.fromarray(outfile=prefix + ".model", pixels=pixels, csys=cs.torecord())
        ia.setbrightnessunit("Jy/pixel")
        ia.done()
        cs.done()
        if last and api is tools:
            link = Path(prefix + ".residual")
            link.symlink_to(root / "missing")
            with pytest.raises(RuntimeError, match="linked product"):
                si.executemajorcycle({"lastcycle": True})
            tb.open(vis)
            np.testing.assert_array_equal(tb.getcol("MODEL_DATA"), seed)
            tb.close()
            link.unlink()
        if last:
            assert si.executemajorcycle({"lastcycle": True}) is False
        else:
            assert si.predictmodel() is False
            assert not Path(prefix + ".residual").exists()
    finally:
        si.done()
    tb.open(vis)
    data = tb.getcol("MODEL_DATA")
    tb.done()
    selected = np.zeros_like(data, dtype=bool)
    selected[:, 3:7, fields == 0] = True
    return data, selected, seed


@pytest.mark.parametrize("cube", [False, True], ids=["continuum", "cube"])
@pytest.mark.parametrize("last", [False, True])
def test_prediction(tmp_path, ms_fixture, last, cube):
    casa = pytest.importorskip("casatools")
    a, sel, seed = predict(casa, casa, tmp_path / "casa", ms_fixture, last, cube)
    b, _, _ = predict(tools, casa, tmp_path / "native", ms_fixture, last, cube)
    np.testing.assert_array_equal(b[~sel], seed[~sel])
    assert np.linalg.norm(a[sel] - b[sel]) / np.linalg.norm(a[sel]) < 0.001


def test_product_conflicts(tmp_path, ms_fixture):
    casa = pytest.importorskip("casatools")
    vis = str(shutil.copytree(ms_fixture, tmp_path / "tiny.ms"))
    prefix = str(tmp_path / "cube")
    si = tools.synthesisimager()
    with pytest.raises(RuntimeError, match="2751"):
        si.selectdata({"msname": vis, "field": "0,1"})
    si.selectdata({"msname": vis, "field": "0", "spw": "0:3~6", "datacolumn": "data"})
    si.defineimage(
        {
            "imagename": prefix,
            "phasecenter": "",
            "specmode": "cube",
            "nchan": 4,
            "imsize": [32, 32],
            "cell": ["10arcsec"] * 2,
        },
        {"imagename": prefix, "gridder": "standard"},
    )
    si.normalizerinfo({"imagename": prefix, "pblimit": 0.2})
    si.setweighting()
    si.makepsf()
    ia = casa.image()
    for member in ["psf", "sumwt"]:
        ia.open(prefix + "." + member)
        ia.putchunk(np.full_like(ia.getchunk(), 42))
        ia.done()
    # A mask path can exist without being registered with the image.
    ia.open(prefix + ".pb")
    if "mask0" in ia.maskhandler("get"):
        ia.maskhandler("delete", ["mask0"])
    ia.done()
    Path(prefix + ".pb/mask0").mkdir(exist_ok=True)
    with pytest.raises(RuntimeError, match="mask"):
        si.makepsf()
    for member in ["psf", "sumwt"]:
        assert (read(casa, prefix + "." + member)[0] == 42).all()
    Path(prefix + ".model").symlink_to(tmp_path / "absent")
    with pytest.raises(RuntimeError, match="Broken"):
        si.executemajorcycle()
    si.done()


def prepare_density(api, vis, prefix, mode, cell, cube, uvdist=""):
    si = api.synthesisimager()
    si.selectdata(
        {
            "msname": vis,
            "field": "0",
            "spw": "0:3~6",
            "uvdist": uvdist,
            "datacolumn": "data",
            "readonly": True,
        }
    )
    si.defineimage(
        {
            "imagename": prefix,
            "imsize": [32, 32],
            "cell": [f"{cell}arcsec"] * 2,
            "phasecenter": "",
            "specmode": "cube" if cube else "mfs",
            "nchan": 4 if cube else 1,
        },
        {"imagename": prefix, "gridder": "standard"},
    )
    if cube:
        si.normalizerinfo({"imagename": prefix, "pblimit": -0.2})
    si.setweighting(type="natural")
    assert si.getweightdensity() == ""
    si.setweighting(type=mode)
    return si


@pytest.mark.parametrize(
    "mode,cell,cube",
    [
        ("uniform", 10, False),
        ("uniform", 120, False),
        ("briggs", 120, False),
        ("uniform", 10, True),
        ("briggs", 10, True),
    ],
)
def test_density_exchange(tmp_path, ms_fixture, mode, cell, cube):
    casa = pytest.importorskip("casatools")
    vis = str(shutil.copytree(ms_fixture, tmp_path / "tiny.ms"))

    def prepare(api, name):
        return prepare_density(api, vis, str(tmp_path / name), mode, cell, cube)

    def density(api, name):
        si = prepare(api, name)
        try:
            filename = si.getweightdensity()
            assert filename == str(tmp_path / (name + ".gridwt"))
            if api is tools:
                assert si.getweightdensity() == filename
            si.makepsf()
            si.unlockimages()
        finally:
            si.done()
        image = casa.image()
        image.open(filename)
        try:
            return filename, image.getchunk(), image.miscinfo()
        finally:
            image.done()

    if not cube:
        results = []
        for api, name in [(casa, "sensitivity_ref"), (tools, "sensitivity_native")]:
            si = prepare(api, name)
            try:
                results.append(si.apparentsens())
                assert (tmp_path / (name + ".psf")).is_dir()
            finally:
                si.done()
        for key in ("effSens", "relToNat"):
            assert results[1][key] == pytest.approx(results[0][key], rel=1e-5)
    reference, expected, meta = density(casa, "ref")
    actual, pixels, info = density(tools, "native")
    np.testing.assert_allclose(pixels, expected, rtol=1e-5)
    for key in ["f2", "d2", "numfield", "multimapsize", "val0"]:
        np.testing.assert_allclose(info[key], meta[key], rtol=1e-5)
    assert info["key0"] == meta["key0"]
    for api, name, source in [
        (casa, "from_native", actual),
        (tools, "from_casa", reference),
    ]:
        si = prepare(api, name)
        try:
            si.setweighting(type="natural")
            if api is tools:
                with pytest.raises(RuntimeError):
                    si.setweightdensity(str(tmp_path / "ref.psf"))
                assert si.getweightdensity() == ""
            assert si.setweightdensity(source) is False
            si.makepsf()
            si.unlockimages()
        finally:
            si.done()
    for suffix in (".sumwt", ".psf"):
        a = read(casa, str(tmp_path / ("from_native" + suffix)))[0]
        b = read(casa, str(tmp_path / ("from_casa" + suffix)))[0]
        np.testing.assert_array_equal(
            a, read(casa, str(tmp_path / ("ref" + suffix)))[0]
        )
        direct = read(casa, str(tmp_path / ("native" + suffix)))[0]
        if mode == "briggs":
            # The persisted Float coefficient rounds the native f64 denominator.
            limit = 2e-6 if cube else 1e-6
            assert np.linalg.norm(b - direct) < limit * np.linalg.norm(direct)
        else:
            np.testing.assert_array_equal(b, direct)
        # CASA drops the final grid row and column. See CASA (C++) bugs.md #2751.
        edge = mode == "uniform" and cell == 120 and suffix == ".psf"
        limit = 0.00113 if edge else 0.001
        assert np.linalg.norm(a - b) < limit * np.linalg.norm(a), suffix


def read_density(reader, prefix):
    image = reader.image()
    assert image.open(prefix + ".gridwt")
    try:
        return image.getchunk(), image.miscinfo()
    finally:
        image.done()


@pytest.mark.parametrize("mode", ["uniform", "briggs"])
def test_partition_density_exchange(tmp_path, ms_fixture, mode):
    """Recombine unequal baseline selections, then consume the returned path."""
    casa = pytest.importorskip("casatools")
    vis = str(shutil.copytree(ms_fixture, tmp_path / "tiny.ms"))
    reference = []
    for api, name in [(casa, "casa"), (tools, "native")]:
        # Seed the destination with the first part, never the whole-grid answer.
        control, full, *parts = prefixes = [str(tmp_path / f"{name}-{i}") for i in range(4)]
        for prefix, uvdist in zip(prefixes, ["", "<100m", "<100m", ">100m"], strict=True):
            si = prepare_density(api, vis, prefix, mode, 10, False, uvdist)
            try:
                assert si.getweightdensity() == prefix + ".gridwt"
                si.makepsf()
                si.unlockimages()
            finally:
                si.done()
        whole, meta = read_density(casa, control)
        inputs = [read_density(casa, p) for p in parts]
        combined = sum(x.astype(np.float64) for x, _ in inputs)
        np.testing.assert_array_equal(whole, combined)
        f2 = 1.0
        if mode == "briggs":
            f2 = sum(
                info["f2"][0] * np.square(x.astype(np.float64)).sum()
                for x, info in inputs
            ) / np.square(combined).sum()
            assert f2 == pytest.approx(meta["f2"][0], rel=1e-5)
            assert not np.isclose(f2, inputs[0][1]["f2"][0])
        normalizer = api.synthesisnormalizer()
        try:
            normalizer.setupnormalizer({"imagename": full, "partimagenames": parts})
            assert normalizer.gatherweightdensity()
            normalizer.unlockimages()
            pixels, info = read_density(casa, full)
            np.testing.assert_array_equal(pixels, whole)
            assert info["f2"][0] == pytest.approx(f2, rel=1e-5)
            assert info["d2"][0] == (1 if mode == "briggs" else 0)
            source = normalizer.scatterweightdensity()
            assert source == full + ".gridwt"
            normalizer.unlockimages()
            for p, (_, original) in zip(parts, inputs, strict=True):
                scattered, metadata = read_density(casa, p)
                np.testing.assert_array_equal(scattered, pixels)
                # SIImageStore copies only pixels. The global file is authoritative.
                np.testing.assert_array_equal(metadata["f2"], original["f2"])
        finally:
            normalizer.done()
        # Read each global density with the other implementation.
        replay = str(tmp_path / f"{name}-readback")
        si = prepare_density(tools if api is casa else casa, vis, replay, mode, 10, False)
        try:
            si.setweightdensity(source)
            si.makepsf()
            si.unlockimages()
        finally:
            si.done()
        for suffix in (".sumwt", ".psf"):
            expected = read(casa, control + suffix)[0]
            actual = read(casa, replay + suffix)[0]
            assert np.linalg.norm(actual - expected) <= 0.001 * np.linalg.norm(expected)
        reference.append((pixels, f2))
    np.testing.assert_array_equal(reference[0][0], reference[1][0])
    assert reference[0][1] == pytest.approx(reference[1][1], rel=1e-5)
