"""Paired raw major-cycle products, before synthesisnormalizer."""

import shutil
import tarfile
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


SD_ARCHIVE = (
    Path(__file__).resolve().parents[4]
    / "libs/imaging/casa-imaging/tests/data/tsdimaging_task_inputs.tar.gz"
)


def _unpack_sd_ms(dest: Path) -> str:
    with tarfile.open(SD_ARCHIVE, "r:gz") as archive:
        archive.extractall(dest, filter="data")
    return str(dest / "map.ms")


def _add_scaled_columns(vis: str, corrected_scale: float = 2.0, model_scale: float = 0.5) -> None:
    tb = tools.table()
    tb.open(vis, nomodify=False)
    try:
        data = tb.getcol("DATA")
        for col, scale in [("CORRECTED_DATA", corrected_scale), ("MODEL_DATA", model_scale)]:
            if col not in tb.colnames():
                desc = tb.getcoldesc("DATA")
                desc["dataManagerGroup"] = f"test_{col}"
                desc["dataManagerType"] = "StandardStMan"
                tb.addcols({col: desc})
            tb.putcol(col, data * scale)
    finally:
        tb.close()


def _inspect_image(api, path: str) -> dict:
    ia = api.image()
    ia.open(path)
    try:
        arr = ia.getchunk()
        mask = ia.getchunk(getmask=True)
        return {
            "arr": arr,
            "mask": mask,
            "unit": ia.brightnessunit(),
            "beam": ia.restoringbeam(),
            "miscinfo": ia.miscinfo(),
            "csys": ia.coordsys().torecord(),
        }
    finally:
        ia.done()


def _assert_science_match(actual: dict, expected: dict, label: str, nrms_limit: float = 0.001):
    a, b = actual["arr"], expected["arr"]
    assert a.shape == b.shape, f"{label}: shape {a.shape} != {b.shape}"
    np.testing.assert_array_equal(np.isfinite(a), np.isfinite(b), err_msg=f"{label}: finiteness")
    assert np.isfinite(a).all(), f"{label}: non-finite values"
    np.testing.assert_array_equal(actual["mask"], expected["mask"], err_msg=f"{label}: mask")
    assert actual["unit"] == expected["unit"], f"{label}: unit {actual['unit']!r} != {expected['unit']!r}"
    assert bool(actual["beam"]) == bool(expected["beam"]), f"{label}: beam presence"
    denom = float(np.linalg.norm(b))
    diff = float(np.linalg.norm(a - b))
    nrms = diff / denom if denom > 0 else diff
    assert nrms <= nrms_limit, f"{label}: nRMS {nrms:.6e} > {nrms_limit}"


def test_singledish_standalone_and_errors(tmp_path):
    """Offline standalone verification of makesdimage, makesdpsf, makeimage, flags, and collisions."""
    vis = _unpack_sd_ms(tmp_path)
    _add_scaled_columns(vis, corrected_scale=2.0, model_scale=0.5)

    # Call order before selectdata / defineimage.
    fresh = tools.synthesisimager()
    for call in (
        lambda: fresh.makeimage(type="observed", image=str(tmp_path / "nope")),
        fresh.makesdimage,
        fresh.makesdpsf,
    ):
        with pytest.raises(RuntimeError):
            call()

    root = tmp_path / "sd"
    root.mkdir()
    prefix = str(root / "cube")
    si = tools.synthesisimager()
    try:
        assert (
            si.selectdata(
                {
                    "msname": vis,
                    "state": "OBSERVE_TARGET#ON_SOURCE",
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
                    "imsize": [40, 40],
                    "cell": ["3arcsec", "3arcsec"],
                    "phasecenter": "J2000 18h00m00s -23d00m00s",
                    "stokes": "I",
                    "specmode": "cube",
                    "nchan": 3,
                    "start": 0,
                    "width": 1,
                },
                {
                    "gridder": "singledish",
                    "imagename": prefix,
                    "convfunc": "SF",
                    "pointingcolumntouse": "direction",
                    "convertfirst": "never",
                },
            )
            is False
        )
        assert si.updatenchan() == 3
        assert si.makesdimage() is False
        assert si.makesdpsf() is False
        assert si.unlockimages() is True

        img = _inspect_image(tools, prefix + ".image")
        psf = _inspect_image(tools, prefix + ".psf")
        wgt = _inspect_image(tools, prefix + ".weight")
        sumwt = _inspect_image(tools, prefix + ".sumwt")
        assert img["arr"].shape == (40, 40, 1, 3)
        assert sumwt["arr"].shape == (1, 1, 1, 3)
        assert img["unit"] == ""
        assert psf["unit"] == ""
        assert not img["beam"]
        assert not psf["beam"]
        assert sumwt["miscinfo"].get("useweightimage") is True
        np.testing.assert_array_equal(sumwt["arr"], np.ones((1, 1, 1, 3), dtype=np.float32))
        np.testing.assert_array_equal(psf["arr"], wgt["arr"])

        # makeimage types: singledish (=2x), singledish-observed (=1x), model (=0.5x), residual (=1.5x), coverage, psf.
        outs = {}
        for kind in (
            "singledish",
            "singledish-observed",
            "observed",
            "corrected",
            "model",
            "residual",
            "coverage",
            "psf",
        ):
            out_path = str(root / f"mi_{kind}")
            assert si.makeimage(type=kind, image=out_path) is True
            outs[kind] = _inspect_image(tools, out_path)["arr"]

        norm_obs = np.divide(
            img["arr"],
            wgt["arr"],
            out=np.zeros_like(img["arr"]),
            where=wgt["arr"] > 0,
        )
        np.testing.assert_allclose(outs["singledish-observed"], norm_obs, rtol=1e-6, atol=1e-6)
        np.testing.assert_allclose(outs["observed"], norm_obs, rtol=1e-6, atol=1e-6)
        np.testing.assert_allclose(outs["singledish"], 2.0 * norm_obs, rtol=1e-6, atol=1e-6)
        np.testing.assert_allclose(outs["corrected"], 2.0 * norm_obs, rtol=1e-6, atol=1e-6)
        np.testing.assert_allclose(outs["model"], 0.5 * norm_obs, rtol=1e-6, atol=1e-6)
        np.testing.assert_allclose(outs["residual"], 1.5 * norm_obs, rtol=1e-6, atol=1e-6)
        np.testing.assert_array_equal(outs["coverage"], wgt["arr"])
        np.testing.assert_array_equal(outs["psf"], np.where(wgt["arr"] > 0, 1.0, 0.0))

        # Re-writing an existing compatible target succeeds cleanly.
        assert si.makeimage(type="observed", image=str(root / "mi_observed")) is True

        # Cross-mode and invalid request errors.
        with pytest.raises(RuntimeError):
            si.makepsf()
        with pytest.raises(RuntimeError):
            si.makeimage(type="bogus_type", image=str(root / "bad"))
        with pytest.raises(RuntimeError):
            si.makeimage(type="observed", image="")
        with pytest.raises(RuntimeError):
            si.makeimage(type="observed", image=str(root / "bad"), model=1)
        with pytest.raises(NotImplementedError, match="2792"):
            si.makeimage(
                type="observed",
                image=str(root / "bad"),
                compleximage=str(root / "cimg"),
            )
        with pytest.raises(NotImplementedError, match="2792"):
            si.makeimage(type="holography", image=str(root / "bad"))

        # Regular-file collision preserves the file and leaves no staging directories.
        blocker = root / "blocker"
        blocker.write_text("preserve", encoding="utf-8")
        with pytest.raises(RuntimeError):
            si.makeimage(type="observed", image=str(blocker))
        assert blocker.read_text(encoding="utf-8") == "preserve"
        assert not [p for p in root.iterdir() if p.name.startswith(".")]
    finally:
        si.done()

    # After done(), calls fail cleanly.
    with pytest.raises(RuntimeError):
        si.makesdimage()

    # Missing MODEL_DATA/CORRECTED_DATA: strict model/residual fail with zero leftovers;
    # singledish falls back to DATA (matching CASA SDGrid::makeImage).
    vis_data_only = str(shutil.copytree(vis, tmp_path / "map_data_only.ms"))
    tb = tools.table()
    tb.open(vis_data_only, nomodify=False)
    try:
        drop_cols = [c for c in ("CORRECTED_DATA", "MODEL_DATA") if c in tb.colnames()]
        if drop_cols:
            tb.removecols(drop_cols)
    finally:
        tb.close()
    miss_root = tmp_path / "sd_missing"
    miss_root.mkdir()
    si_miss = tools.synthesisimager()
    try:
        si_miss.selectdata(
            {
                "msname": vis_data_only,
                "state": "OBSERVE_TARGET#ON_SOURCE",
                "datacolumn": "data",
                "readonly": True,
            }
        )
        si_miss.defineimage(
            {
                "imagename": str(miss_root / "sd"),
                "imsize": [40, 40],
                "cell": ["3arcsec", "3arcsec"],
                "phasecenter": "J2000 18h00m00s -23d00m00s",
                "stokes": "I",
                "specmode": "cube",
                "nchan": 1,
                "start": 0,
                "width": 1,
            },
            {"gridder": "singledish", "imagename": str(miss_root / "sd"), "convfunc": "SF"},
        )
        for strict_kind in ("model", "residual"):
            out_bad = miss_root / f"out_{strict_kind}"
            with pytest.raises(RuntimeError):
                si_miss.makeimage(type=strict_kind, image=str(out_bad))
            assert not out_bad.exists()
        assert not [p for p in miss_root.iterdir() if p.name.startswith(".")]
        assert si_miss.makeimage(type="singledish", image=str(miss_root / "out_sd")) is True
    finally:
        si_miss.done()


@pytest.mark.parametrize(
    "gridder,extra,specmode,nchan,weighting",
    [
        ("standard", {}, "mfs", 1, "natural"),
        ("standard", {}, "mfs", 1, "briggs"),
        ("standard", {}, "cube", 4, "natural"),
        ("standard", {}, "cube", 4, "briggs"),
        ("wproject", {"wprojplanes": 4}, "mfs", 1, "natural"),
        ("mosaic", {}, "mfs", 1, "natural"),
    ],
)
def test_makeimage_interferometer_parity(
    tmp_path, ms_fixture, gridder, extra, specmode, nchan, weighting
):
    """Paired interferometer makeimage parity against CASA 6.7.6.14 across types and gridders."""
    casa = pytest.importorskip("casatools")
    vis = str(shutil.copytree(ms_fixture, tmp_path / "ngc5921.ms"))
    _add_scaled_columns(vis, corrected_scale=2.0, model_scale=0.5)

    # Flag every 7th row (both FLAG and FLAG_ROW) to verify flag handling matches CASA.
    tb = tools.table()
    tb.open(vis, nomodify=False)
    try:
        flag = tb.getcol("FLAG")
        flag[:, :, ::7] = True
        tb.putcol("FLAG", flag)
        flag_row = tb.getcol("FLAG_ROW")
        flag_row[::7] = True
        tb.putcol("FLAG_ROW", flag_row)
    finally:
        tb.close()

    imtypes = (
        ("observed", "corrected", "model", "residual", "psf")
        if gridder == "standard"
        else ("observed", "psf")
    )
    results = {}
    for label, api in (("casa", casa), ("native", tools)):
        root = tmp_path / label
        root.mkdir()
        prefix = str(root / "base")
        si = api.synthesisimager()
        try:
            si.selectdata(
                {
                    "msname": vis,
                    "field": "0",
                    "spw": "0:3~6",
                    "datacolumn": "data",
                    "readonly": True,
                }
            )
            si.defineimage(
                {
                    "imagename": prefix,
                    "imsize": [32, 32],
                    "cell": ["10arcsec", "10arcsec"],
                    "phasecenter": "",
                    "stokes": "I",
                    "specmode": specmode,
                    "nchan": nchan,
                },
                {"gridder": gridder, "imagename": prefix, **extra},
            )
            si.setweighting(type=weighting)
            results[label] = {}
            for kind in imtypes:
                out = str(root / f"out_{kind}")
                assert si.makeimage(type=kind, image=out) is True
                # Verify CASA can reopen both its own and native products.
                results[label][kind] = _inspect_image(casa, out)
        finally:
            si.done()

    for kind in imtypes:
        _assert_science_match(
            results["native"][kind],
            results["casa"][kind],
            f"{gridder}/{specmode}/{weighting}/{kind}",
        )


@pytest.mark.parametrize("convfunc", ["BOX", "SF", "GAUSS", "GJINC", "PB"])
def test_singledish_parity_against_casa(tmp_path, convfunc):
    """Paired single-dish makesdimage, makesdpsf, and 1-channel makeimage parity vs CASA 6.7.6.14."""
    casa = pytest.importorskip("casatools")
    vis = _unpack_sd_ms(tmp_path)

    # Flag every 11th row (both FLAG and FLAG_ROW) so flag exclusion is verified end-to-end.
    tb = tools.table()
    tb.open(vis, nomodify=False)
    try:
        flag = tb.getcol("FLAG")
        flag[:, :, ::11] = True
        tb.putcol("FLAG", flag)
        flag_row = tb.getcol("FLAG_ROW")
        flag_row[::11] = True
        tb.putcol("FLAG_ROW", flag_row)
    finally:
        tb.close()

    cube_out = {}
    for label, api in (("casa", casa), ("native", tools)):
        root = tmp_path / f"cube_{label}"
        root.mkdir()
        prefix = str(root / "sd")
        si = api.synthesisimager()
        try:
            si.selectdata(
                {
                    "msname": vis,
                    "state": "OBSERVE_TARGET#ON_SOURCE",
                    "datacolumn": "data",
                    "readonly": True,
                }
            )
            si.defineimage(
                {
                    "imagename": prefix,
                    "imsize": [40, 40],
                    "cell": ["3arcsec", "3arcsec"],
                    "phasecenter": "J2000 18h00m00s -23d00m00s",
                    "stokes": "I",
                    "specmode": "cube",
                    "nchan": 3,
                    "start": 0,
                    "width": 1,
                },
                {
                    "gridder": "singledish",
                    "imagename": prefix,
                    "convfunc": convfunc,
                    "pointingcolumntouse": "direction",
                    "convertfirst": "never",
                },
            )
            assert si.makesdimage() is False
            assert si.makesdpsf() is False
            si.unlockimages()
            cube_out[label] = {
                suffix: _inspect_image(casa, f"{prefix}.{suffix}")
                for suffix in ("image", "psf", "weight", "sumwt")
            }
        finally:
            si.done()

    for suffix in ("image", "psf", "weight", "sumwt"):
        _assert_science_match(
            cube_out["native"][suffix],
            cube_out["casa"][suffix],
            f"sd/{convfunc}/{suffix}",
        )
    assert cube_out["native"]["sumwt"]["miscinfo"].get("useweightimage") is True

    # 1-channel makeimage comparison (avoids CASA 6.7.6.14's CubeMakeImageAlgorithm UserLocking bug).
    if convfunc == "SF":
        mi_out = {}
        for label, api in (("casa", casa), ("native", tools)):
            root = tmp_path / f"mi_{label}"
            root.mkdir()
            prefix = str(root / "sd1")
            si = api.synthesisimager()
            try:
                si.selectdata(
                    {
                        "msname": vis,
                        "state": "OBSERVE_TARGET#ON_SOURCE",
                        "datacolumn": "data",
                        "readonly": True,
                    }
                )
                si.defineimage(
                    {
                        "imagename": prefix,
                        "imsize": [40, 40],
                        "cell": ["3arcsec", "3arcsec"],
                        "phasecenter": "J2000 18h00m00s -23d00m00s",
                        "stokes": "I",
                        "specmode": "cube",
                        "nchan": 1,
                        "start": 0,
                        "width": 1,
                    },
                    {
                        "gridder": "singledish",
                        "imagename": prefix,
                        "convfunc": "SF",
                        "pointingcolumntouse": "direction",
                        "convertfirst": "never",
                    },
                )
                mi_out[label] = {}
                for kind in ("singledish", "singledish-observed", "coverage", "psf", "observed"):
                    out = str(root / f"mi_{kind}")
                    assert si.makeimage(type=kind, image=out) is True
                    mi_out[label][kind] = _inspect_image(casa, out)
            finally:
                si.done()
        for kind in ("singledish", "singledish-observed", "coverage", "psf", "observed"):
            _assert_science_match(
                mi_out["native"][kind],
                mi_out["casa"][kind],
                f"sd-1ch/makeimage/{kind}",
            )
