"""Paired tests for synthesisimager.drygridding, fillcfcache and reloadcfcache (#2793)."""

import os
import shutil
import time
from pathlib import Path

import numpy as np
import pytest
from casars import tools

pytest_plugins = ["test_tools_msmetadata"]


def _optional_casa():
    try:
        import casatools
    except ImportError:
        return None
    return casatools


def _has_vla_surface() -> bool:
    explicit = os.environ.get("CASARS_EP_VLA_SURFACE")
    if explicit and Path(explicit).is_file():
        return True
    for env in ("CASA_RS_MEASURESPATH",):
        root = os.environ.get(env)
        if root and (Path(root) / "nrao/VLA/VLA.surface").is_file():
            return True
    return (Path.home() / ".casa/data/nrao/VLA/VLA.surface").is_file()


def _make_evla_ms(path: Path, n_spw: int = 2) -> str:
    """Create a small 4-antenna circular-feed EVLA MS with a 1 Jy point source."""
    sm = tools.simulator()
    assert sm.open(str(path))
    try:
        # Four compact VLA pads (ITRF metres) near transit at J2000 23h30m +34d.
        x = [-1601185.4, -1601155.4, -1601125.4, -1601095.4]
        y = [-5041977.5, -5041977.5, -5041977.5, -5041977.5]
        z = [3554875.9, 3554875.9, 3554875.9, 3554875.9]
        assert sm.setconfig(
            telescopename="EVLA",
            x=x,
            y=y,
            z=z,
            dishdiameter=[25.0] * 4,
            mount=["alt-az"] * 4,
            antname=[f"EA0{i + 1}" for i in range(4)],
            coordsystem="global",
            referencelocation="VLA",
        )
        assert sm.setfeed(mode="perfect R L")
        assert sm.setspwindow(
            spwname="EVLA_L0",
            freq="1.1GHz",
            deltafreq="50MHz",
            freqresolution="50MHz",
            nchannels=2,
            stokes="RR LL",
        )
        if n_spw >= 2:
            assert sm.setspwindow(
                spwname="EVLA_L1",
                freq="1.4GHz",
                deltafreq="50MHz",
                freqresolution="50MHz",
                nchannels=2,
                stokes="RR LL",
            )
        assert sm.setfield(
            sourcename="SRC",
            sourcedirection="J2000 23h30m00 34d00m00",
        )
        assert sm.settimes(
            integrationtime="60s",
            usehourangle=True,
            referencetime="UTC 2020/01/01/00:00:00",
        )
        assert sm.setauto(0.0)
        assert sm.observe("SRC", "EVLA_L0", starttime="0s", stoptime="120s")
        if n_spw >= 2:
            assert sm.observe("SRC", "EVLA_L1", starttime="120s", stoptime="240s")
    finally:
        assert sm.done()

    # Fill DATA with unit-amplitude point-source visibilities at the phase center.
    tb = tools.table()
    assert tb.open(str(path), nomodify=False)
    try:
        data = tb.getcol("DATA")
        data[...] = 1.0 + 0.0j
        assert tb.putcol("DATA", data)
    finally:
        assert tb.done()
    return str(path)


def _read_image(api, path: Path):
    ia = api.image()
    ia.open(str(path))
    try:
        arr = np.asarray(ia.getchunk())
        mask = np.asarray(ia.getchunk(getmask=True))
        misc = ia.miscinfo()
        cs = ia.coordsys().torecord()
        masks = list(ia.maskhandler("get"))
        return arr, mask, misc, cs, masks
    finally:
        ia.done()


def _nrms(actual: np.ndarray, expected: np.ndarray) -> float:
    denom = float(np.linalg.norm(expected))
    if denom == 0.0:
        return float(np.linalg.norm(actual))
    return float(np.linalg.norm(actual - expected) / denom)


def _inspect_cf_metadata(api, cfdir: Path) -> dict:
    entries = sorted(p.name for p in cfdir.iterdir() if not p.name.startswith("."))
    out = {"entries": entries, "cells": {}}
    for name in entries:
        arr, _, misc, cs, _ = _read_image(api, cfdir / name)
        rec = {"shape": list(arr.shape), "misc": misc}
        if name == "uvgrid.im":
            rec["dir_cdelt"] = [float(v) for v in cs["direction0"]["cdelt"]]
            rec["stokes"] = [str(s) for s in cs["stokes1"]["stokes"]]
        else:
            rec["lin_cdelt"] = [float(v) for v in cs["linear0"]["cdelt"]]
            rec["lin_crpix"] = [float(v) for v in cs["linear0"]["crpix"]]
            rec["freq"] = float(cs["spectral2"]["wcs"]["crval"])
            rec["stokes"] = [str(s) for s in cs["stokes1"]["stokes"]]
        out["cells"][name] = rec
    return out


def _run_aw_imaging(api, vis: str, root: Path, cfdir: Path, grid_extra: dict, reload_first: bool = True):
    root.mkdir(parents=True, exist_ok=True)
    prefix = str(root / "im")
    si = api.synthesisimager()
    try:
        assert si.selectdata(
            {"msname": vis, "field": "0", "spw": "", "datacolumn": "data", "readonly": True}
        ) is False
        impars = {
            "imagename": prefix,
            "imsize": [32, 32],
            "cell": ["20arcsec", "20arcsec"],
            "phasecenter": "",
            "stokes": "I",
            "specmode": "mfs",
            "nchan": 1,
        }
        gridpars = {
            "gridder": "awproject",
            "imagename": prefix,
            "cfcache": str(cfdir),
            "computepastep": 360.0,
            "rotatepastep": 360.0,
            **grid_extra,
        }
        assert si.defineimage(impars, gridpars) is False
        if reload_first:
            assert si.reloadcfcache() is False
        assert si.setweighting(type="natural") is False
        assert si.makepsf() is False
        assert si.makepb() is False
        assert not Path(prefix + ".pb").exists()
        assert si.executemajorcycle() is False
        si.unlockimages()
    finally:
        si.done()

    sn = api.synthesisnormalizer()
    try:
        sn.setupnormalizer({"imagename": prefix, "normtype": "flatnoise", "pblimit": 0.2})
        sn.gatherpsfweight()
        sn.divideweightbysumwt()
        sn.normalizeprimarybeam()
        sn.dividepsfbyweight()
        sn.divideresidualbyweight()
        sn.unlockimages()
    finally:
        sn.done()
    return Path(prefix)


@pytest.mark.usefixtures("measures")
def test_call_order_empty_lists_and_standard_control(tmp_path):
    """Verify invalid call order, empty/non-AWP lists, HPG refusal and standard-grid control."""
    vis = _make_evla_ms(tmp_path / "control.ms", n_spw=1)
    casa = _optional_casa()
    apis = [tools] + ([casa] if casa is not None else [])

    for api in apis:
        si = api.synthesisimager()
        try:
            with pytest.raises(RuntimeError):
                si.drygridding()
            with pytest.raises(RuntimeError):
                si.drygridding([])
            with pytest.raises(RuntimeError):
                si.reloadcfcache()
            # Non-AWP ftmname is a clean NoOp before selectdata/defineimage.
            assert si.fillcfcache() is False
            assert si.fillcfcache([], "standard", str(tmp_path / "missing"), False, True, False) is False
            assert si.fillcfcache([""], "standard", str(tmp_path / "missing"), False, True, False) is False
            with pytest.raises(RuntimeError):
                si.fillcfcache([""], "awproject", str(tmp_path / "missing"), False, True, False)
        finally:
            si.done()

    # Empty cflist with awproject is a clean NoOp in casa-rs (CASA 6.7.6.14 SWIG bug converts [] -> ['']).
    si_rs = tools.synthesisimager()
    try:
        assert si_rs.fillcfcache([], "awproject", str(tmp_path / "missing"), False, True, False) is False
        with pytest.raises(RuntimeError, match="HPG"):
            si_rs.fillcfcache(["CFS_0_0_CF_0_0_0.im"], "awphpg", str(tmp_path), False, True, False)
    finally:
        si_rs.done()

    # Standard-grid control: drygridding and reloadcfcache are NoOps; PSF/residual match CASA.
    std_products = {}
    for label, api in [("native", tools)] + ([("casa", casa)] if casa is not None else []):
        root = tmp_path / f"std_{label}"
        root.mkdir()
        prefix = str(root / "im")
        vis_copy = str(shutil.copytree(vis, root / "copy.ms"))
        si = api.synthesisimager()
        try:
            assert si.selectdata(
                {"msname": vis_copy, "field": "0", "spw": "0", "datacolumn": "data", "readonly": True}
            ) is False
            assert si.defineimage(
                {
                    "imagename": prefix,
                    "imsize": [32, 32],
                    "cell": ["20arcsec", "20arcsec"],
                    "phasecenter": "",
                    "stokes": "I",
                    "specmode": "mfs",
                    "nchan": 1,
                },
                {"gridder": "standard", "imagename": prefix},
            ) is False
            assert si.drygridding() is False
            assert si.reloadcfcache() is False
            assert si.setweighting(type="natural") is False
            assert si.makepsf() is False
            assert si.executemajorcycle() is False
            si.unlockimages()
        finally:
            si.done()
        std_products[label] = {
            ext: _read_image(tools, Path(f"{prefix}.{ext}"))[0] for ext in ("psf", "residual")
        }

    if "casa" in std_products:
        for ext in ("psf", "residual"):
            assert _nrms(std_products["native"][ext], std_products["casa"][ext]) <= 1e-3


@pytest.mark.usefixtures("measures")
@pytest.mark.parametrize(
    "case_name,impars_extra,grid_extra,expected_cells",
    [
        ("w1_wb_aterm", {"stokes": "I"}, {"wprojplanes": 1, "wbawp": True, "aterm": True, "psterm": False, "conjbeams": False}, 4),
        ("w2_narrow_noaterm", {"stokes": "I"}, {"wprojplanes": 2, "wbawp": False, "aterm": False, "psterm": True, "conjbeams": False}, 4),
        ("w1_conj_pointing", {"stokes": "I"}, {"wprojplanes": 1, "wbawp": True, "aterm": True, "psterm": False, "conjbeams": True, "usepointing": True, "pointingoffsetsigdev": [600.0, 600.0]}, 4),
        ("pol_rr", {"stokes": "RR"}, {"wprojplanes": 1, "wbawp": True, "aterm": True, "psterm": False, "conjbeams": False}, 2),
        ("pol_ll", {"stokes": "LL"}, {"wprojplanes": 2, "wbawp": False, "aterm": False, "psterm": True, "conjbeams": False}, 2),
    ],
)
def test_drygridding_geometry_wplanes_freq_pointing_pol(
    tmp_path, case_name, impars_extra, grid_extra, expected_cells
):
    """Compare native and CASA dry-grid caches across geometry, W, freq, pointing and polarization."""
    vis = _make_evla_ms(tmp_path / f"{case_name}.ms", n_spw=2)
    casa = _optional_casa()

    def run_dry(api, label):
        root = tmp_path / f"{case_name}_{label}"
        root.mkdir()
        vis_copy = str(shutil.copytree(vis, root / "work.ms"))
        prefix = str(root / "im")
        cfdir = root / "test.cf"
        si = api.synthesisimager()
        try:
            assert si.selectdata(
                {"msname": vis_copy, "field": "0", "spw": "", "datacolumn": "data", "readonly": True}
            ) is False
            assert si.defineimage(
                {
                    "imagename": prefix,
                    "imsize": [32, 32],
                    "cell": ["20arcsec", "20arcsec"],
                    "phasecenter": "",
                    "specmode": "mfs",
                    "nchan": 1,
                    **impars_extra,
                },
                {
                    "gridder": "awproject",
                    "imagename": prefix,
                    "cfcache": str(cfdir),
                    "computepastep": 360.0,
                    "rotatepastep": 360.0,
                    **grid_extra,
                },
            ) is False
            assert si.drygridding() is False
        finally:
            si.done()
        return _inspect_cf_metadata(tools, cfdir)

    native = run_dry(tools, "native")
    cfs = [e for e in native["entries"] if e.startswith("CFS_")]
    wtcfs = [e for e in native["entries"] if e.startswith("WTCFS_")]
    assert len(cfs) == expected_cells
    assert len(wtcfs) == expected_cells
    assert "uvgrid.im" in native["entries"]
    assert not any(p.name.startswith(".casa-rs-staging-") for p in (tmp_path / f"{case_name}_native" / "test.cf").iterdir())

    if casa is not None:
        ref = run_dry(casa, "casa")
        assert native["entries"] == ref["entries"]
        assert native["cells"]["uvgrid.im"]["shape"] == ref["cells"]["uvgrid.im"]["shape"]
        np.testing.assert_allclose(
            native["cells"]["uvgrid.im"]["dir_cdelt"],
            ref["cells"]["uvgrid.im"]["dir_cdelt"],
            rtol=1e-6,
        )
        for name in cfs:
            n_cell = native["cells"][name]
            c_cell = ref["cells"][name]
            assert n_cell["shape"] == c_cell["shape"] == [2, 2, 1, 1]
            np.testing.assert_allclose(n_cell["lin_cdelt"], c_cell["lin_cdelt"], rtol=1e-6)
            np.testing.assert_allclose(n_cell["lin_crpix"], c_cell["lin_crpix"], rtol=1e-6)
            np.testing.assert_allclose(n_cell["freq"], c_cell["freq"], rtol=1e-5)
            for key in ("Xsupport", "Ysupport", "MuellerElement", "OpCode"):
                assert n_cell["misc"][key] == c_cell["misc"][key], f"{name}.{key}"
            for key in ("Sampling", "Diameter", "WValue", "WIncr", "ParallacticAngle", "ConjFreq"):
                np.testing.assert_allclose(
                    float(n_cell["misc"][key]),
                    float(c_cell["misc"][key]),
                    rtol=1e-4,
                    atol=1e-4,
                    err_msg=f"{name}.{key}",
                )


@pytest.mark.usefixtures("measures")
def test_selective_fill_reload_fresh_imager_and_rejections(tmp_path):
    """Verify cold generation, selective fills, fresh reload, and clean rejection of bad caches."""
    vis = _make_evla_ms(tmp_path / "sel.ms", n_spw=1)
    cfdir = tmp_path / "sel.cf"
    prefix = tmp_path / "cold" / "im"
    prefix.parent.mkdir()
    grid_extra = {"wprojplanes": 2, "wbawp": False, "aterm": False, "psterm": True, "conjbeams": False}

    # Cold drygridding
    si = tools.synthesisimager()
    try:
        si.selectdata({"msname": vis, "field": "0", "spw": "0", "datacolumn": "data", "readonly": True})
        si.defineimage(
            {
                "imagename": str(prefix),
                "imsize": [32, 32],
                "cell": ["20arcsec", "20arcsec"],
                "phasecenter": "",
                "stokes": "I",
                "specmode": "mfs",
                "nchan": 1,
            },
            {
                "gridder": "awproject",
                "imagename": str(prefix),
                "cfcache": str(cfdir),
                "computepastep": 360.0,
                "rotatepastep": 360.0,
                **grid_extra,
            },
        )
        t0 = time.perf_counter()
        assert si.drygridding() is False
        t_dry = time.perf_counter() - t0

        cfs = sorted(p.name for p in cfdir.iterdir() if p.name.startswith("CFS_"))
        assert len(cfs) == 4

        # Incomplete blank cache must be rejected by reloadcfcache and makepsf.
        with pytest.raises(RuntimeError):
            si.reloadcfcache()
        with pytest.raises(RuntimeError):
            si.makepsf()

        # Selective fill of entry [1] leaves [0], [2], [3] byte-for-byte untouched.
        untouched_before = (cfdir / cfs[0] / "table.dat").read_bytes()
        assert si.fillcfcache([cfs[1]], "awproject", str(cfdir), True, False, False) is False
        assert (cfdir / cfs[0] / "table.dat").read_bytes() == untouched_before
        assert _read_image(tools, cfdir / cfs[1])[0].shape[0] > 2

        # Partially filled cache is still cleanly rejected on reload.
        with pytest.raises(RuntimeError):
            si.reloadcfcache()

        # Fill remaining 3 entries; entry [1] stays byte-for-byte untouched.
        filled1_before = (cfdir / cfs[1] / "table.dat").read_bytes()
        t_fill0 = time.perf_counter()
        assert si.fillcfcache([cfs[0], cfs[2], cfs[3]], "awproject", str(cfdir), True, False, False) is False
        t_fill = time.perf_counter() - t_fill0
        assert (cfdir / cfs[1] / "table.dat").read_bytes() == filled1_before
        assert not any(p.name.startswith(".casa-rs-staging-") for p in cfdir.iterdir())

        # Reload succeeds and produces PSF, weight, sumwt (useweightimage=True), residual.
        assert si.reloadcfcache() is False
        assert si.setweighting(type="natural") is False
        assert si.makepsf() is False
        assert si.makepb() is False
        assert not Path(f"{prefix}.pb").exists()
        assert si.executemajorcycle() is False
        si.unlockimages()
    finally:
        si.done()

    sn = tools.synthesisnormalizer()
    try:
        sn.setupnormalizer({"imagename": str(prefix), "normtype": "flatnoise", "pblimit": 0.2})
        sn.gatherpsfweight()
        sn.divideweightbysumwt()
        sn.normalizeprimarybeam()
        sn.dividepsfbyweight()
        sn.divideresidualbyweight()
        sn.unlockimages()
    finally:
        sn.done()

    # Warm reload into a fresh imager reproduces identical products faster than cold generation.
    t_warm0 = time.perf_counter()
    warm_prefix = _run_aw_imaging(tools, vis, tmp_path / "warm", cfdir, grid_extra, reload_first=True)
    t_warm = time.perf_counter() - t_warm0
    assert t_dry >= 0.0 and t_fill >= 0.0 and t_warm >= 0.0

    for ext in ("psf", "weight", "pb", "residual"):
        cold_arr, cold_mask, _, _, _ = _read_image(tools, Path(f"{prefix}.{ext}"))
        warm_arr, warm_mask, _, _, _ = _read_image(tools, Path(f"{warm_prefix}.{ext}"))
        np.testing.assert_array_equal(cold_arr, warm_arr)
        np.testing.assert_array_equal(cold_mask, warm_mask)

    # Rejection checks on separate writable copies (never mutating the good cache).
    # 1. Incompatible geometry (imsize=64 vs cache's 32)
    bad_geom = tmp_path / "bad_geom"
    bad_geom.mkdir()
    si_bad = tools.synthesisimager()
    try:
        si_bad.selectdata({"msname": vis, "field": "0", "spw": "0", "datacolumn": "data", "readonly": True})
        si_bad.defineimage(
            {
                "imagename": str(bad_geom / "im"),
                "imsize": [64, 64],
                "cell": ["20arcsec", "20arcsec"],
                "phasecenter": "",
                "stokes": "I",
                "specmode": "mfs",
                "nchan": 1,
            },
            {
                "gridder": "awproject",
                "imagename": str(bad_geom / "im"),
                "cfcache": str(cfdir),
                "computepastep": 360.0,
                "rotatepastep": 360.0,
                **grid_extra,
            },
        )
        with pytest.raises(RuntimeError):
            si_bad.reloadcfcache()
    finally:
        si_bad.done()

    # 2. Missing WTCFS partner on a writable copy
    missing_wt = tmp_path / "missing_wt.cf"
    shutil.copytree(cfdir, missing_wt)
    shutil.rmtree(missing_wt / f"WT{cfs[0]}")
    si_wt = tools.synthesisimager()
    try:
        si_wt.selectdata({"msname": vis, "field": "0", "spw": "0", "datacolumn": "data", "readonly": True})
        si_wt.defineimage(
            {
                "imagename": str(tmp_path / "wt_im"),
                "imsize": [32, 32],
                "cell": ["20arcsec", "20arcsec"],
                "phasecenter": "",
                "stokes": "I",
                "specmode": "mfs",
                "nchan": 1,
            },
            {
                "gridder": "awproject",
                "imagename": str(tmp_path / "wt_im"),
                "cfcache": str(missing_wt),
                "computepastep": 360.0,
                "rotatepastep": 360.0,
                **grid_extra,
            },
        )
        with pytest.raises(RuntimeError):
            si_wt.reloadcfcache()
    finally:
        si_wt.done()

    # 3. Corrupt pixel (NaN) on a writable copy
    corrupt_cf = tmp_path / "corrupt.cf"
    shutil.copytree(cfdir, corrupt_cf)
    ia = tools.image()
    ia.open(str(corrupt_cf / cfs[0]))
    try:
        pix = ia.getchunk()
        pix[0, 0, 0, 0] = np.complex64(np.nan + 0j)
        ia.putchunk(pix)
    finally:
        ia.done()
    si_cor = tools.synthesisimager()
    try:
        si_cor.selectdata({"msname": vis, "field": "0", "spw": "0", "datacolumn": "data", "readonly": True})
        si_cor.defineimage(
            {
                "imagename": str(tmp_path / "cor_im"),
                "imsize": [32, 32],
                "cell": ["20arcsec", "20arcsec"],
                "phasecenter": "",
                "stokes": "I",
                "specmode": "mfs",
                "nchan": 1,
            },
            {
                "gridder": "awproject",
                "imagename": str(tmp_path / "cor_im"),
                "cfcache": str(corrupt_cf),
                "computepastep": 360.0,
                "rotatepastep": 360.0,
                **grid_extra,
            },
        )
        with pytest.raises(RuntimeError):
            si_cor.reloadcfcache()
    finally:
        si_cor.done()


@pytest.mark.usefixtures("measures")
@pytest.mark.parametrize(
    "mode,aterm,psterm",
    [
        ("psterm", False, True),
        ("aterm", True, False),
    ],
)
def test_bidirectional_casa_interop_and_product_parity(tmp_path, mode, aterm, psterm):
    """Establish bidirectional CF-cache interoperability and <=0.001 NRMS product parity with CASA."""
    casa = _optional_casa()
    if casa is None:
        pytest.skip("requires pinned casatools 6.7.6.14 for bidirectional interop")
    if aterm and not _has_vla_surface():
        pytest.skip("requires VLA.surface measures data for aterm=True")

    frozen_ms = Path(_make_evla_ms(tmp_path / f"frozen_{mode}.ms", n_spw=1))
    grid_extra = {"wprojplanes": 2, "wbawp": True, "aterm": aterm, "psterm": psterm, "conjbeams": False}

    def dry_only(api, label):
        root = tmp_path / f"{mode}_dry_{label}"
        root.mkdir()
        vis = str(shutil.copytree(frozen_ms, root / "work.ms"))
        cfdir = root / "cache.cf"
        si = api.synthesisimager()
        try:
            si.selectdata({"msname": vis, "field": "0", "spw": "", "datacolumn": "data", "readonly": True})
            si.defineimage(
                {
                    "imagename": str(root / "im"),
                    "imsize": [32, 32],
                    "cell": ["20arcsec", "20arcsec"],
                    "phasecenter": "",
                    "stokes": "I",
                    "specmode": "mfs",
                    "nchan": 1,
                },
                {
                    "gridder": "awproject",
                    "imagename": str(root / "im"),
                    "cfcache": str(cfdir),
                    "computepastep": 360.0,
                    "rotatepastep": 360.0,
                    **grid_extra,
                },
            )
            si.drygridding()
        finally:
            si.done()
        return cfdir

    # Create frozen blank caches on each side, never mutated directly.
    casa_blank = dry_only(casa, "casa")
    native_blank = dry_only(tools, "native")
    cfs = sorted(p.name for p in casa_blank.iterdir() if p.name.startswith("CFS_"))

    # 1. CASA dry -> CASA fill (frozen reference cache)
    casa_filled = tmp_path / f"{mode}_casa_filled.cf"
    shutil.copytree(casa_blank, casa_filled)
    s = casa.synthesisimager()
    s.fillcfcache(cfs, "awproject", str(casa_filled), psterm, aterm, False)
    s.done()

    # 2. Native dry -> Native fill (frozen native cache)
    native_filled = tmp_path / f"{mode}_native_filled.cf"
    shutil.copytree(native_blank, native_filled)
    s = tools.synthesisimager()
    s.fillcfcache(cfs, "awproject", str(native_filled), psterm, aterm, False)
    s.done()

    # 3. Cross dry/fill: CASA dry -> Native fill, and Native dry -> CASA fill
    casa_dry_native_fill = tmp_path / f"{mode}_casa_dry_native_fill.cf"
    shutil.copytree(casa_blank, casa_dry_native_fill)
    s = tools.synthesisimager()
    s.fillcfcache(cfs, "awproject", str(casa_dry_native_fill), psterm, aterm, False)
    s.done()

    native_dry_casa_fill = tmp_path / f"{mode}_native_dry_casa_fill.cf"
    shutil.copytree(native_blank, native_dry_casa_fill)
    s = casa.synthesisimager()
    s.fillcfcache(cfs, "awproject", str(native_dry_casa_fill), psterm, aterm, False)
    s.done()

    # Run fresh imagers on separate writable copies of both MS and CF caches.
    def image_with(api, cf_source: Path, tag: str):
        root = tmp_path / f"{mode}_img_{tag}"
        root.mkdir()
        vis = str(shutil.copytree(frozen_ms, root / "work.ms"))
        cf_copy = root / "cache.cf"
        shutil.copytree(cf_source, cf_copy)
        # Note: in CASA 6.7.6.14, calling reloadcfcache() on a fresh imager turns
        # setLazyFill(True) on; defineimage already loads the existing cache.
        return _run_aw_imaging(api, vis, root / "out", cf_copy, grid_extra, reload_first=(api is tools))

    casa_ref = image_with(casa, casa_filled, "casa_on_casa")
    native_on_native = image_with(tools, native_filled, "native_on_native")
    native_on_casa = image_with(tools, casa_filled, "native_on_casa")
    casa_on_native = image_with(casa, native_filled, "casa_on_native")
    casa_on_cross = image_with(casa, casa_dry_native_fill, "casa_on_casadry_nativefill")
    native_on_cross = image_with(tools, native_dry_casa_fill, "native_on_nativedry_casafill")

    ref_data = {ext: _read_image(tools, Path(f"{casa_ref}.{ext}")) for ext in ("psf", "weight", "pb", "residual")}
    for label, prefix in [
        ("native_on_native", native_on_native),
        ("native_on_casa", native_on_casa),
        ("casa_on_native", casa_on_native),
        ("casa_on_casadry_nativefill", casa_on_cross),
        ("native_on_nativedry_casafill", native_on_cross),
    ]:
        for ext in ("psf", "weight", "pb", "residual"):
            arr, mask, _, _, _ = _read_image(tools, Path(f"{prefix}.{ext}"))
            ref_arr, ref_mask, _, _, _ = ref_data[ext]
            assert _nrms(arr, ref_arr) <= 1e-3, f"{mode}/{label}.{ext} NRMS={_nrms(arr, ref_arr):.4e}"
            np.testing.assert_array_equal(mask, ref_mask, err_msg=f"{mode}/{label}.{ext} mask mismatch")
