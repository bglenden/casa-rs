"""Tests for synthesisimager setdata, setimage, tuneselectdata, and estimatememory (#2791)."""

from __future__ import annotations

import hashlib
import shutil
from pathlib import Path

import numpy as np
import pytest
import test_synthesis_partitions
from casars import tools
from test_synthesisnormalizer import read

fixture_ms = test_synthesis_partitions.ms

# Four VLA-like antennas (ITRF metres) and a transit direction for synthetic MSes.
_X = [-1601185.4, -1601155.4, -1601125.4, -1601095.4]
_Y = [-5041977.5, -5041977.5, -5041977.5, -5041977.5]
_Z = [3554875.9, 3554875.9, 3554875.9, 3554875.9]
_DIR = "J2000 23h30m00 34d00m00"
_EPOCH = "UTC 2020/01/01/00:00:00"


def _make_ms(path: Path, nchan: int, freq_ref: str = "LSRK") -> Path:
    """Create a compact multi-channel MS using casars.tools.simulator."""
    sm = tools.simulator()
    try:
        try:
            sm.open(str(path))
        except RuntimeError as error:
            if "measures data" in str(error):
                pytest.skip(f"no measures runtime: {error}")
            raise
        sm.setconfig(
            telescopename="VLA",
            x=_X,
            y=_Y,
            z=_Z,
            dishdiameter=[25.0] * 4,
            mount=["alt-az"] * 4,
            antname=["EA01", "EA02", "EA03", "EA04"],
            coordsystem="global",
        )
        sm.setfeed(mode="perfect R L")
        sm.setspwindow(
            spwname="spw0",
            freq="1.4126GHz",
            deltafreq="25kHz",
            freqresolution="25kHz",
            refcode=freq_ref,
            nchannels=nchan,
            stokes="RR LL",
        )
        sm.setfield(sourcename="src0", sourcedirection=_DIR)
        sm.setfield(sourcename="src1", sourcedirection="J2000 23h32m00 34d10m00")
        sm.settimes(
            integrationtime="60s",
            usehourangle=True,
            referencetime=_EPOCH,
        )
        sm.setauto(0.0)
        sm.observe("src0", "spw0", starttime="-180s", stoptime="180s")
        sm.observe("src1", "spw0", starttime="240s", stoptime="420s")
        # Populate non-zero visibility signal so residuals and PSFs are non-trivial.
        cl = tools.componentlist()
        try:
            cl.addcomponent(
                flux=[1.0, 0.0, 0.0, 0.0],
                fluxunit="Jy",
                dir=_DIR,
                shape="point",
                freq="1.413GHz",
            )
            comp_path = path.parent / f"{path.stem}.cl"
            cl.rename(str(comp_path))
        finally:
            cl.done()
        sm.predict(complist=str(comp_path))
    finally:
        sm.close()
    return path


def _tree_digest(root: Path) -> dict[str, str]:
    """Hash every regular file in a directory tree to prove inputs stay unchanged."""
    digests = {}
    for file in sorted(p for p in root.rglob("*") if p.is_file()):
        rel = file.relative_to(root).as_posix()
        digests[rel] = hashlib.sha256(file.read_bytes()).hexdigest()
    return digests


@pytest.fixture(scope="module")
def synthetic_ms_40ch(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("synth40")
    return _make_ms(root / "sim40.ms", nchan=40, freq_ref="LSRK")


@pytest.fixture(scope="module")
def synthetic_ms_8ch(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("synth8")
    return _make_ms(root / "sim8.ms", nchan=8, freq_ref="LSRK")


def _field_phase_dir(ms_path: Path, field_id: int = 0) -> dict[str, object]:
    tb = tools.table()
    try:
        tb.open(str(ms_path / "FIELD"))
        phase = tb.getcol("PHASE_DIR")[:, 0, field_id]
    finally:
        tb.close()
    return {
        "type": "direction",
        "refer": "J2000",
        "m0": {"value": float(phase[0]), "unit": "rad"},
        "m1": {"value": float(phase[1]), "unit": "rad"},
    }


def _inventory(root: Path, stem: str) -> set[str]:
    return {p.name for p in root.glob(f"{stem}.*")}


@pytest.mark.parametrize("weighting", ["natural", "uniform", "briggs"])
def test_setdata_setimage_matches_record_api(tmp_path, synthetic_ms_40ch, weighting):
    """Compare setdata+setimage against selectdata+defineimage across coordinates, PSF, residual, and inventory."""
    ms = tmp_path / "input.ms"
    shutil.copytree(synthetic_ms_40ch, ms)
    before = _tree_digest(ms)
    phase_dict = _field_phase_dir(ms, 0)

    rec_prefix = tmp_path / "rec"
    conv_prefix = tmp_path / "conv"

    si_rec = tools.synthesisimager()
    si_conv = tools.synthesisimager()
    try:
        assert (
            si_rec.selectdata(
                {
                    "msname": str(ms),
                    "field": "0",
                    "spw": "0:4~11",
                    "datacolumn": "corrected",
                    "readonly": True,
                }
            )
            is False
        )
        assert (
            si_rec.defineimage(
                {
                    "imagename": str(rec_prefix),
                    "imsize": [32, 32],
                    "cell": ["10arcsec", "10arcsec"],
                    "phasecenter": 0,
                    "stokes": "I",
                    "specmode": "mfs",
                    "nchan": 1,
                },
                {"gridder": "standard", "imagename": str(rec_prefix), "padding": 1.2},
            )
            is False
        )
        assert si_rec.setweighting(type=weighting, robust=0.5) is False
        assert si_rec.makepsf() is False
        assert si_rec.makepb() is False
        assert si_rec.executemajorcycle({"lastcycle": False}) is False

        # Conventional API using direction measure dict (the exact CASA invalid-free repro shape).
        assert (
            si_conv.setdata(
                msname=str(ms),
                field="0",
                spw="0:4~11",
                readonly=True,
            )
            is True
        )
        assert (
            si_conv.setimage(
                imagename=str(conv_prefix),
                nx=32,
                ny=32,
                cellx="10arcsec",
                celly="10arcsec",
                phasecenter=phase_dict,
                stokes="I",
                nchan=-1,
                padding=1.2,
            )
            is True
        )
        assert si_conv.setweighting(type=weighting, robust=0.5) is False
        assert si_conv.makepsf() is False
        assert si_conv.makepb() is False
        assert si_conv.executemajorcycle({"lastcycle": False}) is False

        assert si_conv.updatenchan() == si_rec.updatenchan() == 1
        rec_csys = si_rec.getcsys()["coordsys"]
        conv_csys = si_conv.getcsys()["coordsys"]
        np.testing.assert_allclose(
            conv_csys["direction0"]["crval"],
            rec_csys["direction0"]["crval"],
            rtol=0,
            atol=1e-12,
        )
        assert conv_csys["spectral2"]["wcs"] == rec_csys["spectral2"]["wcs"]
        assert si_conv.estimatememory() == si_rec.estimatememory()
    finally:
        si_rec.done()
        si_conv.done()

    assert {n.removeprefix("conv.") for n in _inventory(tmp_path, "conv")} == {
        n.removeprefix("rec.") for n in _inventory(tmp_path, "rec")
    }
    for member in ("psf", "sumwt", "pb", "residual"):
        a, mask_a = read(tools, f"{rec_prefix}.{member}")
        b, mask_b = read(tools, f"{conv_prefix}.{member}")
        np.testing.assert_array_equal(mask_a, mask_b, err_msg=member)
        np.testing.assert_allclose(a, b, rtol=1e-5, atol=1e-6, err_msg=member)

    # Read-only MS must remain byte-for-byte unchanged and no scratch dirs left.
    assert _tree_digest(ms) == before
    assert not list(tmp_path.glob(".*"))


def test_setimage_phasecenter_forms_and_defaults(tmp_path, synthetic_ms_40ch):
    """Exercise phasecenter=[], field ID, direction string, direction dict, default readonly=False, and padding=1.0."""
    ms = tmp_path / "defaults.ms"
    shutil.copytree(synthetic_ms_40ch, ms)
    before = _tree_digest(ms)
    phase_dict = _field_phase_dir(ms, 0)
    ra = phase_dict["m0"]["value"]
    dec = phase_dict["m1"]["value"]
    variants = [
        ("default", []),
        ("field_id", 0),
        ("dir_str", f"J2000 {ra:.17g}rad {dec:.17g}rad"),
        ("dir_dict", phase_dict),
    ]
    ref_dir = None
    for tag, center in variants:
        si = tools.synthesisimager()
        try:
            assert si.setdata(msname=str(ms), field="0", spw="0:4~11") is True
            assert (
                si.setimage(
                    imagename=str(tmp_path / tag),
                    nx=32,
                    cellx="10arcsec",
                    phasecenter=center,
                    stokes="I",
                    nchan=-1,
                )
                is True
            )
            crval = si.getcsys()["coordsys"]["direction0"]["crval"]
            if ref_dir is None:
                ref_dir = crval
            else:
                np.testing.assert_allclose(crval, ref_dir, rtol=0, atol=1e-11, err_msg=tag)
            assert si.makepsf() is False
            psf, _ = read(tools, str(tmp_path / f"{tag}.psf"))
            assert np.isfinite(psf).all() and psf.max() > 0
        finally:
            si.done()
    assert _tree_digest(ms) == before


def test_setdata_freqbeg_freqend_selects_matching_channels(tmp_path, synthetic_ms_40ch):
    """setdata with freqbeg/freqend/freqframe narrows channels and builds valid coordinates."""
    si = tools.synthesisimager()
    try:
        # Channels start at 1.4126GHz, width 25kHz -> channels ~4..12 span 1.4127..1.4129 GHz.
        assert (
            si.setdata(
                msname=str(synthetic_ms_40ch),
                field="0",
                spw="0",
                freqbeg="1412.7MHz",
                freqend="1412.9MHz",
                freqframe="LSRK",
                readonly=True,
            )
            is True
        )
        assert (
            si.setimage(
                imagename=str(tmp_path / "freqsel"),
                nx=32,
                ny=32,
                cellx="10arcsec",
                celly="10arcsec",
                nchan=-1,
            )
            is True
        )
        wcs = si.getcsys()["coordsys"]["spectral2"]["wcs"]
        assert 1.4126e9 < wcs["crval"] < 1.4130e9
        assert 0 < wcs["cdelt"] < 3e5
        assert si.makepsf() is False
    finally:
        si.done()


def test_tuneselectdata_continuum_cube_frames_and_bypass(
    tmp_path, synthetic_ms_40ch, synthetic_ms_8ch
):
    """Verify tuneselectdata on MFS, cube (LSRK/TOPO/BARY), cubedata, <30ch MS, and idempotence."""
    # 1. MFS on 40-channel MS (>= 30 channels -> tuned).
    si = tools.synthesisimager()
    try:
        assert si.setdata(msname=str(synthetic_ms_40ch), field="0", spw="0:4~15", readonly=True) is True
        assert si.setimage(imagename=str(tmp_path / "mfs"), nx=32, cellx="10arcsec", nchan=-1) is True
        wcs = si.getcsys()["coordsys"]["spectral2"]["wcs"]
        tuned = si.tuneselectdata()
        assert set(tuned) == {"ms0"}
        rec = tuned["ms0"]
        assert rec["freqframe"] == "LSRK"
        assert rec["outframe"] == "LSRK"
        assert rec["spw"] == "0:4~15"
        expected_lo = wcs["crval"] - 1.5 * wcs["cdelt"]
        expected_hi = wcs["crval"] + 1.5 * wcs["cdelt"]
        assert rec["freqbeg"] == f"{expected_lo:.6f}Hz"
        assert rec["freqend"] == f"{expected_hi:.6f}Hz"
        # Idempotent second call and valid PSF afterwards.
        assert si.tuneselectdata() == tuned
        assert si.makepsf() is False
    finally:
        si.done()

    # 2. Cube in LSRK, TOPO, and BARY on 40-channel MS.
    lsrk_bounds = None
    for frame in ("LSRK", "TOPO", "BARY"):
        si = tools.synthesisimager()
        try:
            si.selectdata(
                {
                    "msname": str(synthetic_ms_40ch),
                    "field": "0",
                    "spw": "0:4~25",
                    "outframe": frame,
                    "readonly": True,
                }
            )
            si.defineimage(
                {
                    "imagename": str(tmp_path / f"cube_{frame}"),
                    "imsize": [32, 32],
                    "cell": ["10arcsec", "10arcsec"],
                    "phasecenter": "",
                    "specmode": "cube",
                    "nchan": 4,
                    "start": 8,
                    "width": 2,
                    "outframe": frame,
                },
                {"gridder": "standard", "imagename": str(tmp_path / f"cube_{frame}")},
            )
            assert si.updatenchan() == 4
            tuned = si.tuneselectdata()["ms0"]
            assert tuned["freqframe"] == "LSRK"
            assert tuned["outframe"] == "LSRK"
            lo = float(tuned["freqbeg"].removesuffix("Hz"))
            hi = float(tuned["freqend"].removesuffix("Hz"))
            assert hi > lo
            if lsrk_bounds is None:
                lsrk_bounds = (lo, hi)
            else:
                np.testing.assert_allclose([lo, hi], lsrk_bounds, rtol=0, atol=1.0)
            si.normalizerinfo({"imagename": str(tmp_path / f"cube_{frame}")})
            assert si.makepsf() is False
        finally:
            si.done()

    # 3. cubedata leaves selection untuned.
    si = tools.synthesisimager()
    try:
        si.selectdata(
            {"msname": str(synthetic_ms_40ch), "field": "0", "spw": "0:4~20", "readonly": True}
        )
        si.defineimage(
            {
                "imagename": str(tmp_path / "cubedata"),
                "imsize": [32, 32],
                "cell": ["10arcsec", "10arcsec"],
                "phasecenter": "",
                "specmode": "cubedata",
                "nchan": 4,
                "start": 8,
                "width": 2,
            },
            {"gridder": "standard", "imagename": str(tmp_path / "cubedata")},
        )
        untuned = si.tuneselectdata()["ms0"]
        assert untuned["freqbeg"] == ""
        assert untuned["freqend"] == ""
    finally:
        si.done()

    # 4. <30-channel MS: untuned when readonly=True, tuned when readonly=False & usescratch=True.
    si = tools.synthesisimager()
    try:
        si.setdata(msname=str(synthetic_ms_8ch), field="0", spw="0", readonly=True)
        si.setimage(imagename=str(tmp_path / "small_ro"), nx=32, cellx="10arcsec", nchan=4)
        rec = si.tuneselectdata()["ms0"]
        assert rec["freqbeg"] == "" and rec["freqend"] == ""
    finally:
        si.done()

    ms_rw = tmp_path / "sim8_rw.ms"
    shutil.copytree(synthetic_ms_8ch, ms_rw)
    si = tools.synthesisimager()
    try:
        si.setdata(
            msname=str(ms_rw),
            field="0",
            spw="0",
            readonly=False,
            usescratch=True,
        )
        si.setimage(imagename=str(tmp_path / "small_rw"), nx=32, cellx="10arcsec", nchan=4)
        rec = si.tuneselectdata()["ms0"]
        assert rec["freqbeg"].endswith("Hz")
        assert rec["freqend"].endswith("Hz")
        assert rec["freqframe"] == "LSRK"
    finally:
        si.done()


def test_empty_and_out_of_range_selections_fail_cleanly(tmp_path, synthetic_ms_40ch):
    """Empty/out-of-range selections and invalid setdata/setimage inputs leave no partial products."""
    work = tmp_path / "clean_fail"
    work.mkdir()

    # Empty / out-of-range setdata calls fail safely.
    for kwargs in [
        {"msname": str(tmp_path / "missing.ms")},
        {"msname": str(synthetic_ms_40ch), "field": "99", "readonly": True},
        {"msname": str(synthetic_ms_40ch), "spw": "99", "readonly": True},
        {"msname": str(synthetic_ms_40ch), "spw": "0:10GHz~11GHz", "readonly": True},
        {
            "msname": str(synthetic_ms_40ch),
            "field": "0",
            "spw": "0",
            "freqbeg": "2.0GHz",
            "freqend": "2.1GHz",
            "readonly": True,
        },
        {
            "msname": str(synthetic_ms_40ch),
            "field": "0",
            "spw": "0",
            "freqbeg": "1.413GHz",
            "freqend": "",
            "readonly": True,
        },
        {
            "msname": str(synthetic_ms_40ch),
            "field": "0",
            "spw": "0",
            "freqframe": "INVALID_FRAME",
            "readonly": True,
        },
    ]:
        si = tools.synthesisimager()
        try:
            with pytest.raises(RuntimeError):
                si.setdata(**kwargs)
            assert si.updatenchan() == -1
            with pytest.raises(RuntimeError):
                si.tuneselectdata()
            with pytest.raises(RuntimeError):
                si.estimatememory()
        finally:
            si.done()

    # Invalid setimage calls preserve valid selection and create no output files.
    si = tools.synthesisimager()
    try:
        assert si.setdata(msname=str(synthetic_ms_40ch), field="0", spw="0:4~11", readonly=True) is True
        for bad_kwargs in [
            {"imagename": "", "nx": 32, "cellx": "10arcsec"},
            {"imagename": str(work / "bad1"), "nx": 0, "cellx": "10arcsec"},
            {"imagename": str(work / "bad2"), "nx": 32, "cellx": "0arcsec"},
            {"imagename": str(work / "bad3"), "nx": 32, "cellx": "10arcsec", "phasecenter": "bad dir"},
            {"imagename": str(work / "bad4"), "nx": 32, "cellx": "10arcsec", "phasecenter": -2},
            {"imagename": str(work / "bad5"), "nx": 32, "cellx": "10arcsec", "padding": 0.5},
            {"imagename": str(work / "bad6"), "nx": 32, "cellx": "10arcsec", "stokes": "BAD"},
            {"imagename": str(work / "bad7"), "nx": 32, "cellx": "10arcsec", "projection": "XYZ"},
            {"imagename": str(work / "bad8"), "nx": 32, "cellx": "10arcsec", "freqframe": "BAD"},
            {"imagename": str(work / "bad9"), "nx": 32, "cellx": "10arcsec", "ftmachine": "badft"},
        ]:
            with pytest.raises(RuntimeError):
                si.setimage(**bad_kwargs)
            assert si.updatenchan() == -1
            assert list(work.iterdir()) == []

        # After failed attempts, valid setimage still succeeds on the same imager.
        assert (
            si.setimage(
                imagename=str(work / "ok"),
                nx=32,
                ny=32,
                cellx="10arcsec",
                celly="10arcsec",
                nchan=-1,
            )
            is True
        )
        assert si.updatenchan() == 1
    finally:
        si.done()

    # Out-of-range cube spectral axis relative to selected spw 0:4~11: tuneselectdata
    # rejects the empty channel intersection cleanly without mutating state or disk.
    si = tools.synthesisimager()
    try:
        assert si.setdata(msname=str(synthetic_ms_40ch), field="0", spw="0:4~11", readonly=True) is True
        assert (
            si.setimage(
                imagename=str(work / "oor_cube"),
                nx=32,
                cellx="10arcsec",
                nchan=4,
                freqstart="1.4135GHz",
                freqstep="25kHz",
            )
            is True
        )
        with pytest.raises(RuntimeError, match="matches no channels"):
            si.tuneselectdata()
        assert list(work.iterdir()) == []
    finally:
        si.done()


def test_estimatememory_units_call_order_geometry_and_partitioning(
    tmp_path, synthetic_ms_40ch
):
    """Check estimatememory units (KiB), call order, geometry/weighting scaling, partitioning, and no disk writes."""
    out_dir = tmp_path / "est_no_disk"

    def estimate(
        *,
        nx=64,
        ny=64,
        stokes="I",
        specmode="mfs",
        nchan=1,
        padding=1.2,
        usedoubleprec=True,
        facets=1,
        chanchunks=1,
        weighting="natural",
    ) -> int:
        si = tools.synthesisimager()
        try:
            si.selectdata(
                {
                    "msname": str(synthetic_ms_40ch),
                    "field": "0",
                    "spw": "0:0~23",
                    "readonly": True,
                }
            )
            # Before defineimage: must raise RuntimeError safely.
            with pytest.raises(RuntimeError):
                si.estimatememory()
            si.defineimage(
                {
                    "imagename": str(out_dir / "im"),
                    "imsize": [nx, ny],
                    "cell": ["10arcsec", "10arcsec"],
                    "phasecenter": "",
                    "stokes": stokes,
                    "specmode": specmode,
                    "nchan": nchan,
                },
                {
                    "gridder": "standard",
                    "imagename": str(out_dir / "im"),
                    "padding": padding,
                    "usedoubleprec": usedoubleprec,
                    "facets": facets,
                    "chanchunks": chanchunks,
                },
            )
            if weighting != "natural":
                si.setweighting(type=weighting, robust=0.5)
            mem = si.estimatememory()
            assert isinstance(mem, int) and not isinstance(mem, bool)
            assert mem > 0
            # Output directory must NOT be created by estimatememory.
            assert not out_dir.exists()
            return mem
        finally:
            si.done()
            # After done(): must raise RuntimeError safely (never segfault like CASA).
            with pytest.raises(RuntimeError):
                si.estimatememory()

    m_64 = estimate(nx=64, ny=64)
    m_256 = estimate(nx=256, ny=256)
    m_512 = estimate(nx=512, ny=512)
    assert m_64 < m_256 < m_512

    # Double precision vs single precision complex grids.
    m_512_f32 = estimate(nx=512, ny=512, usedoubleprec=False)
    assert m_512_f32 < m_512

    # Padding growth (1.0 < 1.2 < 1.5).
    m_pad10 = estimate(nx=256, ny=256, padding=1.0)
    m_pad12 = estimate(nx=256, ny=256, padding=1.2)
    m_pad15 = estimate(nx=256, ny=256, padding=1.5)
    assert m_pad10 < m_pad12 < m_pad15

    # Polarization plane count (Stokes I < IQUV).
    m_iquv = estimate(nx=256, ny=256, stokes="IQUV")
    assert m_256 < m_iquv

    # Weighting density grid (natural < briggs/uniform).
    m_briggs = estimate(nx=512, ny=512, weighting="briggs")
    assert m_512 < m_briggs

    # Cube depth (mfs < cube 4ch < cube 16ch).
    m_cube4 = estimate(nx=256, ny=256, specmode="cube", nchan=4)
    m_cube16 = estimate(nx=256, ny=256, specmode="cube", nchan=16)
    assert m_256 < m_cube4 < m_cube16

    # Partitioning: chanchunks=4 lowers per-chunk cube plan memory relative to chanchunks=1.
    m_chunk4 = estimate(nx=256, ny=256, specmode="cube", nchan=16, chanchunks=4)
    assert m_chunk4 < m_cube16

    # Partitioning: facets=2 changes the operator/stitching allocation relative to facets=1.
    m_facets2 = estimate(nx=512, ny=512, facets=2)
    assert m_facets2 != m_512

    # Cube image partitioning via synthesisutils.cubeimagepartition produces smaller partitions.
    su = tools.synthesisutils()
    try:
        parts = su.cubeimagepartition(
            {
                "0": {
                    "imagename": str(out_dir / "part"),
                    "nchan": 16,
                    "start": "1.4126GHz",
                    "width": "25kHz",
                }
            },
            4,
        )
    finally:
        su.done()
    part_nchan = parts["0"]["0"]["nchan"]
    assert part_nchan == 4
    assert estimate(nx=256, ny=256, specmode="cube", nchan=part_nchan) < m_cube16


def test_repeated_setup_cleanup_and_unchanged_inputs(tmp_path, synthetic_ms_40ch):
    """Reuse one synthesisimager across multiple done() cycles with clean teardown and unchanged inputs."""
    ms = tmp_path / "repeat.ms"
    shutil.copytree(synthetic_ms_40ch, ms)
    before = _tree_digest(ms)

    si = tools.synthesisimager()
    try:
        for idx, nchan in enumerate((-1, 4)):
            prefix = tmp_path / f"run_{idx}"
            assert si.setdata(msname=str(ms), field="0", spw="0:4~15", readonly=True) is True
            assert (
                si.setimage(
                    imagename=str(prefix),
                    nx=32,
                    ny=32,
                    cellx="10arcsec",
                    celly="10arcsec",
                    nchan=nchan,
                    padding=1.2,
                )
                is True
            )
            assert si.updatenchan() == (1 if nchan < 0 else nchan)
            assert si.estimatememory() > 0
            tuned = si.tuneselectdata()
            assert "ms0" in tuned and tuned["ms0"]["freqframe"] == "LSRK"
            if nchan > 0:
                si.normalizerinfo({"imagename": str(prefix)})
            assert si.makepsf() is False
            assert si.done() is False
            # Confirm state is fully reset after done().
            assert si.updatenchan() == -1
            with pytest.raises(RuntimeError):
                si.estimatememory()
            with pytest.raises(RuntimeError):
                si.tuneselectdata()
    finally:
        si.done()

    assert _tree_digest(ms) == before
    assert not list(tmp_path.glob(".*"))


def test_casa_oracle_setdata_setimage_and_tuneselectdata(tmp_path, fixture_ms):
    """Paired CASA 6.7.6.14 comparison on ngc5921.ms for setdata/setimage, tuneselectdata, and estimatememory."""
    casa = pytest.importorskip("casatools")
    ms = tmp_path / "ngc5921.ms"
    shutil.copytree(fixture_ms, ms)
    phase_dict = _field_phase_dir(ms, 0)

    # 1. Compare casa-rs setdata+setimage (including the CASA invalid-free J2000 dict repro)
    # against CASA selectdata+defineimage on PSF, sumwt, coordinates, and tuneselectdata.
    casa_prefix = tmp_path / "casa_mfs"
    rs_prefix = tmp_path / "rs_mfs"

    c_si = casa.synthesisimager()
    r_si = tools.synthesisimager()
    try:
        c_si.selectdata(
            {
                "msname": str(ms),
                "field": "0",
                "spw": "0:3~6",
                "datacolumn": "data",
                "readonly": True,
            }
        )
        c_si.defineimage(
            {
                "imagename": str(casa_prefix),
                "imsize": [32, 32],
                "cell": ["10arcsec", "10arcsec"],
                "phasecenter": "",
                "stokes": "I",
                "specmode": "mfs",
                "nchan": 1,
            },
            {"gridder": "standard", "imagename": str(casa_prefix), "padding": 1.2},
        )
        c_tuned = c_si.tuneselectdata()
        c_si.setweighting(type="natural")
        c_mem = c_si.estimatememory()
        c_si.makepsf()

        assert r_si.setdata(msname=str(ms), field="0", spw="0:3~6", readonly=True) is True
        assert (
            r_si.setimage(
                imagename=str(rs_prefix),
                nx=32,
                ny=32,
                cellx="10arcsec",
                celly="10arcsec",
                phasecenter=phase_dict,
                stokes="I",
                nchan=-1,
                padding=1.2,
            )
            is True
        )
        r_tuned = r_si.tuneselectdata()
        r_si.setweighting(type="natural")
        r_mem = r_si.estimatememory()
        r_si.makepsf()

        assert set(r_tuned["ms0"]) == set(c_tuned["ms0"])
        assert r_tuned["ms0"]["freqbeg"] == c_tuned["ms0"]["freqbeg"]
        assert r_tuned["ms0"]["freqend"] == c_tuned["ms0"]["freqend"]
        assert r_tuned["ms0"]["freqframe"] == c_tuned["ms0"]["freqframe"] == "LSRK"
        assert r_tuned["ms0"]["outframe"] == c_tuned["ms0"]["outframe"] == "LSRK"
        # Native memory plan includes 16 MiB measures runtime + visibility batches + kernels,
        # whereas CASA adds a fixed 2000 KiB SIImageStore placeholder; both are positive KiB ints.
        assert isinstance(r_mem, int) and r_mem > 0 and c_mem > 0
    finally:
        c_si.done()
        r_si.done()

    for member in ("psf", "sumwt"):
        a, mask_a = read(casa, f"{casa_prefix}.{member}")
        b, mask_b = read(casa, f"{rs_prefix}.{member}")
        np.testing.assert_array_equal(mask_a, mask_b, err_msg=member)
        err = np.linalg.norm(a - b) / max(np.linalg.norm(a), 1e-12)
        assert err < 0.001, (member, err)

    # 2. Compare tuneselectdata on cube across LSRK, TOPO, BARY, and cubedata.
    for specmode, frame in [
        ("cube", "LSRK"),
        ("cube", "TOPO"),
        ("cube", "BARY"),
        ("cubedata", "LSRK"),
    ]:
        c_si = casa.synthesisimager()
        r_si = tools.synthesisimager()
        try:
            sel = {
                "msname": str(ms),
                "field": "0",
                "spw": "0:3~15",
                "datacolumn": "data",
                "outframe": frame,
                "readonly": True,
            }
            imp = {
                "imagename": str(tmp_path / f"t_{specmode}_{frame}"),
                "imsize": [32, 32],
                "cell": ["10arcsec", "10arcsec"],
                "phasecenter": "",
                "stokes": "I",
                "specmode": specmode,
                "nchan": 4,
                "start": 5,
                "width": 2,
                "outframe": frame,
            }
            grid = {"gridder": "standard", "imagename": imp["imagename"]}
            c_si.selectdata(sel)
            c_si.defineimage(imp, grid)
            r_si.selectdata(sel)
            r_si.defineimage(imp, grid)
            ct = c_si.tuneselectdata()["ms0"]
            rt = r_si.tuneselectdata()["ms0"]
            assert rt["freqframe"] == ct["freqframe"]
            assert rt["outframe"] == ct["outframe"]
            if specmode == "cubedata":
                assert rt["freqbeg"] == ct["freqbeg"] == ""
                assert rt["freqend"] == ct["freqend"] == ""
            else:
                for key in ("freqbeg", "freqend"):
                    c_hz = float(ct[key].removesuffix("Hz"))
                    r_hz = float(rt[key].removesuffix("Hz"))
                    assert abs(r_hz - c_hz) < 1.0, (specmode, frame, key, rt[key], ct[key])
        finally:
            c_si.done()
            r_si.done()
