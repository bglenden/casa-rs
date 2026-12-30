# SPDX-License-Identifier: LGPL-3.0-or-later
"""End-to-end Python tests for `casars.tasks.deconvolve` (#2698)."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest

from casars import tasks
from casars.tools import coordsys, image


def _make_csys(shape: list[int]):
    cs = coordsys()
    coords = cs.newcoordsys(direction=True, spectral=True, stokes="I")
    coords.setreferencepixel([shape[0] / 2.0, shape[1] / 2.0], type="direction")
    coords.setincrement([-4.8481368e-6, 4.8481368e-6], type="direction")
    cs.done()
    return coords


def _write_gaussian_images(
    prefix: Path,
    nx: int = 32,
    ny: int = 32,
    nchan: int = 1,
    sources: list[tuple[int, int, float]] | None = None,
    *,
    mtmfs_nterms: int | None = None,
) -> None:
    if sources is None:
        sources = [(nx // 2, ny // 2, 2.0)]
    shape = [nx, ny, 1, nchan]
    coords = _make_csys(shape)
    cs_rec = coords.torecord()
    coords.done()

    sigma = 2.0
    yy, xx = np.meshgrid(np.arange(ny), np.arange(nx))
    cx, cy = nx // 2, ny // 2

    def gauss(sx: int, sy: int) -> np.ndarray:
        return np.exp(-((xx - sx) ** 2 + (yy - sy) ** 2) / (2.0 * sigma**2)).astype(np.float32)

    psf_plane = gauss(cx, cy)
    fwhm_arcsec = sigma * 2.354820045
    beam = f"{fwhm_arcsec}arcsec"

    ia = image()
    if mtmfs_nterms is None:
        psf_arr = np.repeat(psf_plane[:, :, None, None], nchan, axis=3)
        ia.fromshape(f"{prefix}.psf", shape, csys=cs_rec, overwrite=True)
        ia.putchunk(psf_arr)
        ia.setbrightnessunit("Jy/beam")
        ia.setrestoringbeam(major=beam, minor=beam, pa="0deg")
        ia.close()

        res_arr = np.zeros(shape, dtype=np.float32)
        for ch in range(nchan):
            scale = 1.0 + 0.1 * ch
            for sx, sy, amp in sources:
                res_arr[:, :, 0, ch] += amp * scale * gauss(sx, sy)
        ia.fromshape(f"{prefix}.residual", shape, csys=cs_rec, overwrite=True)
        ia.putchunk(res_arr)
        ia.setbrightnessunit("Jy/beam")
        ia.close()
    else:
        for term in range(2 * mtmfs_nterms - 1):
            factor = 1.0 if term == 0 else (0.0 if term == 1 else 0.05)
            arr = (factor * psf_plane)[:, :, None, None]
            ia.fromshape(f"{prefix}.psf.tt{term}", shape, csys=cs_rec, overwrite=True)
            ia.putchunk(arr)
            if term == 0:
                ia.setrestoringbeam(major=beam, minor=beam, pa="0deg")
            ia.close()
        for term, amp in [(0, 2.0), (1, -0.5)]:
            arr = (amp * gauss(cx, cy))[:, :, None, None]
            ia.fromshape(f"{prefix}.residual.tt{term}", shape, csys=cs_rec, overwrite=True)
            ia.putchunk(arr)
            ia.setbrightnessunit("Jy/beam")
            ia.close()
    ia.done()


def test_deconvolve_niter_zero_and_hogbom(tmp_path: Path) -> None:
    dirty = tmp_path / "dirty"
    _write_gaussian_images(dirty)
    ret0 = tasks.deconvolve(imagename=str(dirty), niter=0, restoration=False)
    assert ret0["stopcode"] == 3
    assert ret0["stopDescription"] == "Zero iterations performed"
    assert ret0["nmajordone"] == 0
    assert ret0["iterdone"] == 0
    assert (tmp_path / "dirty.mask").is_dir()
    assert not (tmp_path / "dirty.model").exists()
    assert not (tmp_path / "dirty.image").exists()

    clean = tmp_path / "clean"
    _write_gaussian_images(clean)
    ret = tasks.deconvolve(imagename=str(clean), deconvolver="hogbom", niter=20, gain=0.1)
    assert ret["iterdone"] == 20
    assert ret["nmajordone"] == 0
    assert len(ret["summarymajor"]) == 0
    assert ret["stopcode"] == 1
    assert (tmp_path / "clean.model").is_dir()
    assert (tmp_path / "clean.image").is_dir()
    assert (tmp_path / "clean.residual").is_dir()
    assert (tmp_path / "clean.mask").is_dir()
    plane = ret["summaryminor"][0][0][0]
    assert plane["iterDone"] == [20.0]
    assert plane["peakRes"][0] < 2.0


def test_deconvolve_keeps_residual_validity_without_pb(tmp_path: Path) -> None:
    prefix = tmp_path / "masked"
    _write_gaussian_images(prefix)
    assert not prefix.with_suffix(".pb").exists()
    ia = image()
    try:
        ia.open(f"{prefix}.residual")
        raw = ia.getchunk()
        valid = np.ones_like(raw, dtype=bool)
        valid[15:18, 15:18] = False
        ia.putregion(pixelmask=valid)
        ia.close()

        tasks.deconvolve(
            imagename=str(prefix), deconvolver="hogbom", niter=0, restoration=True
        )

        ia.open(f"{prefix}.image")
        assert ia.maskhandler("default") == ["mask0"]
        np.testing.assert_array_equal(ia.getchunk(getmask=True), valid)
        np.testing.assert_array_equal(ia.getchunk(), raw)
        ia.close()

        # The masked peak is still inside the independent CLEAN mask.
        ia.open(f"{prefix}.mask")
        assert ia.getchunk()[16, 16, 0, 0] == 1
    finally:
        ia.done()


def test_deconvolve_multiscale_cube_and_mtmfs(tmp_path: Path) -> None:
    cube = tmp_path / "cube"
    _write_gaussian_images(cube, nchan=2)
    ret_cube = tasks.deconvolve(
        imagename=str(cube),
        deconvolver="multiscale",
        scales=[0, 3],
        niter=10,
    )
    assert ret_cube["iterdone"] == 20
    assert sorted(ret_cube["summaryminor"][0].keys()) == [0, 1]

    mfs = tmp_path / "mfs"
    _write_gaussian_images(mfs, mtmfs_nterms=2)
    ret_mfs = tasks.deconvolve(
        imagename=str(mfs),
        deconvolver="mtmfs",
        nterms=2,
        scales=[0],
        niter=15,
    )
    assert ret_mfs["iterdone"] == 15
    for suffix in ("model.tt0", "model.tt1", "image.tt0", "image.tt1", "alpha", "alpha.error"):
        assert (tmp_path / f"mfs.{suffix}").is_dir(), f"missing {suffix}"


def test_deconvolve_error_checks(tmp_path: Path) -> None:
    with pytest.raises(Exception, match="imagename"):
        tasks.deconvolve(imagename="")

    im = tmp_path / "im"
    _write_gaussian_images(im)
    with pytest.raises(Exception, match="interactive"):
        tasks.deconvolve(imagename=str(im), interactive=True)

    with pytest.raises(Exception, match="primary beam"):
        tasks.deconvolve(imagename=str(im), nsigma=3.0)

    with pytest.raises(Exception, match="asp"):
        tasks.deconvolve(imagename=str(im), deconvolver="asp", niter=5)


def test_deconvolve_empty_startmodel_fullsummary_and_mtmfs_fullplane(tmp_path: Path) -> None:
    sm_im = tmp_path / "sm_im"
    _write_gaussian_images(sm_im)
    ret_sm = tasks.deconvolve(
        imagename=str(sm_im),
        startmodel=["", "", ""],
        niter=5,
        fullsummary=True,
    )
    assert ret_sm["iterdone"] == 5
    plane_full = ret_sm["summaryminor"][0][0][0]
    for key in ("startIterDone", "iterDone", "startPeakRes", "peakRes", "startModelFlux", "modelFlux"):
        assert key in plane_full, f"missing fullsummary key {key}"

    brief_im = tmp_path / "brief_im"
    _write_gaussian_images(brief_im)
    ret_brief = tasks.deconvolve(imagename=str(brief_im), niter=5, fullsummary=False)
    plane_brief = ret_brief["summaryminor"][0][0][0]
    assert set(plane_brief.keys()) == {"iterDone", "peakRes", "modelFlux", "cycleThresh"}

    # MT-MFS full-plane residual update outside central 80px patch on a 128x128 grid
    mt_im = tmp_path / "mt128"
    nx = ny = 128
    coords = _make_csys([nx, ny, 1, 1])
    cs_rec = coords.torecord()
    coords.done()
    yy, xx = np.meshgrid(np.arange(ny), np.arange(nx))
    r2 = (xx - 64) ** 2 + (yy - 64) ** 2
    wing_psf = (0.8 * np.exp(-r2 / (2.0 * 2.5**2)) + 0.2 * np.exp(-r2 / (2.0 * 24.0**2))).astype(
        np.float32
    )
    ia = image()
    for term, factor in [(0, 1.0), (1, 0.0), (2, 0.05)]:
        ia.fromshape(f"{mt_im}.psf.tt{term}", [nx, ny, 1, 1], csys=cs_rec, overwrite=True)
        ia.putchunk((factor * wing_psf)[:, :, None, None])
        if term == 0:
            ia.setrestoringbeam(major="6.0arcsec", minor="6.0arcsec", pa="0deg")
        ia.close()
    for term, amp in [(0, 2.0), (1, -0.4)]:
        ia.fromshape(f"{mt_im}.residual.tt{term}", [nx, ny, 1, 1], csys=cs_rec, overwrite=True)
        ia.putchunk((amp * wing_psf)[:, :, None, None])
        ia.close()

    tasks.deconvolve(
        imagename=str(mt_im),
        deconvolver="mtmfs",
        nterms=2,
        scales=[0],
        niter=10,
        gain=0.5,
        restoration=False,
    )
    ia.open(f"{mt_im}.residual.tt0")
    after_far = float(np.asarray(ia.getchunk())[12, 64, 0, 0])
    ia.close()
    ia.done()
    assert abs(after_far) < float(2.0 * wing_psf[12, 64]) * 0.5
