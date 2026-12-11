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
