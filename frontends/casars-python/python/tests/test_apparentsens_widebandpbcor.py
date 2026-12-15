# SPDX-License-Identifier: LGPL-3.0-or-later
"""Smoke tests for casars.tasks.apparentsens and casars.tasks.widebandpbcor."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest
from casars import tasks, tools

REPO_ROOT = Path(__file__).resolve().parents[4]
REFIM_POINT_MS = REPO_ROOT / "target/casatestdata/measurementset/vla/refim_point.ms"


def _make_simulated_ms(path: Path) -> None:
    me = tools.measures()
    sm = tools.simulator()
    assert sm.open(str(path))
    try:
        sm.setconfig(
            telescopename="ALMA",
            x=[0.0, 30.0, 0.0, 30.0],
            y=[0.0, 0.0, 30.0, 30.0],
            z=[0.0] * 4,
            dishdiameter=[12.0] * 4,
            mount=["alt-az"] * 4,
            antname=["A0", "A1", "A2", "A3"],
            padname=["P0", "P1", "P2", "P3"],
            coordsystem="local",
            referencelocation=me.observatory("ALMA"),
        )
        sm.setspwindow(
            spwname="SPW0",
            freq="100GHz",
            deltafreq="100MHz",
            freqresolution="100MHz",
            nchannels=4,
            stokes="XX YY",
        )
        sm.setfeed(mode="perfect X Y")
        sm.setfield(sourcename="SRC", sourcedirection=me.direction("J2000", "0h0m0s", "-30d0m0s"))
        sm.setlimits(shadowlimit=0.001, elevationlimit="8.0deg")
        sm.setauto(autocorrwt=0.0)
        sm.settimes(
            integrationtime="10s",
            usehourangle=True,
            referencetime=me.epoch("UTC", "2020/01/01/00:00:00"),
        )
        sm.observe("SRC", "SPW0", starttime="0s", stoptime="60s")
    finally:
        sm.close()


def test_apparentsens_python_surface_returns_casa_dict(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="cell"):
        tasks.apparentsens()

    ms_path = tmp_path / "sim.ms"
    _make_simulated_ms(ms_path)

    nat = tasks.apparentsens(vis=str(ms_path), imsize=64, cell="1arcsec", weighting="natural")
    assert set(nat) == {"effSens", "relToNat"}
    assert isinstance(nat["effSens"], float)
    assert np.isfinite(nat["effSens"]) and nat["effSens"] > 0.0
    assert np.isclose(nat["relToNat"], 1.0, rtol=1e-12)

    briggs = tasks.apparentsens(
        vis=str(ms_path),
        imsize=64,
        cell="1arcsec",
        weighting="briggs",
        robust=0.0,
    )
    assert set(briggs) == {"effSens", "relToNat"}
    assert briggs["effSens"] >= nat["effSens"]
    assert briggs["relToNat"] >= 1.0


@pytest.mark.skipif(not REFIM_POINT_MS.exists(), reason="refim_point.ms fixture unavailable")
def test_apparentsens_and_widebandpbcor_on_refim_point(tmp_path: Path) -> None:
    nat = tasks.apparentsens(
        vis=str(REFIM_POINT_MS),
        imsize=128,
        cell="2arcsec",
        weighting="natural",
    )
    assert np.isclose(nat["effSens"], 0.0003941862122340273, rtol=1e-5)
    assert np.isclose(nat["relToNat"], 1.0, rtol=1e-6)

    im_prefix = tmp_path / "mt"
    tasks.tclean(
        vis=str(REFIM_POINT_MS),
        imagename=str(im_prefix),
        imsize=64,
        cell="40arcsec",
        stokes="I",
        specmode="mfs",
        deconvolver="mtmfs",
        nterms=3,
        niter=5,
        calcres=True,
        calcpsf=True,
        gridder="standard",
    )

    with pytest.raises(AssertionError, match="vis"):
        tasks.widebandpbcor()

    out = tasks.widebandpbcor(
        vis=str(REFIM_POINT_MS),
        imagename=str(im_prefix),
        nterms=3,
        threshold="0.1Jy",
        action="pbcor",
        pbmin=0.2,
        spwlist=[0, 0, 0],
        chanlist=[2, 9, 16],
        weightlist=[1.0, 1.0, 1.0],
    )
    assert out is None
    assert (tmp_path / "mt.pbcor.image.tt0").is_dir()
    assert (tmp_path / "mt.pbcor.image.alpha").is_dir()
    assert (tmp_path / "mt.pbcor.image.alpha.error").is_dir()
    assert (tmp_path / "mt.pbcor.image.beta").is_dir()

    out_ca = tasks.widebandpbcor(
        vis=str(REFIM_POINT_MS),
        imagename=str(im_prefix),
        nterms=3,
        threshold="0.5Jy",
        action="calcalpha",
    )
    assert out_ca is None
    assert (tmp_path / "mt.image.alpha").is_dir()
