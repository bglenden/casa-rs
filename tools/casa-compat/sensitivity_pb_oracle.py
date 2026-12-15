# SPDX-License-Identifier: LGPL-3.0-or-later
"""Paired CASA 6.7.6.14 oracle parity tests for imaging tasks (`apparentsens`, `widebandpbcor`)."""

from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from pathlib import Path

import numpy as np
from casars import tasks
from casatasks import apparentsens as casa_apparentsens
from casatasks import tclean as casa_tclean
from casatasks import widebandpbcor as casa_widebandpbcor
from casatools import image as casa_image


def _read_image_and_mask(path: Path) -> tuple[np.ndarray, np.ndarray]:
    ia = casa_image()
    ia.open(str(path))
    try:
        vals = np.asarray(ia.getchunk(), dtype=np.float64)
        mask = np.asarray(ia.getchunk(getmask=True), dtype=bool)
    finally:
        ia.close()
    return vals, mask


def _nrms(a: np.ndarray, b: np.ndarray, mask: np.ndarray) -> float:
    idx = np.where(mask)
    va = a[idx]
    vb = b[idx]
    denom = float(np.sqrt(np.mean(va**2)))
    diff = float(np.sqrt(np.mean((va - vb) ** 2)))
    return diff / max(denom, 1e-12)


class SensitivityAndPbOracleTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="imaging_oracle_"))
        self.src_ms = (
            Path(os.environ["CASA_RS_TESTDATA_ROOT"])
            / "unittest/msuvbinner/refim_point.ms"
        )
        self.ms_path = self.tmpdir / "refim_point.ms"
        shutil.copytree(self.src_ms, self.ms_path)
        self.tasks = tasks

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_apparentsens_parity_across_weightings(self) -> None:
        cases = [
            ("natural", {"imsize": 128, "cell": "2arcsec", "weighting": "natural"}),
            ("uniform", {"imsize": 128, "cell": "2arcsec", "weighting": "uniform"}),
            (
                "briggs_05",
                {
                    "imsize": 128,
                    "cell": "2arcsec",
                    "weighting": "briggs",
                    "robust": 0.5,
                },
            ),
            (
                "uvtaper_briggs",
                {
                    "imsize": 128,
                    "cell": "2arcsec",
                    "weighting": "briggs",
                    "robust": 0.5,
                    "uvtaper": ["15arcsec"],
                },
            ),
        ]
        for label, kw in cases:
            with self.subTest(case=label):
                ref = casa_apparentsens(vis=str(self.ms_path), **kw)
                got = self.tasks.apparentsens(vis=str(self.ms_path), **kw)
                self.assertEqual(
                    set(got.keys()), set(ref.keys()), f"{label} keys mismatch"
                )
                self.assertAlmostEqual(
                    got["effSens"],
                    ref["effSens"],
                    delta=max(1e-4 * abs(ref["effSens"]), 1e-9),
                    msg=f"{label} effSens got={got['effSens']} ref={ref['effSens']}",
                )
                self.assertAlmostEqual(
                    got["relToNat"],
                    ref["relToNat"],
                    delta=max(1e-4 * abs(ref["relToNat"]), 1e-7),
                    msg=f"{label} relToNat got={got['relToNat']} ref={ref['relToNat']}",
                )

    def test_widebandpbcor_pbcor_and_calcalpha_parity(self) -> None:
        base_prefix = self.tmpdir / "base_mt"
        casa_tclean(
            vis=str(self.ms_path),
            imagename=str(base_prefix),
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
        ref_dir = self.tmpdir / "casa_run"
        got_dir = self.tmpdir / "casars_run"
        ref_dir.mkdir()
        got_dir.mkdir()
        for p in self.tmpdir.glob("base_mt.*"):
            shutil.copytree(p, ref_dir / p.name.replace("base_mt", "mt"))
            shutil.copytree(p, got_dir / p.name.replace("base_mt", "mt"))

        pbcor_kw = {
            "vis": str(self.ms_path),
            "nterms": 3,
            "threshold": "0.1Jy",
            "action": "pbcor",
            "pbmin": 0.2,
            "spwlist": [0, 0, 0],
            "chanlist": [2, 9, 16],
            "weightlist": [1.0, 1.0, 1.0],
        }
        old_cwd = os.getcwd()
        try:
            os.chdir(ref_dir)
            self.assertIsNone(casa_widebandpbcor(imagename="mt", **pbcor_kw))
            os.chdir(got_dir)
            self.assertIsNone(self.tasks.widebandpbcor(imagename="mt", **pbcor_kw))
        finally:
            os.chdir(old_cwd)

        products = [
            "pb.tt0",
            "pb.tt1",
            "pb.tt2",
            "pb.alpha",
            "pbcor.image.tt0",
            "pbcor.image.tt1",
            "pbcor.image.tt2",
            "pbcor.image.alpha",
            "pbcor.image.alpha.error",
            "pbcor.image.beta",
        ]
        for suffix in products:
            with self.subTest(action="pbcor", product=suffix):
                ref_p = ref_dir / f"mt.{suffix}"
                if not ref_p.exists():
                    ref_p = ref_dir / "mt.pbcor.workdirectory" / f"mt.{suffix}"
                got_p = got_dir / f"mt.{suffix}"
                if not got_p.exists():
                    got_p = got_dir / "mt.pbcor.workdirectory" / f"mt.{suffix}"
                ref_v, ref_m = _read_image_and_mask(ref_p)
                got_v, got_m = _read_image_and_mask(got_p)
                self.assertEqual(got_v.shape, ref_v.shape)
                np.testing.assert_array_equal(
                    got_m, ref_m, err_msg=f"mask mismatch on {suffix}"
                )
                err = _nrms(ref_v, got_v, ref_m)
                self.assertLess(err, 1e-3, f"{suffix} nrms={err:.3e}")

        ca_kw = {
            "vis": str(self.ms_path),
            "nterms": 3,
            "threshold": "0.5Jy",
            "action": "calcalpha",
        }
        try:
            os.chdir(ref_dir)
            self.assertIsNone(casa_widebandpbcor(imagename="mt", **ca_kw))
            os.chdir(got_dir)
            self.assertIsNone(self.tasks.widebandpbcor(imagename="mt", **ca_kw))
        finally:
            os.chdir(old_cwd)

        for suffix in ["image.alpha", "image.alpha.error", "image.beta"]:
            with self.subTest(action="calcalpha", product=suffix):
                ref_v, ref_m = _read_image_and_mask(ref_dir / f"mt.{suffix}")
                got_v, got_m = _read_image_and_mask(got_dir / f"mt.{suffix}")
                self.assertEqual(got_v.shape, ref_v.shape)
                np.testing.assert_array_equal(
                    got_m, ref_m, err_msg=f"mask mismatch on calcalpha {suffix}"
                )
                err = _nrms(ref_v, got_v, ref_m)
                self.assertLess(err, 1e-3, f"calcalpha {suffix} nrms={err:.3e}")


if __name__ == "__main__":
    unittest.main()
