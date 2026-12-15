# SPDX-License-Identifier: LGPL-3.0-or-later
"""Paired CASA 6.7.6.14 oracle parity tests for the `msuvbin` task."""

from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from pathlib import Path

import numpy as np
from casars.tasks import msuvbin
from casatasks import msuvbin as casa_msuvbin
from casatools import table as casa_table


class MsuvbinOracleTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="msuvbin_oracle_"))
        self.fixtures = Path(os.environ["CASA_RS_TESTDATA_ROOT"])
        src = self.fixtures / "unittest/msuvbinner/refim_point.ms"
        if not src.is_dir():
            src = self.fixtures / "measurementset/evla/evla_15A-397_spw1_7_scan_4_6.ms"
        self.src_ms = self.tmpdir / "input.ms"
        shutil.copytree(src, self.src_ms)
        self.fn = msuvbin

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def test_bin_explicit_grid_parity(self) -> None:
        ref_out = self.tmpdir / "ref_bin.ms"
        got_out = self.tmpdir / "got_bin.ms"
        kw = {
            "vis": str(self.src_ms),
            "field": "0",
            "spw": "",
            "phasecenter": "J2000 19:59:28.5 40d44m01.5",
            "imsize": [64, 64],
            "cell": "8arcsec",
            "ncorr": 1,
            "nchan": 4,
            "start": "975MHz",
            "width": "50MHz",
            "wproject": False,
            "mode": "bin",
        }
        casa_msuvbin(outputvis=str(ref_out), **kw)
        self.fn(outputvis=str(got_out), **kw)

        tb = casa_table()
        tb.open(str(ref_out))
        ref_data = tb.getcol("DATA")
        ref_flag = tb.getcol("FLAG")
        ref_uvw = tb.getcol("UVW")
        tb.done()

        tb.open(str(got_out))
        got_data = tb.getcol("DATA")
        got_flag = tb.getcol("FLAG")
        got_uvw = tb.getcol("UVW")
        tb.done()

        self.assertEqual(got_data.shape, ref_data.shape)
        self.assertEqual(got_flag.shape, ref_flag.shape)
        np.testing.assert_array_equal(got_flag, ref_flag)
        np.testing.assert_allclose(got_uvw, ref_uvw, rtol=1e-5, atol=1e-5)
        np.testing.assert_allclose(got_data, ref_data, rtol=1e-3, atol=1e-4)

    def test_bin_default_phasecenter_and_freq_parity(self) -> None:
        ref_out = self.tmpdir / "ref_def.ms"
        got_out = self.tmpdir / "got_def.ms"
        kw = {
            "vis": str(self.src_ms),
            "imsize": 32,
            "cell": "10arcsec",
            "ncorr": 1,
            "nchan": 2,
            "mode": "bin",
        }
        casa_msuvbin(outputvis=str(ref_out), **kw)
        self.fn(outputvis=str(got_out), **kw)

        tb = casa_table()
        tb.open(str(ref_out))
        ref_data = tb.getcol("DATA")
        ref_flag = tb.getcol("FLAG")
        tb.done()

        tb.open(str(got_out))
        got_data = tb.getcol("DATA")
        got_flag = tb.getcol("FLAG")
        tb.done()

        self.assertEqual(got_data.shape, ref_data.shape)
        np.testing.assert_array_equal(got_flag, ref_flag)
        np.testing.assert_allclose(got_data, ref_data, rtol=1e-3, atol=1e-4)

    def test_write_flags_back_and_flagbackup(self) -> None:
        ref_vis = self.tmpdir / "ref_in.ms"
        got_vis = self.tmpdir / "got_in.ms"
        shutil.copytree(self.src_ms, ref_vis)
        shutil.copytree(self.src_ms, got_vis)
        ref_grid = self.tmpdir / "ref_grid.ms"
        got_grid = self.tmpdir / "got_grid.ms"

        kw = {
            "phasecenter": "J2000 19:59:28.5 40d44m01.5",
            "imsize": 32,
            "cell": "10arcsec",
            "ncorr": 1,
            "nchan": 2,
            "start": "975MHz",
            "width": "100MHz",
        }
        casa_msuvbin(vis=str(ref_vis), outputvis=str(ref_grid), mode="bin", **kw)
        tb = casa_table()
        tb.open(str(ref_grid), nomodify=False)
        flg = tb.getcol("FLAG")
        flg[:, :, : min(5, flg.shape[2])] = True
        tb.putcol("FLAG", flg)
        tb.done()
        shutil.copytree(ref_grid, got_grid)

        casa_msuvbin(
            vis=str(ref_vis),
            outputvis=str(ref_grid),
            mode="write_flags_back",
            flagbackup=True,
            **kw,
        )
        self.fn(
            vis=str(got_vis),
            outputvis=str(got_grid),
            mode="write_flags_back",
            flagbackup=True,
            **kw,
        )

        tb.open(str(ref_vis))
        ref_in_flg = tb.getcol("FLAG")
        tb.done()
        tb.open(str(got_vis))
        got_in_flg = tb.getcol("FLAG")
        tb.done()
        np.testing.assert_array_equal(got_in_flg, ref_in_flg)
        self.assertTrue((self.tmpdir / "got_in.ms.flagversions").is_dir())


if __name__ == "__main__":
    unittest.main()
