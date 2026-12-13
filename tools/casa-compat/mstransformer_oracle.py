# SPDX-License-Identifier: LGPL-3.0-or-later
"""Paired CASA 6.7.6.14 oracle parity tests for the `mstransformer` tool."""

from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from pathlib import Path

import numpy as np
from casars.tools import mstransformer
from casatools import mstransformer as casa_mt
from casatools import table as casa_table


class MsTransformerOracleTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = Path(tempfile.mkdtemp(prefix="mt_oracle_"))
        self.fixtures = Path(os.environ["CASA_RS_TESTDATA_ROOT"])
        src = self.fixtures / "unittest/vishead/ngc5921.ms"
        self.src_ms = self.tmpdir / "ngc5921.ms"
        shutil.copytree(src, self.src_ms)
        self.mt_cls = mstransformer

    def tearDown(self) -> None:
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _run_mt(self, cls, pars: dict) -> None:
        mt = cls()
        try:
            self.assertTrue(mt.config(pars))
            self.assertTrue(mt.open())
            res = mt.run()
            self.assertIsNotNone(res)
        finally:
            mt.done()

    def test_selection_and_chanaverage_parity(self) -> None:
        ref_out = self.tmpdir / "ref_avg.ms"
        got_out = self.tmpdir / "got_avg.ms"
        base = {
            "inputms": str(self.src_ms),
            "field": "0",
            "spw": "0:4~59",
            "datacolumn": "DATA",
            "chanaverage": True,
            "chanbin": 4,
            "keepflags": True,
        }
        self._run_mt(casa_mt, {**base, "outputms": str(ref_out)})
        self._run_mt(self.mt_cls, {**base, "outputms": str(got_out)})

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
        np.testing.assert_array_equal(got_flag, ref_flag)
        np.testing.assert_allclose(got_uvw, ref_uvw, rtol=1e-6, atol=1e-6)
        np.testing.assert_allclose(got_data, ref_data, rtol=1e-4, atol=1e-5)

    def test_hanning_and_timeaverage_parity(self) -> None:
        ref_out = self.tmpdir / "ref_ht.ms"
        got_out = self.tmpdir / "got_ht.ms"
        base = {
            "inputms": str(self.src_ms),
            "datacolumn": "DATA",
            "hanning": True,
            "timeaverage": True,
            "timebin": "60s",
            "keepflags": True,
        }
        self._run_mt(casa_mt, {**base, "outputms": str(ref_out)})
        self._run_mt(self.mt_cls, {**base, "outputms": str(got_out)})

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
        np.testing.assert_allclose(got_data, ref_data, rtol=1e-4, atol=1e-5)

    def test_regridms_lsrk_parity(self) -> None:
        ref_out = self.tmpdir / "ref_regrid.ms"
        got_out = self.tmpdir / "got_regrid.ms"
        base = {
            "inputms": str(self.src_ms),
            "datacolumn": "DATA",
            "regridms": True,
            "mode": "channel",
            "nchan": 20,
            "start": "10",
            "width": "2",
            "outframe": "LSRK",
            "interpolation": "linear",
        }
        self._run_mt(casa_mt, {**base, "outputms": str(ref_out)})
        self._run_mt(self.mt_cls, {**base, "outputms": str(got_out)})

        tb = casa_table()
        tb.open(str(ref_out) + "/SPECTRAL_WINDOW")
        ref_freq = tb.getcol("CHAN_FREQ")
        tb.done()
        tb.open(str(got_out) + "/SPECTRAL_WINDOW")
        got_freq = tb.getcol("CHAN_FREQ")
        tb.done()
        np.testing.assert_allclose(got_freq, ref_freq, rtol=1e-6, atol=1.0)


if __name__ == "__main__":
    unittest.main()
