# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check the original and derived noise values in width-one MSv2 copies."""

import numpy as np

from casars import tasks
from _ms_fixtures import opened, read_columns, trial_store


def test_forced_spectra_precede_scalar_weight_alignment(tmp_path):
    src = trial_store(tmp_path, "ms_trial.ms")
    with opened(src, writable=True) as tb:
        assert tb.putcell("WEIGHT", 0, np.array([3., 5., 7., 9.]))
        assert tb.putcell("SIGMA", 0, np.array([1., 0.5, 2., 0.25]))
        flags = tb.getcell("FLAG", 0)
        flags[1, 1:6:2] = [False, True, False]
        flags[3, 1:6:2] = [True, False, True]
        assert tb.putcell("FLAG", 0, flags)
    dst = tmp_path / "forced.ms"
    tasks.mstransform(
        vis=src, outputvis=dst, datacolumn="data", correlation="XY,YY",
        spw="0:1~5^2", usewtspectrum=True,
    )
    out = read_columns(dst, ("FLAG", "WEIGHT", "SIGMA", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"))
    # DATA scalar weights are inverse variances. The channel values expand
    # the original WEIGHT and SIGMA independently, including flagged cells.
    np.testing.assert_array_equal(out["WEIGHT"][:, 0], [4., 16.])
    np.testing.assert_array_equal(out["SIGMA"][:, 0], [0.5, 0.25])
    np.testing.assert_array_equal(out["FLAG"][..., 0], flags[[1, 3], 1:6:2])
    np.testing.assert_array_equal(out["WEIGHT_SPECTRUM"][..., 0], [[5.] * 3, [9.] * 3])
    np.testing.assert_array_equal(out["SIGMA_SPECTRUM"][..., 0], [[0.5] * 3, [0.25] * 3])


def test_scalar_weight_expansion_preserves_an_existing_sigma_spectrum(tmp_path):
    src = trial_store(tmp_path, "ms_trial.ms")
    with opened(src, writable=True) as tb:
        assert tb.addcols({"SIGMA_SPECTRUM": {"valueType": "float", "ndim": 2}})
        spectra = np.full((4, 8, tb.nrows()), 0.125, dtype=np.float32)
        spectra[0, :, 0] = np.arange(1, 9)
        assert tb.putcol("SIGMA_SPECTRUM", spectra)
        assert tb.putcell("WEIGHT", 0, np.full(4, 5.))
        assert tb.putcell("SIGMA", 0, np.full(4, 0.5))
    dst = tmp_path / "mixed.ms"
    tasks.mstransform(vis=src, outputvis=dst, datacolumn="data", usewtspectrum=True)
    out = read_columns(dst, ("WEIGHT", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"))
    np.testing.assert_array_equal(out["WEIGHT"][:, 0], 4.)
    np.testing.assert_array_equal(out["WEIGHT_SPECTRUM"][..., 0], 5.)
    np.testing.assert_array_equal(out["SIGMA_SPECTRUM"], spectra)
