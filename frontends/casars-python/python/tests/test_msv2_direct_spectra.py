# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check the original and derived noise values in width-one MSv2 copies."""

import numpy as np
import pytest

from _ms_fixtures import opened, read_columns, trial_store
from casars import tasks


@pytest.mark.parametrize(
    "empty", [(), ("WEIGHT_SPECTRUM",), ("WEIGHT_SPECTRUM", "SIGMA_SPECTRUM")]
)
def test_forced_spectra_precede_scalar_weight_alignment(tmp_path, empty):
    src = trial_store(tmp_path, "ms_trial.ms")
    with opened(src, writable=True) as tb:
        for name in empty:
            assert tb.addcols({name: {"valueType": "float", "ndim": 2}})
            assert not any(tb.iscelldefined(name, row) for row in range(tb.nrows()))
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


@pytest.mark.parametrize("empty_weight", [False, True])
def test_scalar_weight_expansion_preserves_an_existing_sigma_spectrum(tmp_path, empty_weight):
    src = trial_store(tmp_path, "ms_trial.ms")
    with opened(src, writable=True) as tb:
        if empty_weight:
            assert tb.addcols({"WEIGHT_SPECTRUM": {"valueType": "float", "ndim": 2}})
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


def test_forced_weights_keep_a_populated_final_integration(tmp_path):
    src = trial_store(tmp_path, "ms_trial.ms")
    # A different data description puts the populated rows in a later strip.
    for subtable in ("SPECTRAL_WINDOW", "DATA_DESCRIPTION"):
        path = str(src / subtable)
        with opened(path, writable=True) as tb:
            assert tb.copyrows(path, startrowin=0, startrowout=1, nrow=1)
            if subtable == "DATA_DESCRIPTION":
                assert tb.putcell("SPECTRAL_WINDOW_ID", 1, 1)
    with opened(src, writable=True) as tb:
        assert tb.addcols({"WEIGHT_SPECTRUM": {"valueType": "float", "ndim": 2}})
        last = tb.nrows() - 10
        assert tb.putcol("DATA_DESC_ID", np.ones(10, dtype=np.int32), startrow=last, nrow=10)
        values = np.full((4, 8, 10), 23., dtype=np.float32)
        assert tb.putcol("WEIGHT_SPECTRUM", values, startrow=last, nrow=10)
        assert not tb.iscelldefined("WEIGHT_SPECTRUM", 0)
    dst = tmp_path / "late.ms"
    tasks.mstransform(vis=src, outputvis=dst, datacolumn="data", usewtspectrum=True)
    out = read_columns(dst, ("WEIGHT_SPECTRUM",))
    np.testing.assert_array_equal(out["WEIGHT_SPECTRUM"][..., last:], values)
