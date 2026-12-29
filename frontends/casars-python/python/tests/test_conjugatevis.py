# SPDX-License-Identifier: LGPL-3.0-or-later
"""Exercise spectral-window selection before conjugatevis publishes an MS."""

import numpy as np
import pytest
from _ms_fixtures import prepare_multi_spw_stores, read_columns, trial_store
from casars import tasks


@pytest.mark.parametrize(
    ("spwlist", "match"),
    [
        ([""], "DATA_DESCRIPTION"),
        (["  "], "DATA_DESCRIPTION"),
        ("  ", "DATA_DESCRIPTION"),
        (["0", ""], "DATA_DESCRIPTION"),
        (["", "0"], "DATA_DESCRIPTION"),
        (["0", "  "], "DATA_DESCRIPTION"),
        ([0, ""], "DATA_DESCRIPTION"),
        (np.array("  "), "DATA_DESCRIPTION"),
        (np.array([""]), "DATA_DESCRIPTION"),
        ([np.array([], dtype=str)], "DATA_DESCRIPTION"),
        ("0, ", "invalid integer"),
        (" ,0", "invalid integer"),
    ],
)
def test_conjugatevis_invalid_blank_selectors_preserve_output(tmp_path, spwlist, match):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "conjugated.ms"
    with pytest.raises(RuntimeError, match=match):
        tasks.conjugatevis(vis=source, spwlist=spwlist, outputvis=str(output))
    assert not output.exists()

    # Seed an existing output MS and confirm overwrite=True leaves it intact.
    tasks.conjugatevis(vis=source, spwlist="", outputvis=str(output))
    marker = output / "original"
    marker.touch()
    with pytest.raises(RuntimeError, match=match):
        tasks.conjugatevis(
            vis=source, spwlist=spwlist, outputvis=str(output), overwrite=True
        )
    assert marker.is_file()


def test_conjugatevis_empty_and_numeric_spw_selectors(tmp_path, monkeypatch):
    source, _ = prepare_multi_spw_stores(tmp_path, monkeypatch)
    src = read_columns(source, ("DATA", "FLAG", "DATA_DESC_ID"))
    spw0 = src["DATA_DESC_ID"] == 0
    assert np.any(spw0) and np.any(~spw0)

    # Empty scalar, empty list, and default omitted list conjugate all windows.
    for index, kwargs in enumerate(({"spwlist": ""}, {"spwlist": []}, {})):
        output = tmp_path / f"all_{index}.ms"
        tasks.conjugatevis(vis=source, outputvis=str(output), **kwargs)
        out = read_columns(output, ("DATA", "FLAG"))
        np.testing.assert_array_equal(out["DATA"], src["DATA"].conj())
        np.testing.assert_array_equal(out["FLAG"], src["FLAG"])

    # Valid numeric selectors conjugate only the requested SPW.
    for index, spwlist in enumerate((0, [0], "0", ["0"])):
        output = tmp_path / f"spw0_{index}.ms"
        tasks.conjugatevis(vis=source, spwlist=spwlist, outputvis=str(output))
        out = read_columns(output, ("DATA", "FLAG"))
        expected = src["DATA"].copy()
        expected[:, :, spw0] = expected[:, :, spw0].conj()
        np.testing.assert_array_equal(out["DATA"], expected)
        np.testing.assert_array_equal(out["FLAG"], src["FLAG"])

    # SPW -1 selects no DDID rows and preserves DATA and FLAG unchanged.
    output_none = tmp_path / "none.ms"
    tasks.conjugatevis(vis=source, spwlist=[-1], outputvis=str(output_none))
    out_none = read_columns(output_none, ("DATA", "FLAG"))
    np.testing.assert_array_equal(out_none["DATA"], src["DATA"])
    np.testing.assert_array_equal(out_none["FLAG"], src["FLAG"])

    # Mixed invalid/valid selector refuses before overwriting existing output.
    marker = output_none / "original"
    marker.touch()
    with pytest.raises(RuntimeError, match="DATA_DESCRIPTION"):
        tasks.conjugatevis(
            vis=source, spwlist=["0", ""], outputvis=str(output_none), overwrite=True
        )
    assert marker.is_file()
