# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check per-field channel and direction records through the public MS tasks."""

import numpy as np
import pytest
from _ms_fixtures import opened, read_columns, trial_store
from casars import tasks


@pytest.mark.parametrize("chan", [0, np.int64(1), ["1"], [], np.array("1"), True])
def test_uvcontsub_requires_text_in_nested_channel_selection(tmp_path, chan):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "residual.ms"

    with pytest.raises(RuntimeError, match="fitspec.*chan.*string"):
        tasks.uvcontsub(
            vis=source,
            outputvis=output,
            fitspec={"0": {"0": {"chan": chan, "fitorder": 0}}},
        )
    assert not output.exists()


def test_uvcontsub_nested_channel_mask_and_order(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "residual.ms"
    with opened(source, writable=True) as table:
        corr, chan, row = np.indices(table.getcol("DATA").shape)
        continuum = 10 + 5 * corr + row + (1 + 2j) * chan - 3j * corr
        # Hold out the spectral line. An outlier inside the fit mask is flagged.
        flags = (chan == 1) & (corr == 1) & (row % 3 == 0)
        residual = (chan == 5) * (10 - 12j) + flags * 100j
        assert table.putcol("DATA", continuum + residual)
        assert table.putcol("FLAG", flags)

    tasks.uvcontsub(
        vis=source,
        outputvis=output,
        fitspec={"0": {"0": {"chan": "0~4;6~7", "fitorder": 1}}},
        writemodel=True,
    )

    result = read_columns(output, ["MODEL_DATA", "DATA", "FLAG"])
    np.testing.assert_array_equal(result["MODEL_DATA"], continuum)
    np.testing.assert_array_equal(result["DATA"], residual)
    np.testing.assert_array_equal(result["FLAG"], flags)


CENTER = "J2000 19h53m50 40d06m00"


@pytest.mark.parametrize(
    ("centers", "message"),
    [
        ({"0": [CENTER]}, "phasecenter.*string"),
        ({"0": CENTER, "00": "J2000 19h53m51 40d06m00"}, "Field 0 is given multiple times"),
    ],
)
def test_phaseshift_refuses_invalid_field_entries(tmp_path, centers, message):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "shifted.ms"

    with pytest.raises(RuntimeError, match=message):
        tasks.phaseshift(vis=source, outputvis=output, datacolumn="data", phasecenter=centers)
    assert not output.exists()


def test_phaseshift_accepts_unambiguous_field_alias(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "shifted.ms"

    tasks.phaseshift(vis=source, outputvis=output, datacolumn="data", phasecenter={"00": CENTER})

    direction = read_columns(output / "FIELD", ["PHASE_DIR"])["PHASE_DIR"]
    ra = 15 * (19 + 53 / 60 + 50 / 3600) - 360
    np.testing.assert_allclose(direction[:, 0, 0], np.deg2rad([ra, 40.1]), rtol=0, atol=1e-12)
    # CASA 6.7.6.14 on ms_trial.ms, first XX channel of the first row.
    with opened(output) as table:
        assert table.getcell("DATA", 0)[0, 0] == pytest.approx(-1.32661986 + 0.03488138j, abs=1e-6)


@pytest.mark.parametrize(
    "fitspec",
    [
        [],
        0,
        0.0,
        [0],
        ["0"],
        np.int64(0),
        np.float64(0.0),
        np.bool_(False),
        np.array("0"),
        np.array(["0"]),
        np.array([], dtype=str),
        np.array([["0"]]),
        True,
        False,
    ],
)
def test_uvcontsub_rejects_non_text_top_level_fitspec(tmp_path, fitspec):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "residual.ms"

    with pytest.raises(
        AssertionError,
        match=r"\{'fitspec': \['must be of cStr type', 'must be of cDict type'\]\}",
    ):
        tasks.uvcontsub(vis=source, outputvis=output, fitspec=fitspec)
    assert not output.exists()


@pytest.mark.parametrize(
    "phasecenter",
    [
        [],
        0,
        0.0,
        [CENTER],
        np.int64(0),
        np.float64(0.0),
        np.bool_(False),
        np.array(CENTER),
        np.array([CENTER]),
        np.array([CENTER, CENTER]),
        np.array([], dtype=str),
        np.array([[CENTER]]),
        True,
        False,
    ],
)
def test_phaseshift_rejects_non_text_top_level_phasecenter(tmp_path, phasecenter):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "shifted.ms"

    with pytest.raises(
        AssertionError,
        match=r"\{'phasecenter': \['must be of cStr type', 'must be of cDict type'\]\}",
    ):
        tasks.phaseshift(vis=source, outputvis=output, datacolumn="data", phasecenter=phasecenter)
    assert not output.exists()


def test_wave2_selector_null_precedence_and_numpy_str(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    missing = tmp_path / "no_such.ms"
    output = tmp_path / "out.ms"

    with pytest.raises(AssertionError, match="does not exist"):
        tasks.uvcontsub(vis=missing, outputvis=output, fitspec=[])
    with pytest.raises(AssertionError, match="does not exist"):
        tasks.phaseshift(vis=missing, outputvis=output, datacolumn="data", phasecenter=[])

    for bad_out in ("", source):
        with pytest.raises(AssertionError, match="'fitspec'"):
            tasks.uvcontsub(vis=source, outputvis=bad_out, fitspec=[])
        with pytest.raises(AssertionError, match="'phasecenter'"):
            tasks.phaseshift(vis=source, outputvis=bad_out, datacolumn="data", phasecenter=[])

    with pytest.raises(AssertionError, match="'fitspec': \\['null value not allowed'"):
        tasks.uvcontsub(vis=source, outputvis=output, fitspec=None)
    with pytest.raises(AssertionError, match="'phasecenter': \\['null value not allowed'"):
        tasks.phaseshift(vis=source, outputvis=output, datacolumn="data", phasecenter=None)
    with pytest.raises(ValueError, match="phasecenter parameter must be specified"):
        tasks.phaseshift(vis=source, outputvis=output, datacolumn="data", phasecenter="")

    uv_out = tmp_path / "uv_np.ms"
    tasks.uvcontsub(vis=source, outputvis=uv_out, fitspec=np.str_("0"))
    assert uv_out.exists()

    ps_out = tmp_path / "ps_np.ms"
    tasks.phaseshift(vis=source, outputvis=ps_out, datacolumn="data", phasecenter=np.str_(CENTER))
    assert ps_out.exists()

