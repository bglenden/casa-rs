# SPDX-License-Identifier: LGPL-3.0-or-later
"""The installed flag summary counts acquired cells in both observation formats."""

import hashlib

import numpy as np
import pytest

from casars import tasks
from casars.tools import table

from test_msexplore_formats import trial_store


def digests(root):
    return {
        path.relative_to(root): hashlib.sha256(path.read_bytes()).digest()
        for path in root.rglob("*")
        if path.is_file()
    }


def test_flagdata_summary_counts_stored_flags_in_both_formats(tmp_path):
    native = trial_store(tmp_path, "ms_trial.ms")
    reader = table()
    assert reader.open(str(native), nomodify=False)
    assert reader.nrows() == 120
    flags = np.zeros_like(reader.getcell("FLAG", 0))
    assert flags.shape == (4, 8)
    for row in range(reader.nrows()):
        flags[:] = False
        if row == 0:
            flags[0, 0] = True
        if row == 1:
            flags[3, 1] = True
        assert reader.putcell("FLAG", row, flags)
        assert reader.putcell("FLAG_ROW", row, False)
    reader.close()

    msv4 = tmp_path / "summary.ps.zarr"
    converted = tasks.msconvert(vis=native, outputvis=msv4)
    assert converted.successful, converted.describe()
    before = digests(msv4)
    keys = ["antenna", "array", "correlation", "field", "flagged", "name",
            "observation", "scan", "spw", "spw:channel", "spw:correlation", "total", "type"]
    for source, array in ((native, "0"), (msv4, "-1")):
        args = dict(vis=str(source), mode="summary")
        plain = tasks.flagdata(**args)
        assert plain["flagged"] == 2 and plain["total"] == 3840
        assert "spw:channel" not in plain and "spw:correlation" not in plain
        detail = tasks.flagdata(**args, spwchan=True, spwcorr=True, name="preflight")
        assert list(detail) == keys
        assert detail["name"] == "preflight"
        assert detail["array"] == {array: {"flagged": 2, "total": 3840}}
        assert detail["spw:channel"] == {
            f"0:{channel}": {"flagged": int(channel < 2), "total": 480}
            for channel in range(8)
        }
        assert detail["spw:correlation"] == {
            f"0:{product}": {"flagged": int(product in {"XX", "YY"}), "total": 960}
            for product in ("XX", "XY", "YX", "YY")
        }
        assert not source.with_name(source.name + ".flagversions").exists()

    selected = dict(vis=str(msv4), mode="summary", scan="1")
    with pytest.raises(ValueError, match="unselected observation"):
        tasks.flagdata(**selected)
    with pytest.raises(tasks.TaskParameterError, match="unselected observation") as refusal:
        tasks.run("flagdata", **selected)
    assert refusal.value.completion.parameter == "vis"
    assert digests(msv4) == before
