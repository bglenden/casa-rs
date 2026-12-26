# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check that file-only flagcmd plots preserve the caller's plotting session."""

import os
import subprocess
import sys

import pytest
from _ms_fixtures import trial_store


def test_flagcmd_plot_preserves_backend_and_open_figures(tmp_path):
    pytest.importorskip("matplotlib")
    trial_store(tmp_path, "ms_trial.ms")
    # Start pyplot on a non-Agg backend without switching the test runner's backend.
    code = """
import matplotlib.pyplot as plt
import pytest
from casars import tasks

caller = plt.figure()
commands = ["antenna='W08' reason='offline'", "antenna='W16' reason='online'"]
options = dict(vis="ms_trial.ms", inpmode="list", inpfile=commands, action="plot")
result = tasks.flagcmd(**options, plotfile="flags.png")
assert result["plotfiles"] == ["flags.png"]
with pytest.raises(ValueError, match="unsupported_format"):
    tasks.flagcmd(**options, plotfile="flags.unsupported_format")
assert plt.get_backend().lower() == "svg"
assert plt.get_fignums() == [caller.number]
assert plt.gcf() is caller
"""
    subprocess.run(
        [sys.executable, "-c", code],
        cwd=tmp_path,
        env={**os.environ, "MPLBACKEND": "svg"},
        check=True,
    )
    assert (tmp_path / "flags.png").read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
