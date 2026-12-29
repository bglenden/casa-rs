# SPDX-License-Identifier: LGPL-3.0-or-later
"""Exercise spectral-window selection before conjugatevis publishes an MS."""

import numpy as np
import pytest

from casars import tasks
from _ms_fixtures import read_columns, trial_store


def test_conjugatevis_blank_ids_do_not_select_all_windows(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "conjugated.ms"
    with pytest.raises(RuntimeError, match="DATA_DESCRIPTION"):
        tasks.conjugatevis(vis=source, spwlist=[""], outputvis=str(output))
    assert not output.exists()

    # An empty scalar, like the default empty list, really does mean all windows.
    tasks.conjugatevis(vis=source, spwlist="", outputvis=str(output))
    data = read_columns(source, ("DATA",))["DATA"]
    np.testing.assert_array_equal(read_columns(output, ("DATA",))["DATA"], data.conj())
    marker = output / "original"
    marker.touch()
    with pytest.raises(RuntimeError, match="DATA_DESCRIPTION"):
        tasks.conjugatevis(vis=source, spwlist="  ", outputvis=str(output), overwrite=True)
    assert marker.is_file()
