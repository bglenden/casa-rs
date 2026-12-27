# SPDX-License-Identifier: LGPL-3.0-or-later
"""Exercise TEC retrieval and site plotting using a local daily IONEX file."""

import datetime
import os
import subprocess
import sys
from unittest.mock import patch

import numpy as np
import pytest
from _ms_fixtures import opened, trial_store
from casars.tasks.private import tec_maps


@pytest.fixture
def local_ionex(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    header = """     1.0            IONOSPHERE MAPS     GNSS                IONEX VERSION / TYPE
     2                                                      MAPS IN FILE
    450.0 450.0   0.0                                       HGT1 / HGT2 / DHGT
     60.0 -60.0 -60.0                                       LAT1 / LAT2 / DLAT
   -180.0 180.0 180.0                                       LON1 / LON2 / DLON
    -1                                                      EXPONENT
                                                            END OF HEADER
"""
    lines = [header]
    for kind, offset in (("TEC", 100), ("RMS", 10)):
        for epoch in (1, 2):
            lines.append(f"{epoch:6}{'':54}START OF {kind} MAP\n")
            for lat in (60, 0, -60):
                lines.append(f"  {lat:6.1f}-180.0 180.0 180.0 450.0                        LAT/LON1/LON2/DLON/H\n")
                base = offset + 10 * (epoch - 1) + 60 - lat
                lines.append(f"{base:5}{base + 1:5}{base + 2:5}\n")
            lines.append(f"{epoch:6}{'':54}END OF {kind} MAP\n")
    (tmp_path / "igsg0580.15i").write_text("".join(lines))
    return "2015/02/27"


def test_get_igs_tec_keeps_tec_rms_and_axis_order(local_ionex):
    with patch("ftplib.FTP_TLS", side_effect=AssertionError("expected a local IONEX file")):
        maps = tec_maps.get_IGS_TEC(local_ionex)
    assert maps[:8] == (3, 3, -180, -60, 180, 60, 1440, 2)
    assert maps[9] == "IGS_Final_Product"
    data = maps[8]
    assert data.dtype == np.float64
    # The file runs north to south. Array latitude index 0 is southernmost.
    kind, lon, lat, time = np.indices((2, 3, 3, 2))
    expected = np.where(kind, 1, 10) + lon / 10 + 6 * (2 - lat) + time
    np.testing.assert_allclose(data, expected, rtol=1e-7)


def test_tec_site_plot_preserves_pyplot_session(local_ionex, tmp_path):
    pytest.importorskip("matplotlib")
    source = trial_store(tmp_path, "ms_trial.ms")
    date = datetime.datetime.strptime(local_ionex, "%Y/%m/%d").date()
    midnight = (date - datetime.date(1858, 11, 17)).days * 86400.0
    with opened(source / "OBSERVATION", writable=True) as obs:
        assert obs.putcell("TIME_RANGE", 0, midnight + np.array([8, 12]) * 3600)

    code = """
from unittest.mock import patch
import matplotlib.pyplot as plt
from casars.tasks.private import tec_maps

caller = plt.figure()
with patch("ftplib.FTP_TLS", side_effect=AssertionError("expected a local IONEX file")):
    _, _, plotfile = tec_maps.create(vis="ms_trial.ms", doplot=True)
assert plotfile == "ms_trial.ms.IGS_TEC_at_site.png"
assert plt.get_backend().lower() == "svg"
assert plt.get_fignums() == [caller.number]
assert plt.gcf() is caller
"""
    subprocess.run(
        [sys.executable, "-c", code],
        env={**os.environ, "MPLBACKEND": "svg"},
        check=True,
    )
    assert (tmp_path / "ms_trial.ms.IGS_TEC_at_site.png").read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
