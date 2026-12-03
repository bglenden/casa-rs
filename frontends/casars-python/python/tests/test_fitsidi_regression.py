# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check FITS-IDI decoding against CASA and the planted wire values."""

from contextlib import closing
from pathlib import Path
import sys
import tarfile

import numpy as np
import pytest

from casars import tools


@pytest.fixture(scope="module")
def fitsidi_reference(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-fitsidi")
    fixture = Path(__file__).parent / "data/casa_fitsidi.tar.xz"
    with tarfile.open(fixture) as archive:
        options = {"filter": "data"} if sys.version_info >= (3, 12) else {}
        archive.extractall(root, **options)
    return root


def read(output, group, column):
    path = output if group == "main" else output / group
    with closing(tools.table()) as table:
        assert table.open(str(path))
        return table.getcol(column)


@pytest.mark.parametrize("case", ["interval", "inferred", "auxiliary"])
def test_fitsidi_decodes_visibility_channels_and_ancillary_data(tmp_path, fitsidi_reference, case):
    output = tmp_path / "imported.ms"
    with closing(tools.ms()) as reader:
        assert reader.fromfitsidi(str(output), str(fitsidi_reference / f"{case}.fits"))
        assert reader.nrow() == 8
    inferred = {"main.INTERVAL", "main.EXPOSURE", "main.TIME_CENTROID", "main.WEIGHT",
                "main.WEIGHT_SPECTRUM", "main.SIGMA", "main.SIGMA_SPECTRUM"}
    with np.load(fitsidi_reference / f"{case}.npz") as reference:
        for key in reference.files:
            if case == "inferred" and key in inferred:
                # Infer exposure from the supplied row times instead of using CASA's 1 s default.
                continue
            if key == "WEATHER.H2O":
                # CASA duplicates the electron value into H2O. Verify the wire value below.
                continue
            group, column = key.split(".")
            np.testing.assert_array_equal(read(output, group, column), reference[key], err_msg=key)

    data = read(output, "main", "DATA")
    assert data.shape == (1, 2, 8)
    planted = np.array([3. + 2.j, 5. + 7.j])
    np.testing.assert_array_equal(data[0], np.broadcast_to(planted[:, None], (2, 8)))
    weights = read(output, "main", "WEIGHT_SPECTRUM")
    intervals = read(output, "main", "INTERVAL")
    # The FITS bandwidth is 250 kHz, with a factor of two for these cross correlations.
    expected_weights = np.array([[1.], [9.]]) * (2. * 250_000 * intervals)
    np.testing.assert_array_equal(weights[0], expected_weights)
    sigmas = read(output, "main", "SIGMA_SPECTRUM")
    np.testing.assert_allclose(sigmas[0], 1. / np.sqrt(expected_weights), rtol=2e-7)
    np.testing.assert_array_equal(read(output, "main", "WEIGHT"), weights[:, 0])
    np.testing.assert_array_equal(read(output, "main", "SIGMA"), sigmas[:, 1])
    np.testing.assert_array_equal(read(output, "POLARIZATION", "CORR_TYPE"), [[9]])
    if case == "inferred":
        np.testing.assert_allclose(intervals, 4., rtol=0, atol=1e-5)
        np.testing.assert_array_equal(read(output, "main", "EXPOSURE"), intervals)
        time = read(output, "main", "TIME")
        np.testing.assert_array_equal(read(output, "main", "TIME_CENTROID"), time + intervals / 2)
    if case == "auxiliary":
        np.testing.assert_array_equal(read(output, "PHASE_CAL", "TONE_FREQUENCY")[..., 0],
                                      [[100, 101], [200, 201]])
        np.testing.assert_allclose(read(output, "PHASE_CAL", "CABLE_CAL"), 1e-6,
                                   rtol=0, atol=1e-12)
        # The fixture encodes Celsius and degrees. MeasurementSets store Kelvin and radians.
        weather_wire_values = {
            "DEW_POINT": 7. + 273.15,
            "TEMPERATURE": 13. + 273.15,
            "PRESSURE": 1013.,
            "WIND_SPEED": 4.,
            "WIND_DIRECTION": np.pi / 2,
            "H2O": 1.25,
            "IONOS_ELECTRON": 2.5,
        }
        for column, expected in weather_wire_values.items():
            np.testing.assert_array_equal(read(output, "WEATHER", column),
                                          np.array([expected], dtype=np.float32), err_msg=column)
        command = read(output, "FLAG_CMD", "COMMAND")[-1]
        assert command.startswith("spw='") and command.endswith("'")
        with closing(tools.ms()) as selector:
            channel = selector.msseltoindex(vis=str(output), spw=command[5:-1])["channel"]
        np.testing.assert_array_equal(channel, [[window, 1, 1, 1] for window in range(4)])
