"""Checks complementary to the unchanged CASA synthesisutils suite (#2752)."""

import os
from pathlib import Path

import numpy as np
import pytest
from casars import tools


@pytest.fixture
def data():
    path = os.environ.get("CASA_RS_TESTDATA_ROOT")
    if not path:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for synthesisutils fixtures")
    return Path(path) / "unittest/synthesisutils"


@pytest.mark.parametrize("target", ["TRACKFIELD", "external", "Uranus"])
def test_source_range_in_channel_units(data, target):
    reference = pytest.importorskip("casatools").synthesisutils()
    path = data / "alma_ephemobj_icrs.ms"
    if target == "external":
        target = str(path / "FIELD/EPHEM0_Uranus_57362.91000000.tab")
    query = {
        "msname": str(path),
        "freqframe": "SOURCE",
        "fieldid": 1,
        "getfreqrange": True,
        "spwselection": "2:251~652",
        "ephemtable": target,
    }
    result = tools.synthesisutils().advisechansel(**query)
    oracle = reference.advisechansel(**query)
    # The two endpoints come from different fields. Check both even if
    # upstream's exact equality to a historical value fails on the first.
    for key in ("freqstart", "freqend"):
        assert result[key]["unit"] == oracle[key]["unit"] == "Hz"
        delta_channels = (result[key]["value"] - oracle[key]["value"]) / 122070.3125
        assert abs(delta_channels) < 1e-8


def test_topocentric_channel_query_ignores_ephemeris(data):
    query = {
        "msname": str(data / "twhya.short.ms"),
        "fieldid": 2,
        "freqframe": "TOPO",
        "freqstart": "356.55897119140625GHz",
        "freqend": "358.2029418946312GHz",
        "freqstep": "122.070kHz",
        "ephemtable": "TRACKFIELD",
    }
    result = tools.synthesisutils().advisechansel(**query)
    np.testing.assert_array_equal(result["start"], [500, 0])
    np.testing.assert_array_equal(result["nchan"], [3340, 3840])
