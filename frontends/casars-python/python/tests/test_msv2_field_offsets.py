# SPDX-License-Identifier: LGPL-3.0-or-later
"""Variable offsets on moving MSv2 FIELD directions."""

import numpy as np
import pytest
from _ms_fixtures import opened, trial_store
from casars import tools


@pytest.fixture
def moving_field(tmp_path):
    ms = trial_store(tmp_path, "ms_trial.ms")
    origin = 4.8e9
    with opened(ms / "FIELD", writable=True) as field:
        assert field.putcell("TIME", 0, origin)
        assert field.putcell("NUM_POLY", 0, 1)
        assert field.putcell("PHASE_DIR", 0, np.array([[0.55, 1.3e-5], [0.28, -2.1e-6]]))
    epoch = {"type": "epoch", "refer": "UTC", "m0": {"value": origin + 10, "unit": "s"}}
    return ms, epoch


@pytest.mark.parametrize("per_element", [False, True])
def test_moving_field_direction_offset(moving_field, per_element):
    casatools = pytest.importorskip("casatools")
    assert casatools.version_string().replace("-", ".") == "6.7.6.14"
    ms, epoch = moving_field
    with opened(ms / "FIELD", writable=True) as field:
        assert field.addcols({"OFF_DIR": {"valueType": "double", "ndim": 2}})
        assert field.putcolkeyword("OFF_DIR", "MEASINFO", {"type": "direction", "Ref": "B1950"})
        assert field.putcolkeyword("OFF_DIR", "QuantumUnits", ["rad", "rad"])
        offsets = np.array([[0.4, 0.5], [0.2, 0.1]])
        assert field.putcell("OFF_DIR", 0, offsets if per_element else offsets[:, :1])
        assert field.putcolkeyword("PHASE_DIR", "MEASINFO", {
            "type": "direction", "Ref": "J2000", "RefOffCol": "OFF_DIR",
            "RefOffvarPerArr": per_element,
        })

    for module in (casatools, tools):
        metadata = module.msmetadata()
        assert metadata.open(str(ms))
        try:
            phase = metadata.phasecenter(0, epoch)
            assert phase["refer"] == "J2000"
            assert phase["offset"]["refer"] == "B1950"
            for axis, expected in enumerate((0.55013, 0.279979)):
                assert phase[f"m{axis}"]["value"] == pytest.approx(expected, abs=2e-12)
                assert phase["offset"][f"m{axis}"]["value"] == pytest.approx(offsets[axis, 0], abs=2e-15)
        finally:
            assert metadata.done()


def test_moving_field_checks_reference_of_each_used_coefficient(moving_field):
    ms, epoch = moving_field
    with opened(ms / "FIELD", writable=True) as field:
        assert field.addcols({"PHASE_REF": {"valueType": "int", "ndim": 1}})
        assert field.putcell("PHASE_REF", 0, np.array([17, 99], dtype=np.int32))
        assert field.putcolkeyword("PHASE_DIR", "MEASINFO", {
            "type": "direction", "VarRefCol": "PHASE_REF",
            "TabRefTypes": ["J2000"], "TabRefCodes": np.array([17], dtype=np.uint32),
        })

    metadata = tools.msmetadata()
    assert metadata.open(str(ms))
    try:
        assert metadata.phasecenter(0)["refer"] == "J2000"
        with pytest.raises(RuntimeError, match="Invalid measure reference in PHASE_REF row 0"):
            metadata.phasecenter(0, epoch)
    finally:
        assert metadata.done()
