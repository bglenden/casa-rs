"""Independent CASA 6.7.6.14 geometry-tool acceptance."""
import json
import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest

from casars.tools import measures

ORACLE = json.loads(
    (Path(__file__).with_name("data") / "casa_measures_geometry.json").read_text()
)
CASES = ORACLE["cases"]
COMPONENTS = ("m0", "m1", "m2")


def arguments(value):
    if isinstance(value, dict):
        if set(value) == {"__python_bytes__"}:
            return bytes(value["__python_bytes__"])
        return {key: arguments(item) for key, item in value.items()}
    if isinstance(value, list):
        return [arguments(item) for item in value]
    return value


def assert_close(actual, expected):
    np.testing.assert_allclose(actual, expected, rtol=2e-11, atol=2e-7, equal_nan=True)


def cartesian(record):
    lon, lat, radius = [np.asarray(record[key]["value"]) for key in COMPONENTS]
    return np.array([
        radius * np.cos(lat) * np.cos(lon),
        radius * np.cos(lat) * np.sin(lon),
        radius * np.sin(lat),
    ])


def compare(actual, expected):
    if isinstance(expected, dict):
        assert actual.keys() == expected.keys()
        kind = expected.get("type")
        if kind in ("baseline", "uvw", "earthmagnetic") and all(
            key in expected for key in COMPONENTS
        ):
            for key in COMPONENTS:
                assert actual[key].keys() == expected[key].keys()
                assert actual[key]["unit"] == expected[key]["unit"]
                assert np.shape(actual[key]["value"]) == np.shape(expected[key]["value"])
            if kind == "earthmagnetic":
                values = np.array([expected[key]["value"] for key in COMPONENTS])
                result = np.array([actual[key]["value"] for key in COMPONENTS])
                tolerance = 2e-11 * np.max(np.abs(values), initial=0.0)
                np.testing.assert_allclose(result, values, rtol=2e-11, atol=tolerance)
            else:
                # A zero-length vector has undefined spherical angles.
                assert_close(cartesian(actual), cartesian(expected))
            for name, value in expected.items():
                if name not in COMPONENTS:
                    compare(actual[name], value)
        else:
            for name, value in expected.items():
                compare(actual[name], value)
    elif isinstance(expected, (list, tuple)):
        assert len(actual) == len(expected)
        for left, right in zip(actual, expected):
            compare(left, right)
    elif isinstance(expected, bool):
        assert actual is expected
    elif isinstance(expected, (int, float)):
        assert_close(actual, expected)
    else:
        assert actual == expected


@pytest.fixture(scope="module")
def snapshot(tmp_path_factory):
    # Earth orientation affects the strict position-to-baseline comparison.
    # Match the reference epoch, ephemerides and EOP tables on every host.
    provenance_name = ".casa-rs-measures-provenance.json"
    if configured := os.environ.get("CASA_RS_MEASURESPATH"):
        configured = Path(configured)
        provenance = configured / provenance_name
        if provenance.is_file() and json.loads(provenance.read_text()) == ORACLE["measures_snapshot"]:
            return configured
    repo = Path(__file__).resolve().parents[4]
    root = tmp_path_factory.mktemp("geometry-measures") / "snapshot"
    subprocess.run(
        [sys.executable, str(repo / "scripts/install-measures-snapshot.py"), str(root)],
        check=True,
    )
    assert json.loads((root / provenance_name).read_text()) == ORACLE["measures_snapshot"], (
        "regenerate the fixture for the bundled measures snapshot"
    )
    return root


@pytest.mark.parametrize("case", CASES, ids=lambda case: case["name"])
def test_geometry_matches_independent_casa(case, snapshot, monkeypatch):
    monkeypatch.setenv("CASA_RS_MEASURESPATH", str(snapshot))
    tool = measures()
    try:
        tool.done()
        for frame in case.get("frame", []):
            assert tool.doframe(arguments(frame))
        operation = getattr(tool, case["method"])
        args = arguments(case["args"])
        kwargs = arguments(case["kwargs"])
        if "error" in case:
            error_types = {
                "TypeError": TypeError,
                "RuntimeError": RuntimeError,
                "ValueError": ValueError,
            }
            with pytest.raises(error_types[case["error"]["type"]]) as error:
                operation(*args, **kwargs)
            assert str(error.value) == case["error"]["message"]
        else:
            actual = operation(*args, **kwargs)
            assert type(actual).__name__ == case["python_type"]
            compare(actual, case.get("native_result", case["result"]))
    finally:
        tool.done()


@pytest.mark.parametrize("kind", ["position", "baseline", "uvw"])
@pytest.mark.parametrize("size", [1, 4])
def test_vector_constructor_keeps_rows_and_units(kind, size):
    x = np.array([6.25, -3.5, 8.0, 1.5])[::-1][:size]
    y = np.array([4.0, -5.0, 2.5, -7.0])[:size]
    z = np.array([200.0, 350.0, -100.0, -25.0])[:size]
    tool = measures()
    try:
        record = getattr(tool, kind)(
            "ITRF",
            {"unit": "km", "value": x},
            {"unit": "m", "value": y},
            {"unit": "cm", "value": z},
        )
    finally:
        tool.done()

    assert record["type"] == kind
    assert record["refer"] == "ITRF"
    assert [record[k]["unit"] for k in COMPONENTS] == ["rad", "rad", "m"]
    expected = np.array([x * 1000, y, z / 100])
    # A single row returns scalar components, even for array inputs.
    if size == 1:
        expected = expected[:, 0]
    np.testing.assert_allclose(cartesian(record), expected, rtol=1e-12, atol=1e-11)


def test_expand_position_pairs_keep_columns_aligned():
    # Include a repeated antenna and both orientations of a polar baseline.
    points = np.array([
        [0.001, 2.0, 3.0],
        [0.004, 6.0, 3.0],
        [0.001, 2.0, -3.0],
        [0.001, 2.0, 3.0],
    ])
    positions = {
        "type": "position",
        "refer": "ITRF",
        "m0": {"unit": "km", "value": points[:, 0]},
        "m1": {"unit": "m", "value": points[:, 1]},
        "m2": {"unit": "m", "value": points[:, 2]},
    }
    tool = measures()
    try:
        record, xyz = tool.expand(positions)
    finally:
        tool.done()

    expected = np.array([
        [3, 4, 0],
        [0, 0, -6],
        [0, 0, 0],
        [-3, -4, -6],
        [-3, -4, 0],
        [0, 0, 6],
    ])
    assert record["type"] == "position"
    assert record["refer"] == "ITRF"
    assert xyz["unit"] == "m"
    np.testing.assert_array_equal(xyz["value"], expected.ravel())
    np.testing.assert_allclose(cartesian(record).T, expected, rtol=1e-14, atol=1e-14)
    assert record["m0"]["value"][2] == record["m1"]["value"][2] == 0


def test_touvw_keeps_projected_baselines_and_rates_aligned():
    # At RA = Dec = 0, (u, v, w) = (y, z, x) in J2000.
    points = np.array([[3., 4., 5.], [-8., 7., -6.], [0., 0., 0.]])
    source = {
        "type": "baseline",
        "refer": "J2000",
        **{key: {"unit": "m", "value": points[:, i]} for i, key in enumerate(COMPONENTS)},
    }
    tool = measures()
    try:
        assert tool.doframe(tool.direction("J2000", "0deg", "0deg"))
        record, xyz, dot = tool.touvw(source)
    finally:
        tool.done()

    expected = np.array([[4., 5., 3.], [7., -6., -8.], [0., 0., 0.]])
    assert record["type"] == "uvw"
    assert record["refer"] == "J2000"
    np.testing.assert_allclose(cartesian(record).T, expected, atol=1e-14, rtol=1e-14)
    np.testing.assert_array_equal(xyz["value"], expected.ravel())
    rate = 2 * np.pi / (86400 * 1.002737909350795)
    speeds = np.array([[3., 0., -4.], [-8., 0., -7.], [0., 0., 0.]])
    np.testing.assert_allclose(dot["value"], speeds.ravel() * rate, atol=0, rtol=1e-14)
