"""Partition tests using the CASA oracle and independent grid/coverage checks."""

import os
from pathlib import Path

import numpy as np
import pytest
from casars import tools


@pytest.fixture
def ms():
    root = os.environ.get("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for ngc5921.ms")
    return str(Path(root) / "unittest/vishead/ngc5921.ms")


def grid(casa):
    cs = casa.coordsys()
    cs.newcoordsys(direction=True, spectral=True, stokes="I")
    try:
        return {"coordsys": cs.torecord()}
    finally:
        cs.done()


@pytest.mark.parametrize("step", [1e3, -1e3])
def test_image_grid(step):
    su = tools.synthesisutils()
    field = {"imagename": "cube", "nchan": 7, "start": "1.42GHz", "width": f"{step}Hz"}
    parts = su.cubeimagepartition({"0": field}, 3)
    assert [part["0"]["nchan"] for part in parts.values()] == [3, 2, 2]
    result = []
    for i, part in enumerate(parts.values()):
        image = part["0"]
        assert image["imagename"] == f"cube.n{i}"
        first = float(image["start"].removesuffix("Hz"))
        result.extend(first + step * np.arange(image["nchan"]))
    np.testing.assert_allclose(result, 1.42e9 + step * np.arange(7), rtol=0, atol=1e-6)
    assert field["nchan"] == 7


@pytest.mark.parametrize(
    "field",
    [
        {},
        {"start": "1GHz"},
        {"start": "1GHz", "width": "0Hz"},
        {"start": "1GHz", "width": "2s"},
    ],
)
def test_missing_grid(field):
    with pytest.raises(RuntimeError):
        tools.synthesisutils().cubeimagepartition(
            {"0": {"imagename": "x", "nchan": 7, **field}}, 3
        )


@pytest.mark.parametrize("step", [1e3, -1e3])
def test_coordinate_parts(step):
    casa = pytest.importorskip("casatools")
    cs = grid(casa)
    cs["coordsys"]["spectral2"]["wcs"]["cdelt"] = step
    expected = casa.synthesisutils().cubedataimagepartition({}, cs, 3, 7)
    actual = tools.synthesisutils().cubedataimagepartition({}, cs, 3, 7)
    fields = tools.synthesisutils().cubeimagepartition(
        {"0": {"imagename": "cube", "nchan": 7, "csys": cs}}, 3
    )
    frequencies = []
    for key, part in actual.items():
        assert expected[key]["nchan"] == part["nchan"] == fields[key]["0"]["nchan"]
        wcs = part["coordsys"]["spectral2"]["wcs"]
        assert expected[key]["coordsys"]["spectral2"]["wcs"] == wcs
        assert fields[key]["0"]["csys"]["coordsys"]["spectral2"]["wcs"] == wcs
        frequencies.extend(
            wcs["crval"] + (np.arange(part["nchan"]) - wcs["crpix"]) * wcs["cdelt"]
        )
    np.testing.assert_array_equal(frequencies, 1415000000.0 + step * np.arange(7))


def test_continuum(ms):
    casa = pytest.importorskip("casatools")
    ref = casa.synthesisutils()
    su = tools.synthesisutils()
    sel = {"ms0": su.checkselectionparams({"msname": ms})}
    assert su.contdatapartition(sel, 3) == ref.contdatapartition(sel, 3)
    sel["ms0"]["field"] = "1"
    parts = su.contdatapartition(sel, 3)
    table = casa.table()
    table.open(ms)
    try:
        expected = np.flatnonzero(table.getcol("FIELD_ID") == 1)
        rows = []
        for part in parts.values():
            expr = part["ms0"]["taql"]
            subset = table.query(f"FIELD_ID == 1 && ({expr})", style="glish")
            rows.extend(subset.rownumbers())
            subset.done()
        np.testing.assert_array_equal(rows, expected)
    finally:
        table.done()


@pytest.mark.parametrize("spw", ["*", "0:20~45"])
def test_cube_data(ms, spw):
    casa = pytest.importorskip("casatools")
    su = tools.synthesisutils()
    sel = {"ms0": su.checkselectionparams({"msname": ms, "field": "0", "spw": spw})}
    args = (sel, 3, "1412.65MHz", "1414.2MHz", "LSRK")
    assert su.cubedatapartition(*args) == casa.synthesisutils().cubedatapartition(*args)


def test_empty_intersections(ms):
    su = tools.synthesisutils()
    sel = {"ms0": su.checkselectionparams({"msname": ms, "field": "0", "spw": "0:2~4"})}
    actual = su.cubedatapartition(sel, 3, "1412.65MHz", "1414.2MHz", "LSRK")
    assert [p["ms0"]["spw"] for p in actual.values()] == ["0:2~4", "-1", "-1"]


def test_partition_shape_roundtrip():
    casa = pytest.importorskip("casatools")
    su = tools.synthesisutils()
    field = su.checkimageparams({"imagename": "cube", "specmode": "cube", "nchan": 7})
    field.update(csys=grid(casa), imshape=[16, 16, 1, 7])
    parts = su.cubeimagepartition({"0": field}, 3)
    for part, n in zip(parts.values(), [3, 2, 2], strict=True):
        assert su.updateimpars(part["0"])["nchan"] == n
        assert part["0"]["imshape"][3] == n
    with pytest.raises(RuntimeError):
        su.cubeimagepartition({"0": dict(field, start="1GHz", width="1MHz")}, 3)
    with pytest.raises(RuntimeError):
        su.cubeimagepartition({"0": field}, 8)


def test_tabular_grid():
    casa = pytest.importorskip("casatools")
    cs = casa.coordsys()
    cs.newcoordsys(direction=True, spectral=True, stokes="I")
    samples = [1e9, 1.1e9, 1.5e9]
    cs.setspectral(frequencies={"value": samples, "unit": "Hz"})
    grid_record = cs.torecord()
    cs.done()
    field = {"imagename": "tab", "nchan": 3, "csys": grid_record}
    su = tools.synthesisutils()
    result = su.cubeimagepartition({"0": field}, 2)
    for i, expected in enumerate([samples[:2], samples[2:]]):
        part = result[str(i)]["0"]
        values = part["csys"]["spectral2"]["tabular"]["worldvalues"]
        np.testing.assert_array_equal(values, expected)
        assert su.cubeimagepartition({"0": part}, 1)["0"]["0"]["nchan"] == len(expected)
    with pytest.raises(RuntimeError):
        su.cubeimagepartition({"0": dict(field, nchan=7)}, 2)
    grid_record["spectral2"]["tabular"]["worldvalues"][1] = 2e9
    with pytest.raises(RuntimeError):
        su.cubeimagepartition({"0": field}, 2)


def test_unrepresentable_grid():
    field = {"imagename": "cube", "nchan": 4, "start": "1GHz", "width": "0.00000007Hz"}
    with pytest.raises(RuntimeError):
        tools.synthesisutils().cubeimagepartition({"0": field}, 2)


def test_overlarge_partition_request():
    field = {
        "imagename": "cube",
        "nchan": 2**31 - 1,
        "start": "1GHz",
        "width": "1Hz",
        "metadata": "x" * 65536,
    }
    with pytest.raises(RuntimeError, match="available memory"):
        tools.synthesisutils().cubeimagepartition({"0": field}, 2**31 - 1)
