"""SI record validation against installed CASA and safe crash regressions."""

import numpy as np
import pytest
from casars import tools


@pytest.mark.parametrize(
    "method,params",
    [
        ("checkimageparams", {"imagename": "a"}),
        (
            "checkimageparams",
            {
                "imagename": "a",
                "imsize": [16, 18],
                "cell": [0.1, 0.2],
                "restfreq": "1.4GHz",
                "phasecenter": "J2000 12h00m00s -40.00.00",
                "nchan": 5,
            },
        ),
        (
            "checkimageparams",
            {
                "imagename": "a",
                "imsize": 16,
                "cell": "1arcsec",
                "specmode": "cube",
                "nchan": 6,
                "start": 2,
                "width": 1,
                "outframe": "LSRK",
            },
        ),
        (
            "checkimageparams",
            {
                "imagename": "a",
                "phasecenter": "",
                "specmode": "cube",
                "start": "1GHz",
                "width": "1MHz",
                "reffreq": {"value": 1.5, "unit": "GHz"},
            },
        ),
        (
            "checkimageparams",
            {
                "imagename": "a",
                "nterms": 2,
                "deconvolver": "mtmfs",
                "phasecenter": 0,
                "stokes": "pseudoI",
            },
        ),
        ("checkselectionparams", {}),
        (
            "checkselectionparams",
            {
                "msname": ".",
                "outframe": "topo",
                "savemodel": "modelcolumn",
                "spw": "1:4~6",
            },
        ),
        (
            "checkselectionparams",
            {
                "outframe": "bar",
                "savemodel": "virtual",
                "usescratch": True,
                "datacolumn": "",
            },
        ),
        (
            "checkselectionparams",
            {
                "outframe": "",
                "readonly": False,
                "savemodel": "none",
                "freqframe": "TOPO",
            },
        ),
        ("checkgridparams", {"imagename": "a"}),
        (
            "checkgridparams",
            {
                "imagename": "a",
                "trackdir": "J2000 12d00m00s +01:00:00",
                "distance": "0.1km",
            },
        ),
        (
            "checkgridparams",
            {
                "imagename": "a",
                "trackdir": "J2000 23h00m00s 0deg",
                "gridder": "awproject",
                "usepointing": True,
                "pointingoffsetsigdev": [],
            },
        ),
        (
            "checkgridparams",
            {"imagename": "a", "pointingoffsetsigdev": [0.123456789, 0.1]},
        ),
        (
            "checkgridparams",
            {
                "imagename": "a",
                "gridder": "mosaic",
                "padding": 1.13,
                "trackdir": "J2000 12h00m00s -40.00.00",
            },
        ),
        (
            "checkgridparams",
            {
                "imagename": "a",
                "gridder": "awproject",
                "deconvolver": "mtmfs",
                "usepointing": True,
            },
        ),
        (
            "checkgridparams",
            {
                "imagename": "a",
                "gridder": "awp",
                "usepointing": True,
                "pointingoffsetsigdev": [1.0, 2.0],
                "distance": "1.2345678km",
                "skypolthreshold": 0.123456789,
                "minweight": 0.123456789,
                "computepastep": 0.123456789,
            },
        ),
        (
            "checkgridparams",
            {
                "imagename": "a",
                "gridder": "singledish",
                "convertfirst": "auto",
                "gwidth": "2arcsec",
            },
        ),
        ("updateimpars", {}),
        (
            "updateimpars",
            {
                "imagename": "a",
                "imsize": [16, 18],
                "nchan": 7,
                "cell": ["1arcsec", "2arcsec"],
            },
        ),
    ],
)
def test_records(method, params):
    casa = pytest.importorskip("casatools")
    expected = getattr(casa.synthesisutils(), method)(params)
    if params.get("trackdir") and ":" in params["trackdir"].split()[-1]:
        with pytest.warns(UserWarning, match="hours"):
            result = getattr(tools.synthesisutils(), method)(params)
    else:
        result = getattr(tools.synthesisutils(), method)(params)
    assert expected.keys() == result.keys()
    for key, value in expected.items():
        np.testing.assert_equal(result[key], value, err_msg=key)


@pytest.mark.parametrize(
    "method,params",
    [
        ("checkselectionparams", {"msname": "nonexistent.ms"}),
        ("checkselectionparams", {"outframe": "lsr"}),
        ("checkselectionparams", {"readonly": 1}),
        ("checkselectionparams", {"field": 5}),
        ("checkimageparams", {}),
        ("checkimageparams", {"imagename": "a", "projection": "tan"}),
        ("checkimageparams", {"imagename": "a", "projection": ""}),
        (
            "checkimageparams",
            {"imagename": "a", "reffreq": {"value": "oops", "unit": "GHz"}},
        ),
        ("checkimageparams", {"imagename": "a", "cell": 0}),
        ("checkimageparams", {"imagename": "a", "projection": "XYZ"}),
        ("checkimageparams", {"imagename": "a", "start": 2, "width": "1MHz"}),
        ("checkimageparams", {"imagename": "a", "stokes": "BAD"}),
        ("checkimageparams", {"imagename": "a", "startmodel": "missing.model"}),
        ("checkgridparams", {}),
        ("checkgridparams", {"imagename": "a", "gridder": "bad"}),
        ("checkgridparams", {"imagename": "a", "padding": 1}),
        (
            "checkgridparams",
            {"imagename": "a", "gridder": "awproject", "wprojplanes": -1},
        ),
        ("checkgridparams", {"imagename": "a", "facets": 2, "chanchunks": 2}),
        ("checkgridparams", {"imagename": "a", "gridder": "sd", "convertfirst": "bad"}),
    ],
)
def test_invalid(method, params):
    casa = pytest.importorskip("casatools")
    for api in (casa, tools):
        with pytest.raises(RuntimeError, match="Invalid (Selection|Gridding|Image)"):
            getattr(api.synthesisutils(), method)(params)


def test_update_shape():
    su = tools.synthesisutils()
    with pytest.raises(RuntimeError, match="imshape"):
        su.updateimpars({"csys": {}, "nchan": 7, "imsize": [12, 12]})
    record = {"csys": {}, "imshape": [12, 18, 2, 7], "nchan": 1}
    result = su.updateimpars(record)
    np.testing.assert_equal(result["imsize"], np.array([12, 18]))
    assert result["nchan"] == 7
    assert record["nchan"] == 1
    assert result["imshape"].dtype.kind == "i"
    np.testing.assert_equal(su.updateimpars(result), result)


@pytest.mark.parametrize(
    "method,key", [("checkimageparams", "phasecenter"), ("checkgridparams", "trackdir")]
)
@pytest.mark.parametrize("dec", ["+01:00:00", "+10:00:00", "+01.00.00", "+01d00m00s"])
def test_declination(method, key, dec):
    import warnings

    casa = pytest.importorskip("casatools")
    params = {"imagename": "a", key: f"J2000 12:00:00 {dec}"}
    expected = getattr(casa.synthesisutils(), method)(params)
    call = getattr(tools.synthesisutils(), method)
    if ":" in dec:
        with pytest.warns(UserWarning, match="interpreted as hours"):
            result = call(params)
    else:
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            result = call(params)
    assert result[key] == expected[key]


def test_reference_frequency_survives():
    su = tools.synthesisutils()
    record = su.checkimageparams({"imagename": "a", "reffreq": "1.5GHz"})
    assert record["reffreq"] == "1.5GHz"
    assert su.checkimageparams(record)["reffreq"] == "1.5GHz"


@pytest.mark.parametrize("frame", ["ITRF", "WGS84"])
def test_image_position_units(frame):
    casa = pytest.importorskip("casatools")
    position = {
        "type": "position",
        "refer": frame,
        "m0": {"value": 0.1, "unit": "rad"},
        "m1": {"value": 0.3, "unit": "rad"},
        "m2": {"value": 2.0, "unit": "km"},
    }
    for api in (casa, tools):
        checked = api.synthesisutils().checkimageparams(
            {"imagename": "a", "obslocation_rec": position}
        )
        height = checked["obslocation_rec"]["m2"]
        assert height["unit"] == "m"
        assert height["value"] == pytest.approx(2000)


@pytest.mark.parametrize("units", [("m", "m", "m"), ("m", "rad", "rad")])
def test_image_position_preserves_its_reference_offset(units):
    site = {
        "type": "position",
        "refer": "ITRF",
        "m0": {"value": 6371000.0, "unit": units[0]},
        "m1": {"value": 0.0, "unit": units[1]},
        "m2": {"value": 0.0, "unit": units[2]},
    }
    check = tools.synthesisutils().checkimageparams
    params = {"imagename": "a", "obslocation_rec": site}
    assert check(params)["obslocation_rec"]["m2"] == {"value": 6371000.0, "unit": "m"}
    site["offset"] = tools.measures().position("ITRF", "90deg", "0deg", "1km")
    kept = check(params)["obslocation_rec"]
    assert kept["m2"] == {"value": 6371000.0, "unit": "m"}
    assert "offset" in kept
    assert kept["offset"]["m2"]["value"] == pytest.approx(1000.0)
