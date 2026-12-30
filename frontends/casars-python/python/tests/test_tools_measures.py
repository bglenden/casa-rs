"""`casars.tools.measures`: CASA's `me` tool (ADR-0017, #841).

Signatures are compared with CASA 6.7.6's installed binding
(`data/casa_measures_signatures.json`, and a live CASA when importable) and
with the object-surface bundle. Expected values are CASA 6.7.6's, probed
2026-10-21 with the same calls (`me.direction('J2000', '12h00m00',
'45d00m00')` and so on), except for heights at the poles, which follow
the WGS84 ellipsoid. Other conversions that need no Earth orientation
(TAI, TDB, ITRF<->WGS84) match CASA within the stated tolerances. Those
that need Earth orientation (UT1, AZEL, HADEC) depend on the measures data
and are checked loosely.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

import numpy as np
import pytest

import casars
from _table_readback import open_table, read_column
from casars.tools import measures

from _casa_tools import (
    assert_bundle_describes,
    assert_casa_signatures,
    assert_live_signatures,
    casa_signatures,
    close,
)

LOGGER = "casars.tools.measures"
CASA = casa_signatures("measures")


def q(value: float, unit: str) -> dict[str, Any]:
    return {"unit": unit, "value": value}


def direction(refer: str, longitude: float, latitude: float) -> dict[str, Any]:
    return {"m0": q(longitude, "rad"), "m1": q(latitude, "rad"), "refer": refer, "type": "direction"}


def epoch(refer: str, days: float) -> dict[str, Any]:
    return {"m0": q(days, "d"), "refer": refer, "type": "epoch"}


def position(refer: str, longitude: float, latitude: float, length: float) -> dict[str, Any]:
    return {
        "m0": q(longitude, "rad"), "m1": q(latitude, "rad"), "m2": q(length, "m"),
        "refer": refer, "type": "position",
    }


def frequency(refer: str, hz: float) -> dict[str, Any]:
    return {"m0": q(hz, "Hz"), "refer": refer, "type": "frequency"}


POLE = direction("J2000", 0.0, 1.5707963267948966)
VLA = position("ITRF", -1.8782942581394362, 0.5916750987501983, 6373576.280915651)
ALMA = position("WGS84", -1.1825465955049892, -0.4018251640113072, 5056.8)


@pytest.fixture(scope="module")
def measures_data() -> None:
    """Skip when no measures runtime is installed (`scripts/test-python-package.sh`
    provides the bundled snapshot)."""
    try:
        measures().observatory("VLA")
    except RuntimeError as error:
        if "measures data" not in str(error):
            raise
        pytest.skip(f"no measures runtime: {error}")


needs_measures_data = pytest.mark.usefixtures("measures_data")


def test_the_tool_is_importable_from_casars_tools() -> None:
    assert casars.tools.measures is measures
    assert measures.__module__ == "casars.tools"
    assert measures().type() == "measures"


def test_every_casa_method_exists_with_casas_signature() -> None:
    assert_casa_signatures(measures, CASA)
    assert len(CASA["methods"]) == 48


def test_signatures_match_a_live_casa_when_one_is_importable() -> None:
    casatools = pytest.importorskip("casatools")
    assert_live_signatures(measures, casatools.measures)


def test_the_bundle_describes_the_class() -> None:
    assert_bundle_describes(
        measures,
        "measures",
        {"implemented": set(CASA["methods"])},
    )


@pytest.mark.parametrize(
    ("call", "expected"),
    [
        (lambda me: me.direction("J2000", "12h00m00", "45d00m00"),
         direction("J2000", 3.141592653589793, 0.7853981633974482)),
        (lambda me: me.direction(), POLE),
        # Numbers are not read: CASA's default direction.
        (lambda me: me.direction("J2000", 1.0, 0.5), POLE),
        (lambda me: me.direction("AZELNE", "10deg", "20deg"),
         direction("AZEL", 0.17453292519943295, 0.3490658503988659)),
        (lambda me: me.direction("SUN"), direction("SUN", 0.0, 1.5707963267948966)),
        (lambda me: me.direction("J2000", "270deg", "20deg"),
         direction("J2000", -1.5707963267948968, 0.3490658503988659)),
        (lambda me: me.direction("J2000", {"value": 180.0, "unit": "deg"}, {"value": 45.0, "unit": "deg"}),
         direction("J2000", 3.141592653589793, 0.7853981633974482)),
        (lambda me: me.epoch("UTC", "2020/01/01/00:00:00"), epoch("UTC", 58849.0)),
        (lambda me: me.epoch(), epoch("UTC", 0.0)),
        (lambda me: me.epoch("TT", "2020/01/01"), epoch("TDT", 58849.0)),
        (lambda me: me.epoch("UTC", 50000), epoch("UTC", 0.0)),
        (lambda me: me.epoch("UTC", "2020-01-01T12:00:00"), epoch("UTC", 58849.5)),
        (lambda me: me.epoch("FOO", "2020/01/01"), epoch("UTC", 58849.0)),
        (lambda me: me.epoch("UTC", "2026/03/21/07:13:42.25"), epoch("UTC", 61120.301183449075)),
        (lambda me: me.position("WGS84", "-67.75deg", "-23.02deg", "5050m"),
         position("WGS84", -1.1824605682261582, -0.40177479380909464, 5050.0)),
        (lambda me: me.position(), position("WGS84", 0.0, 1.5707963267948966, 1e-06)),
        (lambda me: me.position("ITRF", "-1601185.4m", "-5041977.5m", "3554875.9m"),
         position("ITRF", -1.8782942671343237, 0.5916751056499899, 6373576.269260471)),
        (lambda me: me.position("WGS84", "-1601185.4m", "-5041977.5m", "3554875.9m"),
         position("WGS84", -1.8782942671343237, 0.5916751056499899, 6373576.269260471)),
        (lambda me: me.position("ITRF", "-107.6deg", "34.07deg", "6373000m"),
         position("ITRF", -1.8779742751458985, 0.5946336761544679, 6373000.0)),
        (lambda me: me.position("WGS84", "10deg", "20deg", "30m"),
         position("WGS84", 0.17453292519943295, 0.3490658503988659, 30.000000000000004)),
        # A length between two angles does not read: the origin.
        (lambda me: me.position("WGS84", "30m", "10deg", "20deg"), position("WGS84", 0.0, 0.0, 0.0)),
        (lambda me: me.position("WGS84", "10deg", "20deg", "0m"),
         position("WGS84", 0.17453292519943295, 0.3490658503988659, 1e-06)),
        (lambda me: me.position("FOO", "-1601185.4m", "-5041977.5m", "3554875.9m"),
         position("ITRF", -1.8782942671343237, 0.5916751056499899, 6373576.269260471)),
        (lambda me: me.frequency("LSRK", "1.4GHz"), frequency("LSRK", 1.4e9)),
        (lambda me: me.frequency(), frequency("LSRK", 0.0)),
        (lambda me: me.frequency("LSRK", "21cm"), frequency("LSRK", 1427583133.3333333)),
        (lambda me: me.frequency("LSRK", "1s"), frequency("LSRK", 1.0)),
        (lambda me: me.frequency("FOO", "1GHz"), frequency("LSRK", 1e9)),
    ],
)
def test_measures_are_defined_as_casa_defines_them(call: Any, expected: dict[str, Any]) -> None:
    found = call(measures())
    assert found == expected
    assert list(found) == sorted(found), "casatools sorts record keys"


@pytest.mark.parametrize(
    ("call", "messages"),
    [
        (lambda me: me.direction("J2000", "13h", "20deg"),
         ["Exception Reports: Quantum::cos illegal unit type 'h'"]),
        (lambda me: me.direction("J2000", "10deg"),
         ["Exception Reports: Quantum::cos illegal unit type ''"]),
        (lambda me: me.epoch("UTC", "59000d"),
         ["Exception Reports: Quantum::assure non-conforming unit type 'deg'"]),
        (lambda me: me.frequency("LSRK", "1Jy"),
         ["Exception Reports: Quantum::assure non-conforming unit type 'Jy'"]),
        (lambda me: me.epoch("UTC", "garbage"), [
            'Error in QuantumHolder::fromString with input string "garbage": Illegal input units or '
            "format\n in converting quantity from string ",
            "Exception Reported: Empty QuantumHolder argument for asQuantumDouble",
            "Exception Reports: Empty QuantumHolder argument for asQuantumDouble",
        ]),
    ],
)
def test_failures_casa_logs_return_an_empty_record(
    call: Any, messages: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert call(measures()) == {}
    assert caplog.messages == messages


def test_unknown_reference_codes_warn_as_casa_does(caplog: pytest.LogCaptureFixture) -> None:
    me = measures()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        me.direction("FOO", "12h00m00", "45d00m00")
        me.frequency("FOO", "1GHz")
        me.position("FOO", "0m", "0m", "1m")
        me.epoch("FOO", "2020/01/01")
    assert caplog.messages == [
        "Illegal reference frame string.  Reference string set to DEFAULT",
        "Illegal reference frame string.",
        "Illegal or unknown reference type 'FOO' for position definition. DEFAULT (ITRF) assumed.",
    ]


def test_record_arguments_must_be_dicts() -> None:
    me = measures()
    for call in (lambda: me.getref("x"), lambda: me.measure("x", "J2000"), lambda: me.doframe("x"),
                 lambda: me.epoch("UTC", "2020/01/01", "x")):
        with pytest.raises(TypeError):
            call()


def test_records_are_queried_as_casa_queries_them(caplog: pytest.LogCaptureFixture) -> None:
    me = measures()
    assert me.getref(VLA) == "ITRF"
    assert (me.gettype(VLA), me.gettype(me.epoch()), me.gettype(me.frequency())) == (
        "Position", "Epoch", "Frequency")
    assert me.getvalue(VLA) == {key: VLA[key] for key in ("m0", "m1", "m2")}
    assert me.getvalue({"return": me.epoch("UTC", "2020/01/01")}) == {"m0": q(58849.0, "d")}
    assert me.ismeasure(VLA) is True
    assert me.ismeasure({"value": 1.0, "unit": "m"}) is False
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert me.getvalue({"a": 1}) == {}
        assert me.getref({"a": 1}) == ""
        assert me.show({}) == ""
    assert caplog.messages == [
        "Illegal Measure record in MeasureHolder::fromRecord\nIncorrect input type for getvalue()",
        "Illegal Measure record in MeasureHolder::fromRecord\nIncorrect input type for getref()",
        "Illegal Measure record in MeasureHolder::fromRecord\nNon-measure input",
    ]


def test_getvalue_preserves_wrapped_components_without_sharing_arrays() -> None:
    me = measures()
    channels = np.array([[1400.25, 1400.75, 1401.5], [1410.0, 1411.5, 1413.75]])
    offset = frequency("LSRK", 125.0)
    component = {"unit": "MHz", "value": channels}
    record = {"type": "frequency", "refer": "LSRK", "m0": component, "offset": offset}
    result = me.getvalue({"return": record, "xyz": q(1.0, "m")})
    assert list(result) == ["m0", "offset"]
    assert result["offset"] == offset
    assert result["m0"]["unit"] == "MHz"
    values = result["m0"]["value"]
    np.testing.assert_array_equal(values, channels, strict=True)
    values[0, 0] = 0
    assert channels[0, 0] == 1400.25


def test_measures_show_as_casa_shows_them() -> None:
    me = measures()
    assert me.show(me.direction("J2000", "12h00m00", "45d00m00")) == "[3.14159, 0.785398] J2000"
    assert me.show(me.epoch("UTC", "2020/01/01/00:00:00")) == "58849 UTC"
    assert me.show(me.epoch("UTC", "2020/01/01/06:00")) == "58849.2 UTC"
    assert me.show(VLA) == "[6.37358e+06, -1.87829, 0.591675] ITRF"
    assert me.show(me.position("WGS84", "10deg", "20deg", "30m")) == "[30, 0.174533, 0.349066] WGS84"
    assert me.show(me.frequency("LSRK", "1.4GHz"), False) == "1.4e+09 Hz"
    assert me.dirshow(me.direction("J2000", "12h00m00", "45d00m00")) == "[180, 45] deg  J2000"


def test_listcodes_lists_casacores_codes() -> None:
    me = measures()
    codes = me.listcodes(me.direction())
    assert codes["normal"].dtype.kind == codes["extra"].dtype.kind == "U"
    assert codes["normal"].tolist()[:6] == ["J2000", "JMEAN", "JTRUE", "APP", "B1950", "B1950_VLA"]
    assert len(codes["normal"]) == 24
    assert codes["extra"].tolist() == [
        "MERCURY", "VENUS", "MARS", "JUPITER", "SATURN", "URANUS", "NEPTUNE", "PLUTO", "SUN", "MOON", "COMET"]
    assert me.listcodes(me.epoch())["normal"].tolist() == [
        "LAST", "LMST", "GMST1", "GAST", "UT1", "UT2", "UTC", "TAI", "TDT", "TCG", "TDB", "TCB", "IAT",
        "GMST", "TT", "ET", "UT"]
    assert me.listcodes(me.epoch())["extra"].tolist() == []
    assert me.listcodes(me.frequency())["extra"].tolist() == ["Undefined"]


def test_separation_and_position_angle_follow_casacore() -> None:
    me = measures()
    origin = me.direction("J2000", "0deg", "0deg")
    assert me.separation(origin, me.direction("J2000", "1deg", "1deg")) == q(1.4141776609521137, "deg")
    assert me.posangle(origin, me.direction("J2000", "1deg", "1deg")) == q(44.995636455344844, "deg")
    assert me.posangle(origin, me.direction("J2000", "0deg", "10deg")) == q(-0.0, "deg")
    assert me.posangle(origin, me.direction("J2000", "10deg", "0deg")) == q(90.0, "deg")
    zero = me.separation(me.epoch(), me.direction())
    assert zero["unit"] == "deg" and np.array_equal(zero["value"], [0.0])


@needs_measures_data
def test_observatories_are_the_measures_datas() -> None:
    me = measures()
    close(me.observatory("VLA"), VLA, rel=1e-14)
    assert me.observatory() == ALMA == me.observatory("alma")
    # Degree-tabulated entries are converted to radians by the platform's
    # libm, which may round the last bit differently (Linux CI against macOS).
    close(me.observatory("gbt"), position("WGS84", -1.3934679600924218, 0.6707844683607905, 824.595),
          rel=1e-14)
    close(me.observatory("MeerKAT"), position("WGS84", 0.374266659468412, -0.5360464638235224, 1050.0),
          rel=1e-14)
    close(me.observatory("ATCA"), position("ITRF", 2.6101423190348916, -0.5261379196128062,
                                           6372960.257723439), rel=1e-14)


#: CASA 6.7.6.14's me.observatory for every observatory, with its table row
#: (tools/casa-compat/observatories_oracle.py).
OBSERVATORIES = json.loads(
    (Path(__file__).resolve().parent / "data" / "casa_observatories.json").read_text(encoding="utf-8")
)["observatories"]


@needs_measures_data
@pytest.mark.parametrize("name", sorted(OBSERVATORIES))
def test_every_observatory_is_where_casa_places_it(name: str) -> None:
    # casacore reads Long, Lat and Height for an ITRF entry too, Height its
    # radius, and never X, Y and Z, which disagree for ten entries (#1106).
    expected = OBSERVATORIES[name]["position"]
    close(measures().observatory(name),
          position(expected["refer"], *(expected[key]["value"] for key in ("m0", "m1", "m2"))),
          rel=1e-14, abs_=1e-15)


@needs_measures_data
def test_unknown_names_log_and_return_an_empty_record(caplog: pytest.LogCaptureFixture) -> None:
    me = measures()
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert me.observatory("BOGUS") == {}
        assert me.source("BOGUS") == {}
        assert me.spectralline("BOGUS") == {}
    assert caplog.messages == [
        "Unknown observatory asked for", "Unknown source asked for", "Unknown spectral line asked for",
    ]


#: CASA 6.7.6.14's me.observatory, me.spectralline and me.source for every
#: prefix of every observatory and line name, upper and lower case, and for
#: names longer than an entry or with spaces around them
#: (tools/casa-compat/measures_names_oracle.py).
NAMES = json.loads((Path(__file__).resolve().parent / "data" / "casa_measures_names.json").read_text(encoding="utf-8"))


@needs_measures_data
@pytest.mark.parametrize("method", ["observatory", "spectralline", "source"])
def test_names_find_what_casa_finds(method: str) -> None:
    # casacore's MUString::minimaxNC: the entry of that name ignoring case,
    # else the one entry the name agrees with over the shorter of their
    # lengths. `ALM` and `ALMAX` find ALMA; `VL` finds nothing (VLA, VLBA).
    # The two data versions' Observatories and Lines tables are the same;
    # the sources asked for are found alike in both Sources tables.
    me = measures()
    lookup = getattr(me, method)
    for name, casa in NAMES[method].items():
        close(lookup(name), casa, rel=1e-14, abs_=1e-15, path=repr(name))


@needs_measures_data
def test_spectral_lines_are_casacores_rest_frequencies() -> None:
    me = measures()
    # casacore takes HI from its constant QC::HI; the table agrees.
    assert me.spectralline() == frequency("REST", 1420405751.786) == me.spectralline("hi")
    close(me.spectralline("OH1667"), NAMES["spectralline"]["OH1667"], rel=1e-15)


@needs_measures_data
def test_sources_are_casa_directions() -> None:
    me = measures()
    assert me.source("0002-478") == direction("ICRS", 0.02004624063228046, -0.8308717646901654)
    assert me.source("SUN") == direction("SUN", 0.0, 1.5707963267948966)
    expected = direction("J2000", 0.17453292519943295, 0.3490658503988659)
    assert me.source("J2000 10deg 20deg") == expected
    assert me.source(me.direction("J2000", "10deg", "20deg")) == expected


def test_position_conversion_needs_only_the_ellipsoid(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    monkeypatch.setenv("CASA_RS_MEASURESPATH", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path))
    me = measures()
    # At the equator, the radius is the WGS84 semi-major axis plus signed height.
    site = position("WGS84", 0.0, 0.0, -100.0)
    itrf = position("ITRF", 0.0, 0.0, 6_378_137.0 - 100.0)
    close(me.measure(site, "ITRF"), itrf, abs_=2e-6)
    close(me.measure(itrf, "WGS84"), site, abs_=2e-6)
    with pytest.raises(RuntimeError, match="measures data"):
        me.observatory("VLA")


@needs_measures_data
def test_direction_cosines_are_normalized_in_the_source_frame() -> None:
    me = measures()
    equator = direction("ICRS", 0.0, 0.0)
    assert me.measure(equator, "ICRS") == equator
    zero = {
        "type": "direction", "refer": "ICRS",
        "m0": q(0.0, ""), "m1": q(0.0, ""), "m2": q(0.0, ""),
    }
    scaled = {**zero, "m1": q(3.0, ""), "m2": q(4.0, "")}
    close(me.measure(scaled, "ICRS"), direction("ICRS", np.pi / 2, 0.9272952180016123), abs_=1e-15)
    assert me.measure(zero, "ICRS") == direction("ICRS", 0.0, np.pi / 2)
    # CASA 6.7.6.14 rotates the ICRS pole. The Galactic matrix is rounded (#850).
    close(me.measure(zero, "GALACTIC"),
          direction("GALACTIC", 2.145566764387368, 0.473477214573361), abs_=1e-11)


@needs_measures_data
def test_scalar_utc_cannot_distinguish_an_inserted_second(caplog: pytest.LogCaptureFixture) -> None:
    me = measures()

    def utc(seconds: float) -> dict[str, Any]:
        return me.measure(epoch("TAI", 57754 + seconds / 86400), "UTC")

    # IERS Bulletin C 52. CASA uses the new offset even before midnight.
    previous = utc(35.5)
    assert (previous["m0"]["value"] - 57754) * 86400 == pytest.approx(-0.5, abs=1e-6)
    assert me.measure(previous, "TAI") == epoch("TAI", 57754 + 35.5 / 86400)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert utc(36) == {}
        assert utc(36.5) == {}
    assert "positive leap second" in caplog.text
    assert utc(37) == epoch("UTC", 57754)


@needs_measures_data
def test_conversions_without_earth_orientation_match_casa() -> None:
    me = measures()
    assert me.measure(ALMA, "WGS84") == ALMA
    # ITRF -> WGS84 agrees to 2 nm; WGS84 -> ITRF to 7 micrometres and 5e-12 rad.
    close(me.measure(me.observatory("VLA"), "WGS84"),
          position("WGS84", -1.8782942581394362, 0.5947874979128073, 2114.890229039825), rel=2e-12)
    close(me.measure(ALMA, "ITRF"),
          position("ITRF", -1.1825465955049892, -0.3994149869262737, 6379946.01326443),
          rel=2e-12, abs_=1e-11)
    utc = me.epoch("UTC", "2020/01/01/00:00:00")
    assert me.measure(utc, "TAI") == epoch("TAI", 58849.00042824074)
    assert me.measure(utc, "TDB") == epoch("TDB", 58849.00080073967)
    assert me.measure(utc, "TT") == epoch("TDT", 58849.00080074074)
    assert me.measure(utc, "FOO") == utc
    j2000 = me.direction("J2000", "10deg", "20deg")
    assert me.measure(j2000, "J2000") == j2000
    close(me.measure(j2000, "ICRS"),
          direction("ICRS", 0.17453284765818966, 0.34906593547799764), abs_=1e-11)


@needs_measures_data
@pytest.mark.parametrize(("sign", "height"), [(1, 1000.0), (-1, 2835.0)])
def test_itrf_height_at_the_poles(sign: int, height: float) -> None:
    me = measures()
    # On the WGS84 axis, |z| is the semi-minor axis plus the ellipsoidal height.
    polar_radius = 6_378_137 * (1 - 1 / 298.257223563)
    site = me.position("ITRF", "0m", "0m", q(sign * (polar_radius + height), "m"))
    close(me.measure(site, "WGS84"), position("WGS84", 0.0, sign * np.pi / 2, height), abs_=1e-8)


@needs_measures_data
def test_conversions_with_the_frame_match_casa_within_the_data() -> None:
    me = measures()
    target = me.direction("J2000", "12h00m00", "45d00m00")
    assert me.doframe(me.observatory("VLA")) is True
    assert me.doframe(me.epoch("UTC", "2020/01/01/00:00:00")) is True
    # Earth orientation comes from the measures data: CASA's and casa-rs's
    # differ by ~1e-10 rad with the same data, ~3e-9 rad with the snapshot.
    close(me.measure(target, "AZEL"),
          direction("AZEL", -0.09750451030886151, -0.19022892823948867), abs_=1e-8)
    close(me.measure(target, "HADEC"),
          direction("HADEC", 3.006257120884181, 0.7834133776932579), abs_=1e-8)
    close(me.measure(target, "APP"),
          direction("APP", -3.1371838138783303, 0.7834114999016991), abs_=1e-12)
    close(me.measure(me.epoch("UTC", "2020/01/01/00:00:00"), "UT1"),
          epoch("UT1", 58848.99999794946), abs_=1e-8)
    assert me.doframe(target) is True
    close(me.measure(me.frequency("LSRK", "1.4GHz"), "TOPO"),
          frequency("TOPO", 1400123730.9507515), rel=1e-12)
    close(me.measure(me.frequency("TOPO", "1.4GHz"), "BARY"),
          frequency("BARY", 1399908345.614245), rel=1e-12)
    assert me.doframe(me.frequency("LSRK", "1GHz")) is False


@needs_measures_data
def test_frequency_vector_uses_current_frame_and_both_offsets() -> None:
    me = measures()
    assert me.doframe(me.observatory("VLA"))
    assert me.doframe(me.direction("J2000", "12h00m00", "45d00m00"))
    channels = np.array([1.399, 1.4, 1.401, 1.81])
    source = {
        "type": "frequency", "refer": "LSRK", "m0": {"unit": "GHz", "value": channels},
        "offset": frequency("LSRK", 125e6),
    }
    origin = frequency("TOPO", 500e6)
    # CASA 6.7.6-14 with the same offsets, six months apart on one tool.
    for day, expected in [
        ("2020/01/01", [1024134689.9778223, 1025134778.3570731, 1026134866.7363236, 1435171013.8497941]),
        ("2020/07/01", [1023938050.9073575, 1024938010.2583466, 1025937969.6093357, 1434921344.1638694]),
    ]:
        assert me.doframe(me.epoch("UTC", day))
        result = me.measure(source, "TOPO", origin)
        assert result["refer"] == "TOPO" and result["offset"] == origin
        assert result["m0"]["unit"] == "Hz"
        np.testing.assert_allclose(result["m0"]["value"], expected, rtol=1e-12, atol=0)
        # Combining factors into a single scale can round channel edges differently.
        scalar = [
            me.measure({**source, "m0": q(float(v), "GHz")}, "TOPO", origin)["m0"]["value"]
            for v in channels
        ]
        np.testing.assert_array_equal(result["m0"]["value"], scalar)


@needs_measures_data
def test_saturn_undefined_light_time_at_conjunction(caplog: pytest.LogCaptureFixture) -> None:
    me = measures()
    saturn = me.direction("SATURN")

    def jnat(tdb: float) -> dict[str, Any]:
        assert me.doframe(epoch("TDB", tdb))
        return me.measure(saturn, "JNAT")

    # The emission time for the first CASA control lies in the prior DE200 block.
    close(jnat(64144.03125), direction("JNAT", 1.9917371086412565, 0.3769698771193266), abs_=1e-12)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert jnat(64160.375) == {}
    assert "light-time logarithm is undefined" in caplog.text
    assert "MJD NaN" not in caplog.text
    close(jnat(64160.45), direction("JNAT", 2.030896586024317, 0.37114817312911175), abs_=1e-12)


@needs_measures_data
def test_conversions_without_their_frame_fail_with_casas_message(
    caplog: pytest.LogCaptureFixture,
) -> None:
    me = measures()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert me.measure(me.direction("J2000", "12h00m00", "45d00m00"), "AZEL") == {}
    assert caplog.messages[0].startswith(
        "Cannot convert due to missing frame information\nCannot convert measure")
    assert me.doframe(me.epoch("UTC", "2020/01/01")) is True
    assert me.done() is True
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert me.measure(me.direction("J2000", "12h00m00", "45d00m00"), "AZEL") == {}


def test_framenow_sets_an_epoch() -> None:
    assert measures().framenow() is True


#: CASA 6.7.6.14's me.obslist, me.sourcelist and me.linelist on its own
#: measures data (tools/casa-compat/measures_lists_oracle.py).
LISTS = json.loads((Path(__file__).resolve().parent / "data" / "casa_measures_lists.json").read_text(encoding="utf-8"))


@needs_measures_data
def test_observatories_and_lines_are_listed_as_casa_lists_them(caplog: pytest.LogCaptureFixture) -> None:
    me = measures()
    # Their tables are the same in casa-rs's and CASA's data: the lists are
    # CASA's to the character.
    found = me.obslist()
    assert isinstance(found, list) and all(type(name) is str for name in found)
    assert found == LISTS["obslist"]
    with caplog.at_level(logging.WARNING, logger="casars.tools.measures"):
        assert me.linelist() == LISTS["linelist"]
    assert caplog.messages == [
        "DEPRECATED. The linelist method has been deprecated and will be removed in the near future. "
        "Please use the spectral line (sl) tool and/or related tasks instead"
    ]


@needs_measures_data
def test_sources_are_listed_as_casa_lists_them() -> None:
    # CASA lists its Sources table's names in order, joined by spaces. The
    # table differs between data versions (1139 rows in CASA's, more in
    # casa-rs's snapshot), so casa-rs's list is checked against its own.
    assert LISTS["sourcelist_is_the_table_joined"] and LISTS["obslist_is_the_table"]
    found = measures().sourcelist()
    assert type(found) is str and "  " not in found
    root = os.environ.get("CASA_RS_MEASURESPATH")
    if root:
        table = open_table(Path(root) / "ephemerides" / "Sources")
        assert found == " ".join(read_column(table, "Name"))
    assert len(found.split(" ")) >= 1000
