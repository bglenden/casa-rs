"""Restore absolute observatory locations from CASA coordinate records."""

import math

import pytest
from casars import tools


def _position(reference, *components):
    record = {"type": "position", "refer": reference}
    for index, (value, unit) in enumerate(components):
        record[f"m{index}"] = {"value": value, "unit": unit}
    return record


def _geocentric(record):
    assert record["type"] == "position"
    assert record["refer"] == "ITRF"
    angles = [record[key] for key in ("m0", "m1", "m2")]
    assert [component["unit"] for component in angles] == ["rad", "rad", "m"]
    lon, lat, radius = (component["value"] for component in angles)
    planar = radius * math.cos(lat)
    return planar * math.cos(lon), planar * math.sin(lon), radius * math.sin(lat)


def _restore(site, expected):
    coordinate = tools.coordsys().newcoordsys(direction=True)
    record = coordinate.torecord()
    record["telescopeposition"] = site
    for _ in range(2):
        assert coordinate.fromrecord(record)
        record = coordinate.torecord()
        actual = _geocentric(record["telescopeposition"])
        # Negative heights in MVPosition have micrometre-scale rounding.
        assert math.dist(actual, expected) < 5e-6


def test_mixed_length_units_are_three_cartesian_components():
    site = _position("ITRF", (3826.5771095, "km"), (461022.9002, "m"), (506489275.8, "cm"))
    _restore(site, (3826577.1095, 461022.9002, 5064892.758))


def test_radius_before_the_angles_is_a_geocentric_distance():
    site = _position("ITRF", (6371.0, "km"), (-90.0, "deg"), (math.pi / 6, "rad"))
    _restore(site, (0.0, -6371000 * math.sqrt(3) / 2, 3185500.0))


@pytest.mark.parametrize("longitude, latitude, height, first", [
    (120.0, 35.0, 1800.0, False),
    (120.0, 35.0, -89.0, True),
    # CASA 6.7.6.14 misreads this lower band boundary as -10000 m.
    (-107.617, 34.06, 743.568, False),
])
def test_geodetic_height_and_latitude_become_geocentric(longitude, latitude, height, first):
    lon, lat = math.radians(longitude), math.radians(latitude)
    angles = [(longitude, "deg"), (latitude, "deg")]
    if first:
        angles.insert(0, (height / 1000, "km"))
    else:
        angles.append((height, "m"))
    # Ellipse normal at geodetic latitude, translated along that normal.
    a = 6378137.0
    b = a * (1 - 1 / 298.257223563)
    scale = math.hypot(a * math.cos(lat), b * math.sin(lat))
    planar = (a * a / scale + height) * math.cos(lat)
    z = (b * b / scale + height) * math.sin(lat)
    _restore(_position("WGS84", *angles), (planar * math.cos(lon), planar * math.sin(lon), z))


@pytest.mark.parametrize("x, expected", [
    (0.0, (0.0, 0.0, 6356752.314245179)),
    (743.56899, (6378037.0, 0.0, 0.0)),
])
def test_wgs84_vector_encodes_the_normal_and_signed_height(x, expected):
    # A zero vector selects the north pole. The second vector encodes
    # -100 metres at the equator in the MVPosition reserved length band.
    site = _position("WGS84", (x, "m"), (0.0, "m"), (0.0, "m"))
    _restore(site, expected)


def test_actual_height_in_the_reserved_band_is_distinct_from_an_encoded_vector():
    site = _position("WGS84", (0.0, "rad"), (0.0, "rad"), (743.56899, "m"))
    _restore(site, (6378137.0 + 743.56999, 0.0, 0.0))


def test_malformed_position_preserves_the_previous_site():
    coordinate = tools.coordsys().newcoordsys(direction=True)
    record = coordinate.torecord()
    previous = record["telescopeposition"]
    record["telescopeposition"] = _position("ITRF", (3.0, "m"), (4.0, "m"), (5.0, "s"))
    with pytest.raises(RuntimeError):
        coordinate.fromrecord(record)
    assert coordinate.torecord()["telescopeposition"] == previous


def test_telescope_position_resolves_nested_vectors_before_restoring_in_itrf():
    primary = _position("ITRF", (6371.0, "km"), (0.0, "m"), (0.0, "m"))
    origin = _position("ITRF", (90.0, "deg"), (0.0, "rad"), (1.0, "km"))
    origin["offset"] = _position("ITRF", (0.0, "m"), (0.0, "m"), (200.0, "cm"))
    primary["offset"] = origin
    _restore(primary, (6371000.0, 1000.0, 2.0))


@pytest.mark.parametrize("radius", [0.0, 743.568, 743.56899, 743.569])
def test_itrf_origin_preserves_geocentric_radius(radius):
    # The signed WGS84 height band must not reinterpret an ITRF sum.
    primary = _position("ITRF", (1000.0, "m"), (0.0, "m"), (0.0, "m"))
    primary["offset"] = _position(
        "ITRF", (radius - 1000.0, "m"), (0.0, "m"), (0.0, "m")
    )
    coordinate = tools.coordsys().newcoordsys(direction=True)
    record = coordinate.torecord()
    record["telescopeposition"] = primary
    for _ in range(2):
        assert coordinate.fromrecord(record)
        record = coordinate.torecord()
        site = record["telescopeposition"]
        assert "offset" not in site
        assert site["m2"]["value"] == pytest.approx(radius, rel=0, abs=1e-10)
        assert math.dist(_geocentric(site), (radius, 0.0, 0.0)) < 1e-10


def test_angular_telescope_position_and_cartesian_origin():
    primary = _position("ITRF", (6371.0, "km"), (0.0, "deg"), (0.0, "rad"))
    primary["offset"] = _position("ITRF", (0.0, "m"), (1.0, "km"), (0.0, "cm"))
    _restore(primary, (6371000.0, 1000.0, 0.0))


@pytest.mark.parametrize(
    "frame, origin", [("WGS84", "ITRF"), ("ITRF", "WGS84"), ("WGS84", "WGS84")]
)
def test_cross_reference_position_offsets_resolve_without_error(frame, origin):
    coordinate = tools.coordsys().newcoordsys(direction=True)
    record = coordinate.torecord()
    primary = _position(frame, (0.0, "deg"), (0.0, "deg"), (30.0, "m"))
    primary["offset"] = _position(origin, (0.0, "rad"), (0.0, "rad"), (100.0, "m"))
    record["telescopeposition"] = primary
    assert coordinate.fromrecord(record)
    site = coordinate.torecord()["telescopeposition"]
    assert site["refer"] == "ITRF"
    assert site["m2"]["unit"] == "m"


@pytest.mark.parametrize("field", ["telescopeposition", "conversion"])
def test_invalid_origin_preserves_state_and_valid_conversion_offset_is_kept(field):
    coordinate = tools.coordsys().newcoordsys(spectral=True)
    record = coordinate.torecord()
    site = _position("ITRF", (6371.0, "km"), (0.0, "m"), (0.0, "m"))
    if field == "telescopeposition":
        record[field] = site
    else:
        record["spectral0"][field].update(system="LSRD", position=site)
    assert coordinate.fromrecord(record)
    if field == "conversion":
        assert coordinate.getconversiontype("spectral") == "LSRD"
    previous = coordinate.torecord()
    frequency = coordinate.toworld([1.0])["numeric"][0]

    site["offset"] = _position("ITRF", (90.0, "deg"), (0.0, "deg"), (1.0, "km"))
    if field == "telescopeposition":
        site["offset"]["type"] = "direction"
        with pytest.raises(RuntimeError, match="expected type 'position'"):
            coordinate.fromrecord(record)
        restored = coordinate.torecord()
        assert restored["telescopeposition"] == previous["telescopeposition"]
        assert restored["spectral0"]["conversion"] == previous["spectral0"]["conversion"]
        assert coordinate.toworld([1.0])["numeric"][0] == frequency
    else:
        assert coordinate.fromrecord(record)
        restored = coordinate.torecord()
        kept = restored["spectral0"]["conversion"]["position"]
        assert "offset" in kept
        assert kept["offset"]["m2"] == {"value": 1.0, "unit": "km"}
