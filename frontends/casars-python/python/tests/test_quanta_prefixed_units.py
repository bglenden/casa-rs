"""Scientific unit names, prefixes and powers checked against CASA 6.7.6.14."""

import math

import numpy as np
import pytest
from casars.tools import quanta


def test_solar_mass_prefix_scales_a_surface_density():
    qa = quanta()
    density = np.array([[1.25, 0.0], [0.5, 7.0], [2.0, 3.0]])[::-1]
    converted = qa.convert({"value": density, "unit": "MS0/pc2"}, "M0/pc2")
    assert converted["unit"] == "M0/pc2"
    assert converted["value"].dtype == np.float64
    np.testing.assert_allclose(converted["value"], density * 1e6, rtol=1e-14, atol=0)


@pytest.mark.parametrize(
    ("value", "target", "expected"),
    [
        ("3S0", "mM0", 3000.0),
        ("2MS**0", "S", 2e6),
        ("1Jy/marcsec_2", "Jy/sr", 1e3 / math.radians(1 / 3600) ** 2),
        ("1das", "arcsec", 0.1),
    ],
)
def test_prefix_applies_to_the_whole_registered_field(value, target, expected):
    result = quanta().convert(value, target)
    assert result["unit"] == target
    assert result["value"] == pytest.approx(expected, rel=1e-14, abs=0)


def test_explicit_powers_keep_their_boundary_until_after_conversion():
    qa = quanta()
    # The displayed unit is identical, but the first is squared solar mass
    # and the second is squared conductance. Revisit both after caching.
    assert qa.quantity("2MS0**2") == qa.quantity("2MS^02") == {"unit": "MS02", "value": 2.0}
    for source, target in [("MS02", "S0.S0"), ("MS^02", "S2"), ("MS0**2", "S0.S0")]:
        result = qa.convert({"unit": source, "value": 2.0}, target)
        assert result["unit"] == target
        assert result["value"] == pytest.approx(2e12, rel=1e-14)


@pytest.mark.parametrize("value", ["1arcsec_^2", "1m0"])
def test_misplaced_digit_does_not_create_a_unit(value):
    with pytest.raises(RuntimeError, match="Illegal input units or format"):
        quanta().convert(value, "")


def test_cached_prefix_is_not_a_new_unit_definition():
    qa = quanta()
    # A cached attojansky must not turn daJy into a deci-attojansky.
    assert qa.convert("1aJy", "Jy")["value"] == pytest.approx(1e-18, abs=0)
    assert qa.convert("1daJy/beam", "Jy/beam")["value"] == pytest.approx(10)
    with pytest.raises(RuntimeError, match="Illegal input units or format"):
        qa.convert("1maJy", "Jy")
