"""Scalar quantity comparisons and documented CASA 6.7.6.14 differences."""

import json
from pathlib import Path

import numpy as np
import pytest
from casars.tools import quanta


def test_relational_matches_casa() -> None:
    fixture = json.loads((Path(__file__).parent / "data" / "casa_quanta_relational.json").read_text())
    special = {"NaN": float("nan"), "Infinity": float("inf"), "-Infinity": -float("inf")}
    qa = quanta()
    for case in fixture["cases"]:
        method = getattr(qa, case["method"])
        args = [special.get(value, value) if isinstance(value, str) else value for value in (case["left"], case["right"])]
        if "error" in case:
            assert case["error"]["type"] == "RuntimeError"
            with pytest.raises(RuntimeError) as error:
                method(*args)
            assert str(error.value) == case["error"]["message"], case
        else:
            assert method(*args) is case["result"], case
    assert qa.eq() is True
    assert qa.lt() is False


def test_comparison_rounds_in_the_left_unit() -> None:
    qa = quanta()
    # CASA scales the right operand. In Jy, 9 * 0.001 rounds one ULP above
    # 0.009. In mJy, 0.009 * 1000 rounds to exactly 9.
    assert qa.eq("0.009Jy", "9mJy") is False
    assert qa.lt("0.009Jy", "9mJy") is True
    assert qa.eq("9mJy", "0.009Jy") is True


@pytest.mark.parametrize(
    "value, expected",
    [
        (np.uint8(2), 2),
        (np.uint16(2), 2),
        (np.uint32(2), 2),
        (np.uint64(2), 2),
        (np.bool_(True), 1),
        (np.longdouble(2), 2),
    ],
)
def test_comparison_preserves_bare_numpy_scalars(value, expected) -> None:
    # CASA 6.7.6.14 on Linux compares these nonzero scalars as zero.
    qa = quanta()
    assert qa.gt(value, 0.5) is True
    assert qa.eq(expected, value) is True
