# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check heterogeneous, reordered tables using actual casatools queries."""

from __future__ import annotations

from pathlib import Path

import pytest

from compare_helpers import compare_deterministic_ms


def test_keyed_visibility_comparison(tmp_path: Path) -> None:
    casatools = pytest.importorskip("casatools")
    import numpy as np

    def write(path: Path, order: list[int]) -> None:
        desc = {
            "TIME": {"valueType": "double"},
            "DATA_DESC_ID": {"valueType": "int"},
            "FIELD_ID": {"valueType": "int"},
            "ANTENNA1": {"valueType": "int"},
            "ANTENNA2": {"valueType": "int"},
            "UVW": {"valueType": "double", "ndim": 1},
            "FLAG": {"valueType": "boolean", "ndim": 2},
            "FLAG_ROW": {"valueType": "boolean"},
            "DATA": {"valueType": "complex", "ndim": 2},
            "WEIGHT": {"valueType": "float", "ndim": 1},
            "SIGMA": {"valueType": "float", "ndim": 1},
        }
        table = casatools.table()
        table.create(str(path), desc, nrow=len(order))
        try:
            for i, row in enumerate(order):
                ddid, field = divmod(row, 2)
                table.putcell("DATA_DESC_ID", i, ddid)
                table.putcell("FIELD_ID", i, field)
                table.putcell("ANTENNA1", i, 0)
                table.putcell("ANTENNA2", i, 1)
                table.putcell("TIME", i, 2.0)
                table.putcell("UVW", i, np.array([1.0, 2.0, 3.0]))
                table.putcell("WEIGHT", i, np.ones(2, np.float32))
                table.putcell("SIGMA", i, np.ones(2, np.float32))
                table.putcell("FLAG_ROW", i, False)
                shape = (2, 2 + ddid)
                table.putcell("FLAG", i, np.full(shape, row == 0))
                table.putcell("DATA", i, np.full(shape, row + 1j, np.complex64))
        finally:
            table.close()

    left = tmp_path / "input.ms"
    right = tmp_path / "reordered.ms"
    write(left, [0, 2, 1, 3])
    write(right, [3, 2, 1, 0])

    def compare(other: Path) -> dict:
        return compare_deterministic_ms(
            left, other, casatools, np, chunk_rows=1, align_by_key=True, check_all_samples=True,
        )

    assert compare(left)["row_order_equal"]
    result = compare(right)
    assert result["passed"] and not result["row_order_equal"], result
    assert result["samples"] == 20
    assert result["common_unflagged_samples"] == 16

    def edit(col, row, value):
        table = casatools.table()
        table.open(str(right), nomodify=False)
        try:
            table.putcell(col, row, value)
        finally:
            table.close()

    edit("DATA", 3, np.zeros((2, 2), np.complex64))
    assert not compare(right)["passed"]  # This cell is entirely flagged.
    edit("DATA", 3, np.full((2, 2), 1j, np.complex64))
    for col, bad, good in (
        ("ANTENNA1", 2, 0),
        ("FIELD_ID", 2, 0),
        ("FIELD_ID", 1, 0),  # Duplicate, across the chunk boundary.
        ("DATA_DESC_ID", 1, 0),
        ("TIME", 2.5, 2.0),
        ("UVW", np.zeros(3), np.array([1.0, 2.0, 3.0])),
        ("FLAG_ROW", True, False),
    ):
        edit(col, 3, bad)
        assert not compare(right)["passed"], col
        edit(col, 3, good)
    assert compare(right)["passed"]
