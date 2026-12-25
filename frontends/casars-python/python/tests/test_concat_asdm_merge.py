# SPDX-License-Identifier: LGPL-3.0-or-later
"""End-to-end Python `tasks.concat` checks for relational ASDM merging (#2765)."""

from pathlib import Path
from shutil import copytree

import numpy as np
import pytest
from casars import tasks, tools
from test_msconvert_formats import read_columns
from test_msexplore_formats import trial_store


def _create_asdm_subtable(ms_path: Path, name: str, desc: dict, rows: dict) -> None:
    sub_path = ms_path / name
    tb = tools.table()
    assert tb.create(str(sub_path), desc)
    nrows = len(next(iter(rows.values()))) if rows else 0
    if nrows > 0:
        tb.addrows(nrows)
        for col, values in rows.items():
            for i, val in enumerate(values):
                tb.putcell(col, i, val)
    tb.close()
    main = tools.table()
    assert main.open(str(ms_path), nomodify=False)
    main.putkeyword(name, f"Table: {sub_path}")
    main.close()


def _scalar_col(dtype: str) -> dict:
    return {"valueType": dtype, "option": 0, "maxlen": 0}


def _array_col(dtype: str) -> dict:
    return {"valueType": dtype, "option": 0, "ndim": 1, "maxlen": 0}


def _shifted_ms(tmp_path: Path, name: str, shift_s: float) -> Path:
    dest = tmp_path / name
    src = trial_store(tmp_path / f"_src_{name}", "ms_trial.ms")
    copytree(src, dest)
    if shift_s != 0.0:
        tb = tools.table()
        assert tb.open(str(dest), nomodify=False)
        for col in ("TIME", "TIME_CENTROID"):
            tb.putcol(col, tb.getcol(col) + shift_s)
        tb.close()
        obs = tools.table()
        assert obs.open(str(dest / "OBSERVATION"), nomodify=False)
        obs.putcol("TIME_RANGE", obs.getcol("TIME_RANGE") + shift_s)
        obs.close()
    return dest


def _attach_asdm(ms_path: Path, pad: str, ant: str, cfg: str, epoch: float) -> None:
    _create_asdm_subtable(
        ms_path,
        "ASDM_STATION",
        {"stationId": _scalar_col("string"), "name": _scalar_col("string")},
        {"stationId": ["Station_0"], "name": [pad]},
    )
    _create_asdm_subtable(
        ms_path,
        "ASDM_ANTENNA",
        {
            "antennaId": _scalar_col("string"),
            "stationId": _scalar_col("string"),
            "name": _scalar_col("string"),
        },
        {"antennaId": ["Antenna_0"], "stationId": ["Station_0"], "name": [ant]},
    )
    _create_asdm_subtable(
        ms_path,
        "ASDM_SBSUMMARY",
        {"sBSummaryId": _scalar_col("string"), "sbType": _scalar_col("string")},
        {"sBSummaryId": ["SBSummary_0"], "sbType": ["OBSERVATORY"]},
    )
    _create_asdm_subtable(
        ms_path,
        "ASDM_EXECBLOCK",
        {
            "execBlockId": _scalar_col("string"),
            "antennaId": _array_col("string"),
            "sBSummaryId": _scalar_col("string"),
            "configName": _scalar_col("string"),
        },
        {
            "execBlockId": ["ExecBlock_0"],
            "antennaId": [np.array(["Antenna_0"])],
            "sBSummaryId": ["SBSummary_0"],
            "configName": [cfg],
        },
    )
    _create_asdm_subtable(
        ms_path,
        "ASDM_RECEIVER",
        {
            "receiverId": _scalar_col("int"),
            "spectralWindowId": _scalar_col("string"),
            "timeInterval": _array_col("double"),
            "name": _scalar_col("string"),
        },
        {
            "receiverId": [0],
            "spectralWindowId": ["SpectralWindow_0"],
            "timeInterval": [np.array([epoch, 600.0])],
            "name": ["10GHz"],
        },
    )


def test_python_concat_merges_asdm_and_preserves_main(tmp_path: Path) -> None:
    ms_a = _shifted_ms(tmp_path, "first.ms", 0.0)
    ms_b = _shifted_ms(tmp_path, "second.ms", 3600.0)
    baseline_a = read_columns(ms_a, ("DATA", "FLAG", "WEIGHT", "TIME"))
    baseline_b = read_columns(ms_b, ("DATA", "FLAG", "WEIGHT", "TIME"))

    _attach_asdm(ms_a, "PAD_A", "DV01", "A", 4.93e9)
    _attach_asdm(ms_b, "PAD_B", "DV07", "B", 4.94e9)

    out = tmp_path / "merged.ms"
    tasks.concat(vis=[str(ms_a), str(ms_b)], concatvis=str(out))

    # Relocate output and hide original inputs to confirm relative table links.
    relocated = tmp_path / "relocated.ms"
    out.rename(relocated)
    ms_a.rename(tmp_path / "hidden_a.ms")
    ms_b.rename(tmp_path / "hidden_b.ms")

    # MAIN columns are unchanged by ASDM merging.
    merged_main = read_columns(relocated, ("DATA", "FLAG", "WEIGHT", "TIME"))
    for col in ("DATA", "FLAG", "WEIGHT", "TIME"):
        expected = np.concatenate([baseline_a[col], baseline_b[col]], axis=-1)
        np.testing.assert_array_equal(merged_main[col], expected)

    # Only conventional ASDM_* tables + v2 provenance exist.
    assert not list(relocated.glob("CASA_RS_INPUT_*"))
    tb = tools.table()
    assert tb.open(str(relocated))
    prov = tb.getkeyword("CASA_RS_ASDM_PROVENANCE")
    tb.close()
    assert prov["VERSION"] == 2
    assert prov["MODE"] == "merged"
    assert prov["ROW_MAP_TABLE"] == "CASA_RS_ASDM_PROVENANCE_ROWS"
    assert [prov["INPUTS"][k]["MS"] for k in ("INPUT_1", "INPUT_2")] == [
        "first.ms",
        "second.ms",
    ]

    # Shared SBSummary deduplicated to 1; colliding Station/Antenna/ExecBlock/Receiver remapped.
    assert tb.open(str(relocated / "ASDM_SBSUMMARY"))
    assert tb.nrows() == 1
    tb.close()

    assert tb.open(str(relocated / "ASDM_ANTENNA"))
    assert tb.nrows() == 2
    assert tb.getcol("antennaId").tolist() == ["Antenna_0", "Antenna_1"]
    assert tb.getcol("stationId").tolist() == ["Station_0", "Station_1"]
    assert tb.getcol("name").tolist() == ["DV01", "DV07"]
    tb.close()

    assert tb.open(str(relocated / "ASDM_EXECBLOCK"))
    assert tb.nrows() == 2
    assert tb.getcell("antennaId", 0).tolist() == ["Antenna_0"]
    assert tb.getcell("antennaId", 1).tolist() == ["Antenna_1"]
    assert tb.getcol("sBSummaryId").tolist() == ["SBSummary_0", "SBSummary_0"]
    tb.close()

    assert tb.open(str(relocated / "ASDM_RECEIVER"))
    assert tb.nrows() == 2
    assert tb.getcol("receiverId").tolist() == [0, 1]
    assert tb.getcol("spectralWindowId").tolist() == ["SpectralWindow_0", "SpectralWindow_1"]
    tb.close()

    assert tb.open(str(relocated / "CASA_RS_ASDM_PROVENANCE_ROWS"))
    assert tb.nrows() == 10
    tb.close()


def test_python_concat_rejects_unresolved_asdm_ref_atomically(tmp_path: Path) -> None:
    ms_a = _shifted_ms(tmp_path, "ok.ms", 0.0)
    ms_b = _shifted_ms(tmp_path, "bad.ms", 3600.0)
    _attach_asdm(ms_a, "PAD_A", "DV01", "A", 4.93e9)
    _create_asdm_subtable(
        ms_b,
        "ASDM_ANTENNA",
        {
            "antennaId": _scalar_col("string"),
            "stationId": _scalar_col("string"),
            "name": _scalar_col("string"),
        },
        {"antennaId": ["Antenna_0"], "stationId": ["Station_99"], "name": ["DV07"]},
    )

    out = tmp_path / "should_not_exist.ms"
    with pytest.raises(Exception, match="unresolved ASDM reference Station_99"):
        tasks.concat(vis=[str(ms_a), str(ms_b)], concatvis=str(out))
    assert not out.exists()
