# SPDX-License-Identifier: LGPL-3.0-or-later
"""Exercise split, mstransform, and concat across MSv2 and MSv4 pairings."""

from pathlib import Path

import numpy as np
import pytest

from casars import tasks
from casars.tools import ms, msmetadata, table

from test_msexplore_formats import trial_store


def _store_for(tmp_path: Path, fmt: str, name: str) -> Path:
    src = trial_store(tmp_path, "ms_trial.ms" if fmt == "msv2" else "ms_trial.ps.zarr")
    dst = tmp_path / f"{name}.{'ms' if fmt == 'msv2' else 'ps.zarr'}"
    if src != dst:
        import shutil

        shutil.copytree(src, dst)
    return dst


def _shift_times(msv2_path: Path, delta_s: float) -> None:
    tb = table()
    assert tb.open(str(msv2_path), nomodify=False)
    try:
        tb.putcol("TIME", tb.getcol("TIME") + delta_s)
        tb.putcol("TIME_CENTROID", tb.getcol("TIME_CENTROID") + delta_s)
    finally:
        tb.close()


@pytest.mark.parametrize("informat", ("msv2", "msv4"))
@pytest.mark.parametrize("outformat", ("msv2", "msv4"))
def test_split_all_four_format_pairings(tmp_path, informat, outformat):
    src = _store_for(tmp_path, informat, f"split_in_{informat}_{outformat}")
    out = tmp_path / f"split_out_{informat}_{outformat}.{'ms' if outformat == 'msv2' else 'ps.zarr'}"
    tasks.split(
        vis=str(src),
        outputvis=str(out),
        datacolumn="data",
        spw="0:1~4",
        width=2,
        keepflags=True,
        outformat=outformat,
    )
    assert out.exists()
    summary = tasks.flagdata(vis=str(out), mode="summary", spwchan=True)
    # 120 rows * 2 averaged channels * 4 correlations = 960 samples.
    assert summary["total"] == 960
    assert len(summary["spw:channel"]) == 2
    if outformat == "msv4":
        assert (out / "zarr.json").is_file()
    else:
        assert (out / "table.dat").is_file()


@pytest.mark.parametrize("informat", ("msv2", "msv4"))
@pytest.mark.parametrize("outformat", ("msv2", "msv4"))
def test_mstransform_all_four_format_pairings(tmp_path, informat, outformat):
    src = _store_for(tmp_path, informat, f"xform_in_{informat}_{outformat}")
    out = tmp_path / f"xform_out_{informat}_{outformat}.{'ms' if outformat == 'msv2' else 'ps.zarr'}"
    tasks.mstransform(
        vis=str(src),
        outputvis=str(out),
        datacolumn="data",
        chanaverage=True,
        chanbin=2,
        timeaverage=True,
        timebin="20s",
        hanning=True,
        outformat=outformat,
    )
    assert out.exists()
    md = msmetadata()
    assert md.open(str(out))
    try:
        assert md.nchan(0) == 4
        assert len(md.timesforscans(md.scannumbers())) == 7
    finally:
        md.done()
    summary = tasks.flagdata(vis=str(out), mode="summary")
    assert summary["total"] > 0


def test_concat_all_four_pairings_mixed_inputs_and_inplace(tmp_path):
    v2_a = _store_for(tmp_path, "msv2", "cat_a")
    v2_b_src = _store_for(tmp_path, "msv2", "cat_b_src")
    _shift_times(v2_b_src, 3600.0)
    v4_a = _store_for(tmp_path, "msv4", "cat_v4_a")
    v4_b = tmp_path / "cat_v4_b.ps.zarr"
    tasks.msconvert(vis=str(v2_b_src), outputvis=str(v4_b), outformat="msv4")

    for label, inputs, outfmt, target_name in (
        ("v2_to_v2", [v2_a, v2_b_src], "msv2", "out_v2_v2.ms"),
        ("v2_to_v4", [v2_a, v2_b_src], "msv4", "out_v2_v4.ps.zarr"),
        ("v4_to_v2", [v4_a, v4_b], "msv2", "out_v4_v2.ms"),
        ("v4_to_v4", [v4_a, v4_b], "msv4", "out_v4_v4.ps.zarr"),
        ("mixed_to_v4", [v2_a, v4_b], "msv4", "out_mixed_v4.ps.zarr"),
    ):
        out = tmp_path / target_name
        tasks.concat(
            vis=[str(p) for p in inputs],
            concatvis=str(out),
            outformat=outfmt,
            visweightscale=[1.0, 2.0],
        )
        summary = tasks.flagdata(vis=str(out), mode="summary")
        assert summary["total"] == 2 * 3840, label

    # In-place append into an existing MSv4 store preserves format and checks conflicting outformat.
    inplace = _store_for(tmp_path, "msv4", "inplace_v4")
    with pytest.raises(tasks.TaskParameterError) as conflict:
        tasks.run("concat", vis=[str(v4_b)], concatvis=str(inplace), outformat="msv2")
    assert conflict.value.completion.parameter == "outformat"

    tasks.concat(vis=[str(v4_b)], concatvis=str(inplace), visweightscale=[1.5])
    assert tasks.flagdata(vis=str(inplace), mode="summary")["total"] == 2 * 3840


def test_transform_msv4_c6_refusals(tmp_path):
    v4 = _store_for(tmp_path, "msv4", "c6_in")
    for name, extra in (
        ("docallib", dict(docallib=True, callib="missing.txt", outputvis=str(tmp_path / "no_cal.ps.zarr"))),
        ("createmms", dict(createmms=True, outputvis=str(tmp_path / "no_mms.ps.zarr"))),
        ("taql", dict(taql="ANTENNA1 == 0", outputvis=str(tmp_path / "no_taql.ps.zarr"))),
        ("usewtspectrum", dict(usewtspectrum=True, outformat="msv2", outputvis=str(tmp_path / "no_wtspec.ms"))),
    ):
        with pytest.raises(tasks.TaskParameterError) as refusal:
            tasks.run("mstransform", vis=str(v4), **extra)
        assert refusal.value.completion.parameter == name
