# SPDX-License-Identifier: LGPL-3.0-or-later

import json
import shutil
from contextlib import closing
from pathlib import Path

import numpy as np
import pytest
from _ms_fixtures import (
    opened,
    prepare_multi_spw_stores,
    prepare_store,
    read_columns,
    trial_store,
    uncompressed_trial_msv4,
    zarr_metadata,
)
from casars import tasks, tools
from test_fluxscale_formats import snapshot_tree


def _normalized_rms(actual, expected):
    diff = actual - expected
    denom = np.sqrt(np.mean(np.abs(expected) ** 2))
    return float(np.sqrt(np.mean(np.abs(diff) ** 2)) / max(denom, 1e-12))


def _partition_dir(store):
    for child in sorted(Path(store).iterdir()):
        if child.is_dir() and (child / "VISIBILITY").is_dir():
            return child
    raise AssertionError(f"no MSv4 partition directory under {store}")


def _read_msv2_main(ms_path, sort_by_key=False):
    table = tools.table()
    assert table.open(str(ms_path))
    try:
        cols = set(table.colnames())
        data = table.getcol("DATA")
        corrected = table.getcol("CORRECTED_DATA") if "CORRECTED_DATA" in cols else None
        model = table.getcol("MODEL_DATA") if "MODEL_DATA" in cols else None
        flag = table.getcol("FLAG")
        weight = table.getcol("WEIGHT_SPECTRUM") if "WEIGHT_SPECTRUM" in cols else table.getcol("WEIGHT")
        if sort_by_key:
            order = np.lexsort((
                table.getcol("ANTENNA2"),
                table.getcol("ANTENNA1"),
                table.getcol("FIELD_ID"),
                table.getcol("DATA_DESC_ID"),
                table.getcol("TIME"),
            ))
            data = data[..., order]
            corrected = corrected[..., order] if corrected is not None else None
            model = model[..., order] if model is not None else None
            flag = flag[..., order]
            weight = weight[..., order]
        return {
            "data": data,
            "corrected": corrected,
            "model": model,
            "flag": flag,
            "weight": weight,
        }
    finally:
        assert table.close()


def test_clearcal_delmod_uvsub_formats(tmp_path, monkeypatch):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ms")
    prepare_store(tmp_path, monkeypatch, "ms_trial.ps.zarr")

    tasks.clearcal(vis="ms_trial.ms", addmodel=True)
    tasks.clearcal(vis="ms_trial.ps.zarr", addmodel=True)

    part = _partition_dir("ms_trial.ps.zarr")
    assert (part / "VISIBILITY_CORRECTED").is_dir()
    assert (part / "VISIBILITY_MODEL").is_dir()

    tasks.msconvert(vis="ms_trial.ps.zarr", outputvis="clear_rt.ms", outformat="msv2")
    v2 = _read_msv2_main("ms_trial.ms")
    v4 = _read_msv2_main("clear_rt.ms")
    assert _normalized_rms(v4["corrected"], v2["corrected"]) < 1e-6
    assert _normalized_rms(v4["model"], v2["model"]) < 1e-6

    # uvsub subtracts and reverse=True restores.
    tasks.uvsub(vis="ms_trial.ms")
    tasks.uvsub(vis="ms_trial.ps.zarr")
    tasks.msconvert(vis="ms_trial.ps.zarr", outputvis="uvsub_rt.ms", outformat="msv2")
    v2_sub = _read_msv2_main("ms_trial.ms")
    v4_sub = _read_msv2_main("uvsub_rt.ms")
    assert _normalized_rms(v4_sub["corrected"], v2_sub["corrected"]) < 1e-6

    tasks.uvsub(vis="ms_trial.ms", reverse=True)
    tasks.uvsub(vis="ms_trial.ps.zarr", reverse=True)
    tasks.msconvert(vis="ms_trial.ps.zarr", outputvis="uvadd_rt.ms", outformat="msv2")
    v4_restored = _read_msv2_main("uvadd_rt.ms")
    assert _normalized_rms(v4_restored["corrected"], v4["corrected"]) < 1e-6

    # delmod refuses otf=True cleanly, removes model group with scr=True.
    before = snapshot_tree("ms_trial.ps.zarr")
    with pytest.raises(tasks.TaskParameterError, match="virtual-model OTF") as refusal:
        tasks.delmod(vis="ms_trial.ps.zarr", otf=True, scr=False)
    assert refusal.value.completion.parameter == "otf"
    assert snapshot_tree("ms_trial.ps.zarr") == before
    assert (part / "VISIBILITY_MODEL").is_dir()

    tasks.delmod(vis="ms_trial.ps.zarr", otf=False, scr=True)
    assert not (part / "VISIBILITY_MODEL").exists()


@pytest.mark.parametrize("calwt,scale", [([True, False], 16), ([False, True], 1 / 256), (False, 1)])
def test_uvsub_uses_calibrated_visibilities_and_preserves_table_weights(tmp_path, calwt, scale):
    source = trial_store(tmp_path, "ms_trial.ms")
    store = tmp_path / "model.ps.zarr"
    tasks.clearcal(vis=source, addmodel=True)
    with opened(source, writable=True) as table:
        corr, chan, row = np.indices(table.getcol("DATA").shape)
        # Binary fractions give an exact residual and an exact reverse addition.
        data = 3 + row + (chan + 1) * 1j
        model = (corr + 1) * (chan - 1j * row) / 8
        assert table.putcol("DATA", data)
        assert table.putcol("MODEL_DATA", model)
        flags = table.getcol("FLAG")
        weights = table.getcol("WEIGHT")
    tasks.msconvert(vis=source, outputvis=store, outformat="msv4")

    # Each antenna gain g divides the baseline by g**2. Only tables
    # selected by calwt multiply its inverse variance by g**4.
    gains = [str(tmp_path / name) for name in ("first.cal", "second.cal")]
    for path, amplitude in zip(gains, [2.0, 0.25], strict=True):
        tasks.gencal(vis=source, caltable=path, caltype="amp", parameter=[amplitude])

    for path in (source, store):
        tasks.applycal(vis=path, gaintable=gains, calwt=calwt, applymode="calonly")
        for reverse, expected in ((False, 4 * data - model), (True, 4 * data)):
            tasks.uvsub(vis=path, reverse=reverse)
            with closing(tools.ms()) as ms:
                assert ms.open(str(path))
                result = ms.getdata(["data", "corrected_data", "model_data", "weight", "flag"])
            np.testing.assert_array_equal(result["corrected_data"], expected)
            np.testing.assert_array_equal(result["data"], data)
            np.testing.assert_array_equal(result["model_data"], model)
            np.testing.assert_array_equal(result["flag"], flags)
            np.testing.assert_allclose(result["weight"], weights * scale, rtol=3e-7)


@pytest.mark.parametrize("group", ["base", "raw"])
def test_uvsub_initializes_a_fresh_msv4_corrected_group(tmp_path, monkeypatch, group):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ms")
    prepare_store(tmp_path, monkeypatch, "ms_trial.ps.zarr")
    original = _read_msv2_main("ms_trial.ms", sort_by_key=True)
    part = _partition_dir("ms_trial.ps.zarr")
    assert not (part / "VISIBILITY_CORRECTED").exists()
    assert not (part / "VISIBILITY_MODEL").exists()

    metadata = part / "zarr.json"
    if group == "raw":
        document = json.loads(metadata.read_text())
        groups = document["attributes"]["data_groups"]
        groups["raw"] = groups.pop("base")
        metadata.write_text(json.dumps(document))
    tasks.uvsub(vis="ms_trial.ps.zarr")
    document = json.loads(metadata.read_text())
    groups = document["attributes"]["data_groups"]
    assert group in groups
    assert groups["corrected"]["correlated_data"] == "VISIBILITY_CORRECTED"
    if group == "raw":
        # The MSv2 export maps a group named base to its required DATA column.
        groups["base"] = groups.pop("raw")
        metadata.write_text(json.dumps(document))
    tasks.msconvert(vis="ms_trial.ps.zarr", outputvis="fresh_uvsub.ms", outformat="msv2")
    updated = _read_msv2_main("fresh_uvsub.ms", sort_by_key=True)
    np.testing.assert_array_equal(updated["data"], original["data"])
    np.testing.assert_array_equal(updated["flag"], original["flag"])
    unit_point = np.array([1, 0, 0, 1], dtype=np.complex64)[:, None, None]
    np.testing.assert_allclose(updated["corrected"], original["data"] - unit_point)
    assert not (part / "VISIBILITY_MODEL").exists()


@pytest.mark.parametrize("legacy", [False, True])
def test_ft_creates_a_fresh_msv4_model_group(tmp_path, monkeypatch, legacy):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ms")
    prepare_store(tmp_path, monkeypatch, "ms_trial.ps.zarr")
    assert not (_partition_dir("ms_trial.ps.zarr") / "VISIBILITY_MODEL").exists()

    fields = tools.table()
    assert fields.open("ms_trial.ms/FIELD")
    longitude, latitude = fields.getcell("PHASE_DIR", 0)[:, 0]
    assert fields.close()
    point = tools.componentlist()
    assert point.addcomponent(
        flux=2.0, fluxunit="Jy", dir=f"J2000 {longitude}rad {latitude}rad",
        shape="point", freq="1.4GHz"
    )
    assert point.rename("point.cl")
    assert point.close()
    for store in ("ms_trial.ms", "ms_trial.ps.zarr"):
        if legacy:
            imager = tools.imager()
            assert imager.open(store, usescratch=True)
            try:
                assert imager.selectvis(field="0")
                assert imager.ft(complist="point.cl")
            finally:
                imager.close()
        else:
            tasks.ft(vis=store, field="0", complist="point.cl", usescratch=True)

    assert (_partition_dir("ms_trial.ps.zarr") / "VISIBILITY_MODEL").is_dir()
    tasks.msconvert(vis="ms_trial.ps.zarr", outputvis="first_ft.ms", outformat="msv2")
    reference = _read_msv2_main("ms_trial.ms", sort_by_key=True)
    actual = _read_msv2_main("first_ft.ms", sort_by_key=True)
    np.testing.assert_array_equal(actual["flag"], reference["flag"])
    assert np.max(np.abs(reference["model"])) > 1.5
    np.testing.assert_allclose(actual["model"], reference["model"], rtol=1e-5, atol=1e-6)


def _collapsed_weight(readback):
    weight = readback["weight"]
    if weight.ndim == 3:
        # Uniform per-channel MSv2 WEIGHT_SPECTRUM matches scalar MSv2 WEIGHT on every channel.
        assert np.allclose(weight, weight[:, :1, :], rtol=1e-6, atol=1e-6)
        return weight[:, 0, :]
    return weight


@pytest.mark.parametrize(("mode", "expected"), [("ones", 1.0), ("nyq", 2 * 128e6 * 10.0)])
def test_initweights_preserves_gaps_in_partly_populated_msv4_spectra(tmp_path, mode, expected):
    # ms_trial has 10 s cross-correlations with 128 MHz effective bandwidth.
    store = uncompressed_trial_msv4(tmp_path)
    partition = _partition_dir(store)
    weights = partition / "WEIGHT" / "c/0/0/0/0"
    flags = partition / "FLAG" / "c/0/0/0/0"
    shape = zarr_metadata(partition / "WEIGHT")["shape"]
    values = np.fromfile(weights, dtype="<f4").reshape(shape)
    mask = np.fromfile(flags, dtype=np.uint8).reshape(shape)
    values.fill(7.0)
    # First- and later-channel gaps in different products, next to a flagged zero weight.
    values.view("<u4")[0, 0, [0, 1], [0, 1]] = 0x7FC00003
    values[0, 0, 1, 0] = 0.0
    mask[0, 0, :2, :2] = 1
    values.tofile(weights)
    mask.tofile(flags)

    tasks.initweights(vis=store, wtmode=mode, dowtsp=True)

    values[np.isfinite(values)] = expected
    assert weights.read_bytes() == values.tobytes()
    assert flags.read_bytes() == mask.tobytes()


def test_initweights_and_statwt_formats(tmp_path, monkeypatch):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ms")
    prepare_store(tmp_path, monkeypatch, "ms_trial.ps.zarr")

    tasks.initweights(vis="ms_trial.ms", wtmode="ones", dowtsp=True)
    tasks.initweights(vis="ms_trial.ps.zarr", wtmode="ones", dowtsp=True)
    tasks.msconvert(vis="ms_trial.ps.zarr", outputvis="ones_rt.ms", outformat="msv2")
    assert _normalized_rms(
        _collapsed_weight(_read_msv2_main("ones_rt.ms")),
        _collapsed_weight(_read_msv2_main("ms_trial.ms")),
    ) < 1e-6

    tasks.initweights(vis="ms_trial.ms", wtmode="nyq", dowtsp=True)
    tasks.initweights(vis="ms_trial.ps.zarr", wtmode="nyq", dowtsp=True)
    tasks.msconvert(vis="ms_trial.ps.zarr", outputvis="nyq_rt.ms", outformat="msv2")
    assert _normalized_rms(
        _collapsed_weight(_read_msv2_main("nyq_rt.ms")),
        _collapsed_weight(_read_msv2_main("ms_trial.ms")),
    ) < 1e-5

    before = snapshot_tree("ms_trial.ps.zarr")
    with pytest.raises(AssertionError, match="MSv4 stores only support initweights wtmode"):
        tasks.initweights(vis="ms_trial.ps.zarr", wtmode="sigma")
    assert snapshot_tree("ms_trial.ps.zarr") == before

    # statwt preview leaves store untouched, mutating mode matches MSv2 summary & weights.
    prev_v2 = tasks.statwt(vis="ms_trial.ms", datacolumn="data", preview=True)
    prev_v4 = tasks.statwt(vis="ms_trial.ps.zarr", datacolumn="data", preview=True)
    assert snapshot_tree("ms_trial.ps.zarr") == before
    assert prev_v4["mean"] == pytest.approx(prev_v2["mean"], rel=1e-5)
    assert prev_v4["variance"] == pytest.approx(prev_v2["variance"], rel=1e-5)

    run_v2 = tasks.statwt(vis="ms_trial.ms", datacolumn="data", flagbackup=False)
    run_v4 = tasks.statwt(vis="ms_trial.ps.zarr", datacolumn="data", flagbackup=False)
    assert run_v4["mean"] == pytest.approx(run_v2["mean"], rel=1e-5)
    assert run_v4["variance"] == pytest.approx(run_v2["variance"], rel=1e-5)

    tasks.msconvert(vis="ms_trial.ps.zarr", outputvis="statwt_rt.ms", outformat="msv2")
    assert _normalized_rms(
        _collapsed_weight(_read_msv2_main("statwt_rt.ms")),
        _collapsed_weight(_read_msv2_main("ms_trial.ms")),
    ) < 1e-5


@pytest.mark.parametrize("store", ["ms_trial.ms", "ms_trial.ps.zarr"])
def test_statwt_one_sample_per_bin_flags_every_visibility(tmp_path, store):
    source = trial_store(tmp_path, store)
    # Each baseline has one sample per timestamp and channel. minsamp defaults to 2.
    summary = tasks.statwt(vis=source, datacolumn="data", chanbin=1, flagbackup=False)
    assert summary["mean"] == summary["variance"] == 0
    with closing(tools.ms()) as reader:
        assert reader.open(str(source))
        result = reader.getdata(["weight", "flag"])
    assert result["flag"].shape == (4, 8, 120)
    assert result["flag"].all()
    assert result["weight"].shape == (4, 120)
    assert not result["weight"].any()


def test_statwt_fit_channels_set_distinct_weights_in_both_formats(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    store = tmp_path / "channels.ps.zarr"
    with opened(source, writable=True) as table:
        corr, chan, _ = np.indices(table.getcol("DATA").shape)
        # Each bin has three line-free channels followed by a large outlier.
        data = (1 + 2j) * (1 + corr) * np.array([0, 1, 2, 82, 0, 2, 4, 57])[chan]
        assert table.putcol("DATA", data)
        assert table.putcol("FLAG", np.zeros_like(data, dtype=bool))
    tasks.msconvert(vis=source, outputvis=store, outformat="msv4", codec="none")

    # For corr 0, population variances of [0, 1, 2] and [0, 2, 4] are
    # 2/3 and 8/3. Inverse mean variance is 0.6, and doubling data quarters it.
    expected = np.where(chan < 4, 0.6, 0.15) / (1 + corr) ** 2
    for path in (source, store):
        summary = tasks.statwt(
            vis=path, datacolumn="data", chanbin=4, fitspw="0:0~2;4~6", flagbackup=False
        )
        assert summary["mean"] == pytest.approx(expected.mean(), rel=1e-6)
        assert summary["variance"] == pytest.approx(expected.var(ddof=1), rel=1e-6)

    columns = read_columns(source, ["WEIGHT_SPECTRUM", "FLAG"])
    np.testing.assert_allclose(columns["WEIGHT_SPECTRUM"], expected, rtol=1e-6)
    assert not columns["FLAG"].any()
    # ms.getdata('weight') collapses channels. Read the uncompressed MSv4 grid.
    part = _partition_dir(store)
    layout = zarr_metadata(part / "WEIGHT")
    assert layout["shape"] == [12, 10, 8, 4]
    assert [codec["name"] for codec in layout["codecs"]] == ["bytes"]
    weights = np.fromfile(part / "WEIGHT/c/0/0/0/0", dtype="<f4").reshape(layout["shape"])
    flags = np.fromfile(part / "FLAG/c/0/0/0/0", dtype=bool).reshape(layout["shape"])
    np.testing.assert_allclose(weights.reshape(-1, 8, 4).T, expected, rtol=1e-6)
    assert not flags.any()


def test_setjy_ft_uvmodelfit_and_accor_formats(tmp_path, monkeypatch):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ms")
    prepare_store(tmp_path, monkeypatch, "ms_trial.ps.zarr")

    # setjy manual requires usescratch=True on MSv4
    with pytest.raises((ValueError, RuntimeError), match="usescratch"):
        tasks.setjy(
            vis="ms_trial.ps.zarr",
            field="0",
            fluxdensity=[2.5, 0.0, 0.0, 0.0],
            standard="manual",
            usescratch=False,
        )

    v2_flux = tasks.setjy(
        vis="ms_trial.ms",
        field="0",
        fluxdensity=[2.5, 0.0, 0.0, 0.0],
        standard="manual",
        usescratch=True,
    )
    v4_flux = tasks.setjy(
        vis="ms_trial.ps.zarr",
        field="0",
        fluxdensity=[2.5, 0.0, 0.0, 0.0],
        standard="manual",
        usescratch=True,
    )
    assert v4_flux["0"]["0"]["fluxd"] == pytest.approx(v2_flux["0"]["0"]["fluxd"], rel=1e-6)

    tasks.msconvert(vis="ms_trial.ps.zarr", outputvis="setjy_rt.ms", outformat="msv2")
    assert _normalized_rms(
        _read_msv2_main("setjy_rt.ms")["model"],
        _read_msv2_main("ms_trial.ms")["model"],
    ) < 1e-6

    # uvmodelfit fits identical componentlist parameters on MSv2 and MSv4
    tasks.clearcal(vis="ms_trial.ms", addmodel=False)
    tasks.clearcal(vis="ms_trial.ps.zarr", addmodel=False)
    assert (
        tasks.uvmodelfit(
            vis="ms_trial.ms", comptype="P", sourcepar=[1.0, 0.0, 0.0], niter=3, outfile="fit_v2.cl"
        )
        is None
    )
    assert (
        tasks.uvmodelfit(
            vis="ms_trial.ps.zarr",
            comptype="P",
            sourcepar=[1.0, 0.0, 0.0],
            niter=3,
            outfile="fit_v4.cl",
        )
        is None
    )
    cl = tools.componentlist()
    assert cl.open("fit_v2.cl")
    rec_v2 = cl.torecord()
    assert cl.close()
    assert cl.open("fit_v4.cl")
    rec_v4 = cl.torecord()
    assert cl.close()
    assert np.allclose(
        rec_v4["component0"]["flux"]["value"],
        rec_v2["component0"]["flux"]["value"],
        rtol=1e-5,
        atol=1e-6,
    )
    assert np.allclose(
        rec_v4["component0"]["shape"]["direction"]["m0"]["value"],
        rec_v2["component0"]["shape"]["direction"]["m0"]["value"],
        rtol=1e-6,
        atol=1e-10,
    )
    assert np.allclose(
        rec_v4["component0"]["shape"]["direction"]["m1"]["value"],
        rec_v2["component0"]["shape"]["direction"]["m1"]["value"],
        rtol=1e-6,
        atol=1e-10,
    )

    # uvmodelfit reads per-channel MSv4 WEIGHT rather than dropping samples when channel 0 is 0
    ws_ms = "uvmodelfit_ws.ms"
    shutil.copytree("ms_trial.ms", ws_ms)
    tasks.initweights(vis=ws_ms, wtmode="ones", dowtsp=True)
    table = tools.table()
    assert table.open(ws_ms, nomodify=False)
    try:
        ws = np.full(table.getcol("DATA").shape, 2.0, dtype=np.float32)
        ws[:, 0, :] = 0.0
        assert table.putcol("WEIGHT_SPECTRUM", ws)
    finally:
        assert table.close()
    tasks.msconvert(vis=ws_ms, outputvis="uvmodelfit_ws.ps.zarr", outformat="msv4", withpointing=False)
    # MSv2 uvmodelfit reads scalar WEIGHT rather than WEIGHT_SPECTRUM, so flag channel 0 on ws_ms
    # to match MSv4's exclusion of channel 0 via per-channel WEIGHT[:, 0, :] == 0.0.
    assert table.open(ws_ms, nomodify=False)
    try:
        flags = table.getcol("FLAG")
        flags[:, 0, :] = True
        assert table.putcol("FLAG", flags)
    finally:
        assert table.close()
    tasks.uvmodelfit(vis=ws_ms, comptype="P", sourcepar=[1.0, 0.0, 0.0], niter=3, outfile="fit_ws_v2.cl")
    tasks.uvmodelfit(
        vis="uvmodelfit_ws.ps.zarr",
        comptype="P",
        sourcepar=[1.0, 0.0, 0.0],
        niter=3,
        outfile="fit_ws_v4.cl",
    )
    assert cl.open("fit_ws_v2.cl")
    rec_ws_v2 = cl.torecord()
    assert cl.close()
    assert cl.open("fit_ws_v4.cl")
    rec_ws_v4 = cl.torecord()
    assert cl.close()
    assert np.allclose(
        rec_ws_v4["component0"]["flux"]["value"],
        rec_ws_v2["component0"]["flux"]["value"],
        rtol=1e-5,
        atol=1e-6,
    )
    assert np.allclose(
        rec_ws_v4["component0"]["shape"]["direction"]["m0"]["value"],
        rec_ws_v2["component0"]["shape"]["direction"]["m0"]["value"],
        rtol=1e-5,
        atol=1e-8,
    )
    assert np.allclose(
        rec_ws_v4["component0"]["shape"]["direction"]["m1"]["value"],
        rec_ws_v2["component0"]["shape"]["direction"]["m1"]["value"],
        rtol=1e-5,
        atol=1e-8,
    )

    # accor solves on autocorrelation rows on un-modeled stores, and refuses MSv4 with a model group
    with pytest.raises((ValueError, RuntimeError), match="model data group"):
        tasks.accor(vis="ms_trial.ps.zarr", caltable="accor_refused.cal", solint="60s")

    accor_dir = tmp_path / "accor_clean"
    accor_dir.mkdir()
    prepare_store(accor_dir, monkeypatch, "ms_trial.ms")
    table = tools.table()
    assert table.open("ms_trial.ms", nomodify=False)
    try:
        for row in range(5):
            assert table.putcell("ANTENNA1", row, row)
            assert table.putcell("ANTENNA2", row, row)
            assert table.putcell("UVW", row, np.zeros(3))
            shape = table.getcell("DATA", row).shape
            scale = np.full(shape, 1.5 + 0.25 * row, dtype=np.complex64)
            assert table.putcell("DATA", row, scale)
            assert table.putcell("FLAG", row, np.zeros(shape, dtype=bool))
    finally:
        assert table.close()
    tasks.msconvert(vis="ms_trial.ms", outputvis="accor.ps.zarr", outformat="msv4", withpointing=False)
    tasks.accor(vis="ms_trial.ms", caltable="accor_v2.cal", solint="60s")
    tasks.accor(vis="accor.ps.zarr", caltable="accor_v4.cal", solint="60s")
    assert table.open("accor_v2.cal")
    cparam_v2 = table.getcol("CPARAM")
    assert table.close()
    assert table.open("accor_v4.cal")
    cparam_v4 = table.getcol("CPARAM")
    assert table.close()
    assert _normalized_rms(cparam_v4, cparam_v2) < 1e-5
    monkeypatch.chdir(tmp_path)

    # ft with complist requires usescratch=True
    with pytest.raises((ValueError, RuntimeError), match="usescratch"):
        tasks.ft(vis="ms_trial.ps.zarr", complist="fit_v4.cl", usescratch=False)
    tasks.ft(vis="ms_trial.ms", complist="fit_v4.cl", usescratch=True)
    tasks.ft(vis="ms_trial.ps.zarr", complist="fit_v4.cl", usescratch=True)
    tasks.msconvert(vis="ms_trial.ps.zarr", outputvis="ft_rt.ms", outformat="msv2")
    assert _normalized_rms(
        _read_msv2_main("ft_rt.ms")["model"],
        _read_msv2_main("ms_trial.ms")["model"],
    ) < 1e-6

    # Multi-field catalog setjy skips UnknownSource target fields cleanly on MSv4
    mf_v2, _ = prepare_multi_spw_stores(tmp_path / "mf_setjy", monkeypatch)
    mf_dir = tmp_path / "mf_setjy"
    table = tools.table()
    assert table.open(f"{mf_dir}/{mf_v2}/FIELD", nomodify=False)
    try:
        # Set field 0 to recognized catalog source 3C286, field 1 to unknown source
        assert table.putcell("NAME", 0, "3C286")
        assert table.putcell("PHASE_DIR", 0, np.array([[3.5298], [0.5325]]))
        assert table.putcell("NAME", 1, "unknown_science_target")
    finally:
        assert table.close()
    mf_v4 = "mf_setjy.ps.zarr"
    tasks.msconvert(vis=mf_v2, outputvis=mf_v4, outformat="msv4", withpointing=False)
    sj_v2 = tasks.setjy(vis=mf_v2, field="", standard="Perley-Butler 2010", usescratch=True)
    sj_v4 = tasks.setjy(vis=mf_v4, field="", standard="Perley-Butler 2010", usescratch=True)
    assert sj_v4["0"]["0"]["fluxd"] == pytest.approx(sj_v2["0"]["0"]["fluxd"], rel=1e-6)
    tasks.msconvert(vis=mf_v4, outputvis="mf_setjy_rt.ms", outformat="msv2")
    assert _normalized_rms(
        _read_msv2_main("mf_setjy_rt.ms", sort_by_key=True)["model"],
        _read_msv2_main(mf_v2, sort_by_key=True)["model"],
    ) < 1e-5
    monkeypatch.chdir(tmp_path)


def test_msv4_calibration_typed_refusals(tmp_path, monkeypatch):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ps.zarr")
    Path("dummy.antab").write_text("")
    before = snapshot_tree("ms_trial.ps.zarr")

    for call, expected_text in [
        (lambda: tasks.wvrgcal(vis="ms_trial.ps.zarr", caltable="wvr.cal"), "MSv2"),
        (lambda: tasks.pccor(vis="ms_trial.ps.zarr", pccor_caltable="pccor.cal"), "MSv2"),
        (
            lambda: tasks.appendantab(vis="ms_trial.ps.zarr", outvis="out.ms", antab="dummy.antab"),
            "one gain per station",
        ),
        (lambda: tasks.polcal(vis="ms_trial.ps.zarr", caltable="pol.cal"), "MSv2"),
        (lambda: tasks.blcal(vis="ms_trial.ps.zarr", caltable="bl.cal", parang=True), "MSv4"),
        (lambda: tasks.fringefit(vis="ms_trial.ps.zarr", caltable="ff.cal"), "MSv2"),
        (
            lambda: tasks.getjyperkalma(vis="ms_trial.ps.zarr", caltable="jy.cal", endpoint="asdm"),
            "MSv2",
        ),
        (lambda: tasks.sdcal(infile="ms_trial.ps.zarr", calmode="ps", outfile="sd.cal"), "MSv2"),
        (lambda: tasks.sdgaincal(infile="ms_trial.ps.zarr", outfile="sdg.cal"), "MSv2"),
        (lambda: tasks.sdatmcor(infile="ms_trial.ps.zarr", outfile="sdatm.ms"), "ASDM_CALATMOSPHERE.*ASDM_CALWVR"),
        (lambda: tasks.sdbaseline(infile="ms_trial.ps.zarr", outfile="sdbl.ms"), "MSv2"),
        (lambda: tasks.sdfit(infile="ms_trial.ps.zarr", outfile="sdfit.txt"), "MSv2"),
        (lambda: tasks.sdsmooth(infile="ms_trial.ps.zarr", outfile="sdsmooth.ms"), "MSv2"),
    ]:
        with pytest.raises((AssertionError, ValueError, RuntimeError), match=expected_text):
            call()

    assert snapshot_tree("ms_trial.ps.zarr") == before


@pytest.mark.parametrize("freqdep,solint", [(False, "inf"), (True, "60s")])
def test_blcal_paired_stores(tmp_path, monkeypatch, freqdep, solint):
    tables = []
    for store in ("ms_trial.ms", "ms_trial.ps.zarr"):
        prepare_store(tmp_path, monkeypatch, store)
        output = store + ".blcal"
        tasks.blcal(vis=store, caltable=output, freqdep=freqdep, solint=solint)
        table = tools.table()
        assert table.open(output)
        try:
            assert table.nrows() > 0
            cols = {name: table.getcol(name) for name in (
                "TIME", "ANTENNA1", "ANTENNA2", "FIELD_ID", "SPECTRAL_WINDOW_ID",
                "SCAN_NUMBER", "FLAG", "CPARAM", "PARAMERR", "SNR")}
            assert not any(table.iscelldefined("WEIGHT", r) for r in range(table.nrows()))
        finally:
            table.close()
        assert table.open(output + "/SPECTRAL_WINDOW")
        try:
            cols["CHAN_FREQ"] = table.getcell("CHAN_FREQ", 0)
        finally:
            table.close()
        tables.append(cols)
    assert not tables[0]["FLAG"].all()
    for key, expected in tables[0].items():
        if key in ("CPARAM", "WEIGHT", "SNR"):
            np.testing.assert_allclose(tables[1][key], expected, rtol=1e-5, atol=1e-6, err_msg=key)
        else:
            np.testing.assert_array_equal(tables[1][key], expected, err_msg=key)


def test_plotweather_seasonal_model_uses_persisted_windows(tmp_path, monkeypatch):
    native, store = prepare_multi_spw_stores(tmp_path, monkeypatch)
    expected = tasks.plotweather(vis=native, doPlot=False)
    assert len(expected) == 2
    actual = tasks.plotweather(vis=store, plotName="seasonal.png")
    np.testing.assert_allclose(actual, expected, rtol=1e-12, atol=0)
    assert not Path("seasonal.png").exists()

    # Never silently treat a station dataset as missing.
    station = _partition_dir(store) / "weather_xds"
    station.mkdir()
    with pytest.raises(tasks.TaskParameterError, match="station weather") as failure:
        tasks.plotweather(vis=store, doPlot=False)
    assert failure.value.completion.parameter == "vis"


def test_local_jyperk_factors_match_persisted_antennas_and_windows(tmp_path, monkeypatch):
    monkeypatch.delenv("JYPERKDB_URL", raising=False)
    native, store = prepare_multi_spw_stores(tmp_path, monkeypatch)
    table = tools.table()
    assert table.open(f"{native}/ANTENNA")
    try:
        antenna = table.getcell("NAME", 0)
    finally:
        table.close()
    factors = Path("jy.csv")
    factors.write_text(
        "MS,Antenna,Spw,Polarization,Factor\n"
        f"unrelated.ms,{antenna},0,I,16\n"
        + "".join(f"{Path(vis).name},{antenna},0,I,4\n{Path(vis).name},{antenna},1,I,9\n"
                  for vis in (native, store))
    )

    def gains(vis, output, **kwargs):
        function = tasks.gencal if kwargs else tasks.getjyperkalma
        function(vis=vis, caltable=output, infile=str(factors), **kwargs)
        assert table.open(output)
        try:
            return {key: table.getcol(key) for key in
                    ("ANTENNA1", "SPECTRAL_WINDOW_ID", "CPARAM", "FLAG", "TIME")}
        finally:
            table.close()

    expected = gains(native, "native.cal")
    for window, gain in enumerate((0.5, 1 / 3)):
        rows = (expected["ANTENNA1"] == 0) & (expected["SPECTRAL_WINDOW_ID"] == window)
        assert rows.any()
        np.testing.assert_allclose(expected["CPARAM"][..., rows], gain, rtol=1e-6)
    for actual in (gains(store, "v4.cal"), gains(store, "gencal.cal", caltype="jyperk")):
        for key, value in expected.items():
            np.testing.assert_array_equal(actual[key], value, err_msg=key)

    with pytest.raises(tasks.TaskParameterError, match="service"):
        tasks.getjyperkalma(vis=store, caltable="remote.cal", infile=str(factors),
                            backup_hosts=["https://example.invalid"])
    assert not Path("remote.cal").exists()
