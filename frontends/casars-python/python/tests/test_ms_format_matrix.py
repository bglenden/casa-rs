# SPDX-License-Identifier: LGPL-3.0-or-later
"""Cross-format MSv4 support, parity, typed refusal, and doc matrix checks."""

import json
from pathlib import Path

import numpy as np
import pytest

from casars import tasks, tools
from _ms_fixtures import FIXTURES, TRIAL, opened, prepare_store, trial_store


ROOT = Path(__file__).resolve().parents[4]
SURFACES_JSON = ROOT / "surfaces/casa-contracts/resources/parameter-surfaces.json"
FORMAT_DOC = ROOT / "docs/python/measurement-sets.md"

TRIAL_PAIR = ("ms_trial.ms", "ms_trial.ps.zarr")


def _paired_paths(tmp_path):
    return (
        trial_store(tmp_path / "native", TRIAL_PAIR[0]),
        trial_store(tmp_path / "msv4", TRIAL_PAIR[1]),
    )


def test_sdint_interferometric_cube_matches_across_formats(tmp_path):
    def run(store):
        prefix = str(tmp_path / store.name)
        result = tasks.sdintimaging(
            vis=str(store),
            imagename=prefix,
            usedata="int",
            dishdia=100.,
            datacolumn="data",
            specmode="cube",
            gridder="standard",
            mosweight=False,
            imsize=64,
            cell="0.1arcsec",
            spw="0:0~2",
            nchan=3,
            interpolation="nearest",
            deconvolver="multiscale",
            scales=[0],
            niter=3,
            cycleniter=2,
            pblimit=0.1,
        )
        products = {}
        for name in ("psf", "pb", "mask", "sumwt", "model", "residual", "image"):
            image = tools.image()
            try:
                assert image.open(f"{prefix}.joint.cube.{name}")
                products[name] = image.getchunk(), image.getchunk(getmask=True)
            finally:
                image.done()
        return result, products

    (ref, expected), (actual, products) = map(run, _paired_paths(tmp_path))
    assert ref["iterdone"] > 0
    for key in ("iterdone", "nmajordone", "stopcode"):
        assert actual[key] == ref[key]
    assert expected["model"][0].shape == (64, 64, 1, 3)
    assert np.any(expected["model"][0])
    for name, (pixels, mask) in expected.items():
        np.testing.assert_array_equal(products[name][1], mask, err_msg=name)
        np.testing.assert_allclose(products[name][0], pixels, rtol=1e-6, atol=1e-7, err_msg=name)


def test_msexplore_and_plotms_msv4_general_visibility_plots(tmp_path):
    native, msv4 = _paired_paths(tmp_path)

    explore_txt_v2 = tmp_path / "explore_v2.txt"
    explore_txt_v4 = tmp_path / "explore_v4.txt"
    tasks.msexplore(
        vis=str(native),
        preset="none",
        x_axis="uvdist",
        y_axis="amp",
        color_by="baseline",
        avgchannel=2,
        plot_output=str(explore_txt_v2),
        plot_format="txt",
        overwrite=True,
    )
    tasks.msexplore(
        vis=str(msv4),
        preset="none",
        x_axis="uvdist",
        y_axis="amp",
        color_by="baseline",
        avgchannel=2,
        plot_output=str(explore_txt_v4),
        plot_format="txt",
        overwrite=True,
    )
    assert explore_txt_v2.exists() and explore_txt_v4.exists()
    lines_v2 = explore_txt_v2.read_text().splitlines()
    lines_v4 = explore_txt_v4.read_text().splitlines()
    assert len(lines_v4) == len(lines_v2) > 10
    pts_v2 = sorted(
        tuple(float(tok) for tok in line.split("\t")[2:4])
        for line in lines_v2
        if line and not line.startswith("#") and not line.startswith("series_key")
    )
    pts_v4 = sorted(
        tuple(float(tok) for tok in line.split("\t")[2:4])
        for line in lines_v4
        if line and not line.startswith("#") and not line.startswith("series_key")
    )
    assert len(pts_v4) == len(pts_v2) > 5
    np.testing.assert_allclose(pts_v4, pts_v2, rtol=1e-4, atol=1e-5)

    # Custom antenna + uvrange msexplore MSv4 plot must not be blocked by plain summary limits.
    explore_ant_v4 = tmp_path / "explore_ant_v4.txt"
    tasks.msexplore(
        vis=str(msv4),
        preset="none",
        x_axis="time",
        y_axis="amp",
        antenna="0&1",
        uvrange="0~10000m",
        plot_output=str(explore_ant_v4),
        plot_format="txt",
        overwrite=True,
    )
    assert explore_ant_v4.exists() and len(explore_ant_v4.read_text().splitlines()) > 5

    plotms_txt_v2 = tmp_path / "plotms_v2.txt"
    plotms_txt_v4 = tmp_path / "plotms_v4.txt"
    tasks.plotms(
        vis=str(native),
        xaxis="time",
        yaxis="amp",
        ydatacolumn="data",
        coloraxis="corr",
        avgtime="20",
        showgui=False,
        plotfile=str(plotms_txt_v2),
        expformat="txt",
        overwrite=True,
    )
    tasks.plotms(
        vis=str(msv4),
        xaxis="time",
        yaxis="amp",
        ydatacolumn="data",
        coloraxis="corr",
        avgtime="20",
        showgui=False,
        plotfile=str(plotms_txt_v4),
        expformat="txt",
        overwrite=True,
    )
    assert plotms_txt_v2.exists() and plotms_txt_v4.exists()
    ptxt_v2 = [l.split() for l in plotms_txt_v2.read_text().splitlines() if l and not l.startswith("#")]
    ptxt_v4 = [l.split() for l in plotms_txt_v4.read_text().splitlines() if l and not l.startswith("#")]
    assert len(ptxt_v4) == len(ptxt_v2) == 1920
    # Key each exported point by (chan, ant1, ant2, corr) and chronological order.
    key_v2 = sorted(ptxt_v2, key=lambda c: (int(c[2]), int(c[5]), int(c[6]), c[12], float(c[0])))
    key_v4 = sorted(ptxt_v4, key=lambda c: (int(c[2]), int(c[5]), int(c[6]), c[12], float(c[0])))
    assert [(c[2], c[5], c[6], c[12]) for c in key_v4] == [
        (c[2], c[5], c[6], c[12]) for c in key_v2
    ]
    amps_v2 = np.array([float(c[1]) for c in key_v2])
    amps_v4 = np.array([float(c[1]) for c in key_v4])
    times_v2 = np.array([float(c[0]) for c in key_v2])
    times_v4 = np.array([float(c[0]) for c in key_v4])
    np.testing.assert_allclose(amps_v4, amps_v2, rtol=1e-4, atol=1e-5)
    assert np.max(np.abs(times_v4 - times_v2)) <= 5.0 + 1e-3

    # MSv4 figure export with xaxis="time" renders cleanly (exercises clock_reference).
    plotms_png_v4 = tmp_path / "plotms_v4.png"
    tasks.plotms(
        vis=str(msv4),
        xaxis="time",
        yaxis="amp",
        ydatacolumn="data",
        showgui=False,
        plotfile=str(plotms_png_v4),
        expformat="png",
        overwrite=True,
    )
    assert plotms_png_v4.exists() and plotms_png_v4.stat().st_size > 0

    # Distinct xdatacolumn on MSv4 refuses instead of silently plotting the primary column.
    with pytest.raises(tasks.TaskParameterError) as col_fail:
        tasks.plotms(
            vis=str(msv4),
            xaxis="amp",
            xdatacolumn="model",
            yaxis="phase",
            ydatacolumn="data",
            showgui=False,
            plotfile=str(tmp_path / "bad_col.png"),
            expformat="png",
        )
    assert col_fail.value.completion.parameter == "vis"

    # Non-empty msselect refuses explicitly in plotms/msexplore.
    with pytest.raises(tasks.TaskParameterError) as taql_fail:
        tasks.plotms(
            vis=str(msv4),
            xaxis="time",
            yaxis="amp",
            msselect="ANTENNA1 == 0",
            showgui=False,
            plotfile=str(tmp_path / "bad_taql.txt"),
            expformat="txt",
        )
    assert taql_fail.value.completion.parameter == "vis"


def test_plotbandpass_msv4_overlay_and_atmosphere_refusal(tmp_path, monkeypatch):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ps.zarr")
    cal = tmp_path / "bp.cal"
    tasks.bandpass(
        vis="ms_trial.ps.zarr",
        caltable=str(cal),
        bandtype="B",
        combine="",
        solint="60s",
        smodel=[1, 0, 0, 0],
        refant="0",
        minblperant=2,
    )
    plot_png = tmp_path / "bp.png"
    tasks.plotbandpass(
        vis="ms_trial.ps.zarr",
        caltable=str(cal),
        figfile=str(plot_png),
        interactive=False,
    )
    rendered = sorted(tmp_path.glob("bp.*.png"))
    assert rendered and all(path.stat().st_size > 0 for path in rendered)

    with pytest.raises(tasks.TaskParameterError) as failure:
        tasks.plotbandpass(
            vis="ms_trial.ps.zarr",
            caltable=str(cal),
            showatm=True,
            interactive=False,
        )
    assert failure.value.completion.parameter == "vis"
    assert "table.dat" not in str(failure.value).lower()

    with pytest.raises(tasks.TaskParameterError) as parent_failure:
        tasks.plotbandpass(
            caltable=str(cal),
            parentms="ms_trial.ps.zarr",
            showatm=True,
            interactive=False,
        )
    assert parent_failure.value.completion.parameter == "parentms"
    assert "table.dat" not in str(parent_failure.value).lower()


def test_msmetadata_upgraded_queries_match_msv2_parity(tmp_path):
    native, msv4 = _paired_paths(tmp_path)
    md2 = tools.msmetadata()
    md4 = tools.msmetadata()
    assert md2.open(str(native)) and md4.open(str(msv4))
    try:
        assert len(md4.namesforfields()) == len(md2.namesforfields()) == 1
        np.testing.assert_allclose(md4.bandwidths(), md2.bandwidths(), rtol=1e-12)
        np.testing.assert_allclose(md4.bandwidths(0), md2.bandwidths(0), rtol=1e-12)
        assert md4.sourceidforfield(0) == md2.sourceidforfield(0)

        diam2 = md2.antennadiameter()
        diam4 = md4.antennadiameter()
        assert set(diam4) == set(diam2)
        for k in diam2:
            assert diam4[k]["value"] == pytest.approx(diam2[k]["value"])
        assert md4.antennadiameter(0)["value"] == pytest.approx(md2.antennadiameter(0)["value"])
        np.testing.assert_array_equal(md4.antennaids(), md2.antennaids())
        np.testing.assert_allclose(
            md4.antennaposition(0)["m0"]["value"],
            md2.antennaposition(0)["m0"]["value"],
            atol=1e-9,
        )

        pc2 = md2.phasecenter(0)
        pc4 = md4.phasecenter(0)
        rd4 = md4.refdir(0)
        assert pc4["refer"] == pc2["refer"] == rd4["refer"]
        assert pc4["m0"]["value"] == pytest.approx(pc2["m0"]["value"], abs=1e-9)
        assert pc4["m1"]["value"] == pytest.approx(pc2["m1"]["value"], abs=1e-9)

        with pytest.raises(NotImplementedError, match="without time_range"):
            md4.timerangeforobs(0)

        assert md4.nbaselines() == md2.nbaselines()
        assert md4.nbaselines(ac=True) == md2.nbaselines(ac=True)
        np.testing.assert_array_equal(md4.baselines(), md2.baselines())
        assert md4.almaspws(tdm=True).tolist() == md2.almaspws(tdm=True).tolist()
        assert md4.almaspws(sqld=True).tolist() == md2.almaspws(sqld=True).tolist()
        assert md4.chanavgspws().tolist() == md2.chanavgspws().tolist()
        assert md4.fdmspws().tolist() == md2.fdmspws().tolist()
        assert md4.tdmspws().tolist() == md2.tdmspws().tolist()
        assert md4.spwsforscan(1).tolist() == md2.spwsforscan(1).tolist()
        assert md4.scansforspw(0).tolist() == md2.scansforspw(0).tolist()
        assert md4.spwsforscans()["1"].tolist() == [0]
        assert md4.scansforspws()["0"].tolist() == [1]
        with pytest.raises(NotImplementedError, match="array IDs"):
            md4.spwsforscans(arrayid=1)
        assert md4.fieldsforname("").tolist() == md2.fieldsforname("").tolist()
    finally:
        assert md2.done() and md4.done()

    small_v2 = trial_store(tmp_path / "small2", "mssel_test_small.ms", fixtures=FIXTURES)
    small_v4 = trial_store(tmp_path / "small4", "mssel_test_small.ps.zarr", fixtures=TRIAL)
    assert md2.open(str(small_v2)) and md4.open(str(small_v4))
    try:
        assert md4.nsources() == md2.nsources()
        assert {name.rsplit("_", 1)[0] for name in md4.sourcenames()} == set(md2.sourcenames())
        assert md4.fieldsforsource(0).tolist() == md2.fieldsforsource(0).tolist()
        assert set(md4.fieldsforsources()) == set(md2.fieldsforsources())
        spw_names2 = md2.namesforspws()
        spw_names4 = md4.namesforspws()
        for intent in ("CALIBRATE_DELAY#ON_SOURCE", "CALIBRATE*"):
            assert [spw_names4[s].rsplit("_", 1)[0] for s in md4.spwsforintent(intent)] == [
                spw_names2[s] for s in md2.spwsforintent(intent)
            ]
        # MSv4 excludes the MSv2 WVR#NOMINAL SPW 0, so MSv4 SPW 0 matches MSv2 SPW 1.
        assert md4.intentsforspw(0) == md2.intentsforspw(1)
        assert md4.restfreqs(0, 0) == md2.restfreqs(0, 1)
        assert md4.transitions(0, 0) == md2.transitions(0, 1)
    finally:
        assert md2.done() and md4.done()


def test_ms_tool_msv4_flag_sum_spans_partitions(tmp_path):
    reader = tools.ms()
    assert reader.open(str(trial_store(tmp_path, "mssel_test_small.ps.zarr")))
    try:
        assert reader.selectinit(0)
        counts = reader.getdata("flag_sum")["flag_sum"]
    finally:
        assert reader.done()
    # CASA 6.7.6.14 on DD 1. XRADIO reverses the descending frequency axis.
    expected = np.full((4, 64), 184, dtype=np.int64)
    expected[0, 13] = 186
    np.testing.assert_array_equal(counts, expected, strict=True)


def test_ms_tool_msv4_ifr_number_selects_unordered_cross_pairs(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    with opened(source, writable=True) as table:
        first = table.getcol("ANTENNA1")
        second = table.getcol("ANTENNA2").copy()
        auto = (first == 0) & (second == 1)
        assert auto.sum() == 12
        second[auto] = 0
        uvw = table.getcol("UVW").copy()
        uvw[:, auto] = 0
        assert table.putcol("ANTENNA2", second)
        assert table.putcol("UVW", uvw)
        data = table.getcol("DATA")
        flags = table.getcol("FLAG")

    store = tmp_path / "pairs.ps.zarr"
    result = tasks.msconvert(vis=source, outputvis=store, outformat="msv4", withpointing=False)
    assert result.successful, result.describe()
    reader = tools.ms()
    for path in (source, store):
        assert reader.open(str(path))
        try:
            # A&B excludes the real 0&0 rows. Both spellings of 1&2 select it once.
            assert reader.select({"ifr_number": [0, 2000, 1002, 2001]})
            rows = (first <= 1) & (second == 2)
            assert reader.nrow(True) == rows.sum() == 24
            record = reader.getdata(["antenna1", "antenna2", "uvw", "data", "flag"])
            np.testing.assert_array_equal(record["antenna1"], first[rows])
            np.testing.assert_array_equal(record["antenna2"], second[rows])
            np.testing.assert_array_equal(record["uvw"], uvw[:, rows])
            np.testing.assert_array_equal(record["data"], data[..., rows])
            np.testing.assert_array_equal(record["flag"], flags[..., rows])

            # Intersect the same baseline in the opposite order.
            assert reader.select({"ifr_number": [2]})
            assert reader.nrow(True) == 12
            np.testing.assert_array_equal(reader.getdata("antenna1")["antenna1"], np.zeros(12))
        finally:
            assert reader.done()


def test_ms_tool_stored_polarization_keeps_first_occurrence(tmp_path):
    for store in _paired_paths(tmp_path):
        reader = tools.ms()
        assert reader.open(str(store))
        try:
            assert reader.selectinit(0)
            items = ["axis_info", "data", "flag", "weight", "sigma", "time"]
            full = reader.getdata(items)
            assert full["axis_info"]["corr_axis"].tolist() == ["XX", "XY", "YX", "YY"]
            assert reader.selectpolarization(["yy", "XY", "YY", "XX", "XY"])
            selected = reader.getdata(items)
            assert selected["axis_info"]["corr_axis"].tolist() == ["YY", "XY", "XX"]
            for name in ("data", "flag", "weight", "sigma"):
                np.testing.assert_array_equal(selected[name], full[name][[3, 1, 0]], strict=True)
            np.testing.assert_array_equal(selected["time"], full["time"], strict=True)
        finally:
            assert reader.done()


def test_ms_tool_msv4_raw_row_noise_uses_full_window(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    store = tmp_path / "weighted.ps.zarr"
    with opened(source, writable=True) as table:
        flags = np.zeros_like(table.getcol("FLAG"))
        flags[0, 0::2, :] = True
        flags[3, :, :] = True
        spectrum = np.empty(flags.shape, dtype=np.float32)
        spectrum[0, :, :] = np.array([1, 4] * 4)[:, None]
        spectrum[1, :, :] = np.array([0, 9, np.nan, 9, -1, 9, np.inf, 9])[:, None]
        spectrum[2, :, :] = 0
        spectrum[2, :, 0] = np.nan
        spectrum[3, :, :] = 16
        if "WEIGHT_SPECTRUM" not in table.colnames():
            assert table.addcols({"WEIGHT_SPECTRUM": {"valueType": "float", "ndim": 2}})
        assert table.putcol("WEIGHT_SPECTRUM", spectrum)
        assert table.putcol("FLAG", flags)
        original = {name: table.getcol(name.upper()) for name in ("weight", "sigma")}
    assert tasks.msconvert(
        vis=source, outputvis=store, outformat="msv4", withpointing=False,
    ).successful

    # A flagged positive weight still describes the row. The mean of
    # per-channel sigmas for XX is 0.75, distinct from 1 / sqrt(2.5).
    expected = {
        "weight": np.array([2.5, 9, 0, 16]),
        "sigma": np.array([0.75, 1 / 3, 0, 0.25]),
    }
    visible_flags = flags | ~np.isfinite(spectrum)
    for path in (source, store):
        reader = tools.ms()
        assert reader.open(str(path))
        try:
            for plan, channels in [(None, slice(None)), ((2, 0, 1, 2), [0, 2]), ((1, 1, 1, 1), [1])]:
                if plan:
                    assert reader.selectchannel(*plan)
                scalars = reader.getdata(["weight", "sigma"])
                joint = reader.getdata(["weight", "sigma", "flag", "flag_row", "flag_sum", "data"])
                for key in ("weight", "sigma"):
                    values = scalars[key]
                    assert values.shape == (4, 120)
                    np.testing.assert_array_equal(values, reader.getdata(key)[key])
                    np.testing.assert_array_equal(values, joint[key])
                    if path == source:
                        np.testing.assert_array_equal(values, original[key])
                    else:
                        want = np.broadcast_to(expected[key][:, None], values.shape)
                        np.testing.assert_allclose(values, want, rtol=1e-6)
                if path == store:
                    mask = visible_flags[:, channels, :]
                    np.testing.assert_array_equal(joint["flag"], mask)
                    np.testing.assert_array_equal(joint["flag_sum"], mask.sum(axis=2))
                    np.testing.assert_array_equal(joint["flag_row"], mask.all(axis=(0, 1)))
            if path == store:
                assert reader.selectchannel(2, 0, 2, 2)
                binned = reader.getdata(["weight", "sigma"])
                np.testing.assert_array_equal(binned["weight"][0], 4.0)
                np.testing.assert_array_equal(binned["sigma"][0], 0.5)
        finally:
            assert reader.done()


def test_ms_tool_msv4_selection_getdata_and_refusals(tmp_path):
    native, msv4 = _paired_paths(tmp_path)
    ms2 = tools.ms()
    ms4 = tools.ms()
    assert ms2.open(str(native), nomodify=True)
    assert ms4.open(str(msv4), nomodify=True)
    try:
        assert ms4.nrow() == ms2.nrow() == 120
        assert ms4.selectinit(datadescid=0)
        assert ms2.selectinit(datadescid=0)

        assert ms4.msselect({"spw": "0:1~4", "scan": "1"})
        assert ms2.msselect({"spw": "0:1~4", "scan": "1"})
        idx4 = ms4.msselectedindices()
        assert idx4["spw"].tolist() == [0]
        assert idx4["scan"].tolist() == [1]
        assert idx4["channel"].tolist() == [[0, 1, 4, 1]]

        assert ms4.select({"antenna1": [0, 1]})
        assert ms2.select({"antenna1": [0, 1]})
        assert ms4.nrow(selected=True) == ms2.nrow(selected=True) > 0

        assert ms4.selectchannel(nchan=2, start=0, width=2, inc=2)
        assert ms2.selectchannel(nchan=2, start=0, width=2, inc=2)
        assert ms4.selectpolarization(["XX", "YY"])
        assert ms2.selectpolarization(["XX", "YY"])

        items = [
            "data", "amplitude", "flag", "flag_sum", "weight", "sigma",
            "uvw", "u", "v", "w", "uvdist", "time",
            "antenna1", "antenna2", "field_id", "scan_number", "data_desc_id",
            "axis_info",
        ]
        rec4 = ms4.getdata(items, increment=2)
        rec2 = ms2.getdata(items, increment=2)
        assert rec4["data"].shape == rec2["data"].shape
        assert rec4["flag"].shape == rec2["flag"].shape
        assert rec4["uvw"].shape == rec2["uvw"].shape
        assert rec4["weight"].shape == rec2["weight"].shape
        np.testing.assert_allclose(rec4["data"], rec2["data"], rtol=1e-5, atol=1e-6)
        np.testing.assert_array_equal(rec4["flag"], rec2["flag"])
        np.testing.assert_array_equal(rec4["flag_sum"], rec2["flag"].sum(axis=-1), strict=True)
        np.testing.assert_allclose(rec4["weight"], rec2["weight"], rtol=1e-5, atol=1e-6)
        np.testing.assert_allclose(rec4["sigma"], rec2["sigma"], rtol=1e-5, atol=1e-6)
        np.testing.assert_allclose(
            rec4["axis_info"]["freq_axis"]["resolution"],
            rec2["axis_info"]["freq_axis"]["resolution"],
            rtol=1e-12,
        )
        np.testing.assert_array_equal(rec4["antenna1"], rec2["antenna1"])
        np.testing.assert_array_equal(rec4["antenna2"], rec2["antenna2"])
        np.testing.assert_allclose(rec4["time"], rec2["time"], atol=1e-6)
        assert rec4["axis_info"]["corr_axis"].tolist() == ["XX", "YY"]

        # Absent optional data groups emit empty 1-D arrays matching MSv2.
        absent = ms4.getdata(["corrected_data", "model_data", "residual_data"])
        assert absent["corrected_data"].size == 0
        assert absent["model_data"].size == 0
        assert absent["residual_data"].size == 0

        # Cumulative select() intersections narrow rather than unioning.
        assert ms4.select({"antenna1": [0]})
        narrow = ms4.nrow(selected=True)
        assert 0 < narrow < ms4.nrow(selected=False)
        assert ms4.select({"field_id": [99]}) is False
        assert ms4.nrow(selected=True) == 0

        assert ms4.reset()
        assert ms4.nrow(selected=True) == 120

        # Polarization parity: unknown -> False, Stokes conversion -> NotImplementedError.
        assert ms4.selectpolarization(["NOT_A_POL"]) is False
        with pytest.raises(NotImplementedError):
            ms4.selectpolarization(["I"])

        # Bad selector syntax / out-of-range SPW raises RuntimeError (not NotImplementedError).
        with pytest.raises(RuntimeError):
            ms4.msseltoindex(vis=str(msv4), spw="99")

        standalone_idx = ms4.msseltoindex(vis=str(msv4), spw="0:0~3", scan="1")
        assert standalone_idx["spw"].tolist() == [0]
        assert standalone_idx["scan"].tolist() == [1]

        for unsupported in (
            lambda: ms4.getdata(["data"], ifraxis=True),
            lambda: ms4.getdata(["data"], average=True),
            lambda: ms4.selecttaql("ANTENNA1 == 0"),
            lambda: ms4.putdata({"flag": rec4["flag"]}),
            lambda: ms4.split(str(tmp_path / "split.ms")),
            ms4.writehistory,
        ):
            with pytest.raises(NotImplementedError) as exc:
                unsupported()
            assert "table.dat" not in str(exc.value).lower()
    finally:
        assert ms2.done() and ms4.done()

    with pytest.raises(NotImplementedError):
        ms4.open(str(msv4), nomodify=False)

    # MSv4 data-group support in ms.getdata when corrected/model groups are stored, plus TOCTOU check.
    cal = tmp_path / "g.cal"
    tasks.setjy(vis=str(msv4), standard="manual", fluxdensity=[2.0, 0.0, 0.0, 0.0])
    tasks.gaincal(
        vis=str(msv4),
        caltable=str(cal),
        gaintype="G",
        calmode="ap",
        combine="",
        solint="60s",
        smodel=[1.0, 0.0, 0.0, 0.0],
        refant="0",
        minblperant=2,
    )
    tasks.applycal(vis=str(msv4), gaintable=[str(cal)], flagbackup=False)
    assert ms4.open(str(msv4), nomodify=True)
    try:
        grouped = ms4.getdata([
            "data", "corrected_data", "model_data", "residual_data", "obs_residual_data",
        ])
        assert grouped["corrected_data"].shape == (4, 8, 120)
        assert grouped["model_data"].shape == (4, 8, 120)
        np.testing.assert_allclose(
            grouped["residual_data"],
            grouped["corrected_data"] - grouped["model_data"],
            atol=1e-6,
        )
        np.testing.assert_allclose(
            grouped["obs_residual_data"],
            grouped["data"] - grouped["model_data"],
            atol=1e-6,
        )

        # Directory replacement must fail selected nrow/getdata cleanly rather than reading the swap.
        import shutil
        assert ms4.select({"antenna1": [0]})
        swapped = tmp_path / "swapped.ps.zarr"
        shutil.copytree(msv4, swapped)
        shutil.rmtree(msv4)
        shutil.move(swapped, msv4)
        with pytest.raises(RuntimeError):
            ms4.nrow(selected=True)
        with pytest.raises(RuntimeError):
            ms4.getdata(["time"])
    finally:
        assert ms4.done()


def _unsupported_imager_ft(store):
    imager = tools.imager()
    assert imager.open(str(store))
    try:
        imager.ft(model=["image.im"])
    finally:
        imager.close()


def test_msv2_only_tasks_and_tools_refuse_msv4_cleanly(tmp_path):
    _, msv4 = _paired_paths(tmp_path)
    out = str(tmp_path / "out.tbl")

    task_calls = [
        ("blcal", "vis", lambda: tasks.blcal(vis=str(msv4), caltable=out, parang=True)),
        ("calibrate_export_corrected_data", "vis", lambda: tasks.calibrate(mode="export_corrected_data", vis=str(msv4), outputvis=out)),
        ("fringefit", "vis", lambda: tasks.fringefit(vis=str(msv4), caltable=out)),
        ("pccor", "vis", lambda: tasks.pccor(vis=str(msv4), pccor_caltable=out)),
        ("getjyperkalma", "vis", lambda: tasks.getjyperkalma(vis=str(msv4), caltable=out)),
        ("wvrgcal", "vis", lambda: tasks.wvrgcal(vis=str(msv4), caltable=out)),
        ("polcal", "vis", lambda: tasks.polcal(vis=str(msv4), caltable=out)),
        ("sdcal", "infile", lambda: tasks.sdcal(infile=str(msv4), outfile=out)),
        ("sdgaincal", "infile", lambda: tasks.sdgaincal(infile=str(msv4), outfile=out)),
        ("sdsmooth", "infile", lambda: tasks.sdsmooth(infile=str(msv4), outfile=out)),
        ("sdbaseline", "infile", lambda: tasks.sdbaseline(infile=str(msv4), outfile=out)),
        ("sdfit", "infile", lambda: tasks.sdfit(infile=str(msv4), outfile=out)),
        ("sdatmcor", "infile", lambda: tasks.sdatmcor(infile=str(msv4), outfile=out)),
    ]
    for name, expected_param, call in task_calls:
        if name in {"pccor", "sdfit"}:
            with pytest.raises(AssertionError) as failure:
                call()
            assert f"parameter '{expected_param}'" in str(failure.value), name
        else:
            with pytest.raises(tasks.TaskParameterError) as failure:
                call()
            assert failure.value.completion.parameter == expected_param, name
        message = str(failure.value).lower()
        assert "table.dat" not in message, f"{name} leaked raw table.dat error: {message}"
        assert ("msv4" in message or "msv2" in message), f"{name} missing format detail: {message}"

    tool_calls = [
        ("agentflagger", lambda: tools.agentflagger().open(str(msv4))),
        ("calibrater", lambda: tools.calibrater().open(str(msv4))),
        ("imager", lambda: _unsupported_imager_ft(msv4)),
        ("singledishms", lambda: tools.singledishms().open(str(msv4))),
        ("wvr", lambda: tools.wvr().gcal(vis=str(msv4), output=out)),
    ]
    for name, call in tool_calls:
        with pytest.raises(NotImplementedError) as failure:
            call()
        message = str(failure.value).lower()
        assert "table.dat" not in message, f"tool {name} leaked table.dat error"
        assert ("msv4" in message or "msv2" in message), f"tool {name} missing format detail"


def test_measurement_sets_doc_covers_all_ms_tasks_and_tools():
    doc_text = FORMAT_DOC.read_text()
    surfaces = json.loads(SURFACES_JSON.read_text())["surfaces"]
    ms_param_names = {"vis", "infile", "infiles", "project"}

    missing_tasks = []
    for surface in surfaces:
        params = {b["name"] for b in surface.get("bindings", [])}
        if surface["id"] != "sdfixscan" and (params & ms_param_names):
            task_id = surface["id"]
            if f"tasks.{task_id}(" not in doc_text:
                missing_tasks.append(task_id)
    assert not missing_tasks, f"MS-taking tasks missing from {FORMAT_DOC}: {missing_tasks}"

    required_tools = [
        "tools.ms.",
        "tools.msmetadata.",
        "tools.simulator.",
        "tools.agentflagger.",
        "tools.calibrater.",
        "tools.imager.",
        "tools.singledishms.",
        "tools.wvr.",
    ]
    missing_tools = [tool for tool in required_tools if tool not in doc_text]
    assert not missing_tools, f"MS-taking tools missing from {FORMAT_DOC}: {missing_tools}"
