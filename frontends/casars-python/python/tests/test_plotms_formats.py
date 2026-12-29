# SPDX-License-Identifier: LGPL-3.0-or-later
"""Public PlotMS text coordinates from native and XRADIO observations."""

import numpy as np
import pytest

from casars import tasks
from casars.tools import table
from _ms_fixtures import FIXTURES, TRIAL, trial_store


@pytest.mark.parametrize(("suffix", "window", "channel"), [("ms", "1", 50), ("ps.zarr", "0", 13)])
def test_plotms_uvw_flags_follow_the_displayed_point(tmp_path, suffix, window, channel):
    source = trial_store(tmp_path, f"mssel_test_small.{suffix}",
                         fixtures=FIXTURES if suffix == "ms" else TRIAL)
    output = tmp_path / "uv.txt"
    marked = dict(customflaggedsymbol=True, flaggedsymbolshape="diamond")
    only_marked = dict(**marked, customsymbol=True, symbolshape="nosymbol")

    def points(spw, **options):
        tasks.plotms(vis=str(source), scan="3", spw=spw, correlation="XX", showgui=False,
                     xaxis="u", yaxis="v", plotfile=str(output), overwrite=True, **options)
        lines = output.read_text().splitlines()
        return {tuple(line.split()) for line in lines if line and not line.startswith("#")}

    # CASA PlotMS 2.9.1 on ALMA scan 3. Two points have a flag only in
    # this channel. XRADIO stores the descending window in reverse order.
    selected = f"{window}:{channel}"
    clear = points(selected)
    flagged = points(selected, **only_marked)
    assert (len(clear), len(flagged)) == (343, 25)
    assert clear.isdisjoint(flagged)
    assert clear | flagged == points(selected, **marked)
    assert len(points(window, **only_marked)) == 23
    assert not points(selected, customsymbol=True, symbolshape="nosymbol")
    assert "# No data to export" in output.read_text()


def test_elevation_against_time_uses_array_position_per_buffer(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "elevation.txt"
    args = dict(vis=str(source), xaxis="time", yaxis="elevation", coloraxis="field",
                showgui=False, plotfile=str(output), overwrite=True)
    assert tasks.plotms(**args) is None
    points = [line.split() for line in output.read_text().splitlines() if line and not line.startswith("#")]
    # CASA PlotMS 2.9.1, ms_trial.ms, one array elevation per ten baselines.
    expected = [33.11852, 33.11882, 33.11909, 33.11933, 33.11955, 33.11974,
                33.11990, 33.12003, 33.12014, 33.12022, 33.12027, 33.12029]
    assert len(points) == len(expected)
    for index, point in enumerate(points):
        assert point[0] == point[9] == f"{4895231290.733 + 10 * index:.3f}"
        assert float(point[1]) == pytest.approx(expected[index], rel=0, abs=1e-5)
    assert tasks.plotms(**(args | {"plotfile": str(output.with_suffix(".png"))})) is None
    assert output.with_suffix(".png").read_bytes().startswith(b"\x89PNG")


def test_plotms_predicts_virtual_model_without_writing_model_data(tmp_path):
    vis = str(trial_store(tmp_path, "ms_trial.ms"))
    tasks.setjy(vis=vis, field="0", standard="manual", fluxdensity=[2.5, 0, 0, 0], usescratch=False)

    def assert_virtual_only():
        ms = table()
        assert ms.open(vis)
        try:
            assert "MODEL_DATA" not in ms.colnames()
        finally:
            ms.close()

    assert_virtual_only()
    output = tmp_path / "model.txt"
    assert tasks.plotms(vis=vis, field="0", antenna="0&1", spw="0:1", correlation="XX",
                        xaxis="time", yaxis="amp", ydatacolumn="model", showgui=False,
                        plotfile=str(output)) is None
    # The sixth of twelve XX integrations is flagged on this baseline and channel.
    assert np.loadtxt(output, usecols=1).tolist() == [2.5] * 11
    assert_virtual_only()


def test_uv_distance_uses_time_averaged_visibilities_before_model_division(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    ms = table()
    assert ms.open(str(source), nomodify=False)
    try:
        times = ms.getcol("TIME")
        i = np.rint((times - times.min()) / 10)
        baseline = (ms.getcol("ANTENNA1") == 0) & (ms.getcol("ANTENNA2") == 1)
        weights = ms.getcol("WEIGHT")[0, baseline]
        shape = ms.getcol("DATA").shape
        assert ms.addcols({"MODEL_DATA": ms.getcoldesc("DATA")})
        for column, values in (("DATA", 2 + 1j * i), ("MODEL_DATA", 1 + i)):
            assert ms.putcol(column, np.broadcast_to(values, shape).astype(np.complex64))
        assert ms.putcol("FLAG", np.zeros(shape, dtype=bool))
        assert ms.putcol("FLAG_ROW", np.zeros_like(times, dtype=bool))
        assert ms.putcol("UVW", np.stack((2 * i + 5, 12 - i, np.zeros_like(i))))
    finally:
        ms.close()
    output = tmp_path / "ratio.txt"
    args = dict(vis=str(source), xaxis="uvdist", yaxis="amp", ydatacolumn="data/model_vector",
                avgtime="30", antenna="0&1", spw="0:1", correlation="XX", showgui=False, overwrite=True)
    assert tasks.plotms(**args, plotfile=str(output)) is None
    points = [line.split() for line in output.read_text().splitlines() if line and not line.startswith("#")]
    # CASA averages each group of three integrations in UVW, DATA
    # and MODEL_DATA vectors independently before projecting either axis.
    weights = weights.reshape(-1, 3)
    centres = (i[baseline].reshape(-1, 3) * weights).sum(axis=1) / weights.sum(axis=1)
    expected = np.column_stack((
        np.hypot(2 * centres + 5, 12 - centres), np.abs(2 + 1j * centres) / (1 + centres),
    ))
    np.testing.assert_allclose(np.array([point[:2] for point in points], float), expected, rtol=5e-6)
    image = output.with_suffix(".png")
    assert tasks.plotms(**args, plotfile=str(image)) is None
    assert image.read_bytes().startswith(b"\x89PNG")


def test_field_against_time_uses_one_point_per_buffer(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "field.txt"
    args = dict(vis=str(source), xaxis="time", yaxis="field", coloraxis="scan",
                showgui=False, plotfile=str(output), overwrite=True)
    assert tasks.plotms(**args) is None
    # CASA PlotMS 2.9.1 collapses all 10 baselines at each time.
    points = [line.split() for line in output.read_text().splitlines() if line and not line.startswith("#")]
    assert len(points) == 12
    for index, point in enumerate(points):
        assert point[0] == point[9] == f"{4895231290.733 + 10 * index:.3f}"
        assert point[1:5] == ["0", "0", "1", "0"]
    assert tasks.plotms(**(args | {"plotfile": str(output.with_suffix(".png"))})) is None
    assert output.with_suffix(".png").read_bytes().startswith(b"\x89PNG")
    with pytest.raises(tasks.TaskExecutionError, match="#1032"):
        tasks.plotms(**args, averagedata=True, avgtime="30")


def pointing_source(tmp_path):
    path = trial_store(tmp_path, "ms_trial.ms")
    reader = table()
    assert reader.open(str(path / "OBSERVATION"), nomodify=False)
    assert reader.putcell("TELESCOPE_NAME", 0, "ALMA")
    reader.close()

    assert reader.open(str(path), nomodify=False)
    selected = np.flatnonzero((reader.getcol("ANTENNA1") == 0) & (reader.getcol("ANTENNA2") == 1))
    times = np.asarray([reader.getcell("TIME", int(row)) for row in selected])
    selected = selected[np.argsort(times)]
    times.sort()
    assert len(selected) == 12 and (np.diff(times) > 0).all()
    for index, row in enumerate(map(int, selected)):
        assert reader.putcell("ANTENNA2", row, 0)
        assert reader.putcell("UVW", row, np.zeros(3))
        flags = np.full_like(reader.getcell("FLAG", row), index == 5)
        if index == 2:
            flags[1, 1] = True
        assert reader.putcell("FLAG", row, flags)
        assert reader.putcell("FLAG_ROW", row, False)
    reader.close()

    assert reader.open(str(path / "POINTING"), nomodify=False)
    start = reader.nrows()
    example = {
        name: reader.getcell(name, 0)
        for name in reader.colnames()
        if reader.iscelldefined(name, 0)
    }
    assert reader.addrows(3)
    for row, index, dec in zip([0, start, start + 1, start + 2], [9, 1, 7, 3], [-39, -28, -32, -25]):
        for name, value in example.items():
            assert reader.putcell(name, row, value)
        assert reader.putcell("TIME", row, times[index])
        assert reader.putcell("TIME_ORIGIN", row, times[index])
        direction = np.deg2rad([[12.0], [dec]])
        assert reader.putcell("DIRECTION", row, direction)
        assert reader.putcell("TARGET", row, direction)
    reader.close()
    return path, times, int(selected[4])


def pointing_arguments(source, antenna, output):
    return dict(vis=str(source), antenna=f"{antenna}&&&", xaxis="time", yaxis="ant-dec",
                yframe=["j2000"], yinterp=["nearest"], showgui=False,
                plotfile=str(output), expformat="txt", overwrite=True)


def test_plotms_nearest_declination_txt_in_both_formats(tmp_path):
    native, times, row_only_flag = pointing_source(tmp_path)
    msv4 = tmp_path / "pointing.ps.zarr"
    result = tasks.msconvert(vis=native, outputvis=msv4, withpointing=True)
    assert result.successful and result.value["partitions"] == 1

    # The native plot uses raw element flags even when FLAG_ROW is set. Add
    # the row-only bit after conversion, which would fold it into MSv4 FLAG.
    reader = table()
    assert reader.open(str(native), nomodify=False)
    assert reader.putcell("FLAG_ROW", row_only_flag, True)
    reader.close()

    output = tmp_path / "pointing.txt"
    expected_declinations = np.delete([-28] * 3 + [-25] * 4 + [-32] * 5, 5)
    expected_times = np.delete(times, 5)
    expected_header = "# x y chan scan field ant1 ant2 ant1name ant2name time freq spw poln obs"
    for source, antenna, label in [
        (native, "W08", "W08@W08"),
        (msv4, "W08_W08", "W08_W08@W08"),
    ]:
        args = pointing_arguments(source, antenna, output)
        assert tasks.plotms(**args) is None
        written = output.read_text()
        assert expected_header in written
        points = [line.split() for line in written.splitlines() if line and not line.startswith("#")]
        assert len(points) == 11
        assert [float(point[1]) for point in points] == expected_declinations.tolist()
        assert [point[0] for point in points] == [f"{time:.3f}" for time in expected_times]
        assert all(len(point) == 14 and point[0] == point[9] and point[2] == "0" for point in points)
        assert all(point[5:9] == ["0", "0", label, label] for point in points)
        assert all(point[11:] == ["0", "XX", "0"] for point in points)
        with pytest.raises(tasks.TaskParameterError, match="unsupported --headeritems value.*bogus"):
            tasks.plotms(**args, headeritems="bogus")
        assert output.read_text() == written

        if source == msv4:
            for controls in (
                {"yinterp": ["spline"]},
                {"averagedata": True, "avgchannel": "2"},
                {"averagedata": True, "avgtime": "10"},
            ):
                with pytest.raises(tasks.TaskParameterError, match="parameter 'vis'"):
                    tasks.plotms(**(args | controls))
                assert output.read_text() == written

            dataset, = {item.parent for item in msv4.glob("*/zarr.json")}
            alias = tmp_path / "dataset-alias"
            alias.symlink_to(dataset, target_is_directory=True)
            root_document = msv4 / "zarr.json"
            dataset_document = dataset / "zarr.json"
            saved_root = root_document.read_bytes()
            saved_dataset = dataset_document.read_bytes()
            for destination in (root_document, alias / "zarr.json"):
                with pytest.raises(tasks.TaskParameterError, match="parameter 'plotfile'.*outside"):
                    tasks.plotms(**(args | {"plotfile": str(destination)}))
                assert root_document.read_bytes() == saved_root
                assert dataset_document.read_bytes() == saved_dataset
                assert output.read_text() == written


def test_plotms_native_pointing_honors_degree_direction_units(tmp_path):
    source, _, _ = pointing_source(tmp_path)
    reader = table()
    assert reader.open(str(source / "POINTING"), nomodify=False)
    for row in range(reader.nrows()):
        direction = reader.getcell("DIRECTION", row)
        direction[1] = np.rad2deg(direction[1])
        assert reader.putcell("DIRECTION", row, direction)
    assert reader.putcolkeyword("DIRECTION", "QuantumUnits", ["rad", "deg"])
    reader.close()

    output = tmp_path / "degrees.txt"
    assert tasks.plotms(**pointing_arguments(source, "W08", output)) is None
    rows = [line.split() for line in output.read_text().splitlines() if not line.startswith("#")]
    assert [float(row[1]) for row in rows] == [-28] * 3 + [-25] * 3 + [-32] * 5


def test_plotms_multi_window_velocity_lsrk_preserves_observations_in_txt_and_png(tmp_path):
    """Multi-SPW velocity LSRK average with avgscan=True preserves observations in TXT & PNG."""
    import pathlib
    import tarfile

    fixture_tgz = (
        pathlib.Path(__file__).resolve().parents[4]
        / "libs/casacore/casa-ms/tests/fixtures/mssel_test_small_multifield_spw.ms.tgz"
    )
    with tarfile.open(fixture_tgz) as archive:
        archive.extractall(tmp_path, filter="data")
    source = tmp_path / "mssel_test_small_multifield_spw.ms"
    tb = table()
    assert tb.open(str(source / "DATA_DESCRIPTION"))
    dd_spw = tb.getcol("SPECTRAL_WINDOW_ID")
    tb.close()
    assert tb.open(str(source / "SPECTRAL_WINDOW"), nomodify=False)
    try:
        num_chan = tb.getcol("NUM_CHAN")
        # Casacore MFrequency::TOPO = 5 so the 30-day gap exercises TOPO->LSRK Doppler shift.
        assert tb.putcol("MEAS_FREQ_REF", np.full(len(num_chan), 5, dtype=np.int32))
    finally:
        tb.close()

    assert tb.open(str(source), nomodify=False)
    try:
        ddid = tb.getcol("DATA_DESC_ID")
        fld = tb.getcol("FIELD_ID")
        a1 = tb.getcol("ANTENNA1")
        a2 = tb.getcol("ANTENNA2")
        obs = tb.getcol("OBSERVATION_ID").copy()
        scan = tb.getcol("SCAN_NUMBER").copy()
        times = tb.getcol("TIME").copy()
        tcent = tb.getcol("TIME_CENTROID").copy()
        by_key: dict[tuple[int, int, int, int], list[int]] = {}
        for row in range(len(ddid)):
            spw = int(dd_spw[int(ddid[row])])
            if int(num_chan[spw]) >= 5:
                by_key.setdefault((spw, int(fld[row]), int(a1[row]), int(a2[row])), []).append(row)
        chosen = sorted({k[0] for k, rows in by_key.items() if len(rows) >= 2})[:3]
        assert len(chosen) == 3
        thirty_days = 30.0 * 86_400.0
        for (spw, _, _, _), rows in by_key.items():
            if spw in chosen and len(rows) >= 2:
                split = len(rows) // 2
                for row in rows[:split]:
                    obs[row] = 0
                for row in rows[split:]:
                    obs[row] = 1
                    scan[row] += 100
                    times[row] += thirty_days
                    tcent[row] += thirty_days
        assert tb.putcol("OBSERVATION_ID", obs)
        assert tb.putcol("SCAN_NUMBER", scan)
        assert tb.putcol("TIME", times)
        assert tb.putcol("TIME_CENTROID", tcent)
    finally:
        tb.close()

    spw_expr = ",".join(str(s) for s in chosen)
    common = {
        "vis": str(source),
        "xaxis": "velocity",
        "yaxis": "amp",
        "spw": spw_expr,
        "avgtime": "1e8",
        "avgscan": True,
        "avgchannel": "5",
        "coloraxis": "spw",
        "transform": True,
        "freqframe": "LSRK",
        "restfreq": "115.271201800GHz",
        "showgui": False,
        "overwrite": True,
    }
    txt_verbose = tmp_path / "vel_lsrk_verbose.txt"
    txt_compact = tmp_path / "vel_lsrk_compact.txt"
    png_out = tmp_path / "vel_lsrk.png"
    assert tasks.plotms(**common, plotfile=str(txt_verbose), expformat="txt", verbose=True) is None
    assert tasks.plotms(**common, plotfile=str(txt_compact), expformat="txt", verbose=False) is None
    assert tasks.plotms(**common, plotfile=str(png_out), expformat="png") is None
    assert png_out.read_bytes().startswith(b"\x89PNG")

    v_rows = [ln.split() for ln in txt_verbose.read_text().splitlines() if ln and not ln.startswith("#")]
    c_rows = [ln.split() for ln in txt_compact.read_text().splitlines() if ln and not ln.startswith("#")]
    assert len(v_rows) == len(c_rows) > 0
    assert all(len(r) == 14 for r in v_rows)
    assert all(len(r) == 2 for r in c_rows)
    assert [r[:2] for r in v_rows] == c_rows

    obs_by_spw: dict[int, set[int]] = {}
    vel_by_key: dict[tuple[int, int, int, int, int, str], dict[int, float]] = {}
    for r in v_rows:
        spw_id = int(r[11])
        obs_id = int(r[13])
        obs_by_spw.setdefault(spw_id, set()).add(obs_id)
        key = (spw_id, int(r[4]), int(r[5]), int(r[6]), int(r[2]), r[12])
        vel_by_key.setdefault(key, {})[obs_id] = float(r[0])
    assert sorted(obs_by_spw) == chosen
    for spw_id in chosen:
        assert obs_by_spw[spw_id] == {0, 1}
    assert any(abs(m[1] - m[0]) > 1.0 for m in vel_by_key.values() if 0 in m and 1 in m)
