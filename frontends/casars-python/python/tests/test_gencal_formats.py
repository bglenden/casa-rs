# SPDX-License-Identifier: LGPL-3.0-or-later

import json
from contextlib import closing
from pathlib import Path

import numpy as np
import pytest
from _ms_fixtures import trial_store
from casars import tasks, tools


@pytest.fixture(params=["ms_trial.ms", "ms_trial.ps.zarr"])
def store(request, tmp_path, monkeypatch):
    trial_store(tmp_path, request.param)
    monkeypatch.chdir(tmp_path)
    return request.param


@pytest.fixture
def antpos_stores(tmp_path, monkeypatch):
    ms_v2 = "ms_trial_lines.ms"
    trial_store(tmp_path, ms_v2)
    monkeypatch.chdir(tmp_path)
    table = tools.table()
    assert table.open(f"{ms_v2}/OBSERVATION", nomodify=False)
    assert table.putcell("TELESCOPE_NAME", 0, "ALMA")
    assert table.close()
    ms_v4 = "paired.ps.zarr"
    conversion = tasks.msconvert(vis=ms_v2, outputvis=ms_v4, outformat="msv4", withpointing=False)
    assert conversion.successful, conversion.describe()
    return ms_v2, ms_v4


def calibration_bytes(directory):
    return {path: path.read_bytes() for path in Path(directory).rglob("table.*")
            if path.is_file() and path.name != "table.lock"}


def read_parameters(path, column, source):
    table = tools.table()
    assert table.open(path)
    try:
        assert table.getkeyword("MSName") == source
        np.testing.assert_array_equal(table.getcol("ANTENNA1"), np.arange(5))
        np.testing.assert_array_equal(table.getcol("SPECTRAL_WINDOW_ID"), np.zeros(5))
        assert not table.getcol("FLAG").any()
        return table.getcol(column)[:, 0, :]
    finally:
        assert table.close()


def test_specified_gain_create_and_phase_append(store):
    assert tasks.gencal(
        vis=store, caltable="gain.cal", caltype="amp", spw="0",
        antenna="0~1", pol="X", parameter=[0.8, 1.2],
    ) is None
    gains = np.ones((2, 5), dtype=np.complex64)
    gains[0, :2] = [0.8, 1.2]
    np.testing.assert_allclose(read_parameters("gain.cal", "CPARAM", store), gains)
    assert tasks.gencal(
        vis=store, caltable="gain.cal", caltype="ph", spw="0",
        antenna="1", pol="X", parameter=[20.0],
    ) is None
    gains[0, 1] *= np.exp(1j * np.deg2rad(20.0))
    np.testing.assert_allclose(read_parameters("gain.cal", "CPARAM", store), gains, rtol=3e-7)

    # The trial correlations are XX, XY, YX, YY. Antenna 1 occurs on both
    # sides of a baseline, so the applied phase must appear with both signs.
    with closing(tools.ms()) as reader:
        assert reader.open(store)
        before = reader.getdata(["antenna1", "antenna2", "data", "weight", "flag"])
    tasks.applycal(
        vis=store, gaintable=["gain.cal"], applymode="calonly", calwt=True, flagbackup=False,
    )
    with closing(tools.ms()) as reader:
        assert reader.open(store)
        after = reader.getdata(["corrected_data", "weight", "flag"])
    left = gains[[0, 0, 1, 1]][:, before["antenna1"]]
    right = gains[[0, 1, 0, 1]][:, before["antenna2"]]
    baseline = left * right.conj()
    assert before["data"].shape == (4, 8, 120)
    expected = before["data"] / baseline[:, None, :]
    np.testing.assert_allclose(after["corrected_data"], expected, rtol=3e-7)
    np.testing.assert_allclose(after["weight"], before["weight"] * abs(baseline) ** 2, rtol=3e-7)
    np.testing.assert_array_equal(after["flag"], before["flag"])


@pytest.mark.parametrize(("mode", "value", "polarization", "receptor_count"), [
    ("sbd", 2.0, "Y", 2),
    ("mbd", 3.0, "Y", 2),
    ("opac", 0.02, "", 1),
])
def test_specified_real_prior(store, mode, value, polarization, receptor_count):
    assert tasks.gencal(
        vis=store, caltable="prior.cal", caltype=mode, spw="0",
        antenna="1", pol=polarization, parameter=[value],
    ) is None
    values = np.zeros((receptor_count, 5), dtype=np.float32)
    values[-1, 1] = value
    np.testing.assert_allclose(read_parameters("prior.cal", "FPARAM", store), values)


@pytest.mark.parametrize("store", ["ms_trial.ps.zarr"], indirect=True)
def test_specified_prior_refuses_unrepresentable_msv4_namespace(store):
    header = (
        Path(store)
        / "ms_trial_0/field_and_source_base_xds/FIELD_PHASE_CENTER_DIRECTION/zarr.json"
    )
    metadata = json.loads(header.read_text())
    metadata["attributes"]["frame"] = "icrs"
    header.write_text(json.dumps(metadata))
    with pytest.raises(tasks.TaskParameterError, match="UVW frame") as failure:
        tasks.gencal(vis=store, caltable="prior.cal", caltype="amp", parameter=[1.0])
    assert failure.value.completion.parameter == "vis"
    assert not Path("prior.cal").exists()


@pytest.mark.parametrize(("store", "table", "columns"), [
    ("ms_trial.ps.zarr", "ANTENNA", ("NAME", "STATION", "POSITION")),
    ("ms_trial_lines.ps.zarr", "SPECTRAL_WINDOW", (
        "NAME", "CHAN_FREQ", "CHAN_WIDTH", "MEAS_FREQ_REF", "REF_FREQUENCY",
    )),
], indirect=["store"])
def test_specified_msv4_append_refuses_reordered_subtables(store, table, columns):
    assert tasks.gencal(
        vis=store, caltable="gain.cal", caltype="amp",
        spw="0" if table == "ANTENNA" else "0,1",
        antenna="0,1" if table == "ANTENNA" else "0",
        pol="X", parameter=[2.0, 3.0],
    ) is None

    prior = tools.table()
    assert prior.open(f"gain.cal/{table}", nomodify=False)
    for column in columns:
        first, second = (prior.getcell(column, row) for row in (0, 1))
        assert prior.putcell(column, 0, second)
        assert prior.putcell(column, 1, first)
    assert prior.close()

    before = calibration_bytes("gain.cal")
    assert before
    with pytest.raises(tasks.TaskExecutionError, match=f"incompatible {table} identity"):
        tasks.gencal(
            vis=store, caltable="gain.cal", caltype="ph",
            antenna="1", spw="0", pol="X", parameter=[20.0],
        )
    assert calibration_bytes("gain.cal") == before


@pytest.mark.parametrize("store", ["ms_trial_ephemeris.ps.zarr"], indirect=True)
def test_specified_prior_refuses_msv4_moving_field_before_output(store):
    with pytest.raises(tasks.TaskParameterError, match="moving FIELD") as failure:
        tasks.gencal(vis=store, caltable="prior.cal", caltype="amp", parameter=[1.0])
    assert failure.value.completion.parameter == "vis"
    assert not Path("prior.cal").exists()


@pytest.mark.parametrize("store", ["ms_trial.ps.zarr"], indirect=True)
def test_specified_prior_does_not_require_decimal_msv4_scan_names(store):
    label = "calibrator-A"
    scan = Path(store) / "ms_trial_0/scan_name"
    header = scan / "zarr.json"
    metadata = json.loads(header.read_text())
    assert metadata["chunk_grid"]["configuration"]["chunk_shape"] == metadata["shape"]
    metadata["data_type"]["configuration"]["length_bytes"] = 4 * len(label)
    metadata["codecs"] = metadata["codecs"][:1]
    header.write_text(json.dumps(metadata))
    (scan / "c/0").write_bytes(np.full(metadata["shape"], label, dtype=f"<U{len(label)}").tobytes())

    assert tasks.gencal(vis=store, caltable="prior.cal", caltype="amp", parameter=[2.0]) is None
    table = tools.table()
    assert table.open("prior.cal")
    try:
        assert table.nrows() == 5
        np.testing.assert_array_equal(table.getcol("SCAN_NUMBER"), np.full(5, -1))
        np.testing.assert_array_equal(table.getcol("CPARAM"), np.full((2, 1, 5), 2.0 + 0.0j))
    finally:
        assert table.close()

    with pytest.raises(tasks.TaskExecutionError, match="no casacore scan number"):
        tasks.msconvert(vis=store, outputvis="numbered.ms", outformat="msv2")
    assert not Path("numbered.ms").exists()


@pytest.mark.parametrize(("mode", "initial", "updated"), [
    ("antpos", [0.4, 0.59, 0.63], [0.41, 0.61, 0.66]),
    ("antposvla", [0.44125542, -0.55981570, 0.63], [0.45729056, -0.57540011, 0.66]),
])
def test_manual_antenna_offsets_create_and_add(antpos_stores, mode, initial, updated):
    def parameters(path, observation):
        table = tools.table()
        assert table.open(path)
        try:
            assert "VLATrDelCorr" not in table.keywordnames()
            np.testing.assert_array_equal(table.getcol("ANTENNA1"), np.arange(3))
            np.testing.assert_array_equal(table.getcol("SPECTRAL_WINDOW_ID"), np.zeros(3))
            np.testing.assert_array_equal(table.getcol("OBSERVATION_ID"), np.full(3, observation))
            np.testing.assert_array_equal(table.getcol("SCAN_NUMBER"), np.full(3, -1))
            assert not table.getcol("FLAG").any()
            return table.getcol("FPARAM")[:, 0, :]
        finally:
            assert table.close()

    for index, vis in enumerate(antpos_stores):
        output = f"offsets-{index}.cal"
        assert tasks.gencal(
            vis=vis, caltable=output, caltype=mode, antenna="1,0", spw="1",
            parameter=[0.17, 0.28, 0.34, 0.4, 0.59, 0.63],
        ) is None
        before = parameters(output, 0)
        np.testing.assert_allclose(before[:, 0], initial, rtol=1e-6)
        np.testing.assert_array_equal(before[:, 2], np.zeros(3))
        prior = tools.table()
        assert prior.open(output, nomodify=False)
        assert prior.putkeyword("VLATrDelCorr", 2.0)
        assert prior.close()
        assert tasks.gencal(
            vis=vis, caltable=output, caltype=mode, antenna="0", parameter=[0.01, 0.02, 0.03],
        ) is None
        after = parameters(output, -1)
        np.testing.assert_allclose(after[:, 0], updated, rtol=1e-6)
        np.testing.assert_array_equal(after[:, 1:], before[:, 1:])


@pytest.mark.parametrize(("subtable", "columns"), [
    ("ANTENNA", ("NAME", "STATION", "POSITION")),
    ("SPECTRAL_WINDOW", ("NAME", "CHAN_FREQ", "CHAN_WIDTH", "MEAS_FREQ_REF", "REF_FREQUENCY")),
])
def test_msv4_manual_antenna_offsets_refuse_reordered_update(antpos_stores, subtable, columns):
    _, vis = antpos_stores
    options = dict(vis=vis, caltable="offsets.cal", caltype="antpos", antenna="0")
    assert tasks.gencal(**options, parameter=[2.0, 3.0, 4.0]) is None
    table = tools.table()
    assert table.open(f"offsets.cal/{subtable}", nomodify=False)
    for column in columns:
        first, second = (table.getcell(column, row) for row in (0, 1))
        assert table.putcell(column, 0, second)
        assert table.putcell(column, 1, first)
    assert table.close()
    before = calibration_bytes("offsets.cal")
    assert before
    with pytest.raises(tasks.TaskExecutionError, match=f"incompatible {subtable} identity"):
        tasks.gencal(**options, parameter=[0.01, 0.02, 0.03])
    assert calibration_bytes("offsets.cal") == before


@pytest.mark.parametrize(("mode", "options", "reason"), [
    ("antpos", {"antenna": "0"}, "stated OBSERVATION.TIME_RANGE"),
    ("antposvla", {"antenna": "0"}, "stated OBSERVATION.TIME_RANGE"),
    ("antpos", {}, "automatic or file-based antenna position offsets"),
    ("antpos", {"infile": "offsets.txt"}, "automatic or file-based antenna position offsets"),
])
@pytest.mark.parametrize("store", ["ms_trial.ps.zarr"], indirect=True)
def test_msv4_antenna_offsets_refuse_unrepresented_metadata(store, mode, options, reason):
    Path("offsets.txt").write_text("A0 0.01 0.02 0.03\n")
    with pytest.raises(tasks.TaskParameterError, match=reason) as failure:
        tasks.gencal(vis=store, caltable="offsets.cal", caltype=mode,
                     parameter=[0.01, 0.02, 0.03], **options)
    assert failure.value.completion.parameter == "vis"
    assert not Path("offsets.cal").exists()


@pytest.mark.parametrize(("case", "reason"), [
    ("declared-evla", "stated OBSERVATION.TIME_RANGE"),
    ("constituent-vla", None),
    ("missing", "declared overall_telescope_name"),
    ("conflicting", "consistent declared overall_telescope_name"),
])
def test_msv4_antenna_offsets_require_the_declared_telescope(antpos_stores, case, reason):
    _, vis = antpos_stores
    headers = sorted(Path(vis).glob("*/antenna_xds/zarr.json"))
    assert len(headers) == 2
    for index, header in enumerate(headers):
        metadata = json.loads(header.read_text())
        attributes = metadata["attributes"]
        assert attributes["overall_telescope_name"] == "ALMA"
        if case == "missing":
            del attributes["overall_telescope_name"]
        elif case == "declared-evla" or (case == "conflicting" and index == 1):
            attributes["overall_telescope_name"] = "EVLA"
        header.write_text(json.dumps(metadata))
        if case == "constituent-vla":
            coordinate = header.parent / "telescope_name"
            array_header = coordinate / "zarr.json"
            array = json.loads(array_header.read_text())
            assert array["shape"] == array["chunk_grid"]["configuration"]["chunk_shape"]
            array["data_type"]["configuration"]["length_bytes"] = 16
            array["codecs"] = array["codecs"][:1]
            array_header.write_text(json.dumps(array))
            names = np.full(array["shape"], "ALMA", dtype="<U4")
            names[0] = "VLA"
            (coordinate / "c/0").write_bytes(names.tobytes())

    request = dict(vis=vis, caltable="offsets.cal", caltype="antpos",
                   antenna="0", parameter=[0.1, 0.2, 0.3])
    if reason:
        with pytest.raises(tasks.TaskParameterError, match=reason) as failure:
            tasks.gencal(**request)
        assert failure.value.completion.parameter == "vis"
        assert not Path("offsets.cal").exists()
    else:
        assert tasks.gencal(**request) is None
        table = tools.table()
        assert table.open("offsets.cal/OBSERVATION")
        np.testing.assert_array_equal(table.getcol("TELESCOPE_NAME"), ["ALMA"])
        assert table.close()
        assert table.open("offsets.cal")
        assert "VLATrDelCorr" not in table.keywordnames()
        np.testing.assert_allclose(table.getcell("FPARAM", 0)[:, 0], [0.1, 0.2, 0.3])
        assert table.close()


def test_unreadable_msv2_manual_antenna_offsets_preserve_diagnostic(tmp_path):
    ms = tmp_path / "unreadable.ms"
    ms.mkdir()
    caltable = tmp_path / "offsets.cal"
    with pytest.raises(tasks.TaskExecutionError) as failure:
        tasks.gencal(vis=str(ms), caltable=str(caltable), caltype="antpos",
                     antenna="0", parameter=[0.01, 0.02, 0.03])
    assert failure.value.completion.message.startswith(
        f"failed to open measurement set {ms}: storage error: table control file is missing"
    )
    assert not caltable.exists()


def test_automatic_evla_antpos_reads_local_archive_from_env(tmp_path, monkeypatch):
    ms_v2 = "ms_trial_lines.ms"
    trial_store(tmp_path, ms_v2)
    monkeypatch.chdir(tmp_path)

    # 2010-07-17T12:00:00 UTC in MJD seconds.
    obs_start = 55394.5 * 86400.0
    obs = tools.table()
    assert obs.open(f"{ms_v2}/OBSERVATION", nomodify=False)
    assert obs.putcell("TELESCOPE_NAME", 0, "EVLA")
    assert obs.putcell("TIME_RANGE", 0, np.array([obs_start, obs_start + 3600.0]))
    assert obs.close()

    ant = tools.table()
    assert ant.open(f"{ms_v2}/ANTENNA", nomodify=False)
    for row, (name, station) in enumerate([("ea01", "W09"), ("ea02", "E02"), ("ea03", "N04")]):
        assert ant.putcell("NAME", row, name)
        assert ant.putcell("STATION", row, station)
    assert ant.close()

    blines = tmp_path / "vla-blines"
    blines.mkdir()
    (blines / "2010.htm").write_text(
        "<PRE>\n"
        "; 2010 BASELINE CORRECTIONS IN METERS\n"
        "        JUL17     JUL18  21:44     1   W09  0.0015  -0.0025  0.0035\n"
        "        JUL17     JUL18  21:44     2   E02 -0.0008   0.0000  0.0000\n"
        "</PRE>\n",
        encoding="utf-8",
    )
    (blines / "SHA256SUMS").write_text("ignored\n", encoding="utf-8")

    monkeypatch.setenv("CASA_RS_VLA_ANTPOS_DIR", str(blines))
    assert tasks.gencal(vis=ms_v2, caltable="antpos.cal", caltype="antpos") is None

    cal = tools.table()
    assert cal.open("antpos.cal")
    try:
        values = cal.getcol("FPARAM")[:, 0, :]
        np.testing.assert_allclose(values[:, 0], [0.0015, -0.0025, 0.0035], atol=1e-6)
        np.testing.assert_allclose(values[:, 1], [-0.0008, 0.0, 0.0], atol=1e-6)
        np.testing.assert_array_equal(values[:, 2], [0.0, 0.0, 0.0])
    finally:
        assert cal.close()

    monkeypatch.setenv("CASA_RS_VLA_ANTPOS_DIR", str(tmp_path / "missing-blines"))
    with pytest.raises(tasks.TaskExecutionError, match="read VLA baseline correction archive"):
        tasks.gencal(vis=ms_v2, caltable="missing.cal", caltype="antpos")
    assert not Path("missing.cal").exists()
