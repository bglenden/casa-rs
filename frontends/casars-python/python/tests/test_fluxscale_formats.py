# SPDX-License-Identifier: LGPL-3.0-or-later

import shutil
from pathlib import Path

import numpy as np
import pytest
from _ms_fixtures import TRIAL, opened, prepare_store
from casars import tasks, tools
from test_smoothcal_formats import extract_fixture, set_zarr_direction


def snapshot_tree(root):
    root = Path(root)
    return {
        str(path.relative_to(root)): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def prepare_fluxscale_stores(tmp_path, monkeypatch):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ms")
    ms_v2 = "ms_trial_multi.ms"
    Path("ms_trial.ms").rename(ms_v2)
    table = tools.table()

    assert table.open(f"{ms_v2}/FIELD", nomodify=False)
    try:
        assert table.copyrows(f"{ms_v2}/FIELD", startrowin=0, startrowout=1, nrow=1)
        assert table.putcell("NAME", 0, "flux_ref")
        assert table.putcell("NAME", 1, "transfer_src")
        for column in ("PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"):
            direction = np.array(table.getcell(column, 0), dtype=np.float64)
            direction[0, 0] += 0.25
            direction[1, 0] -= 0.1
            assert table.putcell(column, 1, direction)
    finally:
        assert table.close()

    assert table.open(f"{ms_v2}/SPECTRAL_WINDOW", nomodify=False)
    try:
        assert table.copyrows(f"{ms_v2}/SPECTRAL_WINDOW", startrowin=0, startrowout=1, nrow=1)
        assert table.putcell("NAME", 0, "low_band")
        assert table.putcell("NAME", 1, "high_band")
        freq0 = np.array(table.getcell("CHAN_FREQ", 0), dtype=np.float64)
        assert table.putcell("CHAN_FREQ", 1, freq0 + 1.0e9)
        assert table.putcell(
            "REF_FREQUENCY", 1, float(table.getcell("REF_FREQUENCY", 0)) + 1.0e9
        )
    finally:
        assert table.close()

    assert table.open(f"{ms_v2}/DATA_DESCRIPTION", nomodify=False)
    try:
        assert table.copyrows(f"{ms_v2}/DATA_DESCRIPTION", startrowin=0, startrowout=1, nrow=1)
        assert table.putcell("SPECTRAL_WINDOW_ID", 1, 1)
    finally:
        assert table.close()

    assert table.open(ms_v2, nomodify=False)
    try:
        _, times = np.unique(table.getcol("TIME"), return_inverse=True)
        positions = times % 4
        fields = np.array([0, 1, 0, 1], dtype=np.int32)[positions]
        scans = np.array([1, 2, 1, 2], dtype=np.int32)[positions]
        ddids = np.array([0, 0, 1, 1], dtype=np.int32)[positions]
        assert table.putcol("FIELD_ID", fields)
        assert table.putcol("SCAN_NUMBER", scans)
        assert table.putcol("DATA_DESC_ID", ddids)
        data = np.array(table.getcol("DATA"))
        # Scale transfer visibilities so gaincal produces known distinct ratios per SPW.
        data[..., (fields == 1) & (ddids == 0)] *= 0.5
        data[..., (fields == 1) & (ddids == 1)] *= 0.25
        assert table.putcol("DATA", data)
    finally:
        assert table.close()

    ms_v4 = "ms_trial_multi.ps.zarr"
    tasks.msconvert(vis=ms_v2, outputvis=ms_v4, outformat="msv4", withpointing=False)

    assert tasks.gaincal(
        vis=ms_v2,
        caltable="solved_v2.cal",
        gaintype="G",
        calmode="ap",
        solint="300s",
        refant="0",
        smodel=[1.0, 0.0, 0.0, 0.0],
    ) is not None
    assert tasks.gaincal(
        vis=ms_v4,
        caltable="solved_v4.cal",
        gaintype="G",
        calmode="ap",
        solint="300s",
        refant="0",
        smodel=[1.0, 0.0, 0.0, 0.0],
    ) is not None
    return ms_v2, ms_v4


def read_caltable_columns(path):
    table = tools.table()
    assert table.open(str(path))
    try:
        return {
            col: np.array(table.getcol(col))
            for col in ("TIME", "FIELD_ID", "SPECTRAL_WINDOW_ID", "ANTENNA1", "CPARAM", "FLAG")
        }
    finally:
        assert table.close()


def assert_reports_match(left, right):
    np.testing.assert_array_equal(left["spwID"], right["spwID"])
    np.testing.assert_array_equal(left["spwName"], right["spwName"])
    assert np.allclose(left["freq"], right["freq"], rtol=0, atol=1e-6)
    field_keys = [key for key in left if key not in {"spwID", "spwName", "freq"}]
    assert sorted(field_keys) == sorted(key for key in right if key not in {"spwID", "spwName", "freq"})
    for key in field_keys:
        assert left[key]["fieldName"] == right[key]["fieldName"]
        assert np.allclose(left[key]["spidx"], right[key]["spidx"], rtol=1e-12, atol=1e-12)
        assert np.allclose(left[key]["fitFluxd"], right[key]["fitFluxd"], rtol=1e-12, atol=1e-12)
        for spw in left["spwID"]:
            np.testing.assert_allclose(
                left[key][str(spw)]["fluxd"],
                right[key][str(spw)]["fluxd"],
                rtol=1e-12,
                atol=1e-12,
            )


@pytest.mark.parametrize("incremental", [False, True])
def test_fluxscale_agrees_between_msv2_and_msv4_and_preserves_store(
    tmp_path, monkeypatch, incremental,
):
    ms_v2, ms_v4 = prepare_fluxscale_stores(tmp_path, monkeypatch)
    before_v4 = snapshot_tree(ms_v4)

    ref_report = tasks.fluxscale(
        vis=ms_v2,
        caltable="solved_v2.cal",
        fluxtable="scaled_v2.cal",
        reference=["0"],
        transfer=["1"],
        incremental=incremental,
        listfile="report_v2.txt",
    )
    cand_report = tasks.fluxscale(
        vis=ms_v4,
        caltable="solved_v2.cal",
        fluxtable="scaled_v4.cal",
        reference=["0"],
        transfer=["1"],
        incremental=incremental,
        listfile="report_v4.txt",
    )

    assert_reports_match(ref_report, cand_report)
    assert snapshot_tree(ms_v4) == before_v4
    assert Path("report_v4.txt").read_text() == Path("report_v2.txt").read_text()

    cols_v2 = read_caltable_columns("scaled_v2.cal")
    cols_v4 = read_caltable_columns("scaled_v4.cal")
    for name in cols_v2:
        np.testing.assert_array_equal(cols_v2[name], cols_v4[name], err_msg=name)


def test_fluxscale_reversed_reference_windows_feed_setjy(tmp_path, monkeypatch):
    ms_v2, ms_v4 = prepare_fluxscale_stores(tmp_path, monkeypatch)
    # Reference gains are 1 and 2. Pair each transfer window with the opposite
    # reference. Symmetric antenna scatter gives the fit nonzero uncertainties.
    centers = np.array([44.448, 45.448])
    with opened("solved_v2.cal", writable=True) as table:
        window = table.getcol("SPECTRAL_WINDOW_ID")
        antenna = table.getcol("ANTENNA1")
        transfer = table.getcol("FIELD_ID") == 1
        ratio = (2 + (antenna - 2) / 256) * centers[0] / centers[window]
        gains = table.getcol("CPARAM")
        gains[:] = np.where(transfer, (2 - window) * ratio, 1 + window)
        assert table.putcol("CPARAM", gains)
        assert table.putcol("FLAG", np.zeros_like(table.getcol("FLAG")))

    report = tasks.fluxscale(
        vis=ms_v4, caltable="solved_v2.cal", fluxtable="scaled.cal",
        reference=["0"], transfer=["1"], refspwmap=[1, 0], fitorder=1,
    )
    # Flux is the square of the mean gain ratio, 4 Jy at 44.448 GHz.
    fluxes = [report["1"][str(i)]["fluxd"][0] for i in range(2)]
    np.testing.assert_allclose(fluxes, 4 * (centers[0] / centers) ** 2, rtol=1e-6)
    np.testing.assert_allclose(report["1"]["spidx"][1], -2, rtol=1e-5)
    with opened(ms_v2) as table:
        fields = table.getcol("FIELD_ID")
        windows = table.getcol("DATA_DESC_ID")
    np.testing.assert_array_equal(np.bincount(2 * fields + windows), [30] * 4)
    result = tasks.setjy(
        vis=ms_v2, field="1", standard="fluxscale", fluxdict=report,
        scalebychan=True, usescratch=True,
    )
    # scalebychan selects the first channel for the reported flux. The stored
    # power-law model alone cannot distinguish this from the window median.
    first = np.array([44, 45])
    reported = [result["1"][str(i)]["fluxd"][0] for i in range(2)]
    np.testing.assert_allclose(reported, 4 * (centers[0] / first) ** 2, rtol=1e-6)
    with opened(ms_v2) as table:
        model = table.getcol("MODEL_DATA")
    frequency = first[windows] + 0.128 * np.arange(8)[:, None]
    expected = np.where(fields == 1, 4 * (centers[0] / frequency) ** 2, 1)
    for pol in (0, 3):
        np.testing.assert_allclose(model[pol], expected, rtol=1e-6)
    np.testing.assert_array_equal(model[1:3], 0)


def test_fluxscale_handles_msv4_solved_table_implicit_transfer_append_and_selections(
    tmp_path, monkeypatch,
):
    _, ms_v4 = prepare_fluxscale_stores(tmp_path, monkeypatch)
    before_v4 = snapshot_tree(ms_v4)

    implicit = tasks.fluxscale(
        vis=ms_v4,
        caltable="solved_v4.cal",
        fluxtable="scaled_implicit.cal",
        reference=["flux_ref_0"],
        transfer=[],
        antenna="0,1,2",
        scan="1,2",
    )
    explicit = tasks.fluxscale(
        vis=ms_v4,
        caltable="solved_v4.cal",
        fluxtable="scaled_explicit.cal",
        reference=["flux_ref_0"],
        transfer=["transfer_src_1"],
        antenna="0,1,2",
        scan="1,2",
    )
    assert_reports_match(implicit, explicit)
    assert implicit["1"]["0"]["fluxd"][0] > 0.0
    assert snapshot_tree(ms_v4) == before_v4

    before_append = read_caltable_columns("scaled_explicit.cal")
    nrows_before = len(before_append["FIELD_ID"])
    tasks.fluxscale(
        vis=ms_v4,
        caltable="solved_v4.cal",
        fluxtable="scaled_explicit.cal",
        reference=["flux_ref_0"],
        transfer=["transfer_src_1"],
        antenna="0,1,2",
        scan="1,2",
        append=True,
    )
    assert snapshot_tree(ms_v4) == before_v4
    after_append = read_caltable_columns("scaled_explicit.cal")
    assert len(after_append["FIELD_ID"]) == 2 * nrows_before

    def sorted_rows(cols):
        order = np.lexsort((cols["ANTENNA1"], cols["TIME"], cols["SPECTRAL_WINDOW_ID"], cols["FIELD_ID"]))
        return {
            col: (val[..., order] if col in {"CPARAM", "FLAG"} else val[order])
            for col, val in cols.items()
        }

    before_sorted = sorted_rows(before_append)
    after_sorted = sorted_rows(after_append)
    for offset in (0, 1):
        np.testing.assert_allclose(
            after_sorted["CPARAM"][..., offset::2],
            before_sorted["CPARAM"],
            rtol=1e-6,
            atol=1e-6,
        )
        for col in ("FIELD_ID", "SPECTRAL_WINDOW_ID", "ANTENNA1", "TIME"):
            np.testing.assert_array_equal(
                after_sorted[col][offset::2], before_sorted[col], err_msg=f"{col}[{offset}::2]",
            )


def test_fluxscale_binds_reordered_caltable_fields_by_physical_msv4_identity(
    tmp_path, monkeypatch,
):
    ms_v2, ms_v4 = prepare_fluxscale_stores(tmp_path, monkeypatch)
    baseline = tasks.fluxscale(
        vis=ms_v2,
        caltable="solved_v2.cal",
        fluxtable="baseline_v2.cal",
        reference=["flux_ref"],
        transfer=[],
    )
    baseline_cols = read_caltable_columns("baseline_v2.cal")

    table = tools.table()
    assert table.open("solved_v2.cal/FIELD", nomodify=False)
    for col in table.colnames():
        values = table.getcol(col)
        assert table.putcol(col, values[..., ::-1])
    assert table.close()

    assert table.open("solved_v2.cal", nomodify=False)
    fields = np.array(table.getcol("FIELD_ID"), dtype=np.int32)
    assert table.putcol("FIELD_ID", 1 - fields)
    assert table.close()

    report = tasks.fluxscale(
        vis=ms_v4,
        caltable="solved_v2.cal",
        fluxtable="reordered.cal",
        reference=["flux_ref"],
        transfer=[],
    )
    assert report["0"]["fieldName"] == "transfer_src"
    for spw in ("0", "1"):
        np.testing.assert_allclose(
            report["0"][spw]["fluxd"], baseline["1"][spw]["fluxd"], rtol=1e-12, atol=1e-12,
        )
    np.testing.assert_allclose(
        read_caltable_columns("reordered.cal")["CPARAM"],
        baseline_cols["CPARAM"],
        rtol=1e-6,
        atol=1e-6,
    )

    with pytest.raises(tasks.TaskParameterError, match="for incremental=True") as failure:
        tasks.fluxscale(
            vis=ms_v4,
            caltable="solved_v2.cal",
            fluxtable="reordered_inc.cal",
            reference=["flux_ref"],
            transfer=[],
            incremental=True,
        )
    assert failure.value.completion.parameter == "vis"
    assert not Path("reordered_inc.cal").exists()


@pytest.mark.parametrize(
    ("subtable", "column", "offset", "reason"),
    [
        ("SPECTRAL_WINDOW", "CHAN_FREQ", 1.0e6, "spectral window"),
        ("ANTENNA", "POSITION", 100.0, "antenna"),
    ],
)
def test_fluxscale_incremental_refuses_mismatched_msv4_subtables(
    tmp_path, monkeypatch, subtable, column, offset, reason,
):
    _, ms_v4 = prepare_fluxscale_stores(tmp_path, monkeypatch)
    cal = "mismatched_inc.cal"
    shutil.copytree("solved_v2.cal", cal)
    table = tools.table()
    assert table.open(f"{cal}/{subtable}", nomodify=False)
    value = table.getcell(column, 0)
    assert table.putcell(column, 0, value + offset)
    assert table.close()

    with pytest.raises(tasks.TaskParameterError, match=reason) as failure:
        tasks.fluxscale(
            vis=ms_v4,
            caltable=cal,
            fluxtable="bad_inc.cal",
            reference=["0"],
            transfer=["1"],
            incremental=True,
        )
    assert failure.value.completion.parameter == "vis"
    assert not Path("bad_inc.cal").exists()


def test_fluxscale_refuses_mismatched_reference_or_implicit_transfer_field(
    tmp_path, monkeypatch,
):
    _, ms_v4 = prepare_fluxscale_stores(tmp_path, monkeypatch)

    table = tools.table()
    assert table.open("solved_v2.cal/FIELD", nomodify=False)
    phase_ref = np.array(table.getcell("PHASE_DIR", 0), dtype=np.float64)
    phase_transfer = np.array(table.getcell("PHASE_DIR", 1), dtype=np.float64)
    # Shift transfer field direction first: implicit transfer=[] must catch it before writing.
    phase_transfer[0, 0] += 0.05
    assert table.putcell("PHASE_DIR", 1, phase_transfer)
    assert table.close()

    with pytest.raises(tasks.TaskParameterError, match="absent from the MSv4 store") as failure:
        tasks.fluxscale(
            vis=ms_v4,
            caltable="solved_v2.cal",
            fluxtable="bad_transfer.cal",
            reference=["0"],
            transfer=[],
        )
    assert failure.value.completion.parameter == "vis"
    assert not Path("bad_transfer.cal").exists()

    assert table.open("solved_v2.cal/FIELD", nomodify=False)
    phase_ref[0, 0] += 0.05
    assert table.putcell("PHASE_DIR", 0, phase_ref)
    assert table.close()

    with pytest.raises(tasks.TaskParameterError, match="absent from the MSv4 store") as failure:
        tasks.fluxscale(
            vis=ms_v4,
            caltable="solved_v2.cal",
            fluxtable="bad_ref.cal",
            reference=["0"],
            transfer=["1"],
        )
    assert failure.value.completion.parameter == "vis"
    assert not Path("bad_ref.cal").exists()


def test_fluxscale_refuses_ambiguous_polynomial_indirect_and_ephemeris_fields(
    tmp_path, monkeypatch,
):
    _, ms_v4 = prepare_fluxscale_stores(tmp_path, monkeypatch)
    table = tools.table()

    with pytest.raises(tasks.TaskParameterError, match='required parameter "reference"') as failure:
        tasks.fluxscale(
            vis=ms_v4,
            caltable="solved_v2.cal",
            fluxtable="whitespace.cal",
            reference=["   "],
            transfer=["1"],
        )
    assert failure.value.completion.parameter == "reference"
    assert not Path("whitespace.cal").exists()

    # Duplicate matching field -> ambiguous identity.
    ambig_cal = "ambiguous_in.cal"
    shutil.copytree("solved_v2.cal", ambig_cal)
    assert table.open(f"{ambig_cal}/FIELD", nomodify=False)
    assert table.copyrows(f"{ambig_cal}/FIELD", startrowin=0, startrowout=2, nrow=1)
    assert table.close()
    with pytest.raises(tasks.TaskParameterError, match="ambiguous MSv4 identity") as failure:
        tasks.fluxscale(
            vis=ms_v4,
            caltable=ambig_cal,
            fluxtable="ambiguous.cal",
            reference=["0"],
            transfer=["1"],
        )
    assert failure.value.completion.parameter == "vis"
    assert not Path("ambiguous.cal").exists()

    # Polynomial calibration FIELD -> unsupported.
    poly_cal = "poly_in.cal"
    shutil.copytree("solved_v2.cal", poly_cal)
    assert table.open(f"{poly_cal}/FIELD", nomodify=False)
    assert table.putcell("NUM_POLY", 1, 1)
    assert table.close()
    with pytest.raises(tasks.TaskParameterError, match="polynomial calibration FIELD") as failure:
        tasks.fluxscale(
            vis=ms_v4,
            caltable=poly_cal,
            fluxtable="poly.cal",
            reference=["1"],
        )
    assert failure.value.completion.parameter == "vis"
    assert not Path("poly.cal").exists()

    # Indirect (TaQL view) calibration FIELD -> unsupported.
    indirect_cal = Path("indirect_in.cal")
    shutil.copytree("solved_v2.cal", indirect_cal)
    stored = indirect_cal / "FIELD"
    backing = stored.rename(indirect_cal / "field-storage")
    assert table.open(str(backing))
    view = table.query("NAME != ''", name=str(stored))
    assert view.close()
    assert table.close()
    with pytest.raises(tasks.TaskParameterError, match="calibration FIELD reference") as failure:
        tasks.fluxscale(
            vis=ms_v4,
            caltable=str(indirect_cal),
            fluxtable="indirect.cal",
            reference=["0"],
            transfer=["1"],
        )
    assert failure.value.completion.parameter == "vis"
    assert not Path("indirect.cal").exists()

    # Ephemeris-tracking MSv4 field -> unsupported.
    ephem_cal = "ephem_in.cal"
    shutil.copytree("solved_v2.cal", ephem_cal)
    extract_fixture(TRIAL / "ms_trial_ephemeris.ps.zarr.tgz", tmp_path)
    ephem_store = Path("ms_trial_ephemeris.ps.zarr")
    ephem_field = ephem_store / "ms_trial_ephemeris_0/field_and_source_base_xds"
    for name in ("SOURCE_DIRECTION", "FIELD_PHASE_CENTER_DIRECTION"):
        set_zarr_direction(ephem_field / name, 0.0, 0.0)
    assert table.open(f"{ephem_cal}/FIELD", nomodify=False)
    assert table.putcell("NAME", 0, "trial")
    assert table.putcell("PHASE_DIR", 0, np.zeros((2, 1)))
    assert table.close()

    with pytest.raises(tasks.TaskParameterError, match="ephemeris-tracking MSv4 field") as failure:
        tasks.fluxscale(
            vis=str(ephem_store),
            caltable=ephem_cal,
            fluxtable="ephem.cal",
            reference=["0"],
            transfer=["1"],
        )
    assert failure.value.completion.parameter == "vis"
    assert not Path("ephem.cal").exists()
