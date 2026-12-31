# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check manual polarized setjy models against a known spectral law."""

from contextlib import closing

import numpy as np
import pytest
from _ms_fixtures import opened, trial_store
from casars import tasks, tools


@pytest.mark.parametrize("store", ["ms_trial.ms", "ms_trial.ps.zarr"])
@pytest.mark.parametrize("reference", ["40GHz", "LSRK 7.49481145mm", "25ps"])
def test_setjy_equivalent_reference_frequencies(tmp_path, store, reference):
    source = trial_store(tmp_path, store)
    result = tasks.setjy(
        vis=source,
        field="0",
        standard="manual",
        fluxdensity=[2.5, 0, 0, 0],
        reffreq=reference,
        spix=[-0.8864, -0.1432],
        polindex=[0.1, 0.3],
        polangle=[0.3, 0.04],
        scalebychan=True,
        usescratch=True,
    )

    # The trial spectrum is in LSRK with linear feeds. All references denote
    # 40 GHz via c / wavelength or 1 / period. CASA reports channel 0 in Stokes.
    ratio = (44 + 0.128 * np.arange(8)) / 40
    intensity = 2.5 * ratio ** (-0.8864 - 0.1432 * np.log10(ratio))
    polarized = intensity * (0.1 + 0.3 * (ratio - 1))
    angle = 2 * (0.3 + 0.04 * (ratio - 1))
    q, u = polarized * np.cos(angle), polarized * np.sin(angle)
    np.testing.assert_allclose(
        result["0"]["0"]["fluxd"], [intensity[0], q[0], u[0], 0], rtol=1e-10, atol=1e-12
    )

    if store.endswith(".zarr"):
        output = tmp_path / "model.ms"
        tasks.msconvert(vis=source, outputvis=output, outformat="msv2")
        source = output
    with opened(source) as table:
        model = table.getcol("MODEL_DATA")
    expected = np.array([intensity + q, u, u, intensity - q])
    np.testing.assert_allclose(model, np.broadcast_to(expected[..., None], (4, 8, 120)), rtol=1e-7)


def test_setjy_period_does_not_bypass_catalog_model(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    with opened(source / "FIELD", writable=True) as field:
        assert field.putcell("NAME", 0, "3C286")
        assert field.putcell("PHASE_DIR", 0, np.array([[3.5298], [0.5325]]))
    tasks.setjy(
        vis=source, field="0", standard="Perley-Butler 2010", reffreq="25ps", usescratch=True
    )
    # CASA 6.7.6.14 at the trial window's first and last frequencies.
    with opened(source) as table:
        model = table.getcol("MODEL_DATA")
    endpoints = np.array([1.53071725, 1.50660813])[:, None]
    np.testing.assert_allclose(
        model[0, [0, -1]], np.broadcast_to(endpoints, (2, 120)), rtol=1e-7
    )


@pytest.mark.parametrize(
    ("window_frame", "reference", "default", "alma", "zero"),
    [
        (5, "40GHz", 2.2975843268938343, 2.2975844158542365, 2.2975861179754538),
        (1, "TOPO 40GHz", 2.2973523292737053, 2.2973522403222892, 2.2973505383743356),
    ],
)
def test_manual_point_observer(tmp_path, window_frame, reference, default, alma, zero):
    # CASA 6.7.6.14 with TOPO to LSRK and the reverse. The trial MS names
    # the VLA, so falling back to its metadata fails the ALMA control.
    source = trial_store(tmp_path, "ms_trial.ms")
    with opened(source / "SPECTRAL_WINDOW", writable=True) as window:
        assert window.putcell("MEAS_FREQ_REF", 0, window_frame)
    options = {
        "field": "0",
        "spw": "0",
        "fluxdensity": [2.5, 0, 0, 0],
        "spix": [-0.8864],
        "polindex": [0.1, 0.3],
        "polangle": [0.3, 0.04],
        "scalebychan": True,
        "reffreq": reference,
    }

    def check(result, intensity):
        np.testing.assert_allclose(result["0"]["0"]["fluxd"][0], intensity, rtol=1e-12)
        with opened(source) as ms:
            model = ms.getcol("MODEL_DATA")
        np.testing.assert_allclose((model[0, 0] + model[3, 0]) / 2, intensity, rtol=1e-7)

    check(tasks.setjy(vis=source, usescratch=True, standard="manual", **options), default)
    with closing(tools.imager()) as im:
        assert im.open(str(source), usescratch=True)
        assert im.defineimage(nx=64, ny=64)
        check(im.setjy(standard="Perley-Butler 2010", **options), default)
        measures = tools.measures()
        assert im.setoptions(location=measures.observatory("ALMA"))
        check(im.setjy(standard="Perley-Butler 2010", **options), alma)
        assert im.defineimage(nx=48, ny=48)
        check(im.setjy(standard="Perley-Butler 2010", **options), alma)
        assert im.setoptions(location=measures.position("ITRF", "0m", "0m", "0m"))
        check(im.setjy(standard="Perley-Butler 2010", **options), zero)
        assert im.setoptions()
        check(im.setjy(standard="Perley-Butler 2010", **options), default)


@pytest.mark.parametrize(
    ("window_frame", "reference", "frame"),
    [(5, "40GHz", "TOPO"), (1, "TOPO 40GHz", "LSRK")],
)
def test_polarized_virtual_spectrum_uses_channel_frame(tmp_path, window_frame, reference, frame):
    source = trial_store(tmp_path, "ms_trial.ms")
    with opened(source / "SPECTRAL_WINDOW", writable=True) as window:
        assert window.putcell("MEAS_FREQ_REF", 0, window_frame)
    tasks.setjy(
        vis=source,
        field="0",
        standard="manual",
        fluxdensity=[2.4, 0.12, -0.20, 0.03],
        spix=-0.74,
        reffreq=reference,
        usescratch=False,
    )
    with opened(source) as ms:
        model = ms.getkeyword(ms.getkeyword("definedmodel_field_0"))
    component = model["cl_0"]["container"]["component0"]
    assert component["spectrum"]["frequency"] == {
        "type": "frequency",
        "refer": frame,
        "m0": {"unit": "GHz", "value": 44.0},
    }


def _history_rows(ms_path):
    with opened(ms_path / "HISTORY") as history:
        return history.nrows()


@pytest.mark.parametrize(
    ("reference", "match"),
    [
        ("bad", "Empty QuantumHolder argument for asQuantumDouble"),
        ("TOPO bad", "Empty QuantumHolder argument for asQuantumDouble"),
        ("NaNGHz", "Empty QuantumHolder argument for asQuantumDouble"),
        ("infGHz", "Empty QuantumHolder argument for asQuantumDouble"),
        ("LSRK", "Empty QuantumHolder argument for asQuantumDouble"),
        ("1GHz foo", "Empty QuantumHolder argument for asQuantumDouble"),
        ("1Jy", r"Quantum::assure non-conforming unit type 'Jy'"),
        ("TOPO 1Jy", r"Quantum::assure non-conforming unit type 'Jy'"),
        ("1e9", r"Quantum::assure non-conforming unit type ''"),
        ("0m", "non-finite"),
        ("0s", "non-finite"),
        ("0GHz", "invalid manual flux"),
        ("-1GHz", "invalid manual flux"),
    ],
)
def test_setjy_refuses_invalid_reffreq_before_creating_model_or_history(tmp_path, reference, match):
    source = trial_store(tmp_path, "ms_trial.ms")
    history_before = _history_rows(source)

    with pytest.raises(RuntimeError, match=match):
        tasks.setjy(
            vis=source,
            field="0",
            standard="manual",
            usescratch=True,
            fluxdensity=[2.5],
            spix=-0.8,
            reffreq=reference,
        )

    with opened(source) as table:
        assert "MODEL_DATA" not in table.colnames()
    assert _history_rows(source) == history_before


@pytest.mark.parametrize(
    ("reference", "match"),
    [
        ("bad", "Empty QuantumHolder argument for asQuantumDouble"),
        ("1Jy", r"Quantum::assure non-conforming unit type 'Jy'"),
    ],
)
def test_setjy_preserves_existing_model_sentinel_and_msv4_on_bad_reffreq(tmp_path, reference, match):
    msv2 = trial_store(tmp_path, "ms_trial.ms")
    tasks.clearcal(vis=msv2, addmodel=True)
    with opened(msv2, writable=True) as table:
        sentinel = np.full(table.getcol("MODEL_DATA").shape, 7 + 8j, dtype=np.complex64)
        assert table.putcol("MODEL_DATA", sentinel)
    history_before = _history_rows(msv2)

    with pytest.raises(RuntimeError, match=match):
        tasks.setjy(
            vis=msv2,
            field="0",
            standard="manual",
            usescratch=True,
            fluxdensity=[2.5],
            spix=-0.8,
            reffreq=reference,
        )
    with opened(msv2) as table:
        np.testing.assert_array_equal(table.getcol("MODEL_DATA"), sentinel)
    assert _history_rows(msv2) == history_before

    msv2_virtual = tmp_path / "virtual"
    msv2_virtual.mkdir()
    virt = trial_store(msv2_virtual, "ms_trial.ms")
    history_before_virt = _history_rows(virt)
    with pytest.raises(RuntimeError, match=match):
        tasks.setjy(
            vis=virt,
            field="0",
            standard="manual",
            usescratch=False,
            fluxdensity=[2.5],
            spix=-0.8,
            reffreq=reference,
        )
    with opened(virt) as table:
        assert "MODEL_DATA" not in table.colnames()
        assert "definedmodel_field_0" not in table.keywordnames()
    assert _history_rows(virt) == history_before_virt

    msv4 = trial_store(tmp_path, "ms_trial.ps.zarr")
    snapshot_before = {
        path.relative_to(msv4): path.read_bytes() for path in msv4.rglob("*") if path.is_file()
    }
    with pytest.raises(RuntimeError, match=match):
        tasks.setjy(
            vis=msv4,
            field="0",
            standard="manual",
            usescratch=True,
            fluxdensity=[2.5],
            spix=-0.8,
            reffreq=reference,
        )
    snapshot_after = {
        path.relative_to(msv4): path.read_bytes() for path in msv4.rglob("*") if path.is_file()
    }
    assert snapshot_after == snapshot_before


def test_setjy_reffreq_precedence_unknown_prefix_and_empty(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")

    with pytest.raises(RuntimeError, match="Empty QuantumHolder"):
        tasks.setjy(
            vis=source, field="0", standard="manual", usescratch=True,
            fluxdensity=[2.5], spix=0, reffreq="bad",
        )
    with pytest.raises(RuntimeError, match="Empty QuantumHolder"):
        tasks.setjy(
            vis=source, field="999", standard="manual", usescratch=True,
            fluxdensity=[2.5], spix=-0.8, reffreq="bad",
        )
    with pytest.raises(ValueError, match="greater than 10"):
        tasks.setjy(
            vis=source, field="0", standard="manual", usescratch=True,
            fluxdensity=[2.5], spix=11, reffreq="bad",
        )
    with pytest.raises(RuntimeError, match="fluxdict"):
        tasks.setjy(
            vis=source, field="0", standard="fluxscale", fluxdict={},
            usescratch=True, reffreq="bad",
        )
    with pytest.raises(RuntimeError, match="No componentlist is generated"):
        tasks.setjy(
            vis=source, field="0", standard="Butler-JPL-Horizons 2012",
            fluxdensity=[1.0], usescratch=True, reffreq="bad",
        )

    accepted = tasks.setjy(
        vis=source, field="0", standard="manual", usescratch=True,
        fluxdensity=[2.5], spix=-0.8, reffreq="invalid 40GHz",
    )
    np.testing.assert_allclose(accepted["0"]["0"]["fluxd"][0], 2.5 * (44 / 40) ** -0.8, rtol=1e-10)

    empty_src = tmp_path / "empty"
    empty_src.mkdir()
    empty_ms = trial_store(empty_src, "ms_trial.ms")
    assert tasks.setjy(
        vis=empty_ms, field="0", standard="manual", usescratch=True,
        fluxdensity=[2.5], spix=-0.8, reffreq="",
    ) == {}
