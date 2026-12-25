# SPDX-License-Identifier: LGPL-3.0-or-later
"""Regression tests for PlotMS baseline axis and coloraxis='baseline' on caltables."""

from unittest.mock import patch

from matplotlib.colors import to_hex
import pytest

from casars import tasks
from casars.tasks import _plotms_plot
from casars.tools import table

from test_msexplore_formats import trial_store


def _expected_baseline_id(n_ants: int, a1: int, a2: int) -> int:
    return (n_ants + 1) * a1 - (a1 * (a1 + 1)) // 2 + a2


def _capture_plotms_document(**kwargs):
    captured = []
    configure = _plotms_plot.configure

    def record(figure, panel_axes, document, options):
        configure(figure, panel_axes, document, options)
        axes = panel_axes if isinstance(panel_axes, list) else [panel_axes]
        colors = [
            [to_hex(line.get_markerfacecolor()) for line in axis.lines]
            for axis in axes
        ]
        captured.append((document, colors))

    with patch.object(_plotms_plot, "configure", record):
        assert tasks.plotms(**kwargs) is None
    assert len(captured) == 1
    return captured[0]


def test_plotms_k0_delay_coloraxis_baseline_matches_vla_3c391_call(tmp_path):
    """Exercise the exact vla_3c391 line 742 K0 call with coloraxis='baseline'."""
    vis = trial_store(tmp_path, "ms_trial.ms")
    k0 = tmp_path / "3c391_ctm_mosaic_10s_spw0.K0"
    tasks.gaincal(
        vis=str(vis),
        caltable=str(k0),
        gaintype="K",
        refant="2",
        solint="inf",
        combine="scan",
        minsnr=0.0,
        smodel=[1.0, 0.0, 0.0, 0.0],
    )

    tb = table()
    assert tb.open(str(k0))
    try:
        ant1 = tb.getcol("ANTENNA1").tolist()
        ant2 = tb.getcol("ANTENNA2").tolist()
    finally:
        tb.close()
    assert ant2 == [-1] * len(ant1)
    unique_ant1 = sorted(set(ant1))
    assert len(unique_ant1) == 5

    # Exact call shape from tutorials/vla_3c391_continuum_mosaic.py line 742.
    png = tmp_path / "3c391-K0-delay.png"
    document, colors = _capture_plotms_document(
        vis=str(k0),
        xaxis="antenna1",
        yaxis="delay",
        coloraxis="baseline",
        plotfile=str(png),
        expformat="png",
        overwrite=True,
        showgui=False,
    )
    assert png.read_bytes().startswith(b"\x89PNG")
    expected_groups = [f"Baseline {ant}" for ant in unique_ant1]
    assert [layer["title"] for layer in document["layers"]] == expected_groups
    assert [layer["color_group"] for layer in document["layers"]] == expected_groups
    assert len(set(colors[0])) == len(unique_ant1)

    # Custom symbols still preserve distinct per-baseline colors (matching CASA).
    custom_png = tmp_path / "3c391-K0-delay-custom.png"
    _, custom_colors = _capture_plotms_document(
        vis=str(k0),
        xaxis="antenna1",
        yaxis="delay",
        coloraxis="Baseline",
        showlegend=True,
        customsymbol=True,
        symbolshape="square",
        symbolsize=8,
        symbolcolor="0000ff",
        plotfile=str(custom_png),
        expformat="png",
        overwrite=True,
        showgui=False,
    )
    assert custom_png.read_bytes().startswith(b"\x89PNG")
    assert len(set(custom_colors[0])) == len(unique_ant1)

    # Text export with xaxis='baseline' matches CASA's ANTENNA1 fallback when ANTENNA2 == -1.
    txt = tmp_path / "3c391-K0-baseline.txt"
    assert (
        tasks.plotms(
            vis=str(k0),
            xaxis="baseline",
            yaxis="delay",
            plotfile=str(txt),
            expformat="txt",
            overwrite=True,
            showgui=False,
        )
        is None
    )
    lines = txt.read_text().splitlines()
    assert any(line.startswith("# Baseline Delay ") for line in lines)
    data = [line.split() for line in lines if not line.startswith("#")]
    assert [int(row[0]) for row in data] == [int(row[5]) for row in data]


def test_plotms_g_refant_and_blcal_mueller_coloraxis_baseline(tmp_path):
    """Verify refant-bearing G tables, iteraxis/ratio forms, averaging, and blcal M tables."""
    vis = trial_store(tmp_path, "ms_trial.ms")
    g_table = tmp_path / "gain_ref2.G1"
    tasks.gaincal(
        vis=str(vis),
        caltable=str(g_table),
        gaintype="G",
        refant="2",
        solint="inf",
        minsnr=0.0,
        smodel=[1.0, 0.0, 0.0, 0.0],
    )

    tb = table()
    assert tb.open(str(g_table / "ANTENNA"))
    try:
        n_ants = tb.nrows()
    finally:
        tb.close()
    assert n_ants == 5

    expected_g_ids = [_expected_baseline_id(n_ants, a1, 2) for a1 in range(n_ants)]
    assert expected_g_ids == [2, 7, 11, 14, 16]
    expected_g_groups = [f"Baseline {idx}" for idx in expected_g_ids]

    # Mirrors vla_3c391 lines 832-833 (iteraxis='corr', gridcols=2, coloraxis='baseline').
    g_png = tmp_path / "G1-phase.png"
    document, colors = _capture_plotms_document(
        vis=str(g_table),
        xaxis="time",
        yaxis="phase",
        gridrows=1,
        gridcols=2,
        iteraxis="corr",
        coloraxis="baseline",
        plotrange=[-1, -1, -180, 180],
        plotfile=str(g_png),
        expformat="png",
        overwrite=True,
        showgui=False,
    )
    assert len(document["panels"]) == 2
    for panel, panel_colors in zip(document["panels"], colors, strict=True):
        assert [layer["color_group"] for layer in panel["layers"]] == expected_g_groups
        assert len(set(panel_colors)) == len(expected_g_groups)

    # Mirrors vla_3c391 line 846 (correlation='/', coloraxis='baseline').
    ratio_png = tmp_path / "G1-ratio.png"
    ratio_doc, _ = _capture_plotms_document(
        vis=str(g_table),
        xaxis="time",
        yaxis="phase",
        correlation="/",
        coloraxis="baseline",
        plotrange=[-1, -1, -180, 180],
        plotfile=str(ratio_png),
        expformat="png",
        overwrite=True,
        showgui=False,
    )
    assert [layer["color_group"] for layer in ratio_doc["layers"]] == expected_g_groups

    # Averaging over baselines collapses to Baseline 0; per-antenna averaging yields 0..N-1.
    avgbl_doc, _ = _capture_plotms_document(
        vis=str(g_table),
        xaxis="time",
        yaxis="amp",
        averagedata=True,
        avgbaseline=True,
        coloraxis="baseline",
        plotfile=str(tmp_path / "G1-avgbl.png"),
        expformat="png",
        overwrite=True,
        showgui=False,
    )
    assert [layer["color_group"] for layer in avgbl_doc["layers"]] == ["Baseline 0"]

    avgant_doc, _ = _capture_plotms_document(
        vis=str(g_table),
        xaxis="time",
        yaxis="amp",
        averagedata=True,
        avgantenna=True,
        coloraxis="baseline",
        plotfile=str(tmp_path / "G1-avgant.png"),
        expformat="png",
        overwrite=True,
        showgui=False,
    )
    assert [layer["color_group"] for layer in avgant_doc["layers"]] == [
        f"Baseline {ant}" for ant in range(n_ants)
    ]

    # Baseline-based Mueller table from blcal.
    m_table = tmp_path / "blcal.M"
    tasks.blcal(
        vis=str(vis),
        caltable=str(m_table),
        solint="inf",
        freqdep=False,
    )
    m_txt = tmp_path / "blcal-baseline.txt"
    assert (
        tasks.plotms(
            vis=str(m_table),
            xaxis="baseline",
            yaxis="amp",
            plotfile=str(m_txt),
            expformat="txt",
            overwrite=True,
            showgui=False,
        )
        is None
    )
    m_rows = [line.split() for line in m_txt.read_text().splitlines() if not line.startswith("#")]
    assert m_rows
    for row in m_rows:
        assert int(row[0]) == _expected_baseline_id(n_ants, int(row[5]), int(row[6]))
    expected_m_groups = [f"Baseline {idx}" for idx in sorted({int(row[0]) for row in m_rows})]

    m_doc, m_colors = _capture_plotms_document(
        vis=str(m_table),
        xaxis="time",
        yaxis="amp",
        coloraxis="baseline",
        plotfile=str(tmp_path / "blcal-cb.png"),
        expformat="png",
        overwrite=True,
        showgui=False,
    )
    assert [layer["color_group"] for layer in m_doc["layers"]] == expected_m_groups
    assert len(set(m_colors[0])) == min(len(expected_m_groups), 10)

    # Unknown coloraxis continues to be refused cleanly without writing plotfile.
    bad = tmp_path / "rejected.png"
    with pytest.raises(ValueError, match="unallowed value bogus"):
        tasks.plotms(
            vis=str(g_table),
            xaxis="time",
            yaxis="amp",
            coloraxis="bogus",
            plotfile=str(bad),
            expformat="png",
            overwrite=True,
            showgui=False,
        )
    assert not bad.exists()
