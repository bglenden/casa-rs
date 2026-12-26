# SPDX-License-Identifier: LGPL-3.0-or-later
"""End-to-end tests for stateful multi-plotindex PlotMS overlays (#2768)."""

from __future__ import annotations

import gc
import weakref
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pytest
from casars import tasks
from _ms_fixtures import trial_store
from casars.tasks import _plotms_plot
from casars.tasks._plotms_session import (
    current_plotms_session,
    plotms_session,
    reset_plotms_session,
)
from casars.tools import table
from PIL import Image


def _make_uv_weight_ms(
    tmp_path: Path,
    name: str,
    uv_range: tuple[float, float],
    wt_range: tuple[float, float],
) -> tuple[Path, np.ndarray]:
    """Build a small MS with distinct unaveraged UV distance and weight coordinates."""
    subdir = tmp_path / name
    subdir.mkdir()
    ms_path = trial_store(subdir, "ms_trial.ms")
    tb = table()
    assert tb.open(str(ms_path), nomodify=False)
    try:
        nrows = tb.nrows()
        uvs = np.linspace(uv_range[0], uv_range[1], nrows)
        uvw = np.zeros((3, nrows), dtype=np.float64)
        uvw[0] = uvs
        assert tb.putcol("UVW", uvw)
        weights = tb.getcol("WEIGHT")
        wt_vals = np.linspace(wt_range[0], wt_range[1], nrows, dtype=np.float32)
        weights[:] = wt_vals[None, :]
        assert tb.putcol("WEIGHT", weights)
        flags = np.zeros_like(tb.getcol("FLAG"), dtype=bool)
        assert tb.putcol("FLAG", flags)
        assert tb.putcol("FLAG_ROW", np.zeros(nrows, dtype=bool))
        ncorr = weights.shape[0]
        expected = np.column_stack((np.repeat(uvs, ncorr), np.repeat(wt_vals.astype(float), ncorr)))
    finally:
        tb.close()
    return ms_path, expected


def _pixel_bbox(png_path: Path, target_rgb: tuple[int, int, int], tolerance: int = 35):
    arr = np.asarray(Image.open(png_path).convert("RGB"), dtype=np.int16)
    mask = np.max(np.abs(arr - list(target_rgb)), axis=-1) < tolerance
    ys, xs = np.nonzero(mask)
    if xs.size == 0:
        return 0, None
    return int(xs.size), (int(xs.min()), int(xs.max()), int(ys.min()), int(ys.max()))


def test_m100_two_call_black_and_red_overlay_and_clearplots_reset(tmp_path):
    from matplotlib.colors import to_hex

    ms_12m, coords_12m = _make_uv_weight_ms(tmp_path, "m100_12m", (10.0, 40.0), (1.0, 2.0))
    ms_7m, coords_7m = _make_uv_weight_ms(tmp_path, "m100_7m", (50.0, 90.0), (3.0, 4.0))

    layer0_png = tmp_path / "12m_7m_WT_layer0.png"
    overlay_png = tmp_path / "12m_7m_WT.png"
    reset_png = tmp_path / "7m_only_reset.png"

    captured = []
    orig_configure = _plotms_plot.configure

    def spy_configure(figure, panel_axes, document, options, **kwargs):
        orig_configure(figure, panel_axes, document, options, **kwargs)
        axis = figure.axes[0]
        captured.append(
            {
                "xlim": axis.get_xlim(),
                "ylim": axis.get_ylim(),
                "xlabel": axis.get_xlabel(),
                "ylabel": axis.get_ylabel(),
                "lines": [
                    (
                        line.get_gid(),
                        to_hex(line.get_markerfacecolor()),
                        to_hex(line.get_markeredgecolor()),
                        np.asarray(line.get_xydata(), dtype=float).copy(),
                    )
                    for line in axis.lines
                ],
            }
        )

    common = {"xaxis": "uvdist", "yaxis": "wt", "spw": "0:1", "showgui": False, "overwrite": True,
                  "width": 500, "height": 360, "dpi": 100}

    with (
        plotms_session() as session,
        patch.object(_plotms_plot, "configure", side_effect=spy_configure),
    ):
            # Call 1: plotindex=0, clearplots=True (black 12m layer).
            assert tasks.plotms(
                vis=str(ms_12m), clearplots=True, plotindex=0,
                customsymbol=True, symbolshape="circle", symbolsize=6, symbolcolor="000000",
                plotfile=str(layer0_png), **common,
            ) is None
            assert session.num_plots == 1
            layer0_bytes = layer0_png.read_bytes()
            assert layer0_bytes.startswith(b"\x89PNG")

            # Call 2: plotindex=1, clearplots=False (red 7m overlay onto black 12m layer).
            assert tasks.plotms(
                vis=str(ms_7m), clearplots=False, plotindex=1,
                customsymbol=True, symbolshape="circle", symbolsize=6, symbolcolor="ff0000",
                plotfile=str(overlay_png), **common,
            ) is None
            assert session.num_plots == 2
            assert overlay_png.read_bytes().startswith(b"\x89PNG")
            # Call 1's exported PNG must remain untouched.
            assert layer0_png.read_bytes() == layer0_bytes

            # Call 3: clearplots=True resets session to only 7m red points and rescales axes.
            assert tasks.plotms(
                vis=str(ms_7m), clearplots=True, plotindex=0,
                customsymbol=True, symbolshape="circle", symbolsize=6, symbolcolor="ff0000",
                plotfile=str(reset_png), **common,
            ) is None
            assert session.num_plots == 1

    assert len(captured) == 3
    first, overlaid, reset = captured

    # Single-call layer 0 check.
    assert len(first["lines"]) == 1
    assert first["lines"][0][1] == "#000000"
    np.testing.assert_allclose(first["lines"][0][3], coords_12m, rtol=1e-6, atol=1e-6)
    assert first["xlim"][1] < 50.0
    assert first["ylim"][1] < 3.0

    # Two-call overlay retains BOTH datasets, exact coordinates, distinct colors, and shared axes.
    assert len(overlaid["lines"]) == 2
    gid0, face0, edge0, xy0 = overlaid["lines"][0]
    gid1, face1, edge1, xy1 = overlaid["lines"][1]
    assert gid0.startswith("p0:") and gid1.startswith("p1:")
    assert face0 == edge0 == "#000000"
    assert face1 == edge1 == "#ff0000"
    np.testing.assert_allclose(xy0, coords_12m, rtol=1e-6, atol=1e-6)
    np.testing.assert_allclose(xy1, coords_7m, rtol=1e-6, atol=1e-6)
    assert overlaid["xlim"][0] <= 10.0 and overlaid["xlim"][1] >= 90.0
    assert overlaid["ylim"][0] <= 1.0 and overlaid["ylim"][1] >= 4.0
    assert "UV Distance" in overlaid["xlabel"]
    assert "Weight" in overlaid["ylabel"]

    # Pixel verification: layer0 has zero red, overlay has red markers in upper-right and black in lower-left.
    assert _pixel_bbox(layer0_png, (255, 0, 0))[0] == 0
    red_count, red_bbox = _pixel_bbox(overlay_png, (255, 0, 0))
    assert red_count > 100 and red_bbox is not None
    assert red_bbox[0] > 200  # upper-right half along x

    # Reset check: only red 7m points remain, axes rescaled away from 12m range.
    assert len(reset["lines"]) == 1
    assert reset["lines"][0][1] == "#ff0000"
    np.testing.assert_allclose(reset["lines"][0][3], coords_7m, rtol=1e-6, atol=1e-6)
    assert reset["xlim"][0] > 40.0 and reset["xlim"][1] >= 90.0
    assert reset["ylim"][0] > 2.0 and reset["ylim"][1] >= 4.0


@pytest.mark.parametrize("index", [1, True, np.int32(1)])
def test_overlay_blue_and_red_rendered_pixel_quadrants(tmp_path, index):
    """Verify rendered raster geometry places slot 0 in lower-left and slot 1 in upper-right."""
    ms_a, _ = _make_uv_weight_ms(tmp_path, "blue_ms", (10.0, 40.0), (1.0, 2.0))
    ms_b, _ = _make_uv_weight_ms(tmp_path, "red_ms", (50.0, 90.0), (3.0, 4.0))
    overlay_png = tmp_path / "blue_red.png"
    reset_png = tmp_path / "red_only.png"

    common = {"xaxis": "uvdist", "yaxis": "wt", "spw": "0:1", "showgui": False, "overwrite": True,
                  "width": 500, "height": 360, "dpi": 100, "customsymbol": True, "symbolshape": "circle", "symbolsize": 8}

    with plotms_session():
        tasks.plotms(vis=str(ms_a), clearplots=True, plotindex=0, symbolcolor="0000ff", **common)
        tasks.plotms(vis=str(ms_b), clearplots=False, plotindex=index, symbolcolor="ff0000",
                     plotfile=str(overlay_png), **common)
        tasks.plotms(vis=str(ms_b), clearplots=True, plotindex=0, symbolcolor="ff0000",
                     plotfile=str(reset_png), **common)

    blue_n, blue_box = _pixel_bbox(overlay_png, (0, 0, 255))
    red_n, red_box = _pixel_bbox(overlay_png, (255, 0, 0))
    assert blue_n > 200 and red_n > 200
    assert blue_box is not None and red_box is not None
    # On shared axes [10..90] x [1..4], blue (10..40, 1..2) sits strictly left and below red (50..90, 3..4).
    assert blue_box[1] < red_box[0], (blue_box, red_box)
    assert blue_box[2] > red_box[3], (blue_box, red_box)  # image y increases downward

    # After clearplots=True reset, zero blue pixels remain.
    assert _pixel_bbox(reset_png, (0, 0, 255))[0] == 0
    assert _pixel_bbox(reset_png, (255, 0, 0))[0] > 200


def test_numpy_plotindex_clamps_and_replaces_the_exported_slot(tmp_path):
    ms = trial_store(tmp_path, "ms_trial.ms")
    common = dict(vis=str(ms), xaxis="uvdist", yaxis="wt", spw="0:1", showgui=False, clearplots=False)
    with plotms_session() as session:
        for index, expected in ((False, 0), (np.uint64(5), 1), (np.array(1), 1)):
            output = tmp_path / f"slot_{type(index).__name__}.txt"
            tasks.plotms(plotindex=index, plotfile=str(output), title=output.stem, **common)
            assert f"# From plot {expected}" in output.read_text().splitlines()
            assert session.num_plots == expected + 1
            assert session.slots[expected].values["title"] == output.stem


def test_replay_owns_numpy_axes(tmp_path):
    ms, _ = _make_uv_weight_ms(tmp_path, "axes", (10.0, 40.0), (1.0, 2.0))
    common = dict(vis=str(ms), xaxis="uvdist", spw="0:1", showgui=False)
    axes = np.array(["wt", "data"], dtype="U16")
    owner = weakref.ref(axes)
    output = tmp_path / "replay.png"
    with plotms_session() as session:
        tasks.plotms(yaxis=axes[:1], ydatacolumn=axes[1:], **common)
        axes[:] = "invalid"
        tasks.plotms(yaxis="wt", plotindex=1, clearplots=False, plotfile=str(output), **common)
        assert session.num_plots == 2
        assert output.read_bytes().startswith(b"\x89PNG")
        del axes
        gc.collect()
        assert owner() is None


def test_plotindex_refusals_preserve_the_previous_slot(tmp_path):
    ms = trial_store(tmp_path, "ms_trial.ms")
    common = dict(vis=str(ms), xaxis="uvdist", yaxis="wt", showgui=False)
    with plotms_session() as session:
        tasks.plotms(plotindex=False, **common)
        before = session.slots
        for index in (1.0, "1", np.bool_(True), np.array([1]), np.array(1.0)):
            with pytest.raises(TypeError, match="cInt"):
                tasks.plotms(plotindex=index, clearplots=False, **common)
            assert session.slots == before
        for index in (2**64, np.uint64(2**64 - 1)):
            with pytest.raises(ValueError, match="i64"):
                tasks.plotms(plotindex=index, clearplots=False, **common)
            assert session.slots == before


def test_empty_plotms_checks_session_controls_before_reset(tmp_path):
    ms = trial_store(tmp_path, "ms_trial.ms")
    with plotms_session() as session:
        tasks.plotms(vis=str(ms), xaxis="uvdist", yaxis="wt", gridcols=2, showgui=False)
        before = session.slots
        for index, clear, error, message in (
            (1, True, ValueError, "nonzero plotindex"),
            (True, True, ValueError, "nonzero plotindex"),
            (np.int64(1), True, ValueError, "nonzero plotindex"),
            (np.array(1), np.bool_(True), ValueError, "nonzero plotindex"),
            (np.int32(-1), False, ValueError, "negative plotindex"),
            (np.bool_(False), True, TypeError, "cInt"),
            (np.array([0]), True, TypeError, "cInt"),
            (0.0, True, TypeError, "cInt"),
            (2**64, False, ValueError, "i64"),
            (0, 1, TypeError, "cBool"),
            (0, np.array([True]), TypeError, "cBool"),
        ):
            with pytest.raises(error, match=message):
                tasks.plotms(plotindex=index, clearplots=clear, showgui=False)
            assert session.slots == before
            assert session.grid == (1, 2)

        tasks.plotms(plotindex=np.uint64(1), clearplots=np.array(False), showgui=False)
        assert session.slots == before
        tasks.plotms(plotindex=np.array(0), clearplots=np.bool_(True), showgui=False)
        assert session.num_plots == 0
        assert session.grid == (1, 1)


def test_replace_slot_zero_clamping_and_multi_cell_grid(tmp_path):
    ms_a, coords_a = _make_uv_weight_ms(tmp_path, "slot_a", (10.0, 40.0), (1.0, 2.0))
    ms_b, coords_b = _make_uv_weight_ms(tmp_path, "slot_b", (50.0, 90.0), (3.0, 4.0))
    common = {"xaxis": "uvdist", "yaxis": "wt", "spw": "0:1", "showgui": False, "overwrite": True,
                  "width": 500, "height": 360, "dpi": 100, "customsymbol": True, "symbolshape": "circle", "symbolsize": 7}

    with plotms_session() as session:
        # Plot 0 (blue), then plotindex=5 (clamped to 1, red).
        tasks.plotms(vis=str(ms_a), clearplots=True, plotindex=0, symbolcolor="0000ff", **common)
        tasks.plotms(vis=str(ms_b), clearplots=False, plotindex=5, symbolcolor="ff0000", **common)
        assert session.num_plots == 2

        # Replace slot 0 with green while preserving slot 1 (red).
        rep_png = tmp_path / "replaced_slot0.png"
        tasks.plotms(vis=str(ms_a), clearplots=False, plotindex=0, symbolcolor="00cc00",
                     plotfile=str(rep_png), **common)
        assert session.num_plots == 2
        assert _pixel_bbox(rep_png, (0, 0, 255))[0] == 0
        assert _pixel_bbox(rep_png, (0, 204, 0))[0] > 100
        assert _pixel_bbox(rep_png, (255, 0, 0))[0] > 100

        # Multi-cell grid (1x2): slot 0 in (0, 0) blue, slot 1 in (0, 1) red.
        grid_png = tmp_path / "grid_1x2.png"
        grid_capture = []
        orig_configure = _plotms_plot.configure

        def spy(figure, panel_axes, document, options, **kwargs):
            orig_configure(figure, panel_axes, document, options, **kwargs)
            grid_capture.append(
                [
                    (
                        axis.get_subplotspec().rowspan.start,
                        axis.get_subplotspec().colspan.start,
                        axis.get_xlim(),
                        np.asarray(axis.lines[0].get_xydata(), dtype=float).copy(),
                    )
                    for axis in figure.axes
                ]
            )

        with patch.object(_plotms_plot, "configure", side_effect=spy):
            tasks.plotms(vis=str(ms_a), clearplots=True, plotindex=0,
                         gridrows=1, gridcols=2, rowindex=0, colindex=0,
                         symbolcolor="0000ff", **common)
            tasks.plotms(vis=str(ms_b), clearplots=False, plotindex=1,
                         gridrows=1, gridcols=2, rowindex=0, colindex=1,
                         symbolcolor="ff0000", plotfile=str(grid_png), **common)

        assert len(grid_capture) == 1
        panel0, panel1 = grid_capture[0]
        assert (panel0[0], panel0[1]) == (0, 0)
        assert (panel1[0], panel1[1]) == (0, 1)
        assert panel0[2][1] < 45.0 and panel1[2][0] > 45.0
        np.testing.assert_allclose(panel0[3], coords_a, rtol=1e-6, atol=1e-6)
        np.testing.assert_allclose(panel1[3], coords_b, rtol=1e-6, atol=1e-6)


def test_failed_second_additions_preserve_slot_zero_and_existing_files(tmp_path):
    ms_a, coords_a = _make_uv_weight_ms(tmp_path, "valid_a", (10.0, 40.0), (1.0, 2.0))
    ms_b, coords_b = _make_uv_weight_ms(tmp_path, "valid_b", (50.0, 90.0), (3.0, 4.0))
    existing = tmp_path / "existing.png"
    existing.write_bytes(b"sentinel-existing")

    common = {"xaxis": "uvdist", "yaxis": "wt", "spw": "0:1", "showgui": False, "overwrite": True,
                  "width": 500, "height": 360, "dpi": 100, "customsymbol": True, "symbolshape": "circle", "symbolsize": 7}

    with plotms_session() as session:
        tasks.plotms(vis=str(ms_a), clearplots=True, plotindex=0, symbolcolor="0000ff", **common)
        assert session.num_plots == 1

        # 1. Negative plotindex
        with pytest.raises(ValueError, match="negative plotindex"):
            tasks.plotms(vis=str(ms_b), clearplots=False, plotindex=-1, **common)
        assert session.num_plots == 1

        # 2. Nonzero plotindex with clearplots=True
        with pytest.raises(ValueError, match="nonzero plotindex"):
            tasks.plotms(vis=str(ms_b), clearplots=True, plotindex=1, **common)
        assert session.num_plots == 1

        # 3. Missing input MS
        with pytest.raises(RuntimeError, match="Input file not found"):
            tasks.plotms(vis=str(tmp_path / "does_not_exist.ms"), clearplots=False, plotindex=1, **common)
        assert session.num_plots == 1

        # 4. Invalid SPW selection
        with pytest.raises((tasks.TaskParameterError, tasks.TaskExecutionError)):
            tasks.plotms(vis=str(ms_b), xaxis="uvdist", yaxis="wt", spw="999",
                         clearplots=False, plotindex=1, showgui=False, overwrite=True,
                         plotfile=str(tmp_path / "bad_spw.png"))
        assert session.num_plots == 1
        assert not (tmp_path / "bad_spw.png").exists()

        with pytest.raises(TypeError, match="unsupported NumPy parameter dtype"):
            tasks.plotms(vis=str(ms_b), clearplots=False, plotindex=1,
                         plotrange=np.zeros(4, dtype=np.float16), **common)
        assert session.num_plots == 1

        with pytest.raises(RuntimeError, match="overwrite"):
            tasks.plotms(vis=str(ms_b), clearplots=False, plotindex=1, plotfile=str(existing),
                         plotrange=np.zeros(4, dtype=np.float16), showgui=False)
        assert existing.read_bytes() == b"sentinel-existing"

        # 5. Incompatible shared X axis (clock Time onto linear UV Distance in cell (0,0))
        with pytest.raises(ValueError, match="cannot share x axis"):
            tasks.plotms(vis=str(ms_b), xaxis="time", yaxis="amp", spw="0:1",
                         clearplots=False, plotindex=1, showgui=False, overwrite=True,
                         plotfile=str(tmp_path / "bad_axes.png"))
        assert session.num_plots == 1
        assert not (tmp_path / "bad_axes.png").exists()

        # 6. Existing output with overwrite=False
        with pytest.raises((RuntimeError, tasks.TaskParameterError), match="exist|overwrite"):
            tasks.plotms(vis=str(ms_b), xaxis="uvdist", yaxis="wt", spw="0:1",
                         clearplots=False, plotindex=1, showgui=False, overwrite=False,
                         plotfile=str(existing))
        assert session.num_plots == 1
        assert existing.read_bytes() == b"sentinel-existing"

        # After all failed additions, slot 0 is still intact and a valid slot 1 succeeds!
        recovered_png = tmp_path / "recovered.png"
        captured = []
        orig_configure = _plotms_plot.configure

        def spy(figure, panel_axes, document, options, **kwargs):
            orig_configure(figure, panel_axes, document, options, **kwargs)
            captured.append([np.asarray(line.get_xydata(), dtype=float).copy() for line in figure.axes[0].lines])

        with patch.object(_plotms_plot, "configure", side_effect=spy):
            tasks.plotms(vis=str(ms_b), clearplots=False, plotindex=1, symbolcolor="ff0000",
                         plotfile=str(recovered_png), **common)

        assert session.num_plots == 2
        assert len(captured) == 1 and len(captured[0]) == 2
        np.testing.assert_allclose(captured[0][0], coords_a, rtol=1e-6, atol=1e-6)
        np.testing.assert_allclose(captured[0][1], coords_b, rtol=1e-6, atol=1e-6)
        assert _pixel_bbox(recovered_png, (0, 0, 255))[0] > 100
        assert _pixel_bbox(recovered_png, (255, 0, 0))[0] > 100


def test_session_isolation_across_contexts_threads_and_empty_clear(tmp_path):
    ms_a, _ = _make_uv_weight_ms(tmp_path, "iso_a", (10.0, 40.0), (1.0, 2.0))
    ms_b, _ = _make_uv_weight_ms(tmp_path, "iso_b", (50.0, 90.0), (3.0, 4.0))
    common = {"xaxis": "uvdist", "yaxis": "wt", "spw": "0:1", "showgui": False, "overwrite": True,
                  "width": 500, "height": 360, "dpi": 100, "customsymbol": True, "symbolshape": "circle", "symbolsize": 7}

    # Nested and sibling context isolation.
    with plotms_session() as outer:
        tasks.plotms(vis=str(ms_a), clearplots=True, plotindex=0, symbolcolor="0000ff", **common)
        assert outer.num_plots == 1

        with plotms_session() as inner:
            assert inner.num_plots == 0
            tasks.plotms(vis=str(ms_b), clearplots=True, plotindex=0, symbolcolor="ff0000", **common)
            assert inner.num_plots == 1
            # Empty vis with clearplots=True clears inner session without touching outer.
            assert tasks.plotms(vis="", clearplots=True, showgui=False) is None
            assert inner.num_plots == 0

        assert outer.num_plots == 1
        out_png = tmp_path / "outer_overlay.png"
        tasks.plotms(vis=str(ms_b), clearplots=False, plotindex=1, symbolcolor="ff0000",
                     plotfile=str(out_png), **common)
        assert outer.num_plots == 2
        assert _pixel_bbox(out_png, (0, 0, 255))[0] > 100
        assert _pixel_bbox(out_png, (255, 0, 0))[0] > 100

    # Explicit reset clears the default context session cleanly.
    reset_plotms_session()
    assert current_plotms_session().num_plots == 0

    # Cross-thread isolation: two threads run independent sessions without interference
    # (using headless no-GUI / text calls so TkAgg is never touched off the main thread).
    def worker(tag: str, vis_path: Path, color: str) -> tuple[int, str]:
        txt = tmp_path / f"thread_{tag}.txt"
        tasks.plotms(
            vis=str(vis_path),
            xaxis="uvdist",
            yaxis="wt",
            spw="0:1",
            clearplots=True,
            plotindex=0,
            customsymbol=True,
            symbolcolor=color,
            showgui=False,
            overwrite=True,
            plotfile=str(txt),
            expformat="txt",
        )
        session = current_plotms_session()
        count = session.num_plots
        saved_color = str(session.slots[0].options["symbolcolor"])
        reset_plotms_session()
        return count, saved_color

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(worker, "blue", ms_a, "0000ff")
        f2 = pool.submit(worker, "red", ms_b, "ff0000")
        c1, col1 = f1.result()
        c2, col2 = f2.result()

    assert (c1, col1) == (1, "0000ff")
    assert (c2, col2) == (1, "ff0000")


@pytest.mark.parametrize("limits, expected_x, expected_y", [
    ([0, 200, 0, 10], (0, 200), (0, 10)),
    ([0, 30, 0, 1.5], (0, 30), (0, 1.5)),
    (np.array([0, 30, 0, 1.5]), (0, 30), (0, 1.5)),
    ([-1, -1, 0, 1.5], None, (0, 1.5)),
    (np.array([0, 30, -1, -1]), (0, 30), None),
])
def test_overlay_explicit_plotrange_matches_casa_on_either_slot(tmp_path, limits, expected_x, expected_y):
    """Explicit plotrange on either plotindex=0 or plotindex=1 governs shared axes."""
    ms_a, _ = _make_uv_weight_ms(tmp_path, "range_a", (10.0, 40.0), (1.0, 2.0))
    ms_b, _ = _make_uv_weight_ms(tmp_path, "range_b", (50.0, 90.0), (3.0, 4.0))
    common = {
        "xaxis": "uvdist",
        "yaxis": "wt",
        "spw": "0:1",
        "showgui": False,
        "overwrite": True,
        "width": 500,
        "height": 360,
        "dpi": 100,
        "customsymbol": True,
        "symbolshape": "circle",
        "symbolsize": 7,
    }
    captured = []
    orig_configure = _plotms_plot.configure

    def spy(figure, panel_axes, document, options, **kwargs):
        orig_configure(figure, panel_axes, document, options, **kwargs)
        axis = figure.axes[0]
        captured.append((axis.get_xlim(), axis.get_ylim()))

    with (
        plotms_session(),
        patch.object(_plotms_plot, "configure", side_effect=spy),
    ):
        # Case 1: plotindex=0 sets fixed plotrange, plotindex=1 is automatic.
        tasks.plotms(
            vis=str(ms_a), clearplots=True, plotindex=0, symbolcolor="0000ff",
            plotrange=limits, **common,
        )
        tasks.plotms(
            vis=str(ms_b), clearplots=False, plotindex=1, symbolcolor="ff0000",
            plotfile=str(tmp_path / "range0.png"), **common,
        )
        # Case 2: plotindex=0 is automatic, plotindex=1 sets fixed plotrange.
        tasks.plotms(
            vis=str(ms_a), clearplots=True, plotindex=0, symbolcolor="0000ff", **common,
        )
        tasks.plotms(
            vis=str(ms_b), clearplots=False, plotindex=1, symbolcolor="ff0000",
            plotrange=limits, plotfile=str(tmp_path / "range1.png"), **common,
        )

    assert len(captured) == 2
    for xlim, ylim in captured:
        if expected_x is None:
            assert xlim[0] <= 10 and xlim[1] >= 90
        else:
            assert xlim == pytest.approx(expected_x)
        if expected_y is None:
            assert ylim[0] <= 1 and ylim[1] >= 4
        else:
            assert ylim == pytest.approx(expected_y)


def test_single_call_plotms_retains_no_data_arrays_in_session(tmp_path):
    """Single-call plotms stores only a lightweight recipe (zero retained coordinate arrays)."""
    ms_a, _ = _make_uv_weight_ms(tmp_path, "mem_a", (10.0, 40.0), (1.0, 2.0))
    png = tmp_path / "single.png"

    with plotms_session() as session:
        backing = np.zeros(1024)
        backing[::256] = [0, 200, 0, 10]
        reference = weakref.ref(backing)
        tasks.plotms(vis=str(ms_a), xaxis="uvdist", yaxis="wt", spw="0:1",
                     clearplots=True, plotindex=0, customsymbol=True, symbolcolor="000000",
                     plotrange=backing[::256], plotfile=str(png), showgui=False, overwrite=True)
        del backing
        gc.collect()
        assert reference() is None
        assert png.read_bytes().startswith(b"\x89PNG")
        assert session.num_plots == 1
        slot = session.slots[0]
        # Recipe retains only scalar/small option metadata, never numpy arrays or coordinate vectors.
        for container in (slot.values, slot.options):
            for value in container.values():
                assert not isinstance(value, np.ndarray)
                if isinstance(value, (list, tuple)):
                    assert len(value) <= 8
