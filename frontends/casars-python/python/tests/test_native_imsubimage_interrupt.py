# SPDX-License-Identifier: LGPL-3.0-or-later
"""Public imsubimage SIGINT inside a cached physical mask slice and pixel copies."""

import os
from pathlib import Path
import shutil
import signal

import numpy as np
import pytest

from casars import _core, tasks, tools
from selected_image_fixture import LOWER, STRIDE, UPPER, make_inputs, subimage_parameters
from test_native_imstat_interrupt import image_contents
from test_native_selected_image_interrupt import read_product
from test_native_transform_interrupt import messages

pytestmark = pytest.mark.skipif(
    not hasattr(_core, "_arm_selected_image_test"),
    reason="requires selected-image-test-hooks on POSIX",
)


@pytest.fixture
def fixture(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    configured = os.environ.get("CASA_RS_SUBIMAGE_SIGNAL_FIXTURES")
    if not configured:
        make_inputs(tools, tmp_path)
        return None
    oracle = Path(configured)
    shutil.copytree(oracle / "cube.im", "cube.im", ignore=shutil.ignore_patterns("table.lock"))
    shutil.copyfile(oracle / "stride.rgn", "stride.rgn")
    return oracle


def assert_product(case, path, oracle):
    pixels, valid = read_product("cube.im")
    steps = STRIDE if case == "strided" else [1] * len(LOWER)
    window = tuple(slice(lo, hi + 1, step) for lo, hi, step in zip(LOWER, UPPER, steps))
    pixels, valid = pixels[window], valid[window].copy()
    valid &= pixels > 4
    actual, mask = read_product(path)
    np.testing.assert_array_equal(mask, valid)
    np.testing.assert_array_equal(actual[valid], pixels[valid])

    image = tools.image()
    assert image.open(str(path))
    try:
        assert image.brightnessunit() == "Jy/beam"
        assert image.miscinfo() == {"purpose": "selected image cancellation"}
        history = image.history()
        assert any(path.name in line and "imsubimage(" in line for line in history)
        assert all(".casa-rs-subimage-" not in line for line in history)
        if oracle:
            with np.load(oracle / f"{case}.npz") as expected:
                np.testing.assert_array_equal(mask, expected["mask"])
                np.testing.assert_array_equal(actual[valid], expected["pixels"][valid])
                coords = image.coordsys()
                try:
                    np.testing.assert_allclose(coords.referencepixel()["numeric"], expected["crpix"])
                    np.testing.assert_allclose(coords.increment()["numeric"], expected["cdelt"])
                    assert coords.stokes() == expected["stokes"].tolist()
                finally:
                    assert coords.done()
    finally:
        assert image.done()


@pytest.mark.parametrize(("case", "stage", "event", "overwrite"), [
    pytest.param("contiguous", "mask-tile", "SubimageMaskTile", False, id="mask-no-second-tile"),
    pytest.param("contiguous", "pixel-tile", "SubimagePixelTile", True, id="contiguous-no-second-tile"),
    pytest.param("strided", "pixel-tile", "SubimagePixelTile", False, id="strided-no-second-tile"),
    pytest.param("contiguous", "before-publication", "BeforePublication", True, id="before-overwrite"),
    pytest.param("strided", "publication-accepted", "PublicationAccepted", True, id="accepted-overwrite"),
])
def test_subimage_sigint(fixture, tmp_path, monkeypatch, case, stage, event, overwrite):
    if case == "strided" and fixture is None:
        pytest.skip("requires the CASA-generated strided region fixture")
    source = tmp_path / "cube.im"
    before = image_contents(source)
    output = tmp_path / "output.im"
    if overwrite:
        sentinel = tools.image()
        assert sentinel.fromarray(str(output), np.full((5, 7), -31, dtype=np.float32))
        assert sentinel.done()
        original = image_contents(output)
    trace = tmp_path / "trace.logtable"
    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(trace))

    request = dict(subimage_parameters(case), outfile=str(output), overwrite=overwrite)
    _core._arm_selected_image_test("imsubimage", stage)
    with pytest.raises(KeyboardInterrupt):
        tasks.imsubimage(**request)
    log = messages(trace)
    prefix = "selected image test checkpoint "
    events = [line.removeprefix(prefix) for line in log if line.startswith(prefix)]
    if stage == "publication-accepted":
        assert events[-2:] == ["BeforePublication", event]
        assert "imsubimage completed task=imsubimage" in log
        assert_product(case, output, fixture)
    else:
        assert events.count(event) == 1, {event: events.count(event)}
        assert events[-1] == event
        if stage == "mask-tile":
            assert "SubimagePixelTile" not in events
        assert "imsubimage interrupted task=imsubimage reason=imsubimage interrupted" in log
        if overwrite:
            assert image_contents(output) == original
        else:
            assert not output.exists()
    assert image_contents(source) == before
    assert not list(tmp_path.glob(".casa-rs-subimage-*"))
    assert tasks.imsubimage(**request) is None
    assert_product(case, output, fixture)
    assert image_contents(source) == before
    assert not list(tmp_path.glob(".casa-rs-subimage-*"))


def test_subimage_preserves_competing_image(fixture, tmp_path):
    output = tmp_path / "output.im"
    competitor = tmp_path / "competitor.im"
    image = tools.image()
    assert image.fromarray(str(competitor), np.full((5, 7), -31, dtype=np.float32))
    assert image.done()
    original = image_contents(competitor)

    def install_competitor(_signum, _frame):
        competitor.rename(output)

    previous = signal.signal(signal.SIGINT, install_competitor)
    try:
        _core._arm_selected_image_test("imsubimage", "before-publication")
        with pytest.raises(tasks.TaskExecutionError):
            tasks.imsubimage(**subimage_parameters("contiguous"), outfile=str(output), overwrite=True)
    finally:
        signal.signal(signal.SIGINT, previous)
    assert image_contents(output) == original
    assert not list(tmp_path.glob(".casa-rs-subimage-*"))


def test_subimage_mask_with_global_reduction(fixture, tmp_path):
    request = subimage_parameters("contiguous")
    request["mask"] += ' + (mean("cube.im") - mean("cube.im"))'
    output = tmp_path / "output.im"
    assert tasks.imsubimage(**request, outfile=str(output)) is None
    assert_product("contiguous", output, fixture)
