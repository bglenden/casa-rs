# SPDX-License-Identifier: LGPL-3.0-or-later
"""Public impbcor SIGINT at tile and publication boundaries."""

import os
from pathlib import Path
import shutil
import signal

import numpy as np
import pytest

from casars import _core, tasks, tools
from selected_image_fixture import LOWER, UPPER, make_inputs, pbcor_parameters
from test_native_imstat_interrupt import image_contents
from test_native_transform_interrupt import messages

pytestmark = pytest.mark.skipif(
    not hasattr(_core, "_arm_selected_image_test"),
    reason="requires selected-image-test-hooks on POSIX",
)


@pytest.fixture
def fixture(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    oracle = os.environ.get("CASA_RS_SELECTED_IMAGE_FIXTURES")
    if oracle:
        oracle = Path(oracle)
        for name in ("cube.im", "beam.im"):
            shutil.copytree(oracle / name, name, ignore=shutil.ignore_patterns("table.lock"))
    else:
        make_inputs(tools, tmp_path)
    return oracle


def read_product(path):
    ia = tools.image()
    assert ia.open(str(path))
    try:
        return ia.getchunk(), ia.getchunk(getmask=True)
    finally:
        assert ia.done()


def assert_product(path, oracle):
    pixels, valid = read_product("cube.im")
    window = tuple(slice(a, b + 1) for a, b in zip(LOWER, UPPER))
    pixels, valid = pixels[window], valid[window].copy()
    valid &= pixels > 4
    beam, beam_valid = read_product("beam.im")
    beam = beam[window]
    valid &= beam_valid[window] & (beam >= np.float32(0.35))
    pixels = pixels / beam

    actual, actual_mask = read_product(path)
    np.testing.assert_array_equal(actual_mask, valid)
    np.testing.assert_allclose(actual[valid], pixels[valid], rtol=2e-6, atol=1e-6)
    ia = tools.image()
    assert ia.open(str(path))
    try:
        history = ia.history()
        assert any(path.name in line and "impbcor(" in line for line in history)
        assert all(".casa-rs-selected-image-" not in line for line in history)
        assert ia.brightnessunit() == "Jy/beam"
        assert ia.miscinfo() == {"purpose": "selected image cancellation"}
        if oracle:
            with np.load(oracle / "pbcor.npz") as expected:
                np.testing.assert_array_equal(actual_mask, expected["mask"])
                np.testing.assert_allclose(actual[valid], expected["pixels"][valid],
                                           rtol=2e-6, atol=1e-6)
                coords = ia.coordsys()
                np.testing.assert_allclose(coords.referencepixel()["numeric"], expected["crpix"])
                np.testing.assert_allclose(coords.increment()["numeric"], expected["cdelt"])
                assert coords.stokes() == expected["stokes"].tolist()
                assert coords.done()
    finally:
        assert ia.done()


@pytest.mark.parametrize(("stage", "event"), [
    pytest.param("tile", "PbcorTile", id="pbcor-no-second-tile"),
    pytest.param("before-publication", "BeforePublication", id="pbcor-before-overwrite"),
    pytest.param("publication-accepted", "PublicationAccepted", id="pbcor-accepted-overwrite"),
])
def test_selected_image_sigint(fixture, tmp_path, monkeypatch, stage, event):
    output = tmp_path / "output.im"
    sentinel = tools.image()
    assert sentinel.fromarray(str(output), np.full((5, 7), -31, dtype=np.float32))
    assert sentinel.done()
    original = image_contents(output)
    inputs = {name: image_contents(tmp_path / name) for name in ("cube.im", "beam.im")}
    trace = tmp_path / "trace.logtable"
    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(trace))

    request = dict(pbcor_parameters(), outfile=str(output), overwrite=True)
    _core._arm_selected_image_test("impbcor", stage)
    with pytest.raises(KeyboardInterrupt):
        tasks.impbcor(**request)

    log = messages(trace)
    prefix = "selected image test checkpoint "
    events = [line.removeprefix(prefix) for line in log if line.startswith(prefix)]
    if stage == "publication-accepted":
        assert events[-2:] == ["BeforePublication", event]
        assert "impbcor completed task=impbcor" in log
        assert_product(output, fixture)
    else:
        if stage == "before-publication":
            assert events[-1:] == [event]
            assert len(events) > 2
        else:
            assert events == [event]
        assert "impbcor interrupted task=impbcor reason=impbcor interrupted" in log
        assert image_contents(output) == original

    assert not list(tmp_path.glob(".casa-rs-selected-image-*"))
    assert tasks.impbcor(**request) is None
    assert_product(output, fixture)
    for name, prior in inputs.items():
        assert image_contents(tmp_path / name) == prior
    assert not list(tmp_path.glob(".casa-rs-selected-image-*"))


def test_pbcor_preserves_new_content_in_empty_destination(fixture, tmp_path):
    output = tmp_path / "output.im"
    output.mkdir()
    competing = output / "unrelated-file"

    def fill_directory(_signum, _frame):
        competing.write_bytes(b"competing data")

    previous = signal.signal(signal.SIGINT, fill_directory)
    try:
        _core._arm_selected_image_test("impbcor", "before-publication")
        with pytest.raises(tasks.TaskExecutionError, match="not a CASA image or an empty directory"):
            tasks.impbcor(**pbcor_parameters(), outfile=str(output), overwrite=True)
    finally:
        signal.signal(signal.SIGINT, previous)
    assert competing.read_bytes() == b"competing data"
    assert not list(tmp_path.glob(".casa-rs-selected-image-*"))


def test_pbcor_selected_mask_with_global_reduction(fixture, tmp_path):
    request = pbcor_parameters()
    # Use a full-image reduction while retaining the independently checked > 4 mask.
    request["mask"] = '"cube.im" > 4 + (mean("cube.im") - mean("cube.im"))'
    output = tmp_path / "output.im"
    assert tasks.impbcor(**request, outfile=str(output)) is None
    assert_product(output, fixture)
