# SPDX-License-Identifier: LGPL-3.0-or-later
"""Public SIGINT at selected-image tile and publication boundaries."""

import os
from pathlib import Path
import shutil
import signal

import numpy as np
import pytest

from casars import _core, tasks, tools
from selected_image_fixture import LOWER, STRIDE, UPPER, case_parameters, make_inputs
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
        shutil.copy2(oracle / "stride.rgn", "stride.rgn")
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


def assert_product(case, path, oracle):
    pixels, valid = read_product("cube.im")
    steps = STRIDE if case == "strided" else [1] * len(LOWER)
    window = tuple(slice(a, b + 1, step) for a, b, step in zip(LOWER, UPPER, steps))
    pixels, valid = pixels[window], valid[window].copy()
    valid &= pixels > 4
    if case == "pbcor":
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
        assert any(path.name in line and ("imsubimage(" in line or "impbcor(" in line)
                   for line in history)
        assert all(".casa-rs-selected-image-" not in line for line in history)
        assert ia.brightnessunit() == "Jy/beam"
        assert ia.miscinfo() == {"purpose": "selected image cancellation"}
        if oracle:
            with np.load(oracle / f"{case}.npz") as expected:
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


@pytest.mark.parametrize(("case", "stage", "event"), [
    pytest.param("pbcor", "tile", "PbcorTile", id="pbcor-no-second-tile"),
    pytest.param("contiguous", "tile", "SubimageTile", id="subimage-no-second-tile"),
    pytest.param("strided", "strided-tile", "StridedSubimageTile", id="strided-no-second-tile"),
    pytest.param("pbcor", "before-publication", "BeforePublication", id="pbcor-before-overwrite"),
    pytest.param("contiguous", "before-publication", "BeforePublication", id="subimage-before-overwrite"),
    pytest.param("pbcor", "publication-accepted", "PublicationAccepted", id="pbcor-accepted-overwrite"),
    pytest.param("strided", "publication-accepted", "PublicationAccepted", id="subimage-accepted-overwrite"),
])
def test_selected_image_sigint(fixture, tmp_path, monkeypatch, case, stage, event):
    if case == "strided" and not Path("stride.rgn").exists():
        pytest.skip("requires the CASA-generated strided region fixture")
    surface = "impbcor" if case == "pbcor" else "imsubimage"
    task = getattr(tasks, surface)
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

    request = dict(case_parameters(case), outfile=str(output), overwrite=True)
    _core._arm_selected_image_test(surface, stage)
    with pytest.raises(KeyboardInterrupt):
        task(**request)

    log = messages(trace)
    prefix = "selected image test checkpoint "
    events = [line.removeprefix(prefix) for line in log if line.startswith(prefix)]
    if stage == "publication-accepted":
        assert events[-2:] == ["BeforePublication", event]
        assert f"{surface} completed task={surface}" in log
        assert_product(case, output, fixture)
    else:
        if stage == "before-publication":
            assert events[-1:] == [event]
            assert len(events) > 2
        else:
            assert events == [event]
        assert f"{surface} interrupted task={surface} reason={surface} interrupted" in log
        assert image_contents(output) == original

    assert not list(tmp_path.glob(".casa-rs-selected-image-*"))
    assert task(**request) is None
    assert_product(case, output, fixture)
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
            tasks.impbcor(**case_parameters("pbcor"), outfile=str(output), overwrite=True)
    finally:
        signal.signal(signal.SIGINT, previous)
    assert competing.read_bytes() == b"competing data"
    assert not list(tmp_path.glob(".casa-rs-selected-image-*"))


@pytest.mark.parametrize("case", ["pbcor", "contiguous"])
def test_selected_mask_with_global_reduction(fixture, tmp_path, case):
    surface = "impbcor" if case == "pbcor" else "imsubimage"
    request = case_parameters(case)
    # Use a full-image reduction while retaining the independently checked > 4 mask.
    request["mask"] = '"cube.im" > 4 + (mean("cube.im") - mean("cube.im"))'
    output = tmp_path / "output.im"
    assert getattr(tasks, surface)(**request, outfile=str(output)) is None
    assert_product(case, output, fixture)
