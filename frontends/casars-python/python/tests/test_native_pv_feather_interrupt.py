# SPDX-License-Identifier: LGPL-3.0-or-later
"""Public SIGINT inside PV sampling and feather filtering/combination."""

import json
import os
from pathlib import Path
import shutil
import signal
import subprocess

import numpy as np
import pytest

from casars import _core, tasks, tools
from pv_feather_fixture import feather_parameters, make_pv_input, pv_parameters
from test_feather import CASA_PYTHON, DATA as FEATHER_DATA
from test_impv import compare_beams
from test_native_imstat_interrupt import image_contents
from test_native_transform_interrupt import messages

pytestmark = pytest.mark.skipif(
    not hasattr(_core, "_arm_selected_image_test"),
    reason="requires selected-image-test-hooks on POSIX",
)


def copy_input(path):
    shutil.copytree(path, path.name, ignore=shutil.ignore_patterns("table.lock"))


def prepare(task, oracle, aligned=False):
    if task == "impv":
        if oracle:
            copy_input(oracle / "pv-input.im")
        else:
            make_pv_input(tools.image)
        return pv_parameters(), ("pv-input.im",), "outfile"
    request = feather_parameters()
    if aligned:
        request["lowres"] = "low-aligned.im"
        if not oracle:
            make_pv_input(tools.image)
            shutil.copytree("pv-input.im", "high.im")
            shutil.copytree("pv-input.im", request["lowres"])
    names = ("high.im", request["lowres"])
    if oracle or not aligned:
        for name in names:
            copy_input((oracle or FEATHER_DATA) / name)
    return request, names, "imagename"


def assert_native_product(task, path):
    image = tools.image()
    assert image.open(str(path))
    try:
        pixels, mask = image.getchunk(), image.getchunk(getmask=True)
        assert image.brightnessunit() == "Jy/beam"
        if task == "impv":
            offsets = np.arange(8, 183)
            valid = np.broadcast_to((offsets % 17 != 0)[:, None, None], pixels.shape)
            assert pixels.shape == (175, 1, 3)
            np.testing.assert_array_equal(mask, valid)
            expected = 5 + (offsets % 13)[:, None, None] + 70 / 32 + np.arange(3)
            np.testing.assert_allclose(pixels[valid], expected[valid], rtol=0, atol=1e-6)
            history = image.history()
            assert any(path.name in line and "impv(" in line for line in history)
            assert all(".casa-rs-impv-" not in line for line in history)
        assert np.isfinite(pixels[mask]).all()
    finally:
        assert image.done()


def assert_casa_product(task, path, oracle, label):
    probe = """
import json
from pathlib import Path
import sys
sys.path.insert(0, sys.argv[1])
from pv_feather_fixture import readback
Path(sys.argv[4]).write_text(json.dumps(readback(sys.argv[2], sys.argv[3]), allow_nan=False))
"""
    result_path = path.parent / "readback.json"
    script_dir = str(Path(__file__).resolve().parent)
    result = subprocess.run(
        [str(CASA_PYTHON), "-I", "-B", "-c", probe, script_dir, task, str(path), str(result_path)],
        cwd=path.parent, env={**os.environ, "MPLCONFIGDIR": str(path.parent / "mpl")},
        capture_output=True, text=True, timeout=120,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    actual = json.loads(result_path.read_text())
    expected = json.loads((oracle / f"{label}.json").read_text())
    for field in ("shape", "units", "mask"):
        assert actual[field] == expected[field], field
    values = np.asarray(actual["pixels"], dtype=float)
    reference = np.asarray(expected["pixels"], dtype=float)
    if task == "impv":
        for field in ("names", "brightness", "coordinate_record_maps", "history"):
            assert actual[field] == expected[field], field
        compare_beams(actual["beams"], expected["beams"])
        for field in ("reference_pixel", "reference_value", "increment", "pixel0_world"):
            np.testing.assert_allclose(actual[field], expected[field], rtol=1e-8, atol=1e-8)
        valid = np.asarray(expected["mask"])
        np.testing.assert_allclose(values[valid], reference[valid], rtol=2e-5, atol=1e-6)
    else:
        assert actual["default_mask"] == expected["default_mask"]
        compare_beams(actual["beam"], expected["beam"])
        assert np.linalg.norm(values - reference) / np.linalg.norm(reference) < 2e-6


@pytest.mark.parametrize(("task", "stage", "event", "overwrite"), [
    pytest.param("impv", "offset-batch", "PvOffsetBatch", False, id="pv-no-second-offset-batch"),
    pytest.param("impv", "before-publication", "BeforePublication", True, id="pv-before-overwrite"),
    pytest.param("impv", "publication-accepted", "PublicationAccepted", True, id="pv-accepted-overwrite"),
    pytest.param("feather", "aligned-direction-block", "AlignedDirectionBlock", False, id="feather-no-second-aligned-direction-block"),
    pytest.param("feather", "filter-block", "FeatherFilterBlock", False, id="feather-no-second-filter-block"),
    pytest.param("feather", "combine-block", "FeatherCombineBlock", True, id="feather-no-second-combine-block"),
    pytest.param("feather", "before-publication", "BeforePublication", True, id="feather-before-overwrite"),
    pytest.param("feather", "publication-accepted", "PublicationAccepted", True, id="feather-accepted-overwrite"),
])
def test_pv_feather_sigint(tmp_path, monkeypatch, task, stage, event, overwrite):
    monkeypatch.chdir(tmp_path)
    oracle = os.environ.get("CASA_RS_PV_FEATHER_FIXTURES")
    oracle = Path(oracle).resolve() if oracle else None
    aligned = stage == "aligned-direction-block"
    request, names, output_arg = prepare(task, oracle, aligned)
    output = tmp_path / "output.im"
    if overwrite:
        sentinel = tools.image()
        assert sentinel.fromarray(str(output), np.full((5, 7), -31, dtype=np.float32))
        assert sentinel.done()
        original = image_contents(output)
    prior_inputs = {name: image_contents(tmp_path / name) for name in names}
    trace = tmp_path / "native.logtable"
    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(trace))
    request.update({output_arg: str(output), "overwrite": overwrite})
    invoke = getattr(tasks, task)

    _core._arm_selected_image_test(task, stage)
    with pytest.raises(KeyboardInterrupt):
        invoke(**request)

    log = messages(trace)
    prefix = "selected image test checkpoint "
    events = [line.removeprefix(prefix) for line in log if line.startswith(prefix)]
    if stage == "publication-accepted":
        assert events[-2:] == ["BeforePublication", event]
        assert f"{task} completed task={task}" in log
        assert_native_product(task, output)
    else:
        if stage != "before-publication":
            assert events.count(event) == 1, events[:16]
        assert events[-1] == event, events[-16:]
        assert f"{task} interrupted task={task} reason={task} interrupted" in log
        if overwrite:
            assert image_contents(output) == original
        else:
            assert not output.exists()
    assert not list(tmp_path.glob(f".casa-rs-{task}-*"))
    assert invoke(**request) is None
    assert_native_product(task, output)
    if oracle:
        assert_casa_product(task, output, oracle, "feather-aligned" if aligned else task)
    for name, prior in prior_inputs.items():
        assert image_contents(tmp_path / name) == prior
    assert not list(tmp_path.glob(f".casa-rs-{task}-*"))


@pytest.mark.parametrize("task", ["impv", "feather"])
def test_new_destination_competitor_is_preserved(tmp_path, monkeypatch, task):
    monkeypatch.chdir(tmp_path)
    request, _, output_arg = prepare(task, None)
    output = tmp_path / "output.im"
    competing = tmp_path / "competing.im"
    image = tools.image()
    assert image.fromarray(str(competing), np.full((5, 7), -31, dtype=np.float32))
    assert image.done()
    original = image_contents(competing)

    def create_destination(_signum, _frame):
        competing.rename(output)

    previous = signal.signal(signal.SIGINT, create_destination)
    try:
        _core._arm_selected_image_test(task, "before-publication")
        with pytest.raises(tasks.TaskExecutionError):
            getattr(tasks, task)(**request, **{output_arg: str(output), "overwrite": True})
    finally:
        signal.signal(signal.SIGINT, previous)
    assert image_contents(output) == original
    assert not competing.exists()
    assert not list(tmp_path.glob(f".casa-rs-{task}-*"))


def test_pv_interrupt_after_last_masked_batch(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    request, _, _ = prepare("impv", None)
    request.update(start=[16, 70], end=[20, 70], width=1, chans="0",
                   mask='"pv-input.im" < -100', outfile="output.im")
    trace = tmp_path / "native.logtable"
    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(trace))

    _core._arm_selected_image_test("impv", "offset-batch")
    with pytest.raises(KeyboardInterrupt):
        tasks.impv(**request)
    log = messages(trace)
    assert log.count("selected image test checkpoint PvOffsetBatch") == 1
    assert "impv interrupted task=impv reason=impv interrupted" in log
    assert not Path("output.im").exists()
    with pytest.raises(tasks.TaskExecutionError, match="All selected pixels are masked"):
        tasks.impv(**request)
    assert not Path("output.im").exists()
    assert tasks.impv(**pv_parameters(), outfile="output.im") is None
    assert_native_product("impv", Path("output.im"))
