"""Exercise CASA's four-connected pruning and cross-read both image formats."""

from pathlib import Path

import numpy as np
import pytest

from casars import tools


def write_mask(api, path, data):
    image = api.image()
    try:
        image.fromarray(outfile=str(path), pixels=data)
    finally:
        image.done()


def read_mask(api, path):
    image = api.image()
    try:
        image.open(str(path))
        return image.getchunk(), image.coordsys().referencepixel()["numeric"]
    finally:
        image.done()


def example():
    pixels = np.zeros((8, 6, 1, 3), dtype=np.float32)
    pixels[1:3, 2, 0, 0] = 1
    pixels[3, 3, 0, 0] = 1  # diagonal contact only
    pixels[5, 4, 0, 1] = 1
    return pixels


def test_prune_channel_counts_and_default_output(tmp_path: Path):
    path = tmp_path / "mask"
    data = example()
    write_mask(tools, path, data)
    handler = tools.synthesismaskhandler()
    result = handler.pruneregions(str(path), 2.0, [False, True, False])
    np.testing.assert_array_equal(result["N_reg"], [2, -1, 0])
    np.testing.assert_array_equal(result["N_reg_pruned"], [1, -1, 0])
    assert result["prunesize"] == 2.0
    original, reference = read_mask(tools, path)
    np.testing.assert_array_equal(original, data)
    data[3, 3, 0, 0] = 0
    data[:, :, :, 1] = 0
    output, coords = read_mask(tools, tmp_path / "mask.pruned")
    np.testing.assert_array_equal(output, data)
    np.testing.assert_array_equal(coords, reference)
    with pytest.raises(RuntimeError):
        handler.pruneregions(str(path), 2.0, [False] * 3)
    np.testing.assert_array_equal(read_mask(tools, tmp_path / "mask.pruned")[0], data)
    assert handler.done() and handler.done()


@pytest.mark.parametrize("flags", [[], [True]])
def test_bad_flags_leave_blank_image(tmp_path, flags):
    write_mask(tools, tmp_path / "m", example())
    handler = tools.synthesismaskhandler()
    assert handler.pruneregions(str(tmp_path / "m"), 2, flags) == {}
    assert not read_mask(tools, tmp_path / "m.pruned")[0].any()


def test_zero_size_copies_all_planes(tmp_path):
    write_mask(tools, tmp_path / "m", example())
    handler = tools.synthesismaskhandler()
    result = handler.pruneregions(str(tmp_path / "m"), chanflag=[False, True, False])
    assert result["N_reg"].size == result["N_reg_pruned"].size == 0
    np.testing.assert_array_equal(read_mask(tools, tmp_path / "m.pruned")[0], example())


@pytest.mark.parametrize("size", [0.5, 2.0, 2.5])
def test_casa_cross_read(tmp_path, size):
    casa = pytest.importorskip("casatools")
    outputs = []
    for name, writer, runner in [("native", casa, tools), ("casa", tools, casa)]:
        path = tmp_path / name
        out = tmp_path / (name + ".out")
        data = example()
        data[1:3, 2, 0, 0] = [-1.0, 0.25]
        data[5:7, 1, 0, 0] = [0.25, -1.0]
        write_mask(writer, path, data)
        handler = runner.synthesismaskhandler()
        record = handler.pruneregions(str(path), size, [False, True, False], str(out))
        handler.done()
        outputs.append((record, *read_mask(writer, out)))
    native, oracle = outputs
    assert native[0].keys() == oracle[0].keys()
    for key in oracle[0]:
        np.testing.assert_array_equal(native[0][key], oracle[0][key])
        assert np.asarray(native[0][key]).dtype == np.asarray(oracle[0][key]).dtype
    for left, right in zip(native[1:], oracle[1:]):
        np.testing.assert_array_equal(left, right)
