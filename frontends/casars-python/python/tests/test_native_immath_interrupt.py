# SPDX-License-Identifier: LGPL-3.0-or-later
"""Exercise SIGINT in the native immath evaluator and at image publication."""

import os
from pathlib import Path
import shutil
import signal

import numpy as np
import pytest

from casars import _core, tasks, tools
from test_native_imstat_interrupt import image_contents
from test_native_transform_interrupt import messages


pytestmark = pytest.mark.skipif(
    not hasattr(_core, "_arm_immath_test"), reason="requires immath-test-hooks on POSIX"
)

MODES = {
    "expression": dict(expr="IM0 * 2 + 1"),
    "reduction": dict(expr="IM0 - mean(IM0)"),
    "polarization": dict(mode="lpoli"),
}


@pytest.fixture
def cube(tmp_path):
    source = tmp_path / "source.im"
    references = os.environ.get("CASA_RS_IMMATH_SIGNAL_FIXTURES")
    if references:
        shutil.copytree(Path(references) / source.name, source,
                        ignore=shutil.ignore_patterns("table.lock"))
    else:
        # More than one real evaluator, reduction and single-Stokes kernel tile.
        x, y, stokes, channel = np.ogrid[:384, :256, :4, :4]
        pixels = (1 + x % 4 + y % 2 + stokes + channel % 2).astype(np.float32)
        valid = np.ones(pixels.shape, dtype=bool)
        valid[5:8, 6:9, :, :] = False
        valid[-2:, -3:, 1, :] = False
        coords = tools.coordsys().newcoordsys(direction=True, stokes="I Q U V", spectral=True)
        writer = tools.image()
        assert writer.fromarray(str(source), pixels, csys=coords.torecord())
        assert coords.done()
        assert writer.setbrightnessunit("Jy/beam")
        assert writer.setmiscinfo({"purpose": "immath cancellation"})
        assert writer.putregion(pixelmask=valid)
        assert writer.done()
    return source


def assert_product(source, output, mode):
    reader = tools.image()
    assert reader.open(str(source))
    pixels = reader.getchunk()
    valid = reader.getchunk(getmask=True)
    coords = reader.coordsys()
    reference_pixel = coords.referencepixel()["numeric"]
    increments = coords.increment()["numeric"]
    assert coords.done()
    assert reader.done()

    if mode == "polarization":
        pixels = np.hypot(pixels[:, :, 1:2, :], pixels[:, :, 2:3, :])
        valid = valid[:, :, 1:2, :] & valid[:, :, 2:3, :]
    elif mode == "reduction":
        pixels = pixels - pixels[valid].mean(dtype=np.float64)
    else:
        pixels = pixels * 2 + 1

    assert reader.open(str(output))
    try:
        actual = reader.getchunk()
        actual_mask = reader.getchunk(getmask=True)
        np.testing.assert_array_equal(actual_mask, valid)
        np.testing.assert_allclose(actual[valid], pixels[valid], atol=2e-6, rtol=1e-6)
        assert reader.brightnessunit() == "Jy/beam"
        assert reader.miscinfo() == {"purpose": "immath cancellation"}
        result_coords = reader.coordsys()
        np.testing.assert_array_equal(result_coords.referencepixel()["numeric"], reference_pixel)
        np.testing.assert_allclose(result_coords.increment()["numeric"], increments, atol=1e-14)
        assert any(f'outfile="{output}"' in line for line in reader.history())
        assert not any(".casa-rs-immath-" in line for line in reader.history())

        references = os.environ.get("CASA_RS_IMMATH_SIGNAL_FIXTURES")
        if references:
            with np.load(Path(references) / f"{mode}.npz") as casa:
                np.testing.assert_array_equal(actual_mask, casa["mask"])
                np.testing.assert_allclose(actual[valid], casa["pixels"][valid], atol=2e-6, rtol=1e-6)
                np.testing.assert_allclose(result_coords.referencepixel()["numeric"], casa["crpix"])
                assert result_coords.stokes() == casa["stokes"].tolist()
        assert result_coords.done()
    finally:
        assert reader.done()


@pytest.fixture
def capture_checkpoints(tmp_path, monkeypatch):
    log = tmp_path / "trace.logtable"
    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(log))
    return log


def checkpoints(log):
    prefix = "immath test checkpoint "
    return [line.removeprefix(prefix) for line in log if line.startswith(prefix)]


@pytest.mark.parametrize(
    ("stage", "mode", "existing", "last"),
    [
        pytest.param("expression-tile", "expression", True, "Expression(ExpressionTile)",
                     id="expression-no-second-tile"),
        pytest.param("reduction-tile", "reduction", False, "Expression(ReductionTile)",
                     id="reduction-no-second-tile"),
        pytest.param("conversion-tile", "polarization", True, "ConversionTile",
                     id="conversion-no-second-tile"),
        pytest.param("polarization-tile", "polarization", True, "PolarizationTile",
                     id="polarization-no-second-tile"),
        pytest.param("before-publication", "expression", False, "BeforePublication",
                     id="before-create"),
        pytest.param("before-publication", "expression", True, "BeforePublication",
                     id="before-overwrite"),
        pytest.param("publication-accepted", "expression", True, "PublicationAccepted",
                     id="after-acceptance"),
    ],
)
def test_immath_sigint_respects_tiles_and_publication(
    cube, capture_checkpoints, stage, mode, existing, last
):
    if stage == "conversion-tile":
        converted = cube.parent / "double.im"
        assert tasks.immath(imagename=str(cube), outfile=str(converted), expr="IM0", prec="double")
        cube = converted
    source_bytes = image_contents(cube)
    output = cube.parent / "output.im"
    if stage == "before-publication" and not existing:
        output = cube.parent / "missing" / "nested" / "output.im"
    if existing:
        assert tasks.immath(imagename=str(cube), outfile=str(output), expr="IM0 + 7", chans="0")
        old_output = image_contents(output)

    request = dict(imagename=str(cube), outfile=str(output), overwrite=existing, **MODES[mode])
    # The preparatory call has no checkpoint observer.
    _core._arm_immath_test(stage)
    with pytest.raises(KeyboardInterrupt):
        tasks.immath(**request)

    log = messages(capture_checkpoints)
    events = checkpoints(log)
    if stage == "publication-accepted":
        assert events[-2:] == ["BeforePublication", "PublicationAccepted"]
        assert "immath completed task=immath" in log
        assert_product(cube, output, mode)
    else:
        if stage == "before-publication":
            assert events[-1] == last
            assert events.count("Expression(ExpressionTile)") >= 2
        else:
            assert events == [last]
        assert "immath interrupted task=immath reason=immath interrupted" in log
        if existing:
            assert image_contents(output) == old_output
        else:
            assert not output.exists()
            if stage == "before-publication":
                assert not (cube.parent / "missing").exists()

    assert image_contents(cube) == source_bytes
    assert not list(cube.parent.glob(".casa-rs-immath-*"))
    assert tasks.immath(**request) is True
    assert_product(cube, output, mode)
    assert not list(cube.parent.glob(".casa-rs-immath-*"))


@pytest.mark.parametrize("existing", [False, True], ids=["new-destination", "replaced-destination"])
def test_immath_refuses_changed_output_identity(cube, existing):
    output = cube.parent / "output.im"
    if existing:
        assert tasks.immath(imagename=str(cube), outfile=str(output), expr="IM0", chans="0")
    incoming = cube.parent / "incoming.im"
    shutil.copytree(cube, incoming)
    incoming_bytes = image_contents(incoming)

    def publish_competitor(_signum, _frame):
        if existing:
            output.rename(cube.parent / "original.im")
        incoming.rename(output)

    handler = signal.signal(signal.SIGINT, publish_competitor)
    try:
        _core._arm_immath_test("before-publication")
        with pytest.raises(RuntimeError, match="exists|changed during calculation"):
            tasks.immath(imagename=str(cube), outfile=str(output), expr="IM0 + 1", overwrite=existing)
    finally:
        signal.signal(signal.SIGINT, handler)

    assert image_contents(output) == incoming_bytes
    assert not list(cube.parent.glob(".casa-rs-immath-*"))
