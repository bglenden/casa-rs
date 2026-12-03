# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check the public transpose task with analytic arrays and the pinned CASA reader."""

from hashlib import sha256
import inspect

import numpy as np
import pytest

from casars import tasks, tools


SHAPE = (4, 7, 5)
ORDER = (1, 2, 0)
SIGNATURE = "(imagename='', outfile='', order='')"
SAMPLES = ((0, 0, 0), (3, 6, 4), (1, 2, 3), (2, 4, 1))


def create_input(api, path):
    cs = api.coordsys()
    assert cs.newcoordsys(direction=True, spectral=True)
    assert cs.setreferencepixel([0.75, 3.25, 1.2])
    assert cs.setreferencevalue([1.1, -0.61, 1.43e9])
    assert cs.setincrement([-2e-5, 3e-5, -2.5e5])
    x, y, z = np.indices(SHAPE)
    pixels = (100*x + 10*y + z).astype(np.float32)
    good = (x + 2*y + 3*z) % 7 != 0
    image = api.image()
    try:
        assert image.fromarray(str(path), pixels=pixels, csys=cs.torecord())
        assert image.putregion(pixelmask=good)
        assert image.setbrightnessunit("Jy/beam")
        assert image.setrestoringbeam("4arcmin", "3arcmin", "0deg")
        assert image.sethistory("fixture", ["independent transpose fixture"])
        input_world = np.stack([image.toworld(pixel)["numeric"] for pixel in SAMPLES])
    finally:
        image.done()
        cs.done()
    return pixels, good, input_world


def signature(task):
    current = inspect.signature(task)
    return str(current.replace(
        parameters=[
            parameter.replace(annotation=inspect.Parameter.empty)
            for parameter in current.parameters.values()
        ],
        return_annotation=inspect.Signature.empty,
    ))


def fingerprint(path):
    return {
        file.relative_to(path): sha256(file.read_bytes()).hexdigest()
        for file in path.rglob("*")
        if file.is_file() and file.name != "table.lock"
    }


def assert_output(api, path, reference, reverse):
    pixels, good, input_world = reference
    expected_pixels = pixels.transpose(ORDER)
    expected_good = good.transpose(ORDER)
    if reverse:
        expected_pixels = np.flip(expected_pixels, axis=1)
        expected_good = np.flip(expected_good, axis=1)
    assert expected_good.any() and not expected_good.all()
    image = api.image()
    try:
        assert image.open(str(path)), path
        np.testing.assert_array_equal(image.shape(), [7, 5, 4])
        np.testing.assert_array_equal(image.getchunk(), expected_pixels)
        np.testing.assert_array_equal(image.getchunk(getmask=True), expected_good)
        coords = image.coordsys()
        try:
            assert list(coords.names()) == ["Declination", "Frequency", "Right Ascension"]
        finally:
            coords.done()
        actual_world = np.stack([
            image.toworld([y, SHAPE[2] - 1 - z if reverse else z, x])["numeric"]
            for x, y, z in SAMPLES
        ])
        assert image.brightnessunit() == "Jy/beam"
        beam = image.restoringbeam()
        assert beam["major"] == {"value": 4.0, "unit": "arcmin"}
        assert beam["minor"] == {"value": 3.0, "unit": "arcmin"}
        history = image.history()
        assert "independent transpose fixture" in history
        assert history[-2].startswith("version: ")
        assert history[-1].startswith("imtrans(imagename=")
    finally:
        image.done()
    np.testing.assert_allclose(actual_world[:, [0, 2]], input_world[:, [1, 0]], atol=1e-12, rtol=0)
    np.testing.assert_allclose(actual_world[:, 1], input_world[:, 2], atol=1e-5, rtol=0)
    return actual_world


@pytest.mark.parametrize(("order", "reverse"), [
    ("1-20", True),
    (120, False),
    (["decl", "-freq", "right"], True),
])
def test_imtrans_supported_orders(tmp_path, order, reverse):
    src, out = tmp_path / "src.im", tmp_path / "transposed.im"
    reference = create_input(tools, src)
    original = fingerprint(src)
    assert tasks.imtrans(src, out, order) is None
    assert_output(tools, out, reference, reverse)
    assert fingerprint(src) == original


def assert_schema_refusals(transpose, src, directory):
    output = directory / "must-stay-absent.im"
    good, outfile = str(src), str(output)
    bad = directory / "not-an-image"
    bad.write_text("ordinary file")
    for arguments, error_type, message in [
        ((None, outfile, "012"), AssertionError, "imagename.*null value not allowed"),
        ((good, outfile, None), AssertionError, "order.*null value not allowed"),
        ((good, outfile, ("decl", "-freq", "right")), AssertionError, "must be of cVariant type"),
        ((good, 3, "012"), AssertionError, "must be of cStr type"),
        ((good, [], "012"), AssertionError, "must be of cStr type"),
        ((good, outfile, [1j, 2j]), RuntimeError, "Unsupported type for order parameter complexvec"),
        ((good, outfile, np.array([], dtype="int64")), RuntimeError, "Unsupported type for order parameter intvec"),
        ((good, outfile, np.int64(120)), RuntimeError, "Unsupported type for order parameter double"),
        ((str(bad),), RuntimeError, "Unable to open image"),
        ((good,), ValueError, "outfile parameter must be specified"),
    ]:
        with pytest.raises(error_type, match=message):
            transpose(*arguments)
        assert not output.exists()


def test_imtrans_refuses_missing_or_occupied_paths_and_invalid_orders(tmp_path):
    assert signature(tasks.imtrans) == SIGNATURE
    src, out = tmp_path / "src.im", tmp_path / "transposed.im"
    create_input(tools, src)
    with pytest.raises(AssertionError, match="the imagename parameter must be a path that exists"):
        tasks.imtrans()
    with pytest.raises(ValueError, match="outfile parameter must be specified"):
        tasks.imtrans(src, order="012")
    assert_schema_refusals(tasks.imtrans, src, tmp_path)
    for order, message in [
        ("", "Incorrect order specification"),
        ("110", "specified multiple times"),
        ([1, 2, 0], "Unsupported type for order parameter intvec"),
        (1.5, "Unsupported type for order parameter double"),
    ]:
        with pytest.raises(RuntimeError, match=message):
            tasks.imtrans(src, out, order)
        assert not out.exists()
    assert tasks.imtrans(src, out, "1-20") is None
    existing = fingerprint(out)
    with pytest.raises(RuntimeError, match="overwrite is false"):
        tasks.imtrans(src, out, "012")
    assert fingerprint(out) == existing


def test_imtrans_agrees_with_casa_and_casa_reopens_native_output(tmp_path):
    casa = pytest.importorskip("casatools")
    upstream = pytest.importorskip("casatasks")
    assert upstream.version_string() == "6.7.6.14"
    assert signature(tasks.imtrans) == signature(upstream.imtrans)
    src, native, oracle = (tmp_path / name for name in ("input.im", "native.im", "oracle.im"))
    reference = create_input(casa, src)
    original = fingerprint(src)
    assert upstream.imtrans(str(src), str(oracle), "1-20") is None
    assert tasks.imtrans(src, native, "1-20") is None
    casa_world = assert_output(casa, oracle, reference, reverse=True)
    reopened_world = assert_output(casa, native, reference, reverse=True)
    np.testing.assert_allclose(reopened_world, casa_world, rtol=1e-13, atol=1e-12)

    # The coordinate evaluations must agree before and after permutation in
    # each reader. CASA also reads both products, testing native persistence
    # without projecting one image in CASA and the other in Rust.
    local = tools.image()
    assert local.open(str(src))
    try:
        native_input_world = np.stack([local.toworld(pixel)["numeric"] for pixel in SAMPLES])
    finally:
        local.done()
    assert_output(tools, native, (*reference[:2], native_input_world), reverse=True)
    for transpose, product in [(upstream.imtrans, oracle), (tasks.imtrans, native)]:
        assert_schema_refusals(transpose, src, tmp_path)
        expected = fingerprint(product)
        with pytest.raises(RuntimeError, match="overwrite is false"):
            transpose(str(src), str(product), "012")
        assert fingerprint(product) == expected
    assert fingerprint(src) == original
