# SPDX-License-Identifier: LGPL-3.0-or-later
"""Paired rotation-measure checks beyond CASA's task smoke tests."""

import numpy as np
import pytest
from casars import tasks, tools
from test_image_removal import _backend

_PRODUCTS = ("rm", "rmerr", "pa0", "pa0err", "nturns", "chisq")


@pytest.fixture
def casa():
    return _backend("casa")


def _cube(casa, path, wide, masked=False):
    image = casa.image()
    try:
        assert image.fromshape(str(path), [20, 20, 4, 20])
        if wide:
            coords = image.coordsys()
            try:
                step = coords.increment()["numeric"]
                step[3] = 30e6
                coords.setincrement(step)
                image.setcoordsys(coords.torecord())
            finally:
                coords.done()
        hz = np.array([image.toworld([0, 0, 0, i])["numeric"][3] for i in range(20)])
        wave = (299792458.0 / hz) ** 2
        pixels = np.random.default_rng(379).normal(size=(20, 20, 4, 20)).astype(np.float32)
        if wide:
            phase = 2 * (np.deg2rad(22.5) + np.linspace(-440, 440, 20)[:, None, None] * wave)
            pixels[:, :, 1, :] = np.cos(phase)
            pixels[:, :, 2, :] = np.sin(phase)
        if masked:
            # Only the two endpoint angles meet the error limit. The
            # first column has just one, so no output is defined there.
            pixels[1:, :, :, 1:-1] = 1e-5
            pixels[0, :, :, 1:] = 1e-5
        assert image.putchunk(pixels)
        return pixels, wave
    finally:
        image.done()


def _fit(casa, path, label, **options):
    out = {key: str(path.parent / f"{label}-{key}.im") for key in _PRODUCTS}
    if label == "casa":
        pytest.importorskip("casatasks").rmfit(imagename=str(path), **out, **options)
    elif label == "tool":
        tool = tools.imagepol()
        try:
            assert tool.open(str(path))
            assert tool.rotationmeasure(**out, **options)
        finally:
            tool.done()
    else:
        tasks.rmfit(imagename=str(path), **out, **options)
    products = {}
    for key, name in out.items():
        image = casa.image()
        try:
            assert image.open(name)
            products[key] = image.getchunk().squeeze()
            mask = image.getchunk(getmask=True).squeeze()
            np.testing.assert_array_equal(products.setdefault("mask", mask), mask)
        finally:
            image.done()
    return products


def _compare(actual, expected, *, exact_line=False):
    valid = expected["mask"]
    np.testing.assert_array_equal(actual["mask"], valid)
    for key in _PRODUCTS:
        if exact_line and key == "chisq":
            continue
        got, want = actual[key][valid], expected[key][valid]
        if key == "nturns":
            np.testing.assert_array_equal(got, want)
        else:
            assert np.linalg.norm(got - want) <= 0.001 * np.linalg.norm(want), key


@pytest.mark.parametrize("foreground", [0.0, 1.0])
def test_narrow_band_minimum_norm_solution(casa, tmp_path, foreground):
    path = tmp_path / "narrow.im"
    _cube(casa, path, False)
    expected = _fit(casa, path, "casa", rmfg=foreground)
    assert expected["mask"].all()
    _compare(_fit(casa, path, "native", rmfg=foreground), expected)


@pytest.mark.parametrize("foreground,limit", [(0.0, 0.0), (350.0, 0.0), (200.0, 300.0)])
def test_residual_turn_range(casa, tmp_path, foreground, limit):
    path = tmp_path / "wide.im"
    _cube(casa, path, True)
    options = dict(sigma=0.01, rmfg=foreground, rmmax=limit)
    expected = _fit(casa, path, "casa", **options)
    assert expected["mask"].all()
    _compare(_fit(casa, path, "native", **options), expected)


def test_two_accepted_angles_and_one_rejected_spectrum(casa, tmp_path):
    path = tmp_path / "filtered.im"
    _cube(casa, path, True, masked=True)
    opts = dict(sigma=0.01, rmfg=200, rmmax=300, maxpaerr=3.0)
    expected = _fit(casa, path, "casa", **opts)
    actual = _fit(casa, path, "tool", **opts)
    assert expected["mask"][1:].all()
    assert not expected["mask"][0].any()
    _compare(actual, expected)
    for key in _PRODUCTS:
        assert (actual[key][0] == 0).all()


def test_signed_turns_and_pixel_order_independence(casa, tmp_path):
    path = tmp_path / "exact.im"
    pixels, wave = _cube(casa, path, True)
    opts = dict(sigma=0.01, rmmax=500)
    actual = _fit(casa, path, "native", **opts)
    expected = _fit(casa, path, "casa", **opts)
    assert expected["mask"].all()
    _compare(actual, expected, exact_line=True)
    rm = np.linspace(-440, 440, 20)
    np.testing.assert_allclose(actual["rm"], np.broadcast_to(rm[:, None], (20, 20)), atol=1e-4)
    np.testing.assert_allclose(actual["pa0"], 22.5, atol=1e-4)
    assert actual["nturns"].min() < 0 < actual["nturns"].max()

    # CASA's reduced chi-square on this exact line depends on the
    # preceding fit. Use an independent SVD on the measured Q and U.
    x = wave.astype(np.float32).astype(float)
    matrix = np.stack([np.ones_like(x), x], axis=1)
    q, u = pixels[:, 0, 1, :].astype(float), pixels[:, 0, 2, :].astype(float)
    pa = 0.5 * np.arctan2(u, q)
    line = np.deg2rad(22.5) + rm[:, None] * x
    unwrapped = pa + np.pi * np.rint((line - pa) / np.pi)
    for i, y in enumerate(unwrapped):
        inv_sigma = 2 * np.hypot(q[i], u[i]) / opts["sigma"]
        design = matrix * inv_sigma[:, None]
        coeffs = np.linalg.lstsq(design, y * inv_sigma, rcond=None)[0]
        chi = np.sum(((matrix @ coeffs - y) * inv_sigma) ** 2) / (len(x) - 2)
        np.testing.assert_allclose(actual["chisq"][i], chi, atol=1e-14, rtol=1e-6)

    image = casa.image()
    try:
        assert image.open(str(path))
        assert image.putchunk(pixels[::-1].copy())
    finally:
        image.done()
    reverse = _fit(casa, path, "tool", **opts)
    for key, values in actual.items():
        np.testing.assert_array_equal(reverse[key][::-1], values)
