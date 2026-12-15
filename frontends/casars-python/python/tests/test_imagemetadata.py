# SPDX-License-Identifier: LGPL-3.0-or-later
"""Direct imagemetadata controls supplementing CASA's shared regionmanager suite."""

import numpy as np
import pytest
from casars import tools
from test_image_removal import _backend
from test_image_workflow import _assert_value


@pytest.fixture
def casa():
    return _backend("casa")


@pytest.fixture
def cube(tmp_path, casa):
    path = str(tmp_path / "cube.im")
    ia = casa.image()
    pixels = np.arange(16 * 12 * 4 * 8, dtype=np.float32).reshape(16, 12, 4, 8)
    pixels[0, 0, 0, 0] = -25.5
    pixels[-1, -1, -1, -1] = 9999.5
    try:
        assert ia.fromshape(path, list(pixels.shape))
        assert ia.putchunk(pixels)
        assert ia.setbrightnessunit("Jy/beam")
        assert ia.setrestoringbeam("3.5arcsec", "2arcsec", "25deg")
        assert ia.calcmask(f'"{path}" > -20', name="mask0")
    finally:
        ia.done()
    return path


def test_detached_calls_and_reopen(casa, cube, tmp_path):
    for backend in (casa, tools):
        meta = backend.imagemetadata()
        try:
            for call, args in (
                (meta.list, (False,)),
                (meta.get, ("bunit",)),
                (meta.set, ("bunit", "K")),
                (meta.add, ("custom", "value")),
                (meta.remove, ("custom",)),
            ):
                with pytest.raises(RuntimeError):
                    call(*args)
            with pytest.raises(RuntimeError):
                meta.open(str(tmp_path / "missing.im"))
            assert meta.open(cube)
            assert meta.close()
            with pytest.raises(RuntimeError):
                meta.get("bunit")
            assert meta.open(cube)
            assert meta.get("bunit") == "Jy/beam"
        finally:
            assert meta.done()


def test_single_beam_list_and_get(casa, cube):
    expected = casa.imagemetadata()
    actual = tools.imagemetadata()
    try:
        assert expected.open(cube) and actual.open(cube)
        header = expected.list(False)
        _assert_value(actual.list(False), header)
        for key in header:
            _assert_value(actual.get(key), expected.get(key), key)
    finally:
        actual.done()
        expected.done()


def test_per_plane_beams_are_list_only(casa, tmp_path):
    path = str(tmp_path / "per-plane.im")
    ia = casa.image()
    try:
        assert ia.fromshape(path, [8, 8, 2, 3])
        assert ia.setbrightnessunit("K")
        for channel in range(3):
            for pol in range(2):
                assert ia.setrestoringbeam(
                    major=f"{2 + 0.5 * channel}arcsec",
                    minor=f"{1.5 + 0.25 * pol}arcsec",
                    pa=f"{10 * channel}deg",
                    channel=channel,
                    polarization=pol,
                )
    finally:
        ia.done()
    beams = []
    for backend in (casa, tools):
        meta = backend.imagemetadata()
        try:
            assert meta.open(path)
            beams.append(meta.list(False)["perplanebeams"])
            with pytest.raises(RuntimeError):
                meta.get("perplanebeams")
        finally:
            meta.done()
    assert beams[0]["nChannels"] == 3 and beams[0]["nStokes"] == 2
    _assert_value(beams[1], beams[0])


def test_metadata_edits_persist_in_casa(casa, cube):
    meta = tools.imagemetadata()
    updates = {
        "custom_str": "beta",
        "bunit": "K",
        "object": "M87",
        "telescope": "VLA",
        "observer": "Verifier",
        "imtype": "Spectral Index",
        "crpix1": 6.5,
    }
    try:
        assert meta.open(cube)
        for key, value in (("custom_str", "alpha"), ("custom_int", 42), ("custom_flt", 2.5)):
            assert meta.add(key, value)
            assert meta.get(key) == value
        for key in ("custom_str", "observer"):
            with pytest.raises(RuntimeError):
                meta.add(key, "duplicate")
        for key, value in updates.items():
            assert meta.set(key, value)
            assert meta.get(key) == value
        assert meta.set("beammajor", "4arcsec")
        assert meta.get("beammajor") == {"value": 4.0, "unit": "arcsec"}
        assert meta.remove("custom_int")
        with pytest.raises(RuntimeError):
            meta.get("custom_int")
        assert meta.remove("masks", "mask0")
        assert list(meta.get("masks")) == []
        assert meta.remove("beammajor", "")
    finally:
        meta.done()

    reader = casa.imagemetadata()
    try:
        assert reader.open(cube)
        for key, value in updates.items():
            assert reader.get(key) == value
        assert reader.get("custom_flt") == 2.5
        assert list(reader.get("masks")) == []
        assert "beammajor" not in reader.list(False)
        with pytest.raises(RuntimeError):
            reader.get("custom_int")
    finally:
        reader.done()
