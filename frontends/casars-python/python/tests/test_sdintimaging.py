"""SDINT comparisons beyond the upstream centre-pixel checks (#2750)."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest
from casars import tasks


def test_missing_visibility():
    with pytest.raises(AssertionError, match="vis"):
        tasks.sdintimaging()


@pytest.mark.parametrize("gridder", ["standard", "mosaic"])
def test_taylor_planes(tmp_path, monkeypatch, gridder):
    root = os.getenv("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for the refim_point fixture")
    casa = pytest.importorskip("casatasks")
    tools = pytest.importorskip("casatools")
    monkeypatch.chdir(tmp_path)
    shutil.copytree(Path(root) / "unittest/tclean/refim_point.ms", "input.ms")
    options = {
        "vis": "input.ms",
        "usedata": "int",
        "imsize": 200,
        "cell": "10arcsec",
        "nchan": 5,
        "reffreq": "1.5GHz",
        "start": "1GHz",
        "width": "200MHz",
        "interpolation": "nearest",
        "specmode": "mfs",
        "niter": 10,
        "cycleniter": 5,
        "gridder": gridder,
        "deconvolver": "mtmfs",
        "scales": [0],
        "dishdia": 100.0,
    }
    reference = casa.sdintimaging(imagename="oracle", **options)
    actual = tasks.sdintimaging(imagename="native", **options)
    assert actual["iterdone"] == reference["iterdone"] == 10
    for key in (
        "cycleiterdone",
        "interactiveiterdone",
        "cyclethreshold",
        "maxpsfsidelobe",
    ):
        assert actual[key] == reference[key], key

    def read(prefix, product):
        image = tools.image()
        try:
            image.open(f"{prefix}.joint.multiterm.{product}")
            coords = image.coordsys()
            try:
                return (
                    image.getchunk(),
                    coords.referencevalue()["numeric"],
                    coords.increment()["numeric"],
                )
            finally:
                coords.done()
        finally:
            image.done()

    for product in (
        "psf.tt0",
        "psf.tt1",
        "residual.tt0",
        "model.tt0",
        "image.tt0",
        "image.tt1",
        "pb.tt0",
    ):
        expected, ref, step = read("oracle", product)
        pixels, value, increment = read("native", product)
        np.testing.assert_allclose(value, ref, rtol=1e-8)
        np.testing.assert_allclose(increment, step, rtol=1e-8)
        assert np.linalg.norm(pixels - expected) <= 0.001 * np.linalg.norm(expected), (
            product
        )


@pytest.mark.parametrize(
    "gridder,nmajor", [("standard", -1), ("standard", 1), ("mosaic", -1)]
)
def test_int_cube(tmp_path, monkeypatch, gridder, nmajor):
    root = os.getenv("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for the refim_point fixture")
    casa = pytest.importorskip("casatasks")
    tools = pytest.importorskip("casatools")
    monkeypatch.chdir(tmp_path)
    shutil.copytree(Path(root) / "unittest/tclean/refim_point.ms", "input.ms")
    options = {
        "vis": "input.ms",
        "imsize": 200,
        "cell": "10arcsec",
        "nchan": 3,
        "spw": "0:0~2",
        "pblimit": 0.1,
        "interpolation": "nearest",
        "specmode": "cube",
        "niter": 15 if nmajor == -1 else 100,
        "nmajor": nmajor,
        "cycleniter": 5,
        "gridder": gridder,
        "mosweight": False,
        "deconvolver": "multiscale",
        "scales": [0],
    }
    results = [
        api.sdintimaging(imagename=name, usedata="int", dishdia=100.0, **options)
        for api, name in [(casa, "oracle"), (tasks, "native")]
    ]
    results.append(tasks.tclean(imagename="clean", **options))
    for key in ["iterdone", "nmajordone"]:
        assert results[0][key] == results[1][key] == results[2][key]

    _compare_cubes(tools, ["native.joint.cube", "clean"])


def test_joint_cube_response(tmp_path, monkeypatch):
    """A feathered PSF must retain its measured peak in multiscale CLEAN."""
    root = os.getenv("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for the SDINT fixtures")
    casa = pytest.importorskip("casatasks")
    tools = pytest.importorskip("casatools")
    monkeypatch.chdir(tmp_path)
    directory = Path(root) / "unittest/sdintimaging"
    shutil.copytree(directory / "papersky_standard.ms", "input.ms")
    results = [
        run_joint_cube(api, directory, name)
        for api, name in [(casa, "oracle"), (tasks, "native")]
    ]
    check_joint_cube(tools, results)


def run_joint_cube(api, directory, name, vis="input.ms"):
    """Run the joint three-channel papersky fixture on a staged MS."""
    return api.sdintimaging(
        usedata="sdint",
        sdimage=str(directory / "papersky_standard.sdimage"),
        sdpsf=str(directory / "papersky_standard.sdpsf"),
        vis=vis,
        imagename=name,
        imsize=800,
        cell="9.0arcsec",
        phasecenter="J2000 19:59:28.500 +40.44.01.50",
        specmode="cube",
        gridder="standard",
        nchan=3,
        reffreq="1.5GHz",
        pblimit=-0.1,
        interpolation="nearest",
        deconvolver="multiscale",
        scales=[0, 12, 20, 40, 60, 80, 100],
        niter=100,
        cycleniter=50,
        mask=str(directory / "papersky_standard.true.im.masklist"),
        pbmask=0.0,
        dishdia=100.0,
    )


def check_joint_cube(tools, results):
    """Check both return records and all five joint cube products."""
    for key in (
        "iterdone",
        "nmajordone",
        "stopcode",
        "cycleiterdone",
        "interactiveiterdone",
        "cyclethreshold",
        "maxpsfsidelobe",
    ):
        assert results[0][key] == results[1][key], key
    _compare_cubes(tools, ["native.joint.cube"])


def _compare_cubes(tools, prefixes):
    def read(name):
        image = tools.image()
        image.open(name)
        try:
            coords = image.coordsys()
            try:
                return (
                    image.getchunk(),
                    image.getchunk(getmask=True),
                    coords.referencevalue()["numeric"],
                    coords.increment()["numeric"],
                    image.restoringbeam() if name.endswith(".image") else {},
                )
            finally:
                coords.done()
        finally:
            image.done()

    for member in ("psf", "residual", "model", "image", "pb"):
        expected, mask, ref, step, beams = read("oracle.joint.cube." + member)
        for prefix in prefixes:
            pixels, valid, value, increment, actual = read(prefix + "." + member)
            np.testing.assert_allclose(value, ref, rtol=1e-8)
            np.testing.assert_allclose(increment, step, rtol=1e-8)
            np.testing.assert_array_equal(valid, mask, err_msg=member)
            error = np.linalg.norm(pixels - expected)
            assert error <= 0.001 * np.linalg.norm(expected), (
                member,
                prefix,
                error,
                np.linalg.norm(expected),
            )
            if beams:
                for channel in range(3):
                    for axis in ("major", "minor", "positionangle"):
                        beam = beams["beams"][f"*{channel}"]["*0"][axis]
                        target = actual["beams"][f"*{channel}"]["*0"][axis]
                        assert beam["unit"] == target["unit"]
                        assert target["value"] == pytest.approx(
                            beam["value"], rel=0.001
                        )


def test_invalid_single_dish_inputs(tmp_path, monkeypatch):
    root = os.getenv("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for the SDINT fixtures")
    casa = pytest.importorskip("casatasks")
    monkeypatch.chdir(tmp_path)
    directory = Path(root) / "unittest/sdintimaging"
    options = {
        "vis": str(directory / "papersky_standard.ms"),
        "sdimage": str(directory / "papersky_standard.sdimage"),
        "dishdia": 100.0,
        "imagename": "invalid",
    }
    for changes in (
        {"sdimage": "missing.image"},
        {"sdpsf": "missing.psf"},
        {"stokes": "IQUV"},
        {"sdgain": 0.0},
        {"dishdia": 0.0},
    ):
        for api in (casa, tasks):
            assert api.sdintimaging(**(options | changes)) is None
            assert not list(tmp_path.glob("invalid*"))


def test_sd_channel_mismatch(tmp_path, monkeypatch):
    root = os.getenv("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for the SDINT fixtures")
    pytest.importorskip("casatasks")
    directory = Path(root).resolve() / "unittest/sdintimaging"
    monkeypatch.chdir(tmp_path)
    shutil.copytree(directory / "papersky_standard.ms", "input.ms")
    options = {
        "usedata": "sdint",
        "sdimage": str(directory / "papersky_standard.sdimage"),
        "sdpsf": str(directory / "papersky_standard.sdpsf"),
        "vis": "input.ms",
        "imsize": 200,
        "cell": "9arcsec",
        "specmode": "cube",
        "nchan": 2,
        "gridder": "standard",
        "deconvolver": "multiscale",
        "niter": 0,
        "dishdia": 100.0,
    }
    # CASA 6.7.6.14 leaves iteration state behind on this exception. A later
    # valid mosaic in the same interpreter returns {} without running CLEAN.
    probe = subprocess.run(
        [
            os.getenv("CASA_RS_CASA_PYTHON") or sys.executable,
            "-c",
            (
                "import casatasks, json, sys; "
                "casatasks.sdintimaging(imagename='oracle', **json.loads(sys.argv[1]))"
            ),
            json.dumps(options),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert probe.returncode == 1 and "frequency axis" in probe.stderr, probe.stderr
    with pytest.raises(tasks.TaskExecutionError, match="matching Stokes I cube grids"):
        tasks.sdintimaging(imagename="native", **options)
    assert not list(tmp_path.glob("native*"))


def test_mosaic_pb_boundary(tmp_path, monkeypatch):
    """Bound the four marginal papersky pixels separately from image error."""
    root = os.getenv("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for the papersky mosaic")
    casa = pytest.importorskip("casatasks")
    tools = pytest.importorskip("casatools")
    fixture = Path(root).resolve() / "unittest/sdintimaging"
    monkeypatch.chdir(tmp_path)
    shutil.copytree(fixture / "papersky_mosaic.ms", "p.ms")
    for api, name in [(casa, "oracle"), (tasks, "native")]:
        result = api.sdintimaging(
            usedata="int",
            vis="p.ms",
            imagename=name,
            imsize=1500,
            cell="9.0arcsec",
            phasecenter="J2000 19:59:28.500 +40.44.01.50",
            specmode="mfs",
            gridder="mosaic",
            nchan=3,
            reffreq="1.5GHz",
            pblimit=0.1,
            interpolation="nearest",
            deconvolver="mtmfs",
            scales=[0, 12, 20, 40, 60, 80, 100],
            niter=100,
            cycleniter=50,
            mask=str(fixture / "papersky_mosaic.true.im.masklist"),
            pbmask=0.2,
            dishdia=100.0,
        )
        assert (result["iterdone"], result["nmajordone"]) == (100, 3)

    def read(name, product):
        image = tools.image()
        try:
            image.open(f"{name}.joint.multiterm.{product}")
            return image.getchunk(), image.getchunk(getmask=True)
        finally:
            image.done()

    pb, valid = read("oracle", "pb.tt0")
    _, native_valid = read("native", "pb.tt0")
    boundary = valid != native_valid
    assert np.count_nonzero(boundary) <= 4
    assert np.all(valid[boundary])
    assert np.all(np.abs(pb[boundary] - 0.1) <= 2e-6)
    for product in (
        "pb.tt0",
        "residual.tt0",
        "image.tt0",
        "image.tt1",
        "mask",
        "psf.tt0",
        "model.tt0",
        "alpha",
    ):
        expected, mask = read("oracle", product)
        actual, native_mask = read("native", product)
        if product.startswith(("pb.", "residual.", "image.")):
            np.testing.assert_array_equal(native_mask, mask & ~boundary)
        else:
            np.testing.assert_array_equal(native_mask, mask)
        if product == "mask":
            np.testing.assert_array_equal(actual, expected)
        assert np.linalg.norm(actual - expected) <= 0.001 * np.linalg.norm(expected), (
            product
        )
