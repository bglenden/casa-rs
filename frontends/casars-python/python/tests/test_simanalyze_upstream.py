# SPDX-License-Identifier: LGPL-3.0-or-later
"""Runnable native counterpart of upstream's disabled combined-imaging case."""
import gzip
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile

import numpy as np
import pytest

from casars import tasks
from casars._native_image import NativeImageView


def test_upstream_combined_imaging_produces_if_tp_and_feather_images(tmp_path):
    """Preserve the intended IF/TP checks and compare the feather calculation.

    CASA 6.7.6.14 disables its 1458-pixel/128-channel test, whose feather
    binding fails and whose .image0 assertion omits the actual .sd prefix.
    Use the existing compact, independently CASA-generated scenario and
    numerical reference, within the regular test machine's memory budget.
    """
    fixtures = Path(__file__).resolve().parents[4] / "libs/casa" / "casa-simulation/tests/data"
    with tarfile.open(fixtures / "simanalyze_multi_inputs.tar.gz") as archive:
        options = {"filter": "data"} if hasattr(tarfile, "data_filter") else {}
        archive.extractall(tmp_path, **options)
    with gzip.open(fixtures / "simanalyze_multi_casa.json.gz", "rt") as handle:
        reference = json.load(handle)
    tasks.run("simanalyze", workspace=tmp_path, project="seed", image=True,
              vis="seed.small.ms,seed.small.sd.ms", modelimage="", imsize=[128, 128],
              niter=0, weighting="natural", pbcor=True, analyze=False,
              graphics="none", overwrite=True)
    project = tmp_path / "seed"
    for suffix in ("small.image", "sd.image", "sd.image0", "sd.image0.scaled", "sd.image0.weight"):
        assert (project / f"seed.{suffix}").is_dir()
    expected = reference["cases"]["feather"]["images"]["feather.small.feather.image"]
    image = NativeImageView.open(project / "seed.small.feather.image")
    assert list(image.shape) == expected["shape"]
    actual = image.get_slice([0] * len(image.shape), list(image.shape))
    mask = image.get_mask_slice([0] * len(image.shape), list(image.shape))
    np.testing.assert_array_equal(mask, np.asarray(expected["mask"], dtype=bool))
    wanted = np.asarray(expected["pixels"])
    nrms = np.linalg.norm((actual - wanted)[mask]) / np.linalg.norm(wanted[mask])
    assert nrms <= 1e-3


def test_single_array_simalma_and_simanalyze_accept_both_formats(tmp_path):
    fixtures = Path(__file__).resolve().parents[4] / "libs/casa/casa-simulation/tests/data"
    with tarfile.open(fixtures / "simalma_inputs.tar.gz") as archive:
        options = {"filter": "data"} if hasattr(tarfile, "data_filter") else {}
        archive.extractall(tmp_path, **options)
    inputs = tmp_path / "inputs"
    shutil.copyfile(inputs / "alma.test.cfg", inputs / "alma.cycle1.1.cfg")
    # The imaging cache lasts for its process. Keep this workflow's cache
    # outside the test runner's resource-admission checks.
    subprocess.run([sys.executable, __file__, str(tmp_path)], check=True)


def _single_array_formats(root):
    inputs = root / "inputs"
    params = dict(dryrun=False, skymodel=str(inputs / "model.image"),
                  antennalist=[str(inputs / "alma.cycle1.1.cfg")],
                  integration="10s", totaltime="60s", mapsize="12arcsec",
                  tpnant=0, pwv=0.0, image=False, graphics="none")
    images = []
    for format, suffix, header in (("msv2", ".ms", "table.dat"),
                                   ("msv4", ".ps.zarr", "zarr.json")):
        workspace = root / format
        workspace.mkdir()
        os.chdir(workspace)
        assert tasks.simalma(project="single", outformat=format, **params) is None
        project = workspace / "single"
        vis = project / f"single.alma.cycle1.1{suffix}"
        assert (vis / header).is_file()
        assert not list(project.glob("*.image"))
        imaging = dict(project="single", skymodel=params["skymodel"], imsize=[64, 64],
                       cell="0.75arcsec", niter=0, graphics="none", analyze=False)
        if format == "msv4":
            with pytest.raises(tasks.TaskParameterError, match="parameter 'vis'"):
                tasks.simanalyze(vis=f"{vis.name},absent.ps.zarr", **imaging)
            assert not list(project.glob("*.image"))
        previous = {p.relative_to(vis): p.read_bytes() for p in vis.rglob("*")
                    if p.is_file() and p.name != "table.lock"}
        selection = f"{vis.name},absent.ms" if format == "msv2" else vis.name
        assert tasks.simanalyze(vis=selection, **imaging) is None
        image = project / "single.alma.cycle1.1.image"
        pixels, mask = _image_content(image)
        assert np.any(mask) and np.any(pixels[mask] != 0)
        images.append((pixels, mask))
        if format == "msv4":
            # An empty prospective sibling with the expected name is no MS.
            (project / "single.alma.cycle1.1.noisy.ps.zarr").mkdir()
            assert tasks.simanalyze(**imaging) is None
            _assert_same_image(image, pixels, mask)
        assert {p.relative_to(vis): p.read_bytes() for p in vis.rglob("*")
                if p.is_file() and p.name != "table.lock"} == previous

    (legacy, legacy_mask), (xradio, xradio_mask) = images
    np.testing.assert_array_equal(xradio_mask, legacy_mask)
    assert np.linalg.norm((xradio - legacy)[legacy_mask]) / np.linalg.norm(legacy[legacy_mask]) < 1e-6

    _default_noisy_formats(root, dict(params, pwv=0.5))

    os.chdir(root / "msv4")
    sys.modules["matplotlib"] = None
    kept = Path("kept")
    kept.mkdir()
    marker = kept / "sentinel"
    marker.write_text("keep")
    with pytest.raises(tasks.TaskParameterError, match="parameter 'outformat'"):
        tasks.simalma(project="kept", overwrite=True, outformat="msv4",
                      **dict(params, image=True, graphics="both"))
    assert marker.read_text() == "keep" and list(kept.iterdir()) == [marker]
    with pytest.raises(tasks.TaskParameterError, match="parameter 'vis'"):
        tasks.simanalyze(project="single", vis=vis.name)
    with pytest.raises(tasks.TaskParameterError, match="graphics='none'"):
        tasks.simanalyze(project="single")


def _image_content(image):
    result = NativeImageView.open(image)
    shape = list(result.shape)
    assert shape == [64, 64, 1, 1]
    return result.get_slice([0] * 4, shape), result.get_mask_slice([0] * 4, shape)


def _assert_same_image(image, pixels, mask):
    actual_pixels, actual_mask = _image_content(image)
    np.testing.assert_array_equal(actual_mask, mask)
    np.testing.assert_array_equal(actual_pixels, pixels)


def _default_noisy_formats(root, params):
    imaging = dict(project="noisy", skymodel=params["skymodel"], imsize=[64, 64],
                   cell="0.75arcsec", niter=0, graphics="none", analyze=False)
    stored = {}
    for format, suffix in (("msv2", ".ms"), ("msv4", ".ps.zarr")):
        os.chdir(root / format)
        assert tasks.simalma(project="noisy", outformat=format, **params) is None
        project = Path.cwd() / "noisy"
        clean = project / f"noisy.alma.cycle1.1{suffix}"
        noisy = project / f"noisy.alma.cycle1.1.noisy{suffix}"
        assert clean.is_dir() and noisy.is_dir()
        stored[format] = noisy
        header = "table.dat" if format == "msv2" else "zarr.json"
        assert (clean / header).is_file() and (noisy / header).is_file()
        assert tasks.simanalyze(**imaging) is None
        image, = project.glob("*.image")
        assert image.name == "noisy.alma.cycle1.1.noisy.image"
        pixels, mask = _image_content(image)
        assert tasks.simanalyze(vis=noisy.name, **imaging) is None
        _assert_same_image(image, pixels, mask)
        if format == "msv4":
            # A second independent observation is ambiguous under this profile.
            shutil.copytree(noisy, project / "other.ps.zarr")
            with pytest.raises(tasks.TaskParameterError, match="requires one vis"):
                tasks.simanalyze(**imaging)
            assert list(project.glob("*.image")) == [image]
            _assert_same_image(image, pixels, mask)

    os.chdir(root / "msv2")
    legacy = stored["msv2"]
    foreign = legacy.parent / "foreign.ps.zarr"
    shutil.copytree(stored["msv4"], foreign)
    assert tasks.simanalyze(**imaging) is None
    assert [p.name for p in legacy.parent.glob("*.image")] == ["noisy.alma.cycle1.1.noisy.image"]
    with pytest.raises(tasks.TaskParameterError, match="requires one vis"):
        tasks.simanalyze(vis=f"{legacy.name},{foreign.name}", **imaging)


if __name__ == "__main__":
    _single_array_formats(Path(sys.argv[1]))
