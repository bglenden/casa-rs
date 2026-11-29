# SPDX-License-Identifier: LGPL-3.0-or-later
"""Runnable native counterpart of upstream's disabled combined-imaging case."""
from contextlib import closing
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
from _table_readback import open_table, read_column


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


def _simalma_fixture(tmp_path):
    fixtures = Path(__file__).resolve().parents[4] / "libs/casa/casa-simulation/tests/data"
    with tarfile.open(fixtures / "simalma_inputs.tar.gz") as archive:
        options = {"filter": "data"} if hasattr(tarfile, "data_filter") else {}
        archive.extractall(tmp_path, **options)
    inputs = tmp_path / "inputs"
    shutil.copyfile(inputs / "alma.test.cfg", inputs / "alma.cycle1.1.cfg")
    return inputs


def test_single_array_simalma_and_simanalyze_accept_both_formats(tmp_path):
    _simalma_fixture(tmp_path)
    # The imaging cache lasts for its process. Keep this workflow's cache
    # outside the test runner's resource-admission checks.
    subprocess.run([sys.executable, __file__, str(tmp_path)], check=True)


def test_multiple_array_simalma_keeps_each_array_and_noise_product(tmp_path):
    inputs = _simalma_fixture(tmp_path)
    shutil.copyfile(inputs / "aca.test.cfg", inputs / "aca.cycle1.cfg")
    subprocess.run([sys.executable, __file__, str(tmp_path), "multiple"], check=True)


def _multiple_array_formats(root):
    inputs = root / "inputs"
    configs = [str(inputs / name) for name in ("alma.cycle1.1.cfg", "aca.cycle1.cfg")]
    params = dict(dryrun=False, skymodel=str(inputs / "model.image"), antennalist=configs,
                  integration="10s", totaltime=["60s", "80s"], mapsize="12arcsec",
                  tpnant=0, image=False, graphics="none")
    results = {}
    layouts = {"alma.cycle1.1": (168, 6), "aca.cycle1": (224, 8)}
    tp_fixture = inputs / "alma/simmos/aca.tp.cfg"
    for fmt, suffix, header in (("msv2", ".ms", "table.dat"),
                               ("msv4", ".ps.zarr", "zarr.json")):
        workspace = root / fmt
        workspace.mkdir()
        shutil.copyfile(tp_fixture, workspace / "aca.tp.cfg")
        os.chdir(workspace)
        for label, settings in (("clean", {"pwv": 0.0}), ("default", {}),
                                ("mixed", {"pwv": 0.0, "tpnant": 1, "tptime": "60s"})):
            assert tasks.simalma(project=label, outformat=fmt, **dict(params, **settings)) is None
            project = workspace / label
            expected = {f"{label}.{array}{suffix}": layout for array, layout in layouts.items()}
            if label == "default":
                expected.update({f"{label}.{array}.noisy{suffix}": layout
                                 for array, layout in layouts.items()})
            if label == "mixed":
                expected[f"mixed.aca.tp.sd{suffix}"] = (26, 26)
            assert {path.name for path in project.glob(f"*{suffix}")} == expected.keys()
            assert not list(project.glob("*.image"))
            for name, (rows, integrations) in expected.items():
                vis = project / name
                assert (vis / header).is_file()
                if fmt == "msv4":
                    reopened = workspace / f"{name.removesuffix(suffix)}.reopened.ms"
                    report = tasks.msconvert(vis=str(vis), outputvis=str(reopened),
                                             outformat="msv2", padding="omitted")
                    assert report.successful, report.describe()
                    vis = reopened
                columns = ("TIME", "ANTENNA1", "ANTENNA2", "FLAG", "DATA", "WEIGHT",
                           "UVW", "EXPOSURE", "INTERVAL")
                with closing(open_table(vis)) as table:
                    assert table.nrows() == rows
                    values = {key: read_column(table, key) for key in columns}
                    assert len(np.unique(values["TIME"])) == integrations
                    assert not values["FLAG"].any() and np.any(values["DATA"] != 0)
                    if name.startswith("mixed.aca.tp.sd"):
                        for key in ("ANTENNA1", "ANTENNA2", "UVW"):
                            np.testing.assert_array_equal(values[key], 0, err_msg=key)
                        np.testing.assert_allclose(values["EXPOSURE"], 2.4, rtol=0, atol=1e-12)
                    order = np.lexsort((values["ANTENNA2"], values["ANTENNA1"], values["TIME"]))
                    results[fmt, name.removesuffix(suffix)] = {key: values[key][order] for key in columns}
    for (fmt, name), old in results.items():
        if fmt == "msv2":
            for key, value in results["msv4", name].items():
                if key in ("DATA", "UVW"):
                    np.testing.assert_allclose(value, old[key], rtol=1e-6, atol=1e-6, err_msg=f"{name} {key}")
                else:
                    np.testing.assert_array_equal(value, old[key], err_msg=f"{name} {key}")

    for array in layouts:
        clean = results["msv4", f"default.{array}"]
        noisy = results["msv4", f"default.{array}.noisy"]
        for key in clean:
            if key == "DATA":
                assert np.any(clean[key] != noisy[key])
            else:
                np.testing.assert_array_equal(noisy[key], clean[key], err_msg=f"{array} {key}")

    kept = Path("kept")
    kept.mkdir()
    marker = kept / "sentinel"
    marker.write_text("keep")
    alias = inputs / "alma.cycle1.1.noisy.cfg"
    shutil.copyfile(configs[0], alias)
    collisions = (dict(antennalist=[configs[0], configs[0]], pwv=0.0),
                  dict(antennalist=[configs[0], str(alias)]))
    for settings in collisions:
        with pytest.raises(tasks.TaskParameterError, match="parameter 'antennalist'.*distinct"):
            tasks.simalma(project="kept", overwrite=True, outformat="msv4", **dict(params, **settings))
        assert list(kept.iterdir()) == [marker] and marker.read_text() == "keep"
    spellings = ("alma.café", "alma.cafe\u0301")
    unicode_configs = []
    for label, name in zip(("nfc", "nfd"), spellings, strict=True):
        folder = inputs / label
        folder.mkdir()
        path = folder / f"{name}.cfg"
        shutil.copyfile(configs[0], path)
        unicode_configs.append(path)
    original = [path.read_bytes() for path in unicode_configs]
    alias_probe = inputs / "filesystem-alias"
    alias_probe.mkdir()
    (alias_probe / f"kept.{spellings[0]}.ps.zarr").mkdir()
    unicode_params = dict(params, antennalist=[str(path) for path in unicode_configs], pwv=0.0)
    before = set(Path.cwd().iterdir())
    assert tasks.simalma(project="unused/nested", outformat="msv4",
                         **dict(unicode_params, dryrun=True)) is None
    assert set(Path.cwd().iterdir()) == before
    if (alias_probe / f"kept.{spellings[1]}.ps.zarr").is_dir():
        with pytest.raises(tasks.TaskParameterError, match="parameter 'antennalist'.*distinct"):
            tasks.simalma(project="kept", overwrite=True, outformat="msv4", **unicode_params)
        assert set(Path.cwd().iterdir()) == before
    else:
        assert tasks.simalma(project="unicode", outformat="msv4", **unicode_params) is None
        assert {path.name for path in Path("unicode").glob("*.ps.zarr")} == {
            f"unicode.{name}.ps.zarr" for name in spellings
        }
    assert not list(Path.cwd().glob(".simalma-output-*"))
    assert [path.read_bytes() for path in unicode_configs] == original
    assert list(kept.iterdir()) == [marker] and marker.read_text() == "keep"
    _check_simalma_linked_inputs(inputs, params, configs)
    sys.modules["matplotlib"] = None
    with pytest.raises(tasks.TaskParameterError, match="parameter 'outformat'.*graphics='none'"):
        tasks.simalma(project="kept", overwrite=True, outformat="msv4",
                      **dict(params, pwv=0.0, graphics="file"))
    assert list(kept.iterdir()) == [marker] and marker.read_text() == "keep"

    total_power = dict(params, pwv=0.0, tpnant=1, tptime="60s")
    for settings in (dict(tpnant=2), dict(pwv=0.8)):
        with pytest.raises(tasks.TaskParameterError, match="parameter 'outformat'.*noiseless total-power"):
            tasks.simalma(project="kept", overwrite=True, outformat="msv4",
                          **dict(total_power, **settings))
        assert list(kept.iterdir()) == [marker] and marker.read_text() == "keep"
    collision = inputs / "aca.tp.sd.cfg"
    shutil.copyfile(configs[1], collision)
    with pytest.raises(tasks.TaskParameterError, match="parameter 'antennalist'.*distinct"):
        tasks.simalma(project="kept", overwrite=True, outformat="msv4",
                      **dict(total_power, antennalist=[configs[0], str(collision)]))
    assert list(kept.iterdir()) == [marker] and marker.read_text() == "keep"

    tp_link = kept / "tp-input.cfg"
    tp_link.symlink_to(tp_fixture)
    selected_tp = Path("aca.tp.cfg")
    selected_tp.unlink()
    selected_tp.symlink_to(tp_link.absolute())
    with pytest.raises(tasks.TaskExecutionError, match="TP antenna configuration would be deleted"):
        tasks.simalma(project="kept", overwrite=True, outformat="msv4", **total_power)
    assert set(kept.iterdir()) == {marker, tp_link} and marker.read_text() == "keep"
    assert tp_link.readlink() == tp_fixture and selected_tp.readlink() == tp_link.absolute()
    assert not list(Path.cwd().glob(".simalma-output-*"))


def _check_simalma_linked_inputs(inputs, params, configs):
    project = Path("linked")
    project.mkdir()
    marker = project / "sentinel"
    marker.write_text("keep")
    original_config = Path(configs[0])
    fallback = Path("alma.link.cfg")
    # The project entry selects eight antennas. A second lookup after
    # replacement could succeed with only these four workspace antennas.
    fallback.write_text("".join(original_config.read_text().splitlines(keepends=True)[:6]))
    link = project / fallback.name
    link.symlink_to(original_config)
    nested = project / "nested"
    nested.mkdir()
    nested_config = nested / "alma.ancestor.cfg"
    nested_config.symlink_to(original_config)
    alias = Path("outside")
    alias.symlink_to(nested.resolve())
    leaf_alias = Path("alma.outer.cfg")
    leaf_alias.symlink_to(link.absolute())
    sky = project / "sky"
    sky.symlink_to(inputs)
    component_link = project / "points.cl"
    component_link.symlink_to(inputs / "point.cl")
    pointing_input = inputs / "pointings.txt"
    pointing_input.write_text("J2000 10h00m00 -30d00m00 10\n")
    pointing_link = project / "pointings.txt"
    pointing_link.symlink_to(pointing_input)
    pointing_alias = Path("outer-pointings.txt")
    pointing_alias.symlink_to(pointing_link.absolute())
    entries = set(project.rglob("*"))
    links = {path: path.readlink() for path in entries if path.is_symlink()}
    before = set(Path.cwd().iterdir())
    original = {path: path.read_bytes() for path in (original_config, fallback, pointing_input)}
    cases = [
        (dict(antennalist=[str(fallback), configs[1]]), "configuration"),
        (dict(antennalist=[str(alias / nested_config.name), configs[1]]), "configuration"),
        (dict(antennalist=[str(leaf_alias), configs[1]]), "configuration"),
        (dict(skymodel=str(sky / "model.image")), "skymodel"),
        (dict(skymodel="", complist=str(component_link), compwidth="1MHz"), "complist"),
        (dict(setpointings=False, ptgfile=str(pointing_alias)), "pointing input .*"),
    ]
    for settings, diagnostic in cases:
        with pytest.raises(tasks.TaskExecutionError, match=f"{diagnostic} would be deleted"):
            tasks.simalma(project=str(project), overwrite=True, outformat="msv4",
                          **dict(params, pwv=0.0, **settings))
        assert set(project.rglob("*")) == entries and marker.read_text() == "keep"
        assert {path: path.readlink() for path in links} == links
        assert set(Path.cwd().iterdir()) == before
        assert {path: path.read_bytes() for path in original} == original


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
    run = _multiple_array_formats if sys.argv[2:] == ["multiple"] else _single_array_formats
    run(Path(sys.argv[1]))
