# SPDX-License-Identifier: LGPL-3.0-or-later
"""Supplemental output checks for #2699, separate from the upstream pass counts."""

import ast
import os
import re
import shutil
from pathlib import Path

import numpy as np
import pytest


@pytest.fixture(autouse=True)
def workspace(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)


@pytest.fixture
def data():
    root = os.environ.get("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("requires the CASA 6.7.6.14 fixtures")
    return Path(root)


@pytest.fixture
def ct():
    return pytest.importorskip("casatools")


def test_uvcontsub_rejects_every_invalid_dictionary_without_partial_ms(data):
    """Exercise even the cases after the first unconditional rmtree in each test."""
    from casars import tasks

    source = data / "unittest/uvcontsub/uid___X02_X3d737_X1_01_small.ms"
    shutil.copytree(source, "input.ms")
    path = (
        Path(__file__).resolve().parents[2] / "resources/casa-compat"
        / "upstream-ms-tests/6.7.6.14/test_task_uvcontsub.py"
    )
    cases = []
    for method in ast.walk(ast.parse(path.read_text())):
        if isinstance(method, ast.FunctionDef) and method.name in (
            "test_fitspec_multifield_wrong_field", "test_fitspec_multifield_wrong_format",
        ):
            cases.extend(
                ast.literal_eval(arg.value) for arg in ast.walk(method)
                if isinstance(arg, ast.keyword) and arg.arg == "fitspec"
            )
    assert len(cases) == 10
    for fitspec in cases:
        with pytest.raises(RuntimeError):
            tasks.uvcontsub(vis="input.ms", outputvis="output.ms", fitspec=fitspec)
        assert not Path("output.ms").exists(), fitspec


@pytest.mark.parametrize("method", ["complexlinpol", "complexfraclinpol"])
def test_imagepol_writes_only_the_valid_beam_product(data, ct, method):
    from casars import tools

    tool = tools.imagepol()
    try:
        tool.open(str(data / "unittest/imagepol/pol_eq_beams.fits"))
        assert getattr(tool, method)("g")
        assert Path("g/table.dat").is_file()
        tool.done()
        tool.open(str(data / "unittest/imagepol/pol_neq_beams.fits"))
        with pytest.raises(RuntimeError, match="beam"):
            getattr(tool, method)("hh")
    finally:
        tool.done()
    assert not Path("hh").exists()
    assert len(ct.table().showcache()) == 0


def test_vpmanager_response_without_scratch_images_and_descriptor(ct):
    from casars import tools

    vp = tools.vpmanager()
    vp.reset()
    response = ct.ctsys.resolve("alma/responses/AntennaResponses-ALMA-RT")
    assert Path(response).is_dir()
    vp.setpbantresptable(telescope="ALMA", antresppath=response, dopb=True)
    for antenna in ("DV", "DA", "PM", "CM"):
        record = vp.getvp(
            telescope="ALMA", obstime="2009/07/24/10:00:00", freq="TOPO 100GHz",
            antennatype=antenna, obsdirection="AZEL 30deg 60deg",
        )
        assert (record["name"], record["telescope"]) == ("IMAGE", "ALMA")
    images = Path("mydir3")
    images.mkdir()
    for antenna in ("DV", "ME"):
        for band in ("80._100._110.", "110._200._230.", "230._300._350."):
            (images / f"ALMA_0_{antenna}__0._0._360._0._45._90._{band}_GHz_ticra2007_EFP.im").touch()
    assert vp.createantresp(
        str(images), "2011-02-02-12:00", ["band1", "band2", "band3"],
        ["80GHz", "110GHz", "230GHz"], ["110GHz", "230GHz", "350GHz"],
    )
    table = ct.table()
    try:
        table.open(str(images / "AntennaResponses"))
        assert (table.nrows(), table.ncols()) == (2, 19)
        np.testing.assert_array_equal(table.getcol("NUM_SUBBANDS"), [3, 3])
    finally:
        table.done()
        vp.reset()
    for name in ("aperture_pol9.im", "imaperture_pol9.im", "reaperture_pol9.im",
                 "AntennaResponsesDesc.tabdsc"):
        assert not Path(name).exists()


def test_imval_sin_direction_at_offset_pixel(data):
    from casars import tasks

    name = data / "unittest/imval/n4826_bima.im"
    shutil.copytree(name, name.name)
    result = tasks.imval(imagename=name.name, box="40,40,50,50", chans="5")
    # Rounded once from the 60-digit SIN projection in docs/CASA (C++) bugs.md.
    expected = [float.fromhex("0x1.b1de0cefbe9a6p+1"), float.fromhex("0x1.8324386d1b709p-2")]
    np.testing.assert_array_equal(result["coords"][5, 5, :2], expected)


def read_column(ct, path, column):
    table = ct.table()
    try:
        table.open(str(path))
        return table.getcol(column)
    finally:
        table.done()


def test_conjugatevis_overwrite_replaces_stale_output(data, ct):
    from casars import tasks

    source = data / "unittest/conjugatevis/gaincaltest2.ms"
    shutil.copytree(source, "input.ms")
    target = Path("overwrite.ms")
    tasks.conjugatevis(vis="input.ms", outputvis=str(target), overwrite=True)
    stale = target / "old"
    stale.touch()
    tasks.conjugatevis(vis="input.ms", outputvis=str(target), overwrite=True)
    assert not stale.exists()
    np.testing.assert_array_equal(
        read_column(ct, target, "DATA"), read_column(ct, "input.ms", "DATA").conj()
    )


@pytest.mark.parametrize(("frame", "fields", "nrows", "limit"), [
    ("GALACTIC", "", 15344, 2.3e-11),
    ("ICRS", "0,2", 11536, 2.0**-53),
])
def test_phaseshift_all_field_directions_and_rotated_data(data, ct, frame, fields, nrows, limit):
    import casatasks
    from casars import tasks

    ms = "uid___A002_X1c6e54_X223-thinned.ms"
    shutil.copytree(data / "measurementset/alma" / ms, "input.ms")
    centers = {"0": f"{frame} 19h53m50 40d06m00", "2": f"{frame} 22h01m02 40d04m03"}
    for task, name in ((casatasks.phaseshift, "casa.ms"), (tasks.phaseshift, "native.ms")):
        assert task(vis="input.ms", outputvis=name, field=fields, phasecenter=centers) is None
        assert len(read_column(ct, name, "TIME")) == nrows
    expected = read_column(ct, "casa.ms/FIELD", "PHASE_DIR")
    actual = read_column(ct, "native.ms/FIELD", "PHASE_DIR")
    np.testing.assert_array_equal(actual[..., 1], read_column(ct, "input.ms/FIELD", "PHASE_DIR")[..., 1])
    np.testing.assert_array_equal(actual[0], expected[0])
    diff = np.abs(actual - expected)
    print(frame, "direction errors in radians", diff.ravel())
    np.testing.assert_allclose(actual, expected, atol=limit, rtol=0)
    for column in ("FIELD_ID", "TIME", "FLAG", "DATA", "UVW"):
        a = read_column(ct, "native.ms", column)
        b = read_column(ct, "casa.ms", column)
        if column in ("DATA", "UVW"):
            nrms = np.linalg.norm(a - b) / np.linalg.norm(b)
            print(frame, column, "normalized RMS", nrms)
            assert nrms <= 0.001
        else:
            np.testing.assert_array_equal(a, b)

def read_product(ct, path):
    image = ct.image()
    try:
        assert image.open(str(path))
        cs = image.coordsys()
        try:
            return (
                image.getchunk(), image.getchunk(getmask=True),
                cs.referencepixel()["numeric"], cs.referencevalue()["numeric"],
            )
        finally:
            cs.done()
    finally:
        image.done()


def test_spxfit_precision_is_limited_to_underconstrained_pixels(data, ct):
    from casars import tasks

    root = shutil.copytree(data / "unittest/spxfit", Path("reference"))
    shutil.copytree(root / "cubeApF.im", "cubeApF.im")
    fit = tasks.spxfit(
        imagename="cubeApF.im", spxsol="cubeApF.spx", spxerr="cubeApF.spxerr",
        model="cubeApF.spxmodel", residual="cubeApF.spxresidual", spxest=[0.5, 0.0],
        multifit=True, mask='mask("cubeApF.im:spxmask")', logresults=False, logfile="spxfit.log",
    )
    for suffix in ("_0", "_1", "err_0", "err_1", "model", "residual"):
        name = "cubeApF.spx" + suffix
        a, *metadata = read_product(ct, name)
        b, *reference = read_product(ct, root / name)
        for value, expected in zip(metadata, reference, strict=True):
            np.testing.assert_array_equal(value, expected)
        np.testing.assert_array_equal(np.isnan(a), np.isnan(b))
        bound = np.abs(a - b) >= 2e-7
        if suffix == "_1":
            coords = np.argwhere(bound)
            print(name, coords, a[bound], b[bound])
            assert coords[:, :2].tolist() == [[339, 268], [496, 179]]
            np.testing.assert_array_max_ulp(a[bound].astype("f4"), b[bound].astype("f4"), maxulp=1)
        else:
            assert not bound.any()
        if suffix[-1].isdigit():
            key = "error" if suffix.startswith("err") else "solution"
            np.testing.assert_allclose(fit["plp"][key][..., int(suffix[-1])], a, rtol=0, atol=2e-7)
    got = Path("spxfit.log").read_text().splitlines()
    ref = (root / "spxfit.log").read_text().splitlines()
    changed = set()
    pixel = None
    for i, (line, expected) in enumerate(zip(got, ref, strict=True)):
        if match := re.search(r"Pixel +: \[(\d+), (\d+),", line):
            pixel = tuple(map(int, match.groups()))
        if i in (6, 9) or line == expected:  # Time and absolute input path.
            continue
        assert pixel is not None
        changed.add(pixel)
        label, values = line.split(":")
        ref_label, ref_values = expected.split(":")
        assert label == ref_label and label.strip() in ("c0", "c1")
        value, error = values.split("+/-")
        ref_value, ref_error = ref_values.split("+/-")
        assert float(error) == float(ref_error) == 0.0
        assert float(value) == float(f"{float(ref_value):.3g}")
    assert changed == {
        (477, 181), (467, 183), (370, 232), (512, 375), (509, 384), (471, 509),
        (462, 511), (472, 512),
    }
