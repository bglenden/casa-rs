# SPDX-License-Identifier: LGPL-3.0-or-later
"""SIGINT during legacy calibration and at accepted caltable publication."""

import os
from pathlib import Path
import shutil

import numpy as np
import pytest

from casars import _core, tasks, tools
from test_native_imstat_interrupt import image_contents
from test_native_transform_interrupt import messages

pytestmark = pytest.mark.skipif(
    not hasattr(_core, "_arm_solve_test"), reason="requires solve-test-hooks on POSIX"
)

PROFILES = {
    "accor": (
        "accor-reference/autocorrelations.ms", "accor-reference/infinite-casa.cal",
        {}, "accor-spectrum", "AccorSpectrum",
    ),
    "fringefit": (
        "fringefit-reference/source.ms", "fringefit-reference/global-casa.cal",
        dict(refant="A0", solint="inf", minsnr=2., delaywindow=[-250., 250.],
             ratewindow=[-2e-12, 2e-12], globalsolve=True),
        "fringe-search-row", "FringeSearchRow",
    ),
    "blcal": (
        "blcal-reference/baseline-2.ms", "blcal-reference/frequency-casa.cal",
        dict(freqdep=True), "baseline-spectrum", "BaselineSpectrum",
    ),
}
KEYS = ("OBSERVATION_ID", "FIELD_ID", "SPECTRAL_WINDOW_ID", "ANTENNA1", "ANTENNA2", "TIME")


def read_products(path, parameter):
    table = tools.table()
    assert table.open(str(path))
    try:
        cols = {name: table.getcol(name) for name in (*KEYS, "FLAG", "SNR", parameter)}
        order = np.lexsort([cols[name] for name in reversed(KEYS)])
        return table.info()["subType"], {key: value[..., order] for key, value in cols.items()}
    finally:
        assert table.done()


def assert_casa_product(path, reference, surface):
    parameter = "FPARAM" if surface == "fringefit" else "CPARAM"
    expected_type, expected = read_products(reference, parameter)
    actual_type, actual = read_products(path, parameter)
    assert actual_type == expected_type
    assert expected["ANTENNA1"].size > 0
    for name in (*KEYS[:-1], "FLAG"):
        np.testing.assert_array_equal(actual[name], expected[name], err_msg=name)
    np.testing.assert_allclose(actual["TIME"], expected["TIME"], atol=2e-5, rtol=0.)
    np.testing.assert_allclose(actual["SNR"], expected["SNR"], atol=1e-3, rtol=1e-3)
    if surface == "fringefit":
        for offset, tolerance in enumerate((2e-4, 1e-3, 1e-17, 1e-6)):
            np.testing.assert_allclose(actual[parameter][offset::4],
                                       expected[parameter][offset::4], atol=tolerance, rtol=0.)
    else:
        np.testing.assert_allclose(actual[parameter], expected[parameter], atol=3e-6, rtol=2e-6)


@pytest.mark.parametrize("surface", PROFILES)
@pytest.mark.parametrize(
    ("boundary", "existing"),
    [
        pytest.param("inner", False, id="inner"),
        pytest.param("before-publication", False, id="fresh-before-publication"),
        pytest.param("before-publication", True, id="old-before-publication"),
        pytest.param("publication-accepted", True, id="accepted-replacement"),
    ],
)
def test_legacy_solve_sigint(tmp_path, monkeypatch, surface, boundary, existing):
    check_sigint(tmp_path, monkeypatch, surface, boundary, existing, PROFILES[surface])


@pytest.mark.parametrize(
    ("stage", "phase", "combined"),
    [
        pytest.param("fringe-combine-input", "FringeCombineInput", True, id="combine-input"),
        pytest.param("fringe-combine-output", "FringeCombineOutput", True, id="combine-output"),
        pytest.param("fringe-normal-row", "FringeNormalRow", False, id="normal-matrix"),
    ],
)
def test_fringefit_inner_sigint(tmp_path, monkeypatch, stage, phase, combined):
    source, reference, options, _, _ = PROFILES["fringefit"]
    if combined:
        reference = "fringefit-reference/parallel-casa.cal"
        options = dict(options, corrdepflags=True, corrcomb="parallel")
    check_sigint(
        tmp_path, monkeypatch, "fringefit", "inner", False,
        (source, reference, options, stage, phase),
    )


def check_sigint(tmp_path, monkeypatch, surface, boundary, existing, profile):
    directory = os.environ.get("CASA_RS_LEGACY_SOLVE_FIXTURES")
    if not directory:
        pytest.skip("requires CASA_RS_LEGACY_SOLVE_FIXTURES with pinned CASA products")
    root = Path(directory).resolve()
    input_name, reference_name, options, inner_stage, phase = profile
    reference = root / reference_name
    vis = tmp_path / "input.ms"
    shutil.copytree(root / input_name, vis, ignore=shutil.ignore_patterns("table.lock"))
    input_before = image_contents(vis)
    output = tmp_path / "output.cal"
    sentinel = output / "previous-product"
    if existing:
        shutil.copytree(reference, output, ignore=shutil.ignore_patterns("table.lock"))
        sentinel.write_bytes(b"previous calibration product")
        output_before = image_contents(output)
    trace = tmp_path / "solve.logtable"
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(trace))
    run = getattr(tasks, surface)
    request = dict(vis=str(vis), caltable=str(output), field="FLUX", **options)

    _core._arm_solve_test(inner_stage if boundary == "inner" else boundary, 0)
    with pytest.raises(KeyboardInterrupt):
        run(**request)

    log = messages(trace)
    prefix = "solve test checkpoint "
    events = [line.removeprefix(prefix) for line in log if line.startswith(prefix)]
    if boundary == "publication-accepted":
        assert events[-2:] == ["BeforePublication", "PublicationAccepted"]
        assert f"{surface} completed task={surface}" in log
        assert not sentinel.exists()
        assert_casa_product(output, reference, surface)
    else:
        assert f"{surface} interrupted task={surface} reason={surface} interrupted" in log
        if boundary == "inner":
            assert [event for event in events if event.startswith(phase)] == [
                f"{phase}Started(0)", f"{phase}Finished(0)",
            ]
            assert events[-1] == f"{phase}Finished(0)"
        else:
            assert events[-1] == "BeforePublication"
        if existing:
            assert image_contents(output) == output_before
        else:
            assert not output.exists()
    assert not list(tmp_path.glob(".output.cal.casa-rs-*"))
    assert image_contents(vis) == input_before

    assert run(**request) is None
    assert not sentinel.exists()
    assert_casa_product(output, reference, surface)
    assert image_contents(vis) == input_before
    assert not list(tmp_path.glob(".output.cal.casa-rs-*"))
