from __future__ import annotations

import inspect
import tarfile
from pathlib import Path

from casars import tools
from casars.tools import msuvbinner, table

REPO_ROOT = Path(__file__).resolve().parents[4]


def _extract_small_ms(tmp_path: Path) -> Path:
    archive = REPO_ROOT / "libs/casacore/casa-ms/tests/fixtures/mssel_test_small.ms.tgz"
    with tarfile.open(archive, "r:gz") as handle:
        handle.extractall(tmp_path, filter="data")
    return tmp_path / "mssel_test_small.ms"


def test_msuvbinner_is_resolved_as_a_submodule_not_in_tools_all() -> None:
    assert "msuvbinner" not in tools.__all__
    tool_name = "msuvbinner"
    resolved = getattr(tools, tool_name)
    assert resolved is msuvbinner
    assert hasattr(msuvbinner, "msuvbinner")
    assert isinstance(msuvbinner(), msuvbinner.msuvbinner)


def test_msuvbinner_signatures_match_casatools_contract() -> None:
    cls = msuvbinner.msuvbinner
    init_sig = inspect.signature(cls)
    assert list(init_sig.parameters) == [
        "phasecenter",
        "nx",
        "ny",
        "ncorr",
        "nchan",
        "cellx",
        "celly",
        "fstart",
        "fstep",
        "memfrac",
        "wproject",
        "doflag",
    ]
    assert init_sig.parameters["phasecenter"].default == ""
    assert init_sig.parameters["nx"].default == 256
    assert init_sig.parameters["cellx"].default == "1arcsec"
    assert init_sig.parameters["fstart"].default == "1GHz"
    assert init_sig.parameters["memfrac"].default == 0.5
    assert init_sig.parameters["wproject"].default is False
    assert init_sig.parameters["doflag"].default is False

    select_sig = inspect.signature(cls.selectdata)
    assert list(select_sig.parameters) == [
        "self",
        "msname",
        "spw",
        "field",
        "baseline",
        "scan",
        "uvrange",
        "taql",
    ]
    assert select_sig.parameters["field"].default == "0"
    assert list(inspect.signature(cls.setoutputms).parameters) == ["self", "outms"]
    assert list(inspect.signature(cls.filloutputms).parameters) == ["self"]


def test_msuvbinner_bins_measurement_set_and_accepts_measure_dict(tmp_path: Path) -> None:
    ms_path = _extract_small_ms(tmp_path)
    out_ms = tmp_path / "binned.ms"

    binner = msuvbinner.msuvbinner(
        phasecenter="",
        nx=16,
        ny=16,
        ncorr=1,
        nchan=4,
        cellx="8arcsec",
        celly="8arcsec",
        fstart="",
        fstep="",
        memfrac=0.5,
        wproject=False,
        doflag=False,
    )
    assert binner.selectdata(msname=str(ms_path), spw="1", field="0", taql="") is True
    assert binner.setoutputms(str(out_ms)) is True
    assert binner.filloutputms() is True
    assert binner.done() is True

    tb = table()
    assert tb.open(str(out_ms))
    try:
        data = tb.getcol("DATA")
        assert data.shape == (1, 4, 256)
    finally:
        tb.done()

    # Also verify a direction measure dictionary is accepted as phasecenter.
    out_dict = tmp_path / "binned_dict.ms"
    binner_dict = msuvbinner.msuvbinner(
        phasecenter={
            "type": "direction",
            "refer": "J2000",
            "m0": {"value": 0.0, "unit": "rad"},
            "m1": {"value": 0.0, "unit": "rad"},
        },
        nx=8,
        ny=8,
        ncorr=1,
        nchan=2,
        cellx="8arcsec",
        celly="8arcsec",
        fstart="",
        fstep="",
    )
    assert binner_dict.selectdata(msname=str(ms_path), spw="1", field="0", taql="") is True
    assert binner_dict.setoutputms(str(out_dict)) is True
    assert binner_dict.filloutputms() is True
    assert binner_dict.done() is True


def test_channel_19_matches_independent_weighted_means(tmp_path: Path) -> None:
    """Check every populated cell of the upstream fixture without f32 summation drift."""
    import math
    import os

    import numpy as np
    import pytest

    root = os.environ.get("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for the upstream msuvbinner fixture")
    source = Path(root) / "unittest/msuvbinner/refim_point.ms"
    out = tmp_path / "uv.ms"
    tool = msuvbinner.msuvbinner(
        phasecenter="J2000 19:59:28.5 40d44m01.5", nx=100, ny=100, ncorr=1,
        nchan=20, cellx="8arcsec", celly="8arcsec", fstart="975MHz", fstep="50MHz",
    )
    assert tool.selectdata(msname=str(source), field="0")
    assert tool.setoutputms(str(out))
    assert tool.filloutputms()
    tool.done()

    tb = table()
    tb.open(str(source))
    try:
        uv = tb.getcol("UVW")[:2].T
        samples = tb.getcol("DATA")[:, 19].T
        valid = ~tb.getcol("FLAG")[:, 19].T & ~tb.getcol("FLAG_ROW")[:, None]
        assert np.all(tb.getcol("WEIGHT") == 1)
        assert np.all(tb.getcol("FIELD_ID") == 0)
        assert np.all(samples.imag == 0)
    finally:
        tb.done()

    # This fixture has aligned channels and unit weights in both correlations.
    # The reference pixel is (50, 50) at 1.5 GHz. Sum each bin independently.
    u, v = np.rint(uv.T * math.radians(8 / 3600) * 100 * 1.5e9 / 299792458).astype(int) + 50
    inside = (u >= 0) & (u < 100) & (v >= 0) & (v < 100)
    valid &= inside[:, None]
    rows = np.broadcast_to((100 * v + u)[:, None], valid.shape)[valid]
    values = samples.real[valid]
    order = rows.argsort(kind="stable")
    indices, starts = np.unique(rows[order], return_index=True)
    groups = np.split(values[order], starts[1:])
    expected = np.array([math.fsum(group) / len(group) for group in groups], dtype=np.float32)
    tb.open(str(out))
    try:
        actual = tb.getcol("DATA")[0, 19]
        counts = np.bincount(rows, minlength=10000)
        np.testing.assert_array_equal(tb.getcol("WEIGHT_SPECTRUM")[0, 19], counts)
        np.testing.assert_array_equal(tb.getcol("FLAG")[0, 19], counts == 0)
    finally:
        tb.done()
    assert max(map(len, groups)) >= 4984
    assert actual.real.max() <= values.max()
    np.testing.assert_allclose(actual[indices], expected, rtol=1e-7, atol=0)
