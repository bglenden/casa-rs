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
    assert binner.selectdata(msname=str(ms_path), spw="0", field="0", taql="") is True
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
    assert binner_dict.selectdata(msname=str(ms_path), spw="0", field="0", taql="") is True
    assert binner_dict.setoutputms(str(out_dict)) is True
    assert binner_dict.filloutputms() is True
    assert binner_dict.done() is True
