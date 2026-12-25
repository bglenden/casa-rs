"""CASA tool signatures and implementation status for `casars.tools` (ADR-0017).

Each class has every method of CASA 6.7.6.14's installed binding, with its
signature (`data/casa_<tool>_signatures.json`, written by
`tools/simulation/dump_casa_tool_signatures.py`, and a live CASA when one is
importable), and the object-surface bundle describes the same methods. A
method casa-rs does not implement yet raises `NotImplementedError` naming the
issue that records it. The recorded methods are implemented unless listed
as partial or refused. Each tool's own tests check its behavior.
"""

from __future__ import annotations

import casars
import pytest
from _casa_tools import (
    assert_bundle_describes,
    assert_casa_signatures,
    assert_live_signatures,
    casa_signatures,
)
from casars import tools

# Counts pin the full CASA recordings. Imager exposes only a subset, checked separately below.
METHOD_COUNTS = {
    "agentflagger": 19, "atmosphere": 69, "calanalysis": 25, "calibrater": 37,
    "coordsys": 69, "image": 103, "imagemetadata": 8, "imagepol": 34,
    "iterbotsink": 12, "linearmosaic": 5, "ms": 77, "msmetadata": 103,
    "mstransformer": 5, "regionmanager": 23, "singledishms": 15,
    "synthesisdeconvolver": 10, "synthesisimager": 31, "synthesisimstore": 1,
    "synthesismaskhandler": 2, "synthesisnormalizer": 17, "synthesisutils": 16,
    "table": 83, "vpmanager": 21, "wvr": 1,
}

REFUSALS = [
    ("synthesisdeconvolver", "interactivegui", "requires a viewer (#2755)"),
    ("synthesisimager", "inithpg", "is not supported (#2751)"),
    ("synthesisimager", "initmpi", "is not supported (#2751)"),
    ("synthesisimager", "releasempi", "is not supported (#2751)"),
]

PARTIAL = {
    "synthesisimager": {
        "selectdata", "setdata", "defineimage", "setimage", "tuneselectdata", "estimatememory",
        "drygridding", "fillcfcache", "reloadcfcache", "getcsys", "updatenchan", "getimstore",
        "unlockimages", "getImageName", "apparentsens", "getweightdensity", "setweightdensity",
        "setweighting", "normalizerinfo", "predictmodel", "makepsf", "makepb", "executemajorcycle",
        "makeimage", "makesdimage", "makesdpsf",
    },
    "synthesisdeconvolver": set(casa_signatures("synthesisdeconvolver")["methods"]) - {"done", "interactivegui"},
    "iterbotsink": {"pauseforinteraction"},
    "synthesisutils": {"fitPsfBeam", "advisechansel", "checkselectionparams", "checkgridparams", "checkimageparams", "updateimpars",
                       "contdatapartition", "cubedatapartition", "cubedataimagepartition", "cubeimagepartition",
                       "apply_freq_dep_pb", "remove_freq_dep_pb", "cube_to_taylor_sum", "taylor_coeffs_to_cube"},
    "calibrater": {"setmodel", "setsolve", "posangcal", "setapply", "setcallib", "returndict",
                   "correct", "corrupt", "activityrec", "solve"},
}


@pytest.mark.parametrize("tool", METHOD_COUNTS)
def test_the_class_is_casas(tool: str) -> None:
    cls = getattr(tools, tool)
    assert cls is getattr(casars._core, tool)
    assert cls.__name__ == tool
    assert cls.__module__ == "casars.tools"
    assert tool in tools.__all__
    assert type(cls()) is cls


@pytest.mark.parametrize("tool", METHOD_COUNTS)
def test_every_casa_method_exists_with_casas_signature(tool: str) -> None:
    recorded = casa_signatures(tool)
    assert len(recorded["methods"]) == METHOD_COUNTS[tool]
    assert_casa_signatures(getattr(tools, tool), recorded)


@pytest.mark.parametrize("tool", METHOD_COUNTS)
def test_signatures_match_a_live_casa(tool: str) -> None:
    casatools = pytest.importorskip("casatools")
    assert_live_signatures(getattr(tools, tool), getattr(casatools, tool))


@pytest.mark.parametrize("tool", METHOD_COUNTS)
def test_the_bundle_describes_each_method_and_what_casa_rs_does_with_it(tool: str) -> None:
    methods = set(casa_signatures(tool)["methods"])
    partial = PARTIAL.get(tool, set())
    missing = {name for owner, name, _ in REFUSALS if owner == tool}
    assert_bundle_describes(
        getattr(tools, tool),
        tool,
        {
            "implemented": methods - partial - missing,
            "partial": partial,
            "not_yet_implemented": missing,
        },
    )


@pytest.mark.parametrize(("tool", "method", "reason"), REFUSALS)
def test_a_method_casa_rs_lacks_names_its_issue(tool: str, method: str, reason: str) -> None:
    instance = getattr(tools, tool)()
    with pytest.raises(NotImplementedError) as raised:
        getattr(instance, method)()
    assert str(raised.value) == f"{tool}.{method} {reason}"


def test_calibrater_method_returns_before_open() -> None:
    instance = tools.calibrater()
    assert instance.close() is True
    assert instance.done() is True
    assert instance.setvi(old=True, quiet=True) is True
    assert instance.selectvis() is False
    assert instance.reset() is False
    assert instance.state() is False
    assert instance.setcorrdepflags(True) is True
    assert instance.solve() is False
    assert instance.setsolvebandpoly() is False
    assert instance.setsolvegainspline() is False
    assert instance.initcalset() is False
    assert instance.delmod() is False
    assert instance.linpolcor() is False
    assert instance.posangcal([12.0], "unused.cal") is False
    with pytest.raises(RuntimeError, match=r"Error in Calibrater::setModel: no VisEquation\."):
        instance.setptmodel()


IMAGER_CALIBRATION = {
    "open", "close", "done", "selectvis", "uvrange", "settaylorterms", "ft", "setjy", "ssoflux", "predictcomp",
}
IMAGER_SETTINGS = {"defineimage", "setoptions", "setsdoptions", "setvp"}


def test_imager_calibration_signatures() -> None:
    recorded = casa_signatures("imager")
    assert_casa_signatures(tools.imager, {
        **recorded,
        "methods": {name: recorded["methods"][name] for name in IMAGER_CALIBRATION | IMAGER_SETTINGS},
    })
    assert_bundle_describes(tools.imager, "imager", {
        "implemented": IMAGER_CALIBRATION, "partial": IMAGER_SETTINGS,
    })


def test_imager_calibration_signatures_match_live_casa() -> None:
    casatools = pytest.importorskip("casatools")
    assert_live_signatures(tools.imager, casatools.imager, methods=IMAGER_CALIBRATION | IMAGER_SETTINGS)
