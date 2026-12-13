"""Compare modular CLEAN iteration records with the installed CASA manager."""

import subprocess
import sys

import numpy as np
import pytest
from casars import tools


def settings(full=False):
    return {
        "allimages": {"0": {"imagename": "test", "multiterm": False}},
        "fullsummary": full,
        "niter": 5,
        "cycleniter": 4,
        "threshold": "50mJy",
        "loopgain": 0.15,
        "cyclefactor": 1.5,
    }


def initial(rows, peak=2.0):
    return {
        "summaryminor": np.arange(rows * 2.0).reshape(rows, 2),
        "peakresidual": peak,
        "peakresidualnomask": peak,
        "madrms": 0.01,
        "nsigmathreshold": 0.0,
        "masksum": 1.0,
        "maxpsfsidelobe": 0.2,
    }


def executed(rows, count):
    return {
        "summaryminor": np.arange(rows * 2.0).reshape(rows, 2),
        "peakresidual": 0.2,
        "iterdone": count,
        "maxcycleiterdone": count,
        "updatedmodelflag": True,
    }


def compare(left, right):
    if isinstance(left, dict):
        assert left.keys() == right.keys()
        for key, value in left.items():
            compare(value, right[key])
    elif isinstance(left, np.ndarray):
        assert left.dtype == right.dtype
        np.testing.assert_array_equal(left, right)
    elif isinstance(left, float):
        assert left == pytest.approx(right, rel=2e-7)
    else:
        assert left == right


@pytest.mark.parametrize("full", [False, True])
def test_iteration_replay(full):
    reference = pytest.importorskip("casatools").iterbotsink()
    native = tools.iterbotsink()
    rows = 17 if full else 7

    def step(name, *args):
        result = getattr(native, name)(*args)
        compare(result, getattr(reference, name)(*args))
        for getter in ("getiterationdetails", "getiterationsummary", "getminorcyclecontrols"):
            compare(getattr(native, getter)(), getattr(reference, getter)())
        return result

    try:
        step("done")
        step("setupiteration", settings(full))
        step("setupiteration", {"niter": 17})
        step("mergeinitrecord", initial(rows), 3)
        step("mergeinitrecord", initial(rows, 1.0), 4)
        assert step("cleanComplete") == 0
        assert step("cleanComplete", False, True) == 9
        step("changestopflag", True)
        assert step("cleanComplete") == 3
        step("changestopflag")
        step("mergeexecrecord", executed(rows, 3), 4)
        step("cleanComplete", True)
        step("endmajorcycle")
        step("mergeinitrecord", initial(rows, 0.04))
        assert step("cleanComplete") == 2
        step("resetminorcycleinfo")
        step("mergeinitrecord", initial(rows, 0.3))
        step("mergeexecrecord", executed(rows, 2))
        assert step("cleanComplete") == 1
        step("endmajorcycle")
        step("done")
    finally:
        reference.done()
        native.done()


def test_shared_manager_and_invalid_records():
    tool = tools.iterbotsink()
    tool.done()
    try:
        with pytest.raises(RuntimeError):
            tool.setupiteration()
        tool.setupiteration(settings())
        with pytest.raises(NotImplementedError, match="2757"):
            tool.pauseforinteraction()
        with pytest.raises(RuntimeError):
            tool.mergeinitrecord(initial(17))
        with pytest.raises(RuntimeError):
            tool.mergeexecrecord({})
        assert tools.iterbotsink().getiterationdetails()["niter"] == 5
        record = initial(7)
        tool.mergeinitrecord(record, 4)
        assert record["summaryminor"][4, 0] == 8
        assert tool.getiterationdetails()["summaryminor"][4, 0] == 4
        assert tool.getminorcyclecontrols()["cyclethreshold"] == pytest.approx(0.6)
        tool.mergeexecrecord(executed(7, 3))
        assert tool.getminorcyclecontrols()["cycleniter"] == 2
        tool.endmajorcycle()
        assert tool.getiterationsummary()["summarymajor"].tolist() == [3]
    finally:
        tool.done()


@pytest.mark.parametrize("module", ["casatools", "casars.tools"])
def test_idle_pause_is_bounded(module):
    pytest.importorskip(module)
    subprocess.run(
        [sys.executable, "-c", f"from {module} import iterbotsink; assert iterbotsink().pauseforinteraction() == {{}}"],
        check=True,
        timeout=30,
    )


@pytest.mark.parametrize("module", ["casatools", "casars.tools"])
def test_fraction_rounding_at_threshold(module):
    tool = pytest.importorskip(module).iterbotsink()
    tool.done()
    try:
        tool.setupiteration({**settings(), "cyclefactor": 0.75, "threshold": "10.5mJy"})
        tool.mergeinitrecord({**initial(7, 0.1), "maxpsfsidelobe": 0.14})
        controls = tool.getminorcyclecontrols()
        assert controls["cyclethreshold"] == 0.010500000789761543
        assert controls["thresholdreached"] is False
    finally:
        tool.done()


def test_new_run_does_not_inherit_last_cycle():
    tool = tools.iterbotsink()
    tool.done()
    try:
        tool.setupiteration(settings(True))
        tool.mergeexecrecord(executed(17, 3))
        tool.done()
        params = settings()
        del params["fullsummary"]
        details = tool.setupiteration(params)
        assert details["cycleiterdone"] == details["interactiveiterdone"] == 0
        assert details["summaryminor"].shape == (7, 0)
    finally:
        tool.done()


@pytest.mark.parametrize("rows", [7, 17])
def test_empty_initial_summary(rows):
    loop = tools.iterbotsink()
    try:
        loop.setupiteration(settings(rows == 17))
        record = initial(rows)
        record["summaryminor"] = np.empty((rows, 0), order="F")
        loop.mergeinitrecord(record)
        assert loop.getiterationsummary()["summaryminor"].shape == (rows, 0)
    finally:
        loop.done()
