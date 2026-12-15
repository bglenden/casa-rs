"""Exercise a complete modular continuum workflow against CASA and tclean."""

import runpy
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest
import test_synthesis_partitions
from casars import tasks, tools
from test_synthesisnormalizer import read

fixture_ms = test_synthesis_partitions.ms
EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "synthesis_cycle.py"
run = runpy.run_path(str(EXAMPLE))["run"]


def compare_records(reference, native, key=""):
    if isinstance(reference, dict):
        assert reference.keys() == native.keys(), key
        for name, value in reference.items():
            compare_records(value, native[name], key + "." + name)
    elif isinstance(reference, (str, bool, int)):
        assert native == reference, key
    else:
        np.testing.assert_allclose(
            native, reference, rtol=0.001, atol=1e-7, err_msg=key
        )


def compare_products(reader, left, right, members):
    for member in members:
        a, mask = read(reader, str(left) + "." + member)
        b, valid = read(reader, str(right) + "." + member)
        np.testing.assert_array_equal(mask, valid, err_msg=member)
        assert a.shape == b.shape
        error = np.linalg.norm(a - b) / max(np.linalg.norm(a), 1e-12)
        assert error < 0.001, (member, error)


def check_unlocked(root):
    script = """
import sys
from casars.tools import table

for path in sys.argv[1:]:
    t=table()
    assert t.open(path, lockoptions={"option":"user"}, nomodify=False), path
    assert t.lock(write=True,nattempts=1), path
    assert t.done()
"""
    paths = [root / "input.ms", *root.glob("sky.*")]
    subprocess.run(
        [sys.executable, "-c", script, *map(str, paths)], check=True, timeout=45
    )


def predictions(api, path):
    table = api.table()
    try:
        table.open(str(path))
        rows = table.getcol("FIELD_ID") == 0
        return table.getcol("MODEL_DATA")[:, 3:7, rows]
    finally:
        table.done()


@pytest.mark.parametrize(("threshold", "stop"), [("0Jy", 1), ("1Jy", 2)])
def test_modular_cycle(tmp_path, fixture_ms, threshold, stop):
    casa = pytest.importorskip("casatools")
    reference = run(casa, fixture_ms, tmp_path / "casa", threshold)
    native = run(tools, fixture_ms, tmp_path / "native", threshold)
    check_unlocked(tmp_path / "native")
    check_modular_cycle(casa, tmp_path, reference, native, stop)
    task = tmp_path / "task"
    tasks.tclean(
        vis=str(tmp_path / "native/input.ms"),
        imagename=str(task),
        field="0",
        spw="0:3~6",
        datacolumn="data",
        imsize=32,
        cell="10arcsec",
        weighting="natural",
        niter=3,
        cycleniter=3,
        threshold=threshold,
        deconvolver="hogbom",
        pbcor=True,
    )
    compare_products(
        casa,
        task,
        tmp_path / "native/sky",
        ["psf", "pb", "residual", "image", "image.pbcor"],
    )


def check_modular_cycle(casa, tmp_path, reference, native, stop):
    """Check the example against CASA, including the selected predicted data."""
    assert native["stop"] == reference["stop"] == stop
    compare_records(reference, native)
    members = [
        "psf",
        "sumwt",
        "pb",
        "mask",
        "mask.pruned",
        "residual",
        "image",
        "image.pbcor",
    ]
    if stop == 1:
        members.append("model")
        predicted = predictions(casa, tmp_path / "native/input.ms")
        expected = predictions(casa, tmp_path / "casa/input.ms")
        assert np.linalg.norm(expected) > 0
        assert np.linalg.norm(predicted - expected) / np.linalg.norm(expected) < 0.001
    compare_products(casa, tmp_path / "casa/sky", tmp_path / "native/sky", members)


def test_without_casa(tmp_path, fixture_ms):
    script = """
import runpy,sys
sys.modules['casatools']=sys.modules['casatasks']=None
from casars import tools
run=runpy.run_path(sys.argv[1])['run']
for name in sys.argv[3:]:
    assert run(tools,sys.argv[2],name)['stop']==1
"""
    subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(EXAMPLE),
            fixture_ms,
            str(tmp_path / "first"),
            str(tmp_path / "second"),
        ],
        check=True,
        timeout=120,
    )
    compare_products(
        tools,
        tmp_path / "first/sky",
        tmp_path / "second/sky",
        ["model", "residual", "image", "image.pbcor"],
    )
