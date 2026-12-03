#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Compare CASAtasks 6.7.6.14 automatic flag backups with native MSv4.

Run under CASA Python with the native casars extension installed. Pass
--xradio-python for the independent processing-set and array checks.
"""

import argparse
from contextlib import closing
from pathlib import Path
from shutil import copytree
import subprocess
import warnings
from tempfile import TemporaryDirectory

import numpy as np


def xr_readback(pristine, edited):
    from xradio.measurement_set import open_processing_set
    from xarray.testing import assert_equal

    with warnings.catch_warnings():
        warnings.filterwarnings("error", message="Failed to open Zarr store with consolidated metadata.*")
        before = open_processing_set(str(pristine))
        after = open_processing_set(str(edited))
    assert list(before.children) == list(after.children)
    assert before.children
    changed = False
    for name in before.children:
        original = before[name].ds
        current = after[name].ds
        active = current.attrs["data_groups"]["base"]
        saved = current.attrs["data_groups"]["flagversion_flagdata_1"]
        assert active["flag"] != saved["flag"]
        assert_equal(current[saved["flag"]].rename(active["flag"]), original[active["flag"]])
        changed |= not current[active["flag"]].equals(original[active["flag"]])
        for role in ("correlated_data", "weight", "uvw"):
            assert active[role] == saved[role]
            assert_equal(current[active[role]], original[active[role]])
        field = active["field_and_source"]
        assert saved["field_and_source"] == field
        assert_equal(after[name][field].ds, before[name][field].ds)
    assert changed


def flags(path):
    from casatools import table

    with closing(table()) as tool:
        assert tool.open(str(path))
        order = np.lexsort((tool.getcol("ANTENNA2"), tool.getcol("ANTENNA1"), tool.getcol("TIME")))
        return tool.getcol("FLAG")[..., order]


def check_programs(root, xradio_python):
    import casatasks
    from casatools import table
    from casars import tasks
    from record_casa_returns import make_cal_ms

    assert casatasks.version() == [6, 7, 6, 14]
    source = root / "source.ms"
    make_cal_ms(str(source), channels=4, scan_seconds=20)
    with closing(table()) as tool:
        assert tool.open(str(source), nomodify=False)
        planted = np.zeros_like(tool.getcol("FLAG"))
        planted[:, 2, :] = True
        planted[0, 0, 0] = True
        tool.putcol("FLAG", planted)
        tool.putcol("FLAG_ROW", np.zeros(tool.nrows(), dtype=bool))
    original = flags(source)
    pristine = root / "pristine.ps.zarr"
    assert tasks.msconvert(vis=source, outputvis=pristine, outformat="msv4").successful
    if xradio_python:
        subprocess.run(
            [str(xradio_python), str(Path(__file__).resolve()), "--xradio-consolidate", pristine],
            check=True,
        )

    for mode, options in (
        ("manual", dict(antenna="0&1", field="PHASE", spw="0:1")),
        ("list", dict(inpfile=[
            "mode='manual' antenna='0&1' field='PHASE' spw='0:1'",
            "mode='unflag' antenna='0&1' field='PHASE' spw='0:2'",
        ])),
    ):
        reference = root / f"casa-{mode}.ms"
        native = root / f"native-{mode}.ps.zarr"
        copytree(source, reference)
        copytree(pristine, native)
        assert casatasks.flagdata(vis=str(reference), mode=mode, **options) == {}
        assert tasks.flagdata(vis=native, mode=mode, **options) == {}
        for api, vis in ((casatasks, str(reference)), (tasks, native)):
            result = api.flagmanager(vis=vis, mode="list")
            names = [entry["name"] for key, entry in result.items() if key != "MS"]
            assert names == ["flagdata_1"], result

        exported = root / f"native-{mode}.ms"
        assert tasks.msconvert(
            vis=native, outputvis=exported, outformat="msv2", datagroups=["base"], padding="omitted",
        ).successful
        expected = flags(reference)
        assert np.count_nonzero(expected & ~original) == 4
        assert np.count_nonzero(original & ~expected) == (4 if mode == "list" else 0)
        np.testing.assert_array_equal(flags(exported), expected)
        print(f"CASA flags and flagdata_1 agree for {mode}", flush=True)

        if xradio_python:
            subprocess.run(
                [str(xradio_python), str(Path(__file__).resolve()), "--xradio-check", pristine, native],
                check=True,
            )
            print(f"XRADIO read the original snapshot and unchanged shared arrays for {mode}", flush=True)

        casatasks.flagmanager(vis=str(reference), mode="restore", versionname="flagdata_1", merge="replace")
        tasks.flagmanager(vis=native, mode="restore", versionname="flagdata_1", merge="replace")
        restored = root / f"restored-{mode}.ms"
        assert tasks.msconvert(
            vis=native, outputvis=restored, outformat="msv2", datagroups=["base"], padding="omitted",
        ).successful
        np.testing.assert_array_equal(flags(reference), original)
        np.testing.assert_array_equal(flags(restored), original)
        print(f"CASA and native restore recovered the original mask for {mode}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--xradio-python", type=Path)
    parser.add_argument("--xradio-check", type=Path, nargs=2, help=argparse.SUPPRESS)
    parser.add_argument("--xradio-consolidate", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.xradio_consolidate:
        from zarr import consolidate_metadata

        consolidate_metadata(str(args.xradio_consolidate))
        return
    if args.xradio_check:
        xr_readback(*args.xradio_check)
        return
    with TemporaryDirectory(prefix="msv4-automatic-flagdata-") as temp:
        check_programs(Path(temp), args.xradio_python)


if __name__ == "__main__":
    main()
