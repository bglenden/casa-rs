#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check every output of the five upstream linearmosaic tests on their common grid."""

import argparse
import json
import sys
import time
from contextlib import chdir
from pathlib import Path

import casatools
import numpy as np
from casars import tools

TESTS = (
    Path(__file__).resolve().parents[2]
    / "resources/casa-compat/upstream-image-tool-tests/6.7.6.14"
)


def run_tests(root, module, factory):
    """Keep the products that the unmodified unittest normally deletes in tearDown."""
    module.linearmosaic = factory
    cls = module.test_tool_linearmosaic
    root.mkdir()
    cases = {}
    with chdir(root):
        cls.setUpClass()
        try:
            for name in sorted(n for n in dir(cls) if n.startswith("test_")):
                test = cls(name)
                test.setUp()
                start = time.perf_counter()
                getattr(test, name)()
                cases[name] = {
                    "seconds": time.perf_counter() - start,
                    "products": test.output_list,
                }
        finally:
            cls.tearDownClass()
    assert len(cases) == 5
    return cases


def read(path):
    ia = casatools.image()
    try:
        assert ia.open(str(path))
        cs = ia.coordsys()
        try:
            record = cs.torecord()
            grid = [
                cs.referencepixel()["numeric"],
                cs.referencevalue()["numeric"],
                cs.increment()["numeric"],
            ]
        finally:
            cs.done()
        return (
            ia.getchunk().astype(float),
            ia.getchunk(getmask=True),
            grid,
            record,
            ia.brightnessunit(),
        )
    finally:
        ia.done()


def assert_grid(grid, other, *, direction_only=False):
    for i, (left, right) in enumerate(zip(grid, other, strict=True)):
        difference = left - right
        if i == 1:
            difference[0] -= 2 * np.pi * np.rint(difference[0] / (2 * np.pi))
        if direction_only:
            difference = difference[:2]
        assert np.all(
            np.abs(difference) <= 1e-12 * np.maximum(1, np.abs(left[: len(difference)]))
        )


def check_wrap(path, coordinates):
    """Repeat CASA's linear regrid changing only the longitude representation."""
    ia = casatools.image()
    try:
        assert ia.open(str(path))
        data = ia.getchunk()
        mask = ia.getchunk(getmask=True)
        direction = coordinates["direction0"]["crval"]
        lost = {}
        regridded = None
        original = direction[0]
        for name, ra, force in [
            ("original", original, False),
            ("wrapped", original + 2 * np.pi, False),
            ("forced", original + 2 * np.pi, True),
        ]:
            direction[0] = ra
            im = ia.regrid(
                shape=list(data.shape),
                csys=coordinates,
                axes=[0, 1],
                method="linear",
                decimate=0,
                force=force,
            )
            try:
                valid = im.getchunk(getmask=True)
                if name == "original":
                    regridded = np.where(valid, im.getchunk().astype(float), 0.0)
                assert not np.any(valid & ~mask)
                np.testing.assert_array_equal(im.getchunk()[valid], data[valid])
                lost[name] = int(np.count_nonzero(mask & ~valid))
            finally:
                im.done()
        direction[0] = original
        assert lost["wrapped"] == 0
        return lost, regridded
    finally:
        ia.done()


def direct(root, grid, optimal, corrected):
    """Sum on the observed common grid, using both masks for every contribution."""
    weight = numerator = 0.0
    for i in range(2):
        prefix = root / f"pnt{i}_test_lmtool"
        signal, sm, sgrid, _, _ = read(
            prefix.with_suffix(".image.pbcor" if corrected else ".image")
        )
        beam, bm, bgrid, _, _ = read(prefix.with_suffix(".pb"))
        for coords in [sgrid, bgrid]:
            assert_grid(coords, grid, direction_only=True)
        assert sm.shape == bm.shape == (1024, 1024, 1, 3)
        np.testing.assert_array_equal(sm, bm)
        valid = sm & bm
        weight = weight + np.where(valid, beam ** (2 if optimal else 1), 0.0)
        numerator = numerator + np.where(
            valid, signal * beam ** (int(optimal) + int(corrected)), 0.0
        )
    mosaic = np.divide(
        numerator, weight, out=np.zeros_like(weight), where=weight > 1e-6 * weight.max()
    )
    sault = np.where(
        weight > 0.3 * weight.max(), mosaic, mosaic * weight ** (1 if optimal else 2)
    )
    return mosaic, weight, sault


def nrms(left, right):
    return float(np.linalg.norm((left - right).ravel()) / np.linalg.norm(right.ravel()))


def compare(root, data, cases):
    result = {}
    for case, run in cases.items():
        names = run["products"]
        grid = read(root / "native" / names[0])[2]
        expected = direct(
            data,
            grid,
            case.startswith("test_flat_sky"),
            case.endswith("_flat_sky_input"),
        )
        for name, truth, unit in zip(
            names, expected, ["Jy/beam", "", "Jy/beam"], strict=True
        ):
            a, mask, coords, _, units = read(root / "native" / name)
            b, other, cgrid, _, cunits = read(root / "casa" / name)
            assert_grid(grid, coords)
            assert_grid(grid, cgrid)
            assert a.shape == b.shape == truth.shape
            assert np.isfinite(a).all() and np.isfinite(b).all()
            assert units == unit and mask.all()
            loss = int(np.count_nonzero((b == 0) & (truth != 0)))
            hidden = int(np.count_nonzero(~other & (truth != 0)))
            result[name] = {
                "native_vs_direct": nrms(a, truth),
                "native_vs_casa": nrms(a, b),
                "casa_vs_direct": nrms(b, truth),
                "casa_zeros_on_support": loss,
                "casa_masked_on_support": hidden,
                "mask_mismatches": int(np.count_nonzero(mask != other)),
                "native_unit": units,
                "casa_unit": cunits,
            }
            np.testing.assert_array_equal(a != 0, truth != 0)
            assert result[name]["native_vs_direct"] <= 1e-6, (name, result[name])
    assert len(result) == 15
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--casatestdata", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="New work directory")
    args = parser.parse_args()
    root = args.out.resolve()
    root.mkdir(parents=True)
    data = args.casatestdata.resolve() / "unittest/linearmosaic"
    casatools.ctsys.setpath(
        [str(args.casatestdata.resolve()), *casatools.ctsys.getpath()]
    )
    assert Path(casatools.ctsys.resolve("unittest/linearmosaic")).samefile(data)
    sys.path.insert(0, str(TESTS))
    import test_tool_linearmosaic as module

    records = {}
    for impl, factory in [
        ("casa", casatools.linearmosaic),
        ("native", tools.linearmosaic),
    ]:
        records[impl] = run_tests(root / impl, module, factory)
    assert records["casa"].keys() == records["native"].keys()
    coords = read(root / "casa/linmos.fn.image")[3]
    controls = [check_wrap(data / f"pnt{i}_test_lmtool.pb", coords) for i in range(2)]
    records["mask_losses"] = [losses for losses, _ in controls]
    replay = sum(weight for _, weight in controls)
    casa_weight = read(root / "casa/linmos.fn.image.weight")[0]
    records["regrid_vs_casa_weight"] = nrms(replay, casa_weight)
    assert records["regrid_vs_casa_weight"] < 1e-6
    records["products"] = compare(root, data, records["native"])
    records["casa_differences"] = [
        name
        for name, row in records["products"].items()
        if row["native_vs_casa"] > 0.001
        or row["mask_mismatches"]
        or row["native_unit"] != row["casa_unit"]
    ]
    output = root / "report.json"
    output.write_text(json.dumps(records, indent=2) + "\n")
    print(
        f"All 15 direct sums passed. {len(records['casa_differences'])} CASA comparisons differed. See {output}"
    )


if __name__ == "__main__":
    main()
