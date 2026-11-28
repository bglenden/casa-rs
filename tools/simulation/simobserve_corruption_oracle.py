#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Run the CASA continuation cases through installed simobserve and independently reopen the products.

Use CASA 6.7.6.14 for `reference ROOT`, the installed wheel for
`continue ROOT`, and XRADIO with arcae for `compare ROOT`. Pass
`--case continue_atmosphere` and `--atmosphere PATH` for the ATM case.
"""

import argparse
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

import numpy as np

import simobserve_parity as parity
from compare_sm_ms import ks_failures, ks_two_sample, row_geometry, tsys_sigmas
from simobserve_projects_parity import BASE, CASES, directory
from sm_reopen_formats_oracle import persisted
from sm_thermal_formats_oracle import statistic

CONFIGS = Path(__file__).resolve().parents[2] / "libs/casa/casa-simulation/tests/data/readantenna"


def stores(folder, suffix):
    source, = [path for path in folder.glob(f"*.{suffix}")
               if not path.name.endswith(f".noisy.{suffix}")]
    return source, source.with_name(source.name.removesuffix(suffix) + "noisy." + suffix)


def reference(root, case, atmosphere):
    from casatasks import simobserve, version_string

    assert version_string() == "6.7.6.14"
    root.mkdir()
    project = root / "casa"
    seed = dict(BASE, **case.get("seed", {}))
    seed["antennalist"] = str(CONFIGS / seed["antennalist"])
    seed.update(graphics="none", overwrite=True)
    parity.copy_inputs(".", str(root), [{"params": seed}])
    seed = parity.absolute(seed, str(root))
    final = dict(seed, **case["changes"])
    with directory(root):
        assert simobserve(project="casa", **seed) is None
        source, noisy = stores(project, "ms")
        before = persisted(source)
        old_noise = persisted(noisy) if case.get("replaces_noise") else None
        assert simobserve(project="casa", **final) is None
        assert persisted(source) == before
        if old_noise is not None:
            assert persisted(noisy) != old_noise

    t = parity.tools()
    term = parity.noise_term(t, final, str(source), True)
    geometry = row_geometry(t["tb"], t["me"], t["qa"], str(source))
    np.savez(root / "sigma.npz", **tsys_sigmas(term, geometry, atmosphere))
    native_seed = parity.casars_params(t, seed)
    native_final = parity.casars_params(t, final)
    (root / "parameters.json").write_text(json.dumps([native_seed, native_final]))
    if case["name"] == "continue_manual":
        sparse_total_power(t["tb"], source, root / "sparse-total-power.ms")


def sparse_total_power(table, source, output):
    assert table.open(str(source))
    try:
        selected = table.selectrows(np.arange(1, table.nrows()))
        try:
            copied = selected.copy(str(output), deep=True, valuecopy=True)
            copied.close()
        finally:
            selected.close()
    finally:
        table.close()
    assert table.open(str(output), nomodify=False)
    try:
        assert table.putcol("UVW", np.zeros_like(table.getcol("UVW")))
    finally:
        table.close()


def continue_project(root, case):
    from casars import tasks

    seed, final = json.loads((root / "parameters.json").read_text())
    for fmt, suffix in (("msv2", "ms"), ("msv4", "ps.zarr")):
        workspace = root / fmt
        workspace.mkdir()
        folder = workspace / "casa"
        original = dict(seed, outformat=fmt, project="casa")
        continuation = dict(final, outformat=fmt, project="casa")
        if fmt == "msv4":
            original["thermalnoise"] = ""
        with directory(workspace):
            assert tasks.simobserve(**original) is None
            source, noisy = stores(folder, suffix)
            previous = persisted(source)
            if fmt == "msv4" and case.get("replaces_noise"):
                assert tasks.simobserve(**dict(continuation, tau0=seed.get("tau0", 0.1))) is None
            if case.get("replaces_noise"):
                assert noisy.is_dir()
                sentinel = noisy / ".previous-product"
                sentinel.write_text("existing")
            retained = folder / "retained.txt"
            retained.write_text("unrelated project bytes")
            result = tasks.run("simobserve", workspace=workspace, **continuation)
            assert result.successful and result.value is None, result
            products = [product for product in result.products if product.resource_kind.name == "MEASUREMENT_SET"]
            product, = products
            assert Path(product.path).resolve() == noisy and product.exists
            assert persisted(source) == previous
            assert retained.read_text() == "unrelated project bytes"
            assert not list(folder.glob("*.fullpol.*"))
            if case.get("replaces_noise"):
                assert not sentinel.exists()
            assert not list(folder.glob(".*simobserve*"))
        if fmt == "msv4":
            refuse_bad_continuation(root, source, noisy)
            absent = root / "sparse-total-power.ms"
            if absent.is_dir():
                refuse_sparse_total_power(root, absent, folder, continuation)


def refuse_sparse_total_power(root, sparse, original, parameters):
    from casars import tasks

    with TemporaryDirectory(dir=root) as scratch:
        workspace = Path(scratch)
        project = workspace / "casa"
        shutil.copytree(original, project)
        source, noisy = stores(project, "ps.zarr")
        shutil.rmtree(source)
        converted = tasks.msconvert(vis=str(sparse), outputvis=str(source), outformat="msv4")
        assert converted.successful
        for path in source.glob("*/VISIBILITY*/zarr.json"):
            attrs = json.loads(path.read_text())
            attrs["attributes"]["units"] = "Jy"
            path.write_text(json.dumps(attrs))
        (noisy / ".previous-product").write_text("existing")
        before = {path: persisted(path) for path in (source, noisy)}
        with directory(workspace):
            try:
                tasks.simobserve(**parameters)
            except tasks.TaskExecutionError as error:
                assert "requires an existing interferometric processing set" in str(error), error
            else:
                raise AssertionError("all-zero acquired UVW with one absent grid sample passed")
        assert {path: persisted(path) for path in (source, noisy)} == before
        assert not list(project.glob(".*simobserve*"))


def refuse_bad_continuation(root, source, noisy):
    from casars import tasks

    _, final = json.loads((root / "parameters.json").read_text())
    output = persisted(noisy)
    cooked = source.parent.parent
    metadata = next(source.glob("*/VISIBILITY/zarr.json"))
    original = metadata.read_bytes()
    try:
        attrs = json.loads(original)
        attrs["attributes"]["units"] = "mJy"
        metadata.write_text(json.dumps(attrs))
        bad_source = persisted(source)
        with directory(cooked):
            try:
                tasks.simobserve(**final, project="casa", outformat="msv4")
            except tasks.TaskExecutionError as error:
                assert "requires Jy in data group" in str(error), error
            else:
                raise AssertionError("continuation accepted an unsupported stored unit")
        assert persisted(source) == bad_source
        assert persisted(noisy) == output
        assert not list(source.parent.glob(".*simobserve*"))
    finally:
        metadata.write_bytes(original)


def compare(root):
    from arcae.lib.arrow_tables import Table
    from xradio.measurement_set import open_processing_set
    from xradio.schema.check import check_datatree

    raw, noisy = stores(root / "casa", "ms")
    casa_source = raw
    reference = Table.from_filename(str(raw))
    baseline = reference.getcol("DATA")
    centers = reference.getcol("TIME")
    first = reference.getcol("ANTENNA1")
    second = reference.getcol("ANTENNA2")
    flags = reference.getcol("FLAG").astype(bool)
    usable = ~reference.getcol("FLAG_ROW").astype(bool)
    auto = first == second
    selected = Table.from_filename(str(noisy)).getcol("DATA") - baseline
    with np.load(root / "sigma.npz") as sigma:
        standard, _ = statistic(selected.transpose(0, 2, 1), sigma["casa"], usable, auto)
        raw, noisy = stores(root / "msv2" / "casa", "ms")
        native, result = (Table.from_filename(str(path)) for path in (raw, noisy))
        for column in ("FLAG", "FLAG_ROW", "WEIGHT", "SIGMA", "UVW", "TIME", "EXPOSURE", "INTERVAL"):
            np.testing.assert_array_equal(native.getcol(column), result.getcol(column), err_msg=column)
        np.testing.assert_allclose(native.getcol("TIME"), centers, atol=2e-6, rtol=0)
        np.testing.assert_array_equal(native.getcol("ANTENNA1"), first)
        np.testing.assert_array_equal(native.getcol("ANTENNA2"), second)
        np.testing.assert_array_equal(native.getcol("FLAG"), flags)
        msv2 = (result.getcol("DATA") - native.getcol("DATA")).transpose(0, 2, 1)
        raw, noisy = stores(root / "msv4" / "casa", "ps.zarr")
        clean, result = (open_processing_set(str(path)) for path in (raw, noisy))
        assert not (issues := check_datatree(result)), issues
        assert clean.children.keys() == result.children.keys()
        immutable = lambda path: {file: data for file, data in persisted(path).items()
                                  if file.name == "zarr.json" or "VISIBILITY" not in file.parts}
        assert immutable(raw) == immutable(noisy)
        antenna = Table.from_filename(f"{casa_source}::ANTENNA")
        labels = [f"{name}_{pad}" for name, pad in zip(antenna.getcol("NAME"), antenna.getcol("STATION"), strict=True)]
        pair = [(labels[a], labels[b]) for a, b in zip(first, second, strict=True)]
        covered = np.zeros(len(centers), dtype=bool)
        msv4 = np.empty_like(msv2)
        for name, node in result.children.items():
            data, before = node.ds.load(), clean[name].ds.load()
            assert data.VISIBILITY.attrs["units"] == "Jy"
            axis = data.time.values + 40587 * 86400
            rows = np.flatnonzero((centers >= axis[0] - 2e-6) & (centers <= axis[-1] + 2e-6))
            assert not covered[rows].any()
            at_time = np.searchsorted(axis, centers[rows] - 2e-6)
            np.testing.assert_allclose(axis[at_time], centers[rows], atol=2e-6, rtol=0)
            indices = {p: i for i, p in enumerate(zip(data.baseline_antenna1_name.values,
                       data.baseline_antenna2_name.values, strict=True))}
            at = (at_time, [indices[pair[row]] for row in rows])
            assert len(rows) == data.sizes["time"] * data.sizes["baseline_id"]
            np.testing.assert_array_equal(data.FLAG.values[at], flags[rows] | ~usable[rows, None, None])
            msv4[rows] = (data.VISIBILITY.values[at] - before.VISIBILITY.values[at]).transpose(0, 2, 1)
            covered[rows] = True
        assert covered.all()
        for format, values in (("MSv2", msv2), ("MSv4", msv4)):
            draws, classes = statistic(values, sigma["casa-rs"], usable, auto)
            ks, probability = ks_two_sample(standard, draws)
            assert not (failures := ks_failures(ks, probability)), failures
            print(format, int(usable.sum()), "unflagged rows", "KS p", probability, classes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("reference", "continue", "compare"))
    parser.add_argument("root", type=Path)
    parser.add_argument("--case", choices=("continue_manual", "continue_atmosphere"),
                        default="continue_manual")
    parser.add_argument("--atmosphere", type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    case = next(case for case in CASES if case["name"] == args.case)
    if args.operation == "reference":
        reference(root, case, str(args.atmosphere.resolve()) if args.atmosphere else None)
    elif args.operation == "continue":
        continue_project(root, case)
    else:
        compare(root)
