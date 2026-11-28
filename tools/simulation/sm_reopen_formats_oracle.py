#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check fixed-field component prediction in existing MSv2 and MSv4 stores.

Use CASA 6.7.6.14 for `reference ROOT`, the installed casa-rs wheel for
`predict ROOT`, and XRADIO with arcae for `compare ROOT`. Use a fresh ROOT.
"""

import argparse
import json
from pathlib import Path
import shutil

import numpy as np

PROFILES = ("base", "full")
MODES = ("replace", "increment")
GROUP_COLUMNS = {"base": "DATA", "corrected": "CORRECTED_DATA", "model": "MODEL_DATA"}


def reference(root):
    from casatasks import version_string
    from casatools import componentlist, simulator, table
    from sm_selection_oracle import CENTRE, initialize, observed

    assert version_string() == "6.7.6.14"
    root.mkdir()
    contents = componentlist()
    assert contents.addcomponent(dir=f"J2000 {CENTRE[0]}rad {CENTRE[1]}rad", flux=0.25, freq="230GHz")
    contents.rename(str(root / "point.cl"))
    contents.done()

    raw = root / "all-acquisitions.ms"
    full = root / "source-full.ms"
    base = root / "source-base.ms"
    assert observed(raw).close()
    initialize(raw)
    tab = table()
    tab.open(str(raw / "ANTENNA"), nomodify=False)
    try:
        # The helper's default names repeat across physically separate
        # stations. Give every unchanged position its own XRADIO identity.
        for column, prefix in (("NAME", "DA"), ("STATION", "A")):
            tab.putcol(column, np.asarray([f"{prefix}{index:02d}" for index in range(tab.nrows())]))
    finally:
        tab.close()

    tab.open(str(raw), nomodify=False)
    try:
        # The component model is in Jy; make the physical unit explicit in
        # each persisted group before converting the independent fixture.
        for column in GROUP_COLUMNS.values():
            tab.putcolkeyword(column, "QuantumUnits", np.asarray(["Jy"]))
        selected = np.flatnonzero((tab.getcol("FIELD_ID") == 1) & (tab.getcol("DATA_DESC_ID") == 1))
        assert len(selected) == 72
        first, second = int(selected[0]), int(selected[1])
        # Component prediction acts on a row flag and on sample flags even
        # though CASA's image predictor would mask their samples.
        tab.putcell("FLAG_ROW", first, True)
        flags = tab.getcell("FLAG", second)
        flags.flat[1] = True
        tab.putcell("FLAG", second, flags)
        # An absent acquisition must stay absent in the selected MSv4 grid.
        kept = np.delete(np.arange(tab.nrows()), selected[2])
        selection = tab.selectrows(kept)
        reopened = selection.copy(str(full), deep=True, valuecopy=True)
        reopened.close()
        selection.close()
    finally:
        tab.close()

    shutil.copytree(full, base)
    tab.open(str(base), nomodify=False)
    tab.removecols(["MODEL_DATA", "CORRECTED_DATA"])
    tab.close()
    for profile in PROFILES:
        for mode in MODES:
            out = root / f"casa-{profile}-{mode}.ms"
            shutil.copytree(root / f"source-{profile}.ms", out)
            patch(simulator(), out, root / "point.cl", mode)


def prepare_prediction(sim, path, components, mode):
    assert sim.openfromms(str(path))
    assert sim.setdata(fieldid=[1], spwid=[1])
    assert sim.predict(complist=str(components), incremental=mode == "increment")


def patch(sim, path, components, mode):
    prepare_prediction(sim, path, components, mode)
    assert sim.close()


def predict(root, workers):
    from casars import tasks
    from casars.tools import simulator

    for profile in PROFILES:
        v2 = root / f"source-{profile}.ms"
        v4 = root / f"source-{profile}.ps.zarr"
        # Conversion only makes the input fixture. CASA's unchanged product
        # provides the independent visibility and metadata reference.
        result = tasks.msconvert(vis=str(v2), outputvis=str(v4), outformat="msv4")
        assert result.successful
        # The converter's MSv2 catalogue does not carry visibility units.
        # Annotate the known Jy fixture explicitly before independent prediction.
        for path in v4.glob("*/VISIBILITY*/zarr.json"):
            metadata = json.loads(path.read_text())
            metadata["attributes"]["units"] = "Jy"
            path.write_text(json.dumps(metadata))
        for mode in MODES:
            for source, suffix in ((v2, "ms"), (v4, "ps.zarr")):
                out = root / f"native-{profile}-{mode}.{suffix}"
                shutil.copytree(source, out)
                patch(simulator(backend="cpu", workers=workers), out, root / "point.cl", mode)
    if workers == 1:
        protect_replaced_store(root)
        protect_changed_geometry(root)
        refuse_mismatched_units(root)
        predict_a_wide_integration(root)


def persisted(path):
    return {file.relative_to(path): file.read_bytes() for file in path.rglob("*")
            if file.is_file() and file.name != "table.lock"}


def unchanged_refusal(sim, destination, error_class, diagnostic):
    before = persisted(destination)
    try:
        sim.close()
    except error_class as error:
        assert diagnostic in str(error), error
    else:
        raise AssertionError(f"prediction accepted {destination.name}")
    assert persisted(destination) == before


def protect_replaced_store(root):
    from casars.tools import simulator

    for suffix in ("ms", "ps.zarr"):
        source = root / f"source-full.{suffix}"
        destination = root / f"replace.{suffix}"
        shutil.copytree(source, destination)
        sim = simulator(backend="cpu", workers=1)
        assert sim.openfromms(str(destination))
        assert sim.setdata(fieldid=[1], spwid=[1])
        assert sim.predict(complist=str(root / "point.cl"), incremental=False)
        destination.rename(root / f"original.{suffix}")
        shutil.copytree(source, destination)

        unchanged_refusal(sim, destination, RuntimeError, "changed since the stored scans were read")


def protect_changed_geometry(root):
    from casars.tools import simulator, table

    destination = root / "changed-geometry.ms"
    shutil.copytree(root / "source-full.ms", destination)
    sim = simulator(backend="cpu", workers=1)
    prepare_prediction(sim, destination, root / "point.cl", "replace")
    tab = table()
    assert tab.open(str(destination / "DATA_DESCRIPTION"), nomodify=False)
    assert tab.getcol("SPECTRAL_WINDOW_ID").tolist() == [0, 1]
    assert tab.putcell("SPECTRAL_WINDOW_ID", 0, 1)
    assert tab.putcell("SPECTRAL_WINDOW_ID", 1, 0)
    assert tab.close()
    unchanged_refusal(sim, destination, RuntimeError, "changed since the stored prediction geometry was read")


def refuse_mismatched_units(root):
    from casars.tools import simulator

    cases = (("VISIBILITY", "mJy"), ("VISIBILITY_CORRECTED", "mJy"), ("VISIBILITY", "unkown"))
    for variable, units in cases:
        for mode in MODES:
            destination = root / f"{units}-{variable}-{mode}.ps.zarr"
            shutil.copytree(root / "source-full.ps.zarr", destination)
            attributes = list(destination.glob(f"*/{variable}/zarr.json"))
            assert attributes
            for path in attributes:
                meta = json.loads(path.read_text())
                assert meta["attributes"]["units"] == "Jy"
                meta["attributes"]["units"] = units
                path.write_text(json.dumps(meta))
            read_only = simulator(backend="cpu", workers=1)
            before = persisted(destination)
            assert read_only.openfromms(str(destination))
            assert read_only.close()
            assert persisted(destination) == before
            sim = simulator(backend="cpu", workers=1)
            prepare_prediction(sim, destination, root / "point.cl", mode)
            unchanged_refusal(sim, destination, NotImplementedError, "requires Jy in data group")


def predict_a_wide_integration(root):
    from casars.tools import measures, simulator
    from sm_selection_oracle import CENTRE

    store = root / "wide.ps.zarr"
    me = measures()
    sim = simulator(backend="cpu", workers=1, memory_budget=1024 << 20)
    assert sim.open(str(store), outformat="msv4")
    origin = (-1601185.0, -5041977.0, 3554875.0)
    xyz = [[coordinate + step * index for index in range(26)]
           for coordinate, step in zip(origin, (20.0, -6.0, 12.0), strict=True)]
    assert sim.setconfig(telescopename="ALMA", x=xyz[0], y=xyz[1], z=xyz[2],
                         dishdiameter=[12.0], offset=[0.0], mount=["alt-az"],
                         antname=[f"DA{index}" for index in range(26)],
                         padname=[f"PAD{index}" for index in range(26)],
                         coordsystem="global", referencelocation=me.observatory("ALMA"))
    assert sim.setspwindow(spwname="wide", freq="230GHz", deltafreq="15MHz", freqresolution="15MHz",
                           refcode="TOPO", nchannels=2048, stokes="XX XY YX YY")
    assert sim.setfeed(mode="perfect X Y")
    assert sim.settimes(integrationtime="10s", usehourangle=False,
                        referencetime=me.epoch("UTC", "2024/06/01/00:00:00"))
    assert sim.setfield(sourcename="target", sourcedirection=me.direction(
        "J2000", f"{CENTRE[0]}rad", f"{CENTRE[1]}rad"))
    assert sim.setauto(autocorrwt=1.0)
    assert sim.observe(sourcename="target", spwname="wide", starttime="0s", stoptime="10s")
    assert sim.close()

    for budget in (160 << 20, 1024 << 20):
        sim = simulator(backend="cpu", workers=1, memory_budget=budget)
        assert sim.openfromms(str(store))
        assert sim.predict(complist=str(root / "point.cl"), incremental=False)
        if budget == 160 << 20:
            unchanged_refusal(sim, store, RuntimeError, "resource policy")
        else:
            assert sim.close()


def check_wide_integration(path):
    from xradio.measurement_set import open_processing_set
    from xradio.schema.check import check_datatree

    processing_set = open_processing_set(str(path))
    assert not (errors := check_datatree(processing_set)), errors
    dataset, = (node.ds for node in processing_set.children.values())
    assert dataset.VISIBILITY.attrs["units"] == "Jy"
    values = dataset.VISIBILITY.values
    assert values.shape == (1, 351, 2048, 4)
    # CASA's simulator puts the full Stokes I of this unpolarized point
    # in each parallel hand and zero in the cross hands.
    expected = np.broadcast_to(np.array([0.25, 0.0, 0.0, 0.25]), values.shape)
    np.testing.assert_allclose(values, expected, atol=1e-6, rtol=1e-6)


def check_values(actual, previous, expected, selected):
    np.testing.assert_array_equal(actual[~selected], previous[~selected])
    if selected.any():
        assert np.any(actual[selected] != previous[selected])
        error = np.linalg.norm(actual[selected] - expected[selected]) / np.linalg.norm(expected[selected])
        assert error < 1e-3, error


def compare_msv2(original, native, casa, groups):
    selected = (casa.getcol("FIELD_ID") == 1) & (casa.getcol("DATA_DESC_ID") == 1)
    assert len(selected) == 287 and selected.sum() == 71
    assert original.getcol("FLAG_ROW")[selected].sum() == 1
    assert original.getcol("FLAG")[selected].sum() == 1
    scratch = {"MODEL_DATA", "CORRECTED_DATA"}
    assert scratch <= set(casa.columns())
    assert set(original.columns()) == set(native.columns())
    for group in groups:
        column = GROUP_COLUMNS[group]
        check_values(native.getcol(column), original.getcol(column), casa.getcol(column), selected)
    for column in ("FLAG", "FLAG_ROW", "WEIGHT", "SIGMA", "UVW", "TIME", "TIME_CENTROID",
                   "ANTENNA1", "ANTENNA2", "FIELD_ID", "DATA_DESC_ID", "SCAN_NUMBER"):
        np.testing.assert_array_equal(native.getcol(column), original.getcol(column), err_msg=column)


def compare_msv4(raw, original, native, casa, groups):
    from arcae.lib.arrow_tables import Table
    from xradio.measurement_set import open_processing_set
    from xradio.schema.check import check_datatree

    antenna = Table.from_filename(f"{raw}::ANTENNA")
    window = Table.from_filename(f"{raw}::SPECTRAL_WINDOW")
    field = Table.from_filename(f"{raw}::FIELD")
    desc = Table.from_filename(f"{raw}::DATA_DESCRIPTION").getcol("SPECTRAL_WINDOW_ID")
    labels = np.asarray([f"{name}_{pad}" for name, pad in
                         zip(antenna.getcol("NAME"), antenna.getcol("STATION"), strict=True)])
    windows = np.asarray([f"{name}_{i}" for i, name in enumerate(window.getcol("NAME"))])
    fields = np.asarray([f"{name}_{i}" for i, name in enumerate(field.getcol("NAME"))])
    a1, a2 = casa.getcol("ANTENNA1"), casa.getcol("ANTENNA2")
    times = casa.getcol("TIME")
    fields_casa = casa.getcol("FIELD_ID")
    windows_casa = desc[casa.getcol("DATA_DESC_ID")]

    result = open_processing_set(str(native))
    source = open_processing_set(str(original))
    assert not (issues := check_datatree(result)), issues
    assert result.children.keys() == source.children.keys()
    row_count, selected_count = 0, 0
    for name, tree in result.children.items():
        ds = tree.ds.load()
        prior = source[name].ds.load()
        definition = ds.attrs["data_groups"]
        assert definition == prior.attrs["data_groups"] and set(definition) == groups
        data = {group: entry["correlated_data"] for group, entry in definition.items()}
        window_id, = np.flatnonzero(windows == ds.frequency.attrs["spectral_window_name"])
        rows = np.flatnonzero(windows_casa == window_id)
        local_times = np.unique(times[rows])
        time_index = np.searchsorted(local_times, times[rows])
        np.testing.assert_allclose(ds.time, local_times - 40587 * 86400, atol=1e-6, rtol=0)
        pairs = {pair: index for index, pair in enumerate(zip(ds.baseline_antenna1_name.values,
                    ds.baseline_antenna2_name.values, strict=True))}
        baseline = [pairs[labels[a1[row]], labels[a2[row]]] for row in rows]
        np.testing.assert_array_equal(ds.field_name.values[time_index], fields[fields_casa[rows]])
        at = (time_index, baseline)
        present = np.zeros((ds.sizes["time"], ds.sizes["baseline_id"]), dtype=bool)
        present[at] = True
        selected = (window_id == 1) & (fields_casa[rows] == 1)
        row_count += len(rows)
        selected_count += selected.sum()
        for group, name in data.items():
            np.testing.assert_array_equal(ds[name].values[~present], prior[name].values[~present])
            check_values(ds[name].values[at], prior[name].values[at],
                         casa.getcol(GROUP_COLUMNS[group])[rows], selected)
    assert (row_count, selected_count) == (287, 71)

    def immutable_bytes(path):
        return {file.relative_to(path): file.read_bytes() for file in path.rglob("*")
                if file.is_file() and (file.name == "zarr.json"
                    or not any(part.startswith("VISIBILITY") for part in file.relative_to(path).parts))}

    assert immutable_bytes(native) == immutable_bytes(original)


def compare(root):
    from arcae.lib.arrow_tables import Table

    if (wide := root / "wide.ps.zarr").is_dir():
        check_wide_integration(wide)
    for profile in PROFILES:
        raw = root / f"source-{profile}.ms"
        original = Table.from_filename(str(raw))
        groups = {"base"} if profile == "base" else set(GROUP_COLUMNS)
        for mode in MODES:
            casa = Table.from_filename(str(root / f"casa-{profile}-{mode}.ms"))
            native = root / f"native-{profile}-{mode}"
            compare_msv2(original, Table.from_filename(str(native.with_suffix(".ms"))), casa, groups)
            compare_msv4(raw, root / f"source-{profile}.ps.zarr", native.with_suffix(".ps.zarr"), casa, groups)
            print(profile, mode, "71 selected, 216 unchanged and one MSv4 grid hole preserved")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("reference", "predict", "compare"))
    parser.add_argument("root", type=Path)
    parser.add_argument("--workers", type=int, default=1)
    args = parser.parse_args()
    if args.stage == "predict":
        predict(args.root.resolve(), args.workers)
    else:
        (reference if args.stage == "reference" else compare)(args.root.resolve())
