#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check installed simulator thermal corruption through MSv2 and MSv4.

Use the sparse CASA/XRADIO fixture from sm_reopen_formats_oracle.py. Run
`reference` with CASA 6.7.6.14, `corrupt` with the installed wheel, and
`compare` with arcae and XRADIO. Run separate `corrupt` roots for each
worker count or wheel under comparison. Pass the reference directory to
`corrupt --reference` to include the varying-exposure profile.
"""

import argparse
import json
from pathlib import Path
import shutil

import numpy as np

from compare_sm_ms import ks_failures, ks_two_sample, noise_classes, row_geometry, tsys_sigmas
from sm_reopen_formats_oracle import GROUP_COLUMNS, persisted, unchanged_refusal

TERMS = {
    "simplenoise": {"simplenoise": "0.1Jy"},
    "tsys-manual": {"tau": 0.065, "tatmos": 20.0, "tground": 275.0, "senscoeff": -1.0},
    "tsys-atm": {"pwv": "0.8mm", "tground": 269.0, "senscoeff": -1.0},
}
CONTROLS = (("simplenoise", "base", False), ("tsys-manual", "full", False),
            ("tsys-manual", "full", True), ("tsys-atm", "full", False))


def noise(sm, path, mode, selected):
    assert sm.openfromms(str(path))
    if selected:
        assert sm.setdata(fieldid=[1], spwid=[1])
    assert sm.setseed(617)
    assert sm.setnoise(mode=mode, **TERMS[mode])
    assert sm.corrupt()


def reference(source, out, atmosphere):
    from casatasks import version_string
    from casatools import measures, quanta, simulator, table

    assert version_string() == "6.7.6.14"
    out.mkdir()
    raw = source / "source-full.ms"
    geometry = row_geometry(table(), measures(), quanta(), str(raw))
    for mode, profile, selected in CONTROLS:
        if selected:
            continue
        product = out / f"{mode}.ms"
        shutil.copytree(source / f"source-{profile}.ms", product)
        sm = simulator()
        noise(sm, product, mode, selected)
        assert sm.close()
        term = dict(TERMS[mode], mode=mode)
        if mode == "tsys-atm":
            term["pwv"] = float(term["pwv"].removesuffix("mm"))
        sigma = ({"casa": 0.1, "casa-rs": 0.1} if mode == "simplenoise"
                 else tsys_sigmas(term, geometry, str(atmosphere)))
        np.savez(out / f"{mode}.npz", **sigma)

    variable = out / "variable-exposure.ms"
    shutil.copytree(raw, variable)
    tool = table()
    assert tool.open(str(variable), nomodify=False)
    try:
        exposures = tool.getcol("EXPOSURE")
        assert tool.putcol("EXPOSURE", exposures * np.linspace(0.45, 2.2, len(exposures)))
    finally:
        assert tool.close()


def stem(mode, profile, selected):
    return f"{mode}-{profile}-{'selected' if selected else 'default'}"


def corrupt(source, out, workers, formats, reference=None):
    from casars.tools import simulator

    out.mkdir()
    for mode, profile, selected in CONTROLS:
        for suffix in formats:
            target = out / f"{stem(mode, profile, selected)}.{suffix}"
            shutil.copytree(source / f"source-{profile}.{suffix}", target)
            sm = simulator(backend="cpu", workers=workers, memory_budget=512 << 20)
            noise(sm, target, mode, selected)
            assert sm.close()
    if "ps.zarr" not in formats:
        return
    mixed_noise_modes(source, out, workers)
    if reference:
        variable_exposure(reference, out, workers)
    for missing in ("jy", "exposure", "query"):
        target = out / f"refusal-{missing}.ps.zarr"
        shutil.copytree(source / "source-full.ps.zarr", target)
        if missing == "jy":
            for file in target.glob("*/VISIBILITY_CORRECTED/zarr.json"):
                attrs = json.loads(file.read_text())
                attrs["attributes"]["units"] = "mJy"
                file.write_text(json.dumps(attrs))
        elif missing == "exposure":
            arrays = list(target.glob("*/EFFECTIVE_INTEGRATION_TIME"))
            assert arrays
            for array in arrays:
                shutil.rmtree(array)
        sm = simulator(backend="cpu", workers=workers, memory_budget=512 << 20)
        if missing == "query":
            assert sm.openfromms(str(target))
            before = persisted(target)
            try:
                sm.setdata(msselect="ANTENNA1 != ANTENNA2")
            except NotImplementedError as error:
                assert "does not yet support a simulator TaQL selection" in str(error)
            else:
                raise AssertionError("MSv4 accepted a simulator TaQL expression")
            assert sm.close()
            assert persisted(target) == before
            continue
        noise(sm, target, "tsys-manual", False)
        diagnostic = {"jy": "requires Jy in data group", "exposure": "requires EFFECTIVE_INTEGRATION_TIME"}
        unchanged_refusal(sm, target, NotImplementedError, diagnostic[missing])


def mixed_noise_modes(source, out, workers):
    from casars.tools import simulator

    combined, split = [out / f"{mode}-phases.ps.zarr" for mode in ("combined", "split")]
    shutil.copytree(source / "source-full.ps.zarr", combined)
    exposures = list(combined.glob("*/EFFECTIVE_INTEGRATION_TIME"))
    for path in exposures:
        coordinate = json.loads((path.parent / "frequency/zarr.json").read_text())
        if coordinate["attributes"]["spectral_window_name"].endswith("_0"):
            shutil.rmtree(path)
    assert 0 < len(list(combined.glob("*/EFFECTIVE_INTEGRATION_TIME"))) < len(exposures)
    shutil.copytree(combined, split)

    def opened(path):
        sm = simulator(backend="cpu", workers=workers, memory_budget=512 << 20)
        assert sm.openfromms(str(path))
        return sm

    def apply(sm, window, mode):
        assert sm.setdata(spwid=[window])
        assert sm.setseed(617)
        assert sm.setnoise(mode=mode, **TERMS[mode])
        assert sm.corrupt()

    both = opened(combined)
    for window, mode in enumerate(("simplenoise", "tsys-manual")):
        separate = opened(split)
        apply(separate, window, mode)
        assert separate.close()
        assert both.reset()
        apply(both, window, mode)
    assert both.close()
    assert persisted(combined) == persisted(split)


def variable_exposure(reference, out, workers):
    from casars import tasks
    from casars.tools import simulator

    source = out / "variable-exposure-source.ps.zarr"
    result = tasks.msconvert(vis=str(reference / "variable-exposure.ms"),
                             outputvis=str(source), outformat="msv4")
    assert result.successful
    for path in source.glob("*/VISIBILITY*/zarr.json"):
        attrs = json.loads(path.read_text())
        attrs["attributes"]["units"] = "Jy"
        path.write_text(json.dumps(attrs))
    target = out / "variable-exposure.ps.zarr"
    shutil.copytree(source, target)
    sm = simulator(backend="cpu", workers=workers, memory_budget=512 << 20)
    noise(sm, target, "tsys-atm", False)
    assert sm.close()


def statistic(noise, sigma, usable, auto):
    normalized = (noise / sigma)[usable]
    classes, failures = noise_classes(normalized, auto[usable], 1.0)
    assert not failures, failures
    cross = normalized[~auto[usable]].ravel()
    return np.concatenate([cross.real, cross.imag]), classes


def verify_values(values, baseline, chosen):
    np.testing.assert_array_equal(values[~chosen], baseline[~chosen])
    assert np.isfinite(values[chosen]).all()
    assert np.all(np.any(values[chosen] != baseline[chosen], axis=(1, 2)))


def packed_v4_rows(raw, original, output, chosen):
    from arcae.lib.arrow_tables import Table
    from xradio.measurement_set import open_processing_set
    from xradio.schema.check import check_datatree

    antennas = Table.from_filename(f"{raw}::ANTENNA")
    windows = Table.from_filename(f"{raw}::SPECTRAL_WINDOW")
    fields = Table.from_filename(f"{raw}::FIELD")
    desc = Table.from_filename(f"{raw}::DATA_DESCRIPTION").getcol("SPECTRAL_WINDOW_ID")
    labels = np.asarray([f"{name}_{pad}" for name, pad in
                         zip(antennas.getcol("NAME"), antennas.getcol("STATION"), strict=True)])
    windows = [f"{name}_{i}" for i, name in enumerate(windows.getcol("NAME"))]
    fields = np.asarray([f"{name}_{i}" for i, name in enumerate(fields.getcol("NAME"))])
    table = Table.from_filename(str(raw))
    a1, a2 = table.getcol("ANTENNA1"), table.getcol("ANTENNA2")
    time = table.getcol("TIME")
    window = desc[table.getcol("DATA_DESC_ID")]
    source, updated = (open_processing_set(str(path)) for path in (original, output))
    assert not (issues := check_datatree(updated)), issues
    assert source.children.keys() == updated.children.keys()
    allowed = set()
    values = np.empty_like(table.getcol("DATA").transpose(0, 2, 1))
    bound = np.zeros(len(time), dtype=bool)
    for name, node in updated.children.items():
        current, before = node.ds.load(), source[name].ds.load()
        definitions = current.attrs["data_groups"]
        assert definitions == before.attrs["data_groups"]
        groups = {group: entry["correlated_data"] for group, entry in definitions.items()}
        window_id = windows.index(current.frequency.attrs["spectral_window_name"])
        rows = np.flatnonzero(window == window_id)
        local_time = np.unique(time[rows])
        np.testing.assert_allclose(current.time, local_time - 40587 * 86400, atol=1e-6, rtol=0)
        pairs = {pair: index for index, pair in enumerate(zip(current.baseline_antenna1_name.values,
                 current.baseline_antenna2_name.values, strict=True))}
        at = (np.searchsorted(local_time, time[rows]), [pairs[labels[a1[r]], labels[a2[r]]] for r in rows])
        np.testing.assert_array_equal(current.field_name.values[at[0]], fields[table.getcol("FIELD_ID")[rows]])
        bound[rows] = True
        active = np.zeros((current.sizes["time"], current.sizes["baseline_id"]), dtype=bool)
        active[at] = chosen[rows]
        for group, variable in groups.items():
            result, prior = current[variable].values, before[variable].values
            if group != "model":
                allowed.add((name, variable))
            np.testing.assert_array_equal(result[~active] if group != "model" else result,
                                          prior[~active] if group != "model" else prior)
            if group == "corrected":
                np.testing.assert_array_equal(result[active], current[groups["base"]].values[active])
        values[rows] = current[groups["base"]].values[at].transpose(0, 2, 1)
    assert bound.all()

    def immutable_bytes(path):
        return {file: data for file, data in persisted(path).items()
                if file.name == "zarr.json" or file.parts[:2] not in allowed}

    assert immutable_bytes(original) == immutable_bytes(output)
    return values


def compare(source, reference, out, other):
    from arcae.lib.arrow_tables import Table

    for mode, profile, selected in CONTROLS:
        raw = source / f"source-{profile}.ms"
        original = Table.from_filename(str(raw))
        flagged = original.getcol("FLAG_ROW").astype(bool)
        auto = original.getcol("ANTENNA1") == original.getcol("ANTENNA2")
        assert np.any(auto) and np.any(~auto) and flagged.sum() == 1
        chosen = ((original.getcol("FIELD_ID") == 1) & (original.getcol("DATA_DESC_ID") == 1)
                  if selected else np.ones(len(flagged), dtype=bool))
        assert int(chosen.sum()) == (71 if selected else 287)
        baseline = original.getcol("DATA").transpose(0, 2, 1)
        name = stem(mode, profile, selected)
        native = Table.from_filename(str(out / f"{name}.ms"))
        assert native.columns() == original.columns()
        metadata = ["FLAG", "FLAG_ROW", "WEIGHT", "SIGMA", "UVW", "TIME", "TIME_CENTROID",
                    "EXPOSURE", "INTERVAL", "ANTENNA1", "ANTENNA2", "FIELD_ID", "DATA_DESC_ID", "SCAN_NUMBER"]
        if profile == "full":
            metadata.append("MODEL_DATA")
        for column in metadata:
            np.testing.assert_array_equal(native.getcol(column), original.getcol(column), err_msg=column)
        actual = native.getcol("DATA").transpose(0, 2, 1)
        if profile == "full":
            corrected = native.getcol("CORRECTED_DATA")
            np.testing.assert_array_equal(corrected[chosen], native.getcol("DATA")[chosen])
            np.testing.assert_array_equal(corrected[~chosen], original.getcol("CORRECTED_DATA")[~chosen])
        processing_set = source / f"source-{profile}.ps.zarr"
        v4 = out / f"{name}.ps.zarr"
        sets = {"MSv2": actual, "MSv4": packed_v4_rows(raw, processing_set, v4, chosen)}
        casa = Table.from_filename(str(reference / f"{mode}.ms")).getcol("DATA").transpose(0, 2, 1)
        with np.load(reference / f"{mode}.npz") as sigma:
            usable = chosen & ~flagged
            casa_values, _ = statistic(casa - baseline, sigma["casa"], usable, auto)
            for format, values in sets.items():
                verify_values(values, baseline, chosen)
                normalized, classes = statistic(values - baseline, sigma["casa-rs"], usable, auto)
                ks, probability = ks_two_sample(casa_values, normalized)
                assert not (failures := ks_failures(ks, probability)), failures
                print(mode, format, chosen.sum(), "mutated rows", "KS p", probability, classes)
        if other:
            expected = Table.from_filename(str(other / f"{name}.ms"))
            for column in GROUP_COLUMNS.values():
                if column in native.columns():
                    np.testing.assert_array_equal(native.getcol(column), expected.getcol(column), err_msg=column)
            if (peer := other / f"{name}.ps.zarr").exists():
                assert persisted(peer) == persisted(v4)
    variable = out / "variable-exposure.ps.zarr"
    if variable.exists():
        normal_rows = Table.from_filename(str(source / "source-full.ms"))
        variable_rows = reference / "variable-exposure.ms"
        exposure = Table.from_filename(str(variable_rows)).getcol("EXPOSURE")
        normal = normal_rows.getcol("EXPOSURE")
        chosen = np.ones(len(normal), dtype=bool)
        base = normal_rows.getcol("DATA").transpose(0, 2, 1)
        regular = packed_v4_rows(source / "source-full.ms", source / "source-full.ps.zarr",
                                 out / "tsys-atm-full-default.ps.zarr", chosen)
        changed = packed_v4_rows(variable_rows, out / "variable-exposure-source.ps.zarr",
                                 variable, chosen)
        assert len(np.unique(exposure)) == len(normal)
        expected = (regular - base) * np.sqrt(normal / exposure)[:, None, None]
        np.testing.assert_allclose(changed - base, expected, rtol=1e-4, atol=1.4e-6)
        print("independent exposure scaling passed for", len(normal), "distinct acquisitions")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("reference", "corrupt", "compare"))
    parser.add_argument("source", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--reference", type=Path)
    parser.add_argument("--atmosphere", type=Path)
    parser.add_argument("--other", type=Path)
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--formats", nargs="+", default=("ms", "ps.zarr"))
    args = parser.parse_args()
    if args.operation == "reference":
        reference(args.source.resolve(), args.out.resolve(), args.atmosphere.resolve())
    elif args.operation == "corrupt":
        corrupt(args.source.resolve(), args.out.resolve(), args.workers, args.formats, args.reference)
    else:
        compare(args.source.resolve(), args.reference.resolve(), args.out.resolve(), args.other)
