#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record CASA 6.7.6.14 sky subtraction, exposure weights and a mapped Tsys chain."""

import argparse
from contextlib import chdir
import json
from pathlib import Path
import tarfile
import tempfile

import casatasks as casa
import numpy as np

from applycal_oracle import copy_ms
from calibration_smoothcal_oracle import opened
from record_polcal_regression import omit_lock
from record_sdbaseline_regression import install_linear_polarization
from sdcal_apply_oracle import attach_mapped_tsys, inspect_outputs, make_on_off
from sdcal_edges_oracle import compare_implementation, raster_map, reference_sdcal, regular_map


def solution(path):
    with opened(path) as table:
        return {name: table.getcol(name) for name in (
            "TIME", "INTERVAL", "ANTENNA1", "ANTENNA2", "FIELD_ID", "SPECTRAL_WINDOW_ID",
            "SCAN_NUMBER", "FPARAM", "FLAG", "SNR", "PARAMERR",
        )}


def record_case(root, archive, name, vis, kind, interpolation):
    output = root / name / vis.name
    output.parent.mkdir()
    copy_ms(vis, output)
    sky = root / f"{name}-sky.cal"
    assert casa.sdcal(str(output), "ps", outfile=str(sky)) is None
    result = {f"sky_{key}": value for key, value in solution(sky).items()}
    terms = [str(sky)]
    mapping = {}
    if kind == "mapped":
        tsys = root / f"{name}-tsys.cal"
        gain = root / f"{name}-jyk.cal"
        factors = root / "jyk-factors.csv"
        with opened(vis / "ANTENNA") as antennas:
            antenna = antennas.getcell("NAME", 0)
        factors.write_text(f"MS,Antenna,SPW,Pol,Factor\n{vis.name},{antenna},0,I,4\n")
        archive.add(factors, arcname=factors.name)
        assert casa.sdcal(str(output), "tsys", outfile=str(tsys)) is None
        assert casa.gencal(str(output), str(gain), "jyperk", str(factors)) is None
        result.update({f"tsys_{key}": value for key, value in solution(tsys).items()})
        terms = [str(tsys), str(gain), *terms]
        mapping = {1: [0]}
    assert casa.sdcal(str(output), "apply", applytable=terms, spwmap=mapping,
                      interp=interpolation) is None
    if kind != "mapped":
        inspect_outputs(output, sky, interpolation, kind)
    with opened(output) as table:
        for name_ in ("CORRECTED_DATA", "FLAG", "FLAG_ROW", "WEIGHT", "SIGMA"):
            result[name_] = table.getcol(name_)
    result["metadata"] = json.dumps({"vis": vis.name, "kind": kind, "interp": interpolation})
    archive_path = root / f"{name}.npz"
    np.savez(archive_path, **result)
    archive.add(archive_path, arcname=archive_path.name)


def record_maps(root, archive):
    maps = root / "maps"
    maps.mkdir()
    with chdir(maps):
        regular = regular_map(maps)
        raster = raster_map(regular, maps / "raster.ms")
        install_linear_polarization(maps, (regular, raster))
        for vis in (regular, raster):
            archive.add(vis, arcname=f"maps/{vis.name}", filter=omit_lock)
        for name, mode, vis, options, fraction in (
            ("map-edges", "otf", regular, {"fraction": "15%"}, None),
            ("raster-count", "otfraster", raster, {"noff": 2}, None),
            ("raster-fraction", "otfraster", raster, {"fraction": "32%"}, .32),
        ):
            product = compare_implementation(
                maps, {"casa": reference_sdcal}, vis, mode, name, options,
                raster_count=fraction,
            )["casa"]
            result = {f"sky_{key}": value for key, value in solution(product).items()}
            with opened(product) as table:
                result["weights"] = table.getcol("WEIGHT")
                result["type"] = table.getkeyword("VisCal")
            result["metadata"] = json.dumps({
                "vis": f"maps/{vis.name}", "mode": mode, "options": options,
            })
            outcome = maps / f"{name}.npz"
            np.savez(outcome, **result)
            archive.add(outcome, arcname=outcome.name)


def record(root, archive):
    inputs = make_on_off(root)
    mapped = root / "mapped-apply.ms"
    copy_ms(inputs["data"], mapped)
    attach_mapped_tsys(root, mapped)
    inputs["mapped"] = mapped
    install_linear_polarization(root, inputs.values())
    for source in inputs.values():
        archive.add(source, arcname=source.name, filter=omit_lock)
    for kind in ("data", "float"):
        for interpolation in ("nearest", "linear"):
            record_case(root, archive, f"{kind}-{interpolation}", inputs[kind], kind, interpolation)
    record_case(root, archive, "mapped-linear", mapped, "mapped", "linear")
    record_maps(root, archive)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if casa.version_string() != "6.7.6.14":
        raise RuntimeError("record this fixture with CASA 6.7.6.14")
    output = args.output.resolve()
    with tempfile.TemporaryDirectory(dir=output.parent) as work:
        with chdir(work), tarfile.open(output, "w:xz") as archive:
            record(Path(work), archive)


if __name__ == "__main__":
    main()
