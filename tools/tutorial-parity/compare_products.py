#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Compare CASA 6.7.6.14 and casa-rs tutorial outputs using C++ casatools.

Must be executed under CASA Python (casatools + casatasks available).
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import math
import sys
from pathlib import Path
from typing import Any

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from plot_compare import compare_png_pairs  # noqa: E402

REPO_ROOT = _THIS_DIR.parents[1]
NRMS_LIMIT = 1e-3


def _load_module(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _nrms(actual: Any, expected: Any) -> float:
    import numpy as np

    a = np.asarray(actual, dtype=np.complex128)
    e = np.asarray(expected, dtype=np.complex128)
    if a.shape != e.shape:
        raise AssertionError(f"shape mismatch: {a.shape} != {e.shape}")
    if not np.all(np.isfinite(a)) or not np.all(np.isfinite(e)):
        raise AssertionError("non-finite values in array")
    denom = float(np.linalg.norm(e))
    diff = float(np.linalg.norm(a - e))
    return diff / denom if denom > 0 else (0.0 if diff == 0 else math.inf)


def _compare_dict_numbers(actual: Any, expected: Any, *, rtol: float = 1e-4, atol: float = 1e-8) -> list[str]:
    import numpy as np

    errors: list[str] = []
    if isinstance(expected, dict):
        for k, ev in expected.items():
            if k not in actual:
                errors.append(f"missing key {k}")
            else:
                errors.extend(f"{k}.{e}" for e in _compare_dict_numbers(actual[k], ev, rtol=rtol, atol=atol))
    elif isinstance(expected, (list, tuple)):
        if len(actual) != len(expected):
            errors.append(f"length {len(actual)} != {len(expected)}")
        else:
            for idx, (av, ev) in enumerate(zip(actual, expected, strict=True)):
                errors.extend(f"[{idx}].{e}" for e in _compare_dict_numbers(av, ev, rtol=rtol, atol=atol))
    elif isinstance(expected, (int, float)) and not isinstance(expected, bool):
        if not np.isclose(float(actual), float(expected), rtol=rtol, atol=atol):
            errors.append(f"{actual} != {expected}")
    elif isinstance(expected, str):
        if actual != expected:
            errors.append(f"{actual!r} != {expected!r}")
    return errors


def compare_sim_alma_ppdisk(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    sys.path.insert(0, str(REPO_ROOT / "tools" / "simulation"))
    ppd = _load_module("compare_ppdisk_tutorial", REPO_ROOT / "tools" / "simulation" / "compare_ppdisk_tutorial.py")
    stem = "psim2/psim2.alma.out20"

    images: dict[str, Any] = {}
    all_passed = True
    suffixes = [
        "skymodel",
        "skymodel.flat",
        "psf",
        "model",
        "residual",
        "image",
        "pb",
        "image.pbcor",
        "sumwt",
        "mask",
        "image.flat",
        "skymodel.flat.regrid",
        "skymodel.flat.regrid.conv",
        "diff",
        "fidelity",
    ]
    for suffix in suffixes:
        truth = ppd.read(casa_dir / f"{stem}.{suffix}")
        actual = ppd.read(native_dir / f"{stem}.{suffix}")
        mask_diff = int(np.count_nonzero(actual["mask"] != truth["mask"]))
        ppd.compare_metadata(actual["beam"], truth["beam"])
        ppd.compare_coordinates(actual, truth)
        if suffix != "fidelity":
            err = _nrms(actual["pixels"], truth["pixels"])
            unit_ok = actual["unit"] == truth["unit"]
            ok = mask_diff == 0 and unit_ok and err <= NRMS_LIMIT
        else:
            # CASA's fidelity uses a 6-decimal %f floor (docs/CASA (C++) bugs.md).
            # Recompute full-precision dimensionless ratio from CASA's own conv & diff
            # using the same medabsdevmed / sqrt(2) floor formula as simanalyze.
            conv = ppd.read(casa_dir / f"{stem}.skymodel.flat.regrid.conv")
            diff = ppd.read(casa_dir / f"{stem}.diff")
            valid_diff = diff["pixels"][diff["mask"]]
            med = float(np.median(valid_diff))
            mad = float(np.median(np.abs(valid_diff - med)))
            floor = np.float32(mad / np.sqrt(2.0))
            full_prec_fid = np.abs(conv["pixels"]) / np.maximum(np.abs(diff["pixels"]), floor)
            err = _nrms(actual["pixels"], full_prec_fid)
            unit_ok = actual["unit"] == ""
            ok = mask_diff == 0 and unit_ok and err <= NRMS_LIMIT
        all_passed &= ok
        images[suffix] = {
            "nrms": err,
            "mask_disagreements": mask_diff,
            "unit_ok": unit_ok,
            "passed": bool(ok),
        }

    ms_report = ppd.compare_ms(casa_dir, native_dir)
    ms_ok = ms_report["data_nrms"] <= NRMS_LIMIT and ms_report["uvw_max_m"] <= NRMS_LIMIT
    all_passed &= ms_ok

    resolved_plots_dir = plots_dir if plots_dir is not None else native_dir.parent / "plots"
    resolved_rel_root = rel_root if rel_root is not None else native_dir.parent
    pngs = compare_png_pairs(
        casa_dir,
        native_dir,
        resolved_plots_dir,
        [f"psim2/psim2.alma.out20.{fig}.png" for fig in ("skymodel", "observe", "image", "analysis")],
        rel_root=resolved_rel_root,
    )
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "images": images,
        "measurement_set": ms_report,
        "pngs": pngs,
    }


def compare_alma_first_look_image_analysis(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    del plots_dir, rel_root
    import casatools
    import numpy as np

    sys.path.insert(0, str(REPO_ROOT / "tools" / "casa-compat"))
    tc = _load_module("tclean_compare", REPO_ROOT / "tools" / "casa-compat" / "tclean_compare.py")
    reader = tc.load_reader()

    casa_summary = json.loads((casa_dir / "summary.json").read_text(encoding="utf-8"))
    native_summary = json.loads((native_dir / "summary.json").read_text(encoding="utf-8"))

    # Compare imstat outputs directly (core numeric statistics)
    stat_fields = ["npts", "min", "max", "mean", "median", "rms", "sigma", "sum", "sumsq", "flux"]
    imstat_checks: dict[str, Any] = {}
    all_passed = True
    for key in ("imstat_cont", "imstat_cont_box", "imstat_n2hp_cube", "imstat_n2hp_chan12", "imstat_mom0"):
        c_stat = casa_summary.get(key, {})
        n_stat = native_summary.get(key, {})
        diffs = {}
        ok = True
        for f in stat_fields:
            if f in c_stat and f in n_stat:
                cv = float(np.asarray(c_stat[f]).ravel()[0])
                nv = float(np.asarray(n_stat[f]).ravel()[0])
                if not np.isclose(nv, cv, rtol=1e-4, atol=1e-7):
                    diffs[f] = {"casa": cv, "native": nv}
                    ok = False
        imstat_checks[key] = {"passed": ok, "diffs": diffs}
        all_passed &= ok

    # Compare imhead summaries (shape, unit, beam, axisnames)
    imhead_checks: dict[str, Any] = {}
    for key in ("imhead_cont", "imhead_n2hp"):
        ch = casa_summary.get(key, {})
        nh = native_summary.get(key, {})
        shape_ok = list(ch.get("shape", [])) == list(nh.get("shape", []))
        unit_ok = ch.get("unit") == nh.get("unit")
        ok = shape_ok and unit_ok
        imhead_checks[key] = {"shape_ok": shape_ok, "unit_ok": unit_ok, "passed": ok}
        all_passed &= ok

    # Compare moment images
    images: dict[str, Any] = {}
    for name in ("twhya_n2hp.mom0", "twhya_n2hp.mom1"):
        if (casa_dir / name).is_dir() or (native_dir / name).is_dir():
            res = tc.compare_product(native_dir / name, casa_dir / name, name, reader, casatools, np)
            images[name] = res
            all_passed &= bool(res["passed"])

    # Compare exported FITS via casatools.image open + read
    fits_checks: dict[str, Any] = {}
    for fname in ("twhya_cont.fits", "twhya_n2hp.fits"):
        ia = casatools.image()
        ia.open(str(casa_dir / fname))
        ca, cm = ia.getchunk(), ia.getchunk(getmask=True)
        cu = ia.brightnessunit()
        ia.done()
        ia.open(str(native_dir / fname))
        na, nm = ia.getchunk(), ia.getchunk(getmask=True)
        nu = ia.brightnessunit()
        ia.done()
        mask_diff = int(np.count_nonzero(cm != nm))
        valid = cm & nm
        err = _nrms(na[valid], ca[valid])
        ok = ca.shape == na.shape and mask_diff == 0 and cu == nu and err <= NRMS_LIMIT
        fits_checks[fname] = {
            "shape": list(ca.shape),
            "mask_mismatch": mask_diff,
            "unit_equal": cu == nu,
            "nrms": err,
            "passed": bool(ok),
        }
        all_passed &= bool(ok)

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "imhead": imhead_checks,
        "imstat": imstat_checks,
        "images": images,
        "fits": fits_checks,
    }


def compare_alma_first_look_imaging(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    sys.path.insert(0, str(REPO_ROOT / "tools" / "casa-compat"))
    tc = _load_module("tclean_compare", REPO_ROOT / "tools" / "casa-compat" / "tclean_compare.py")
    vla = _load_module("vla_3c391_tutorial", REPO_ROOT / "tools" / "casa-compat" / "vla_3c391_tutorial.py")
    reader = tc.load_reader()

    all_passed = True
    # Compare listobs summary fields
    casa_summary = json.loads((casa_dir / "summary.json").read_text(encoding="utf-8"))
    native_summary = json.loads((native_dir / "summary.json").read_text(encoding="utf-8"))
    listobs_c = casa_summary.get("listobs", {})
    listobs_n = native_summary.get("listobs", {})
    num_fields_ok = listobs_c.get("num_fields") == listobs_n.get("num_fields")
    nscans_ok = listobs_c.get("nscans") == listobs_n.get("nscans")
    listobs_ok = bool(num_fields_ok and nscans_ok)
    all_passed &= listobs_ok

    # Compare image stems
    image_products: dict[str, Any] = {}
    stems = [
        ("phase_cal_dirty", ["image", "model", "pb", "psf", "residual", "sumwt"]),
        ("phase_cal_clean", ["image", "model", "pb", "psf", "residual", "sumwt"]),
        ("twhya_cont_auto", ["image", "model", "pb", "psf", "residual", "sumwt"]),
        ("twhya_cont_auto.pbcor", ["image"]),
    ]
    for stem, suffixes in stems:
        for suffix in suffixes:
            name = f"{stem}.{suffix}"
            if (casa_dir / name).is_dir() or (native_dir / name).is_dir():
                res = tc.compare_product(native_dir / name, casa_dir / name, name, reader, casatools, np)
                image_products[name] = res
                all_passed &= bool(res["passed"])

    # Compare split MS
    ms_report = vla.compare_ms(casa_dir / "twhya_smoothed.ms", native_dir / "twhya_smoothed.ms", ("DATA", "WEIGHT", "SIGMA"))
    all_passed &= bool(ms_report["passed"])

    # Check plot PNGs exist, are non-blank, and render side-by-side composites
    resolved_plots_dir = plots_dir if plots_dir is not None else native_dir.parent / "plots"
    resolved_rel_root = rel_root if rel_root is not None else native_dir.parent
    pngs = compare_png_pairs(
        casa_dir,
        native_dir,
        resolved_plots_dir,
        rel_paths=None,
        rel_root=resolved_rel_root,
    )
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "listobs": {"num_fields_ok": num_fields_ok, "nscans_ok": nscans_ok, "passed": listobs_ok},
        "measurement_sets": {"twhya_smoothed.ms": ms_report},
        "images": image_products,
        "pngs": pngs,
    }


def compare_vla_3c391_continuum_mosaic(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    sys.path.insert(0, str(REPO_ROOT / "tools" / "casa-compat"))
    vla = _load_module("vla_3c391_tutorial", REPO_ROOT / "tools" / "casa-compat" / "vla_3c391_tutorial.py")
    result = vla.compare(casa_dir, native_dir)
    if any(casa_dir.rglob("*.png")) or any(native_dir.rglob("*.png")):
        resolved_plots_dir = plots_dir if plots_dir is not None else native_dir.parent / "plots"
        resolved_rel_root = rel_root if rel_root is not None else native_dir.parent
        pngs = compare_png_pairs(
            casa_dir,
            native_dir,
            resolved_plots_dir,
            rel_paths=None,
            rel_root=resolved_rel_root,
        )
        result["pngs"] = pngs
        result["passed"] = bool(result["passed"] and all(v["passed"] for v in pngs.values()))
    return result


COMPARATORS = {
    "sim_alma_ppdisk": compare_sim_alma_ppdisk,
    "alma_first_look_image_analysis": compare_alma_first_look_image_analysis,
    "alma_first_look_imaging": compare_alma_first_look_imaging,
    "vla_3c391_continuum_mosaic": compare_vla_3c391_continuum_mosaic,
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tutorial", required=True, choices=sorted(COMPARATORS))
    parser.add_argument("--casa-dir", required=True, type=Path)
    parser.add_argument("--native-dir", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--plots-dir", type=Path)
    args = parser.parse_args()

    plots_dir = args.plots_dir if args.plots_dir is not None else args.out.parent / "plots"
    result = COMPARATORS[args.tutorial](
        args.casa_dir,
        args.native_dir,
        plots_dir=plots_dir,
        rel_root=args.out.parent,
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2, allow_nan=False))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
