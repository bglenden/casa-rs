#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Tranche 3 tutorial parity comparators (Sunspot Band 6, W49A, G192, G55)."""

from __future__ import annotations

import json
import sys
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from compare_helpers import (
    compare_caltable,
    compare_deterministic_ms,
    compare_listobs_summary,
    compare_sim_deterministic_image,
    discover_image_relpaths,
    nrms,
    product_report,
)
from plot_compare import compare_png_pairs

REPO_ROOT = Path(__file__).resolve().parents[2]
NRMS_LIMIT = 1e-3


def _load_tclean_compare() -> tuple[Any, Any]:
    import importlib.util

    sys.path.insert(0, str(REPO_ROOT / "tools" / "casa-compat"))
    path = REPO_ROOT / "tools" / "casa-compat" / "tclean_compare.py"
    spec = importlib.util.spec_from_file_location("tclean_compare", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod, mod.load_reader()


def _compare_tclean_targets(
    casa_dir: Path, native_dir: Path, targets: Iterable[tuple[str, tuple[str, ...]]],
) -> dict[str, Any]:
    """Check every declared output, including products missing from both runs."""
    import casatools
    import numpy as np

    tc, reader = _load_tclean_compare()
    images = {}
    for stem, suffixes in targets:
        for suffix in suffixes:
            name = f"{stem}.{suffix}"
            ref, candidate = casa_dir / name, native_dir / name
            has_casa, has_native = ref.is_dir(), candidate.is_dir()
            if has_casa and has_native:
                images[name] = product_report(tc.compare_product, candidate, ref, name, reader, casatools, np)
            else:
                images[name] = {"casa_exists": has_casa, "native_exists": has_native, "passed": False}
    return images


def _compare_dict_numbers(actual: Any, expected: Any, *, rtol: float = 1e-3, atol: float = 1e-7) -> list[str]:
    import numpy as np

    errors: list[str] = []
    if isinstance(expected, dict):
        if not isinstance(actual, dict):
            return [f"expected dict, got {type(actual).__name__}"]
        for k, ev in expected.items():
            if k not in actual:
                errors.append(f"missing key {k}")
            else:
                errors.extend(f"{k}.{e}" for e in _compare_dict_numbers(actual[k], ev, rtol=rtol, atol=atol))
    elif isinstance(expected, (list, tuple)):
        if not isinstance(actual, (list, tuple)):
            return [f"expected list, got {type(actual).__name__}"]
        if len(actual) != len(expected):
            errors.append(f"length {len(actual)} != {len(expected)}")
        else:
            for idx, (av, ev) in enumerate(zip(actual, expected, strict=True)):
                errors.extend(f"[{idx}].{e}" for e in _compare_dict_numbers(av, ev, rtol=rtol, atol=atol))
    elif isinstance(expected, bool):
        if actual is not expected:
            errors.append(f"{actual!r} != {expected!r}")
    elif isinstance(expected, (int, float)):
        if not isinstance(actual, (int, float)) or isinstance(actual, bool):
            return [f"expected number, got {type(actual).__name__}"]
        if not np.isclose(float(actual), float(expected), rtol=rtol, atol=atol):
            errors.append(f"{actual} != {expected}")
    elif isinstance(expected, str):
        if actual != expected:
            errors.append(f"{actual!r} != {expected!r}")
    return errors


def _compare_summary_fields(
    native: dict[str, Any], casa: dict[str, Any], keys: tuple[str, ...], *, rtol: float = 1e-3, atol: float = 1e-7
) -> list[str]:
    """Require the selected task outputs before comparing their nested values."""
    differences = []
    for key in keys:
        missing = [
            engine for engine, summary in (("CASA", casa), ("native", native))
            if summary.get(key) in (None, {}, [])
        ]
        if missing:
            differences.append(f"{key}: missing or empty in {', '.join(missing)}")
            continue
        errors = _compare_dict_numbers(native[key], casa[key], rtol=rtol, atol=atol)
        differences.extend(f"{key}.{error}" for error in errors)
    return differences


def _compare_image_summaries(native: dict[str, Any], casa: dict[str, Any], group: str) -> dict[str, Any]:
    """Compare the union of image summaries, requiring evidence on both sides."""
    actual, expected = native.get(group) or {}, casa.get(group) or {}
    if not isinstance(actual, dict) or not isinstance(expected, dict) or not (actual or expected):
        return {group: {"passed": False, "diffs": [f"Missing or invalid {group} summaries"]}}
    checks = {}
    for key in sorted(actual.keys() | expected.keys()):
        diffs = _compare_summary_fields(actual, expected, (key,))
        checks[key] = {"passed": not diffs, "diffs": diffs}
    return checks


def _read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}


def _compare_fits(casa_fits: Path, native_fits: Path, casatools: Any, np: Any) -> dict[str, Any]:
    if not (casa_fits.is_file() and native_fits.is_file()):
        return {"casa_exists": casa_fits.is_file(), "native_exists": native_fits.is_file(), "passed": False}
    ia = casatools.image()
    ia.open(str(casa_fits))
    ca, cm, cu = np.asarray(ia.getchunk(), dtype=np.float64), np.asarray(ia.getchunk(getmask=True), dtype=bool), ia.brightnessunit()
    ia.done()
    ia.open(str(native_fits))
    na, nm, nu = np.asarray(ia.getchunk(), dtype=np.float64), np.asarray(ia.getchunk(getmask=True), dtype=bool), ia.brightnessunit()
    ia.done()
    if ca.shape != na.shape:
        return {"shape_equal": False, "passed": False}
    mask_diff = int(np.count_nonzero(cm != nm))
    valid = cm & nm
    err = nrms(na[valid], ca[valid]) if valid.any() else 0.0
    ok = mask_diff == 0 and cu == nu and err <= NRMS_LIMIT
    return {
        "shape": list(ca.shape),
        "mask_mismatch": mask_diff,
        "unit_equal": cu == nu,
        "nrms": err,
        "passed": bool(ok),
    }


def _compare_plots(casa_dir: Path, native_dir: Path, plots_dir: Path | None, rel_root: Path | None) -> dict[str, Any]:
    resolved_plots_dir = plots_dir if plots_dir is not None else native_dir.parent / "plots"
    resolved_rel_root = rel_root if rel_root is not None else native_dir.parent
    return compare_png_pairs(casa_dir, native_dir, resolved_plots_dir, rel_paths=None, rel_root=resolved_rel_root)


def compare_alma_sunspot_band6_feathering(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    all_passed = True
    images: dict[str, Any] = {}
    for rel in discover_image_relpaths(casa_dir, native_dir, Path(".")):
        c_img, n_img = casa_dir / rel, native_dir / rel
        if c_img.is_dir() and n_img.is_dir():
            res = compare_sim_deterministic_image(c_img, n_img, casatools, np, nrms_limit=NRMS_LIMIT)
        else:
            res = {"casa_exists": c_img.is_dir(), "native_exists": n_img.is_dir(), "passed": False}
        images[rel] = res
        all_passed &= bool(res["passed"])

    fits_checks = {
        "AR12470_B6AllSpw_I_Feather_K.fits": _compare_fits(
            casa_dir / "AR12470_B6AllSpw_I_Feather_K.fits",
            native_dir / "AR12470_B6AllSpw_I_Feather_K.fits",
            casatools,
            np,
        )
    }
    all_passed &= bool(fits_checks["AR12470_B6AllSpw_I_Feather_K.fits"]["passed"])

    c_sum, n_sum = _read_json(casa_dir / "summary.json"), _read_json(native_dir / "summary.json")
    imstat_checks = _compare_image_summaries(n_sum, c_sum, "imstat")
    all_passed &= all(check["passed"] for check in imstat_checks.values())

    ms_name = "uid___A002_Xae00c5_X2a8d.ms.split.cal"
    ms_reports = {ms_name: compare_deterministic_ms(casa_dir / ms_name, native_dir / ms_name, casatools, np, nrms_limit=NRMS_LIMIT)}
    all_passed &= bool(ms_reports[ms_name]["passed"])

    pngs = _compare_plots(casa_dir, native_dir, plots_dir, rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())
    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "measurement_sets": ms_reports,
        "images": images,
        "fits": fits_checks,
        "imstat": imstat_checks,
        "pngs": pngs,
    }


def compare_vla_w49a_data_combination(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    tc, reader = _load_tclean_compare()
    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    ms_reports: dict[str, Any] = {}
    for ms_name in ("A-W49A.ms", "B-W49A.ms", "C-W49A.ms", "D-W49A.ms", "ABCD-W49A.ms"):
        c_ms, n_ms = casa_dir / ms_name, native_dir / ms_name
        rep = compare_deterministic_ms(c_ms, n_ms, casatools, np) if c_ms.is_dir() and n_ms.is_dir() else {"casa_exists": c_ms.is_dir(), "native_exists": n_ms.is_dir(), "passed": False}
        ms_reports[ms_name] = rep
        all_passed &= bool(rep["passed"])

    images: dict[str, Any] = {}
    for stem in ("Aonly", "Bonly", "Conly", "Donly", "W49A_combinedABCD"):
        for suf in ("image", "model", "pb", "psf", "residual", "sumwt"):
            name = f"{stem}.{suf}"
            if (casa_dir / name).is_dir() and (native_dir / name).is_dir():
                rep = tc.compare_product(native_dir / name, casa_dir / name, name, reader, casatools, np)
            else:
                rep = {"casa_exists": (casa_dir / name).is_dir(), "native_exists": (native_dir / name).is_dir(), "passed": False}
            images[name] = rep
            all_passed &= bool(rep["passed"])

    c_sum, n_sum = _read_json(casa_dir / "summary.json"), _read_json(native_dir / "summary.json")
    imstat_checks = _compare_image_summaries(n_sum, c_sum, "imstat")
    all_passed &= all(check["passed"] for check in imstat_checks.values())

    pngs = _compare_plots(casa_dir, native_dir, plots_dir, rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())
    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "images": images,
        "imstat": imstat_checks,
        "pngs": pngs,
    }


def compare_vla_g192_bandpass_slope(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])
    ms_reports = {
        "G192-BP.ms": compare_deterministic_ms(
            casa_dir / "G192-BP.ms",
            native_dir / "G192-BP.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "WEIGHT", "SIGMA"),
        )
    }
    all_passed &= bool(ms_reports["G192-BP.ms"]["passed"])

    caltables: dict[str, Any] = {}
    for cal_name in ("cal.ign", "cal.dly", "cal.bp", "cal.ign2pha", "cal.ign2", "cal.bpflx", "cal.ign.redo", "cal.dly.redo", "cal.bp.redo"):
        c_cal, n_cal = casa_dir / cal_name, native_dir / cal_name
        rep = compare_caltable(c_cal, n_cal, casatools, np) if c_cal.is_dir() and n_cal.is_dir() else {"casa_exists": c_cal.is_dir(), "native_exists": n_cal.is_dir(), "passed": False}
        caltables[cal_name] = rep
        all_passed &= bool(rep["passed"])

    c_sum, n_sum = _read_json(casa_dir / "summary.json"), _read_json(native_dir / "summary.json")
    flux_diffs = _compare_summary_fields(n_sum, c_sum, ("fluxscale",), atol=1e-5)
    imstat_checks = {"fluxscale": {"passed": not flux_diffs, "diffs": flux_diffs}}
    all_passed &= not flux_diffs

    pngs = _compare_plots(casa_dir, native_dir, plots_dir, rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())
    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "imstat": imstat_checks,
        "pngs": pngs,
    }


def compare_vla_g55_flagging(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    ms_reports: dict[str, Any] = {}
    ms_cols = {
        "SNR_G55_10s.ms": ("DATA", "WEIGHT", "SIGMA"),
        "SNR_G55_10s-hanning.ms": ("DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
    }
    for ms_name, cols in ms_cols.items():
        c_ms, n_ms = casa_dir / ms_name, native_dir / ms_name
        rep = (
            compare_deterministic_ms(
                c_ms,
                n_ms,
                casatools,
                np,
                columns=cols,
            )
            if c_ms.is_dir() and n_ms.is_dir()
            else {"casa_exists": c_ms.is_dir(), "native_exists": n_ms.is_dir(), "passed": False}
        )
        ms_reports[ms_name] = rep
        all_passed &= bool(rep["passed"])

    caltables: dict[str, Any] = {}
    for cal_name in ("SNR_G55_10s-hanning.initPh", "SNR_G55_10s-hanning.initBP"):
        c_cal, n_cal = casa_dir / cal_name, native_dir / cal_name
        rep = compare_caltable(c_cal, n_cal, casatools, np) if c_cal.is_dir() and n_cal.is_dir() else {"casa_exists": c_cal.is_dir(), "native_exists": n_cal.is_dir(), "passed": False}
        caltables[cal_name] = rep
        all_passed &= bool(rep["passed"])

    c_sum, n_sum = _read_json(casa_dir / "summary.json"), _read_json(native_dir / "summary.json")
    flag_checks: dict[str, Any] = {}
    for stage in ("after_tfcrop", "final"):
        c_stage = c_sum.get("flag_summaries", {}).get(stage, {})
        n_stage = n_sum.get("flag_summaries", {}).get(stage, {})
        diffs = {
            bucket: _compare_summary_fields(n_stage, c_stage, (bucket,), rtol=1e-4, atol=0.0)
            for bucket in ("total", "flagged", "field", "spw")
        }
        flat_diffs = {k: v for k, v in diffs.items() if v}
        flag_checks[f"flag_summary_{stage}"] = {"passed": not flat_diffs, "diffs": flat_diffs}
        all_passed &= not flat_diffs

    pngs = _compare_plots(casa_dir, native_dir, plots_dir, rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())
    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "imstat": flag_checks,
        "pngs": pngs,
    }
