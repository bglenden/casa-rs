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

from compare_helpers import (  # noqa: E402
    FEATHER_ERROR,
    compare_caltable,
    compare_deterministic_ms,
    compare_listobs_summary,
    compare_sim_deterministic_image,
    compare_stochastic_image,
    compare_stochastic_ms,
    discover_image_relpaths,
    discover_ms_relpaths,
    inspect_native_only_image,
    task_errors,
)
from compare_tranche3 import (  # noqa: E402
    compare_alma_sunspot_band6_feathering,
    compare_vla_g55_flagging,
    compare_vla_g192_bandpass_slope,
    compare_vla_w49a_data_combination,
)
from compare_tranche4 import (  # noqa: E402
    compare_alma_m100_band3_combine,
    compare_alma_m100_band3_singledish,
    compare_alma_m100_data_weights,
)
from compare_tranche5 import (  # noqa: E402
    compare_vla_3c75_polarization,
    compare_vla_3c129_pband_continuum,
    compare_vla_mg0414_pband_line,
    compare_vla_self_calibration,
)
from compare_r11 import (  # noqa: E402
    compare_alma_3c286_band6_polarization,
    compare_alma_antennae_band7_imaging,
    compare_alma_first_look_line_imaging,
    compare_alma_iras16293_band9_imaging,
    compare_vla_g55_imaging,
    compare_vla_irc10216_spectral_line,
    compare_vla_sgra_source_subtraction,
)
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

    listobs_rep = compare_listobs_summary(casa_dir, native_dir, keys=("listobs", "smoothed_listobs"))
    all_passed = bool(listobs_rep["passed"])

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
        "listobs": listobs_rep,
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
    result["listobs"] = compare_listobs_summary(casa_dir, native_dir, keys=("obs_dict",))
    result["passed"] &= result["listobs"]["passed"]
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


def compare_alma_first_look_selfcal(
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

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    image_products: dict[str, Any] = {}
    for stem in ("no_selfcal", "selfcal_1", "selfcal_2", "selfcal_3", "selfcal_amp"):
        for suffix in ("image", "model", "pb", "psf", "residual", "sumwt"):
            name = f"{stem}.{suffix}"
            if (casa_dir / name).is_dir() or (native_dir / name).is_dir():
                res = tc.compare_product(native_dir / name, casa_dir / name, name, reader, casatools, np)
                image_products[name] = res
                all_passed &= bool(res["passed"])

    caltables: dict[str, Any] = {}
    for cal_name in ("phase_1.cal", "phase_2.cal", "phase_3.cal", "amp.cal"):
        if (casa_dir / cal_name).is_dir() or (native_dir / cal_name).is_dir():
            c_rep = compare_caltable(casa_dir / cal_name, native_dir / cal_name, casatools, np)
            caltables[cal_name] = c_rep
            all_passed &= bool(c_rep["passed"])

    ms_products: dict[str, Any] = {}
    for ms_name in ("twhya_selfcal_1.ms", "twhya_selfcal_2.ms", "twhya_selfcal_3.ms", "twhya_selfcal.ms"):
        if (casa_dir / ms_name).is_dir() or (native_dir / ms_name).is_dir():
            ms_rep = vla.compare_ms(casa_dir / ms_name, native_dir / ms_name, ("DATA", "WEIGHT", "SIGMA"))
            ms_products[ms_name] = ms_rep
            all_passed &= bool(ms_rep["passed"])

    resolved_plots_dir = plots_dir if plots_dir is not None else native_dir.parent / "plots"
    resolved_rel_root = rel_root if rel_root is not None else native_dir.parent
    pngs = compare_png_pairs(casa_dir, native_dir, resolved_plots_dir, rel_paths=None, rel_root=resolved_rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "listobs": listobs_rep,
        "caltables": caltables,
        "measurement_sets": ms_products,
        "images": image_products,
        "pngs": pngs,
    }


def compare_alma_automasking_twhya(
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

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    image_products: dict[str, Any] = {}
    restarted = all(
        json.loads((directory / "summary.json").read_text(encoding="utf-8")).get("manual_automask_restarted") is True
        for directory in (casa_dir, native_dir)
    )
    all_passed &= restarted
    for stem in (
        "twhya_dirtycube",
        "twhya_base_params",
        "twhya_low_noise_params",
        "twhya_low_sidelobe_params",
        "twhya_low_minbeamfrac_params",
        "twhya_high_minbeamfrac_params",
        "twhya_low_lownoise_params",
        "twhya_low_lownoise+sidelobe_params",
        "twhya_manual+automask",
    ):
        for suffix in ("image", "mask", "model", "pb", "psf", "residual", "sumwt"):
            if stem == "twhya_dirtycube" and suffix == "mask":
                continue
            name = f"{stem}.{suffix}"
            c_path, n_path = casa_dir / name, native_dir / name
            if c_path.is_dir() and n_path.is_dir():
                res = tc.compare_product(n_path, c_path, name, reader, casatools, np)
            else:
                res = {"casa_exists": c_path.is_dir(), "native_exists": n_path.is_dir(), "passed": False}
            image_products[name] = res
            all_passed &= bool(res["passed"])

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "listobs": listobs_rep,
        "manual_automask_restarted": restarted,
        "images": image_products,
    }


_DET_SIM_SUFFIXES = (
    ".skymodel",
    ".skymodel.flat",
    ".skymodel.flat.regrid",
    ".skymodel.flat.regrid.conv",
    ".psf",
    ".quick.psf",
    ".pb",
    ".weight",
    ".sumwt",
)


def _compare_sim_suite(
    casa_dir: Path,
    native_dir: Path,
    *,
    projects: list[tuple[str, bool]],
    extra_image_prefixes: list[str] | None = None,
    native_only_prefixes: tuple[str, ...] = (),
    casa_bug_reason: str = "",
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    """Compare simulation projects; noisy projects check deterministic vs. stochastic products separately."""
    import casatools
    import numpy as np

    sys.path.insert(0, str(REPO_ROOT / "tools" / "simulation"))
    ppd = _load_module("compare_ppdisk_tutorial", REPO_ROOT / "tools" / "simulation" / "compare_ppdisk_tutorial.py")

    all_passed = True
    images: dict[str, Any] = {}
    ms_reports: dict[str, Any] = {}

    for proj_name, is_stochastic in projects:
        proj_rel = Path(proj_name)
        for rel in discover_image_relpaths(casa_dir, native_dir, proj_rel):
            c_path, n_path = casa_dir / rel, native_dir / rel
            if not (c_path.is_dir() and n_path.is_dir()):
                if not c_path.is_dir() and n_path.is_dir() and casa_bug_reason and any(
                    rel.startswith(p) for p in native_only_prefixes
                ):
                    res = inspect_native_only_image(n_path, casatools, np, reason=casa_bug_reason)
                elif not n_path.is_dir() and c_path.is_dir() and any(rel.endswith(s) for s in (".diff", ".fidelity", ".skymodel.flat.regrid", ".skymodel.flat.regrid.conv")):
                    # Optional diagnostic images when CASA and casa-rs differ in regrid intermediates are compared when both exist
                    continue
                elif not c_path.is_dir() and n_path.is_dir() and any(rel.endswith(s) for s in (".quick.psf", ".image.flat", ".diff", ".fidelity", ".skymodel.flat.regrid", ".skymodel.flat.regrid.conv")):
                    continue
                else:
                    res = {"casa_exists": c_path.is_dir(), "native_exists": n_path.is_dir(), "passed": False}
                images[rel] = res
                all_passed &= bool(res["passed"])
                continue
            if rel.endswith(".fidelity") and not is_stochastic:
                conv_rel = rel[: -len(".fidelity")] + ".skymodel.flat.regrid.conv"
                diff_rel = rel[: -len(".fidelity")] + ".diff"
                if (casa_dir / conv_rel).is_dir() and (casa_dir / diff_rel).is_dir():
                    conv, diff, actual = ppd.read(casa_dir / conv_rel), ppd.read(casa_dir / diff_rel), ppd.read(n_path)
                    valid_diff = diff["pixels"][diff["mask"]]
                    mad = float(np.median(np.abs(valid_diff - float(np.median(valid_diff)))))
                    floor = np.float32(mad / np.sqrt(2.0))
                    full_prec = np.abs(conv["pixels"]) / np.maximum(np.abs(diff["pixels"]), floor)
                    err = _nrms(actual["pixels"], full_prec)
                    res = {"nrms": err, "unit_ok": actual["unit"] == "", "passed": bool(err <= NRMS_LIMIT and actual["unit"] == "")}
                else:
                    res = compare_sim_deterministic_image(c_path, n_path, casatools, np)
            elif not is_stochastic or any(rel.endswith(suf) for suf in _DET_SIM_SUFFIXES):
                res = compare_sim_deterministic_image(c_path, n_path, casatools, np)
            else:
                res = compare_stochastic_image(c_path, n_path, casatools, np)
            images[rel] = res
            all_passed &= bool(res["passed"])

        for ms_rel in discover_ms_relpaths(casa_dir, native_dir, proj_rel):
            c_ms, n_ms = casa_dir / ms_rel, native_dir / ms_rel
            if not (c_ms.is_dir() and n_ms.is_dir()):
                ms_reports[ms_rel] = {"casa_exists": c_ms.is_dir(), "native_exists": n_ms.is_dir(), "passed": False}
                all_passed = False
                continue
            if not is_stochastic or (".noisy." not in ms_rel and ".concat." not in ms_rel):
                ms_rep = compare_deterministic_ms(c_ms, n_ms, casatools, np)
            else:
                ms_rep = compare_stochastic_ms(c_ms, n_ms, casatools, np)
            ms_reports[ms_rel] = ms_rep
            all_passed &= bool(ms_rep["passed"])

    for prefix in extra_image_prefixes or []:
        for base in (casa_dir, native_dir):
            for child in sorted(base.glob(f"{prefix}.*")):
                rel = child.relative_to(base).as_posix()
                if rel in images:
                    continue
                c_path, n_path = casa_dir / rel, native_dir / rel
                if c_path.is_dir() and n_path.is_dir():
                    res = (
                        compare_sim_deterministic_image(c_path, n_path, casatools, np)
                        if any(rel.endswith(suf) for suf in _DET_SIM_SUFFIXES)
                        else compare_stochastic_image(c_path, n_path, casatools, np)
                    )
                    images[rel] = res
                    all_passed &= bool(res["passed"])

    resolved_plots_dir = plots_dir if plots_dir is not None else native_dir.parent / "plots"
    resolved_rel_root = rel_root if rel_root is not None else native_dir.parent
    if casa_bug_reason:
        # When CASA aborted one PNG-emitting step due to an upstream CASA 6 bug, only fail on PNGs that CASA did emit
        png_targets = [p.relative_to(casa_dir).as_posix() for p in sorted(casa_dir.rglob("*.png"))]
        pngs = compare_png_pairs(casa_dir, native_dir, resolved_plots_dir, rel_paths=png_targets, rel_root=resolved_rel_root)
    else:
        pngs = compare_png_pairs(casa_dir, native_dir, resolved_plots_dir, rel_paths=None, rel_root=resolved_rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())
    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "measurement_sets": ms_reports,
        "images": images,
        "pngs": pngs,
    }


def compare_sim_alma_simalma(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    result = _compare_sim_suite(casa_dir, native_dir, projects=[("m51", True)], plots_dir=plots_dir, rel_root=rel_root)
    # CASA can overwrite a TP diagnostic with the ACA synthesis model
    # (#2773). Compare that candidate explicitly without waiving the
    # failure against the identically named file.
    for suffix in (".flat.regrid", ".flat.regrid.conv"):
        name = f"m51/m51.aca.tp.skymodel{suffix}"
        entry = result["images"].get(name)
        if entry is None or entry["passed"]:
            continue
        import casatools
        import numpy as np

        alternate = native_dir / f"m51/m51.aca.cycle12.skymodel{suffix}"
        if (casa_dir / name).is_dir() and alternate.is_dir():
            entry["aca_model_control"] = compare_sim_deterministic_image(casa_dir / name, alternate, casatools, np)
    return result


def compare_sim_aca(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    casa_summary_file = casa_dir / "summary.json"
    casa_summary = json.loads(casa_summary_file.read_text(encoding="utf-8")) if casa_summary_file.is_file() else {}
    has_casa_bug = bool(casa_summary.get("casa_simanalyze_feather_bug"))
    return _compare_sim_suite(
        casa_dir,
        native_dir,
        projects=[("m51c", True)],
        native_only_prefixes=("m51c/m51c.aca.i.feather.",) if has_casa_bug else (),
        casa_bug_reason=FEATHER_ERROR if has_casa_bug else "",
        plots_dir=plots_dir,
        rel_root=rel_root,
    )


def compare_sim_vla_ppdisk(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    return _compare_sim_suite(
        casa_dir,
        native_dir,
        projects=[
            ("psimvla1", False),
            ("psimvla2", False),
            ("psimvla3", True),
            ("psimvla4", True),
            ("psimvla4mfs", True),
            ("psimvla5", True),
            ("psimvla6", True),
            ("psimvla7", True),
        ],
        extra_image_prefixes=["psim3-bigimage", "psim5-bigimage"],
        plots_dir=plots_dir,
        rel_root=rel_root,
    )


COMPARATORS = {
    "sim_alma_ppdisk": compare_sim_alma_ppdisk,
    "alma_first_look_image_analysis": compare_alma_first_look_image_analysis,
    "alma_first_look_imaging": compare_alma_first_look_imaging,
    "alma_first_look_selfcal": compare_alma_first_look_selfcal,
    "alma_automasking_twhya": compare_alma_automasking_twhya,
    "alma_sunspot_band6_feathering": compare_alma_sunspot_band6_feathering,
    "alma_m100_band3_singledish": compare_alma_m100_band3_singledish,
    "alma_m100_data_weights": compare_alma_m100_data_weights,
    "alma_m100_band3_combine": compare_alma_m100_band3_combine,
    "vla_3c391_continuum_mosaic": compare_vla_3c391_continuum_mosaic,
    "vla_w49a_data_combination": compare_vla_w49a_data_combination,
    "vla_g192_bandpass_slope": compare_vla_g192_bandpass_slope,
    "vla_g55_flagging": compare_vla_g55_flagging,
    "vla_3c75_polarization": compare_vla_3c75_polarization,
    "vla_self_calibration": compare_vla_self_calibration,
    "vla_3c129_pband_continuum": compare_vla_3c129_pband_continuum,
    "vla_mg0414_pband_line": compare_vla_mg0414_pband_line,
    "sim_alma_simalma": compare_sim_alma_simalma,
    "sim_aca": compare_sim_aca,
    "sim_vla_ppdisk": compare_sim_vla_ppdisk,
    "alma_first_look_line_imaging": compare_alma_first_look_line_imaging,
    "alma_3c286_band6_polarization": compare_alma_3c286_band6_polarization,
    "alma_antennae_band7_imaging": compare_alma_antennae_band7_imaging,
    "alma_iras16293_band9_imaging": compare_alma_iras16293_band9_imaging,
    "vla_g55_imaging": compare_vla_g55_imaging,
    "vla_irc10216_spectral_line": compare_vla_irc10216_spectral_line,
    "vla_sgra_source_subtraction": compare_vla_sgra_source_subtraction,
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
    errors = task_errors(args.casa_dir, args.native_dir)
    if errors:
        result["task_errors"] = errors
        result["passed"] = False
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2, allow_nan=False))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
