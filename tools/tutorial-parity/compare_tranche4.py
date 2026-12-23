#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Tranche 4 tutorial parity comparators (ALMA M100 Band 3 SingleDish, Data Weights, Combine)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from compare_helpers import (
    compare_caltable,
    compare_deterministic_ms,
    compare_listobs_summary,
    compare_overlay_points,
    compare_sim_deterministic_image,
    discover_image_relpaths,
)
from compare_tranche3 import _compare_dict_numbers, _compare_fits, _compare_plots, _load_tclean_compare, _read_json

NRMS_LIMIT = 1e-3

TP_ASDMS = (
    "uid___A002_X85c183_X36f",
    "uid___A002_X85c183_X60b",
    "uid___A002_X8602fa_X2ab",
    "uid___A002_X8602fa_X577",
    "uid___A002_X864236_X2d4",
    "uid___A002_X864236_X693",
    "uid___A002_X86fcfa_X664",
    "uid___A002_X86fcfa_X96c",
    "uid___A002_X86fcfa_Xd9",
)


def _compare_ms_if_present(
    c_ms: Path,
    n_ms: Path,
    casatools: Any,
    np: Any,
    *,
    columns: tuple[str, ...],
    align_by_key: bool = False,
) -> dict[str, Any]:
    if not (c_ms.is_dir() and n_ms.is_dir()):
        return {"casa_exists": c_ms.is_dir(), "native_exists": n_ms.is_dir(), "passed": False}
    return compare_deterministic_ms(
        c_ms,
        n_ms,
        casatools,
        np,
        columns=columns,
        nrms_limit=NRMS_LIMIT,
        align_by_key=align_by_key,
    )


def _compare_cal_if_present(c_cal: Path, n_cal: Path, casatools: Any, np: Any) -> dict[str, Any]:
    if not (c_cal.is_dir() and n_cal.is_dir()):
        return {"casa_exists": c_cal.is_dir(), "native_exists": n_cal.is_dir(), "passed": False}
    return compare_caltable(c_cal, n_cal, casatools, np, nrms_limit=NRMS_LIMIT)


def compare_alma_m100_band3_singledish(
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
    first_ms = f"{TP_ASDMS[0]}.ms"
    ms_reports[first_ms] = _compare_ms_if_present(
        casa_dir / first_ms,
        native_dir / first_ms,
        casatools,
        np,
        columns=("DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        align_by_key=True,
    )
    all_passed &= bool(ms_reports[first_ms]["passed"])

    for uid in TP_ASDMS:
        bl_name = f"{uid}.ms.bl"
        rep = _compare_ms_if_present(
            casa_dir / bl_name,
            native_dir / bl_name,
            casatools,
            np,
            columns=("DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        )
        ms_reports[bl_name] = rep
        all_passed &= bool(rep["passed"])

    caltables: dict[str, Any] = {}
    tsys_name = f"{TP_ASDMS[0]}.ms.tsys"
    caltables[tsys_name] = _compare_cal_if_present(casa_dir / tsys_name, native_dir / tsys_name, casatools, np)
    all_passed &= bool(caltables[tsys_name]["passed"])
    for uid in TP_ASDMS:
        for suf in ("nlc", "jy"):
            cname = f"{uid}.ms.{suf}"
            rep = _compare_cal_if_present(casa_dir / cname, native_dir / cname, casatools, np)
            caltables[cname] = rep
            all_passed &= bool(rep["passed"])

    images: dict[str, Any] = {}
    for im_name in (
        "M100_TP_CO_cube.spw3.image.image",
        "M100_TP_CO_cube.spw3.image.weight",
        "M100_TP_CO_cube.spw3.image.bl",
        "M100_TP_CO_cube.spw3.image.integ",
    ):
        c_im, n_im = casa_dir / im_name, native_dir / im_name
        if c_im.is_dir() and n_im.is_dir():
            rep = compare_sim_deterministic_image(c_im, n_im, casatools, np, nrms_limit=NRMS_LIMIT)
        else:
            rep = {"casa_exists": c_im.is_dir(), "native_exists": n_im.is_dir(), "passed": False}
        images[im_name] = rep
        all_passed &= bool(rep["passed"])

    c_sum, n_sum = _read_json(casa_dir / "summary.json"), _read_json(native_dir / "summary.json")
    imstat_checks: dict[str, Any] = {}
    for key in set(c_sum.get("imstat", {})) | set(n_sum.get("imstat", {})):
        diffs = _compare_dict_numbers(n_sum.get("imstat", {}).get(key, {}), c_sum.get("imstat", {}).get(key, {}))
        imstat_checks[key] = {"passed": not diffs, "diffs": diffs}
        all_passed &= not diffs

    pngs = _compare_plots(casa_dir, native_dir, plots_dir, rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())
    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "images": images,
        "imstat": imstat_checks,
        "pngs": pngs,
    }


def compare_alma_m100_data_weights(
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
    for ms_name in (
        "M100_12m_CO.ms",
        "M100_7m_CO.ms",
        "M100_combine_CO.ms",
        "M100_Band3_12m_CalibratedData.ms",
        "M100_Band3_7m_CalibratedData.ms",
        "M100_Intcombo_0.193.ms",
        "M100_Band3_statwt.ms",
    ):
        rep = compare_deterministic_ms(
            casa_dir / ms_name,
            native_dir / ms_name,
            casatools,
            np,
            columns=("DATA", "WEIGHT", "SIGMA"),
            align_by_key=True,
            check_all_samples=True,
        )
        ms_reports[ms_name] = rep
        all_passed &= bool(rep["passed"])

    points = {
        name: compare_overlay_points(casa_dir, native_dir, name, count, exact_y=True)
        for name, count in (("weights_12m.txt", 414120), ("weights_7m.txt", 77554))
    }
    all_passed &= all(item["passed"] for item in points.values())
    pngs = _compare_plots(casa_dir, native_dir, plots_dir, rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())
    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "overlay_points": points,
        "pngs": pngs,
    }


def compare_alma_m100_band3_combine(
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
    for ms_name in ("M100_12m_CO.ms", "M100_7m_CO.ms"):
        rep = _compare_ms_if_present(
            casa_dir / ms_name,
            native_dir / ms_name,
            casatools,
            np,
            columns=("DATA", "WEIGHT", "SIGMA"),
        )
        ms_reports[ms_name] = rep
        all_passed &= bool(rep["passed"])

    images: dict[str, Any] = {}
    tclean_suffixes = (".image", ".model", ".pb", ".psf", ".residual", ".sumwt", ".image.pbcor", ".mask")
    for rel in discover_image_relpaths(casa_dir, native_dir, Path(".")):
        if rel == "M100_TP_CO_cube.spw3.image.bl":
            continue
        c_im, n_im = casa_dir / rel, native_dir / rel
        if not (c_im.is_dir() and n_im.is_dir()):
            rep = {"casa_exists": c_im.is_dir(), "native_exists": n_im.is_dir(), "passed": False}
        elif rel.startswith("M100_combine_CO_cube") and rel.endswith(tclean_suffixes):
            rep = tc.compare_product(n_im, c_im, rel, reader, casatools, np)
        else:
            rep = compare_sim_deterministic_image(c_im, n_im, casatools, np, nrms_limit=NRMS_LIMIT)
        images[rel] = rep
        all_passed &= bool(rep["passed"])

    fits_checks: dict[str, Any] = {}
    for fits_name in (
        "M100_combine_CO_cube.image.fits",
        "M100_combine_CO_cube.pb.fits",
        "M100_combine_CO_cube.image.mom0.fits",
        "M100_combine_CO_cube.image.mom0.pbcor.fits",
        "M100_combine_CO_cube.image.mom1.fits",
    ):
        rep = _compare_fits(casa_dir / fits_name, native_dir / fits_name, casatools, np)
        fits_checks[fits_name] = rep
        all_passed &= bool(rep["passed"])

    c_sum, n_sum = _read_json(casa_dir / "summary.json"), _read_json(native_dir / "summary.json")
    imstat_checks: dict[str, Any] = {}
    for key in set(c_sum.get("imstat", {})) | set(n_sum.get("imstat", {})):
        diffs = _compare_dict_numbers(n_sum.get("imstat", {}).get(key, {}), c_sum.get("imstat", {}).get(key, {}))
        imstat_checks[key] = {"passed": not diffs, "diffs": diffs}
        all_passed &= not diffs

    imhead_checks: dict[str, Any] = {}
    for key in set(c_sum.get("imhead", {})) | set(n_sum.get("imhead", {})):
        diffs = _compare_dict_numbers(n_sum.get("imhead", {}).get(key, {}), c_sum.get("imhead", {}).get(key, {}))
        imhead_checks[key] = {"passed": not diffs, "diffs": diffs}
        all_passed &= not diffs

    pngs = _compare_plots(casa_dir, native_dir, plots_dir, rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())
    return {
        "oracle": f"CASA {casatools.version_string()}",
        "passed": bool(all_passed),
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "images": images,
        "fits": fits_checks,
        "imstat": imstat_checks,
        "imhead": imhead_checks,
        "pngs": pngs,
    }
