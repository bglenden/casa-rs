#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Tranche 5 tutorial parity comparators (VLA 3C75 Polarization, Selfcal, 3C129 P-band, MG0414 P-band Line)."""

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
from compare_tranche3 import _compare_dict_numbers, _compare_plots, _read_json

NRMS_LIMIT = 1e-3
OPTIONAL_3C129_PLOTS = ("3C129_pband_plotants.png",)


def _split_optional_plots(
    all_pngs: dict[str, dict[str, Any]],
    optional_names: tuple[str, ...],
    native_summary: dict[str, Any],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Separate optional/deferred figures (e.g., 3C129 plotants antenna map) from paired plots."""
    deferred = native_summary.get("deferred")
    deferred_map = deferred if isinstance(deferred, dict) else {}
    paired: dict[str, dict[str, Any]] = {}
    optional: dict[str, dict[str, Any]] = {}
    for rel, info in all_pngs.items():
        if rel in optional_names:
            entry = dict(info)
            entry["optional"] = True
            if not entry.get("native_exists") and "plotants" in deferred_map:
                entry["deferred"] = str(deferred_map["plotants"])
            optional[rel] = entry
        else:
            paired[rel] = info
    return paired, optional


def _compare_ms_if_present(
    c_ms: Path,
    n_ms: Path,
    casatools: Any,
    np: Any,
    *,
    columns: tuple[str, ...],
) -> dict[str, Any]:
    if not (c_ms.is_dir() and n_ms.is_dir()):
        return {"casa_exists": c_ms.is_dir(), "native_exists": n_ms.is_dir(), "passed": False}
    return compare_deterministic_ms(c_ms, n_ms, casatools, np, columns=columns, nrms_limit=NRMS_LIMIT)


def _compare_cal_if_present(c_cal: Path, n_cal: Path, casatools: Any, np: Any) -> dict[str, Any]:
    if not (c_cal.is_dir() and n_cal.is_dir()):
        return {"casa_exists": c_cal.is_dir(), "native_exists": n_cal.is_dir(), "passed": False}
    return compare_caltable(c_cal, n_cal, casatools, np, nrms_limit=NRMS_LIMIT)


def _compare_tclean_discovered(
    casa_dir: Path,
    native_dir: Path,
    casatools: Any,
    np: Any,
    *,
    skip_suffixes: tuple[str, ...] = (),
) -> tuple[dict[str, Any], bool]:
    images: dict[str, Any] = {}
    all_passed = True
    c_imgs = [
        rel
        for rel in discover_image_relpaths(casa_dir, native_dir, Path("."))
        if (casa_dir / rel).is_dir() and not any(rel.endswith(suf) or suf in rel for suf in skip_suffixes)
    ]
    for rel in c_imgs:
        c_img = casa_dir / rel
        n_img = native_dir / rel
        if not n_img.is_dir():
            images[rel] = {"casa_exists": True, "native_exists": False, "passed": False}
            all_passed = False
            continue
        try:
            rep = compare_sim_deterministic_image(c_img, n_img, casatools, np, nrms_limit=NRMS_LIMIT)
        except Exception as exc:
            rep = {
                "casa_exists": True,
                "native_exists": True,
                "error": f"{type(exc).__name__}: {exc}",
                "passed": False,
            }
        images[rel] = rep
        all_passed &= bool(rep["passed"])
    return images, all_passed


def compare_vla_3c75_polarization(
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
        "TDRW0001_calibrated.ms": _compare_ms_if_present(
            casa_dir / "TDRW0001_calibrated.ms",
            native_dir / "TDRW0001_calibrated.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
        "3C75.ms": _compare_ms_if_present(
            casa_dir / "3C75.ms",
            native_dir / "3C75.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
    }
    all_passed &= all(bool(r["passed"]) for r in ms_reports.values())

    cal_names = (
        "TDRW0001_calibrated.Kcross_mbd",
        "TDRW0001_calibrated.Kcross_sbd",
        "TDRW0001_calibrated.Df",
        "TDRW0001_calibrated.DfQU",
        "TDRW0001_calibrated.Xf",
        "3C75.ScG0",
        "3C75.ScB0",
    )
    caltables = {name: _compare_cal_if_present(casa_dir / name, native_dir / name, casatools, np) for name in cal_names}
    all_passed &= all(bool(r["passed"]) for r in caltables.values())

    # Skip Phase-1.1 optional widebandpbcor/rmfit outputs & input mask dirs from deterministic image parity
    images, imgs_ok = _compare_tclean_discovered(
        casa_dir,
        native_dir,
        casatools,
        np,
        skip_suffixes=(".mask", ".pbcor.", "_rm.image", "polimg"),
    )
    all_passed &= imgs_ok

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "vla_3c75_polarization",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "images": images,
        "pngs": pngs,
        "casa_summary": _read_json(casa_dir / "summary.json"),
        "native_summary": _read_json(native_dir / "summary.json"),
        "passed": bool(all_passed),
    }


def compare_vla_self_calibration(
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
        "obj.ms": _compare_ms_if_present(
            casa_dir / "obj.ms",
            native_dir / "obj.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
        "obj_selfcal.ms": _compare_ms_if_present(
            casa_dir / "obj_selfcal.ms",
            native_dir / "obj_selfcal.ms",
            casatools,
            np,
            columns=("DATA", "WEIGHT", "SIGMA"),
        ),
    }
    all_passed &= all(bool(r["passed"]) for r in ms_reports.values())

    cal_names = (
        "selfcal_initial.tb",
        "selfcal_combine_pol_solint_3.tb",
        "selfcal_combine_pol_solint_6.tb",
        "selfcal_combine_pol_solint_12.tb",
        "selfcal_combine_pol_solint_24.tb",
        "selfcal_combine_pol_solint_48.tb",
        "selfcal_combine_pol_solint_96.tb",
        "selfcal_combine_pol_solint_12_minsnr_6.tb",
    )
    caltables = {name: _compare_cal_if_present(casa_dir / name, native_dir / name, casatools, np) for name in cal_names}
    all_passed &= all(bool(r["passed"]) for r in caltables.values())

    c_sum = _read_json(casa_dir / "summary.json")
    n_sum = _read_json(native_dir / "summary.json")
    snr_errs = _compare_dict_numbers(
        n_sum.get("snr_stats", {}),
        c_sum.get("snr_stats", {}),
        rtol=1e-2,
        atol=0.25,
    )
    snr_rep = {"errors": snr_errs, "passed": len(snr_errs) == 0}
    all_passed &= bool(snr_rep["passed"])

    points = {
        name: compare_overlay_points(casa_dir, native_dir, name, count)
        for name, count in (("phase_3s.txt", 174), ("phase_96s.txt", 6))
    }
    all_passed &= all(item["passed"] for item in points.values())
    images, imgs_ok = _compare_tclean_discovered(casa_dir, native_dir, casatools, np)
    all_passed &= imgs_ok

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "vla_self_calibration",
        "listobs": listobs_rep,
        "snr_stats": snr_rep,
        "overlay_points": points,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "images": images,
        "pngs": pngs,
        "casa_summary": c_sum,
        "native_summary": n_sum,
        "passed": bool(all_passed),
    }


def compare_vla_3c129_pband_continuum(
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
        "3C129.ms": compare_deterministic_ms(
            casa_dir / "3C129.ms",
            native_dir / "3C129.ms",
            casatools,
            np,
            align_by_key=True,
            columns=("DATA", "WEIGHT", "SIGMA"),
        ),
        "3C129_pband.ms": compare_deterministic_ms(
            casa_dir / "3C129_pband.ms",
            native_dir / "3C129_pband.ms",
            casatools,
            np,
            align_by_key=True,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
        "3C129_pband_target.ms": compare_deterministic_ms(
            casa_dir / "3C129_pband_target.ms",
            native_dir / "3C129_pband_target.ms",
            casatools,
            np,
            align_by_key=True,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
    }
    all_passed &= all(bool(r["passed"]) for r in ms_reports.values())

    cal_names = (
        "3C129_pband.antpos",
        "3C129_pband.tecim",
        "3C129_pband.rq",
        "3C129_pband.G0",
        "3C129_pband.K0",
        "3C129_pband.B0",
        "3C129_pband.K1",
        "3C129_pband.B1",
        "3C129_pband.G1",
        "3C129_pband.Gs1",
        "3C129_pband_target.ScG0",
        "3C129_pband_target.ScB0",
    )
    caltables = {name: _compare_cal_if_present(casa_dir / name, native_dir / name, casatools, np) for name in cal_names}
    all_passed &= all(bool(r["passed"]) for r in caltables.values())

    images, imgs_ok = _compare_tclean_discovered(
        casa_dir,
        native_dir,
        casatools,
        np,
        skip_suffixes=("IGS_TEC.im", "IGS_RMS_TEC.im"),
    )
    all_passed &= imgs_ok

    casa_summary = _read_json(casa_dir / "summary.json")
    native_summary = _read_json(native_dir / "summary.json")
    all_pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    pngs, optional_pngs = _split_optional_plots(all_pngs, OPTIONAL_3C129_PLOTS, native_summary)
    all_passed &= all(entry["passed"] for entry in pngs.values())
    for entry in optional_pngs.values():
        if entry.get("native_exists"):
            all_passed &= bool(entry["passed"])

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "vla_3c129_pband_continuum",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "images": images,
        "pngs": pngs,
        "optional_pngs": optional_pngs,
        "casa_summary": casa_summary,
        "native_summary": native_summary,
        "passed": bool(all_passed),
    }


def compare_vla_mg0414_pband_line(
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
        "MG0414_d1_data.ms": _compare_ms_if_present(
            casa_dir / "MG0414_d1_data.ms",
            native_dir / "MG0414_d1_data.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
        "MG0414_d1_calibrated.ms": _compare_ms_if_present(
            casa_dir / "MG0414_d1_calibrated.ms",
            native_dir / "MG0414_d1_calibrated.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
        "MG0414_d1_sc1.ms": _compare_ms_if_present(
            casa_dir / "MG0414_d1_sc1.ms",
            native_dir / "MG0414_d1_sc1.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
        "MG0414_d1_sc2.ms": _compare_ms_if_present(
            casa_dir / "MG0414_d1_sc2.ms",
            native_dir / "MG0414_d1_sc2.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
        "MG0414_d1_sc3ap.ms": _compare_ms_if_present(
            casa_dir / "MG0414_d1_sc3ap.ms",
            native_dir / "MG0414_d1_sc3ap.ms",
            casatools,
            np,
            columns=("DATA", "WEIGHT", "SIGMA"),
        ),
    }
    all_passed &= all(bool(r["passed"]) for r in ms_reports.values())

    cal_names = (
        "antpos.cal",
        "tecim.cal",
        "rq.cal",
        "delays.cal",
        "bpphase.gcal",
        "bandpass.cal",
        "intphase.gcal",
        "scanphase.gcal",
        "amp.gcal",
        "sc1.gcal",
        "sc2.gcal",
        "sc3ap.gcal",
    )
    caltables = {name: _compare_cal_if_present(casa_dir / name, native_dir / name, casatools, np) for name in cal_names}
    all_passed &= all(bool(r["passed"]) for r in caltables.values())

    images, imgs_ok = _compare_tclean_discovered(
        casa_dir,
        native_dir,
        casatools,
        np,
        skip_suffixes=("IGS_TEC.im", "IGS_RMS_TEC.im"),
    )
    all_passed &= imgs_ok

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "vla_mg0414_pband_line",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "images": images,
        "pngs": pngs,
        "casa_summary": _read_json(casa_dir / "summary.json"),
        "native_summary": _read_json(native_dir / "summary.json"),
        "passed": bool(all_passed),
    }
