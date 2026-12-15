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
    compare_sim_deterministic_image,
    discover_image_relpaths,
)
from compare_tranche3 import _compare_dict_numbers, _compare_plots, _read_json

NRMS_LIMIT = 1e-3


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


def _compare_ms_sorted_by_ddid(
    c_ms: Path,
    n_ms: Path,
    casatools: Any,
    np: Any,
    *,
    columns: tuple[str, ...],
    nrms_limit: float = NRMS_LIMIT,
    time_atol_s: float = 2e-6,
) -> dict[str, Any]:
    """Compare multi-SPW or reordered MSs chunked per DATA_DESC_ID sorted by TIME, ANTENNA1, ANTENNA2."""
    if not (c_ms.is_dir() and n_ms.is_dir()):
        return {"casa_exists": c_ms.is_dir(), "native_exists": n_ms.is_dir(), "passed": False}

    tb_c = casatools.table()
    tb_n = casatools.table()
    tb_c.open(str(c_ms))
    tb_n.open(str(n_ms))
    try:
        c_rows = int(tb_c.nrows())
        n_rows = int(tb_n.nrows())
        c_names = set(tb_c.colnames())
        n_names = set(tb_n.colnames())
        c_cols_present = [col for col in columns if col in c_names]
        n_cols_present = [col for col in columns if col in n_names]
        if c_rows != n_rows or set(c_cols_present) != set(n_cols_present):
            return {"rows": c_rows, "native_rows": n_rows, "passed": False}

        c_dd_all = np.asarray(tb_c.getcol("DATA_DESC_ID"))
        n_dd_all = np.asarray(tb_n.getcol("DATA_DESC_ID"))
        c_a1_all = np.asarray(tb_c.getcol("ANTENNA1"))
        n_a1_all = np.asarray(tb_n.getcol("ANTENNA1"))
        c_a2_all = np.asarray(tb_c.getcol("ANTENNA2"))
        n_a2_all = np.asarray(tb_n.getcol("ANTENNA2"))
        row_order_equal = bool(
            np.array_equal(c_dd_all, n_dd_all)
            and np.array_equal(c_a1_all, n_a1_all)
            and np.array_equal(c_a2_all, n_a2_all)
        )

        c_ddids = sorted({int(x) for x in np.unique(c_dd_all)})
        n_ddids = sorted({int(x) for x in np.unique(n_dd_all)})
        if c_ddids != n_ddids:
            return {"rows": c_rows, "native_rows": n_rows, "ddids_equal": False, "passed": False}

        flag_diff = 0
        rflag_diff = 0
        common_unflagged = 0
        time_max_abs = 0.0
        uvw_max_abs = 0.0
        diff_sq_sum: dict[str, float] = {col: 0.0 for col in c_cols_present}
        ref_sq_sum: dict[str, float] = {col: 0.0 for col in c_cols_present}
        any_diff: dict[str, bool] = {col: False for col in c_cols_present}
        non_finite = False

        for ddid in c_ddids:
            sc = tb_c.query(f"DATA_DESC_ID=={ddid}", sortlist="TIME, ANTENNA1, ANTENNA2")
            sn = tb_n.query(f"DATA_DESC_ID=={ddid}", sortlist="TIME, ANTENNA1, ANTENNA2")
            try:
                sub_c_rows = int(sc.nrows())
                sub_n_rows = int(sn.nrows())
                if sub_c_rows != sub_n_rows:
                    return {
                        "rows": c_rows,
                        "native_rows": n_rows,
                        "ddid": ddid,
                        "ddid_rows": sub_c_rows,
                        "native_ddid_rows": sub_n_rows,
                        "passed": False,
                    }
                if sub_c_rows == 0:
                    continue
                cell_elems = int(np.asarray(sc.getcell("FLAG", 0)).size)
                chunk_rows = max(256, min(50_000, 2_000_000 // max(1, cell_elems)))
                for start in range(0, sub_c_rows, chunk_rows):
                    nrow = min(chunk_rows, sub_c_rows - start)
                    c_flag = np.asarray(sc.getcol("FLAG", startrow=start, nrow=nrow))
                    n_flag = np.asarray(sn.getcol("FLAG", startrow=start, nrow=nrow))
                    if c_flag.shape != n_flag.shape:
                        return {"rows": c_rows, "native_rows": n_rows, "ddid": ddid, "passed": False}
                    c_rflag = np.asarray(sc.getcol("FLAG_ROW", startrow=start, nrow=nrow))
                    n_rflag = np.asarray(sn.getcol("FLAG_ROW", startrow=start, nrow=nrow))
                    c_time = np.asarray(sc.getcol("TIME", startrow=start, nrow=nrow), dtype=np.float64)
                    n_time = np.asarray(sn.getcol("TIME", startrow=start, nrow=nrow), dtype=np.float64)
                    c_uvw = np.asarray(sc.getcol("UVW", startrow=start, nrow=nrow), dtype=np.float64)
                    n_uvw = np.asarray(sn.getcol("UVW", startrow=start, nrow=nrow), dtype=np.float64)

                    flag_diff += int(np.count_nonzero(c_flag != n_flag))
                    rflag_diff += int(np.count_nonzero(c_rflag != n_rflag))
                    if c_time.size:
                        time_max_abs = max(time_max_abs, float(np.max(np.abs(n_time - c_time))))
                    if c_uvw.size:
                        uvw_max_abs = max(uvw_max_abs, float(np.max(np.abs(n_uvw - c_uvw))))

                    valid = ~(c_flag | n_flag)
                    common_unflagged += int(np.count_nonzero(valid))
                    row_valid = (
                        ~np.all(c_flag | n_flag, axis=(0, 1)) if c_flag.ndim == 3 else np.ones(nrow, dtype=bool)
                    )
                    for col in c_cols_present:
                        c_arr = np.asarray(sc.getcol(col, startrow=start, nrow=nrow))
                        n_arr = np.asarray(sn.getcol(col, startrow=start, nrow=nrow))
                        if c_arr.shape != n_arr.shape:
                            return {"rows": c_rows, "native_rows": n_rows, "ddid": ddid, "passed": False}
                        if c_arr.shape == c_flag.shape:
                            if not np.any(valid):
                                continue
                            c_sel = np.asarray(c_arr[valid], dtype=np.complex128)
                            n_sel = np.asarray(n_arr[valid], dtype=np.complex128)
                        else:
                            if not np.any(row_valid):
                                continue
                            c_sel = np.asarray(c_arr[..., row_valid], dtype=np.complex128)
                            n_sel = np.asarray(n_arr[..., row_valid], dtype=np.complex128)
                        if not np.all(np.isfinite(c_sel)) or not np.all(np.isfinite(n_sel)):
                            non_finite = True
                            continue
                        delta = n_sel - c_sel
                        diff_sq_sum[col] += float(np.sum(delta.real * delta.real + delta.imag * delta.imag))
                        ref_sq_sum[col] += float(np.sum(c_sel.real * c_sel.real + c_sel.imag * c_sel.imag))
                        if not any_diff[col] and np.any(delta != 0):
                            any_diff[col] = True
            finally:
                sc.close()
                sn.close()
    finally:
        tb_c.close()
        tb_n.close()

    if non_finite:
        raise AssertionError("non-finite values in MS column")

    col_nrms: dict[str, float] = {}
    cols_ok = True
    for col in c_cols_present:
        denom = float(np.sqrt(ref_sq_sum[col]))
        num = float(np.sqrt(diff_sq_sum[col]))
        nrms = num / denom if denom > 0.0 else (0.0 if not any_diff[col] else float("inf"))
        col_nrms[col] = nrms
        cols_ok &= nrms <= nrms_limit

    passed = (
        flag_diff == 0
        and rflag_diff == 0
        and time_max_abs <= time_atol_s
        and cols_ok
    )
    return {
        "rows": c_rows,
        "native_rows": n_rows,
        "row_order_equal": row_order_equal,
        "flag_disagreements": flag_diff,
        "flag_row_disagreements": rflag_diff,
        "common_unflagged_samples": common_unflagged,
        "time_max_abs_s": time_max_abs,
        "uvw_max_abs_m": uvw_max_abs,
        "column_nrms": col_nrms,
        "passed": bool(passed),
    }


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

    images, imgs_ok = _compare_tclean_discovered(casa_dir, native_dir, casatools, np)
    all_passed &= imgs_ok

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "vla_self_calibration",
        "listobs": listobs_rep,
        "snr_stats": snr_rep,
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
        "3C129.ms": _compare_ms_sorted_by_ddid(
            casa_dir / "3C129.ms",
            native_dir / "3C129.ms",
            casatools,
            np,
            columns=("DATA", "WEIGHT", "SIGMA"),
        ),
        "3C129_pband.ms": _compare_ms_sorted_by_ddid(
            casa_dir / "3C129_pband.ms",
            native_dir / "3C129_pband.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
        "3C129_pband_target.ms": _compare_ms_sorted_by_ddid(
            casa_dir / "3C129_pband_target.ms",
            native_dir / "3C129_pband_target.ms",
            casatools,
            np,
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

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "vla_3c129_pband_continuum",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "images": images,
        "pngs": pngs,
        "casa_summary": _read_json(casa_dir / "summary.json"),
        "native_summary": _read_json(native_dir / "summary.json"),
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
