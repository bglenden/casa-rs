#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Shared C++ casatools comparison helpers for Tranche 2+ tutorials."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any


def nrms(actual: Any, expected: Any) -> float:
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


def task_errors(casa_dir: Path, native_dir: Path) -> dict[str, str]:
    """A caught exception is still a failed step, even if both engines raised it."""
    errors = {}
    for engine, root in (("casa", casa_dir), ("native", native_dir)):
        path = root / "summary.json"
        if not path.is_file():
            continue  # Some simulation guides only publish products.
        summary = json.loads(path.read_text(encoding="utf-8"))
        for group in ("task_gaps", "plotms_errors"):
            for name, detail in summary.get(group, {}).items():
                errors[f"{engine}/{group}/{name}"] = detail
    return errors


def _listobs_counts(summary: dict[str, Any], keys: tuple[str, ...]) -> dict[str, dict[str, int]]:
    counts = {}
    for key in keys:
        value = summary.get(key)
        if not isinstance(value, dict) or not value:
            return {}
        # M100 saves one dictionary per measurement set.
        datasets = {key: value} if "nfields" in value else value
        for name, record in datasets.items():
            if not isinstance(record, dict):
                return {}
            row = {
                "fields": record.get("nfields"),
                "scans": sum(k.startswith("scan_") for k in record),
                "rows": record.get("numrecords"),
            }
            if not all(type(count) is int and count > 0 for count in row.values()):
                return {}
            counts[name] = row
    return counts


def compare_listobs_summary(
    casa_dir: Path, native_dir: Path, *, keys: tuple[str, ...] = ("listobs",)
) -> dict[str, Any]:
    """Compare every nonempty observation, refusing missing or placeholder totals."""
    casa, native = (
        _listobs_counts(json.loads((d / "summary.json").read_text(encoding="utf-8")), keys)
        for d in (casa_dir, native_dir)
    )
    return {"casa": casa, "native": native, "passed": bool(casa) and casa == native}


def compare_caltable(
    casa_cal: Path,
    native_cal: Path,
    casatools: Any,
    np: Any,
    *,
    nrms_limit: float = 1e-3,
) -> dict[str, Any]:
    """Compare FLAG and CPARAM columns of two CASA caltables via casatools.table."""
    tb = casatools.table()
    tb.open(str(casa_cal))
    c_rows = int(tb.nrows())
    c_cols = set(tb.colnames())
    val_col = "CPARAM" if "CPARAM" in c_cols else "FPARAM"
    c_flag = np.asarray(tb.getcol("FLAG"))
    c_cparam = np.asarray(tb.getcol(val_col))
    has_snr = "SNR" in c_cols
    c_snr = np.asarray(tb.getcol("SNR")) if has_snr else None
    tb.close()

    tb.open(str(native_cal))
    n_rows = int(tb.nrows())
    n_cols = set(tb.colnames())
    if val_col not in n_cols:
        tb.close()
        return {"rows": c_rows, "native_rows": n_rows, "passed": False}
    n_flag = np.asarray(tb.getcol("FLAG"))
    n_cparam = np.asarray(tb.getcol(val_col))
    n_snr = np.asarray(tb.getcol("SNR")) if has_snr and "SNR" in n_cols else None
    tb.close()

    rows_equal = c_rows == n_rows and c_flag.shape == n_flag.shape and c_cparam.shape == n_cparam.shape
    if not rows_equal:
        return {
            "casa_rows": c_rows,
            "native_rows": n_rows,
            "rows_equal": False,
            "passed": False,
        }

    flag_disagreements = int(np.count_nonzero(c_flag != n_flag))
    common_valid = ~(c_flag | n_flag)
    cparam_err = nrms(n_cparam[common_valid], c_cparam[common_valid]) if np.any(common_valid) else 0.0
    report: dict[str, Any] = {
        "rows": c_rows,
        "flag_disagreements": flag_disagreements,
        "common_unflagged_samples": int(np.count_nonzero(common_valid)),
        "cparam_nrms": cparam_err,
        "passed": bool(flag_disagreements == 0 and cparam_err <= nrms_limit),
    }
    if c_snr is not None and n_snr is not None and np.any(common_valid):
        report["snr_nrms"] = nrms(n_snr[common_valid], c_snr[common_valid])
    return report


def is_casa_image_dir(path: Path) -> bool:
    info_file = path / "table.info"
    if not (path.is_dir() and (path / "table.dat").is_file() and info_file.is_file()):
        return False
    try:
        return "Type = Image" in info_file.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return False


def compare_sim_deterministic_image(
    casa_path: Path,
    native_path: Path,
    casatools: Any,
    np: Any,
    *,
    nrms_limit: float = 1e-3,
) -> dict[str, Any]:
    """Compare deterministic simulation images (including 2D .flat images without spectral axes)."""
    ia = casatools.image()
    ia.open(str(casa_path))
    ca = np.asarray(ia.getchunk(), dtype=np.float64)
    cm = np.asarray(ia.getchunk(getmask=True), dtype=bool)
    cu = ia.brightnessunit()
    ccs = ia.coordsys()
    c_ref = np.asarray(ccs.referencevalue()["numeric"], dtype=np.float64)
    c_inc = np.asarray(ccs.increment()["numeric"], dtype=np.float64)
    ccs.done()
    ia.done()

    ia.open(str(native_path))
    na = np.asarray(ia.getchunk(), dtype=np.float64)
    nm = np.asarray(ia.getchunk(getmask=True), dtype=bool)
    nu = ia.brightnessunit()
    ncs = ia.coordsys()
    n_ref = np.asarray(ncs.referencevalue()["numeric"], dtype=np.float64)
    n_inc = np.asarray(ncs.increment()["numeric"], dtype=np.float64)
    ncs.done()
    ia.done()

    if ca.shape != na.shape:
        return {"shape_equal": False, "passed": False}
    mask_mismatch = int(np.count_nonzero(cm != nm))
    valid = cm & nm
    finite = bool(valid.any() and np.all(np.isfinite(ca[cm])) and np.all(np.isfinite(na[nm])))
    if not finite:
        return {"shape_equal": True, "mask_mismatch": mask_mismatch, "finite": False, "passed": False}

    av, bv = na[valid], ca[valid]
    err = nrms(av, bv)
    if casa_path.name.endswith(".sumwt"):
        scale = float(np.max(np.abs(bv))) if bv.size else 0.0
        numeric = bool(np.max(np.abs(av - bv)) <= 5e-5 * scale) if scale > 0 else err == 0.0
    else:
        numeric = err <= nrms_limit
    coord_ok = bool(c_ref.shape == n_ref.shape and np.allclose(c_ref, n_ref, rtol=1e-5, atol=1e-6) and np.allclose(c_inc, n_inc, rtol=1e-5, atol=1e-9))
    unit_ok = cu == nu
    passed = bool(numeric and mask_mismatch == 0 and unit_ok and coord_ok)
    return {
        "shape_equal": True,
        "mask_mismatch": mask_mismatch,
        "finite": True,
        "nrms": err,
        "unit_ok": unit_ok,
        "coord_ok": coord_ok,
        "passed": passed,
    }


def inspect_native_only_image(native_path: Path, casatools: Any, np: Any, *, reason: str) -> dict[str, Any]:
    """Validate an image produced only on casa-rs when CASA hits an upstream crash."""
    if not is_casa_image_dir(native_path):
        return {"casa_exists": False, "native_exists": False, "passed": False}
    ia = casatools.image()
    ia.open(str(native_path))
    na = np.asarray(ia.getchunk(), dtype=np.float64)
    nm = np.asarray(ia.getchunk(getmask=True), dtype=bool)
    ia.done()
    valid = na[nm]
    finite = bool(nm.any() and np.all(np.isfinite(valid)))
    peak = float(np.max(np.abs(valid))) if valid.size else 0.0
    return {
        "casa_exists": False,
        "native_exists": True,
        "finite": finite,
        "peak_native": peak,
        "known_casa_bug": reason,
        "passed": bool(finite and peak > 0.0),
    }


def discover_image_relpaths(casa_dir: Path, native_dir: Path, root_rel: Path) -> list[str]:
    """Return sorted relative CASA image directories under root_rel."""
    names: set[str] = set()
    for base in (casa_dir / root_rel, native_dir / root_rel):
        if not base.is_dir():
            continue
        for child in base.iterdir():
            if is_casa_image_dir(child):
                names.add((root_rel / child.name).as_posix())
    return sorted(names)


def discover_ms_relpaths(casa_dir: Path, native_dir: Path, root_rel: Path) -> list[str]:
    names: set[str] = set()
    for base in (casa_dir / root_rel, native_dir / root_rel):
        if not base.is_dir():
            continue
        for child in base.iterdir():
            if child.is_dir() and child.name.endswith(".ms"):
                names.add((root_rel / child.name).as_posix())
    return sorted(names)


def compare_stochastic_image(
    casa_path: Path,
    native_path: Path,
    casatools: Any,
    np: Any,
    *,
    rel_rms_tol: float = 0.25,
) -> dict[str, Any]:
    """Compare stochastic thermal-noise simulation images by validity mask and RMS/peak."""
    ia = casatools.image()
    ia.open(str(casa_path))
    ca = np.asarray(ia.getchunk(), dtype=np.float64)
    cm = np.asarray(ia.getchunk(getmask=True), dtype=bool)
    cu = ia.brightnessunit()
    ia.done()

    ia.open(str(native_path))
    na = np.asarray(ia.getchunk(), dtype=np.float64)
    nm = np.asarray(ia.getchunk(getmask=True), dtype=bool)
    nu = ia.brightnessunit()
    ia.done()

    if ca.shape != na.shape:
        return {"shape_equal": False, "passed": False}

    mask_mismatch = int(np.count_nonzero(cm != nm))
    valid = cm & nm
    c_vals = ca[valid]
    n_vals = na[valid]
    finite = bool(np.all(np.isfinite(c_vals)) and np.all(np.isfinite(n_vals)))
    c_rms = float(np.sqrt(np.mean(c_vals**2))) if c_vals.size else 0.0
    n_rms = float(np.sqrt(np.mean(n_vals**2))) if n_vals.size else 0.0
    rel_rms_diff = abs(n_rms - c_rms) / max(c_rms, 1e-12)
    c_peak = float(np.max(np.abs(c_vals))) if c_vals.size else 0.0
    n_peak = float(np.max(np.abs(n_vals))) if n_vals.size else 0.0
    err = nrms(n_vals, c_vals) if valid.any() else 0.0
    # SNR-thresholded masks (.mask, .alpha, .alpha.error) vary under independent thermal noise RNG
    strict_mask = not casa_path.name.endswith((".mask", ".alpha", ".alpha.error"))
    mask_ok = mask_mismatch == 0 if strict_mask else bool(valid.any())
    passed = finite and mask_ok and (cu == nu or (casa_path.name.endswith(".fidelity") and nu == "")) and rel_rms_diff <= rel_rms_tol
    return {
        "shape_equal": True,
        "mask_mismatch": mask_mismatch,
        "unit_ok": cu == nu,
        "finite": finite,
        "nrms": err,
        "rms_casa": c_rms,
        "rms_native": n_rms,
        "rel_rms_diff": rel_rms_diff,
        "peak_casa": c_peak,
        "peak_native": n_peak,
        "passed": bool(passed),
    }


def compare_deterministic_ms(
    casa_ms: Path,
    native_ms: Path,
    casatools: Any,
    np: Any,
    *,
    columns: tuple[str, ...] = ("DATA", "WEIGHT", "SIGMA"),
    nrms_limit: float = 1e-3,
    time_atol_s: float = 2e-6,
    chunk_rows: int = 250_000,
) -> dict[str, Any]:
    """Compare deterministic MS columns via streamed row chunks to bound RAM on multi-GB MSs."""
    tb_c = casatools.table()
    tb_n = casatools.table()
    tb_c.open(str(casa_ms))
    tb_n.open(str(native_ms))
    try:
        c_rows = int(tb_c.nrows())
        n_rows = int(tb_n.nrows())
        c_names = set(tb_c.colnames())
        n_names = set(tb_n.colnames())
        c_cols_present = [col for col in columns if col in c_names]
        n_cols_present = [col for col in columns if col in n_names]
        if c_rows != n_rows or set(c_cols_present) != set(n_cols_present):
            return {"rows": c_rows, "native_rows": n_rows, "passed": False}

        if c_rows > 0:
            cell_elems = int(np.asarray(tb_c.getcell("FLAG", 0)).size)
            chunk_rows = max(256, min(chunk_rows, 2_000_000 // max(1, cell_elems)))

        flag_diff = 0
        rflag_diff = 0
        common_unflagged = 0
        time_max_abs = 0.0
        uvw_max_abs = 0.0
        diff_sq_sum: dict[str, float] = {col: 0.0 for col in c_cols_present}
        ref_sq_sum: dict[str, float] = {col: 0.0 for col in c_cols_present}
        any_diff: dict[str, bool] = {col: False for col in c_cols_present}
        non_finite = False

        for start in range(0, c_rows, chunk_rows):
            nrow = min(chunk_rows, c_rows - start)
            c_flag = np.asarray(tb_c.getcol("FLAG", startrow=start, nrow=nrow))
            n_flag = np.asarray(tb_n.getcol("FLAG", startrow=start, nrow=nrow))
            if c_flag.shape != n_flag.shape:
                return {"rows": c_rows, "native_rows": n_rows, "passed": False}
            c_rflag = np.asarray(tb_c.getcol("FLAG_ROW", startrow=start, nrow=nrow))
            n_rflag = np.asarray(tb_n.getcol("FLAG_ROW", startrow=start, nrow=nrow))
            c_time = np.asarray(tb_c.getcol("TIME", startrow=start, nrow=nrow), dtype=np.float64)
            n_time = np.asarray(tb_n.getcol("TIME", startrow=start, nrow=nrow), dtype=np.float64)
            c_uvw = np.asarray(tb_c.getcol("UVW", startrow=start, nrow=nrow), dtype=np.float64)
            n_uvw = np.asarray(tb_n.getcol("UVW", startrow=start, nrow=nrow), dtype=np.float64)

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
                c_arr = np.asarray(tb_c.getcol(col, startrow=start, nrow=nrow))
                n_arr = np.asarray(tb_n.getcol(col, startrow=start, nrow=nrow))
                if c_arr.shape != n_arr.shape:
                    return {"rows": c_rows, "native_rows": n_rows, "passed": False}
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
        tb_c.close()
        tb_n.close()

    if non_finite:
        raise AssertionError("non-finite values in MS column")

    col_nrms: dict[str, float] = {}
    for col in c_cols_present:
        denom_sq = ref_sq_sum[col]
        diff_sq = diff_sq_sum[col]
        if denom_sq > 0.0:
            col_nrms[col] = math.sqrt(diff_sq / denom_sq)
        else:
            col_nrms[col] = 0.0 if not any_diff[col] else math.inf

    passed = (
        flag_diff == 0
        and rflag_diff == 0
        and time_max_abs <= time_atol_s
        and all(v <= nrms_limit for v in col_nrms.values())
    )
    return {
        "rows": c_rows,
        "flag_disagreements": flag_diff,
        "row_flag_disagreements": rflag_diff,
        "common_unflagged_samples": common_unflagged,
        "time_max_abs_s": time_max_abs,
        "uvw_max_m": uvw_max_abs,
        "nrms": col_nrms,
        "passed": bool(passed),
    }


def compare_stochastic_ms(
    casa_ms: Path,
    native_ms: Path,
    casatools: Any,
    np: Any,
    *,
    rel_rms_tol: float = 0.25,
) -> dict[str, Any]:
    """Compare noisy MeasurementSets by row/flag parity and DATA RMS magnitude."""
    tb = casatools.table()
    tb.open(str(casa_ms))
    c_rows = int(tb.nrows())
    c_flag = np.asarray(tb.getcol("FLAG"))
    c_data = np.asarray(tb.getcol("DATA"))
    tb.close()

    tb.open(str(native_ms))
    n_rows = int(tb.nrows())
    n_flag = np.asarray(tb.getcol("FLAG"))
    n_data = np.asarray(tb.getcol("DATA"))
    tb.close()

    if c_rows != n_rows or c_flag.shape != n_flag.shape or c_data.shape != n_data.shape:
        return {"rows": c_rows, "native_rows": n_rows, "passed": False}

    flag_diff = int(np.count_nonzero(c_flag != n_flag))
    valid = ~(c_flag | n_flag)
    c_vals = c_data[valid]
    n_vals = n_data[valid]
    c_rms = float(np.sqrt(np.mean(np.abs(c_vals) ** 2))) if c_vals.size else 0.0
    n_rms = float(np.sqrt(np.mean(np.abs(n_vals) ** 2))) if n_vals.size else 0.0
    rel_rms_diff = abs(n_rms - c_rms) / max(c_rms, 1e-12)
    passed = flag_diff == 0 and rel_rms_diff <= rel_rms_tol
    return {
        "rows": c_rows,
        "flag_disagreements": flag_diff,
        "common_unflagged_samples": int(np.count_nonzero(valid)),
        "rms_casa": c_rms,
        "rms_native": n_rms,
        "rel_rms_diff": rel_rms_diff,
        "passed": bool(passed),
    }
