#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Shared C++ casatools comparison helpers for Tranche 2+ tutorials."""

from __future__ import annotations

import json
import math
from collections.abc import Iterator
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path
from typing import Any

PPDISK_STEM = "psim2/psim2.alma.out20"
VLA_3C391_INPUT_MS = "3c391_ctm_mosaic_10s_spw0.ms"
VLA_3C391_TARGET_MS = "3c391_ctm_mosaic_spw0.ms"
VLA_3C391_IMAGE = "3c391_ctm_spw0_multiscale"
VLA_3C391_PRODUCTS = (
    f"{VLA_3C391_IMAGE}.image",
    f"{VLA_3C391_IMAGE}.pb",
    f"{VLA_3C391_IMAGE}.pbcorimage",
    f"{VLA_3C391_IMAGE}.residual",
    "3c391_ctm_spw0_ms_I.image",
    f"{VLA_3C391_IMAGE}_selfcal1.image",
)
IMSTAT_SCALAR_FIELDS = ("npts", "min", "max", "mean", "median", "rms", "sigma", "sum", "sumsq", "flux")
IMSTAT_POSITION_FIELDS = ("maxpos", "minpos")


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


def compare_overlay_points(
    casa_dir: Path, native_dir: Path, filename: str, expected_rows: int, *, exact_y: bool = False
) -> dict[str, Any]:
    """Check the plotted samples, including order, before comparing the rendered overlay."""
    import numpy as np

    try:
        reference, actual = (
            np.loadtxt(root / filename, usecols=(0, 1), ndmin=2) for root in (casa_dir, native_dir)
        )
    except (ValueError, OSError) as error:
        return {"passed": False, "error": str(error)}
    result = {"rows": len(reference), "native_rows": len(actual), "expected_rows": expected_rows, "passed": False}
    if reference.shape != (expected_rows, 2) or actual.shape != reference.shape:
        return result
    if not np.isfinite(reference).all() or not np.isfinite(actual).all():
        return {**result, "error": "Non-finite PlotMS coordinate"}
    x_equal = bool(np.array_equal(actual[:, 0], reference[:, 0]))
    difference = float(np.max(np.abs(actual[:, 1] - reference[:, 1])))
    y_error = nrms(actual[:, 1], reference[:, 1])
    return {
        **result,
        "x_equal": x_equal,
        "max_y_error": difference,
        "y_nrms": y_error if math.isfinite(y_error) else None,
        "passed": x_equal and (difference == 0 if exact_y else y_error <= 1e-3),
    }


FEATHER_ERROR = "CASA 6.7.6.14 simanalyze crashed calling feather (TypeError: 'module' object is not callable)"


def task_errors(casa_dir: Path, native_dir: Path) -> dict[str, str]:
    """A caught exception is still a failed step, even if both engines raised it."""
    errors = {}
    for engine, root in (("casa", casa_dir), ("native", native_dir)):
        path = root / "summary.json"
        if not path.is_file():
            continue  # Some simulation guides only publish products.
        summary = json.loads(path.read_text(encoding="utf-8"))
        if engine == "casa" and summary.get("casa_simanalyze_feather_bug"):
            errors["casa/task_gaps/simanalyze"] = FEATHER_ERROR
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
    if not c_cparam.size or not n_cparam.size:
        return {"casa_rows": c_rows, "native_rows": n_rows, "passed": False, "error": f"empty {val_col}"}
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
    if mask_mismatch == 0 and not valid.any():
        finite = True
        err = 0.0
        numeric = True
    else:
        finite = bool(valid.any() and np.all(np.isfinite(ca[cm])) and np.all(np.isfinite(na[nm])))
        if not finite:
            return {"shape_equal": True, "mask_mismatch": mask_mismatch, "finite": False, "passed": False}

        av, bv = na[valid], ca[valid]
        err = nrms(av, bv)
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
        # A finite, nonzero output still lacks a reference for comparison.
        "passed": False,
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


_ROW_KEY = ("TIME", "FIELD_ID", "ANTENNA1", "ANTENNA2")


def _ms_partitions(
    tables: tuple[Any, Any], align_by_key: bool, np: Any,
) -> Iterator[tuple[int | None, Any, Any]]:
    """Keep getcol within one cell shape, opening at most two sorted views at a time."""
    if not align_by_key:
        yield None, *tables
        return
    ddids = set()
    for table in tables:
        ddids.update(map(int, np.unique(table.getcol("DATA_DESC_ID"))))
    for ddid in sorted(ddids):
        with ExitStack() as cleanup:
            views = []
            for table in tables:
                view = table.query(f"DATA_DESC_ID=={ddid}", sortlist=", ".join(_ROW_KEY))
                cleanup.callback(view.close)
                views.append(view)
            yield ddid, views[0], views[1]


def _read_key(table: Any, start: int, count: int, np: Any) -> Any:
    """Reject ambiguous keys, including duplicates spanning a chunk boundary."""
    overlap = int(start > 0)
    keys = np.column_stack([
        table.getcol(col, startrow=start - overlap, nrow=count + overlap) for col in _ROW_KEY
    ])
    if not np.all(np.isfinite(keys)) or np.any(np.all(keys[1:] == keys[:-1], axis=1)):
        return None
    return keys[overlap:]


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
    align_by_key: bool = False,
    check_all_samples: bool = False,
) -> dict[str, Any]:
    """Compare deterministic MS columns via streamed row chunks to bound RAM on multi-GB MSs."""
    if not (casa_ms.is_dir() and native_ms.is_dir()):
        return {"casa_exists": casa_ms.is_dir(), "native_exists": native_ms.is_dir(), "passed": False}
    with ExitStack() as cleanup:
        tables = (casatools.table(), casatools.table())
        for table, path in zip(tables, (casa_ms, native_ms), strict=True):
            table.open(str(path))
            cleanup.callback(table.close)
        c_rows, n_rows = (int(t.nrows()) for t in tables)
        failure = {"rows": c_rows, "native_rows": n_rows, "passed": False}
        c_names, n_names = (set(t.colnames()) for t in tables)
        c_cols_present = [col for col in columns if col in c_names]
        if c_rows != n_rows or set(c_cols_present) != set(columns).intersection(n_names):
            return failure
        if not c_rows:
            return {**failure, "error": "empty MeasurementSet"}
        # Optional model/corrected columns can be absent from both inputs.
        # Weight and sigma alone cannot verify requested visibility data.
        required = set(columns) if check_all_samples else {"DATA"}.intersection(columns)
        if not c_cols_present or required - c_names:
            return {**failure, "error": "missing required columns"}

        row_order_equal = True
        sample_count = 0
        flag_diff = 0
        rflag_diff = 0
        common_unflagged = 0
        time_max_abs = 0.0
        uvw_max_abs = 0.0
        diff_sq_sum: dict[str, float] = {col: 0.0 for col in c_cols_present}
        ref_sq_sum: dict[str, float] = {col: 0.0 for col in c_cols_present}
        any_diff: dict[str, bool] = {col: False for col in c_cols_present}
        non_finite = False

        partitions = cleanup.enter_context(closing(_ms_partitions(tables, align_by_key, np)))
        for ddid, tb_c, tb_n in partitions:
            rows = int(tb_c.nrows())
            if rows != tb_n.nrows():
                return {**failure, "ddid": ddid, "error": "different partition sizes"}
            if not rows:
                continue
            if align_by_key:
                row_order_equal &= bool(np.array_equal(tb_c.rownumbers(), tb_n.rownumbers()))
            cell_elems = int(np.asarray(tb_c.getcell("FLAG", 0)).size)
            step = max(1, min(chunk_rows, 2_000_000 // max(1, cell_elems)))
            for start in range(0, rows, step):
                nrow = min(step, rows - start)
                if align_by_key:
                    left = _read_key(tb_c, start, nrow, np)
                    right = _read_key(tb_n, start, nrow, np)
                    if left is None or right is None:
                        return {**failure, "ddid": ddid, "error": "duplicate or non-finite row key"}
                    if not np.array_equal(left[:, 1:], right[:, 1:]):
                        return {**failure, "ddid": ddid, "error": "different field or baseline"}
                c_flag = np.asarray(tb_c.getcol("FLAG", startrow=start, nrow=nrow))
                n_flag = np.asarray(tb_n.getcol("FLAG", startrow=start, nrow=nrow))
                if c_flag.shape != n_flag.shape:
                    return {**failure, "ddid": ddid, "error": "shape mismatch"}
                c_rflag = np.asarray(tb_c.getcol("FLAG_ROW", startrow=start, nrow=nrow))
                n_rflag = np.asarray(tb_n.getcol("FLAG_ROW", startrow=start, nrow=nrow))
                c_time = np.asarray(tb_c.getcol("TIME", startrow=start, nrow=nrow), dtype=np.float64)
                n_time = np.asarray(tb_n.getcol("TIME", startrow=start, nrow=nrow), dtype=np.float64)
                c_uvw = np.asarray(tb_c.getcol("UVW", startrow=start, nrow=nrow), dtype=np.float64)
                n_uvw = np.asarray(tb_n.getcol("UVW", startrow=start, nrow=nrow), dtype=np.float64)

                if not all(np.all(np.isfinite(a)) for a in (c_time, n_time, c_uvw, n_uvw)):
                    return {**failure, "ddid": ddid, "error": "non-finite time or UVW"}
                sample_count += c_flag.size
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
                        return {**failure, "ddid": ddid, "error": "shape mismatch"}
                    if check_all_samples:
                        c_sel = np.asarray(c_arr, dtype=np.complex128)
                        n_sel = np.asarray(n_arr, dtype=np.complex128)
                    elif c_arr.shape == c_flag.shape:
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

    if not sample_count:
        return {**failure, "error": "empty MeasurementSet samples"}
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
        and (not check_all_samples or uvw_max_abs == 0.0)
        and all(v <= nrms_limit for v in col_nrms.values())
    )
    return {
        "rows": c_rows,
        "native_rows": n_rows,
        "samples": int(sample_count),
        "checked_flagged_samples": check_all_samples,
        **({"row_order_equal": row_order_equal} if align_by_key else {}),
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

    if not c_data.size or not n_data.size:
        return {"rows": c_rows, "native_rows": n_rows, "passed": False, "error": "empty DATA"}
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


def assert_close(actual: Any, expected: Any, tolerance: float = 1e-3) -> None:
    """Assert finite arrays match within tolerance * max(|expected|)."""
    import numpy as np

    a, e = np.asarray(actual), np.asarray(expected)
    assert a.shape == e.shape and np.all(np.isfinite(a)) and np.all(np.isfinite(e))
    scale = max(float(np.max(np.abs(e), initial=0)), np.finfo(float).tiny)
    assert np.max(np.abs(a - e), initial=0) <= tolerance * scale, (a, e)


def read_casa_image(path: Path | str) -> dict[str, Any]:
    """Read CASA image pixels, mask, beam, units, and coordinate metadata via casatools."""
    from casatools import image  # type: ignore[import-not-found]

    tool = image()
    assert tool.open(str(path))
    try:
        cs = tool.coordsys()
        try:
            return {
                "pixels": tool.getchunk(),
                "mask": tool.getchunk(getmask=True),
                "unit": tool.brightnessunit(),
                "beam": tool.restoringbeam(),
                "reference": cs.referencevalue()["numeric"],
                "increment": cs.increment()["numeric"],
                "reference_pixel": cs.referencepixel()["numeric"],
                "projection": cs.projection(),
                "frames": {
                    kind: cs.referencecode(kind)
                    for kind in ("direction", "spectral")
                    if cs.findcoordinate(kind)["return"]
                },
            }
        finally:
            cs.done()
    finally:
        tool.done()


def compare_metadata(actual: Any, expected: Any) -> None:
    """Recursively verify nested image metadata dictionaries, strings, and numbers."""
    if isinstance(expected, dict):
        assert actual.keys() == expected.keys()
        for key in expected:
            compare_metadata(actual[key], expected[key])
    elif isinstance(expected, str):
        assert actual == expected
    else:
        assert_close(actual, expected)


def compare_coordinates(actual: dict[str, Any], expected: dict[str, Any]) -> None:
    """Compare WCS reference, increment, reference pixel, frames, and projection per axis."""
    import numpy as np

    # Each axis has its own physical unit. A frequency value must never set
    # the tolerance for an angle, pixel position or angular cell increment.
    for key in ("reference", "increment", "reference_pixel"):
        a, e = np.asarray(actual[key]), np.asarray(expected[key])
        assert a.shape == e.shape and np.all(np.isfinite(a)) and np.all(np.isfinite(e))
        np.testing.assert_allclose(a, e, rtol=1e-10, atol=1e-15)
    assert actual["frames"] == expected["frames"]
    compare_metadata(actual["projection"], expected["projection"])


def compare_utc_seconds(
    actual: Any,
    expected: Any,
    actual_keywords: dict[str, Any],
    expected_keywords: dict[str, Any],
) -> float:
    """Verify UTC epoch seconds columns match within one binary64 ULP."""
    import numpy as np

    for keywords in (actual_keywords, expected_keywords):
        assert keywords["MEASINFO"] == {"type": "epoch", "Ref": "UTC"}
        assert list(keywords["QuantumUnits"]) == ["s"]
    assert actual.shape == expected.shape
    assert actual.dtype == expected.dtype == np.dtype("float64")
    assert np.all(np.isfinite(actual)) and np.all(np.isfinite(expected))
    # The guide compensates for CASA's UTC/TAI convention before comparing.
    # The J2000-to-HADEC conversion can place a midpoint on either side of
    # the same binary64 rounding boundary when stored in MJD seconds.
    np.testing.assert_array_max_ulp(actual, expected, maxulp=1)
    return float(np.max(np.abs(actual - expected), initial=0.0))


def compare_ppdisk_ms(
    casa: Path,
    native: Path,
    *,
    stem: str = PPDISK_STEM,
    nrms_limit: float = 1e-3,
) -> dict[str, Any]:
    """Compare ALMA protoplanetary disk MeasurementSet DATA, UVW, exact flags/weights, and UTC time."""
    import numpy as np
    from casatools import table  # type: ignore[import-not-found]

    sets = []
    time_columns = ("TIME", "TIME_CENTROID")
    for root in (casa, native):
        tool = table()
        assert tool.open(f"{root / stem}.ms")
        try:
            columns = {
                key: tool.getcol(key)
                for key in ("DATA", "UVW", "FLAG", "WEIGHT", "SIGMA", *time_columns)
            }
            keywords = {key: tool.getcolkeywords(key) for key in time_columns}
            sets.append((columns, keywords))
        finally:
            tool.done()
    (truth, truth_keywords), (actual, actual_keywords) = sets
    error = nrms(actual["DATA"], truth["DATA"])
    assert error <= nrms_limit
    uvw = float(np.max(np.abs(actual["UVW"] - truth["UVW"])))
    assert uvw <= nrms_limit
    for key in ("FLAG", "WEIGHT", "SIGMA"):
        assert np.array_equal(actual[key], truth[key]), key
    time_max_abs_s = {
        key: compare_utc_seconds(actual[key], truth[key], actual_keywords[key], truth_keywords[key])
        for key in time_columns
    }
    return {
        "rows": len(truth["TIME"]),
        "data_nrms": error,
        "uvw_max_m": uvw,
        "flags_weights_sigma": "exact",
        "time_reference": "UTC",
        "time_max_abs_s": time_max_abs_s,
    }


@contextmanager
def opened_casa_tool(factory: Any, path: Path | str) -> Iterator[Any]:
    """Open a casatools table or image handle and always close it with done()."""
    tool = factory()
    try:
        if not tool.open(str(path)):
            raise OSError(f"Could not open {path}")
        yield tool
    finally:
        tool.done()


def _array_energy(values: Any) -> float:
    import numpy as np

    arr = np.asarray(values, dtype=np.complex128)
    return float(np.vdot(arr, arr).real)


def compare_vla_ms(
    reference: Path,
    candidate: Path,
    columns: tuple[str, ...],
    *,
    check_spectral_weights: bool = False,
    nrms_limit: float = 1e-3,
) -> dict[str, Any]:
    """Compare MeasurementSet row keys, flags, row flags, and selected columns in 4,096-row chunks."""
    import numpy as np
    from casatools import table  # type: ignore[import-not-found]

    flags_differ = row_flags_differ = common_valid = 0
    with opened_casa_tool(table, reference) as expected, opened_casa_tool(table, candidate) as actual:
        rows = expected.nrows()
        if rows == 0 or actual.nrows() != rows:
            raise ValueError(f"Row counts differ or are empty for {reference.name}")
        if check_spectral_weights and any(
            "WEIGHT_SPECTRUM" in tool.colnames() and tool.iscelldefined("WEIGHT_SPECTRUM", 0)
            for tool in (expected, actual)
        ):
            columns = (*columns, "WEIGHT_SPECTRUM")
        differences = dict.fromkeys(columns, 0.0)
        signal = dict.fromkeys(columns, 0.0)
        for start in range(0, rows, 4096):
            count = min(4096, rows - start)
            for key in ("TIME", "ANTENNA1", "ANTENNA2", "DATA_DESC_ID", "FIELD_ID", "SCAN_NUMBER"):
                np.testing.assert_array_equal(
                    actual.getcol(key, start, count),
                    expected.getcol(key, start, count),
                    err_msg=f"{reference.name} {key}, rows starting at {start}",
                )
            left_flag = expected.getcol("FLAG", start, count)
            right_flag = actual.getcol("FLAG", start, count)
            left_row_flag = expected.getcol("FLAG_ROW", start, count)
            right_row_flag = actual.getcol("FLAG_ROW", start, count)
            flags_differ += int(np.count_nonzero(left_flag != right_flag))
            row_flags_differ += int(np.count_nonzero(left_row_flag != right_row_flag))
            valid = ~(left_flag | right_flag | left_row_flag | right_row_flag)
            common_valid += int(np.count_nonzero(valid))
            for key in columns:
                selection = valid.any(axis=1) if key in ("WEIGHT", "SIGMA") else valid
                left = expected.getcol(key, start, count)[selection]
                right = actual.getcol(key, start, count)[selection]
                if not np.all(np.isfinite(left)) or not np.all(np.isfinite(right)):
                    raise ValueError(f"{key} has nonfinite unflagged values at row {start}")
                differences[key] += _array_energy(right.astype(np.complex128) - left)
                signal[key] += _array_energy(left)
    col_nrms = {key: (differences[key] / signal[key]) ** 0.5 if signal[key] else None for key in columns}
    return {
        "rows": rows,
        "flag_disagreements": flags_differ,
        "row_flag_disagreements": row_flags_differ,
        "common_unflagged_samples": common_valid,
        "nrms": col_nrms,
        "passed": bool(
            common_valid
            and not flags_differ
            and not row_flags_differ
            and all(value is not None and value <= nrms_limit for value in col_nrms.values())
        ),
    }


def product_report(compare_fn: Any, *args: Any, **kwargs: Any) -> dict[str, Any]:
    """Run a single product comparator and return a JSON-safe pass/fail record."""
    try:
        result = compare_fn(*args, **kwargs)
        val = result.get("nrms")
        if isinstance(val, float) and not math.isfinite(val):
            result.update(nrms=None, passed=False, error="NRMS is nonfinite")
        json.dumps(result, allow_nan=False)
        return result
    except (OSError, RuntimeError, ValueError, AssertionError, IndexError, StopIteration) as error:
        return {"passed": False, "error": str(error) or type(error).__name__}


def compare_3c391_products(
    reference: Path,
    candidate: Path,
    *,
    compare_product_fn: Any,
    reader: Any,
    casatools: Any,
    np: Any,
    nrms_limit: float = 1e-3,
    script_sha256: str | None = None,
) -> dict[str, Any]:
    """Compare VLA 3C391 calibrated MeasurementSets and six mosaic/selfcal images."""
    version = casatools.version_string().replace("-", ".")
    if reference.resolve() == candidate.resolve():
        raise ValueError("Compare separate CASA and native working directories")
    measurement_sets = {
        VLA_3C391_INPUT_MS: product_report(
            compare_vla_ms,
            reference / VLA_3C391_INPUT_MS,
            candidate / VLA_3C391_INPUT_MS,
            ("CORRECTED_DATA",),
            nrms_limit=nrms_limit,
        ),
        VLA_3C391_TARGET_MS: product_report(
            compare_vla_ms,
            reference / VLA_3C391_TARGET_MS,
            candidate / VLA_3C391_TARGET_MS,
            ("DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
            check_spectral_weights=True,
            nrms_limit=nrms_limit,
        ),
    }
    images = {
        name: product_report(
            compare_product_fn,
            candidate / name,
            reference / name,
            name,
            reader,
            casatools,
            np,
        )
        for name in VLA_3C391_PRODUCTS
    }
    report: dict[str, Any] = {
        "reference": f"CASA {version}",
        "nrms_limit": nrms_limit,
        "passed": all(product["passed"] for product in (*measurement_sets.values(), *images.values())),
        "measurement_sets": measurement_sets,
        "images": images,
    }
    if script_sha256 is not None:
        report["script_sha256"] = script_sha256
    return report


def compare_imhead_summary(
    casa_head: dict[str, Any],
    native_head: dict[str, Any],
    *,
    beam_tolerance: float = 1e-9,
    axis_tolerance: float = 1e-6,
    spectral_tolerance_hz: float = 10.0,
) -> dict[str, Any]:
    """Compare imhead(mode='summary') dictionaries: shape, unit, masks, restoring beam, and axes."""
    shape_ok = list(casa_head.get("shape", [])) == list(native_head.get("shape", []))
    unit_ok = casa_head.get("unit") == native_head.get("unit")
    diffs: dict[str, Any] = {}

    if "defaultmask" in casa_head or "defaultmask" in native_head:
        if casa_head.get("defaultmask") != native_head.get("defaultmask"):
            diffs["defaultmask"] = {"casa": casa_head.get("defaultmask"), "native": native_head.get("defaultmask")}
    if "masks" in casa_head or "masks" in native_head:
        if list(casa_head.get("masks", [])) != list(native_head.get("masks", [])):
            diffs["masks"] = {"casa": list(casa_head.get("masks", [])), "native": list(native_head.get("masks", []))}

    c_beam = casa_head.get("restoringbeam")
    n_beam = native_head.get("restoringbeam")
    if isinstance(c_beam, dict) or isinstance(n_beam, dict):
        c_beam_dict = c_beam if isinstance(c_beam, dict) else {}
        n_beam_dict = n_beam if isinstance(n_beam, dict) else {}
        for field in ("major", "minor", "positionangle"):
            cv = c_beam_dict.get(field)
            nv = n_beam_dict.get(field)
            if isinstance(cv, dict) and isinstance(nv, dict):
                if cv.get("unit") != nv.get("unit") or abs(float(nv["value"]) - float(cv["value"])) > beam_tolerance:
                    diffs[f"restoringbeam.{field}"] = {"casa": cv, "native": nv}
            elif cv != nv:
                diffs[f"restoringbeam.{field}"] = {"casa": cv, "native": nv}

    for key in ("axisnames", "axisunits"):
        if key in casa_head or key in native_head:
            if list(casa_head.get(key, [])) != list(native_head.get(key, [])):
                diffs[key] = {"casa": list(casa_head.get(key, [])), "native": list(native_head.get(key, []))}

    axisunits = list(casa_head.get("axisunits", []))
    for key in ("refpix", "refval", "incr"):
        if key in casa_head or key in native_head:
            c_vals = [float(v) for v in casa_head.get(key, [])]
            n_vals = [float(v) for v in native_head.get(key, [])]
            if len(c_vals) != len(n_vals):
                diffs[key] = {"casa": c_vals, "native": n_vals}
            else:
                for idx, (cv, nv) in enumerate(zip(c_vals, n_vals, strict=True)):
                    unit = axisunits[idx] if idx < len(axisunits) else ""
                    tol = spectral_tolerance_hz if unit == "Hz" and key in {"refval", "incr"} else axis_tolerance
                    if abs(nv - cv) > tol:
                        diffs[f"{key}[{idx}]"] = {"casa": cv, "native": nv, "tolerance": tol}

    passed = bool(shape_ok and unit_ok and not diffs)
    return {
        "shape_ok": shape_ok,
        "unit_ok": unit_ok,
        "diffs": diffs,
        "passed": passed,
    }


def compare_imstat_summary(
    casa_stat: dict[str, Any],
    native_stat: dict[str, Any],
    *,
    fields: tuple[str, ...] = IMSTAT_SCALAR_FIELDS,
    position_fields: tuple[str, ...] = IMSTAT_POSITION_FIELDS,
    rtol: float = 1e-4,
    atol: float = 1e-7,
) -> dict[str, Any]:
    """Compare imstat summary scalar statistics and integer extremum positions."""
    import numpy as np

    diffs: dict[str, Any] = {}
    ok = True
    for field in fields:
        if field in casa_stat and field in native_stat:
            cv = float(np.asarray(casa_stat[field]).ravel()[0])
            nv = float(np.asarray(native_stat[field]).ravel()[0])
            if not np.isclose(nv, cv, rtol=rtol, atol=atol):
                diffs[field] = {"casa": cv, "native": nv}
                ok = False
    for field in position_fields:
        if field in casa_stat and field in native_stat:
            c_pos = [int(v) for v in np.asarray(casa_stat[field]).ravel().tolist()]
            n_pos = [int(v) for v in np.asarray(native_stat[field]).ravel().tolist()]
            if c_pos != n_pos:
                diffs[field] = {"casa": c_pos, "native": n_pos}
                ok = False
    return {"passed": ok, "diffs": diffs}


def _parse_fits_card_value(raw: str) -> Any:
    raw = raw.strip()
    if not raw:
        return None
    if raw.startswith("'"):
        end = raw.find("'", 1)
        return raw[1:end].strip() if end >= 0 else raw.strip("' ")
    token = raw.split()[0]
    if token in {"T", "F"}:
        return token == "T"
    try:
        return float(token.replace("D", "E").replace("d", "e")) if any(c in token for c in ".eEdD") else int(token)
    except ValueError:
        return token


def read_fits_primary_header(path: Path) -> dict[str, Any]:
    """Parse primary HDU FITS header keywords without an external FITS dependency."""
    header: dict[str, Any] = {}
    with path.open("rb") as handle:
        while True:
            block = handle.read(2880)
            if len(block) != 2880:
                raise ValueError(f"{path} ended before FITS END card")
            for offset in range(0, 2880, 80):
                card = block[offset : offset + 80].decode("ascii", "replace")
                if card.startswith("END"):
                    return header
                key = card[:8].strip()
                if key and key not in {"COMMENT", "HISTORY"} and card[8:10] == "= ":
                    header[key] = _parse_fits_card_value(card[10:].split("/", 1)[0])


def compare_fits_headers(
    casa_fits: Path,
    native_fits: Path,
    *,
    fields: tuple[str, ...] = ("NAXIS", "BUNIT", "CTYPE1", "CTYPE2"),
) -> dict[str, Any]:
    """Compare selected primary FITS header keywords between CASA and native exports."""
    c_header = read_fits_primary_header(casa_fits)
    n_header = read_fits_primary_header(native_fits)
    details: dict[str, Any] = {}
    all_matched = True
    for key in fields:
        cv = c_header.get(key)
        nv = n_header.get(key)
        matched = cv == nv
        details[key] = {"casa": cv, "native": nv, "matched": matched}
        all_matched &= matched
    return {"passed": all_matched, "headers": details}
