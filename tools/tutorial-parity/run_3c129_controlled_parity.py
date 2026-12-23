#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Controlled 1.2 parity and matched-input timing harness for VLA 3C129 P-band continuum (#171, #2838).

Starts from identical Hanning-smoothed data, pre-TFCrop flags, and weights, checks the
TFCrop correlation selection explicitly across the full 4,275,936-row MS, and compares
all calibration tables, continuum images, spectral indices, and masks through
self-calibration on matched inputs while retaining independent results, original
thresholds, and separate reporting of the optional antenna map (`3C129_pband_plotants.png`).
"""

from __future__ import annotations

import argparse
import functools
import inspect
import json
import math
import os
import resource
import runpy
import shutil
import subprocess
import sys
import tarfile
import time
from contextlib import ExitStack
from pathlib import Path
from typing import Any

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

REPO_ROOT = _THIS_DIR.parents[1]
CORR_LABELS = ("XX", "XY", "YX", "YY")
OPTIONAL_PLOT_NAME = "3C129_pband_plotants.png"
NRMS_LIMIT = 1e-3
SUMWT_REL_LIMIT = 5e-5

DEFAULT_ORACLE_DIR = Path("/Volumes/home/casa-rs/tutorial-data/oracles/rc3-1.0.nQJ1EbZn/vla_3c129_pband_continuum")
DEFAULT_DATA_DIR = Path("/Volumes/GLENDENNING4TB/casa-rs/casa-rs-tutorials/data/vla_3c129_pband_continuum")
DEFAULT_ANTPOS_DIR = Path("/Volumes/GLENDENNING4TB/casa-rs/vla-blines")
DEFAULT_MEASURES_PATH = Path.home() / ".casa" / "data"
DEFAULT_CASA_PYTHON = Path("/Applications/CASA.app/Contents/Frameworks/Python.framework/Versions/3.12/bin/python3")

CALTABLE_NAMES = (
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

IMAGE_PREFIXES = ("3C129_initial_clean", "3C129_clean_sc0")


def summarize_flag_diff_arrays(
    casa_flags: Any,
    native_flags: Any,
    *,
    before_flags: Any | None = None,
    corr_labels: tuple[str, ...] = CORR_LABELS,
) -> dict[str, Any]:
    """Summarize exact flag differences per correlation plane.

    Expects arrays shaped `(n_corr, n_chan, n_rows)` (CASA casatools layout).
    """
    import numpy as np

    c = np.asarray(casa_flags, dtype=bool)
    n = np.asarray(native_flags, dtype=bool)
    if c.shape != n.shape:
        raise ValueError(f"FLAG shape mismatch: {c.shape} != {n.shape}")
    if c.ndim != 3:
        raise ValueError(f"Expected 3D FLAG array (corr, chan, row), got shape {c.shape}")
    b = np.asarray(before_flags, dtype=bool) if before_flags is not None else None
    if b is not None and b.shape != c.shape:
        raise ValueError(f"before_flags shape mismatch: {b.shape} != {c.shape}")

    n_corr = c.shape[0]
    labels = corr_labels if len(corr_labels) == n_corr else tuple(f"corr_{i}" for i in range(n_corr))
    by_corr: dict[str, dict[str, int]] = {}
    for idx, label in enumerate(labels):
        cp = c[idx]
        np_ = n[idx]
        entry: dict[str, int] = {
            "samples": int(cp.size),
            "casa_flagged": int(np.count_nonzero(cp)),
            "native_flagged": int(np.count_nonzero(np_)),
            "diff": int(np.count_nonzero(cp != np_)),
            "casa_only": int(np.count_nonzero(cp & ~np_)),
            "native_only": int(np.count_nonzero(~cp & np_)),
        }
        if b is not None:
            bp = b[idx]
            entry["before_flagged"] = int(np.count_nonzero(bp))
            entry["casa_added"] = int(np.count_nonzero(cp & ~bp))
            entry["native_added"] = int(np.count_nonzero(np_ & ~bp))
            entry["casa_mutated"] = int(np.count_nonzero(cp != bp))
            entry["native_mutated"] = int(np.count_nonzero(np_ != bp))
        by_corr[label] = entry

    out: dict[str, Any] = {
        "samples": int(c.size),
        "casa_flagged": int(np.count_nonzero(c)),
        "native_flagged": int(np.count_nonzero(n)),
        "diff": int(np.count_nonzero(c != n)),
        "casa_only": int(np.count_nonzero(c & ~n)),
        "native_only": int(np.count_nonzero(~c & n)),
        "by_correlation": by_corr,
    }
    if b is not None:
        out["before_flagged"] = int(np.count_nonzero(b))
        out["casa_added"] = int(np.count_nonzero(c & ~b))
        out["native_added"] = int(np.count_nonzero(n & ~b))
    return out


def merge_flag_diff_summaries(chunks: list[dict[str, Any]]) -> dict[str, Any]:
    """Sum streamed per-chunk flag diff summaries into one full-MS summary."""
    if not chunks:
        return {
            "samples": 0,
            "casa_flagged": 0,
            "native_flagged": 0,
            "diff": 0,
            "casa_only": 0,
            "native_only": 0,
            "by_correlation": {},
        }
    scalar_keys = [k for k in chunks[0] if k != "by_correlation"]
    merged: dict[str, Any] = {k: sum(int(ch[k]) for ch in chunks) for k in scalar_keys}
    corr_keys = list(chunks[0]["by_correlation"])
    by_corr: dict[str, dict[str, int]] = {}
    for label in corr_keys:
        sub_keys = list(chunks[0]["by_correlation"][label])
        by_corr[label] = {
            sk: sum(int(ch["by_correlation"][label][sk]) for ch in chunks)
            for sk in sub_keys
        }
    merged["by_correlation"] = by_corr
    return merged


def _clone_tree(src: Path, dst: Path) -> None:
    if dst.exists() or dst.is_symlink():
        shutil.rmtree(dst) if dst.is_dir() and not dst.is_symlink() else dst.unlink()
    dst.parent.mkdir(parents=True, exist_ok=True)
    if sys.platform == "darwin":
        res = subprocess.run(["cp", "-cR", str(src), str(dst)], capture_output=True, text=True)
        if res.returncode == 0:
            return
    shutil.copytree(src, dst)


def _proc_cpu_seconds() -> tuple[float, float]:
    ru_self = resource.getrusage(resource.RUSAGE_SELF)
    ru_child = resource.getrusage(resource.RUSAGE_CHILDREN)
    return ru_self.ru_utime + ru_child.ru_utime, ru_self.ru_stime + ru_child.ru_stime


def _summarize_arg(val: Any) -> Any:
    if isinstance(val, (str, int, float, bool)) or val is None:
        return val
    if isinstance(val, (list, tuple)):
        if len(val) <= 6:
            return [_summarize_arg(v) for v in val]
        return f"<{type(val).__name__} len={len(val)}>"
    if isinstance(val, dict):
        if len(val) <= 6:
            return {str(k): _summarize_arg(v) for k, v in val.items()}
        return f"<dict len={len(val)}>"
    return str(val)


def _extract_key_kwargs(fn: Any, args: tuple[Any, ...], kwargs: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    try:
        sig = inspect.signature(fn)
        bound = sig.bind_partial(*args, **kwargs)
        for k, v in bound.arguments.items():
            out[k] = _summarize_arg(v)
    except Exception:
        if args:
            out["args"] = [_summarize_arg(a) for a in args]
        for k, v in kwargs.items():
            out[k] = _summarize_arg(v)
    return out


def _instrument_casars_tasks(records: list[dict[str, Any]]) -> None:
    import casars.tasks as tasks_mod  # type: ignore[import-not-found]

    call_counter = 0

    def wrap_task(name: str, orig_fn: Any) -> Any:
        @functools.wraps(orig_fn)
        def wrapped(*f_args: Any, **f_kwargs: Any) -> Any:
            nonlocal call_counter
            call_counter += 1
            idx = call_counter
            key_args = _extract_key_kwargs(orig_fn, f_args, f_kwargs)
            t0_str = time.strftime("%H:%M:%S")
            print(f"[{t0_str}] CALL #{idx}: {name}({json.dumps(key_args)})", flush=True)
            u0, s0 = _proc_cpu_seconds()
            w0 = time.perf_counter()
            try:
                return orig_fn(*f_args, **f_kwargs)
            finally:
                w1 = time.perf_counter()
                u1, s1 = _proc_cpu_seconds()
                wall = w1 - w0
                cpu_u = u1 - u0
                cpu_s = s1 - s0
                records.append(
                    {
                        "call_index": idx,
                        "task": name,
                        "args": key_args,
                        "wall_seconds": round(wall, 4),
                        "cpu_user_seconds": round(cpu_u, 4),
                        "cpu_sys_seconds": round(cpu_s, 4),
                        "cpu_total_seconds": round(cpu_u + cpu_s, 4),
                    }
                )
                t1_str = time.strftime("%H:%M:%S")
                print(
                    f"[{t1_str}] DONE #{idx}: {name} wall={wall:.3f}s cpu={cpu_u + cpu_s:.3f}s",
                    flush=True,
                )

        return wrapped

    for attr_name in dir(tasks_mod):
        if attr_name.startswith("_"):
            continue
        attr = getattr(tasks_mod, attr_name)
        if callable(attr):
            setattr(tasks_mod, attr_name, wrap_task(attr_name, attr))


def _write_siteconfig(path: Path, measures_path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(
            [
                f"measurespath = {str(measures_path)!r}",
                f"datapath = [{str(measures_path)!r}]",
                "data_auto_update = False",
                "measures_auto_update = False",
                "",
            ]
        ),
        encoding="utf-8",
    )


def _worker_prepare_ms(args: argparse.Namespace) -> int:
    """Prepare a clean post-hanningsmooth MS, preserving authentic weights and injecting target flags."""
    import casatools  # type: ignore[import-not-found]
    import numpy as np

    src_ms = Path(args.src_ms).resolve()
    dst_ms = Path(args.dst_ms).resolve()
    flag_backup = Path(args.flag_backup).resolve() if args.flag_backup else None
    _clone_tree(src_ms, dst_ms)

    flagversions = dst_ms.parent / f"{dst_ms.name}.flagversions"
    if flagversions.exists():
        shutil.rmtree(flagversions)

    tb = casatools.table()
    fb = casatools.table() if flag_backup is not None else None
    try:
        tb.open(str(dst_ms), nomodify=False)
        nrows = int(tb.nrows())
        if fb is not None and flag_backup is not None:
            fb.open(str(flag_backup), nomodify=True)
            if int(fb.nrows()) != nrows:
                raise RuntimeError(f"Backup rows {fb.nrows()} != MS rows {nrows}")

        # Remove post-smoothing columns created by applycal/setjy/clearcal so downstream runs fresh.
        cols_present = set(tb.colnames())
        for col in ("CORRECTED_DATA", "MODEL_DATA", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"):
            if col in cols_present:
                tb.removecols([col])

        if fb is not None or args.restore_weights_from_sigma:
            chunk = 100_000
            for start in range(0, nrows, chunk):
                count = min(chunk, nrows - start)
                if fb is not None:
                    tb.putcol("FLAG", fb.getcol("FLAG", startrow=start, nrow=count), startrow=start, nrow=count)
                    tb.putcol("FLAG_ROW", fb.getcol("FLAG_ROW", startrow=start, nrow=count), startrow=start, nrow=count)
                if args.restore_weights_from_sigma:
                    sigma = np.asarray(tb.getcol("SIGMA", startrow=start, nrow=count), dtype=np.float64)
                    weight = np.where(sigma > 0.0, 1.0 / (sigma * sigma), 0.0).astype(np.float32)
                    tb.putcol("WEIGHT", weight, startrow=start, nrow=count)
        tb.flush()
    finally:
        for handle in (fb, tb):
            if handle is not None:
                try:
                    handle.close()
                except Exception:
                    pass
    return 0


def _stream_flag_comparison(
    casa_table: Path,
    native_table: Path,
    *,
    before_table: Path | None = None,
    row_key_ms_casa: Path | None = None,
    row_key_ms_native: Path | None = None,
    spw_filter: str | None = None,
) -> dict[str, Any]:
    """Compare FLAG and FLAG_ROW across two MSs or flag backup tables, keyed when MSs are provided."""
    import casatools  # type: ignore[import-not-found]
    import numpy as np

    row_keys = ("TIME", "FIELD_ID", "ANTENNA1", "ANTENNA2")
    with ExitStack() as cleanup:
        tb_c = casatools.table()
        tb_n = casatools.table()
        tb_c.open(str(casa_table), nomodify=True)
        cleanup.callback(tb_c.close)
        tb_n.open(str(native_table), nomodify=True)
        cleanup.callback(tb_n.close)

        tb_b = None
        if before_table is not None:
            tb_b = casatools.table()
            tb_b.open(str(before_table), nomodify=True)
            cleanup.callback(tb_b.close)

        c_rows, n_rows = int(tb_c.nrows()), int(tb_n.nrows())
        if c_rows != n_rows:
            raise RuntimeError(f"Row count mismatch: {c_rows} != {n_rows}")

        c_has_keys = all(col in tb_c.colnames() for col in ("DATA_DESC_ID", *row_keys))
        n_has_keys = all(col in tb_n.colnames() for col in ("DATA_DESC_ID", *row_keys))

        chunks: list[dict[str, Any]] = []
        row_flag_diffs = 0
        if c_has_keys and n_has_keys:
            ddids = sorted(set(map(int, np.unique(tb_c.getcol("DATA_DESC_ID")))))
            if spw_filter is not None:
                allowed = {int(s) for s in spw_filter.split(",") if s.strip()}
                ddids = [d for d in ddids if d in allowed]
            b_has_keys = tb_b is not None and all(col in tb_b.colnames() for col in ("DATA_DESC_ID", *row_keys))
            for ddid in ddids:
                with ExitStack() as part_stack:
                    vc = tb_c.query(f"DATA_DESC_ID=={ddid}", sortlist=", ".join(row_keys))
                    part_stack.callback(vc.close)
                    vn = tb_n.query(f"DATA_DESC_ID=={ddid}", sortlist=", ".join(row_keys))
                    part_stack.callback(vn.close)
                    vb = None
                    if tb_b is not None and b_has_keys:
                        vb = tb_b.query(f"DATA_DESC_ID=={ddid}", sortlist=", ".join(row_keys))
                        part_stack.callback(vb.close)
                    c_idx = vc.rownumbers()
                    rows = int(vc.nrows())
                    if rows != int(vn.nrows()):
                        raise RuntimeError(f"DDID {ddid} row count mismatch: {rows} != {vn.nrows()}")
                    step = 50_000
                    for start in range(0, rows, step):
                        count = min(step, rows - start)
                        cf = np.asarray(vc.getcol("FLAG", startrow=start, nrow=count), dtype=bool)
                        nf = np.asarray(vn.getcol("FLAG", startrow=start, nrow=count), dtype=bool)
                        cr = np.asarray(vc.getcol("FLAG_ROW", startrow=start, nrow=count), dtype=bool)
                        nr = np.asarray(vn.getcol("FLAG_ROW", startrow=start, nrow=count), dtype=bool)
                        bf = None
                        if vb is not None:
                            bf = np.asarray(vb.getcol("FLAG", startrow=start, nrow=count), dtype=bool)
                        elif tb_b is not None:
                            sub = tb_b.selectrows(list(map(int, c_idx[start : start + count])))
                            try:
                                bf = np.asarray(sub.getcol("FLAG"), dtype=bool)
                            finally:
                                sub.close()
                        row_flag_diffs += int(np.count_nonzero(cr != nr))
                        chunks.append(summarize_flag_diff_arrays(cf, nf, before_flags=bf))
        elif row_key_ms_casa is not None and row_key_ms_native is not None:
            kc = casatools.table()
            kn = casatools.table()
            kc.open(str(row_key_ms_casa), nomodify=True)
            cleanup.callback(kc.close)
            kn.open(str(row_key_ms_native), nomodify=True)
            cleanup.callback(kn.close)
            ddids = sorted(set(map(int, np.unique(kc.getcol("DATA_DESC_ID")))))
            for ddid in ddids:
                with ExitStack() as part_stack:
                    vc = kc.query(f"DATA_DESC_ID=={ddid}", sortlist=", ".join(row_keys))
                    part_stack.callback(vc.close)
                    vn = kn.query(f"DATA_DESC_ID=={ddid}", sortlist=", ".join(row_keys))
                    part_stack.callback(vn.close)
                    c_rownums = list(map(int, vc.rownumbers()))
                    n_rownums = list(map(int, vn.rownumbers()))
                    if len(c_rownums) != len(n_rownums):
                        raise RuntimeError(f"DDID {ddid} row count mismatch")
                    step = 50_000
                    for start in range(0, len(c_rownums), step):
                        c_sub = tb_c.selectrows(c_rownums[start : start + step])
                        n_sub = tb_n.selectrows(n_rownums[start : start + step])
                        b_sub = tb_b.selectrows(c_rownums[start : start + step]) if tb_b is not None else None
                        try:
                            cf = np.asarray(c_sub.getcol("FLAG"), dtype=bool)
                            nf = np.asarray(n_sub.getcol("FLAG"), dtype=bool)
                            cr = np.asarray(c_sub.getcol("FLAG_ROW"), dtype=bool)
                            nr = np.asarray(n_sub.getcol("FLAG_ROW"), dtype=bool)
                            bf = np.asarray(b_sub.getcol("FLAG"), dtype=bool) if b_sub is not None else None
                        finally:
                            c_sub.close()
                            n_sub.close()
                            if b_sub is not None:
                                b_sub.close()
                        row_flag_diffs += int(np.count_nonzero(cr != nr))
                        chunks.append(summarize_flag_diff_arrays(cf, nf, before_flags=bf))
        else:
            step = 50_000
            for start in range(0, c_rows, step):
                count = min(step, c_rows - start)
                cf = np.asarray(tb_c.getcol("FLAG", startrow=start, nrow=count), dtype=bool)
                nf = np.asarray(tb_n.getcol("FLAG", startrow=start, nrow=count), dtype=bool)
                cr = np.asarray(tb_c.getcol("FLAG_ROW", startrow=start, nrow=count), dtype=bool)
                nr = np.asarray(tb_n.getcol("FLAG_ROW", startrow=start, nrow=count), dtype=bool)
                bf = (
                    np.asarray(tb_b.getcol("FLAG", startrow=start, nrow=count), dtype=bool)
                    if tb_b is not None
                    else None
                )
                row_flag_diffs += int(np.count_nonzero(cr != nr))
                chunks.append(summarize_flag_diff_arrays(cf, nf, before_flags=bf))

    summary = merge_flag_diff_summaries(chunks)
    summary["rows"] = c_rows
    summary["row_flag_diffs"] = row_flag_diffs
    return summary


def _worker_compare_flags(args: argparse.Namespace) -> int:
    result = _stream_flag_comparison(
        Path(args.casa_table).resolve(),
        Path(args.native_table).resolve(),
        before_table=Path(args.before_table).resolve() if args.before_table else None,
        row_key_ms_casa=Path(args.casa_key_ms).resolve() if args.casa_key_ms else None,
        row_key_ms_native=Path(args.native_key_ms).resolve() if args.native_key_ms else None,
        spw_filter=args.spw_filter,
    )
    out_path = Path(args.out).resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return 0


def _restore_unselected_planes_in_place(ms_path: Path, ref_flag_table: Path, unselected_corrs: tuple[int, ...]) -> None:
    """Restore unselected correlation planes in `ms_path` from `ref_flag_table` (casatools worker)."""
    import casatools  # type: ignore[import-not-found]
    import numpy as np

    tb = casatools.table()
    ref = casatools.table()
    try:
        tb.open(str(ms_path), nomodify=False)
        ref.open(str(ref_flag_table), nomodify=True)
        nrows = int(tb.nrows())
        step = 100_000
        for start in range(0, nrows, step):
            count = min(step, nrows - start)
            cur = np.asarray(tb.getcol("FLAG", startrow=start, nrow=count), dtype=bool)
            prev = np.asarray(ref.getcol("FLAG", startrow=start, nrow=count), dtype=bool)
            for corr_idx in unselected_corrs:
                cur[corr_idx, :, :] = prev[corr_idx, :, :]
            tb.putcol("FLAG", cur, startrow=start, nrow=count)
        tb.flush()
    finally:
        for handle in (ref, tb):
            try:
                handle.close()
            except Exception:
                pass


def _worker_run_tfcrop_sequence(args: argparse.Namespace) -> int:
    """Execute the 3-step 3C129 TFCrop+extend sequence on a staged MS under casa or native."""
    engine = args.engine
    mode = args.tfcrop_mode
    ms_path = Path(args.ms_path).resolve()
    work_dir = ms_path.parent
    os.chdir(work_dir)
    if engine == "casa":
        from casatasks import flagdata, flagmanager  # type: ignore[import-not-found]
    else:
        from casars.tasks import flagdata, flagmanager  # type: ignore[import-not-found]

    extendflags = mode != "no_auto_extend"
    spw_kw: dict[str, Any] = {"spw": args.spw} if args.spw else {}
    timings: dict[str, float] = {}

    flagmanager(vis=str(ms_path), mode="save", versionname="pre_tfcrop", comment="Identical pre-TFCrop checkpoint")

    t0 = time.perf_counter()
    flagdata(
        vis=str(ms_path),
        field="*",
        mode="tfcrop",
        datacolumn="data",
        timecutoff=4.0,
        freqcutoff=3.0,
        maxnpieces=5,
        action="apply",
        flagbackup=False,
        combinescans=True,
        ntime="3600s",
        correlation="ABS_XY,ABS_YX",
        extendflags=extendflags,
        **spw_kw,
    )
    timings["pass1_xy_yx_s"] = round(time.perf_counter() - t0, 4)

    if mode == "restore_unselected":
        if engine != "casa":
            raise RuntimeError("restore_unselected is only meaningful on CASA")
        pre_flags = ms_path.parent / f"{ms_path.name}.flagversions" / "flags.pre_tfcrop"
        _restore_unselected_planes_in_place(ms_path, pre_flags, (0, 3))
    flagmanager(vis=str(ms_path), mode="save", versionname="after_pass1", comment="After ABS_XY,ABS_YX TFCrop")

    t1 = time.perf_counter()
    flagdata(
        vis=str(ms_path),
        field="*",
        mode="tfcrop",
        datacolumn="data",
        timecutoff=3.0,
        freqcutoff=3.0,
        maxnpieces=2,
        action="apply",
        flagbackup=False,
        combinescans=True,
        ntime="3600s",
        correlation="ABS_XX,ABS_YY",
        extendflags=extendflags,
        **spw_kw,
    )
    timings["pass2_xx_yy_s"] = round(time.perf_counter() - t1, 4)

    if mode == "restore_unselected":
        p1_flags = ms_path.parent / f"{ms_path.name}.flagversions" / "flags.after_pass1"
        _restore_unselected_planes_in_place(ms_path, p1_flags, (1, 2))
    flagmanager(vis=str(ms_path), mode="save", versionname="after_pass2", comment="After ABS_XX,ABS_YY TFCrop")

    t2 = time.perf_counter()
    flagdata(vis=str(ms_path), mode="extend", flagbackup=False, **spw_kw)
    timings["pass3_extend_s"] = round(time.perf_counter() - t2, 4)
    flagmanager(vis=str(ms_path), mode="save", versionname="after_extend", comment="After separate extend")

    if args.timings_out:
        out = Path(args.timings_out).resolve()
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(timings, indent=2) + "\n", encoding="utf-8")
    return 0


def _worker_run_independent(args: argparse.Namespace) -> int:
    """Run the unmodified 3C129 tutorial under casars with per-task timing instrumentation."""
    work_dir = Path(args.work_dir).resolve()
    data_dir = Path(args.data_dir).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    os.environ["CASA_RS_TUTORIAL_ENGINE"] = "native"
    os.environ["CASA_RS_TUTORIAL_WORK_DIR"] = str(work_dir)
    os.environ["CASA_RS_TUTORIAL_DATA_DIR"] = str(data_dir)
    os.environ["CASA_RS_TUTORIAL_PLOTS"] = "0"
    os.environ["MPLBACKEND"] = "Agg"

    records: list[dict[str, Any]] = []
    _instrument_casars_tasks(records)

    u0, s0 = _proc_cpu_seconds()
    w0 = time.perf_counter()
    script_path = REPO_ROOT / "tutorials" / "vla_3c129_pband_continuum.py"
    runpy.run_path(str(script_path), run_name="__main__")
    w1 = time.perf_counter()
    u1, s1 = _proc_cpu_seconds()

    payload = {
        "mode": "independent",
        "script": str(script_path),
        "work_dir": str(work_dir),
        "total_wall_seconds": round(w1 - w0, 4),
        "total_cpu_user_seconds": round(u1 - u0, 4),
        "total_cpu_sys_seconds": round(s1 - s0, 4),
        "total_cpu_seconds": round((u1 - u0) + (s1 - s0), 4),
        "calls": records,
    }
    timings_out = Path(args.timings_out).resolve()
    timings_out.parent.mkdir(parents=True, exist_ok=True)
    timings_out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return 0


def _save_plotms_checked(work_dir: Path, plotms_fn: Any, summary: dict[str, Any], plotfile: str, **kwargs: Any) -> None:
    target = work_dir / plotfile
    target.unlink(missing_ok=True)
    pattern = f"{target.stem}_*{target.suffix}"
    previous = {p: p.stat().st_mtime_ns for p in work_dir.glob(pattern) if p.is_file()}
    try:
        plotms_fn(plotfile=plotfile, showgui=False, overwrite=True, **kwargs)
    except Exception as exc:
        summary["plotms_errors"][plotfile] = f"{type(exc).__name__}: {exc}"
        return
    if not target.is_file() and kwargs.get("iteraxis"):
        matches = sorted(
            p for p in work_dir.glob(pattern) if p.is_file() and p.stat().st_mtime_ns != previous.get(p)
        )
        if matches:
            shutil.copy2(matches[0], target)
    if not target.is_file():
        summary["plotms_errors"][plotfile] = "PlotMS did not write the requested figure"


def _worker_run_controlled_downstream(args: argparse.Namespace) -> int:
    """Run the full 3C129 downstream calibration, imaging, self-cal, and plotting on matched post-TFCrop MS."""
    work_dir = Path(args.work_dir).resolve()
    data_dir = Path(args.data_dir).resolve()
    casa_dir = Path(args.casa_dir).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    os.chdir(work_dir)
    os.environ["MPLBACKEND"] = "Agg"

    ionex_dst = work_dir / "igsg0580.15i"
    if not ionex_dst.is_file():
        shutil.copy2(data_dir / "igsg0580.15i", ionex_dst)

    # Link raw 3C129.ms read-only for listobs + pre-Hanning plot parity so all 22 paired plots are generated.
    raw_ms = work_dir / "3C129.ms"
    if not raw_ms.exists():
        raw_src = Path(args.raw_ms).resolve() if args.raw_ms else casa_dir / "3C129.ms"
        if raw_src.is_dir():
            os.symlink(raw_src, raw_ms)

    records: list[dict[str, Any]] = []
    _instrument_casars_tasks(records)

    import casars.tasks as tasks  # type: ignore[import-not-found]
    from casars.tasks.private import tec_maps  # type: ignore[import-not-found]

    msdata = "3C129_pband.ms"
    target_ms = "3C129_pband_target.ms"
    bpcal = "3C147"
    target = "3C129"

    summary: dict[str, Any] = {
        "engine": "native",
        "control_mode": "matched_post_tfcrop_smoothed_ms",
        "listobs": {},
        "plotms_errors": {},
        "task_gaps": {},
        "deferred": {"plotants": "Deferred to Phase 1.1 (#2699)"},
    }

    u0, s0 = _proc_cpu_seconds()
    w0 = time.perf_counter()

    if raw_ms.exists():
        listobs_file = tasks.listobs(vis="3C129.ms", verbose=True, listfile="3C129.listobs")
        listobs_logger = tasks.listobs(vis="3C129.ms", verbose=False)
        summary["listobs"] = listobs_file if isinstance(listobs_file, dict) and "nfields" in listobs_file else listobs_logger
        _save_plotms_checked(
            work_dir,
            tasks.plotms,
            summary,
            "3C129_pband_3C147_prebp.png",
            vis="3C129.ms",
            xaxis="freq",
            yaxis="amp",
            antenna="ea01",
            correlation="XX,YY",
            field=bpcal,
            plotrange=[0.2, 0.5, 0.0, 100.0],
            coloraxis="spw",
            xlabel="Frequency",
            ylabel="Amplitude",
            iteraxis="baseline",
        )

    # Pre-Hanning / pre-TFCrop plot on matched smoothed MS (using pre-TFCrop MS if supplied, else current MS).
    pre_hanning_vis = str(Path(args.pre_tfcrop_ms).resolve()) if args.pre_tfcrop_ms else msdata
    _save_plotms_checked(
        work_dir,
        tasks.plotms,
        summary,
        "3C129_pband_3C147_prebp_hanning.png",
        vis=pre_hanning_vis,
        xaxis="freq",
        yaxis="amp",
        antenna="ea01",
        correlation="XX,YY",
        field=bpcal,
        plotrange=[0.2, 0.5, 0.0, 100.0],
        coloraxis="spw",
        xlabel="Frequency",
        ylabel="Amplitude",
        iteraxis="baseline",
    )

    # Prior calibration tables from identical smoothed MS (offline VLA antpos via CASA_RS_VLA_ANTPOS_DIR).
    tasks.gencal(vis=msdata, caltable="3C129_pband.antpos", caltype="antpos")
    tec_image, _tec_rms_image, _plotname = tec_maps.create(vis=msdata, doplot=True)
    tasks.gencal(vis=msdata, caltable="3C129_pband.tecim", caltype="tecim", infile=tec_image)
    tasks.gencal(vis=msdata, caltype="rq", caltable="3C129_pband.rq")

    # Save exact post-extend / pre-G0 baseline summary and plot.
    tasks.flagdata(vis=msdata, mode="summary")
    _save_plotms_checked(
        work_dir,
        tasks.plotms,
        summary,
        "3C129_pband_3C147_prebp_hanning_automatic.png",
        vis=msdata,
        xaxis="freq",
        yaxis="amp",
        antenna="ea01",
        correlation="XX,YY",
        field=bpcal,
        plotrange=[0.2, 0.5, 0.0, 100.0],
        coloraxis="spw",
        xlabel="Frequency",
        ylabel="Amplitude",
        iteraxis="baseline",
    )

    # Coarse preliminary calibration + rflag on 3C147.
    tasks.gaincal(
        vis=msdata,
        caltable="3C129_pband.G0",
        gaintype="G",
        calmode="p",
        solint="int",
        field=bpcal,
        refant="ea09",
        gaintable=["3C129_pband.antpos", "3C129_pband.rq", "3C129_pband.tecim"],
    )
    tasks.gaincal(
        vis=msdata,
        caltable="3C129_pband.K0",
        gaintype="K",
        solint="inf",
        field=bpcal,
        refant="ea09",
        gaintable=["3C129_pband.antpos", "3C129_pband.rq", "3C129_pband.tecim", "3C129_pband.G0"],
    )
    tasks.bandpass(
        vis=msdata,
        caltable="3C129_pband.B0",
        solint="inf",
        field=bpcal,
        refant="ea09",
        minsnr=2.0,
        gaintable=["3C129_pband.antpos", "3C129_pband.rq", "3C129_pband.tecim", "3C129_pband.G0", "3C129_pband.K0"],
    )
    tasks.applycal(
        vis=msdata,
        field=bpcal,
        applymode="calflagstrict",
        flagbackup=True,
        gaintable=[
            "3C129_pband.antpos",
            "3C129_pband.rq",
            "3C129_pband.tecim",
            "3C129_pband.G0",
            "3C129_pband.K0",
            "3C129_pband.B0",
        ],
    )
    tasks.flagdata(
        vis=msdata,
        field=bpcal,
        mode="rflag",
        datacolumn="corrected",
        timedevscale=4.0,
        freqdevscale=3.0,
        action="apply",
        flagbackup=True,
        combinescans=True,
        ntime="3600s",
    )
    tasks.flagdata(vis=msdata, mode="summary")
    _save_plotms_checked(
        work_dir,
        tasks.plotms,
        summary,
        "3C147_postbandpass_rflag.png",
        vis=msdata,
        xaxis="freq",
        yaxis="amp",
        antenna="ea01",
        correlation="XX,YY",
        field=bpcal,
        plotrange=[0.2, 0.5, 0.0, 100.0],
        coloraxis="spw",
        xlabel="Frequency",
        ylabel="Amplitude",
        iteraxis="baseline",
        ydatacolumn="corrected",
    )

    # Clear preliminary calibration, set flux scale, solve final K1/B1/G1/Gs1, apply to all fields.
    tasks.clearcal(vis=msdata)
    tasks.setjy(vis=msdata, field=bpcal, standard="Scaife-Heald 2012", usescratch=True)
    tasks.gaincal(
        vis=msdata,
        caltable="3C129_pband.K1",
        field=bpcal,
        solint="inf",
        refant="ea09",
        gaintype="K",
        gaintable=["3C129_pband.antpos", "3C129_pband.tecim", "3C129_pband.rq"],
        parang=True,
    )
    _save_plotms_checked(
        work_dir,
        tasks.plotms,
        summary,
        "3C129_pband_K1_delay.png",
        vis="3C129_pband.K1",
        xaxis="antenna1",
        yaxis="delay",
        plotrange=[0, 30, -50.0, 50.0],
    )
    tasks.bandpass(
        vis=msdata,
        caltable="3C129_pband.B1",
        field=bpcal,
        solint="inf",
        refant="ea09",
        minsnr=3.0,
        parang=True,
        gaintable=["3C129_pband.antpos", "3C129_pband.tecim", "3C129_pband.rq", "3C129_pband.K1"],
        interp=["", "", "", "nearest,nearestflag"],
    )
    _save_plotms_checked(
        work_dir,
        tasks.plotms,
        summary,
        "3C129_pband_B1_amp.png",
        vis="3C129_pband.B1",
        xaxis="freq",
        yaxis="amp",
        iteraxis="antenna",
        coloraxis="spw",
    )
    _save_plotms_checked(
        work_dir,
        tasks.plotms,
        summary,
        "3C129_pband_B1_phase.png",
        vis="3C129_pband.B1",
        xaxis="freq",
        yaxis="phase",
        iteraxis="antenna",
        plotrange=[0, 0, -180.0, 180.0],
        coloraxis="spw",
    )
    tasks.gaincal(
        vis=msdata,
        caltable="3C129_pband.G1",
        field=bpcal,
        solint="int",
        refant="ea09",
        minsnr=3.0,
        gaintype="G",
        calmode="ap",
        gaintable=["3C129_pband.antpos", "3C129_pband.rq", "3C129_pband.tecim", "3C129_pband.K1", "3C129_pband.B1"],
        interp=["", "", "", "nearest,nearestflag", "nearest,nearestflag"],
        parang=True,
    )
    _save_plotms_checked(
        work_dir,
        tasks.plotms,
        summary,
        "3C129_pband_G1_amp.png",
        vis="3C129_pband.G1",
        xaxis="time",
        yaxis="amp",
        iteraxis="antenna",
        coloraxis="spw",
    )
    _save_plotms_checked(
        work_dir,
        tasks.plotms,
        summary,
        "3C129_pband_G1_phase.png",
        vis="3C129_pband.G1",
        xaxis="time",
        yaxis="phase",
        plotrange=[0, 0, -180.0, 180.0],
        iteraxis="antenna",
        coloraxis="spw",
    )
    tasks.smoothcal(
        vis=msdata,
        tablein="3C129_pband.G1",
        caltable="3C129_pband.Gs1",
        smoothtype="median",
        smoothtime=3600.0,
    )
    _save_plotms_checked(
        work_dir,
        tasks.plotms,
        summary,
        "3C129_pband_Gs1_amp.png",
        vis="3C129_pband.Gs1",
        xaxis="time",
        yaxis="amp",
        iteraxis="antenna",
        plotrange=[0, 0, 0.8, 1.2],
        coloraxis="spw",
    )
    _save_plotms_checked(
        work_dir,
        tasks.plotms,
        summary,
        "3C129_pband_Gs1_phase.png",
        vis="3C129_pband.Gs1",
        xaxis="time",
        yaxis="phase",
        iteraxis="antenna",
        plotrange=[0, 0, -10.0, 10.0],
        coloraxis="spw",
    )
    tasks.applycal(
        vis=msdata,
        parang=True,
        applymode="calflagstrict",
        flagbackup=True,
        gaintable=[
            "3C129_pband.antpos",
            "3C129_pband.rq",
            "3C129_pband.tecim",
            "3C129_pband.K1",
            "3C129_pband.B1",
            "3C129_pband.Gs1",
        ],
        interp=["", "", "", "nearest,nearestflag", "nearest,nearestflag", "nearest,nearestflag"],
    )

    # Target split, residual flagging, statwt, initial clean, self-calibration, final clean.
    tasks.split(vis=msdata, outputvis=target_ms, datacolumn="corrected", field=target)
    tasks.flagdata(vis=target_ms, mode="rflag")
    tasks.flagdata(vis=target_ms, mode="extend")
    tasks.statwt(vis=target_ms, datacolumn="data", timebin=30)

    tasks.tclean(
        vis=target_ms,
        imagename="3C129_initial_clean",
        cell=["5.0arcsec", "5.0arcsec"],
        imsize=[4860, 4860],
        deconvolver="mtmfs",
        nterms=2,
        gridder="wproject",
        wprojplanes=128,
        stokes="I",
        niter=20000,
        spw="3~8",
        interactive=False,
        scales=[0, 20, 30],
        pblimit=0.01,
        savemodel="modelcolumn",
        weighting="briggs",
        robust=0.0,
    )
    tasks.gaincal(
        vis=target_ms,
        caltable="3C129_pband_target.ScG0",
        field=target,
        solint="inf",
        refant="ea09",
        spw="3~8",
        minsnr=3.0,
        gaintype="G",
        parang=True,
        calmode="p",
    )
    tasks.bandpass(
        vis=target_ms,
        caltable="3C129_pband_target.ScB0",
        field=target,
        solint="inf",
        refant="ea09",
        minsnr=3.0,
        spw="3~8",
        parang=True,
        gaintable=["3C129_pband_target.ScG0"],
        interp=["", "", "", "nearest,nearestflag"],
    )
    tasks.applycal(
        vis=target_ms,
        gaintable=["3C129_pband_target.ScG0", "3C129_pband_target.ScB0"],
        spw="3~8",
        applymode="calflagstrict",
    )
    tasks.tclean(
        vis=target_ms,
        imagename="3C129_clean_sc0",
        cell=["5.0arcsec", "5.0arcsec"],
        imsize=[4860, 4860],
        deconvolver="mtmfs",
        nterms=2,
        gridder="wproject",
        wprojplanes=128,
        stokes="I",
        niter=20000,
        spw="3~8",
        interactive=False,
        scales=[0, 20, 30],
        pblimit=0.01,
        savemodel="modelcolumn",
        weighting="briggs",
        robust=0.0,
    )

    w1 = time.perf_counter()
    u1, s1 = _proc_cpu_seconds()

    (work_dir / "summary.json").write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    payload = {
        "mode": "controlled_downstream",
        "work_dir": str(work_dir),
        "total_wall_seconds": round(w1 - w0, 4),
        "total_cpu_user_seconds": round(u1 - u0, 4),
        "total_cpu_sys_seconds": round(s1 - s0, 4),
        "total_cpu_seconds": round((u1 - u0) + (s1 - s0), 4),
        "calls": records,
    }
    timings_out = Path(args.timings_out).resolve()
    timings_out.parent.mkdir(parents=True, exist_ok=True)
    timings_out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return 0


def _worker_inspect_extras(args: argparse.Namespace) -> int:
    """Inspect caltable timestamps, mask/spectral-index/sumwt details, and #2838 imaging input counts."""
    import casatools  # type: ignore[import-not-found]
    import numpy as np

    casa_dir = Path(args.casa_dir).resolve()
    native_dir = Path(args.native_dir).resolve()
    extras: dict[str, Any] = {
        "caltable_time_diffs_s": {},
        "mask_and_alpha_details": {},
        "sumwt_rel_errors": {},
        "imaging_input_spw3_8_counts": {},
        "flag_checkpoints": {},
    }

    tb = casatools.table()
    for name in CALTABLE_NAMES:
        c_cal, n_cal = casa_dir / name, native_dir / name
        if not (c_cal.is_dir() and n_cal.is_dir()):
            continue
        tb.open(str(c_cal), nomodify=True)
        c_time = np.asarray(tb.getcol("TIME"), dtype=np.float64)
        tb.close()
        tb.open(str(n_cal), nomodify=True)
        n_time = np.asarray(tb.getcol("TIME"), dtype=np.float64)
        tb.close()
        if c_time.shape == n_time.shape and c_time.size > 0:
            extras["caltable_time_diffs_s"][name] = float(np.max(np.abs(n_time - c_time)))
        else:
            extras["caltable_time_diffs_s"][name] = None

    ia = casatools.image()
    for prefix in IMAGE_PREFIXES:
        for suffix in ("mask", "alpha", "alpha.error"):
            rel = f"{prefix}.{suffix}"
            c_img, n_img = casa_dir / rel, native_dir / rel
            if not (c_img.is_dir() and n_img.is_dir()):
                continue
            ia.open(str(c_img))
            ca = np.asarray(ia.getchunk(), dtype=np.float64)
            cm = np.asarray(ia.getchunk(getmask=True), dtype=bool)
            ia.done()
            ia.open(str(n_img))
            na = np.asarray(ia.getchunk(), dtype=np.float64)
            nm = np.asarray(ia.getchunk(getmask=True), dtype=bool)
            ia.done()
            entry: dict[str, Any] = {
                "shape": list(ca.shape),
                "casa_valid_pixels": int(np.count_nonzero(cm)),
                "native_valid_pixels": int(np.count_nonzero(nm)),
                "validity_mask_mismatch": int(np.count_nonzero(cm != nm)),
            }
            if suffix == "mask":
                entry["casa_nonzero_pixels"] = int(np.count_nonzero(ca != 0))
                entry["native_nonzero_pixels"] = int(np.count_nonzero(na != 0))
                entry["pixel_mismatch"] = int(np.count_nonzero(ca != na))
            else:
                valid = cm & nm
                denom = float(np.linalg.norm(ca[valid])) if valid.any() else 0.0
                diff = float(np.linalg.norm(na[valid] - ca[valid])) if valid.any() else 0.0
                entry["nrms"] = diff / denom if denom > 0 else (0.0 if diff == 0 else math.inf)
                entry["max_abs_diff"] = float(np.max(np.abs(na[valid] - ca[valid]))) if valid.any() else 0.0
            extras["mask_and_alpha_details"][rel] = entry

        for term in ("tt0", "tt1", "tt2"):
            rel = f"{prefix}.sumwt.{term}"
            c_img, n_img = casa_dir / rel, native_dir / rel
            if not (c_img.is_dir() and n_img.is_dir()):
                continue
            ia.open(str(c_img))
            ca = np.asarray(ia.getchunk(), dtype=np.float64)
            ia.done()
            ia.open(str(n_img))
            na = np.asarray(ia.getchunk(), dtype=np.float64)
            ia.done()
            denom = float(np.max(np.abs(ca))) if ca.size else 0.0
            rel_err = float(np.max(np.abs(na - ca)) / denom) if denom > 0 else 0.0
            extras["sumwt_rel_errors"][rel] = {
                "casa_sumwt": float(np.sum(ca)),
                "native_sumwt": float(np.sum(na)),
                "max_rel_err": rel_err,
                "within_5e5": bool(rel_err <= SUMWT_REL_LIMIT),
            }

    # Count unflagged visibility samples entering tclean (spw 3..8) on both engines for #2838.
    for label, root in (("casa", casa_dir), ("native", native_dir)):
        tms = root / "3C129_pband_target.ms"
        if not tms.is_dir():
            continue
        tb.open(str(tms), nomodify=True)
        try:
            view = tb.query("DATA_DESC_ID IN [3,4,5,6,7,8]")
            try:
                rows = int(view.nrows())
                total = 0
                flagged = 0
                for start in range(0, rows, 50_000):
                    count = min(50_000, rows - start)
                    fl = np.asarray(view.getcol("FLAG", startrow=start, nrow=count), dtype=bool)
                    total += int(fl.size)
                    flagged += int(np.count_nonzero(fl))
                extras["imaging_input_spw3_8_counts"][label] = {
                    "rows": rows,
                    "total_samples": total,
                    "flagged_samples": flagged,
                    "unflagged_samples": total - flagged,
                }
            finally:
                view.close()
        finally:
            tb.close()

    # Check intermediate flag backups when present on both sides.
    backup_pairs = [
        ("pband_pre_rflag_bpcal", "3C129_pband.ms", "flags.flagdata_3", "flags.flagdata_1"),
        ("pband_pre_applycal_all", "3C129_pband.ms", "flags.applycal_2", "flags.applycal_2"),
        ("target_pre_rflag", "3C129_pband_target.ms", "flags.flagdata_1", "flags.flagdata_1"),
        ("target_pre_extend", "3C129_pband_target.ms", "flags.flagdata_2", "flags.flagdata_2"),
        ("target_pre_selfcal_apply", "3C129_pband_target.ms", "flags.applycal_1", "flags.applycal_1"),
    ]
    for label, ms_name, casa_ver, native_ver in backup_pairs:
        c_bk = casa_dir / f"{ms_name}.flagversions" / casa_ver
        n_bk = native_dir / f"{ms_name}.flagversions" / native_ver
        if c_bk.is_dir() and n_bk.is_dir():
            extras["flag_checkpoints"][label] = _stream_flag_comparison(
                c_bk,
                n_bk,
                row_key_ms_casa=casa_dir / ms_name,
                row_key_ms_native=native_dir / ms_name,
            )

    out_path = Path(args.out).resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(extras, indent=2) + "\n", encoding="utf-8")
    return 0


def build_unified_report(
    *,
    independent_comparison: dict[str, Any] | None,
    controlled_comparison: dict[str, Any] | None,
    pre_tfcrop_check: dict[str, Any] | None,
    tfcrop_selection_checks: dict[str, Any] | None,
    controlled_extras: dict[str, Any] | None,
    independent_timings: dict[str, Any] | None,
    controlled_timings: dict[str, Any] | None,
) -> dict[str, Any]:
    """Assemble independent results, controlled results, TFCrop selection checks, and #2838 timings."""
    return {
        "tutorial": "vla_3c129_pband_continuum",
        "issue": "#171",
        "performance_issue": "#2838",
        "thresholds": {
            "nrms_limit": NRMS_LIMIT,
            "sumwt_rel_limit": SUMWT_REL_LIMIT,
            "flag_disagreements_limit": 0,
            "mask_mismatch_limit": 0,
            "paired_plot_count": 22,
            "optional_plots": [OPTIONAL_PLOT_NAME],
        },
        "pre_tfcrop_identity_check": pre_tfcrop_check,
        "tfcrop_selection_checks": tfcrop_selection_checks,
        "independent": {
            "comparison": independent_comparison,
            "timings": independent_timings,
        },
        "controlled": {
            "comparison": controlled_comparison,
            "extras": controlled_extras,
            "timings": controlled_timings,
        },
    }


def _fmt_metric(val: Any, fmt: str = ".6g") -> str:
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return format(float(val), fmt)
    return "-"


def render_markdown_summary(report: dict[str, Any]) -> str:
    """Render a concise Markdown summary keeping independent results alongside the control."""
    lines = [
        "# VLA 3C129 P-band Continuum — 1.2 Controlled & Independent Comparison (#171, #2838)",
        "",
        "Original release thresholds preserved: `NRMS <= 1e-3`, `0` flag disagreements, `0` mask mismatches,",
        "`22` paired plots (optional antenna map `3C129_pband_plotants.png` reported separately).",
        "",
    ]

    tf_checks = report.get("tfcrop_selection_checks") or {}
    if tf_checks:
        lines.extend(
            [
                "## TFCrop selection check (starting from identical smoothed data, flags, and weights)",
                "",
                "| Case | Checkpoint | Differing flags | CASA-only | Native-only |",
                "| --- | --- | ---: | ---: | ---: |",
            ]
        )
        for case_name, checkpoints in tf_checks.items():
            if not isinstance(checkpoints, dict):
                continue
            for cp_name, info in checkpoints.items():
                if isinstance(info, dict) and "diff" in info:
                    lines.append(
                        f"| `{case_name}` | `{cp_name}` | {info['diff']:,} | "
                        f"{info.get('casa_only', 0):,} | {info.get('native_only', 0):,} |"
                    )
        lines.append("")

    ind_comp = (report.get("independent") or {}).get("comparison") or {}
    ctl_comp = (report.get("controlled") or {}).get("comparison") or {}

    if ind_comp or ctl_comp:
        lines.extend(
            [
                "## Key products: Independent vs Controlled (same post-TFCrop inputs)",
                "",
                "| Product | Independent NRMS / Diff | Independent Pass | Controlled NRMS / Diff | Controlled Pass |",
                "| --- | --- | :---: | --- | :---: |",
            ]
        )
        for cal in CALTABLE_NAMES:
            ci = (ind_comp.get("caltables") or {}).get(cal) or {}
            cc = (ctl_comp.get("caltables") or {}).get(cal) or {}
            lines.append(
                f"| `{cal}` | NRMS `{_fmt_metric(ci.get('cparam_nrms'))}`, flags `{ci.get('flag_disagreements', '-')}` "
                f"| {'PASS' if ci.get('passed') else 'FAIL'} "
                f"| NRMS `{_fmt_metric(cc.get('cparam_nrms'))}`, flags `{cc.get('flag_disagreements', '-')}` "
                f"| {'PASS' if cc.get('passed') else 'FAIL'} |"
            )

        img_keys = sorted(set((ind_comp.get("images") or {}).keys()) | set((ctl_comp.get("images") or {}).keys()))
        for img in img_keys:
            ii = (ind_comp.get("images") or {}).get(img) or {}
            ic = (ctl_comp.get("images") or {}).get(img) or {}
            lines.append(
                f"| `{img}` | NRMS `{_fmt_metric(ii.get('nrms'))}`, mask `{ii.get('mask_mismatch', '-')}` "
                f"| {'PASS' if ii.get('passed') else 'FAIL'} "
                f"| NRMS `{_fmt_metric(ic.get('nrms'))}`, mask `{ic.get('mask_mismatch', '-')}` "
                f"| {'PASS' if ic.get('passed') else 'FAIL'} |"
            )
        lines.append("")

    for label, comp in (("Independent", ind_comp), ("Controlled", ctl_comp)):
        if not comp:
            continue
        pngs = comp.get("pngs") or {}
        opt = comp.get("optional_pngs") or {}
        ok = sum(1 for v in pngs.values() if isinstance(v, dict) and v.get("passed"))
        opt_desc = ", ".join(
            f"`{k}` (casa={v.get('casa_exists')}, native={v.get('native_exists')}, deferred={v.get('deferred')})"
            for k, v in opt.items()
            if isinstance(v, dict)
        ) or "none"
        lines.append(f"- **{label} plots:** {ok}/{len(pngs)} paired plots passed; optional antenna map: {opt_desc}.")

    ind_timings = (report.get("independent") or {}).get("timings") or {}
    ctl_timings = (report.get("controlled") or {}).get("timings") or {}
    if ind_timings or ctl_timings:
        lines.extend(
            [
                "",
                "## Matched-input vs Independent Timings (#2838 coordination)",
                "",
                f"- Independent native total wall: `{ind_timings.get('total_wall_seconds', '-')}` s",
                f"- Controlled native downstream wall: `{ctl_timings.get('total_wall_seconds', '-')}` s",
            ]
        )
    lines.append("")
    return "\n".join(lines)


def _run_subprocess(cmd: list[str], *, env: dict[str, str], log_path: Path | None = None) -> None:
    completed = subprocess.run(cmd, env=env, capture_output=log_path is not None, text=True)
    if log_path is not None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(
            f"$ {' '.join(cmd)} (rc={completed.returncode})\n"
            f"--- STDOUT ---\n{completed.stdout}\n--- STDERR ---\n{completed.stderr}\n",
            encoding="utf-8",
        )
    if completed.returncode != 0:
        detail = f" (see {log_path})" if log_path is not None else ""
        raise RuntimeError(f"Command failed with rc={completed.returncode}: {' '.join(cmd)}{detail}")


def _stage_oracle(oracle_dir: Path, work_root: Path) -> Path:
    casa_dir = work_root / "casa"
    if (casa_dir / "3C129_pband.ms").is_dir() and (casa_dir / "3C129_clean_sc0.image.tt0").is_dir():
        return casa_dir
    if (oracle_dir / "3C129_pband.ms").is_dir():
        return oracle_dir
    archive = oracle_dir / "casa.tar.gz"
    if not archive.is_file():
        raise FileNotFoundError(f"Oracle archive not found at {archive}")
    casa_dir.mkdir(parents=True, exist_ok=True)
    tar_bin = shutil.which("tar")
    if tar_bin is not None:
        subprocess.run([tar_bin, "-xzf", str(archive), "-C", str(casa_dir)], check=True)
    else:
        with tarfile.open(archive, "r:gz") as tf:
            tf.extractall(casa_dir, filter="data")
    # Handle archives that wrap contents in a top-level `casa/` directory.
    nested = casa_dir / "casa"
    if nested.is_dir() and not (casa_dir / "3C129_pband.ms").is_dir():
        return nested
    return casa_dir


def _run_orchestrator(args: argparse.Namespace) -> int:
    work_root = Path(args.work_root).resolve()
    work_root.mkdir(parents=True, exist_ok=True)
    stages = (
        {"stage-oracle", "independent", "pre-tfcrop", "tfcrop-selection", "controlled-downstream", "compare"}
        if args.stages == "all"
        else {s.strip() for s in args.stages.split(",") if s.strip()}
    )

    siteconfig = work_root / "casasiteconfig.py"
    _write_siteconfig(siteconfig, Path(args.measures_path).resolve())

    base_env = os.environ.copy()
    base_env["CASA_RS_MEASURESPATH"] = str(Path(args.measures_path).resolve())
    base_env["CASA_RS_VLA_ANTPOS_DIR"] = str(Path(args.antpos_dir).resolve())
    base_env["MPLBACKEND"] = "Agg"
    base_env["QT_QPA_PLATFORM"] = "offscreen"

    casa_env = dict(base_env)
    casa_env["CASASITECONFIG"] = str(siteconfig)
    casa_env.setdefault("DISPLAY", ":0")

    # Preserve venv symlink paths (Path.resolve() would bypass the venv pyvenv.cfg).
    casa_python = os.path.abspath(os.path.expanduser(str(args.casa_python)))
    native_python = os.path.abspath(os.path.expanduser(str(args.native_python)))
    self_script = str(Path(__file__).resolve())

    casa_dir = Path(args.casa_dir).resolve() if args.casa_dir else _stage_oracle(Path(args.oracle_dir).resolve(), work_root)

    ind_dir = work_root / "independent" / "native"
    ind_timings_path = work_root / "independent" / "timings.json"
    if "independent" in stages:
        if not (args.reuse_existing and (ind_dir / "3C129_clean_sc0.image.tt0").is_dir()):
            _run_subprocess(
                [
                    native_python,
                    self_script,
                    "--worker",
                    "run-independent",
                    "--work-dir",
                    str(ind_dir),
                    "--data-dir",
                    str(Path(args.data_dir).resolve()),
                    "--timings-out",
                    str(ind_timings_path),
                ],
                env=base_env,
                log_path=work_root / "independent" / "native.log",
            )

    pre_tfcrop_ms = work_root / "staged" / "3C129_pband_pre_tfcrop.ms"
    pre_tfcrop_check_path = work_root / "pre_tfcrop_check.json"
    if "pre-tfcrop" in stages:
        if not (args.reuse_existing and pre_tfcrop_ms.is_dir()):
            raw_src = ind_dir / "3C129.ms" if (ind_dir / "3C129.ms").is_dir() else casa_dir / "3C129.ms"
            if raw_src.is_dir():
                pre_tfcrop_ms.parent.mkdir(parents=True, exist_ok=True)
                if pre_tfcrop_ms.exists():
                    shutil.rmtree(pre_tfcrop_ms)
                _run_subprocess(
                    [
                        casa_python,
                        "-c",
                        (
                            "from casatasks import hanningsmooth; "
                            f"hanningsmooth(vis={str(raw_src)!r}, outputvis={str(pre_tfcrop_ms)!r}, "
                            "datacolumn='data', spw='0~15')"
                        ),
                    ],
                    env=casa_env,
                    log_path=work_root / "logs" / "prepare_pre_tfcrop.log",
                )
            else:
                _run_subprocess(
                    [
                        casa_python,
                        self_script,
                        "--worker",
                        "prepare-ms",
                        "--src-ms",
                        str(casa_dir / "3C129_pband.ms"),
                        "--dst-ms",
                        str(pre_tfcrop_ms),
                        "--flag-backup",
                        str(casa_dir / "3C129_pband.ms.flagversions" / "flags.flagdata_1"),
                        "--restore-weights-from-sigma",
                    ],
                    env=casa_env,
                    log_path=work_root / "logs" / "prepare_pre_tfcrop.log",
                )
        ind_pre_bk = ind_dir / "3C129_pband.ms.flagversions" / "flags.flagdata_1"
        casa_pre_ref = casa_dir / "3C129_pband.ms.flagversions" / "flags.flagdata_1"
        if ind_pre_bk.is_dir():
            ref_tbl = casa_pre_ref if casa_pre_ref.is_dir() else pre_tfcrop_ms
            ref_key_ms = casa_dir / "3C129_pband.ms" if casa_pre_ref.is_dir() else pre_tfcrop_ms
            _run_subprocess(
                [
                    casa_python,
                    self_script,
                    "--worker",
                    "compare-flags",
                    "--casa-table",
                    str(ref_tbl),
                    "--native-table",
                    str(ind_pre_bk),
                    "--casa-key-ms",
                    str(ref_key_ms),
                    "--native-key-ms",
                    str(ind_dir / "3C129_pband.ms"),
                    "--out",
                    str(pre_tfcrop_check_path),
                ],
                env=casa_env,
                log_path=work_root / "logs" / "pre_tfcrop_check.log",
            )

    tfcrop_checks_path = work_root / "tfcrop_selection_checks.json"
    if "tfcrop-selection" in stages:
        tf_root = work_root / "tfcrop_selection"
        tf_results: dict[str, Any] = {}
        cases = (
            ("guide_default", "guide_default", "guide_default"),
            ("no_auto_extend", "no_auto_extend", "no_auto_extend"),
            ("restore_unselected_on_casa", "restore_unselected", "guide_default"),
        )
        for case_name, casa_mode, native_mode in cases:
            case_dir = tf_root / case_name
            c_ms = case_dir / "casa" / "3C129_pband.ms"
            n_ms = case_dir / "native" / "3C129_pband.ms"
            for engine, py_bin, env_map, ms_dst, tf_mode in (
                ("casa", casa_python, casa_env, c_ms, casa_mode),
                ("native", native_python, base_env, n_ms, native_mode),
            ):
                done_marker = ms_dst.parent / f"{ms_dst.name}.flagversions" / "flags.after_extend"
                if args.reuse_existing and done_marker.is_dir():
                    continue
                _clone_tree(pre_tfcrop_ms, ms_dst)
                cmd = [
                    py_bin,
                    self_script,
                    "--worker",
                    "run-tfcrop-sequence",
                    "--engine",
                    engine,
                    "--tfcrop-mode",
                    tf_mode,
                    "--ms-path",
                    str(ms_dst),
                    "--timings-out",
                    str(case_dir / f"{engine}_timings.json"),
                ]
                if args.tfcrop_spw:
                    cmd.extend(["--spw", args.tfcrop_spw])
                _run_subprocess(cmd, env=env_map, log_path=case_dir / f"{engine}.log")

            case_summary: dict[str, Any] = {}
            for cp_name, bk_name in (
                ("after_pass1_xy_yx", "flags.after_pass1"),
                ("after_pass2_xx_yy", "flags.after_pass2"),
                ("after_separate_extend", "flags.after_extend"),
            ):
                cp_out = case_dir / f"diff_{cp_name}.json"
                before_bk = (
                    c_ms.parent / f"{c_ms.name}.flagversions" / "flags.pre_tfcrop"
                    if cp_name == "after_pass1_xy_yx"
                    else n_ms.parent / f"{n_ms.name}.flagversions" / "flags.after_pass1"
                    if cp_name == "after_pass2_xx_yy"
                    else c_ms.parent / f"{c_ms.name}.flagversions" / "flags.after_pass2"
                )
                _run_subprocess(
                    [
                        casa_python,
                        self_script,
                        "--worker",
                        "compare-flags",
                        "--casa-table",
                        str(c_ms.parent / f"{c_ms.name}.flagversions" / bk_name),
                        "--native-table",
                        str(n_ms.parent / f"{n_ms.name}.flagversions" / bk_name),
                        "--before-table",
                        str(before_bk),
                        "--casa-key-ms",
                        str(c_ms),
                        "--native-key-ms",
                        str(n_ms),
                        "--out",
                        str(cp_out),
                    ],
                    env=casa_env,
                    log_path=case_dir / f"diff_{cp_name}.log",
                )
                case_summary[cp_name] = json.loads(cp_out.read_text(encoding="utf-8"))
            tf_results[case_name] = case_summary
        tfcrop_checks_path.write_text(json.dumps(tf_results, indent=2) + "\n", encoding="utf-8")

    ctl_dir = work_root / "controlled" / "native"
    ctl_timings_path = work_root / "controlled" / "timings.json"
    if "controlled-downstream" in stages:
        if not (args.reuse_existing and (ctl_dir / "3C129_clean_sc0.image.tt0").is_dir()):
            ctl_ms = ctl_dir / "3C129_pband.ms"
            local_casa_post_extend = work_root / "tfcrop_selection" / "guide_default" / "casa" / "3C129_pband.ms"
            oracle_post_extend = casa_dir / "3C129_pband.ms.flagversions" / "flags.applycal_1"
            flag_src = local_casa_post_extend if local_casa_post_extend.is_dir() else oracle_post_extend
            use_pre_tfcrop = pre_tfcrop_ms.is_dir()
            prep_cmd = [
                casa_python,
                self_script,
                "--worker",
                "prepare-ms",
                "--src-ms",
                str(pre_tfcrop_ms if use_pre_tfcrop else casa_dir / "3C129_pband.ms"),
                "--dst-ms",
                str(ctl_ms),
                "--flag-backup",
                str(flag_src),
            ]
            if not use_pre_tfcrop:
                prep_cmd.append("--restore-weights-from-sigma")
            _run_subprocess(
                prep_cmd,
                env=casa_env,
                log_path=work_root / "controlled" / "prepare_ms.log",
            )
            cmd = [
                native_python,
                self_script,
                "--worker",
                "run-controlled-downstream",
                "--work-dir",
                str(ctl_dir),
                "--data-dir",
                str(Path(args.data_dir).resolve()),
                "--casa-dir",
                str(casa_dir),
                "--timings-out",
                str(ctl_timings_path),
            ]
            if pre_tfcrop_ms.is_dir():
                cmd.extend(["--pre-tfcrop-ms", str(pre_tfcrop_ms)])
            if (ind_dir / "3C129.ms").is_dir():
                cmd.extend(["--raw-ms", str(ind_dir / "3C129.ms")])
            _run_subprocess(cmd, env=base_env, log_path=work_root / "controlled" / "native.log")

    if "compare" in stages:
        compare_script = str(_THIS_DIR / "compare_products.py")
        ind_comp_path = work_root / "independent" / "comparison.json"
        ctl_comp_path = work_root / "controlled" / "comparison.json"
        ctl_extras_path = work_root / "controlled" / "extras.json"

        for target_dir, out_json, plots_dir, log_file in (
            (ind_dir, ind_comp_path, work_root / "independent" / "plots", work_root / "independent" / "compare.log"),
            (ctl_dir, ctl_comp_path, work_root / "controlled" / "plots", work_root / "controlled" / "compare.log"),
        ):
            if not (target_dir / "3C129_pband.ms").is_dir():
                continue
            # compare_products exits non-zero when parity checks fail; preserve JSON report without raising.
            proc = subprocess.run(
                [
                    casa_python,
                    compare_script,
                    "--tutorial",
                    "vla_3c129_pband_continuum",
                    "--casa-dir",
                    str(casa_dir),
                    "--native-dir",
                    str(target_dir),
                    "--plots-dir",
                    str(plots_dir),
                    "--out",
                    str(out_json),
                ],
                env=casa_env,
                capture_output=True,
                text=True,
            )
            log_file.write_text(
                f"rc={proc.returncode}\n--- STDOUT ---\n{proc.stdout}\n--- STDERR ---\n{proc.stderr}\n",
                encoding="utf-8",
            )

        if (ctl_dir / "3C129_pband.ms").is_dir():
            _run_subprocess(
                [
                    casa_python,
                    self_script,
                    "--worker",
                    "inspect-extras",
                    "--casa-dir",
                    str(casa_dir),
                    "--native-dir",
                    str(ctl_dir),
                    "--out",
                    str(ctl_extras_path),
                ],
                env=casa_env,
                log_path=work_root / "controlled" / "extras.log",
            )

        def _load_opt(p: Path) -> dict[str, Any] | None:
            return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else None

        unified = build_unified_report(
            independent_comparison=_load_opt(ind_comp_path),
            controlled_comparison=_load_opt(ctl_comp_path),
            pre_tfcrop_check=_load_opt(pre_tfcrop_check_path),
            tfcrop_selection_checks=_load_opt(tfcrop_checks_path),
            controlled_extras=_load_opt(ctl_extras_path),
            independent_timings=_load_opt(ind_timings_path),
            controlled_timings=_load_opt(ctl_timings_path),
        )
        (work_root / "controlled_comparison.json").write_text(json.dumps(unified, indent=2) + "\n", encoding="utf-8")
        (work_root / "controlled_comparison.md").write_text(render_markdown_summary(unified), encoding="utf-8")
        print(f"Wrote {work_root / 'controlled_comparison.json'} and {work_root / 'controlled_comparison.md'}")

    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", choices=(
        "prepare-ms",
        "compare-flags",
        "run-tfcrop-sequence",
        "run-independent",
        "run-controlled-downstream",
        "inspect-extras",
    ))
    parser.add_argument("--work-root", type=Path, default=Path("/Volumes/GLENDENNING4TB/casa-rs/experiments/r12_3c129_control"))
    parser.add_argument("--oracle-dir", type=Path, default=DEFAULT_ORACLE_DIR)
    parser.add_argument("--casa-dir", type=Path)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--antpos-dir", type=Path, default=DEFAULT_ANTPOS_DIR)
    parser.add_argument("--measures-path", type=Path, default=DEFAULT_MEASURES_PATH)
    parser.add_argument("--casa-python", type=Path, default=DEFAULT_CASA_PYTHON)
    parser.add_argument("--native-python", type=Path, default=Path(sys.executable))
    parser.add_argument("--stages", default="all", help="Comma-separated stages or 'all'.")
    parser.add_argument("--tfcrop-spw", default="", help="Optional SPW filter for TFCrop check.")
    parser.add_argument("--reuse-existing", action="store_true")

    # Worker-specific arguments.
    parser.add_argument("--src-ms", type=Path)
    parser.add_argument("--dst-ms", type=Path)
    parser.add_argument("--flag-backup", type=Path)
    parser.add_argument("--restore-weights-from-sigma", action="store_true")
    parser.add_argument("--casa-table", type=Path)
    parser.add_argument("--native-table", type=Path)
    parser.add_argument("--before-table", type=Path)
    parser.add_argument("--casa-key-ms", type=Path)
    parser.add_argument("--native-key-ms", type=Path)
    parser.add_argument("--spw-filter", default=None)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--engine", choices=("casa", "native"))
    parser.add_argument("--tfcrop-mode", choices=("guide_default", "no_auto_extend", "restore_unselected"))
    parser.add_argument("--ms-path", type=Path)
    parser.add_argument("--spw", default="")
    parser.add_argument("--work-dir", type=Path)
    parser.add_argument("--timings-out", type=Path)
    parser.add_argument("--pre-tfcrop-ms", type=Path)
    parser.add_argument("--raw-ms", type=Path)
    parser.add_argument("--native-dir", type=Path)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.worker == "prepare-ms":
        return _worker_prepare_ms(args)
    if args.worker == "compare-flags":
        return _worker_compare_flags(args)
    if args.worker == "run-tfcrop-sequence":
        return _worker_run_tfcrop_sequence(args)
    if args.worker == "run-independent":
        return _worker_run_independent(args)
    if args.worker == "run-controlled-downstream":
        return _worker_run_controlled_downstream(args)
    if args.worker == "inspect-extras":
        return _worker_inspect_extras(args)
    return _run_orchestrator(args)


if __name__ == "__main__":
    raise SystemExit(main())
