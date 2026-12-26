#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Generate a self-contained HTML parity report for CASA vs. casa-rs tutorials."""

from __future__ import annotations

import argparse
import base64
import html
import json
import math
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, NamedTuple

REPO_ROOT = Path(__file__).resolve().parents[2]
ISSUE_URL_BASE = "https://github.com/bglenden/casa-rs/issues/"
NRMS_LIMIT = 1e-3

_LOG_HEADER_RE = re.compile(
    r"\(engine=(casa|native), rc=(-?\d+), elapsed=(?:(\d+(?:\.\d+)?)s|unavailable)\)"
    r"(?: pair=(reference|[0-9a-f]{32}))?$"
)
_ISSUE_REF_RE = re.compile(r"(?<!&)#(\d+)")

REPORT_CSS = """
:root {
  color-scheme: light dark;
  --bg-light: #f7f8fa;
  --bg-dark: #0f141b;
  --surface-light: #ffffff;
  --surface-dark: #161d26;
  --surface-alt-light: #eef2f7;
  --surface-alt-dark: #1e2733;
  --text-light: #18202c;
  --text-dark: #e8edf4;
  --muted-light: #4f5d70;
  --muted-dark: #9fb0c5;
  --border-light: #d5dce6;
  --border-dark: #2c3849;
  --accent-light: #0b57d0;
  --accent-dark: #7cb3ff;
  --pass-bg-light: #e6f4ea;
  --pass-bg-dark: #163322;
  --pass-fg-light: #116329;
  --pass-fg-dark: #7ee787;
  --warn-bg-light: #fff3d6;
  --warn-bg-dark: #3a2b0d;
  --warn-fg-light: #8a5300;
  --warn-fg-dark: #f2cc60;
  --fail-bg-light: #fce8e6;
  --fail-bg-dark: #3d1619;
  --fail-fg-light: #a50e0e;
  --fail-fg-dark: #ff8c8c;
  --casa-bar-light: #c26a00;
  --casa-bar-dark: #f09b36;
  --native-bar-light: #0b57d0;
  --native-bar-dark: #63a4ff;

  --bg: var(--bg-light);
  --surface: var(--surface-light);
  --surface-alt: var(--surface-alt-light);
  --text: var(--text-light);
  --muted: var(--muted-light);
  --border: var(--border-light);
  --accent: var(--accent-light);
  --pass-bg: var(--pass-bg-light);
  --pass-fg: var(--pass-fg-light);
  --warn-bg: var(--warn-bg-light);
  --warn-fg: var(--warn-fg-light);
  --fail-bg: var(--fail-bg-light);
  --fail-fg: var(--fail-fg-light);
  --casa-bar: var(--casa-bar-light);
  --native-bar: var(--native-bar-light);
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: var(--bg-dark);
    --surface: var(--surface-dark);
    --surface-alt: var(--surface-alt-dark);
    --text: var(--text-dark);
    --muted: var(--muted-dark);
    --border: var(--border-dark);
    --accent: var(--accent-dark);
    --pass-bg: var(--pass-bg-dark);
    --pass-fg: var(--pass-fg-dark);
    --warn-bg: var(--warn-bg-dark);
    --warn-fg: var(--warn-fg-dark);
    --fail-bg: var(--fail-bg-dark);
    --fail-fg: var(--fail-fg-dark);
    --casa-bar: var(--casa-bar-dark);
    --native-bar: var(--native-bar-dark);
  }
}
@supports (color: light-dark(white, black)) {
  :root {
    --bg: light-dark(var(--bg-light), var(--bg-dark));
    --surface: light-dark(var(--surface-light), var(--surface-dark));
    --surface-alt: light-dark(var(--surface-alt-light), var(--surface-alt-dark));
    --text: light-dark(var(--text-light), var(--text-dark));
    --muted: light-dark(var(--muted-light), var(--muted-dark));
    --border: light-dark(var(--border-light), var(--border-dark));
    --accent: light-dark(var(--accent-light), var(--accent-dark));
    --pass-bg: light-dark(var(--pass-bg-light), var(--pass-bg-dark));
    --pass-fg: light-dark(var(--pass-fg-light), var(--pass-fg-dark));
    --warn-bg: light-dark(var(--warn-bg-light), var(--warn-bg-dark));
    --warn-fg: light-dark(var(--warn-fg-light), var(--warn-fg-dark));
    --fail-bg: light-dark(var(--fail-bg-light), var(--fail-bg-dark));
    --fail-fg: light-dark(var(--fail-fg-light), var(--fail-fg-dark));
    --casa-bar: light-dark(var(--casa-bar-light), var(--casa-bar-dark));
    --native-bar: light-dark(var(--native-bar-light), var(--native-bar-dark));
  }
}
* { box-sizing: border-box; }
body {
  margin: 0;
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  line-height: 1.5;
  background: var(--bg);
  color: var(--text);
}
:where(a, button, summary, [tabindex]):focus-visible {
  outline: 3px solid var(--accent);
  outline-offset: 2px;
}
.skip-link {
  position: absolute;
  inset-block-start: -100px;
  inset-inline-start: 1rem;
  background: var(--accent);
  color: #fff;
  padding: 0.5rem 0.9rem;
  border-radius: 6px;
  z-index: 100;
  text-decoration: none;
  font-weight: 600;
}
.skip-link:focus { inset-block-start: 1rem; }
a { color: var(--accent); }
.page-shell { max-width: 1320px; margin: 0 auto; padding: 1.5rem 1.25rem 3rem; }
.report-header {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 1.25rem 1.5rem;
  margin-block-end: 1.25rem;
}
.report-header h1 { margin: 0 0 0.4rem; font-size: 1.65rem; }
.meta-row {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem 1.25rem;
  color: var(--muted);
  font-size: 0.92rem;
}
.section-nav {
  margin-block-start: 0.9rem;
  padding-block-start: 0.75rem;
  border-top: 1px solid var(--border);
}
.section-nav ul {
  list-style: none;
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem 0.9rem;
  margin: 0;
  padding: 0;
}
.section-nav a {
  display: inline-block;
  padding: 0.2rem 0.45rem;
  border-radius: 6px;
  text-decoration: none;
  font-size: 0.9rem;
  font-weight: 500;
}
.section-nav a:hover { background: var(--surface-alt); text-decoration: underline; }
section { margin-block-start: 2rem; }
section > h2 {
  font-size: 1.3rem;
  margin: 0 0 0.9rem;
  padding-block-end: 0.35rem;
  border-bottom: 2px solid var(--border);
}
.kpi-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(185px, 1fr));
  gap: 0.85rem;
  margin-block-end: 1.25rem;
}
.kpi-card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 0.9rem 1rem;
}
.kpi-label { font-size: 0.82rem; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }
.kpi-value { font-size: 1.55rem; font-weight: 700; margin: 0.15rem 0; font-variant-numeric: tabular-nums; }
.kpi-sub { font-size: 0.84rem; color: var(--muted); }
.badge {
  display: inline-block;
  padding: 0.15rem 0.55rem;
  border-radius: 999px;
  font-size: 0.76rem;
  font-weight: 700;
  letter-spacing: 0.03em;
  white-space: nowrap;
}
.badge-pass { background: var(--pass-bg); color: var(--pass-fg); }
.badge-warn { background: var(--warn-bg); color: var(--warn-fg); }
.badge-fail { background: var(--fail-bg); color: var(--fail-fg); }
.badge-neutral { background: var(--surface-alt); color: var(--text); }
.table-wrapper {
  overflow: auto;
  max-inline-size: 100%;
  max-block-size: 560px;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 10px;
  container-type: inline-size;
}
table {
  width: 100%;
  border-collapse: separate;
  border-spacing: 0;
  font-size: 0.9rem;
  font-variant-numeric: tabular-nums;
}
caption {
  text-align: left;
  font-weight: 600;
  padding: 0.7rem 0.9rem;
  border-bottom: 1px solid var(--border);
  background: var(--surface-alt);
}
thead th {
  position: sticky;
  inset-block-start: 0;
  z-index: 2;
  background: var(--surface-alt);
  text-align: left;
  padding: 0.55rem 0.75rem;
  border-bottom: 1px solid var(--border);
  white-space: nowrap;
}
tbody th {
  position: sticky;
  inset-inline-start: 0;
  z-index: 1;
  background: var(--surface);
  text-align: left;
  font-weight: 600;
}
th, td {
  padding: 0.5rem 0.75rem;
  border-bottom: 1px solid var(--border);
  vertical-align: top;
}
tbody tr:last-child th, tbody tr:last-child td { border-bottom: none; }
td.num, th.num { text-align: right; white-space: nowrap; }
code {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 0.86em;
  background: var(--surface-alt);
  padding: 0.08rem 0.3rem;
  border-radius: 4px;
}
.bar-group { display: flex; flex-direction: column; gap: 0.3rem; min-width: 190px; }
.bar-row { display: grid; grid-template-columns: 56px 1fr 56px; align-items: center; gap: 0.45rem; font-size: 0.8rem; }
.bar-track { height: 10px; background: var(--surface-alt); border-radius: 999px; overflow: hidden; }
.bar-fill { height: 100%; border-radius: 999px; }
.bar-casa { background: var(--casa-bar); }
.bar-native { background: var(--native-bar); }
.tutorial-card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 1.2rem 1.35rem;
  margin-block-start: 1.4rem;
}
.tutorial-card-header {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: baseline;
  gap: 0.6rem 1rem;
  padding-block-end: 0.75rem;
  border-bottom: 1px solid var(--border);
}
.tutorial-card-header h3 { margin: 0; font-size: 1.18rem; }
.task-list { display: flex; flex-wrap: wrap; gap: 0.35rem; margin: 0.65rem 0; }
.notes-list { margin: 0.65rem 0; padding-inline-start: 1.25rem; }
.notes-list li { margin-block-end: 0.25rem; }
.sub-heading { margin: 1.1rem 0 0.5rem; font-size: 0.98rem; color: var(--muted); text-transform: uppercase; letter-spacing: 0.03em; }
.plots-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(360px, 1fr));
  gap: 1rem;
  margin-block-start: 0.65rem;
}
figure.plot-card {
  margin: 0;
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 0.75rem;
  background: var(--surface-alt);
}
.plot-trigger {
  display: block;
  width: 100%;
  padding: 0;
  border: 1px solid var(--border);
  border-radius: 6px;
  background: #fff;
  cursor: zoom-in;
  overflow: hidden;
}
.plot-trigger img { display: block; width: 100%; height: auto; }
figure.plot-card figcaption { margin-block-start: 0.55rem; font-size: 0.85rem; }
.plot-meta { display: flex; flex-wrap: wrap; gap: 0.4rem 0.8rem; color: var(--muted); margin-block-start: 0.25rem; }
details.artifact-details { margin-block-start: 0.9rem; }
details.artifact-details summary { cursor: pointer; font-weight: 600; color: var(--muted); }
dialog.lightbox {
  max-width: 95vw;
  max-height: 92vh;
  padding: 1rem;
  border: 1px solid var(--border);
  border-radius: 12px;
  background: var(--surface);
  color: var(--text);
}
dialog.lightbox::backdrop { background: rgba(0, 0, 0, 0.72); }
.lightbox-bar { display: flex; justify-content: space-between; align-items: center; gap: 1rem; margin-block-end: 0.75rem; }
.lightbox-bar button {
  padding: 0.35rem 0.75rem;
  border-radius: 6px;
  border: 1px solid var(--border);
  background: var(--surface-alt);
  color: var(--text);
  cursor: pointer;
  min-block-size: 32px;
}
.lightbox-img { display: block; max-width: 100%; max-height: calc(92vh - 5rem); height: auto; background: #fff; }
.report-footer { margin-block-start: 2.5rem; color: var(--muted); font-size: 0.85rem; text-align: center; }
"""

REPORT_JS = """
(() => {
  const dlg = document.getElementById("plot-lightbox");
  if (!dlg || typeof dlg.showModal !== "function") return;
  const img = document.getElementById("lightbox-img");
  const title = document.getElementById("lightbox-title");
  const closeBtn = document.getElementById("lightbox-close");
  for (const btn of document.querySelectorAll(".plot-trigger")) {
    btn.addEventListener("click", () => {
      img.src = btn.dataset.src || "";
      img.alt = btn.dataset.alt || "";
      title.textContent = btn.dataset.title || "";
      dlg.showModal();
    });
  }
  closeBtn.addEventListener("click", () => dlg.close());
  dlg.addEventListener("click", (ev) => {
    if (ev.target === dlg) dlg.close();
  });
})();
"""


def parse_engine_log_header(log_path: Path) -> tuple[int | None, float | None, str | None]:
    """Read only the runner header. A copied reference log keeps its original pair ID."""
    try:
        with log_path.open(encoding="utf-8", errors="replace") as log:
            match = _LOG_HEADER_RE.search(log.readline())
    except OSError:
        return None, None, None
    if not match or match[1] != log_path.stem:
        return None, None, None
    return int(match[2]), float(match[3]) if match[3] else None, match[4]


def collect_results_from_work_root(work_root: Path, registry: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Collect parity run results on disk under work_root aligned with registry entries."""
    results: list[dict[str, Any]] = []
    for entry in registry:
        tid = entry["id"]
        run_dir = work_root / tid
        comp_path = run_dir / "comparison.json"
        casa_log = run_dir / "casa.log"
        native_log = run_dir / "native.log"
        if not comp_path.is_file() and not casa_log.is_file() and not native_log.is_file():
            continue

        casa_rc, casa_sec, casa_pair = parse_engine_log_header(casa_log)
        native_rc, native_sec, native_pair = parse_engine_log_header(native_log)
        timing_source = "unverified"
        if native_pair == "reference":
            timing_source = "reference"
        elif native_pair and native_pair == casa_pair:
            timing_source = "paired"
        if comp_path.is_file():
            try:
                comparison = json.loads(comp_path.read_text(encoding="utf-8"))
            except json.JSONDecodeError as error:
                comparison = {"passed": False, "error": f"Invalid comparison.json: {error}"}
            if not isinstance(comparison, dict) or not isinstance(comparison.get("passed"), bool):
                comparison = {"passed": False, "error": "Invalid or missing boolean passed in comparison.json"}
        else:
            comparison = {"passed": False, "error": "missing comparison.json"}

        effective_casa_rc = -1 if casa_rc is None else casa_rc
        effective_native_rc = -1 if native_rc is None else native_rc
        results.append(
            {
                "id": tid,
                "script": entry["script"],
                "phase": entry["phase"],
                "run_dir": str(run_dir),
                "guide_title": entry.get("guide_title", tid),
                "guide_url": entry.get("guide_url", ""),
                "guide_oldid": entry.get("guide_oldid"),
                "tasks": list(entry.get("tasks", [])),
                "casa_rc": effective_casa_rc,
                "native_rc": effective_native_rc,
                "timing_source": timing_source,
                "casa_seconds": round(casa_sec or 0.0, 3),
                "native_seconds": round(native_sec or 0.0, 3),
                "passed": bool(
                    effective_casa_rc == 0
                    and effective_native_rc == 0
                    and comparison.get("passed") is True
                    and not _find_failing_items(comparison, set())
                ),
                "known_dispositions": list(entry.get("known_dispositions", [])),
                "known_disposition_products": list(entry.get("known_disposition_products", [])),
                "product_notes": dict(entry.get("product_notes", {})),
                "comparison": comparison,
            }
        )
    return results


def _extract_ms_map(comp: dict[str, Any]) -> dict[str, dict[str, Any]]:
    ms_map = comp.get("measurement_sets")
    if isinstance(ms_map, dict):
        return ms_map
    single = comp.get("measurement_set")
    if isinstance(single, dict):
        if "passed" not in single:
            # The original PPDISK comparison reports its two gates without a product verdict.
            passed = all(
                isinstance(single.get(key), (int, float)) and single[key] <= NRMS_LIMIT
                for key in ("data_nrms", "uvw_max_m")
            )
            single = {**single, "passed": passed}
        return {"measurement_set": single}
    return {}


def _mask_mismatches(entry: dict[str, Any]) -> int:
    if "mask_mismatch" in entry:
        return int(entry["mask_mismatch"])
    return int(entry.get("mask_disagreements", 0))


class _Failure(NamedTuple):
    product: str
    metric: str
    known: bool = False


def _product_failure(name: str, info: dict[str, Any], known_products: set[str]) -> _Failure:
    """A registered numerical discrepancy cannot explain a missing or invalid product."""
    if info.get("error"):
        return _Failure(name, str(info["error"]))
    if info.get("known_casa_bug"):
        # Native-only inspection records a peak but provides no paired NRMS.
        reason = str(info["known_casa_bug"])
        peak = info.get("peak_native")
        if (info.get("casa_exists") is False and info.get("native_exists") is True
                and info.get("finite") is True and type(peak) in (int, float) and math.isfinite(peak) and peak > 0):
            return _Failure(name, f"{reason} (native peak {peak:.3e})", name in known_products)
        return _Failure(name, f"{reason} (missing or invalid native evidence)")
    for key in ("casa_exists", "native_exists", "shape_equal", "rows_equal", "finite", "unit_ok", "unit_equal"):
        if info.get(key) is False:
            return _Failure(name, f"{key}=false")
    if (info.get("metadata") or {}).get("unit") is False:
        return _Failure(name, "unit mismatch")
    value = info.get("nrms", info.get("cparam_nrms", info.get("data_nrms")))
    values = list(value.values()) if isinstance(value, dict) else [value]
    if not values or not all(type(v) in (int, float) and math.isfinite(v) for v in values):
        return _Failure(name, "No finite NRMS comparison")
    if isinstance(value, dict):
        metric = ", ".join(f"{col} NRMS {v:.3e}" for col, v in value.items())
    elif "cparam_nrms" in info:
        metric = f"CPARAM NRMS {value:.3e}, flag_diff={info.get('flag_disagreements', 0)}"
    else:
        metric = f"NRMS {value:.3e}, mask_diff={_mask_mismatches(info)}"
    return _Failure(name, metric, name in known_products)


def _product_groups(comp: dict[str, Any]) -> tuple[dict[str, Any], ...]:
    return comp.get("images") or {}, _extract_ms_map(comp), comp.get("caltables") or {}, comp.get("fits") or {}


# The numeric leaves written by compare_tranche3._compare_dict_numbers have
# the form "key.[index].actual != expected". Missing keys, length/type
# errors and convergence flags must never inherit a numeric disposition.
_NUMBER = r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?"
_NUMERIC_DIFF = re.compile(rf"(?:.*\.)?{_NUMBER} != {_NUMBER}")


def _find_failing_items(comp: dict[str, Any], known_products: set[str]) -> list[_Failure]:
    """Keep independent checks visible even alongside a documented product difference."""
    if comp.get("error"):
        return [_Failure("execution", str(comp["error"]))]

    failures = [_Failure(name, str(detail)) for name, detail in (comp.get("task_errors") or {}).items()]
    if comp.get("manual_automask_restarted") is False:
        failures.append(_Failure("manual_automask_restarted", "missing successful restart"))
    for diff in comp.get("summary_diffs") or []:
        known = "summary_diffs" in known_products and _NUMERIC_DIFF.fullmatch(str(diff)) is not None
        failures.append(_Failure("summary_diffs", str(diff), known))
    groups = _product_groups(comp)
    if comp.get("passed") is True and not any(groups):
        failures.append(_Failure("comparison", "No scientific products compared"))
    for products in groups:
        for name, info in products.items():
            if not isinstance(info, dict) or not isinstance(info.get("passed"), bool):
                failures.append(_Failure(name, "Missing or invalid product verdict"))
            elif not info["passed"]:
                failures.append(_product_failure(name, info, known_products))

    for bucket in ("imhead", "imstat", "overlay_points"):
        for name, info in (comp.get(bucket) or {}).items():
            if isinstance(info, dict) and info.get("passed") is not True:
                failures.append(_Failure(name, str(info.get("error") or f"{bucket} check failed")))

    listobs = comp.get("listobs")
    if isinstance(listobs, dict) and listobs.get("passed") is not True:
        failures.append(_Failure("listobs", "missing or different field, scan or row counts"))
    snr = comp.get("snr_stats")
    if isinstance(snr, dict) and snr.get("passed") is not True:
        failures.append(_Failure("snr_stats", "; ".join(snr.get("errors") or ["SNR check failed"])))

    for name, info in (comp.get("pngs") or {}).items():
        passed = info.get("passed", True) if isinstance(info, dict) else bool(info)
        if not passed:
            failures.append(_Failure(name, "plot check failed"))

    if comp.get("passed") is False and not failures:
        failures.append(_Failure("comparison", "Comparison failed without a recorded cause"))
    return failures


def _describe_passing_product(product: str, comp: dict[str, Any]) -> str:
    for products in _product_groups(comp):
        info = products.get(product)
        if isinstance(info, dict) and info.get("passed") is True:
            for key in ("nrms", "data_nrms", "cparam_nrms"):
                if isinstance(info.get(key), (int, float)):
                    return f"{key.upper()} {info[key]:.3e}"
            return "within tolerance"
    return "no comparison recorded"


def classify_result(result: dict[str, Any]) -> tuple[str, list[dict[str, str]]]:
    """Classify a tutorial result as PASS, KNOWN_DISPOSITION, or FAIL with reasons."""
    tid = str(result.get("id", ""))
    comp = result.get("comparison") or {}
    product_notes: dict[str, str] = dict(result.get("product_notes") or {})
    known_notes: list[str] = list(result.get("known_dispositions") or [])
    failures = _find_failing_items(comp, set(result.get("known_disposition_products") or []))
    if not comp.get("error") and (result.get("casa_rc", 0) != 0 or result.get("native_rc", 0) != 0):
        failures.insert(0, _Failure("execution", f"rc casa={result.get('casa_rc')}, casa-rs={result.get('native_rc')}"))

    if result.get("passed") is True and not failures:
        status = "PASS"
    elif failures and all(item.known for item in failures):
        status = "KNOWN_DISPOSITION"
    else:
        status = "FAIL"

    differences: list[dict[str, str]] = []
    seen_products: set[str] = set()
    for name, metric, is_known in failures:
        seen_products.add(name)
        reason = (product_notes.get(name) or "; ".join(known_notes) or metric) if is_known else metric
        differences.append(
            {
                "tutorial_id": tid,
                "product": name,
                "metric": metric,
                "category": "Known Disposition" if is_known else "Unexpected Failure",
                "reason": reason,
            }
        )

    for product, note in product_notes.items():
        if product in seen_products:
            continue
        differences.append(
            {
                "tutorial_id": tid,
                "product": product,
                "metric": _describe_passing_product(product, comp),
                "category": "Documented Divergence",
                "reason": note,
            }
        )

    existing_reasons = " ".join(d["reason"] for d in differences)
    for note in known_notes:
        if any(note in d["reason"] or d["reason"] in note for d in differences):
            continue
        if len(note) > 25 and note[:25] in existing_reasons:
            continue
        differences.append(
            {
                "tutorial_id": tid,
                "product": "tutorial setup",
                "metric": "-",
                "category": "Test Adaptation / Note",
                "reason": note,
            }
        )

    return status, differences


def _esc(value: Any) -> str:
    return html.escape(str(value), quote=True)


def _format_text(text: str) -> str:
    escaped = _esc(text)
    return _ISSUE_REF_RE.sub(
        lambda m: f'<a href="{ISSUE_URL_BASE}{m.group(1)}" target="_blank" rel="noopener noreferrer">#{m.group(1)}</a>',
        escaped,
    )


def _status_badge(status: str) -> str:
    if status == "PASS":
        return '<span class="badge badge-pass">PASS</span>'
    if status in {"KNOWN_DISPOSITION", "Known Disposition"}:
        return '<span class="badge badge-warn">KNOWN DISPOSITION</span>'
    if status in {"Documented Divergence", "Test Adaptation / Note"}:
        return f'<span class="badge badge-neutral">{_esc(status)}</span>'
    return f'<span class="badge badge-fail">{_esc(status)}</span>'


def _fmt_nrms(val: Any) -> str:
    if isinstance(val, (int, float)):
        return f"{float(val):.2e}"
    return "-"


def format_seconds(seconds: float, suffix: str = "") -> str:
    """Keep the existing zero sentinel in JSON but label missing measurements in reports."""
    return f"{seconds:.2f}{suffix}" if seconds > 0 else "-"


def _paired_timing(r: dict[str, Any]) -> bool:
    return (
        r.get("timing_source") == "paired"
        and r.get("passed") is True
        and r["casa_seconds"] > 0
        and r["native_seconds"] > 0
    )


def _row_speedup(r: dict[str, Any]) -> str:
    return _fmt_speedup(r["casa_seconds"], r["native_seconds"]) if _paired_timing(r) else "-"


def _paired_total(results: list[dict[str, Any]]) -> tuple[int, float, float]:
    paired = [r for r in results if _paired_timing(r)]
    return len(paired), sum(r["casa_seconds"] for r in paired), sum(r["native_seconds"] for r in paired)


def _fmt_speedup(casa_s: float, native_s: float) -> str:
    if casa_s <= 0 or native_s <= 0:
        return "-"
    ratio = casa_s / native_s
    if ratio >= 1.0:
        return f"{ratio:.2f}x faster"
    return f"{1.0 / ratio:.2f}x slower"


def _max_image_nrms(comp: dict[str, Any]) -> float | None:
    vals = [
        float(info["nrms"])
        for info in (comp.get("images") or {}).values()
        if isinstance(info, dict) and isinstance(info.get("nrms"), (int, float))
    ]
    return max(vals) if vals else None


def _max_ms_nrms(comp: dict[str, Any]) -> float | None:
    vals: list[float] = []
    for info in _extract_ms_map(comp).values():
        if not isinstance(info, dict):
            continue
        if isinstance(info.get("data_nrms"), (int, float)):
            vals.append(float(info["data_nrms"]))
        for v in (info.get("nrms") or {}).values():
            if isinstance(v, (int, float)):
                vals.append(float(v))
    return max(vals) if vals else None


def _render_overview(
    results: list[dict[str, Any]],
    classified: list[tuple[str, list[dict[str, str]]]],
) -> str:
    pass_cnt = sum(1 for st, _ in classified if st == "PASS")
    known_cnt = sum(1 for st, _ in classified if st == "KNOWN_DISPOSITION")
    fail_cnt = sum(1 for st, _ in classified if st == "FAIL")
    pair_count, total_casa, total_native = _paired_total(results)
    total_products = 0
    for result in results:
        comp = result.get("comparison") or {}
        total_products += sum(map(len, _product_groups(comp))) + len(comp.get("pngs") or {})

    kpis = f"""
    <div class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">Strict Pass</div>
        <div class="kpi-value">{pass_cnt} / {len(results)}</div>
        <div class="kpi-sub">All required checks passed</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Known Dispositions</div>
        <div class="kpi-value">{known_cnt}</div>
        <div class="kpi-sub">Check the recorded symptom and magnitude against the guide notes</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Unexpected Failures</div>
        <div class="kpi-value">{fail_cnt}</div>
        <div class="kpi-sub">Unexplained regressions</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Paired Runtime ({pair_count} strict {"pass" if pair_count == 1 else "passes"})</div>
        <div class="kpi-value">{_esc(_fmt_speedup(total_casa, total_native))}</div>
        <div class="kpi-sub">CASA {format_seconds(total_casa, "s")} vs. casa-rs {format_seconds(total_native, "s")}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Artifacts Reported</div>
        <div class="kpi-value">{total_products}</div>
        <div class="kpi-sub">Images, MSs, caltables, FITS and PNGs</div>
      </div>
    </div>
    """

    rows: list[str] = []
    for r, (status, diffs) in zip(results, classified, strict=True):
        comp = r.get("comparison") or {}
        pngs = comp.get("pngs") or {}
        optional_pngs = comp.get("optional_pngs") or {}
        png_ok = sum(
            1 for v in pngs.values() if (v.get("passed", True) if isinstance(v, dict) else bool(v))
        )
        plot_summary = f"{png_ok}/{len(pngs)}" if pngs else "-"
        if optional_pngs:
            opt_suffix = f"+{len(optional_pngs)} opt"
            plot_summary = f"{plot_summary} ({opt_suffix})" if pngs else opt_suffix
        c_s, n_s = r.get("casa_seconds", 0.0), r.get("native_seconds", 0.0)
        note_text = "; ".join(dict.fromkeys(d["reason"] for d in diffs[:2])) or "-"
        rows.append(
            f"<tr>"
            f'<th scope="row"><a href="#tutorial-{_esc(r["id"])}"><code>{_esc(r["id"])}</code></a></th>'
            f"<td>{_esc(r.get('phase', ''))}</td>"
            f"<td>{_status_badge(status)}</td>"
            f'<td class="num">{format_seconds(c_s)}</td>'
            f'<td class="num">{format_seconds(n_s)}</td>'
            f"<td>{_row_speedup(r)}</td>"
            f'<td class="num"><code>{_esc(_fmt_nrms(_max_image_nrms(comp)))}</code></td>'
            f'<td class="num"><code>{_esc(_fmt_nrms(_max_ms_nrms(comp)))}</code></td>'
            f'<td class="num">{_esc(plot_summary)}</td>'
            f"<td>{_format_text(note_text)}</td>"
            f"</tr>"
        )

    table = f"""
    <div tabindex="0" role="region" aria-labelledby="cap-overview" class="table-wrapper">
      <table>
        <caption id="cap-overview">Parity overview. For independently simulated noise, image NRMS is diagnostic.
          The stochastic checks use the relative RMS differences shown in the product tables.</caption>
        <thead>
          <tr>
            <th scope="col">Tutorial</th>
            <th scope="col">Phase</th>
            <th scope="col">Status</th>
            <th scope="col" class="num">CASA (s)</th>
            <th scope="col" class="num">casa-rs (s)</th>
            <th scope="col">Speedup</th>
            <th scope="col" class="num">Max Image NRMS</th>
            <th scope="col" class="num">Max MS NRMS</th>
            <th scope="col" class="num">Plots</th>
            <th scope="col">Summary Notes</th>
          </tr>
        </thead>
        <tbody>{''.join(rows)}</tbody>
      </table>
    </div>
    """
    return f'<section id="overview"><h2>Overview</h2>{kpis}{table}</section>'


def _render_timings(results: list[dict[str, Any]]) -> str:
    max_s = max(
        [max(float(r.get("casa_seconds", 0.0)), float(r.get("native_seconds", 0.0))) for r in results]
        + [0.001]
    )
    pair_count, total_casa, total_native = _paired_total(results)

    rows: list[str] = []
    for r in results:
        c_s = float(r.get("casa_seconds", 0.0))
        n_s = float(r.get("native_seconds", 0.0))
        c_pct = min(100.0, max(1.0, (c_s / max_s) * 100.0)) if c_s > 0 else 0.0
        n_pct = min(100.0, max(1.0, (n_s / max_s) * 100.0)) if n_s > 0 else 0.0
        delta = f"{n_s - c_s:+.2f}" if _paired_timing(r) else "-"
        rows.append(
            f"<tr>"
            f'<th scope="row"><a href="#tutorial-{_esc(r["id"])}"><code>{_esc(r["id"])}</code></a></th>'
            f'<td class="num">{format_seconds(c_s)}</td>'
            f'<td class="num">{format_seconds(n_s)}</td>'
            f"<td>{_esc(r.get('timing_source', 'unverified'))}</td>"
            f'<td class="num">{delta}</td>'
            f"<td>{_row_speedup(r)}</td>"
            f'<td><div class="bar-group">'
            f'<div class="bar-row"><span>CASA</span><div class="bar-track"><div class="bar-fill bar-casa" style="width:{c_pct:.1f}%"></div></div><span>{format_seconds(c_s, "s")}</span></div>'
            f'<div class="bar-row"><span>casa-rs</span><div class="bar-track"><div class="bar-fill bar-native" style="width:{n_pct:.1f}%"></div></div><span>{format_seconds(n_s, "s")}</span></div>'
            f"</div></td>"
            f"</tr>"
        )
    total_delta = f"{total_native - total_casa:+.2f}" if pair_count else "-"
    rows.append(
        f"<tr>"
        f'<th scope="row">Paired total ({pair_count} strict passes)</th>'
        f'<td class="num"><strong>{format_seconds(total_casa)}</strong></td>'
        f'<td class="num"><strong>{format_seconds(total_native)}</strong></td>'
        "<td>paired</td>"
        f'<td class="num"><strong>{total_delta}</strong></td>'
        f"<td><strong>{_esc(_fmt_speedup(total_casa, total_native))}</strong></td>"
        f"<td>-</td>"
        f"</tr>"
    )

    return f"""
    <section id="timings">
      <h2>Timing Comparison</h2>
      <div tabindex="0" role="region" aria-labelledby="cap-timings" class="table-wrapper">
        <table>
          <caption id="cap-timings">Wall time per engine. Speedups and totals include only strict passes with matched live runs.</caption>
          <thead>
            <tr>
              <th scope="col">Tutorial</th>
              <th scope="col" class="num">CASA (s)</th>
              <th scope="col" class="num">casa-rs (s)</th>
              <th scope="col">Timing source</th>
              <th scope="col" class="num">Delta (s)</th>
              <th scope="col">Relative Speed</th>
              <th scope="col">Visual Bar</th>
            </tr>
          </thead>
          <tbody>{''.join(rows)}</tbody>
        </table>
      </div>
    </section>
    """


def _render_differences(classified: list[tuple[str, list[dict[str, str]]]]) -> str:
    all_diffs = [item for _, diffs in classified for item in diffs]
    if not all_diffs:
        body = '<p>No discrepancies or test adaptations recorded across the executed tutorials.</p>'
    else:
        rows = [
            f"<tr>"
            f'<th scope="row"><a href="#tutorial-{_esc(d["tutorial_id"])}"><code>{_esc(d["tutorial_id"])}</code></a></th>'
            f"<td><code>{_esc(d['product'])}</code></td>"
            f"<td><code>{_esc(d['metric'])}</code></td>"
            f"<td>{_status_badge(d['category'])}</td>"
            f"<td>{_format_text(d['reason'])}</td>"
            f"</tr>"
            for d in all_diffs
        ]
        body = f"""
        <div tabindex="0" role="region" aria-labelledby="cap-diffs" class="table-wrapper">
          <table>
            <caption id="cap-diffs">Known dispositions, documented divergences, and tutorial adaptations</caption>
            <thead>
              <tr>
                <th scope="col">Tutorial</th>
                <th scope="col">Product / Scope</th>
                <th scope="col">Observed Metric</th>
                <th scope="col">Category</th>
                <th scope="col">Reason / Reference</th>
              </tr>
            </thead>
            <tbody>{''.join(rows)}</tbody>
          </table>
        </div>
        """
    return f'<section id="differences"><h2>Correctness &amp; Reasons for Differences</h2>{body}</section>'


def _render_ms_table(tid: str, comp: dict[str, Any], notes: dict[str, str]) -> str:
    ms_map = _extract_ms_map(comp)
    if not ms_map:
        return ""
    rows: list[str] = []
    for name, info in ms_map.items():
        if not isinstance(info, dict):
            continue
        passed = info.get("passed") is True
        if "nrms" in info and isinstance(info["nrms"], dict):
            cols = ", ".join(f"{k}: {_fmt_nrms(v)}" for k, v in info["nrms"].items())
        elif "rel_rms_diff" in info:
            cols = f"stochastic RMS diff {float(info['rel_rms_diff']):.1%} (CASA {float(info.get('rms_casa', 0.0)):.2e} vs casa-rs {float(info.get('rms_native', 0.0)):.2e})"
        else:
            cols = f"DATA: {_fmt_nrms(info.get('data_nrms'))}"
            if "uvw_max_m" in info:
                cols += f", uvw_max_m: {float(info['uvw_max_m']):.2e}"
        flags = (
            f"flag_diff={info.get('flag_disagreements', 0)}"
            if "flag_disagreements" in info
            else str(info.get("flags_weights_sigma", "-"))
        )
        rows.append(
            f"<tr>"
            f'<th scope="row"><code>{_esc(name)}</code></th>'
            f'<td class="num">{_esc(info.get("rows", "-"))}</td>'
            f"<td><code>{_esc(flags)}</code></td>"
            f"<td><code>{_esc(cols)}</code></td>"
            f"<td>{_status_badge('PASS' if passed else 'FAIL')}</td>"
            f"<td>{_format_text(notes.get(name, '')) or '-'}</td>"
            f"</tr>"
        )
    cap_id = f"cap-ms-{tid}"
    return f"""
    <h4 class="sub-heading">Measurement Sets</h4>
    <div tabindex="0" role="region" aria-labelledby="{_esc(cap_id)}" class="table-wrapper">
      <table>
        <caption id="{_esc(cap_id)}">MeasurementSet comparison for {_esc(tid)}</caption>
        <thead><tr>
          <th scope="col">MS</th><th scope="col" class="num">Rows</th><th scope="col">Flags / Weights</th>
          <th scope="col">Comparison metrics</th><th scope="col">Status</th><th scope="col">Note</th>
        </tr></thead>
        <tbody>{''.join(rows)}</tbody>
      </table>
    </div>
    """


def _render_caltables_table(tid: str, comp: dict[str, Any], notes: dict[str, str]) -> str:
    cals = comp.get("caltables") or {}
    if not cals:
        return ""
    rows: list[str] = []
    for name, info in cals.items():
        if not isinstance(info, dict):
            continue
        passed = info.get("passed") is True
        rows.append(
            f"<tr>"
            f'<th scope="row"><code>{_esc(name)}</code></th>'
            f'<td class="num">{_esc(info.get("rows", "-"))}</td>'
            f'<td class="num">{_esc(info.get("flag_disagreements", "-"))}</td>'
            f'<td class="num"><code>{_esc(_fmt_nrms(info.get("cparam_nrms")))}</code></td>'
            f'<td class="num"><code>{_esc(_fmt_nrms(info.get("snr_nrms")))}</code></td>'
            f"<td>{_status_badge('PASS' if passed else 'FAIL')}</td>"
            f"<td>{_format_text(notes.get(name, '')) or '-'}</td>"
            f"</tr>"
        )
    cap_id = f"cap-cal-{tid}"
    return f"""
    <h4 class="sub-heading">Calibration Tables</h4>
    <div tabindex="0" role="region" aria-labelledby="{_esc(cap_id)}" class="table-wrapper">
      <table>
        <caption id="{_esc(cap_id)}">Calibration table comparison for {_esc(tid)}</caption>
        <thead><tr>
          <th scope="col">Caltable</th><th scope="col" class="num">Rows</th><th scope="col" class="num">Flag Diffs</th>
          <th scope="col" class="num">CPARAM NRMS</th><th scope="col" class="num">SNR NRMS</th>
          <th scope="col">Status</th><th scope="col">Note</th>
        </tr></thead>
        <tbody>{''.join(rows)}</tbody>
      </table>
    </div>
    """


def _render_images_table(
    tid: str,
    comp: dict[str, Any],
    known_products: set[str],
    notes: dict[str, str],
) -> str:
    images = comp.get("images") or {}
    if not images:
        return ""
    rows: list[str] = []
    for name, info in images.items():
        if not isinstance(info, dict):
            continue
        passed = info.get("passed") is True
        status = "PASS" if passed else ("KNOWN_DISPOSITION" if name in known_products else "FAIL")
        meta = info.get("metadata")
        if not passed and info.get("nrms") is None and not info.get("known_casa_bug"):
            meta_txt = "-"
        elif "rel_rms_diff" in info:
            meta_txt = f"stochastic RMS diff {float(info['rel_rms_diff']):.1%}"
        elif info.get("known_casa_bug"):
            meta_txt = "casa-rs only (upstream CASA bug)"
        elif isinstance(meta, dict):
            meta_ok = all(bool(v) for v in meta.values()) and bool(info.get("beam_passed", True))
            meta_txt = "ok" if meta_ok else "mismatch"
        else:
            unit_ok = info.get("unit_ok", True)
            meta_txt = "unit ok" if unit_ok else "unit mismatch"
        note_str = notes.get(name, "") if status != "FAIL" else str(info.get("known_casa_bug", ""))
        rows.append(
            f"<tr>"
            f'<th scope="row"><code>{_esc(name)}</code></th>'
            f'<td class="num"><code>{_esc(_fmt_nrms(info.get("nrms")))}</code></td>'
            f'<td class="num">{_mask_mismatches(info)}</td>'
            f"<td>{_esc(meta_txt)}</td>"
            f"<td>{_status_badge(status)}</td>"
            f"<td>{_format_text(note_str) or '-'}</td>"
            f"</tr>"
        )
    cap_id = f"cap-img-{tid}"
    return f"""
    <h4 class="sub-heading">Images</h4>
    <div tabindex="0" role="region" aria-labelledby="{_esc(cap_id)}" class="table-wrapper">
      <table>
        <caption id="{_esc(cap_id)}">Image parity metrics for {_esc(tid)}</caption>
        <thead><tr>
          <th scope="col">Image Product</th><th scope="col" class="num">NRMS</th><th scope="col" class="num">Mask Diffs</th>
          <th scope="col">Metadata or RMS check</th><th scope="col">Status</th><th scope="col">Note</th>
        </tr></thead>
        <tbody>{''.join(rows)}</tbody>
      </table>
    </div>
    """


def _render_fits_and_summaries(tid: str, comp: dict[str, Any]) -> str:
    blocks: list[str] = []
    fits_map = comp.get("fits") or {}
    if fits_map:
        rows = [
            f"<tr><th scope='row'><code>{_esc(n)}</code></th>"
            f"<td><code>{_esc(i.get('shape', []))}</code></td>"
            f"<td class='num'><code>{_esc(_fmt_nrms(i.get('nrms')))}</code></td>"
            f"<td class='num'>{int(i.get('mask_mismatch', 0))}</td>"
            f"<td>{_status_badge('PASS' if i.get('passed') else 'FAIL')}</td></tr>"
            for n, i in fits_map.items()
            if isinstance(i, dict)
        ]
        blocks.append(
            f'<h4 class="sub-heading">FITS Exports</h4>'
            f'<div tabindex="0" role="region" aria-labelledby="cap-fits-{_esc(tid)}" class="table-wrapper">'
            f'<table><caption id="cap-fits-{_esc(tid)}">FITS parity for {_esc(tid)}</caption>'
            f'<thead><tr><th scope="col">File</th><th scope="col">Shape</th><th scope="col" class="num">NRMS</th>'
            f'<th scope="col" class="num">Mask Diffs</th><th scope="col">Status</th></tr></thead>'
            f'<tbody>{"".join(rows)}</tbody></table></div>'
        )

    summary_rows: list[str] = []
    for bucket in ("imhead", "imstat"):
        for n, i in (comp.get(bucket) or {}).items():
            if isinstance(i, dict):
                detail = i.get("diffs") if bucket == "imstat" else f"shape_ok={i.get('shape_ok')}, unit_ok={i.get('unit_ok')}"
                summary_rows.append(
                    f"<tr><th scope='row'><code>{_esc(n)}</code></th>"
                    f"<td><code>{_esc(bucket)}</code></td>"
                    f"<td>{_status_badge('PASS' if i.get('passed') else 'FAIL')}</td>"
                    f"<td><code>{_esc(detail)}</code></td></tr>"
                )
    listobs = comp.get("listobs")
    if isinstance(listobs, dict):
        summary_rows.append(
            f"<tr><th scope='row'><code>listobs</code></th><td><code>listobs</code></td>"
            f"<td>{_status_badge('PASS' if listobs.get('passed') else 'FAIL')}</td>"
            f"<td><code>{_esc(listobs)}</code></td></tr>"
        )
    if summary_rows:
        blocks.append(
            f'<h4 class="sub-heading">Task Metadata &amp; Statistics</h4>'
            f'<div tabindex="0" role="region" aria-labelledby="cap-meta-{_esc(tid)}" class="table-wrapper">'
            f'<table><caption id="cap-meta-{_esc(tid)}">Summary checks for {_esc(tid)}</caption>'
            f'<thead><tr><th scope="col">Check</th><th scope="col">Task</th><th scope="col">Status</th>'
            f'<th scope="col">Details</th></tr></thead><tbody>{"".join(summary_rows)}</tbody></table></div>'
        )
    return "".join(blocks)


def _resolve_plot_src(plot_abs: Path, report_dir: Path, embed_images: bool) -> str:
    resolved_plot = plot_abs.resolve()
    if embed_images and resolved_plot.is_file():
        encoded = base64.b64encode(resolved_plot.read_bytes()).decode("ascii")
        return f"data:image/png;base64,{encoded}"
    return os.path.relpath(resolved_plot, report_dir.resolve()).replace(os.sep, "/")


def _render_plots(
    r: dict[str, Any],
    report_dir: Path,
    embed_images: bool,
) -> str:
    comp = r.get("comparison") or {}
    pngs = comp.get("pngs") or {}
    if not pngs:
        return ""
    run_dir = Path(r["run_dir"]) if r.get("run_dir") else report_dir
    cards: list[str] = []
    for plot_name, info in pngs.items():
        if isinstance(info, dict):
            sbs = info.get("side_by_side")
            passed = bool(info.get("passed", False))
            c_size = "x".join(str(x) for x in info["casa_size"]) if info.get("casa_size") else "?"
            n_size = "x".join(str(x) for x in info["native_size"]) if info.get("native_size") else "?"
            non_blank = bool(info.get("casa_non_blank")) and bool(info.get("native_non_blank"))
            meta_txt = f"CASA {c_size} | casa-rs {n_size} | non-blank: {'yes' if non_blank else 'no'}"
        else:
            sbs = None
            passed = bool(info)
            meta_txt = "valid PNG" if passed else "missing/invalid PNG"

        media_html = '<p class="kpi-sub">Side-by-side image not rendered.</p>'
        link_html = ""
        if sbs:
            plot_path = Path(sbs) if Path(sbs).is_absolute() else (run_dir / sbs)
            src = _resolve_plot_src(plot_path, report_dir, embed_images)
            rel_href = os.path.relpath(plot_path.resolve(), report_dir.resolve()).replace(os.sep, "/")
            alt = f"Side-by-side CASA vs casa-rs plot comparison for {r['id']} {plot_name}"
            media_html = (
                f'<button type="button" class="plot-trigger" data-src="{_esc(src)}" '
                f'data-alt="{_esc(alt)}" data-title="{_esc(r["id"])}: {_esc(plot_name)}">'
                f'<img loading="lazy" src="{_esc(src)}" alt="{_esc(alt)}"></button>'
            )
            link_html = f' <a href="{_esc(rel_href)}">Open full PNG</a>'

        cards.append(
            f'<figure class="plot-card">{media_html}'
            f"<figcaption><strong><code>{_esc(plot_name)}</code></strong> {_status_badge('PASS' if passed else 'FAIL')}"
            f'<div class="plot-meta"><span>{_esc(meta_txt)}</span>{link_html}</div>'
            f"</figcaption></figure>"
        )
    return f'<h4 class="sub-heading">Side-by-Side Plots</h4><div class="plots-grid">{"".join(cards)}</div>'


def _render_optional_plots(
    r: dict[str, Any],
    report_dir: Path,
    embed_images: bool,
) -> str:
    comp = r.get("comparison") or {}
    optional_pngs = comp.get("optional_pngs") or {}
    if not optional_pngs:
        return ""
    run_dir = Path(r["run_dir"]) if r.get("run_dir") else report_dir
    cards: list[str] = []
    for plot_name, info in optional_pngs.items():
        if not isinstance(info, dict):
            continue
        sbs = info.get("side_by_side")
        deferred = info.get("deferred")
        passed = bool(info.get("passed", False))
        c_size = "x".join(str(x) for x in info["casa_size"]) if info.get("casa_size") else "?"
        n_size = "x".join(str(x) for x in info["native_size"]) if info.get("native_size") else "deferred"
        meta_txt = f"CASA {c_size} | casa-rs {n_size}"
        if deferred:
            meta_txt += f" | {deferred}"
            badge = '<span class="badge badge-neutral">OPTIONAL (DEFERRED)</span>'
        elif passed:
            badge = _status_badge("PASS")
        else:
            badge = _status_badge("FAIL")

        media_html = '<p class="kpi-sub">Optional plot reported separately from paired figures.</p>'
        link_html = ""
        if sbs:
            plot_path = Path(sbs) if Path(sbs).is_absolute() else (run_dir / sbs)
            src = _resolve_plot_src(plot_path, report_dir, embed_images)
            rel_href = os.path.relpath(plot_path.resolve(), report_dir.resolve()).replace(os.sep, "/")
            alt = f"Optional CASA vs casa-rs plot comparison for {r['id']} {plot_name}"
            media_html = (
                f'<button type="button" class="plot-trigger" data-src="{_esc(src)}" '
                f'data-alt="{_esc(alt)}" data-title="{_esc(r["id"])}: {_esc(plot_name)}">'
                f'<img loading="lazy" src="{_esc(src)}" alt="{_esc(alt)}"></button>'
            )
            link_html = f' <a href="{_esc(rel_href)}">Open full PNG</a>'

        cards.append(
            f'<figure class="plot-card">{media_html}'
            f"<figcaption><strong><code>{_esc(plot_name)}</code></strong> {badge}"
            f'<div class="plot-meta"><span>{_esc(meta_txt)}</span>{link_html}</div>'
            f"</figcaption></figure>"
        )
    if not cards:
        return ""
    return f'<h4 class="sub-heading">Optional Plots</h4><div class="plots-grid">{"".join(cards)}</div>'


def _render_tutorial_section(
    r: dict[str, Any],
    status: str,
    diffs: list[dict[str, str]],
    report_dir: Path,
    embed_images: bool,
) -> str:
    tid = r["id"]
    comp = r.get("comparison") or {}
    known_products = {d["product"] for d in diffs if d["category"] == "Known Disposition"}
    notes = dict(r.get("product_notes") or {})

    tasks_html = "".join(f'<span class="badge badge-neutral">{_esc(t)}</span>' for t in r.get("tasks", []))
    guide_html = (
        f'<a href="{_esc(r["guide_url"])}" target="_blank" rel="noopener noreferrer">{_esc(r.get("guide_title", tid))}</a>'
        if r.get("guide_url")
        else _esc(r.get("guide_title", tid))
    )
    oldid_txt = f" (oldid={r['guide_oldid']})" if r.get("guide_oldid") else ""

    diffs_html = ""
    if diffs:
        items = "".join(
            f"<li>{_status_badge(d['category'])} <code>{_esc(d['product'])}</code> ({_esc(d['metric'])}): {_format_text(d['reason'])}</li>"
            for d in diffs
        )
        diffs_html = f'<h4 class="sub-heading">Differences &amp; Dispositions</h4><ul class="notes-list">{items}</ul>'

    run_dir = Path(r["run_dir"]) if r.get("run_dir") else report_dir
    rel_run = os.path.relpath(run_dir.resolve(), report_dir.resolve()).replace(os.sep, "/")
    meta_html = (
        f'<details class="artifact-details"><summary>Execution metadata &amp; artifacts</summary>'
        f'<ul><li>Script: <code>{_esc(r.get("script", ""))}</code></li>'
        f'<li>Run dir: <code>{_esc(rel_run)}</code></li>'
        f'<li>Exit codes: CASA=<code>{r.get("casa_rc", 0)}</code>, casa-rs=<code>{r.get("native_rc", 0)}</code></li>'
        f'<li>Logs/JSON: <a href="{_esc(rel_run)}/casa.log">casa.log</a>, '
        f'<a href="{_esc(rel_run)}/native.log">native.log</a>, '
        f'<a href="{_esc(rel_run)}/compare.log">compare.log</a>, '
        f'<a href="{_esc(rel_run)}/comparison.json">comparison.json</a></li></ul></details>'
    )

    c_s, n_s = float(r.get("casa_seconds", 0.0)), float(r.get("native_seconds", 0.0))
    return f"""
    <article id="tutorial-{_esc(tid)}" class="tutorial-card">
      <div class="tutorial-card-header">
        <div>
          <h3><code>{_esc(tid)}</code> {_status_badge(status)}</h3>
          <div class="meta-row">
            <span>Phase {_esc(r.get("phase", ""))}</span>
            <span>Guide: {guide_html}{_esc(oldid_txt)}</span>
          </div>
        </div>
        <div class="meta-row">
          <span>CASA: <strong>{format_seconds(c_s, "s")}</strong></span>
          <span>casa-rs: <strong>{format_seconds(n_s, "s")}</strong></span>
          <span><strong>{_row_speedup(r)}</strong></span>
        </div>
      </div>
      <div class="task-list">{tasks_html}</div>
      {diffs_html}
      {_render_ms_table(tid, comp, notes)}
      {_render_caltables_table(tid, comp, notes)}
      {_render_images_table(tid, comp, known_products, notes)}
      {_render_fits_and_summaries(tid, comp)}
      {_render_plots(r, report_dir, embed_images)}
      {_render_optional_plots(r, report_dir, embed_images)}
      {meta_html}
    </article>
    """


def render_html_report(
    results: list[dict[str, Any]],
    report_dir: Path,
    *,
    total_registered: int | None = None,
    embed_images: bool = False,
) -> str:
    """Render the complete self-contained HTML parity report string."""
    classified = [classify_result(r) for r in results]
    oracles = sorted(
        {
            re.sub(
                r"(\d+\.\d+\.\d+)-(\d+)",
                r"\1.\2",
                str((r.get("comparison") or {}).get("oracle") or (r.get("comparison") or {}).get("reference") or ""),
            )
            for r in results
        }
        - {""}
    )
    oracle_str = ", ".join(oracles) if oracles else "unrecorded"
    reg_txt = f"{len(results)} / {total_registered}" if total_registered else str(len(results))
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    tut_links = "".join(
        f'<li><a href="#tutorial-{_esc(r["id"])}">{_esc(r["id"])}</a></li>' for r in results
    )
    tut_sections = "".join(
        _render_tutorial_section(r, st, diffs, report_dir, embed_images)
        for r, (st, diffs) in zip(results, classified, strict=True)
    )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="color-scheme" content="light dark">
  <title>CASA vs. casa-rs Tutorial Parity Report</title>
  <style>{REPORT_CSS}</style>
</head>
<body>
  <a href="#main-content" class="skip-link">Skip to main content</a>
  <div class="page-shell">
    <header class="report-header">
      <h1>CASA vs. casa-rs Tutorial Parity Report</h1>
      <div class="meta-row">
        <span>Oracle: <strong>{_esc(oracle_str)}</strong></span>
        <span>Tutorials reported: <strong>{_esc(reg_txt)}</strong></span>
        <span>Default deterministic NRMS limit <strong>{NRMS_LIMIT:.0e}</strong></span>
        <span>Generated: <strong>{_esc(generated_at)}</strong></span>
      </div>
      <nav aria-label="Report sections" class="section-nav">
        <ul>
          <li><a href="#overview">Overview</a></li>
          <li><a href="#timings">Timing Comparison</a></li>
          <li><a href="#differences">Reasons for Differences</a></li>
          <li><a href="#test-details">Test-by-Test Details</a></li>
          {tut_links}
        </ul>
      </nav>
    </header>
    <main id="main-content" tabindex="-1">
      {_render_overview(results, classified)}
      {_render_timings(results)}
      {_render_differences(classified)}
      <section id="test-details">
        <h2>Test-by-Test Details</h2>
        {tut_sections}
      </section>
    </main>
    <footer class="report-footer">
      Generated by <code>tools/tutorial-parity/html_report.py</code>.
    </footer>
  </div>
  <dialog id="plot-lightbox" class="lightbox" aria-labelledby="lightbox-title">
    <div class="lightbox-bar">
      <strong id="lightbox-title">Plot comparison</strong>
      <button id="lightbox-close" type="button">Close</button>
    </div>
    <img id="lightbox-img" class="lightbox-img" src="" alt="">
  </dialog>
  <script>{REPORT_JS}</script>
</body>
</html>
"""


def write_html_report(
    results: list[dict[str, Any]],
    report_dir: Path,
    *,
    out_path: Path | None = None,
    total_registered: int | None = None,
    embed_images: bool = False,
) -> Path:
    """Render and write report.html into report_dir (or out_path)."""
    resolved_dir = report_dir.expanduser().resolve()
    resolved_dir.mkdir(parents=True, exist_ok=True)
    target = (out_path or (resolved_dir / "report.html")).expanduser().resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    html_text = render_html_report(
        results,
        target.parent,
        total_registered=total_registered,
        embed_images=embed_images,
    )
    target.write_text(html_text, encoding="utf-8")
    return target


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-root", type=Path, default=REPO_ROOT / "target" / "tutorial-parity-runs")
    parser.add_argument("--report-dir", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--embed-images", action="store_true")
    args = parser.parse_args()

    work_root = args.work_root.expanduser().resolve()
    report_dir = (args.report_dir or work_root).expanduser().resolve()
    registry = json.loads((Path(__file__).resolve().parent / "registry.json").read_text(encoding="utf-8"))["tutorials"]
    results = collect_results_from_work_root(work_root, registry)
    if not results:
        print(f"No tutorial runs found under {work_root}", file=sys.stderr)
        return 1
    out = write_html_report(
        results,
        report_dir,
        out_path=args.out,
        total_registered=len(registry),
        embed_images=args.embed_images,
    )
    print(f"Wrote {out} ({len(results)} tutorials)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
