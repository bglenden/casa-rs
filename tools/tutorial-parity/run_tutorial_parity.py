#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Validate and execute CASA Guide tutorials under CASA 6.7.6.14 and casa-rs."""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
import uuid
from contextlib import suppress
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urljoin
from urllib.request import urlopen

_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from html_report import (  # noqa: E402
    classify_result,
    collect_results_from_work_root,
    format_seconds,
    parse_engine_log_header,
    write_html_report,
)

REPO_ROOT = _THIS_DIR.parents[1]
REGISTRY_PATH = _THIS_DIR / "registry.json"
TUTORIALS_DIR = REPO_ROOT / "tutorials"
SPDX_HEADER = "# SPDX-License-Identifier: LGPL-3.0-or-later"


def load_registry(path: Path = REGISTRY_PATH) -> list[dict[str, Any]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    return list(data["tutorials"])


def _notebook_error(script: ast.Module | None, before: list[Any], after: list[Any]) -> str | None:
    """Check cell fidelity and the Python a reader can run one cell at a time."""
    if not after or len(before) != len(after):
        return "Jupytext conversion produced an empty notebook or changed the cell count"

    statements: list[ast.stmt] = []
    for number, (original, cell) in enumerate(zip(before, after, strict=True), 1):
        if original.cell_type != cell.cell_type or original.source != cell.source:
            return f"Jupytext conversion changed notebook cell {number}"
        if cell.cell_type == "code":
            try:
                statements.extend(ast.parse(cell.source).body)
            except SyntaxError as exc:
                return f"syntax error in notebook cell {number} at line {exc.lineno}: {exc.msg}"

    # Jupytext can uncomment an IPython command while reading the original
    # script, before either side of the .ipynb round trip sees it.
    if script is not None and ast.dump(script) != ast.dump(ast.Module(body=statements, type_ignores=[])):
        return "Jupytext conversion changed executable Python"
    return None


def validate_tutorial_file(path: Path, entry: dict[str, Any], *, require_jupytext: bool = False) -> list[str]:
    """Validate SPDX, Jupytext py:percent format, attribution, prose, and syntax."""
    errors: list[str] = []
    if not path.is_file():
        return [f"missing script file: {path}"]
    text = path.read_text(encoding="utf-8")
    if SPDX_HEADER not in text[:1500]:
        errors.append(f"{path.name}: missing '{SPDX_HEADER}' near top of file")
    if "formats: py:percent" not in text[:1000] or "format_name: percent" not in text[:1000]:
        errors.append(f"{path.name}: missing Jupytext py:percent header")
    if "casaguides.nrao.edu" not in text[:3000]:
        errors.append(f"{path.name}: missing NRAO CASA Guides attribution link near top")
    oldid = entry.get("guide_oldid")
    if oldid is not None and f"oldid={oldid}" not in text[:3000]:
        errors.append(f"{path.name}: missing pinned oldid={oldid} in top attribution")

    if "file://" in text:
        errors.append(f"{path.name}: contains machine-local 'file://' link; use relative repo or web URLs")

    try:
        script = ast.parse(text, filename=str(path))
    except SyntaxError as exc:
        script = None
        errors.append(f"{path.name}: Python syntax error at line {exc.lineno}: {exc.msg}")

    md_cells = re.findall(r"^# %% \[markdown\]\s*$", text, flags=re.MULTILINE)
    code_cells = re.findall(r"^# %%\s*$", text, flags=re.MULTILINE)
    if len(md_cells) < 2:
        errors.append(f"{path.name}: expected at least 2 '# %% [markdown]' cells, found {len(md_cells)}")
    if len(code_cells) < 1:
        errors.append(f"{path.name}: expected at least 1 '# %%' code cell")

    md_words = sum(
        len(line[2:].split())
        for line in text.splitlines()
        if line.startswith("# ") and not line.startswith("# %%") and not line.startswith("# ---")
    )
    if md_words < 100:
        errors.append(f"{path.name}: markdown prose too short ({md_words} words); preserve full web guide text")

    try:
        import jupytext  # type: ignore[import-not-found]
    except ImportError:
        if require_jupytext:
            errors.append(f"{path.name}: jupytext is required (--require-jupytext) but not installed")
    else:
        nb = jupytext.read(path)
        restored = jupytext.reads(jupytext.writes(nb, fmt="ipynb"), fmt="ipynb")
        if error := _notebook_error(script, nb.cells, restored.cells):
            errors.append(f"{path.name}: {error}")

    return errors


def check_all(*, require_jupytext: bool = False) -> int:
    tutorials = load_registry()
    errors: list[str] = []
    registered_scripts = {Path(entry["script"]).name for entry in tutorials}

    if TUTORIALS_DIR.is_dir():
        for py_file in sorted(TUTORIALS_DIR.glob("*.py")):
            if py_file.name not in registered_scripts:
                errors.append(f"unregistered tutorial script in tutorials/: {py_file.name}")

    implemented = [t for t in tutorials if t["status"] == "implemented"]
    for entry in implemented:
        errors.extend(validate_tutorial_file(REPO_ROOT / entry["script"], entry, require_jupytext=require_jupytext))

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    print(f"Checked {len(implemented)} implemented tutorials ({len(tutorials)} total registered): OK")
    return 0


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _download_file(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with urlopen(url, timeout=120) as resp, tmp.open("wb") as out:
        shutil.copyfileobj(resp, out, 1024 * 1024)
    tmp.replace(dest)


def _download_casadir(url: str, dest: Path) -> None:
    """Recursively download an Apache directory index (e.g. a CASA .image dir)."""
    dest.mkdir(parents=True, exist_ok=True)
    with urlopen(url, timeout=60) as resp:
        html_text = resp.read().decode("utf-8", errors="replace")
    for href in re.findall(r'href="([^"]+)"', html_text):
        if href.startswith(("?", "/")) or href in ("../", "./"):
            continue
        name = unquote(href.removesuffix("/"))
        if not name or name in (".", "..") or any(c in name for c in "/\\:?#"):
            continue
        child_url = urljoin(url, href)
        if href.endswith("/"):
            _download_casadir(child_url, dest / name)
        else:
            target = dest / name
            if not target.exists():
                _download_file(child_url, target)


def stage_datasets(entry: dict[str, Any], data_dir: Path, *, allow_download: bool) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    for item in entry.get("datasets", []):
        kind = item["kind"]
        if kind == "repo_file":
            src = REPO_ROOT / item["repo_path"]
            dst = data_dir / item["filename"]
            if not dst.exists():
                shutil.copy2(src, dst)
            if item.get("sha256") and _sha256(dst) != item["sha256"]:
                raise RuntimeError(f"SHA-256 mismatch for {dst}")
        elif kind == "casadir":
            dst = data_dir / item["name"]
            if not dst.is_dir():
                if not allow_download:
                    raise FileNotFoundError(f"Missing {dst}; rerun with --download")
                with tempfile.TemporaryDirectory(dir=data_dir) as tmp:
                    staged = Path(tmp) / item["name"]
                    _download_casadir(item["url"], staged)
                    if not (staged / "table.dat").is_file():
                        raise RuntimeError(f"Missing CASA table in {item['url']}")
                    staged.rename(dst)
        elif kind == "tar":
            archive = data_dir / item["filename"]
            requires = [data_dir / r for r in item.get("requires", [])]
            if item.get("extract", True) and requires and all(r.exists() for r in requires) and not item.get("sha256"):
                continue
            if not archive.is_file():
                if not allow_download:
                    raise FileNotFoundError(f"Missing {archive}; rerun with --download")
                _download_file(item["url"], archive)
            if item.get("sha256"):
                actual = _sha256(archive)
                if actual != item["sha256"]:
                    raise RuntimeError(f"SHA-256 mismatch for {archive}: {actual} != {item['sha256']}")
            if item.get("extract", True):
                if not requires or not all(r.exists() for r in requires):
                    with tarfile.open(archive, "r:*") as tf:
                        tf.extractall(data_dir, filter="data")
                    for path in requires:
                        if not path.exists():
                            raise FileNotFoundError(f"{archive} did not supply {path}")
        else:
            raise ValueError(f"Unknown dataset kind: {kind}")


def _copy_inputs(data_dir: Path, work_dir: Path, entry: dict[str, Any]) -> None:
    work_dir.mkdir(parents=True, exist_ok=True)
    for item in entry.get("datasets", []):
        if item.get("copy", True) is False:
            continue
        kind = item["kind"]
        if kind == "repo_file":
            shutil.copy2(data_dir / item["filename"], work_dir / item["filename"])
        elif kind == "casadir":
            dst = work_dir / item["name"]
            if dst.exists():
                shutil.rmtree(dst)
            shutil.copytree(data_dir / item["name"], dst)
        elif kind == "tar":
            for req in item.get("requires", []):
                src = data_dir / req
                dst = work_dir / req
                if dst.exists():
                    shutil.rmtree(dst) if dst.is_dir() else dst.unlink()
                shutil.copytree(src, dst) if src.is_dir() else shutil.copy2(src, dst)


def _check_reference_outputs(reference: Path, *outputs: Path) -> None:
    for output in outputs:
        if output.resolve().is_relative_to(reference):
            raise ValueError(f"Choose an output separate from --casa-reference-root: {output}")


def _write_casa_siteconfig(path: Path, measures_path: Path) -> None:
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


def _run_engine(
    script: Path,
    engine: str,
    interpreter: Path,
    work_dir: Path,
    data_dir: Path,
    log_path: Path,
    *,
    measures_path: Path,
    siteconfig_path: Path,
    timeout: int,
    pair_id: str,
) -> tuple[int, float]:
    env = os.environ.copy()
    env["CASA_RS_TUTORIAL_ENGINE"] = engine
    env["CASA_RS_TUTORIAL_WORK_DIR"] = str(work_dir)
    env["CASA_RS_TUTORIAL_DATA_DIR"] = str(data_dir)
    env["CASA_RS_TUTORIAL_SUMMARY_JSON"] = str(work_dir / "summary.json")
    env["CASA_RS_TUTORIAL_ALIGN_CASA_UTC"] = "1"
    env["CASA_RS_MEASURESPATH"] = str(measures_path)
    env["MPLBACKEND"] = "Agg"
    env["QT_QPA_PLATFORM"] = "offscreen"
    if engine == "casa":
        env["CASASITECONFIG"] = str(siteconfig_path)
        env.setdefault("DISPLAY", ":0")
    antenna_cfg = work_dir / "alma.out20.cfg"
    if not antenna_cfg.is_file():
        antenna_cfg = measures_path / "alma" / "simmos" / "alma.out20.cfg"
    if antenna_cfg.is_file():
        env["CASA_RS_TUTORIAL_ANTENNALIST"] = str(antenna_cfg)

    started = time.monotonic()
    command = [str(interpreter), str(script)]
    with subprocess.Popen(
        command, cwd=work_dir, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, errors="replace", start_new_session=os.name == "posix",
    ) as process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
            code = process.returncode
        except subprocess.TimeoutExpired as exc:
            # TimeoutExpired carries byte strings even when text=True.
            code = 124
            stdout = (exc.stdout or b"").decode(errors="replace")
            stderr = (exc.stderr or b"").decode(errors="replace") + f"\nTimed out after {timeout}s"
        finally:
            # On timeout or interruption, stop PlotMS helpers with their interpreter.
            if process.returncode is None:
                if os.name == "posix":
                    with suppress(ProcessLookupError):
                        os.killpg(process.pid, signal.SIGKILL)
                else:
                    process.kill()
    elapsed = time.monotonic() - started
    log_path.write_text(
        f"$ {interpreter} {script} (engine={engine}, rc={code}, elapsed={elapsed:.3f}s) pair={pair_id}\n"
        f"--- STDOUT ---\n{stdout}\n--- STDERR ---\n{stderr}\n",
        encoding="utf-8",
    )
    return code, elapsed


def run_tutorial(
    entry: dict[str, Any],
    *,
    data_root: Path,
    work_root: Path,
    casa_python: Path,
    native_python: Path,
    measures_path: Path,
    allow_download: bool,
    timeout: int,
    casa_reference_root: Path | None = None,
) -> dict[str, Any]:
    tid = entry["id"]
    script = REPO_ROOT / entry["script"]
    data_dir = data_root / tid
    run_dir = work_root / tid
    if (data_dir.resolve().is_relative_to(run_dir.resolve())
            or run_dir.resolve().is_relative_to(data_dir.resolve())):
        raise ValueError("Choose separate tutorial data and work roots")
    ref_casa_dir: Path | None = None
    ref_casa_log: Path | None = None
    if casa_reference_root is not None:
        resolved_ref = casa_reference_root.expanduser().resolve()
        resolved_work = work_root.expanduser().resolve()
        if resolved_ref.is_relative_to(resolved_work):
            raise ValueError(
                "Choose a --work-root separate from --casa-reference-root so verified CASA references are never overwritten"
            )
        ref_casa_dir = resolved_ref / tid / "casa"
        ref_casa_log = resolved_ref / tid / "casa.log"
        # A per-guide directory may itself be a link into an otherwise separate archive.
        _check_reference_outputs(
            resolved_ref, resolved_work, run_dir, data_dir, run_dir / "plots", run_dir / "casasiteconfig.py"
        )
        if ref_casa_dir.resolve().is_relative_to((run_dir / "native").resolve()):
            raise ValueError("Choose a native work directory separate from the archived CASA products")
    # A failed rerun must never reuse an earlier engine log or successful comparison.
    for filename in ("casa.log", "native.log", "comparison.json", "compare.log"):
        (run_dir / filename).unlink(missing_ok=True)
    try:
        if ref_casa_dir is not None and not ref_casa_dir.is_dir():
            raise FileNotFoundError(f"Missing verified CASA reference directory: {ref_casa_dir}")
        stage_datasets(entry, data_dir, allow_download=allow_download)
        _execute_pair(
            entry,
            script,
            data_dir,
            run_dir,
            casa_python,
            native_python,
            measures_path,
            timeout,
            casa_reference_dir=ref_casa_dir,
            casa_reference_log=ref_casa_log,
        )
    except (OSError, RuntimeError, tarfile.TarError, subprocess.TimeoutExpired, json.JSONDecodeError) as exc:
        run_dir.mkdir(parents=True, exist_ok=True)
        failure = {"passed": False, "error": f"{type(exc).__name__}: {exc}"}
        (run_dir / "comparison.json").write_text(json.dumps(failure) + "\n", encoding="utf-8")
    return collect_results_from_work_root(work_root, [entry])[0]


def _execute_pair(
    entry: dict[str, Any], script: Path, data_dir: Path, run_dir: Path,
    casa_python: Path, native_python: Path, measures_path: Path, timeout: int,
    *,
    casa_reference_dir: Path | None = None,
    casa_reference_log: Path | None = None,
) -> None:
    native_dir = run_dir / "native"
    if casa_reference_dir is None:
        casa_dir = run_dir / "casa"
        for d in (casa_dir, native_dir):
            if d.exists():
                shutil.rmtree(d)
        _copy_inputs(data_dir, casa_dir, entry)
    else:
        casa_dir = casa_reference_dir
        if native_dir.exists():
            shutil.rmtree(native_dir)
    _copy_inputs(data_dir, native_dir, entry)

    siteconfig = run_dir / "casasiteconfig.py"
    _write_casa_siteconfig(siteconfig, measures_path)

    pair_id = uuid.uuid4().hex if casa_reference_dir is None else "reference"
    if casa_reference_dir is None:
        casa_rc, _ = _run_engine(
            script,
            "casa",
            casa_python,
            casa_dir,
            data_dir,
            run_dir / "casa.log",
            measures_path=measures_path,
            siteconfig_path=siteconfig,
            timeout=timeout,
            pair_id=pair_id,
        )
    elif casa_reference_log is not None and casa_reference_log.is_file():
        shutil.copyfile(casa_reference_log, run_dir / "casa.log")
        casa_rc, _, _ = parse_engine_log_header(run_dir / "casa.log")
    else:
        (run_dir / "casa.log").write_text(
            f"# Reused verified CASA reference {casa_reference_dir} (engine=casa, rc=0, elapsed=unavailable)\n",
            encoding="utf-8",
        )
        casa_rc = 0
    native_rc, _ = _run_engine(
        script,
        "native",
        native_python,
        native_dir,
        data_dir,
        run_dir / "native.log",
        measures_path=measures_path,
        siteconfig_path=siteconfig,
        timeout=timeout,
        pair_id=pair_id,
    )

    comp_path = run_dir / "comparison.json"
    comparison: dict[str, Any] = {"passed": False}
    if casa_rc == 0 and native_rc == 0:
        env = os.environ.copy()
        env["CASASITECONFIG"] = str(siteconfig)
        env["MPLBACKEND"] = "Agg"
        env["QT_QPA_PLATFORM"] = "offscreen"
        comp_proc = subprocess.run(
            [
                str(casa_python),
                str(Path(__file__).resolve().parent / "compare_products.py"),
                "--tutorial",
                entry["id"],
                "--casa-dir",
                str(casa_dir),
                "--native-dir",
                str(native_dir),
                "--plots-dir",
                str(run_dir / "plots"),
                "--out",
                str(comp_path),
            ],
            cwd=run_dir,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        (run_dir / "compare.log").write_text(
            f"rc={comp_proc.returncode}\n--- STDOUT ---\n{comp_proc.stdout}\n--- STDERR ---\n{comp_proc.stderr}\n",
            encoding="utf-8",
        )
        if comp_path.is_file():
            comparison = json.loads(comp_path.read_text(encoding="utf-8"))
        if not comp_path.is_file() or (comp_proc.returncode != 0 and comparison.get("passed")):
            comparison = {"passed": False, "error": f"comparison failed (rc={comp_proc.returncode})"}
            comp_path.write_text(json.dumps(comparison) + "\n", encoding="utf-8")
    else:
        comparison["error"] = f"execution failed (casa_rc={casa_rc}, native_rc={native_rc})"
        comp_path.write_text(json.dumps(comparison) + "\n", encoding="utf-8")


def write_summary(results: list[dict[str, Any]], report_dir: Path, *, embed_images: bool = False) -> Path:
    report_dir.mkdir(parents=True, exist_ok=True)
    (report_dir / "summary.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    lines = [
        "# Tutorial Parity Summary",
        "",
        "Full interactive HTML report: [report.html](report.html)",
        "",
        "| Tutorial | Phase | CASA (s) | casa-rs (s) | Timing source | Status | Notes |",
        "| --- | --- | ---: | ---: | --- | --- | --- |",
    ]
    for r in results:
        raw_status, differences = classify_result(r)
        status = "KNOWN DISPOSITION" if raw_status == "KNOWN_DISPOSITION" else raw_status
        unexpected = [
            f"{d['product']}: {d['metric']}" for d in differences if d["category"] == "Unexpected Failure"
        ]
        notes = "; ".join(unexpected[:2] or r.get("known_dispositions") or []) or "-"
        notes = notes.replace("|", r"\|").replace("\n", " ")
        lines.append(
            f"| `{r['id']}` | {r['phase']} | {format_seconds(r['casa_seconds'])} | {format_seconds(r['native_seconds'])} | "
            f"{r.get('timing_source', 'unverified')} | {status} | {notes} |"
        )

    plot_sections: list[str] = []
    for r in results:
        pngs = r.get("comparison", {}).get("pngs") or {}
        run_dir = Path(r["run_dir"]) if r.get("run_dir") else report_dir
        rendered_items: list[str] = []
        for plot_name, info in pngs.items():
            if not isinstance(info, dict):
                continue
            side_by_side = info.get("side_by_side")
            if not side_by_side:
                continue
            plot_path = Path(side_by_side)
            if not plot_path.is_absolute():
                plot_path = run_dir / plot_path
            rel_path = os.path.relpath(plot_path.resolve(), report_dir.resolve()).replace(os.sep, "/")
            rendered_items.append(f"### `{r['id']}` — `{plot_name}`\n\n![{r['id']}: {plot_name}]({rel_path})")
        if rendered_items:
            plot_sections.extend(rendered_items)
    if plot_sections:
        lines.extend(["", "## Side-by-side plot comparisons", ""])
        lines.extend(["\n\n".join(plot_sections)])

    (report_dir / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return write_html_report(
        results,
        report_dir,
        total_registered=len(load_registry()),
        embed_images=embed_images,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="List all 30 registered tutorials")
    parser.add_argument("--check", action="store_true", help="Validate implemented tutorial scripts")
    parser.add_argument("--require-jupytext", action="store_true", help="Fail --check if jupytext is unavailable")
    parser.add_argument("--run", nargs="+", help="Run specific tutorial ID(s)")
    parser.add_argument("--all-implemented", action="store_true", help="Run all implemented tutorials")
    parser.add_argument(
        "--report-only",
        action="store_true",
        help="Rebuild summary.json, summary.md, and report.html from existing run outputs under --work-root",
    )
    parser.add_argument("--embed-images", action="store_true", help="Inline PNGs as base64 data URIs in report.html")
    parser.add_argument(
        "--data-root",
        type=Path,
        default=Path(os.environ.get("CASA_RS_TUTORIAL_DATA_ROOT") or (REPO_ROOT / "target" / "tutorial-data")),
    )
    parser.add_argument("--work-root", type=Path, default=REPO_ROOT / "target" / "tutorial-parity-runs")
    parser.add_argument(
        "--casa-reference-root",
        type=Path,
        help="Reuse verified read-only CASA outputs (<root>/<id>/casa) without running CASA or mutating the archive",
    )
    parser.add_argument("--report", type=Path, help="Directory for summary.json and summary.md")
    parser.add_argument(
        "--casa-python",
        type=Path,
        default=Path(
            os.environ.get("CASA_RS_CASA_PYTHON")
            or (
                "/Applications/CASA.app/Contents/Frameworks/Python.framework/Versions/3.12/bin/python3"
                if Path("/Applications/CASA.app/Contents/Frameworks/Python.framework/Versions/3.12/bin/python3").exists()
                else "/Applications/CASA.app/Contents/MacOS/python3"
            )
        ),
    )
    parser.add_argument("--native-python", type=Path, default=Path(sys.executable))
    parser.add_argument(
        "--measures-path",
        type=Path,
        default=Path(os.environ.get("CASA_RS_MEASURESPATH") or (Path.home() / ".casa" / "data")),
    )
    parser.add_argument("--download", action="store_true", help="Download missing tutorial archives")
    parser.add_argument("--timeout", type=int, default=3600)
    args = parser.parse_args()

    if args.list:
        for t in load_registry():
            print(f"{t['id']:36s} phase={t['phase']} status={t['status']:11s} tranche={t['tranche']} script={t['script']}")
        return 0

    if args.check:
        return check_all(require_jupytext=args.require_jupytext)

    report_dir = (args.report or args.work_root).expanduser().resolve()
    if args.casa_reference_root is not None:
        reports = ("summary.json", "summary.json.tmp", "summary.md", "report.html")
        try:
            _check_reference_outputs(
                args.casa_reference_root.expanduser().resolve(), report_dir, *(report_dir / name for name in reports)
            )
        except ValueError as exc:
            parser.error(str(exc))

    if args.report_only:
        work_root = args.work_root.expanduser().absolute()
        results = collect_results_from_work_root(work_root, load_registry())
        if not results:
            print(f"No existing tutorial runs found under {work_root}", file=sys.stderr)
            return 1
        report_html = write_summary(results, report_dir, embed_images=args.embed_images)
        print(f"Wrote {report_html} ({len(results)} tutorials)")
        return 0

    if not args.run and not args.all_implemented:
        parser.error("Specify --list, --check, --report-only, --run <id>..., or --all-implemented")

    tutorials = {t["id"]: t for t in load_registry()}
    selected_ids = (
        [tid for tid, t in tutorials.items() if t["status"] == "implemented"]
        if args.all_implemented
        else args.run
    )
    for tid in selected_ids:
        if tid not in tutorials:
            parser.error(f"Unknown tutorial ID: {tid}")
        if tutorials[tid]["status"] != "implemented":
            parser.error(f"{tid} has no executable tutorial in this release")
    report_dir.mkdir(parents=True, exist_ok=True)
    results: list[dict[str, Any]] = []
    for tid in selected_ids:
        print(f"==> Running paired parity for {tid}", flush=True)
        res = run_tutorial(
            tutorials[tid],
            data_root=args.data_root.expanduser().absolute(),
            work_root=args.work_root.expanduser().absolute(),
            casa_python=args.casa_python.expanduser().absolute(),
            native_python=args.native_python.expanduser().absolute(),
            measures_path=args.measures_path.expanduser().absolute(),
            allow_download=args.download,
            timeout=args.timeout,
            casa_reference_root=(
                args.casa_reference_root.expanduser().absolute()
                if args.casa_reference_root is not None
                else None
            ),
        )
        results.append(res)
        # Keep completed results through interruptions without regenerating
        # the entire (potentially embedded) HTML report after each guide.
        checkpoint = report_dir / "summary.json.tmp"
        checkpoint.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
        checkpoint.replace(report_dir / "summary.json")
        print(
            f"==> {tid}: {'PASS' if res['passed'] else 'FAIL'} "
            f"(CASA {format_seconds(res['casa_seconds'], 's')}, native {format_seconds(res['native_seconds'], 's')}, {res['timing_source']})",
            flush=True,
        )

    write_summary(results, report_dir, embed_images=args.embed_images)
    return 0 if all(r["passed"] for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
