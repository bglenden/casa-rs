#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Unit and smoke tests for the Jupytext tutorial scripts and parity harness."""

from __future__ import annotations

import ast
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import pytest
from PIL import Image, ImageDraw

TOOLS_DIR = Path(__file__).resolve().parent
REPO_ROOT = TOOLS_DIR.parents[1]
sys.path.insert(0, str(TOOLS_DIR))

from compare_helpers import (  # noqa: E402
    compare_coordinates,
    compare_fits_headers,
    compare_imhead_summary,
    compare_imstat_summary,
    compare_listobs_summary,
    compare_metadata,
    compare_overlay_points,
    compare_utc_seconds,
    is_casa_image_dir,
    product_report,
    read_fits_primary_header,
    task_errors,
)
from compare_tranche5 import OPTIONAL_3C129_PLOTS, _split_optional_plots  # noqa: E402
from fetch_casaguide import wikitext_to_jupytext  # noqa: E402
from html_report import classify_result, collect_results_from_work_root, write_html_report  # noqa: E402
from plot_compare import compare_png_pairs, inspect_png  # noqa: E402
from run_3c129_controlled_parity import (  # noqa: E402
    build_unified_report,
    merge_flag_diff_summaries,
    render_markdown_summary,
    summarize_flag_diff_arrays,
)
from run_tutorial_parity import check_all, load_registry, write_summary  # noqa: E402

PASSING_COMPARISON = {"passed": True, "images": {"sky.image": {"passed": True, "nrms": 0.0}}}


def test_disk_uses_bundled_antenna_list_with_compact_measures(tmp_path: Path) -> None:
    import run_tutorial_parity as runner

    entry = next(item for item in load_registry() if item["id"] == "sim_alma_ppdisk")
    data, work = tmp_path / "data", tmp_path / "work"
    runner.stage_datasets(entry, data, allow_download=False)
    runner._copy_inputs(data, work, entry)
    probe = tmp_path / "probe.py"
    probe.write_text(
        "import os, pathlib\n"
        "cfg = pathlib.Path(os.environ['CASA_RS_TUTORIAL_ANTENNALIST'])\n"
        "assert cfg.samefile('alma.out20.cfg')\n"
    )
    code, _ = runner._run_engine(
        probe, "native", Path(sys.executable), work, data, tmp_path / "native.log",
        measures_path=tmp_path / "compact", siteconfig_path=tmp_path / "site.py", timeout=10, pair_id="reference",
    )
    assert code == 0
    assert runner.parse_engine_log_header(tmp_path / "native.log")[2] == "reference"


def test_aca_rejects_a_caught_feather_exception_even_without_images(tmp_path: Path) -> None:
    casa, native = tmp_path / "casa", tmp_path / "native"
    for root in (casa, native):
        root.mkdir()
        (root / "summary.json").write_text(json.dumps({"casa_simanalyze_feather_bug": False}))
    assert task_errors(casa, native) == {}
    (casa / "summary.json").write_text(json.dumps({"casa_simanalyze_feather_bug": True}))
    errors = task_errors(casa, native)
    assert "feather" in errors["casa/task_gaps/simanalyze"]
    assert classify_result({"passed": True, "comparison": {"task_errors": errors}})[0] == "FAIL"


def test_simulation_requires_products_per_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    import compare_products as products

    monkeypatch.setitem(sys.modules, "casatools", SimpleNamespace(version_string=lambda: "fixture"))
    monkeypatch.setattr(products, "compare_deterministic_ms", lambda *args: {"passed": True})
    monkeypatch.setattr(products, "compare_sim_deterministic_image", lambda *args: {"passed": True})
    casa, native = tmp_path / "casa", tmp_path / "native"

    def image(root: Path, name: str) -> None:
        path = root / name
        path.mkdir(parents=True)
        (path / "table.dat").touch()
        (path / "table.info").write_text("Type = Image")

    def compare() -> dict:
        return products._compare_sim_suite(
            casa, native, projects=[("first", False), ("second", False)], extra_image_prefixes=["large"],
        )

    for root in (casa, native):
        image(root, "first/sky.image")
        (root / "first/sky.ms").mkdir()
    missing = compare()
    assert not missing["passed"]
    assert "second measurement sets" in missing["error"]
    assert "large images" in missing["error"]
    assert missing["images"]["first/sky.image"]["passed"]

    image(casa, "large.psf")
    image(native, "large.psf")
    (casa / "large.workdirectory").mkdir()
    image(casa, "second/sky.diff")  # An optional one-sided diagnostic is not an image comparison.
    for root in (casa, native):
        (root / "second/sky.ms").mkdir(parents=True)
    assert "second images" in compare()["error"]
    for root in (casa, native):
        image(root, "second/sky.image")
    assert compare()["passed"]

    image(casa, "large.pb")
    missing = compare()
    assert not missing["passed"]
    assert missing["images"]["large.pb"] == {"casa_exists": True, "native_exists": False, "passed": False}
    image(native, "large.pb")
    for root in (casa, native):
        (root / "second/sky.ms").rmdir()
    missing = compare()
    assert not missing["passed"] and "second measurement sets" in missing["error"]


def test_native_only_feather_image_has_no_comparison(tmp_path: Path) -> None:
    from unittest.mock import Mock

    import numpy as np

    from compare_helpers import inspect_native_only_image

    (tmp_path / "table.dat").touch()
    (tmp_path / "table.info").write_text("Type = Image")
    tools = Mock()
    tools.image.return_value.getchunk.side_effect = [np.array([2.0]), np.array([True])]
    report = inspect_native_only_image(tmp_path, tools, np, reason="missing CASA image")
    assert report["finite"] and report["peak_native"] == 2.0
    assert not report["passed"]
    status, differences = classify_result({"passed": True, "comparison": {"images": {"out": report}}})
    assert status == "FAIL"
    assert "missing CASA image" in str(differences)


def test_caught_execution_errors_are_not_deferred_steps(tmp_path: Path) -> None:
    casa, native = tmp_path / "casa", tmp_path / "native"
    for root in (casa, native):
        root.mkdir()
        summary = {"deferred": {"plotants": "outside 1.0"}, "task_gaps": {"concat": "bad table"}}
        (root / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
    errors = task_errors(casa, native)
    assert errors == {"casa/task_gaps/concat": "bad table", "native/task_gaps/concat": "bad table"}
    assert classify_result({"passed": True, "comparison": {"task_errors": errors}})[0] == "FAIL"
    (native / "summary.json").write_text(json.dumps({"plotms_errors": {"test.png": "bad axis"}}))
    assert task_errors(casa, native)["native/plotms_errors/test.png"] == "bad axis"


@pytest.mark.parametrize("engine", ["casa", "native"])
def test_3c129_applies_online_flags_only_at_the_list_step(engine: str, tmp_path: Path) -> None:
    script = REPO_ROOT / "tutorials/vla_3c129_pband_continuum.py"
    module = ast.parse(script.read_text(encoding="utf-8"))
    module.body = [n for n in module.body if isinstance(n, ast.FunctionDef) and n.name == "_import_with_online_flags"]
    calls = []
    command = "antenna='ea28&&*' timerange='2015/02/27/22:57:52.246~2015/02/27/22:59:07.449'"

    class Flags:
        def open(self, path, nomodify):
            assert engine == "native" and path == "raw.ms/FLAG_CMD" and nomodify

        def getcol(self, name):
            return {"COMMAND": [command], "REASON": ["ANTENNA_NOT_ON_SOURCE"]}[name]

        def close(self):
            calls.append("closed")

    dest = tmp_path / "importflags.txt"
    env = dict(ENGINE=engine, ASDM_NAME="input", Path=Path, table_tool=Flags,
               importasdm=lambda **kwargs: calls.append(kwargs))
    exec(compile(module, str(script), "exec"), env)
    env["_import_with_online_flags"]("raw.ms", str(dest))
    if engine == "casa":
        assert calls == [dict(asdm="input", vis="raw.ms", savecmds=True, outfile=str(dest))]
    else:
        assert calls == [dict(asdm="input", vis="raw.ms", process_flags=True, applyflags=False,
                              flagbackup=False), "closed"]
        assert dest.read_text() == f"{command} reason='ANTENNA_NOT_ON_SOURCE'\n"


@pytest.mark.parametrize("script", [
    "alma_m100_band3_singledish", "alma_m100_data_weights", "vla_3c129_pband_continuum",
    "vla_3c75_polarization", "vla_g192_bandpass_slope", "vla_g55_flagging",
    "vla_mg0414_pband_line", "vla_self_calibration",
])
def test_standalone_export_preserves_other_figures(script: str, tmp_path: Path, monkeypatch) -> None:
    # Execute just the notebook cell. No full tutorial dataset or GUI is needed.
    monkeypatch.chdir(tmp_path)
    path = REPO_ROOT / "tutorials" / f"{script}.py"
    module = ast.parse(path.read_text(encoding="utf-8"))
    module.body = [f for f in module.body if isinstance(f, ast.FunctionDef) and f.name == "_save_plotms"]
    assert len(module.body) == 1
    errors = {}
    sibling = tmp_path / "weights_layer0.png"
    sibling.write_bytes(b"first layer")

    def export(plotfile, **options):
        if options.get("iteraxis"):
            (tmp_path / "weights_Spw3.png").write_bytes(b"updated page")

    import shutil

    env = dict(WORK_DIR=tmp_path, SUMMARY={"plotms_errors": errors}, plotms=export,
               Path=Path, RUN_INTERACTIVE_PLOTS=False, Any=object, shutil=shutil)
    exec(compile(module, str(path), "exec"), env)
    save = env["_save_plotms"]
    save("weights.png")
    assert "weights.png" in errors and not (tmp_path / "weights.png").exists()
    errors.clear()
    save("weights.png", iteraxis="spw")
    assert not errors and (tmp_path / "weights.png").read_bytes() == b"updated page"
    assert sibling.read_bytes() == b"first layer"


def test_overlay_requires_both_series_and_checks_coordinates(tmp_path: Path) -> None:
    casa, native = tmp_path / "casa", tmp_path / "native"
    casa.mkdir()
    native.mkdir()
    name = "first.txt"
    (casa / name).write_text("# two points\n1 0.1\n2 -2\n")
    assert not compare_overlay_points(casa, native, name, 2)["passed"]
    for data in ("1 0.1\n", "2 -2\n1 0.1\n", "1 0.1\n2 nan\n", "1 0.1\n2 -2.1\n", "bad"):
        (native / name).write_text(data)
        assert not compare_overlay_points(casa, native, name, 2)["passed"]
    (native / name).write_text("1 0.1001\n2 -2\n")
    assert compare_overlay_points(casa, native, name, 2)["passed"]
    assert not compare_overlay_points(casa, native, name, 2, exact_y=True)["passed"]
    (native / name).write_text("1 0.1\n2 -2\n")
    assert compare_overlay_points(casa, native, name, 2, exact_y=True)["passed"]
    assert not compare_overlay_points(casa, native, name, 3, exact_y=True)["passed"]


def test_listobs_requires_real_counts_for_each_dataset(tmp_path: Path) -> None:
    casa, native = tmp_path / "casa", tmp_path / "native"
    casa.mkdir()
    native.mkdir()

    def compare(left, right):
        for root, record in ((casa, left), (native, right)):
            (root / "summary.json").write_text(json.dumps({"listobs": record}), encoding="utf-8")
        return compare_listobs_summary(casa, native)["passed"]

    for missing in ({}, {"num_fields": 0, "nscans": 0}, {"nfields": 2, "numrecords": 3}):
        assert not compare(missing, missing)
    obs = {"nfields": 2, "numrecords": 3, "scan_5": {}}
    assert compare(obs, obs)
    both = {"one.ms": obs, "two.ms": obs}
    assert compare(both, both)
    assert not compare(both, {"one.ms": obs})
    for delta in ({"nfields": 3}, {"numrecords": 2}, {"scan_7": {}}):
        assert not compare(both, both | {"two.ms": obs | delta})


class WikitextConverterTests(unittest.TestCase):
    def test_converts_prose_headings_math_tables_and_python_blocks(self) -> None:
        sample = """
[[Category: Tests]]
== Introduction ==
Here is '''bold''' and ''italic'' prose with <tt>imhead</tt> and {{tclean_6.6.6}}.
See [https://casaguides.nrao.edu CASA Guides] and [[First Look at Imaging|imaging]].

* First item
* Second item

<math>\\alpha = 1.5</math>

{|
! ColA !! ColB
|-
| 1 || 2
|}

<source lang="bash">
ls -la
</source>

<source lang="python">
x = 1 + 2
</source>
"""
        out = wikitext_to_jupytext(
            sample,
            title="Sample Guide",
            page_url="https://casaguides.nrao.edu/index.php?title=Sample&oldid=123",
            oldid=123,
        )
        ast.parse(out)
        self.assertIn("formats: py:percent", out)
        self.assertIn("# SPDX-License-Identifier: LGPL-3.0-or-later", out)
        self.assertIn("oldid=123", out)
        self.assertIn("# ## Introduction", out)
        self.assertIn("**bold**", out)
        self.assertIn("*italic*", out)
        self.assertIn("`tclean`", out)
        self.assertIn("$\\alpha = 1.5$", out)
        self.assertIn("# | ColA | ColB |", out)
        self.assertIn("# ```bash", out)
        self.assertIn("# %%\nx = 1 + 2", out)

    def test_pre_with_equals_banner_does_not_become_heading(self) -> None:
        sample = "== Section ==\n<pre>\n=========\n</pre>\n"
        out = wikitext_to_jupytext(
            sample,
            title="Banner",
            page_url="https://casaguides.nrao.edu/index.php?oldid=1",
            oldid=1,
        )
        ast.parse(out)
        self.assertIn("# ```text\n# =========\n# ```", out)

    def test_strips_html_comments_and_converts_level1_heading(self) -> None:
        sample = "= Top Section =\nVisible text.\n<!--\n=== Hidden ===\n<source lang=\"python\">\nbad_code()\n</source>\n-->\n"
        out = wikitext_to_jupytext(
            sample,
            title="Comments",
            page_url="https://casaguides.nrao.edu/index.php?oldid=2",
            oldid=2,
        )
        ast.parse(out)
        self.assertIn("# ## Top Section", out)
        self.assertNotIn("bad_code()", out)
        self.assertNotIn("Hidden", out)


class RegistryAndTutorialStructureTests(unittest.TestCase):
    def test_registry_lists_all_30_runnable_tutorials(self) -> None:
        entries = load_registry()
        self.assertEqual(len(entries), 30)
        self.assertEqual(len({e["id"] for e in entries}), 30)

    def test_implemented_tutorials_pass_structural_checks(self) -> None:
        self.assertEqual(check_all(require_jupytext=False), 0)


def test_registered_m100_combination_supplies_the_total_power_input() -> None:
    combine = next(t for t in load_registry() if t["id"] == "alma_m100_band3_combine")
    inputs = [Path(name) for d in combine["datasets"] for name in d["requires"]]
    tp = next(item for item in inputs if item.name == "M100_TP_CO_cube.spw3.image.bl")
    assert tp.parent.name in (REPO_ROOT / combine["script"]).read_text(encoding="utf-8")


def test_archive_cannot_write_outside_tutorial_data(tmp_path: Path) -> None:
    import tarfile

    from run_tutorial_parity import stage_datasets

    data = tmp_path / "data"
    data.mkdir()
    with tarfile.open(data / "example.tar", "w") as archive:
        archive.addfile(tarfile.TarInfo("../not-an-input"))
    entry = {"datasets": [{"kind": "tar", "filename": "example.tar"}]}
    with pytest.raises(tarfile.FilterError):
        stage_datasets(entry, data, allow_download=False)
    assert not (tmp_path / "not-an-input").exists()


def test_casa_directory_ignores_non_child_links(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import io
    import run_tutorial_parity as runner

    index = b'<a href="../"><a href="https://other.invalid/"><a href="..%2Fbad"><a href="table.dat">'
    monkeypatch.setattr(runner, "urlopen", lambda url, timeout: io.BytesIO(index))
    files = []
    monkeypatch.setattr(runner, "_download_file", lambda url, dest: files.append((url, dest)))
    runner._download_casadir("https://example.invalid/image/", tmp_path)
    assert files == [("https://example.invalid/image/table.dat", tmp_path / "table.dat")]


def test_rerun_does_not_reuse_passing_result(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import run_tutorial_parity as runner

    entry = {"id": "example", "phase": "1.0", "script": "unused", "datasets": []}
    work = tmp_path / "work"
    run = work / "example"
    run.mkdir(parents=True)
    (run / "comparison.json").write_text(json.dumps(PASSING_COMPARISON), encoding="utf-8")

    def fake_engine(script, engine, interpreter, work_dir, data_dir, log_path, **kwargs):
        log_path.write_text(f"$ python script.py (engine={engine}, rc=0, elapsed=1.0s)\n")
        return 0, 1.0

    monkeypatch.setattr(runner, "_run_engine", fake_engine)
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: subprocess.CompletedProcess([], 2, "", "error"))
    args = dict(work_root=work, casa_python=Path("casa"), native_python=Path("native"),
                measures_path=tmp_path, allow_download=False, timeout=120)
    result = runner.run_tutorial(entry, data_root=tmp_path / "data", **args)
    assert not result["passed"]
    assert not collect_results_from_work_root(work, [entry])[0]["passed"]
    with pytest.raises(ValueError, match="separate"):
        runner.run_tutorial(entry, data_root=work, **args)


def test_interrupted_guide_preserves_partial_log_and_runs_next_engine(tmp_path: Path) -> None:
    import run_tutorial_parity as runner

    # A PlotMS helper that outlives CASA would keep the next engine waiting on the lock.
    script = tmp_path / "guide.py"
    script.write_text("""
import os, subprocess, sys, time
casa = os.environ["CASA_RS_TUTORIAL_ENGINE"] == "casa"
if os.name == "posix":
    import fcntl
    lock = open("../plot.lock", "a")
    fcntl.flock(lock, fcntl.LOCK_EX)
    if casa:
        subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"], pass_fds=(lock.fileno(),))
if casa:
    print("last image", flush=True)
    print("in progress", file=sys.stderr, flush=True)
    time.sleep(10)
""")
    entry = {"id": "example", "phase": "1.0", "script": str(script), "datasets": []}
    result = runner.run_tutorial(
        entry, data_root=tmp_path / "data", work_root=tmp_path / "work", casa_python=Path(sys.executable),
        native_python=Path(sys.executable), measures_path=tmp_path, allow_download=False, timeout=2,
    )
    assert not result["passed"] and (result["casa_rc"], result["native_rc"]) == (124, 0)
    assert result["timing_source"] == "paired"
    log = (tmp_path / "work/example/casa.log").read_text()
    assert "last image" in log and "in progress" in log and "Timed out after 2s" in log


def test_batch_records_missing_data_and_replaces_old_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import run_tutorial_parity as runner

    entries = [
        {"id": tid, "phase": "1.0", "status": "implemented", "script": "example.py",
         "datasets": [{"kind": "tar", "filename": "missing.tar"}]}
        for tid in ("first", "second")
    ]
    work = tmp_path / "work"
    (work / "first").mkdir(parents=True)
    (work / "first/comparison.json").write_text(json.dumps(PASSING_COMPARISON))
    for engine in ("casa", "native"):
        (work / f"first/{engine}.log").write_text(f"(engine={engine}, rc=0, elapsed=1.0s)\n")
    monkeypatch.setattr(runner, "load_registry", lambda: entries)
    monkeypatch.setattr(sys, "argv", ["run", "--all-implemented", "--work-root", str(work),
                                      "--data-root", str(tmp_path / "data")])
    assert runner.main() == 1
    results = json.loads((work / "summary.json").read_text())
    assert len(results) == 2 and results == collect_results_from_work_root(work, entries)
    assert all(not r["passed"] and "missing.tar" in r["comparison"]["error"] for r in results)


def test_named_tutorial_sumwt_uses_peak_tolerance(monkeypatch: pytest.MonkeyPatch) -> None:
    import numpy as np
    from compare_products import _load_module

    tc = _load_module("tclean_compare", REPO_ROOT / "tools/casa-compat/tclean_compare.py")
    monkeypatch.setattr(tc, "metadata", lambda *args: dict.fromkeys((
        "unit", "stokes", "units", "codes", "projection", "referencevalue", "referencepixel",
        "increment", "restfreq", "projection_parameters",
    ), 0))

    class Reader:
        def read(self, path):
            return np.array([1.00006 if path == "native" else 1.0]), np.array([True]), None

    def passes(name):
        return tc.compare_product("native", "casa", name, Reader(), None, np)["passed"]

    assert passes("Donly.image") and not passes("Donly.sumwt")


class PlotCompareTests(unittest.TestCase):
    def test_different_sizes_non_blank_renders_composite(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            casa_png = root / "casa" / "fig.png"
            native_png = root / "native" / "fig.png"
            casa_png.parent.mkdir(parents=True)
            native_png.parent.mkdir(parents=True)

            c_img = Image.new("RGB", (200, 120), (255, 255, 255))
            ImageDraw.Draw(c_img).line([(10, 10), (190, 110)], fill=(10, 40, 180), width=4)
            c_img.save(casa_png)

            n_img = Image.new("RGB", (300, 180), (255, 255, 255))
            ImageDraw.Draw(n_img).rectangle([40, 30, 260, 150], outline=(200, 30, 30), width=4)
            n_img.save(native_png)

            report = compare_png_pairs(
                casa_png.parent,
                native_png.parent,
                root / "plots",
                rel_paths=["fig.png"],
                rel_root=root,
            )
            entry = report["fig.png"]
            self.assertTrue(entry["passed"])
            self.assertTrue(entry["casa_non_blank"])
            self.assertTrue(entry["native_non_blank"])
            self.assertEqual(entry["casa_size"], [200, 120])
            self.assertEqual(entry["native_size"], [300, 180])
            self.assertEqual(entry["side_by_side"], "plots/fig.side_by_side.png")
            comp_info = inspect_png(root / entry["side_by_side"])
            self.assertTrue(comp_info["valid"])
            self.assertTrue(comp_info["non_blank"])

    def test_blank_native_png_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            casa_png = root / "casa" / "fig.png"
            native_png = root / "native" / "fig.png"
            casa_png.parent.mkdir(parents=True)
            native_png.parent.mkdir(parents=True)

            c_img = Image.new("RGB", (120, 90), (255, 255, 255))
            ImageDraw.Draw(c_img).ellipse([20, 20, 100, 70], fill=(0, 120, 200))
            c_img.save(casa_png)
            Image.new("RGB", (120, 90), (255, 255, 255)).save(native_png)

            report = compare_png_pairs(
                casa_png.parent,
                native_png.parent,
                root / "plots",
                rel_paths=["fig.png"],
                rel_root=root,
            )
            entry = report["fig.png"]
            self.assertFalse(entry["passed"])
            self.assertFalse(entry["native_non_blank"])
            self.assertIsNotNone(entry["side_by_side"])

    def test_missing_native_png_fails_without_composite(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            casa_png = root / "casa" / "fig.png"
            native_dir = root / "native"
            casa_png.parent.mkdir(parents=True)
            native_dir.mkdir(parents=True)

            c_img = Image.new("RGB", (100, 100), (255, 255, 255))
            ImageDraw.Draw(c_img).line([(0, 0), (99, 99)], fill=(0, 0, 0), width=3)
            c_img.save(casa_png)

            report = compare_png_pairs(
                casa_png.parent,
                native_dir,
                root / "plots",
                rel_paths=["fig.png"],
                rel_root=root,
            )
            entry = report["fig.png"]
            self.assertFalse(entry["passed"])
            self.assertTrue(entry["casa_exists"])
            self.assertFalse(entry["native_exists"])
            self.assertIsNone(entry["side_by_side"])

    def test_write_summary_embeds_side_by_side_links(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            run_dir = root / "demo_tut"
            plot_file = run_dir / "plots" / "demo.side_by_side.png"
            plot_file.parent.mkdir(parents=True)
            Image.new("RGB", (40, 20), (120, 120, 120)).save(plot_file)

            results = [
                {
                    "id": "demo_tut",
                    "phase": "1.0",
                    "run_dir": str(run_dir),
                    "casa_seconds": 1.25,
                    "native_seconds": 0.75,
                    "passed": True,
                    "known_dispositions": [],
                    "comparison": {
                        "pngs": {
                            "demo.png": {
                                "passed": True,
                                "side_by_side": "plots/demo.side_by_side.png",
                            }
                        }
                    },
                }
            ]
            report_dir = root / "report"
            write_summary(results, report_dir)
            summary_md = (report_dir / "summary.md").read_text(encoding="utf-8")
            self.assertIn("## Side-by-side plot comparisons", summary_md)
            self.assertIn("![demo_tut: demo.png](../demo_tut/plots/demo.side_by_side.png)", summary_md)
            self.assertTrue((report_dir / "summary.json").is_file())
            self.assertTrue((report_dir / "report.html").is_file())


class HtmlReportTests(unittest.TestCase):
    def test_classify_result_statuses(self) -> None:
        pass_res = {"id": "ok", "passed": True, "casa_rc": 0, "native_rc": 0, "comparison": PASSING_COMPARISON}
        self.assertEqual(classify_result(pass_res)[0], "PASS")

        known_res = {
            "id": "known",
            "passed": False,
            "casa_rc": 0,
            "native_rc": 0,
            "known_disposition_products": ["img.residual"],
            "product_notes": {"img.residual": "Tracked in #2595"},
            "comparison": {"passed": False, "images": {"img.residual": {"passed": False, "nrms": 0.02}}},
        }
        status, diffs = classify_result(known_res)
        self.assertEqual(status, "KNOWN_DISPOSITION")
        self.assertEqual(diffs[0]["category"], "Known Disposition")
        self.assertIn("#2595", diffs[0]["reason"])

        fail_res = {
            "id": "bad",
            "passed": False,
            "casa_rc": 0,
            "native_rc": 0,
            "known_disposition_products": ["img.residual"],
            "comparison": {"passed": False, "images": {"img.image": {"passed": False, "nrms": 0.05}}},
        }
        self.assertEqual(classify_result(fail_res)[0], "FAIL")

        rc_fail = {"id": "crash", "passed": False, "casa_rc": 0, "native_rc": 2, "comparison": PASSING_COMPARISON}
        self.assertEqual(classify_result(rc_fail)[0], "FAIL")

        cal_fail = {
            "id": "cal_bad",
            "passed": False,
            "casa_rc": 0,
            "native_rc": 0,
            "comparison": {"passed": False, "caltables": {"phase.cal": {"passed": False, "cparam_nrms": 0.02}}},
        }
        self.assertEqual(classify_result(cal_fail)[0], "FAIL")
        cal_known = {
            **cal_fail,
            "known_disposition_products": ["phase.cal"],
            "product_notes": {"phase.cal": "Expected caltable divergence"},
        }
        self.assertEqual(classify_result(cal_known)[0], "KNOWN_DISPOSITION")

    def test_is_casa_image_dir_distinguishes_images_from_subtables(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            img_dir = root / "demo.image"
            img_dir.mkdir()
            (img_dir / "table.dat").write_bytes(b"casacore")
            (img_dir / "table.info").write_text("Type = Image\nSubType = PagedImage\n", encoding="utf-8")

            ms_dir = root / "sim.ms.Ant0"
            ms_dir.mkdir()
            (ms_dir / "table.dat").write_bytes(b"casacore")
            (ms_dir / "table.info").write_text("Type = MeasurementSet\n", encoding="utf-8")

            missing_info = root / "incomplete.dir"
            missing_info.mkdir()
            (missing_info / "table.dat").write_bytes(b"casacore")

            self.assertTrue(is_casa_image_dir(img_dir))
            self.assertFalse(is_casa_image_dir(ms_dir))
            self.assertFalse(is_casa_image_dir(missing_info))

    def test_html_report_renders_caltables_and_stochastic_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            results = [
                {
                    "id": "stoch_cal_tut",
                    "script": "tutorials/stoch_cal_tut.py",
                    "phase": "1.0",
                    "run_dir": str(root),
                    "casa_rc": 0,
                    "native_rc": 0,
                    "casa_seconds": 5.0,
                    "native_seconds": 2.0,
                    "passed": True,
                    "comparison": {
                        "passed": True,
                        "caltables": {
                            "phase_1.cal": {
                                "rows": 156,
                                "flag_disagreements": 0,
                                "cparam_nrms": 1.4e-5,
                                "snr_nrms": 1.2e-5,
                                "passed": True,
                            }
                        },
                        "measurement_sets": {
                            "noisy.ms": {
                                "rows": 200,
                                "flag_disagreements": 0,
                                "rel_rms_diff": 0.012,
                                "rms_casa": 1.5,
                                "rms_native": 1.518,
                                "passed": True,
                            }
                        },
                        "images": {
                            "noisy.image": {
                                "mask_mismatch": 0,
                                "nrms": 1.42,
                                "rel_rms_diff": 0.008,
                                "unit_ok": True,
                                "passed": True,
                            }
                        },
                    },
                }
            ]
            report_path = write_html_report(results, root, total_registered=30, embed_images=False)
            content = report_path.read_text(encoding="utf-8")
            self.assertIn('<h4 class="sub-heading">Calibration Tables</h4>', content)
            self.assertIn("phase_1.cal", content)
            self.assertIn("stochastic RMS diff 1.2%", content)
            self.assertIn("stochastic RMS diff 0.8%", content)
            overview = content.split('<section id="overview">')[1].split("</section>")[0]
            self.assertIn("1.42e+00", overview)
            self.assertIn("PASS", overview)
            self.assertIn("image NRMS is diagnostic", overview)
            self.assertNotIn("All products within NRMS limit", overview)

    def test_write_html_report_layout_escaping_and_embed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            run_dir = root / "sim_tut"
            plot_file = run_dir / "plots" / "fig.side_by_side.png"
            plot_file.parent.mkdir(parents=True)
            Image.new("RGB", (60, 40), (200, 100, 50)).save(plot_file)

            results = [
                {
                    "id": "sim_tut",
                    "script": "tutorials/sim_tut.py",
                    "phase": "1.0",
                    "run_dir": str(run_dir),
                    "guide_title": "Disk <script>alert(1)</script>",
                    "guide_url": "https://casaguides.nrao.edu/index.php/Sample",
                    "guide_oldid": 41893,
                    "tasks": ["simobserve", "imstat"],
                    "casa_rc": 0,
                    "native_rc": 0,
                    "casa_seconds": 10.0,
                    "native_seconds": 2.5,
                    "passed": False,
                    "known_dispositions": ["Custom <hourangle> adaptation"],
                    "known_disposition_products": ["img.residual"],
                    "product_notes": {"img.residual": "Minor-cycle tie tracked in #2595"},
                    "comparison": {
                        "oracle": "CASA 6.7.6-14",
                        "passed": False,
                        "measurement_set": {"rows": 100, "data_nrms": 1.2e-7, "uvw_max_m": 2.0e-7, "flags_weights_sigma": "exact"},
                        "images": {
                            "img.residual": {"nrms": 0.02, "mask_mismatch": 0, "unit_ok": True, "passed": False},
                        },
                        "fits": {"out.fits": {"shape": [16, 16], "nrms": 0.0, "mask_mismatch": 0, "passed": True}},
                        "imstat": {"stat1": {"passed": True, "diffs": {}}},
                        "pngs": {
                            "fig.png": {
                                "passed": True,
                                "casa_size": [60, 40],
                                "native_size": [60, 40],
                                "casa_non_blank": True,
                                "native_non_blank": True,
                                "side_by_side": "plots/fig.side_by_side.png",
                            }
                        },
                    },
                }
            ]
            report_path = write_html_report(results, root, total_registered=30, embed_images=False)
            content = report_path.read_text(encoding="utf-8")
            self.assertIn('<meta name="color-scheme" content="light dark">', content)
            self.assertIn('<main id="main-content"', content)
            self.assertLess(content.index('id="overview"'), content.index('id="tutorial-sim_tut"'))
            self.assertNotIn("4.00x faster", content)
            self.assertIn("Minor-cycle tie tracked in", content)
            self.assertIn("issues/2595", content)
            self.assertNotIn("<script>alert(1)</script>", content)
            self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", content)
            self.assertIn('<dialog id="plot-lightbox"', content)
            self.assertIn('src="sim_tut/plots/fig.side_by_side.png"', content)

            embedded = write_html_report(results, root, out_path=root / "embedded.html", embed_images=True)
            self.assertIn("data:image/png;base64,", embedded.read_text(encoding="utf-8"))

    def test_collect_results_from_work_root_reads_logs_and_comparison(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            run_dir = root / "sim_alma_ppdisk"
            run_dir.mkdir(parents=True)
            (run_dir / "casa.log").write_text("$ python script.py (engine=casa, rc=0, elapsed=9.800s)\n", encoding="utf-8")
            (run_dir / "native.log").write_text("$ python script.py (engine=native, rc=0, elapsed=4.375s)\n", encoding="utf-8")
            (run_dir / "comparison.json").write_text(json.dumps(PASSING_COMPARISON), encoding="utf-8")

            results = collect_results_from_work_root(root, load_registry())
            self.assertEqual(len(results), 1)
            self.assertEqual(results[0]["id"], "sim_alma_ppdisk")
            self.assertEqual(results[0]["casa_seconds"], 9.8)
            self.assertEqual(results[0]["native_seconds"], 4.375)
            self.assertTrue(results[0]["passed"])
            self.assertEqual(results[0]["timing_source"], "unverified")


def test_report_counts_only_matching_successful_live_pairs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import run_tutorial_parity as runner

    first, second = "a" * 32, "b" * 32
    registry = []
    for tid, pair, elapsed, rc, passed in (
        ("live", first, 2.5, 0, True),
        ("archived", "reference", 1.0, 0, True),
        ("different_run", second, 0.25, 0, True),
        ("timed_out", first, 300.0, 124, True),
        ("different_output", first, 0.5, 0, False),
        ("untimed", first, 0.0, 0, True),
    ):
        run = tmp_path / tid
        run.mkdir()
        registry.append({"id": tid, "phase": "1.0", "script": "guide.py"})
        (run / "casa.log").write_text(f"$ test (engine=casa, rc=0, elapsed=10s) pair={first}\n")
        (run / "native.log").write_text(f"$ test (engine=native, rc={rc}, elapsed={elapsed}s) pair={pair}\n")
        (run / "comparison.json").write_text(json.dumps({"passed": passed, "images": {"sky": {"passed": passed}}}))

    monkeypatch.setattr(runner, "load_registry", lambda: registry)
    monkeypatch.setattr(sys, "argv", ["runner", "--report-only", "--work-root", str(tmp_path)])
    assert runner.main() == 0
    results = {r["id"]: r for r in json.loads((tmp_path / "summary.json").read_text())}
    assert results["archived"]["passed"] and results["archived"]["timing_source"] == "reference"
    assert results["different_run"]["timing_source"] == "unverified"
    assert not results["timed_out"]["passed"]
    assert "10.00 | 1.00 | reference | PASS" in (tmp_path / "summary.md").read_text()
    report = (tmp_path / "report.html").read_text()
    assert "CASA 10.00s vs. casa-rs 2.50s" in report
    assert "4.00x faster" in report and "x slower" not in report
    assert "10.00x faster" not in report and "40.00x faster" not in report and "20.00x faster" not in report


def test_3c129_optional_antenna_map_reported_separately_from_22_paired_plots(tmp_path: Path) -> None:
    all_pngs: dict[str, dict[str, object]] = {
        f"plot_{idx:02d}.png": {
            "passed": True,
            "casa_exists": True,
            "native_exists": True,
            "casa_size": [600, 400],
            "native_size": [600, 400],
            "casa_non_blank": True,
            "native_non_blank": True,
            "side_by_side": None,
        }
        for idx in range(22)
    }
    all_pngs["3C129_pband_plotants.png"] = {
        "passed": False,
        "casa_exists": True,
        "native_exists": False,
        "casa_size": [600, 400],
        "native_size": None,
        "casa_non_blank": True,
        "native_non_blank": False,
        "side_by_side": None,
    }
    paired, optional = _split_optional_plots(
        all_pngs,
        OPTIONAL_3C129_PLOTS,
        {"deferred": {"plotants": "Deferred to Phase 1.1 (#2699)"}},
    )
    assert len(paired) == 22
    assert "3C129_pband_plotants.png" not in paired
    assert list(optional) == ["3C129_pband_plotants.png"]
    assert optional["3C129_pband_plotants.png"]["optional"] is True
    assert optional["3C129_pband_plotants.png"]["deferred"] == "Deferred to Phase 1.1 (#2699)"

    results = [
        {
            "id": "vla_3c129_pband_continuum",
            "script": "tutorials/vla_3c129_pband_continuum.py",
            "phase": "1.0",
            "run_dir": str(tmp_path),
            "casa_rc": 0,
            "native_rc": 0,
            "casa_seconds": 300.0,
            "native_seconds": 10.0,
            "passed": True,
            "comparison": {
                **PASSING_COMPARISON,
                "pngs": paired,
                "optional_pngs": optional,
            },
        }
    ]
    assert classify_result(results[0])[0] == "PASS"
    html_path = write_html_report(results, tmp_path, total_registered=30, embed_images=False)
    html_text = html_path.read_text(encoding="utf-8")
    assert "22/22 (+1 opt)" in html_text
    assert '<h4 class="sub-heading">Optional Plots</h4>' in html_text
    assert "OPTIONAL (DEFERRED)" in html_text


def test_3c129_controlled_flag_diff_accounting_and_markdown_summary() -> None:
    import numpy as np

    before = np.zeros((4, 8, 2), dtype=bool)
    before[0, 1, 0] = True  # Pre-existing XX flag
    casa = before.copy()
    native = before.copy()
    # Both flag XY spike; CASA also extends into unselected XX/YY.
    casa[1, 3, 0] = True
    native[1, 3, 0] = True
    casa[0, 3, 0] = True
    casa[3, 3, 0] = True

    part1 = summarize_flag_diff_arrays(casa[:, :, :1], native[:, :, :1], before_flags=before[:, :, :1])
    part2 = summarize_flag_diff_arrays(casa[:, :, 1:], native[:, :, 1:], before_flags=before[:, :, 1:])
    merged = merge_flag_diff_summaries([part1, part2])
    assert merged["diff"] == 2
    assert merged["casa_only"] == 2
    assert merged["native_only"] == 0
    assert merged["by_correlation"]["XX"]["native_mutated"] == 0
    assert merged["by_correlation"]["YY"]["native_mutated"] == 0
    assert merged["by_correlation"]["XX"]["casa_added"] == 1
    assert merged["by_correlation"]["YY"]["casa_added"] == 1

    unified = build_unified_report(
        independent_comparison={
            "passed": False,
            "caltables": {"3C129_pband.K1": {"cparam_nrms": 1e-2, "flag_disagreements": 12, "passed": False}},
            "images": {"3C129_initial_clean.image.tt0": {"nrms": 0.07016, "mask_mismatch": 0, "passed": False}},
            "pngs": {"p1.png": {"passed": True}},
            "optional_pngs": {"3C129_pband_plotants.png": {"casa_exists": True, "native_exists": False, "deferred": "#2699"}},
        },
        controlled_comparison={
            "passed": True,
            "caltables": {"3C129_pband.K1": {"cparam_nrms": 6e-6, "flag_disagreements": 0, "passed": True}},
            "images": {"3C129_initial_clean.image.tt0": {"nrms": 2e-5, "mask_mismatch": 0, "passed": True}},
            "pngs": {"p1.png": {"passed": True}},
            "optional_pngs": {"3C129_pband_plotants.png": {"casa_exists": True, "native_exists": False, "deferred": "#2699"}},
        },
        pre_tfcrop_check={"diff": 0},
        tfcrop_selection_checks={"no_auto_extend": {"after_separate_extend": {"diff": 0, "casa_only": 0, "native_only": 0}}},
        controlled_extras={},
        independent_timings={"total_wall_seconds": 1000.0},
        controlled_timings={"total_wall_seconds": 950.0},
    )
    md = render_markdown_summary(unified)
    assert "0.07016" in md
    assert "2e-05" in md
    assert "3C129_pband_plotants.png" in md
    assert "#2838" in md


def test_sim_alma_ppdisk_synthetic_smoke(tmp_path: Path) -> None:
    pytest.importorskip("casars")
    pytest.importorskip("matplotlib")
    fits = pytest.importorskip("astropy.io.fits")
    import numpy as np

    tutorial = REPO_ROOT / "tutorials" / "sim_alma_ppdisk.py"
    if not tutorial.is_file():
        pytest.skip("sim_alma_ppdisk.py not created yet")

    model = tmp_path / "ppdisk672_GHz_50pc.fits"
    header = fits.Header()
    header.update(
        CTYPE1="RA---SIN",
        CTYPE2="DEC--SIN",
        CTYPE3="STOKES",
        CTYPE4="FREQ",
        CUNIT1="deg",
        CUNIT2="deg",
        CUNIT4="Hz",
        CRPIX1=17.0,
        CRPIX2=17.0,
        CRPIX3=1.0,
        CRPIX4=1.0,
        CRVAL1=270.0001291667,
        CRVAL2=-22.9998888889,
        CRVAL3=1.0,
        CRVAL4=672e9,
        CDELT1=-0.02 / 3600,
        CDELT2=0.02 / 3600,
        CDELT3=1.0,
        CDELT4=8e9,
        RADESYS="FK5",
        EQUINOX=2000.0,
        SPECSYS="LSRK",
        BUNIT="Jy/pixel",
    )
    pixels = np.zeros((1, 1, 32, 32), dtype=np.float32)
    pixels[0, 0, 16, 16] = 0.1
    fits.writeto(model, pixels, header)

    config = tmp_path / "alma.out20.cfg"
    offsets = [(0, 0), (70, -15), (100, 35), (-10, 70), (50, 85), (40, 25), (-40, -45), (130, 105)]
    config.write_text(
        "# observatory=ALMA\n# coordsys=XYZ\n"
        + "".join(
            f"{2225021.1636 + dx} {-5440082.36994 + dy} -2481681.15054 12 A{i:02d}\n"
            for i, (dx, dy) in enumerate(offsets)
        ),
        encoding="utf-8",
    )

    env = os.environ.copy()
    env["CASA_RS_TUTORIAL_ENGINE"] = "native"
    env["CASA_RS_TUTORIAL_WORK_DIR"] = str(tmp_path)
    env["CASA_RS_TUTORIAL_ANTENNALIST"] = str(config)
    env["MPLBACKEND"] = "Agg"

    subprocess.run([sys.executable, str(tutorial)], cwd=tmp_path, env=env, check=True)
    for png in (
        "psim2.alma.out20.skymodel.png",
        "psim2.alma.out20.observe.png",
        "psim2.alma.out20.image.png",
        "psim2.alma.out20.analysis.png",
    ):
        path = tmp_path / "psim2" / png
        assert path.is_file() and path.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")


def test_m100_singledish_comparator_partitions_raw_ms_and_checks_weight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import types

    import compare_tranche4 as tranche4

    casa, native = tmp_path / "casa", tmp_path / "native"
    obs = {"uid___A002_X85c183_X36f.ms": {"nfields": 2, "numrecords": 76161, "scan_1": {}}}
    imstat = {"M100_TP_CO_cube.spw3.image.image": {"max": [8.38], "min": [-0.88], "flux": [2784.0], "rms": [1.29]}}
    for root in (casa, native):
        root.mkdir()
        (root / "summary.json").write_text(json.dumps({"listobs": obs, "imstat": imstat}), encoding="utf-8")
        (root / f"{tranche4.TP_ASDMS[0]}.ms").mkdir()
        (root / f"{tranche4.TP_ASDMS[0]}.ms.tsys").mkdir()
        for uid in tranche4.TP_ASDMS:
            (root / f"{uid}.ms.bl").mkdir()
            (root / f"{uid}.ms.nlc").mkdir()
            (root / f"{uid}.ms.jy").mkdir()
        for im in (
            "M100_TP_CO_cube.spw3.image.image",
            "M100_TP_CO_cube.spw3.image.weight",
            "M100_TP_CO_cube.spw3.image.bl",
            "M100_TP_CO_cube.spw3.image.integ",
        ):
            (root / im).mkdir()

    ms_calls: dict[str, bool] = {}
    img_calls: list[str] = []

    def fake_ms(c_ms, n_ms, casatools, np, *, columns, nrms_limit=1e-3, align_by_key=False):
        del n_ms, casatools, np, columns, nrms_limit
        ms_calls[c_ms.name] = align_by_key
        return {"passed": True}

    def fake_cal(c_cal, n_cal, casatools, np, *, nrms_limit=1e-3):
        del c_cal, n_cal, casatools, np, nrms_limit
        return {"passed": True}

    def fake_img(c_im, n_im, casatools, np, *, nrms_limit=1e-3):
        del n_im, casatools, np, nrms_limit
        img_calls.append(c_im.name)
        return {"passed": True, "nrms": 1.5e-5, "mask_mismatch": 0}

    fake_casatools = types.SimpleNamespace(version_string=lambda: "6.7.6-14")
    monkeypatch.setitem(sys.modules, "casatools", fake_casatools)
    monkeypatch.setattr(tranche4, "compare_deterministic_ms", fake_ms)
    monkeypatch.setattr(tranche4, "compare_caltable", fake_cal)
    monkeypatch.setattr(tranche4, "compare_sim_deterministic_image", fake_img)
    monkeypatch.setattr(tranche4, "_compare_plots", lambda *a, **kw: {"vis.png": {"passed": True}})

    result = tranche4.compare_alma_m100_band3_singledish(casa, native)
    assert result["passed"] is True
    assert ms_calls[f"{tranche4.TP_ASDMS[0]}.ms"] is True
    assert all(ms_calls[f"{uid}.ms.bl"] is False for uid in tranche4.TP_ASDMS)
    assert img_calls == [
        "M100_TP_CO_cube.spw3.image.image",
        "M100_TP_CO_cube.spw3.image.weight",
        "M100_TP_CO_cube.spw3.image.bl",
        "M100_TP_CO_cube.spw3.image.integ",
    ]
    assert len(result["caltables"]) == 19

    for missing in ({}, {"imstat": {"M100_TP_CO_cube.spw3.image.image": {}}}):
        (casa / "summary.json").write_text(json.dumps({"listobs": obs, **missing}))
        result = tranche4.compare_alma_m100_band3_singledish(casa, native)
        assert not result["passed"]
        assert not result["imstat"]["M100_TP_CO_cube.spw3.image.image"]["passed"]

    (native / "summary.json").write_text(json.dumps({"listobs": obs}))
    (casa / "summary.json").write_text(json.dumps({"listobs": obs}))
    assert not tranche4.compare_alma_m100_band3_singledish(casa, native)["passed"]


def test_migrated_ppdisk_coordinate_and_utc_helpers() -> None:
    import numpy as np

    expected = {
        "reference": [2.1, -0.4, 1.0, 672e9],
        "increment": [-1e-8, 1e-8, 1.0, 32e9],
        "reference_pixel": [96.0, 96.0, 0.0, 0.0],
        "frames": {"direction": ["J2000"], "spectral": ["LSRK"]},
        "projection": {"type": "SIN", "parameters": [0.0, 0.0]},
    }
    compare_coordinates(expected, expected)
    bad = {**expected, "reference": [2.2, -0.4, 1.0, 672e9]}
    with pytest.raises(AssertionError):
        compare_coordinates(bad, expected)

    compare_metadata({"major": {"unit": "arcsec", "value": 0.5}}, {"major": {"unit": "arcsec", "value": 0.5001}})
    with pytest.raises(AssertionError):
        compare_metadata({"major": {"unit": "deg", "value": 0.5}}, {"major": {"unit": "arcsec", "value": 0.5}})

    times = np.array([4895221214.486427, 4895221224.486427], dtype=np.float64)
    utc = {"MEASINFO": {"type": "epoch", "Ref": "UTC"}, "QuantumUnits": ["s"]}
    assert compare_utc_seconds(np.nextafter(times, -np.inf), times, utc, utc) == np.spacing(times[0])
    with pytest.raises(AssertionError):
        compare_utc_seconds(times - 35.0, times, utc, utc)


def test_first_look_imhead_requires_an_image_summary() -> None:
    casa_head = {
        "shape": [250, 250, 1, 1],
        "unit": "Jy/beam",
        "defaultmask": "mask0",
        "masks": ["mask0"],
        "restoringbeam": {
            "major": {"unit": "arcsec", "value": 0.609236},
            "minor": {"unit": "arcsec", "value": 0.452453},
            "positionangle": {"unit": "deg", "value": -51.5786},
        },
        "axisnames": ["Right Ascension", "Declination", "Stokes", "Frequency"],
        "axisunits": ["rad", "rad", "", "Hz"],
        "refpix": [125.0, 125.0, 0.0, 0.0],
        "refval": [2.8879, -0.6057, 1.0, 3.72637e11],
        "incr": [-4.848e-7, 4.848e-7, 1.0, 2.34445e8],
    }
    assert compare_imhead_summary(casa_head, dict(casa_head))["passed"]
    assert not compare_imhead_summary({}, {})["passed"]
    assert not compare_imhead_summary({"shape": [2]}, {"shape": [2]})["passed"]
    shifted_beam = {
        **casa_head,
        "restoringbeam": {**casa_head["restoringbeam"], "major": {"unit": "arcsec", "value": 0.61}},
    }
    assert not compare_imhead_summary(casa_head, shifted_beam)["passed"]
    shifted_freq = {**casa_head, "refval": [2.8879, -0.6057, 1.0, 3.72637e11 + 5.0]}
    assert compare_imhead_summary(casa_head, shifted_freq)["passed"]
    shifted_freq_too_far = {**casa_head, "refval": [2.8879, -0.6057, 1.0, 3.72637e11 + 50.0]}
    assert not compare_imhead_summary(casa_head, shifted_freq_too_far)["passed"]


def test_first_look_imstat_checks_each_reported_value() -> None:
    stat = {"npts": [62500.0], "max": [0.619], "rms": [0.017], "flux": [2.0], "maxpos": [125, 126, 0, 0], "minpos": [1, 2, 0, 0]}
    assert compare_imstat_summary(stat, dict(stat))["passed"]
    assert not compare_imstat_summary(stat, {**stat, "maxpos": [124, 126, 0, 0]})["passed"]
    assert not compare_imstat_summary({}, {})["passed"]
    assert not compare_imstat_summary(stat, {})["passed"]
    for key in ("flux", "minpos"):
        incomplete = {k: v for k, v in stat.items() if k != key}
        check = compare_imstat_summary(stat, incomplete)
        assert not check["passed"] and key in check["diffs"]
    assert not compare_imstat_summary({"rms": [1, 2]}, {"rms": [1, 3]})["passed"]
    assert not compare_imstat_summary({"rms": []}, {"rms": []})["passed"]
    assert not compare_imstat_summary({"rms": [1]}, {"rms": [1, 1]})["passed"]
    assert not compare_imstat_summary({"rms": [1]}, {"rms": None})["passed"]
    assert not compare_imstat_summary({"rms": [float("inf")]}, {"rms": [float("inf")]})["passed"]


def test_first_look_fits_headers_preserve_units_and_require_selected_cards(tmp_path: Path) -> None:
    import struct

    def write_fits(path: Path, *, bunit: str) -> None:
        cards = [
            "SIMPLE  =                    T",
            "BITPIX  =                  -32",
            "NAXIS   =                    2",
            "NAXIS1  =                    2",
            "NAXIS2  =                    2",
            "ENDTIME = '12:00:00'",
            f"BUNIT   = '{bunit}' / units",
            "CTYPE1  = 'RA---SIN'",
            "CTYPE2  = 'DEC--SIN'",
            "END",
        ]
        header = "".join(card.ljust(80) for card in cards).encode("ascii")
        header += b" " * ((-len(header)) % 2880)
        payload = struct.pack(">4f", 1.0, 2.0, 3.0, 4.0)
        payload += b"\0" * ((-len(payload)) % 2880)
        path.write_bytes(header + payload)

    casa_fits, native_fits, wrong_fits = tmp_path / "c.fits", tmp_path / "n.fits", tmp_path / "bad.fits"
    write_fits(casa_fits, bunit="Jy/beam")
    write_fits(native_fits, bunit="Jy/beam")
    write_fits(wrong_fits, bunit="Jy/pixel")
    assert read_fits_primary_header(casa_fits)["BUNIT"] == "Jy/beam"
    assert read_fits_primary_header(casa_fits)["CTYPE1"] == "RA---SIN"
    assert compare_fits_headers(casa_fits, native_fits)["passed"]
    assert not compare_fits_headers(casa_fits, wrong_fits)["passed"]
    assert not compare_fits_headers(casa_fits, native_fits, fields=("CRVAL1",))["passed"]


def test_casa_reference_root_reuses_oracle_read_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import run_tutorial_parity as runner

    entry = {"id": "demo_guide", "phase": "1.0", "script": "unused", "datasets": []}
    ref_root = tmp_path / "verified-oracles"
    ref_casa = ref_root / "demo_guide" / "casa"
    ref_casa.mkdir(parents=True)
    marker = ref_casa / "sentinel.txt"
    marker.write_text("do-not-overwrite", encoding="utf-8")
    (ref_root / "demo_guide" / "casa.log").write_text(
        "$ casa script.py (engine=casa, rc=0, elapsed=42.500s)\n", encoding="utf-8",
    )

    work_root = tmp_path / "fresh-work"
    data_root = tmp_path / "data"
    engines_invoked: list[str] = []
    compare_invocations: list[list[str]] = []

    def fake_engine(script, engine, interpreter, work_dir, data_dir, log_path, **kwargs):
        engines_invoked.append(engine)
        log_path.write_text(f"$ native script.py (engine={engine}, rc=0, elapsed=10.250s) pair={kwargs['pair_id']}\n")
        return 0, 10.25

    def fake_compare(cmd, **kwargs):
        compare_invocations.append(list(cmd))
        out_idx = cmd.index("--out") + 1
        Path(cmd[out_idx]).write_text(json.dumps(PASSING_COMPARISON), encoding="utf-8")
        return subprocess.CompletedProcess(cmd, 0, "{}", "")

    monkeypatch.setattr(runner, "_run_engine", fake_engine)
    monkeypatch.setattr(subprocess, "run", fake_compare)

    def reuse(work=work_root, guide=entry):
        return runner.run_tutorial(
            guide, data_root=data_root, work_root=work, casa_python=Path("casa"),
            native_python=Path("native"), measures_path=tmp_path, allow_download=False,
            timeout=60, casa_reference_root=ref_root,
        )

    with pytest.raises(ValueError, match="separate"):
        reuse(work=ref_root)

    result = reuse()
    assert engines_invoked == ["native"]
    assert result["passed"]
    assert result["casa_seconds"] == 42.5
    assert result["native_seconds"] == 10.25
    assert result["timing_source"] == "reference"
    assert (work_root / "demo_guide/casa.log").read_bytes() == (ref_root / "demo_guide/casa.log").read_bytes()
    assert marker.read_text(encoding="utf-8") == "do-not-overwrite"
    assert not (work_root / "demo_guide" / "casa").exists()
    assert len(compare_invocations) == 1
    casa_dir_idx = compare_invocations[0].index("--casa-dir") + 1
    assert Path(compare_invocations[0][casa_dir_idx]) == ref_casa.resolve()

    archive_log = ref_root / "demo_guide/casa.log"
    archive_log.unlink()
    untimed = reuse()
    assert untimed["passed"] and untimed["casa_seconds"] == 0
    assert untimed["timing_source"] == "reference"

    # Text from an old subprocess cannot stand in for the missing runner header.
    archive_log.write_text("truncated\n(engine=casa, rc=0, elapsed=42.500s)\n")
    invalid = reuse()
    assert not invalid["passed"] and invalid["casa_rc"] == -1
    assert len(compare_invocations) == 2

    missing = reuse(guide={**entry, "id": "missing_guide"})
    assert not missing["passed"]
    assert "Missing verified CASA reference directory" in missing["comparison"]["error"]


def test_vla_3c391_control_script_validates_hash_and_uses_shared_helpers(tmp_path: Path) -> None:
    from compare_products import _load_module

    vla = _load_module("vla_3c391_tutorial", REPO_ROOT / "tools" / "casa-compat" / "vla_3c391_tutorial.py")
    bad_script = tmp_path / "wrong.py"
    bad_script.write_text("print('not the pinned 3c391 script')\n", encoding="utf-8")
    with pytest.raises(ValueError, match="pinned download"):
        vla.replay("native", bad_script)

    rep = product_report(lambda: {"passed": True, "nrms": float("nan")})
    assert not rep["passed"] and rep["error"] == "NRMS is nonfinite"
    err_rep = product_report(lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    assert err_rep == {"passed": False, "error": "boom"}


def test_validate_tutorial_file_rejects_local_file_urls(tmp_path: Path) -> None:
    import run_tutorial_parity as runner

    sample = tmp_path / "sample.py"
    sample.write_text(
        "# ---\n# jupyter:\n#   jupytext:\n#     formats: py:percent\n"
        "#     text_representation:\n#       format_name: percent\n# ---\n"
        "# SPDX-License-Identifier: LGPL-3.0-or-later\n"
        "# %% [markdown]\n"
        "# Source https://casaguides.nrao.edu/index.php?oldid=999\n"
        "# Bad link: [doc](file:///Users/example/doc.md)\n"
        + "# " + " ".join(["word"] * 110) + "\n"
        "# %% [markdown]\n# Section 2\n# %%\nx = 1\n",
        encoding="utf-8",
    )
    errors = runner.validate_tutorial_file(sample, {"guide_oldid": 999}, require_jupytext=False)
    assert any("file://" in err for err in errors)


if __name__ == "__main__":
    unittest.main()
