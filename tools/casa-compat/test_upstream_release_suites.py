# SPDX-License-Identifier: LGPL-3.0-or-later
"""Unit tests for the unified upstream CASA release suite runner and shims."""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

COMPAT_TOOLS_DIR = Path(__file__).resolve().parent
REPO_ROOT = COMPAT_TOOLS_DIR.parents[1]
if str(COMPAT_TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(COMPAT_TOOLS_DIR))

import dump_casa_task_inventory as installed_inventory
import run_upstream_release_suites as release_runner
import upstream_casa_suite


def test_stage_mms_preserves_shared_subtables_inside_the_copy(tmp_path: Path) -> None:
    # The suite directory can itself contain a link into casatestdata.
    source = tmp_path / "observations"
    master = source / "SUBMSS/b.ms/FIELD"
    master.mkdir(parents=True)
    (master / "table.dat").write_text("J2000")
    (master / "table.lock").write_bytes(b"lock")
    (source / "FIELD").symlink_to("SUBMSS/b.ms/FIELD")
    (source / "SUBMSS/a.ms").mkdir()
    (source / "SUBMSS/a.ms/FIELD").symlink_to("../b.ms/FIELD")
    independent = source / "SUBMSS/c.ms/FIELD"
    independent.mkdir(parents=True)
    (independent / "table.dat").write_text("J2000")
    group = tmp_path / "unittest/task"
    group.mkdir(parents=True)
    (group / "input.mms").symlink_to(source)

    staged = tmp_path / "stage/input.mms"
    upstream_casa_suite.copy_fixture(group, staged.parent)
    copied = staged / "SUBMSS/b.ms/FIELD"
    assert not staged.is_symlink()
    assert not copied.is_symlink()
    assert not copied.samefile(master)
    assert (copied / "table.lock").read_bytes() == b"lock"
    for alias in (staged / "FIELD", staged / "SUBMSS/a.ms/FIELD"):
        assert alias.samefile(copied)
        assert not alias.readlink().is_absolute()
    (staged / "FIELD/table.dat").write_text("SATURN")
    assert (copied / "table.dat").read_text() == "SATURN"
    assert (staged / "SUBMSS/c.ms/FIELD/table.dat").read_text() == "J2000"
    assert (master / "table.dat").read_text() == "J2000"


def test_stage_mms_detects_aliases_even_when_mount_hides_links(tmp_path: Path, monkeypatch) -> None:
    source = tmp_path / "input.mms"
    master = source / "SUBMSS/first.ms/FIELD"
    master.mkdir(parents=True)
    (master / "table.dat").write_text("J2000")
    (source / "FIELD").symlink_to(master)
    # Model a network mount that presents the link as a normal directory.
    monkeypatch.setattr(Path, "is_symlink", lambda self: False)
    staged = tmp_path / "stage.mms"
    upstream_casa_suite.copy_fixture(source, staged)
    assert (staged / "FIELD").samefile(staged / "SUBMSS/first.ms/FIELD")
    assert not (staged / "FIELD").samefile(master)


def test_shell_sensitive_report_path_keeps_fixture_commands_safe(tmp_path, monkeypatch):
    # Some upstream tests pass paths from ctsys.resolve directly to os.system.
    output = tmp_path / "external (disk)" / "reports"
    output.mkdir(parents=True)
    data = tmp_path / "data"
    (data / "unittest/fixplanets").mkdir(parents=True)
    (data / "unittest/fixplanets/titan.eml").write_text("sample")
    suite = next(s.path for s in release_runner.discover_suites() if s.name == "fixplanets")
    scratch = []

    def capture(command, *, cwd, env, stdout, **kwargs):
        fixtures = Path(env["CASARS_UPSTREAM_TEST_DATA"]).resolve()
        assert not fixtures.is_relative_to(output)
        assert cwd.parent == fixtures.parent
        assert (fixtures / "unittest/fixplanets/titan.eml").read_text() == "sample"
        assert Path(stdout.name).parent == output
        assert Path(command[command.index("--junitxml") + 1]).parent == output
        scratch.append(fixtures.parent)
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(upstream_casa_suite.subprocess, "run", capture)
    assert upstream_casa_suite.run_suite(suite, data, "casa", output, None, None, []) == 0
    assert len(scratch) == 1 and not scratch[0].exists()


def test_discovery_covers_all_implemented_tasks_and_upstream_tools() -> None:
    inv = json.loads(
        (REPO_ROOT / "resources/casa-compat/casa-6.7.6.14/inventory.json").read_text(
            encoding="utf-8"
        )
    )
    impl_tasks = set(inv["tasks"])
    scope = release_runner.load_scope()
    suites = release_runner.discover_suites(scope)
    task_suites = {s.task_or_tool for s in suites if s.script_kind == "task"}
    tool_suites = {s.task_or_tool for s in suites if s.script_kind == "tool"}

    separately_qualified = set(scope["separate_harnesses"])
    no_upstream = set(scope["no_upstream_module"])
    expected_tasks = impl_tasks - separately_qualified - no_upstream
    assert expected_tasks <= task_suites, (
        f"Missing upstream task suites: {sorted(expected_tasks - task_suites)}"
    )

    expected_tools = {
        "agentflagger",
        "calanalysis",
        "calibrater",
        "componentlist",
        "coordsys",
        "image",
        "measures",
        "ms",
        "msmetadata",
        "quanta",
        "simulator",
        "table",
    }
    assert expected_tools <= tool_suites, (
        f"Missing upstream tool suites: {sorted(expected_tools - tool_suites)}"
    )


def test_scope_and_fixture_maps_reference_known_suites() -> None:
    scope = release_runner.load_scope()
    suites = release_runner.discover_suites(scope)
    names = {s.name for s in suites}

    assert set(scope["suite_filters"]) <= names
    assert set(upstream_casa_suite.IMAGE_TOOL_FIXTURES) <= names
    assert set(upstream_casa_suite.CALIBRATION_FIXTURE_GROUPS) <= names
    assert set(upstream_casa_suite.REFERENCE_DATA_SUITES) <= names
    plot_imaging_dir = (
        REPO_ROOT
        / "resources/casa-compat/upstream-plot-imaging-tests"
        / f"casa-{scope['casa_version']}"
    )
    plot_imaging_names = {
        upstream_casa_suite.resolve_suite_target(path)[1]
        for path in plot_imaging_dir.glob("test_*.py")
    }
    assert set(upstream_casa_suite.SUITE_TARGETS) <= (names | plot_imaging_names)


def test_junit_xml_parse_and_summary_markdown(tmp_path: Path) -> None:
    xml_path = tmp_path / "quanta-casa-rs.xml"
    xml_path.write_text(
        '<testsuites><testsuite tests="2" failures="0" errors="0" skipped="1" time="0.42">'
        '<testcase classname="Unit" name="a"/><testcase classname="Unit" name="b">'
        '<skipped/></testcase></testsuite></testsuites>',
        encoding="utf-8",
    )
    stats = release_runner.parse_junit_xml(xml_path)
    assert stats == {
        "tests": 2, "failures": 0, "errors": 0, "skipped": 1, "time": 0.42,
        "cases": {"Unit::a": "passed", "Unit::b": "skipped"}, "case_problems": [],
    }

    md = release_runner.render_summary_markdown(
        {
            "casa_version": "6.7.6.14",
            "implementation": "casa-rs",
            "no_casa": True,
            "totals": {
                "suites_run": 1,
                "suites_passed": 1,
                "suites_failed": 0,
                "tests": 12,
                "skipped": 1,
                "failures": 0,
                "errors": 0,
                "time": 0.42,
            },
            "results": [
                {
                    "family": "binding",
                    "suite": "quanta",
                    "implementation": "casa-rs",
                    "exit_code": 0,
                    "tests": 12,
                    "skipped": 1,
                    "failures": 0,
                    "errors": 0,
                    "time": 0.42,
                    "filter": None,
                }
            ],
        }
    )
    assert "(`--no-casa`)" in md
    assert "| binding | quanta | casa-rs | 0 | 12 | 1 | 0 | 0 | 0.42 | - |" in md


def test_list_cli_exits_zero(capsys) -> None:
    rc = release_runner.main(["--list"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "deconvolve (task)" in out
    assert "quanta (tool)" in out
    assert "Total:" in out


def test_imbaseline_uses_the_suite_import_in_both_modes(tmp_path, monkeypatch) -> None:
    def oracle():
        return "private"

    def wrapper():
        return "public"

    def native():
        return "native"

    private = SimpleNamespace(imbaseline=oracle)
    log = SimpleNamespace(setlogfile=lambda _: True, logfile=lambda: tmp_path / "casapy.log")
    tasks = SimpleNamespace(
        imbaseline=wrapper, casalog=log, version_string=lambda: upstream_casa_suite.CASA_VERSION
    )
    tools = SimpleNamespace(ctsys=SimpleNamespace(setpath=lambda _: None, getpath=list))
    monkeypatch.setitem(sys.modules, "casaconfig", SimpleNamespace(config=SimpleNamespace()))
    monkeypatch.setitem(sys.modules, "casatools", tools)
    monkeypatch.setitem(sys.modules, "casatasks", tasks)
    monkeypatch.setitem(sys.modules, "casatasks.private", SimpleNamespace(task_imbaseline=private))
    monkeypatch.setitem(
        sys.modules, "casars", SimpleNamespace(tasks=SimpleNamespace(imbaseline=native))
    )
    monkeypatch.setattr(upstream_casa_suite, "_flush_fixture_writes", lambda: None)
    monkeypatch.setenv("CASARS_UPSTREAM_TEST_TASK", "imbaseline")
    monkeypatch.setenv("CASARS_UPSTREAM_TEST_DATA", str(tmp_path))
    for key in ("NO_CASA", "TEST_TOOL", "TEST_TIMINGS"):
        monkeypatch.delenv("CASARS_UPSTREAM_" + key, raising=False)
    monkeypatch.setenv("CASARS_UPSTREAM_TEST_IMPLEMENTATION", "casa")
    upstream_casa_suite.pytest_configure()
    assert private.imbaseline is oracle and tasks.imbaseline is wrapper
    timings = tmp_path / "calls.jsonl"
    monkeypatch.setenv("CASARS_UPSTREAM_TEST_TIMINGS", str(timings))
    upstream_casa_suite.pytest_configure()
    assert private.imbaseline() == "private"
    assert tasks.imbaseline is wrapper
    monkeypatch.setenv("CASARS_UPSTREAM_TEST_IMPLEMENTATION", "casa-rs")
    upstream_casa_suite.pytest_configure()
    assert private.imbaseline is tasks.imbaseline
    assert private.imbaseline() == "native"
    assert [json.loads(row)["completed"] for row in timings.read_text().splitlines()] == [True, True]


def test_no_casa_shims_work_without_installed_casa(tmp_path: Path, monkeypatch) -> None:
    fake_casars = ModuleType("casars")
    fake_tools = ModuleType("casars.tools")
    fake_tasks = ModuleType("casars.tasks")
    fake_tools.quanta = lambda: "fake-quanta"
    fake_tasks.imhead = lambda **kw: kw
    fake_casars.tools = fake_tools
    fake_casars.tasks = fake_tasks

    saved = {k: sys.modules.get(k) for k in ("casars", "casaconfig", "casatools", "casatasks")}
    try:
        sys.modules["casars"] = fake_casars
        monkeypatch.chdir(tmp_path)
        casatasks_mod, casatools_mod, ctsys = upstream_casa_suite.install_no_casa_shims()
        assert casatasks_mod.version_string() == upstream_casa_suite.CASA_VERSION
        assert casatools_mod.quanta() == "fake-quanta"
        assert casatasks_mod.imhead(imagename="x")["imagename"] == "x"

        fixture_dir = tmp_path / "data" / "unittest" / "demo"
        fixture_dir.mkdir(parents=True)
        (fixture_dir / "sample.ms").write_text("ok", encoding="utf-8")
        ctsys.setpath([str(tmp_path / "data")])
        assert ctsys.resolve("unittest/demo/sample.ms") == str(fixture_dir / "sample.ms")

        log_path = tmp_path / "casa-shim.log"
        assert casatasks_mod.casalog.setlogfile(str(log_path)) is True
        casatasks_mod.casalog.post("hello from shim")
        assert "hello from shim" in log_path.read_text(encoding="utf-8")

        victim = tmp_path / "tmp_table"
        victim.mkdir()
        (victim / "f").write_text("1", encoding="utf-8")
        casatasks_mod.rmtables([str(victim)])
        assert not victim.exists()
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v


def test_standalone_imaging_suites(capsys) -> None:
    assert release_runner.main(["--list", "--family", "imaging"]) == 0
    assert "imaging (3)" in capsys.readouterr().out
    names = {spec.name for spec in release_runner.discover_suites()}
    assert "vpmanager" in names
    assert "tclean" not in names
    for name in ("sdintimaging", "synthesisutils"):
        assert name in names
        assert release_runner.main(["--list", "--suite", name]) == 0
        assert f"{name} (" in capsys.readouterr().out


def test_missing_stale_empty_and_all_skipped_results_fail(tmp_path, monkeypatch) -> None:
    path = tmp_path / "quanta-casa-rs.xml"
    args = ["--implementation", "casa-rs", "--suite", "quanta", "--out", str(tmp_path)]
    monkeypatch.delenv("CASA_RS_TESTDATA_ROOT", raising=False)
    path.write_text('<testsuite tests="1"/>')

    def run(*args, **kwargs):
        if result:
            path.write_text(result)
        return 0

    monkeypatch.setattr(upstream_casa_suite, "run_suite", run)
    for result in (
        "", "<partial", '<testsuite tests="0"/>', '<testsuite tests="1"/>',
        '<testsuite tests="1" skipped="1"><testcase name="a"><skipped/></testcase></testsuite>',
        '<testsuite tests="2"><testcase name="a"/><testcase name="a"/></testsuite>',
        '<testsuite tests="1"><testcase name="x"><failure/></testcase></testsuite>',
    ):
        assert release_runner.main(args) == 1
    result = '<testsuite tests="1"><testcase name="a"/></testsuite>'
    assert release_runner.main(args) == 0


def test_paired_runs_reconcile_ids_and_skips(tmp_path, monkeypatch) -> None:
    args = ["--implementation", "both", "--suite", "quanta", "--out", str(tmp_path)]
    monkeypatch.delenv("CASA_RS_TESTDATA_ROOT", raising=False)

    def run(suite, data, mode, output, *args, **kwargs):
        names = ("a", "b") if mode == "casa" else native
        (output / f"quanta-{mode}.xml").write_text(
            f'<testsuite tests="2" skipped="1"><testcase name="{names[0]}"/>'
            f'<testcase name="{names[1]}"><skipped/></testcase></testsuite>'
        )
        return 0

    monkeypatch.setattr(upstream_casa_suite, "run_suite", run)
    for native, discrepancy in (
        (("other", "b"), "Missing from casa-rs ::a"),
        (("b", "a"), "Different skip status for ::a"),
    ):
        assert release_runner.main(args) == 1
        assert discrepancy in (tmp_path / "summary.md").read_text()
    native = ("a", "b")
    assert release_runner.main(args) == 0


def test_release_copies_are_pinned_and_discoverable() -> None:
    resources = release_runner.COMPAT_RESOURCES
    paths = {spec.path for spec in release_runner.discover_suites(unfiltered=True)}
    paths.update(
        REPO_ROOT / row["test_file"]
        for row in release_runner.load_scope()["separate_harnesses"].values()
    )
    pinned = set()
    for line in (resources / "upstream-r11.sha256").read_text().splitlines():
        expected, name = line.split()
        path = REPO_ROOT / name
        data = path.read_bytes()
        assert hashlib.sha256(data).hexdigest() == expected, name
        assert b"CASARS_UPSTREAM_TEST_IMPLEMENTATION" not in data, name
        assert path in paths, name
        pinned.add(path)
    assert len(pinned) == 56


def test_readmes_match_pinned_casa_counts() -> None:
    inventory = json.loads(
        (REPO_ROOT / "resources/casa-compat/casa-6.7.6.14/inventory.json").read_text()
    )
    tasks = set(inventory["tasks"]) - {"plotms"}
    tools = set(inventory["tools"])
    assert len(tasks) + len(inventory["unimplemented_tasks"]) == 127
    assert len(tools) + len(inventory["unimplemented_tools"]) == 39
    for path in ("README.md", "frontends/casars-python/README.md"):
        text = " ".join((REPO_ROOT / path).read_text().split())
        assert f"{len(tasks)} of 127 `casatasks` and {len(tools)} of 39" in text
        assert "casars.tools.msuvbinner" in text


def test_public_counts_and_omissions_match_the_pinned_inventory() -> None:
    root = REPO_ROOT / "resources/casa-compat/casa-6.7.6.14"
    inv = json.loads((root / "inventory.json").read_text())
    omitted = json.loads((root / "unimplemented.json").read_text())
    for kind in ("tasks", "tools"):
        names = inv[kind] + inv["unimplemented_" + kind]
        assert len(names) == len(set(names))
        assert set(inv["unimplemented_" + kind]) == set(omitted[kind])
        for reason in omitted[kind].values():
            assert reason["category"] in omitted["categories"]
            assert reason["reason"].strip()
    assert "msuvbinner" not in inv["tools"] + inv["unimplemented_tools"]
    assert {"calibrate", "msconvert", "msexplore"}.isdisjoint(inv["tasks"])
    assert "plotms" in inv["tasks"]
    assert sorted(name for name, _ in installed_inventory.TASKS) == sorted(inv["tasks"])
    counts = (len(inv["tasks"]) - 1, len(inv["tools"]))
    assert (counts[0] + len(omitted["tasks"]), counts[1] + len(omitted["tools"])) == (127, 39)
    for path in ("README.md", "frontends/casars-python/README.md"):
        text = " ".join((REPO_ROOT / path).read_text().split())
        assert f"{counts[0]} of 127 `casatasks` and {counts[1]} of 39 top-level" in text
        assert "`casars.tools.msuvbinner` submodule" in text
