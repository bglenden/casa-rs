#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Run pinned upstream CASA suites against the original or native Python entry points."""

import argparse
from contextlib import nullcontext, redirect_stderr
from functools import wraps
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
from time import perf_counter_ns
from types import ModuleType, SimpleNamespace

CASA_VERSION = "6.7.6.14"
IMAGE_TOOL_FIXTURES = {
    "coordsys": "coordsys",
    "image": "image",
    "image_collapse": "ia_collapse",
    "image_deviation": "ia_deviation",
    "image_fitprofile": "ia_fitprofile",
    "image_pbcor": "ia_pbcor",
    "image_pv": "ia_pv",
    "image_rebin": None,
    "image_regrid": "ia_regrid",
    "image_statistics": "ia_statistics",
    "image_subimage": None,
    "image_transpose": "ia_transpose",
}
CALIBRATION_FIXTURE_GROUPS = {
    "getjyperkalma": "gencal",
    "predictcomp": None,
    "sdatmcor": None,
}
REFERENCE_DATA_SUITES = {
    "concat",
    "cvel2",
    "measures",
    "msuvbinflag",
    "phaseshift",
    "predictcomp",
    "sdintimaging",
    "sdatmcor",
    "simanalyze",
}
SUITE_TARGETS = {
    "ms": ("ms", "mstool"),
    "ms_createmultims": ("ms", "mstool"),
    "ms_statwt": ("ms", "statwt"),
    "calibrater": ("calibrater,table", "calibrater"),
    "regionmanager": ("regionmanager,imagemetadata", "rgtool"),
    "specsmooth": ("specsmooth", None),
    "getantposalma": ("getantposalma", None),
    "getcalmodvla": ("getcalmodvla", None),
    "importasdm_mms": ("importasdm", "importasdm"),
    "mstransform_mms": ("mstransform", "mstransform"),
    "componentlist": ("componentlist", None),
    "measures": ("measures", None),
    "quanta": ("quanta", None),
    "simulator": ("simulator", "simulator"),
    "cvel2": ("cvel2", "cvel"),
    "msuvbinflag": ("msuvbinflag", None),
    "msuvbinner": ("msuvbinner", "msuvbinner"),
    "sdtimeaverage": ("sdtimeaverage", "sdtimeaverage"),
    "sdpolaverage": ("sdpolaverage", "sdpolaverage"),
    "sdfixscan": ("sdfixscan", "sdfixscan"),
    "vpmanager": ("vpmanager", None),
}
_fixture_errors = []


class _ShimCtsys:
    """Minimal pure-Python `casatools.ctsys` stand-in for `--no-casa` runs."""

    def __init__(self):
        self._paths = []

    def getpath(self):
        return list(self._paths)

    def setpath(self, paths):
        self._paths = [str(p) for p in paths]

    def resolve(self, rel_path):
        rel = str(rel_path)
        search = list(self._paths)
        measures_env = os.environ.get("CASA_RS_MEASURESPATH")
        if measures_env:
            search.append(measures_env)
        default_data = Path.home() / ".casa" / "data"
        try:
            if default_data.is_dir():
                search.append(str(default_data))
        except OSError:
            pass
        for root in search:
            candidate = Path(root) / rel
            try:
                if candidate.exists():
                    return str(candidate)
            except OSError:
                continue
        if self._paths:
            return str(Path(self._paths[0]) / rel)
        return rel


class _ShimCasalog:
    """Minimal `casatasks.casalog` stand-in writing to the active logfile."""

    def __init__(self):
        self._logfile = str(Path.cwd() / "casapy.log")
        self._origin = ""

    def logfile(self):
        return self._logfile

    def setlogfile(self, path):
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.touch(exist_ok=True)
        self._logfile = str(target)
        return True

    def origin(self, value=""):
        self._origin = str(value)

    def filter(self, _level="INFO"):
        return True

    def showconsole(self, _enabled=False):
        return None

    def post(self, message, priority="INFO", origin=""):
        src = origin or self._origin
        with Path(self._logfile).open("a", encoding="utf-8") as handle:
            handle.write(f"{priority}\t{src}\t{message}\n")


def _shim_rmtables(paths):
    items = [paths] if isinstance(paths, (str, Path)) else list(paths or [])
    for item in items:
        target = Path(item)
        if target.is_dir():
            shutil.rmtree(target)
        elif target.exists() or target.is_symlink():
            target.unlink()


def install_no_casa_shims():
    """Register lightweight `casaconfig`/`casatools`/`casatasks` shims backed by `casars`."""
    from casars import tasks as rs_tasks
    from casars import tools as rs_tools

    casaconfig_mod = ModuleType("casaconfig")
    casaconfig_mod.config = SimpleNamespace(data_auto_update=False, measures_auto_update=False)

    casatools_mod = ModuleType("casatools")
    casatools_mod.ctsys = _ShimCtsys()
    casatools_mod.__casac__ = ModuleType("casatools.__casac__")

    def _tools_getattr(name):
        if hasattr(rs_tools, name):
            return getattr(rs_tools, name)
        raise AttributeError(f"casars.tools has no tool '{name}' in --no-casa mode")

    casatools_mod.__getattr__ = _tools_getattr

    casatasks_mod = ModuleType("casatasks")
    casatasks_mod.casalog = _ShimCasalog()
    casatasks_mod.rmtables = _shim_rmtables
    casatasks_mod.version_string = lambda: CASA_VERSION

    def _tasks_getattr(name):
        if hasattr(rs_tasks, name):
            return getattr(rs_tasks, name)
        raise AttributeError(f"casars.tasks has no task '{name}' in --no-casa mode")

    casatasks_mod.__getattr__ = _tasks_getattr

    sys.modules["casaconfig"] = casaconfig_mod
    sys.modules["casatools"] = casatools_mod
    sys.modules["casatasks"] = casatasks_mod
    return casatasks_mod, casatools_mod, casatools_mod.ctsys


def pytest_configure():
    no_casa = os.environ.get("CASARS_UPSTREAM_NO_CASA") == "1"
    if no_casa:
        casatasks, casatools, ctsys = install_no_casa_shims()
    else:
        # Use the already installed measures and our staged test data.
        from casaconfig import config
        config.data_auto_update = False
        config.measures_auto_update = False

        import casatasks
        import casatools
        from casatools import ctsys

    if casatasks.version_string() != CASA_VERSION:
        raise RuntimeError(f"the upstream suite requires CASA {CASA_VERSION}")
    fixture_paths = [os.environ["CASARS_UPSTREAM_TEST_DATA"]]
    if reference_root := os.environ.get("CASARS_UPSTREAM_REFERENCE_DATA"):
        fixture_paths.append(reference_root)
    ctsys.setpath([*fixture_paths, *ctsys.getpath()])
    if not casatasks.casalog.setlogfile(str(Path.cwd() / "casapy.log")):
        raise RuntimeError("could not open the upstream suite log")

    if os.environ.get("CASARS_UPSTREAM_EAGER_ASDM_FIXTURES") == "1" and not no_casa:
        casatasks.importasdm = _eager_asdm_fixture(casatasks.importasdm)

    task = os.environ["CASARS_UPSTREAM_TEST_TASK"]
    implementation = os.environ["CASARS_UPSTREAM_TEST_IMPLEMENTATION"]
    if tool := os.environ.get("CASARS_UPSTREAM_TEST_TOOL"):
        if task == "image":
            # The general suite calls maketestimage() with the CASA demo FITS.
            sample = Path("demo/Images/imagetestimage.fits")
            resolved = Path(ctsys.resolve(sample.as_posix()))
            if resolved.exists():
                copy_fixture(resolved, sample)
        if implementation == "casa-rs":
            from casars import tools
            for name in tool.split(","):
                setattr(casatools, name, getattr(tools, name))
        return
    # The pinned imbaseline suite imports the private implementation.
    # The public wrapper validates paths before the exception it tests.
    target = casatasks
    if task == "imbaseline":
        from casatasks.private import task_imbaseline
        target = task_imbaseline
    entry_point = getattr(target, task)
    if implementation == "casa-rs":
        from casars import tasks
        entry_point = getattr(tasks, task)
        if task == "clearcal" and not no_casa:
            # The stock suite keeps a table open while the task changes it.
            from casars import tools
            casatools.table = tools.table
    if timings := os.environ.get("CASARS_UPSTREAM_TEST_TIMINGS"):
        entry_point = _timed_task(entry_point, Path(timings))
    if implementation == "casa-rs":
        entry_point = _native_task(entry_point, casatasks.casalog, task, flush_casa=not no_casa)
    setattr(target, task, entry_point)
    if implementation == "casa-rs" and target is not casatasks:
        setattr(casatasks, task, entry_point)


def _eager_asdm_fixture(importasdm):
    @wraps(importasdm)
    def build(*args, **kwargs):
        kwargs["lazy"] = False
        return importasdm(*args, **kwargs)

    return build


def _timed_task(task, output):
    @wraps(task)
    def run(*args, **kwargs):
        started = perf_counter_ns()
        completed = False
        try:
            result = task(*args, **kwargs)
            completed = True
            return result
        finally:
            sample = {
                "test": os.environ.get("PYTEST_CURRENT_TEST"),
                "elapsed_ns": perf_counter_ns() - started,
                "completed": completed,
            }
            with output.open("a", encoding="utf-8") as log:
                print(json.dumps(sample), file=log)
    return run


def _native_task(task, casalog, name, *, flush_casa=True):
    @wraps(task)
    def run(*args, **kwargs):
        transport = nullcontext()
        if name == "gencal":
            from upstream_gencal_services import jyperk_transport
            transport = jyperk_transport(kwargs)
        if name in ("asdmsummary", "listhistory"):
            from casatasks.private.task_logging import end_log, except_log, start_log

            _flush_fixture_writes()
            state = start_log(name, [f"{k}={v!r}" for k, v in kwargs.items()])
            result = None
            try:
                log = Path(casalog.logfile()).open("a", encoding="utf-8")
                with log, redirect_stderr(log), transport:
                    result = task(*args, **kwargs)
            except Exception as exc:
                except_log(name, exc)
                raise
            finally:
                result = end_log(state, name, result)
            return result
        try:
            if flush_casa:
                _flush_fixture_writes()
            # Upstream log assertions read the file chosen by casalog.
            log = Path(casalog.logfile()).open("a", encoding="utf-8")
        except Exception as error:
            # Upstream expected-failure assertions may catch this exception.
            _fixture_errors.append(str(error))
            raise
        with log, redirect_stderr(log), transport:
            return task(*args, **kwargs)
    return run


def _flush_fixture_writes():
    """Publish pending writes held by upstream CASA tools to the task process."""
    from casatools import table

    workspace = Path.cwd()
    handle = table()
    for name in handle.showcache():
        if Path(name).resolve().is_relative_to(workspace):
            try:
                if not handle.open(name):
                    raise RuntimeError(f"could not open upstream fixture table {name}")
                handle.flush()
            finally:
                handle.done()


def pytest_sessionfinish(session):
    if _fixture_errors:
        for error in _fixture_errors:
            print(f"upstream CASA fixture failure: {error}", file=sys.stderr)
        session.exitstatus = 1


def resolve_suite_target(suite):
    script_kind, name = suite.stem.removeprefix("test_").split("_", 1)
    task = name.removesuffix("_mms")
    if script_kind == "tool" and name in IMAGE_TOOL_FIXTURES:
        return script_kind, name, task, "image,coordsys", IMAGE_TOOL_FIXTURES[name]
    tool, fixture_group = SUITE_TARGETS.get(
        name, (task, CALIBRATION_FIXTURE_GROUPS.get(name, task))
    )
    return script_kind, name, task, tool, fixture_group


def _fixture_groups(fixture_group):
    if fixture_group is None:
        return ()
    if isinstance(fixture_group, str):
        return (fixture_group,)
    return tuple(fixture_group)


def _scratch_parent(output):
    # Upstream tests such as fixplanets and imcontsub use unquoted shell
    # commands. ctsys.resolve follows links, including links to mounted volumes.
    for parent in (output.resolve(), Path(tempfile.gettempdir()).resolve()):
        if shlex.quote(str(parent)) == str(parent):
            return parent
    raise ValueError("Set --out or TMPDIR to a path without spaces or shell metacharacters")


def run_suite(suite, casatestdata, implementation, output, only, trial, fixtures,
              *, eager_asdm_fixtures=False, no_casa=False, widebandpbcor=False):
    if no_casa and implementation == "casa":
        raise ValueError("--no-casa cannot be combined with implementation='casa'")
    script_kind, name, task, tool, fixture_group = resolve_suite_target(suite)
    if widebandpbcor:
        if name != "tclean" or only:
            raise ValueError("widebandpbcor requires the two shared tclean cases")
        # CASA prepares the multi-term images in both runs. Substitute only
        # the task under test, keeping every upstream check unchanged.
        task = name = "widebandpbcor"
        only = "test_mosaic_mtmfs and (test_mtmfs_standard_onefield or test_mtmfs_standard_twofield)"
    groups = _fixture_groups(fixture_group)
    if casatestdata is None and (groups or name in REFERENCE_DATA_SUITES):
        raise ValueError(f"{name} requires --casatestdata")
    sources = []
    for group in groups:
        source = casatestdata / "unittest" / group
        if group != "exportfits" and not source.is_dir():
            raise FileNotFoundError(f"missing upstream fixtures: {source}")
        sources.append(source)
    with tempfile.TemporaryDirectory(
        dir=_scratch_parent(output), prefix=f"{name}-{implementation}-"
    ) as directory:
        scratch = Path(directory)
        staged = scratch / "fixtures"
        staged.mkdir()
        for source in sources:
            target = staged / "unittest" / source.name
            if fixtures:
                for fixture in fixtures:
                    copy_fixture(source / fixture, target / fixture)
            elif source.is_dir():
                copy_fixture(source, target)

        work = scratch / "work"
        work.mkdir()
        env = {
            **os.environ,
            "CASARS_UPSTREAM_TEST_DATA": str(staged),
            "CASARS_UPSTREAM_TEST_TASK": task,
            "CASARS_UPSTREAM_TEST_IMPLEMENTATION": implementation,
            # The copied immath, imregrid and impv tests use the image suite selector.
            "CASARS_UPSTREAM_IMAGE_IMPLEMENTATION": implementation,
        }
        if no_casa:
            env["CASARS_UPSTREAM_NO_CASA"] = "1"
        else:
            env.pop("CASARS_UPSTREAM_NO_CASA", None)
        if script_kind == "tool":
            env["CASARS_UPSTREAM_TEST_TOOL"] = tool
        if name in REFERENCE_DATA_SUITES and casatestdata is not None:
            env["CASARS_UPSTREAM_REFERENCE_DATA"] = str(casatestdata)
        if eager_asdm_fixtures:
            env["CASARS_UPSTREAM_EAGER_ASDM_FIXTURES"] = "1"
        existing_pp = [
            str(Path(entry).resolve()) for entry in env.get("PYTHONPATH", "").split(os.pathsep) if entry
        ]
        env["PYTHONPATH"] = os.pathsep.join((str(Path(__file__).resolve().parent), *existing_pp))
        env.setdefault("MPLCONFIGDIR", str(output / "matplotlib"))
        group = output / f"{name}-{implementation}"
        if trial:
            group = group.with_name(f"{group.name}-{trial}")
            timings = group.with_suffix(".jsonl")
            timings.write_text("", encoding="utf-8")
            env["CASARS_UPSTREAM_TEST_TIMINGS"] = str(timings)
        case_filter = ["-k", only] if only else []
        with group.with_suffix(".log").open("w", encoding="utf-8") as log:
            result = subprocess.run(
                [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
                 "-p", Path(__file__).stem, "-c", os.devnull,
                 *case_filter,
                 "--rootdir", str(suite.parent),
                 "--junitxml", str(group.with_suffix(".xml")), str(suite)],
                cwd=work, env=env, stdout=log, stderr=subprocess.STDOUT,
            )
        print(f"{name} on {implementation}: exit {result.returncode}, {group.with_suffix('.log')}")
        return result.returncode


def _mms_subtable_links(mms):
    """Map shared subtable paths to the sub-MS copy that should own the data."""
    # CASA's makeMMS links the root and sometimes other members to a master.
    # A network mount can expose those links as directories. Equal contents
    # alone do not imply shared storage.
    members = sorted(path for path in (mms / "SUBMSS").iterdir() if path.is_dir())
    groups = {}
    for parent in [*members, mms]:
        for path in parent.iterdir():
            if path.name == "SUBMSS" or not path.is_dir():
                continue
            info = path.stat()
            groups.setdefault((path.name, info.st_dev, info.st_ino), []).append(path)
    for paths in groups.values():
        if len(paths) > 1:
            # Prefer the real sub-MS directory over a link to it, even when
            # the master is not the first member in lexical order.
            owner = min(paths, key=lambda p: (p.parent == mms, p.is_symlink()))
            for path in paths:
                if path != owner:
                    yield path, owner


def copy_fixture(source, target):
    if source.is_dir():
        links = {}

        def skip_aliases(directory, names):
            parent = Path(directory)
            if "SUBMSS" in names and (parent / "SUBMSS").is_dir():
                for alias, owner in _mms_subtable_links(parent):
                    links.setdefault(alias.parent, {})[alias.name] = os.path.relpath(
                        owner, alias.parent
                    )
            return links.get(parent, {})

        # CASACORE persists current row counts in table.lock as well as locks.
        # Materialize external links so tests never write into casatestdata.
        shutil.copytree(source, target, ignore=skip_aliases)
        for directory, aliases in links.items():
            staged = target / directory.relative_to(source)
            for name, relative in aliases.items():
                (staged / name).symlink_to(relative, target_is_directory=True)
    else:
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)


def main(family, description):
    root = Path(__file__).resolve().parents[2] / "resources/casa-compat"
    suites_dir = root / f"upstream-{family}-tests" / CASA_VERSION
    if not suites_dir.is_dir():
        alt = root / f"upstream-{family}-tests" / f"casa-{CASA_VERSION}"
        if alt.is_dir():
            suites_dir = alt
    suites = {path.stem.split("_", 2)[2]: path
              for path in sorted(suites_dir.glob("test_*.py"))}
    if family == "plot-imaging":
        suites["widebandpbcor"] = suites["tclean"]
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("task", choices=suites)
    parser.add_argument("--casatestdata", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--implementation", choices=["both", "casa", "casa-rs"], default="both")
    parser.add_argument("--no-casa", action="store_true",
                        help="run casa-rs with lightweight Python shims instead of installed CASA")
    parser.add_argument("--only", help="pytest case-name expression")
    parser.add_argument("--trials", type=int, help="repeat the suite and record public call timings")
    parser.add_argument("--fixture", action="append", type=Path, default=[],
                        help="stage only this path relative to the suite's fixture directory")
    if family == "ms":
        parser.add_argument("--eager-asdm-fixtures", action="store_true",
                            help="materialize visibility columns in CASA-built ASDM fixtures")
    args = parser.parse_args()
    if args.task == "widebandpbcor" and (args.only or args.no_casa):
        parser.error("widebandpbcor uses both shared cases and CASA for tclean")
    if args.no_casa and args.implementation != "casa-rs":
        parser.error("--no-casa requires --implementation casa-rs")
    data = args.casatestdata.resolve()
    if not (data / "unittest").is_dir():
        parser.error(f"no unittest directory in {data}")
    if args.trials is not None and args.trials < 1:
        parser.error("--trials must be positive")
    if args.trials and suites[args.task].stem.startswith("test_tool_"):
        parser.error("--trials measures public task calls")
    if args.fixture and args.task in IMAGE_TOOL_FIXTURES and IMAGE_TOOL_FIXTURES[args.task] is None:
        parser.error(f"{args.task} generates its own fixtures")
    if any(path.is_absolute() or ".." in path.parts for path in args.fixture):
        parser.error("--fixture paths must be relative to the suite's fixture directory")
    output = args.out.resolve()
    output.mkdir(parents=True, exist_ok=True)
    implementations = ("casa", "casa-rs") if args.implementation == "both" else (args.implementation,)
    success = True
    for trial in range(args.trials or 1):
        order = implementations if trial % 2 == 0 else implementations[::-1]
        results = [run_suite(suites[args.task], data, mode, output, args.only,
                             trial + 1 if args.trials else None, args.fixture,
                             eager_asdm_fixtures=getattr(args, "eager_asdm_fixtures", False),
                             no_casa=args.no_casa, widebandpbcor=args.task == "widebandpbcor")
                   for mode in order]
        success &= not any(results)
        if not success:
            break
    return int(not success)
