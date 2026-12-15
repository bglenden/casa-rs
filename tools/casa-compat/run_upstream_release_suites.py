#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Run all vendored upstream CASA compatibility suites for release qualification."""

from __future__ import annotations

import argparse
import json
import os
import sys
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass
from pathlib import Path

COMPAT_TOOLS_DIR = Path(__file__).resolve().parent
REPO_ROOT = COMPAT_TOOLS_DIR.parents[1]
COMPAT_RESOURCES = REPO_ROOT / "resources" / "casa-compat"
DEFAULT_SCOPE_FILE = COMPAT_RESOURCES / "upstream-release-scope.json"
DEFAULT_OUT_DIR = REPO_ROOT / "target" / "upstream-release-suites"

if str(COMPAT_TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(COMPAT_TOOLS_DIR))

import upstream_casa_suite


@dataclass(frozen=True)
class SuiteSpec:
    family: str
    name: str
    script_kind: str
    task_or_tool: str
    path: Path
    only_filter: str | None


def load_scope(scope_path: Path = DEFAULT_SCOPE_FILE) -> dict:
    return json.loads(scope_path.read_text(encoding="utf-8"))


def discover_suites(scope: dict | None = None, *, unfiltered: bool = False) -> list[SuiteSpec]:
    cfg = scope if scope is not None else load_scope()
    version = cfg["casa_version"]
    filters = {} if unfiltered else cfg.get("suite_filters", {})
    discovered: list[SuiteSpec] = []
    for family in cfg["families"]:
        suites_dir = COMPAT_RESOURCES / f"upstream-{family}-tests" / version
        if not suites_dir.is_dir():
            continue
        for path in sorted(suites_dir.glob("test_*.py")):
            script_kind, name, task_or_tool, _, _ = upstream_casa_suite.resolve_suite_target(path)
            discovered.append(
                SuiteSpec(
                    family=family,
                    name=name,
                    script_kind=script_kind,
                    task_or_tool=task_or_tool,
                    path=path,
                    only_filter=filters.get(name),
                )
            )
    # Imaging also contains dedicated tclean and PlotMS harnesses. Only
    # register standalone suites here.
    imaging = COMPAT_RESOURCES / "upstream-plot-imaging-tests" / f"casa-{version}"
    for name in cfg.get("imaging_suites", []):
        (path,) = imaging.glob(f"test_*_{name}.py")
        kind, _, target, _, _ = upstream_casa_suite.resolve_suite_target(path)
        discovered.append(SuiteSpec("imaging", name, kind, target, path, filters.get(name)))
    return discovered


def parse_junit_xml(xml_path: Path) -> dict:
    """Keep test identities so matching totals cannot hide omitted cases."""
    stats = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0, "time": 0.0}
    cases = {}
    problems = []
    try:
        root = ET.parse(xml_path).getroot()
        for suite in root.iter("testsuite"):
            for key in ("tests", "failures", "errors", "skipped"):
                stats[key] += int(suite.get(key, "0"))
            stats["time"] += float(suite.get("time", "0"))
            for case in suite.findall("testcase"):
                name = case.get("name")
                if not name:
                    problems.append("Unnamed test case")
                    continue
                case_id = f"{case.get('classname', '')}::{name}"
                if case_id in cases:
                    problems.append(f"Duplicate test {case_id}")
                cases[case_id] = next(
                    (tag for tag in ("error", "failure", "skipped") if case.find(tag) is not None),
                    "passed",
                )
    except (OSError, ET.ParseError, ValueError) as exc:
        problems.append(f"Invalid JUnit report {exc}")
    if len(cases) != stats["tests"]:
        problems.append(f"Found {len(cases)} distinct cases for {stats['tests']} reported tests")
    for tag, key in (("failure", "failures"), ("error", "errors"), ("skipped", "skipped")):
        if sum(status == tag for status in cases.values()) != stats[key]:
            problems.append(f"Case outcomes disagree with reported {key}")
    return {**stats, "cases": cases, "case_problems": problems}


def render_summary_markdown(report: dict) -> str:
    lines = [
        f"# Upstream CASA {report['casa_version']} Release Qualification Summary",
        "",
        f"- Implementation mode: `{report['implementation']}`"
        + (" (`--no-casa`)" if report.get("no_casa") else ""),
        (f"- Suites run: {report['totals']['suites_run']} "
        f"(passed: {report['totals']['suites_passed']}, failed: {report['totals']['suites_failed']})"),
        (f"- Test cases: {report['totals']['tests']} total, "
        f"{report['totals']['skipped']} skipped, "
        f"{report['totals']['failures']} failures, {report['totals']['errors']} errors"),
        "",
        "| Family | Suite | Impl | Exit | Tests | Skipped | Failures | Errors | Time (s) | Filter |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for row in report["results"]:
        filt = f"`{row['filter']}`" if row.get("filter") else "-"
        lines.append(
            f"| {row['family']} | {row['suite']} | {row['implementation']} | "
            f"{row['exit_code']} | {row['tests']} | {row['skipped']} | "
            f"{row['failures']} | {row['errors']} | {row['time']:.2f} | {filt} |"
        )
    for row in report["results"]:
        for problem in row.get("case_problems", []):
            lines.append(f"\n- {row['suite']} ({row['implementation']}) {problem}")
    return "\n".join(lines) + "\n"


def suite_needs_testdata(spec: SuiteSpec) -> bool:
    _, name, _, _, fixture_group = upstream_casa_suite.resolve_suite_target(spec.path)
    groups = upstream_casa_suite._fixture_groups(fixture_group)
    return bool(groups) or name in upstream_casa_suite.REFERENCE_DATA_SUITES


def select_suites(
    all_suites: list[SuiteSpec],
    *,
    families: list[str] | None = None,
    names: list[str] | None = None,
    excludes: list[str] | None = None,
) -> list[SuiteSpec]:
    by_name = {s.name for s in all_suites}
    by_family = {s.family for s in all_suites}
    if families:
        unknown_fam = sorted(set(families) - by_family)
        if unknown_fam:
            raise ValueError(f"unknown family filter(s): {', '.join(unknown_fam)}")
    if names:
        unknown = sorted(set(names) - by_name)
        if unknown:
            raise ValueError(f"unknown suite name(s): {', '.join(unknown)}")
    excluded = set(excludes or [])
    return [
        s
        for s in all_suites
        if (not families or s.family in families)
        and (not names or s.name in names)
        and s.name not in excluded
    ]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--list", action="store_true", help="list discovered suites and exit")
    parser.add_argument(
        "--casatestdata",
        type=Path,
        default=Path(os.environ["CASA_RS_TESTDATA_ROOT"])
        if os.environ.get("CASA_RS_TESTDATA_ROOT")
        else None,
        help="path to casatestdata checkout (defaults to $CASA_RS_TESTDATA_ROOT)",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=DEFAULT_OUT_DIR,
        help="output directory for logs, JUnit XMLs, summary.json, and summary.md",
    )
    parser.add_argument(
        "--implementation",
        choices=["casa-rs", "both", "casa"],
        default="casa-rs",
        help="implementation(s) to execute (default: casa-rs)",
    )
    parser.add_argument(
        "--family",
        action="append",
        dest="families",
        help="run only suites from this upstream family (repeatable)",
    )
    parser.add_argument(
        "--suite",
        action="append",
        dest="suites",
        help="run only the named suite (repeatable)",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        dest="excludes",
        help="exclude the named suite (repeatable)",
    )
    parser.add_argument(
        "--scope-file",
        type=Path,
        default=DEFAULT_SCOPE_FILE,
        help="path to upstream-release-scope.json",
    )
    parser.add_argument(
        "--unfiltered",
        action="store_true",
        help="ignore default -k suite filters from the release scope manifest",
    )
    parser.add_argument(
        "--no-casa",
        action="store_true",
        help="run casa-rs with lightweight Python shims without an installed CASA runtime",
    )
    parser.add_argument(
        "--fail-fast",
        action="store_true",
        help="stop immediately after the first failing suite",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    scope = load_scope(args.scope_file)
    all_suites = discover_suites(scope, unfiltered=args.unfiltered)
    try:
        selected = select_suites(
            all_suites, families=args.families, names=args.suites, excludes=args.excludes
        )
    except ValueError as exc:
        parser.error(str(exc))

    if args.list:
        by_family: dict[str, list[SuiteSpec]] = {}
        for spec in selected:
            by_family.setdefault(spec.family, []).append(spec)
        for family, specs in by_family.items():
            print(f"{family} ({len(specs)}):")
            for spec in specs:
                filt = f"  [-k {spec.only_filter!r}]" if spec.only_filter else ""
                print(f"  {spec.name} ({spec.script_kind}){filt}")
        print(f"Total: {len(selected)} suites")
        return 0

    if args.no_casa and args.implementation != "casa-rs":
        parser.error("--no-casa requires --implementation casa-rs")
    if not selected:
        parser.error("no suites matched the selection")

    casatestdata = args.casatestdata.resolve() if args.casatestdata is not None else None
    if casatestdata is None and any(suite_needs_testdata(s) for s in selected):
        parser.error("--casatestdata (or CASA_RS_TESTDATA_ROOT) is required for selected suites")
    if casatestdata is not None and not (casatestdata / "unittest").is_dir():
        parser.error(f"no unittest directory in {casatestdata}")

    out_dir = args.out.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    implementations = (
        ("casa", "casa-rs") if args.implementation == "both" else (args.implementation,)
    )

    results = []
    any_failed = False
    for spec in selected:
        reference = None
        for mode in implementations:
            xml_path = out_dir / f"{spec.name}-{mode}.xml"
            xml_path.unlink(missing_ok=True)
            rc = upstream_casa_suite.run_suite(
                spec.path,
                casatestdata,
                mode,
                out_dir,
                spec.only_filter,
                None,
                [],
                no_casa=args.no_casa,
            )
            xml_stats = parse_junit_xml(xml_path)
            cases = xml_stats["cases"]
            if mode == "casa":
                reference = cases
            elif reference is not None:
                for case_id in sorted(reference.keys() ^ cases.keys()):
                    missing = "casa" if case_id in cases else "casa-rs"
                    xml_stats["case_problems"].append(f"Missing from {missing} {case_id}")
                for case_id in sorted(reference.keys() & cases.keys()):
                    if (reference[case_id] == "skipped") != (cases[case_id] == "skipped"):
                        xml_stats["case_problems"].append(f"Different skip status for {case_id}")
            passed = (
                rc == 0
                and not xml_stats["case_problems"]
                and xml_stats["tests"] > xml_stats["skipped"]
                and xml_stats["failures"] == 0
                and xml_stats["errors"] == 0
            )
            results.append(
                {
                    "family": spec.family,
                    "suite": spec.name,
                    "script_kind": spec.script_kind,
                    "implementation": mode,
                    "exit_code": rc,
                    "passed": passed,
                    "filter": spec.only_filter,
                    "log": str(out_dir / f"{spec.name}-{mode}.log"),
                    "junit_xml": str(out_dir / f"{spec.name}-{mode}.xml"),
                    **xml_stats,
                }
            )
            if not passed:
                any_failed = True
                if args.fail_fast:
                    break
        if any_failed and args.fail_fast:
            break

    totals = {
        "suites_run": len(results),
        "suites_passed": sum(1 for r in results if r["passed"]),
        "suites_failed": sum(1 for r in results if not r["passed"]),
        "tests": sum(r["tests"] for r in results),
        "skipped": sum(r["skipped"] for r in results),
        "failures": sum(r["failures"] for r in results),
        "errors": sum(r["errors"] for r in results),
        "time": sum(r["time"] for r in results),
    }
    report = {
        "casa_version": scope["casa_version"],
        "implementation": args.implementation,
        "no_casa": args.no_casa,
        "scope_file": str(args.scope_file.resolve()),
        "selected_suites": [asdict(s) | {"path": str(s.path)} for s in selected],
        "totals": totals,
        "results": results,
    }
    (out_dir / "summary.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    summary_md = render_summary_markdown(report)
    (out_dir / "summary.md").write_text(summary_md, encoding="utf-8")
    print("\n" + summary_md, end="")
    return 1 if any_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
