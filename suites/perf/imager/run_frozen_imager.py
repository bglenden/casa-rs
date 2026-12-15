#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Run one guarded Mac imager measurement against an existing CASA reference.

See TESTING.md, Long performance runs. The caller supplies a verified
fixture inventory and a stage budget. Native timing ends before comparison.
The host lock and outer resource guard cover both operations.
"""

import argparse
import fcntl
import json
import math
import os
import platform
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

from perf_harness.artifacts import atomic_write_json
from perf_harness.image_compare import compare_products
from perf_harness.process_guard import run_guarded
from perf_harness.tree_identity import sha256_file


def read(path):
    return Path(path).read_text(encoding="utf-8")


def load(path):
    return json.loads(read(path))


def swap_bytes():
    line = subprocess.check_output(["sysctl", "vm.swapusage"], text=True, timeout=3)
    match = re.search(r"used\s*=\s*([\d.]+)([KMGT])", line)
    if not match:
        raise ValueError("unrecognized swap report")
    return int(float(match[1]) * 1024 ** ("KMGT".index(match[2]) + 1))


def check_plan(plan):
    budget = plan["stages"]
    if set(budget) != {
        "preparation",
        "setup",
        "first_major",
        "subsequent_major",
        "products",
        "comparison",
    }:
        raise ValueError("expected phase estimates")
    if any(not math.isfinite(v) or v <= 0 for v in budget.values()):
        raise ValueError("missing positive stage estimate")
    for key in (
        "major_cycles",
        "wall_seconds",
        "minimum_disk_bytes",
        "rss_bytes",
        "swap_growth_bytes",
    ):
        if type(plan[key]) is not int or plan[key] <= 0:
            raise ValueError(f"invalid {key}")
    if plan["purpose"] not in ("turnaround", "final") or (
        plan["purpose"] == "turnaround" and plan["wall_seconds"] > 1800
    ):
        raise ValueError("turnaround runs must be bounded")
    if (
        not plan["retention"]
        or plan["exclusive_host"] is not True
        or not plan["reference_id"]
    ):
        raise ValueError("missing retention, host or reference identity")
    if (
        not plan["comparison"]["tolerances"]
        or not plan["comparison"]["products"]
        or plan["comparison"]["mode"] != "full"
    ):
        raise ValueError("expected frozen full-product tolerances")
    command = plan["argv"]
    if "--stage-timing" not in command or "--imagename" in command:
        raise ValueError("stage timing is required and the controller owns the output")
    if (
        plan["expected"]["workers"] <= 0
        or not plan["expected"]["backend"]
        or not plan["expected"]["precision"]
    ):
        raise ValueError("missing execution plan")


def binding(plan):
    """Only a smaller field/channel selection, image or work cap may differ."""
    argv = plan["argv"]
    ignored = {
        "--spw",
        "--field",
        "--nchan",
        "--start",
        "--niter",
        "--nmajor",
        "--cycleniter",
        "--minor-cycle-length",
        "--imsize",
        "--channel-count",
    }
    fixed = [
        item
        for i, item in enumerate(argv[1:], 1)
        if item not in ignored and argv[i - 1] not in ignored
    ]
    return {
        "revision": plan["revision"],
        "binary_sha256": plan["binary_sha256"],
        "input_id": plan["input_id"],
        "host": platform.node(),
        "casa_python": plan["casa_python"],
        "expected": plan["expected"],
        "fixed_arguments": fixed,
        "runtime": {
            name: os.environ.get(name)
            for name in (
                "CASA_RS_MEASURESPATH",
                "OMP_NUM_THREADS",
                "VECLIB_MAXIMUM_THREADS",
                "RAYON_NUM_THREADS",
                "CASA_RS_IMAGING_MEMORY_MB",
            )
        },
    }


def verify(plan):
    check_plan(plan)
    for key in ("binary_sha256", "input_id", "reference_id", "revision"):
        if not re.fullmatch(
            r"[0-9a-f]{64}" if key != "revision" else r"[0-9a-f]{40}", plan[key]
        ):
            raise ValueError(f"invalid {key}")
    if not Path(plan["casa_python"]).is_file():
        raise ValueError("missing CASA comparison interpreter")
    if sha256_file(Path(plan["argv"][0])) != plan["binary_sha256"]:
        raise ValueError("executable changed")
    if not Path(plan["argv"][plan["argv"].index("--ms") + 1]).is_dir():
        raise ValueError("missing MeasurementSet")
    for suffix in plan["comparison"]["products"]:
        if not Path(plan["reference_prefix"] + suffix).is_dir():
            raise ValueError(f"missing frozen product {suffix}")
    if plan["purpose"] == "final":
        receipt = load(plan["turnaround"])
        if (
            receipt["status"] != "passed"
            or receipt["purpose"] != "turnaround"
            or receipt["binding"] != binding(plan)
        ):
            raise ValueError("missing or stale turnaround")


def forecast(plan, stages, elapsed):
    """Count completed work only. Charge at least the declared cost per future unit."""
    b = plan["stages"]
    completed = set(stages)
    n = plan["major_cycles"]
    major = [v for k, v in stages.items() if k.startswith("major cycle ")]
    count = len(major)
    done = len(
        completed.intersection({"preparation", "setup", "products", "comparison"})
    )
    left = sum(
        b[k]
        for k in ("preparation", "setup", "products", "comparison")
        if k not in completed
    )
    if "products" not in completed:
        if not count:
            left += b["first_major"]
        subsequent = max([b["subsequent_major"], *(1.1 * x for x in major[1:])])
        left += max(0, n - max(count, 1)) * subsequent
    return {
        "completed_units": count + done,
        "total_units": (count if "products" in completed else n) + 4,
        "major_cycles": count,
        "elapsed_s": elapsed,
        "finish_s": elapsed + left,
    }


PHASE = re.compile(
    r'phase="(preparation|setup|major cycle \d+|products)" completed=true seconds=([0-9.eE+-]+)'
)


def phase_events(lines):
    phases = {}
    for line in lines:
        match = PHASE.search(line)
        if match:
            name, seconds = match.groups()
            if (
                name in phases
                or not math.isfinite(float(seconds))
                or float(seconds) < 0
            ):
                raise ValueError("invalid phase timing")
            phases[name] = float(seconds)
    numbers = [int(k.split()[-1]) for k in phases if k.startswith("major cycle ")]
    if numbers != list(range(1, len(numbers) + 1)):
        raise ValueError("nonsequential major-cycle event")
    return phases


def check_limits(plan, progress, free_bytes, growth):
    if free_bytes < plan["minimum_disk_bytes"]:
        return "disk_floor"
    if growth > plan["swap_growth_bytes"]:
        return "swap_growth"
    if progress["finish_s"] > plan["wall_seconds"]:
        return "forecast"
    return None


def monitor(plan, directory):
    start = time.monotonic()
    last = -10
    initial_swap = swap_bytes()
    history = directory / "progress.jsonl"

    def sample():
        nonlocal last
        now = time.monotonic() - start
        if now - last < 10:
            return None
        last = now
        stages = phase_events(read(directory / "run.log").splitlines())
        progress = forecast(plan, stages, now)
        progress.update(
            free_bytes=shutil.disk_usage(directory).free,
            swap_growth_bytes=swap_bytes() - initial_swap,
        )
        with history.open("a") as f:
            print(json.dumps(progress), file=f)
        return check_limits(
            plan, progress, progress["free_bytes"], progress["swap_growth_bytes"]
        )

    return sample


def run_child(directory):
    plan = load(directory / "launch.json")
    prefix = directory / "image"
    cmd = [*plan["argv"], "--imagename", str(prefix)]
    start = time.monotonic()
    subprocess.run(
        ["/usr/bin/time", "-lp", *cmd],
        check=True,
        env=dict(os.environ, CASA_RS_IMAGER_RUN_SUMMARY="1"),
    )
    wall = time.monotonic() - start
    summary = load(directory / "image.summary.json")
    major = sum(s["name"].startswith("major cycle ") for s in summary["phases"])
    if (
        summary["status"] != "completed"
        or not 0 < major <= plan["major_cycles"]
        or not all(s["completed"] for s in summary["phases"])
        or any(summary[k] != v for k, v in plan["expected"].items())
    ):
        raise RuntimeError("unexpected execution or major-cycle count")
    atomic_write_json(
        directory / "execution.json",
        {
            "seconds": wall,
            "major_cycles": major,
            "wall_per_major_s": wall / major,
            "summary_sha256": sha256_file(directory / "image.summary.json"),
        },
    )
    result = compare_products(
        casa_python=plan["casa_python"],
        artifact_prefix=directory / "comparison",
        cwd=directory,
        request={
            **plan["comparison"],
            "left_prefix": str(prefix),
            "right_prefix": plan["reference_prefix"],
            "left_label": "casa-rs",
            "right_label": "CASA",
            "panel_dir": str(directory / "panels"),
            "structure_workspace_dir": str(directory / "structure"),
        },
    )
    atomic_write_json(directory / "verdict.json", result)


def classify(guard, result):
    reason = guard["stop_reason"]
    if reason in ("wall_cap", "rss_cap", "disk_floor", "swap_growth"):
        return "resource-aborted"
    if reason == "forecast":
        return "rate-aborted"
    if (
        not guard["complete"]
        or not result
        or result["status"] not in ("completed", "out_of_tolerance")
    ):
        return "execution-failed"
    if (
        result["status"] == "completed"
        and result["tolerance_evaluation"]["status"] == "passed"
    ):
        return "passed"
    return "scientifically-failed"


def launch(plan, directory):
    directory.mkdir()
    receipt = {"status": "fixture-invalid", "purpose": plan.get("purpose")}
    try:
        verify(plan)
        receipt["binding"] = binding(plan)
        if plan["purpose"] == "final":
            receipt["turnaround_sha256"] = sha256_file(Path(plan["turnaround"]))
        atomic_write_json(
            directory / "launch.json",
            {
                **plan,
                "binding": receipt["binding"],
                "unix_start": time.time(),
                "turnaround_sha256": receipt.get("turnaround_sha256"),
            },
        )
        receipt["launch_sha256"] = sha256_file(directory / "launch.json")
        receipt["status"] = "execution-failed"
        with (directory / "run.log").open("x") as log:
            sample = monitor(plan, directory)
            reason = sample()
            if reason:
                receipt.update(
                    status=classify({"stop_reason": reason}, None), reason=reason
                )
                return receipt
            guard = run_guarded(
                [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "--child",
                    str(directory),
                ],
                cwd=directory,
                environment=dict(os.environ),
                log=log,
                wall_seconds=plan["wall_seconds"],
                rss_bytes=plan["rss_bytes"],
                monitor=sample,
            )
        receipt["guard"] = guard
        verdict = directory / "verdict.json"
        result = load(verdict) if verdict.exists() else None
        if result:
            receipt["comparison_sha256"] = sha256_file(verdict)
            receipt["execution"] = load(directory / "execution.json")
            completed = phase_events(read(directory / "run.log").splitlines())
            if (
                sum(k.startswith("major cycle ") for k in completed)
                != receipt["execution"]["major_cycles"]
            ):
                raise ValueError("phase log disagrees with run summary")
            completed["comparison"] = 0
            receipt["progress"] = forecast(plan, completed, guard["total_seconds"])
        receipt["status"] = classify(guard, result)
        return receipt
    finally:
        atomic_write_json(directory / "terminal.json", receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--child", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.child:
        run_child(args.child)
        return
    if not args.plan or not args.out:
        parser.error("supply a plan and new output directory")
    lock_path = Path.home() / "target" / "casars-imager-benchmark.lock"
    lock_path.parent.mkdir(exist_ok=True)
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # Other native campaigns also run the CLI outside this controller.
        if (
            subprocess.run(
                ["pgrep", "-x", "casars-imager"], stdout=subprocess.DEVNULL, check=False
            ).returncode
            != 1
        ):
            raise RuntimeError("cannot establish exclusive imager ownership")
        receipt = launch(load(args.plan), args.out.resolve())
    print(json.dumps(receipt), flush=True)
    if receipt["status"] != "passed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
