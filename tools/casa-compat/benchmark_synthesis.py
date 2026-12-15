# SPDX-License-Identifier: LGPL-3.0-or-later
"""Time the paired modular synthesis and joint SDINT tests on Apple Silicon."""

import argparse
import json
import os
import platform
import resource
import shutil
import sys
import time
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [
    str(ROOT / "frontends/casars-python/python/tests"),
    str(ROOT / "suites/perf/imager"),
]

import casatasks
import casatools
import test_sdintimaging as joint
import test_synthesis_cycle as cycle
from casars import _core, tasks, tools
from perf_harness.host_telemetry import read_darwin_cpu_counters
from perf_harness.tree_identity import sha256_file, tree_identity


@contextmanager
def workdir(path):
    original = Path.cwd()
    path.mkdir()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(original)


def measured(call, *args):
    """Exclude interpreter startup, input hashing and product verification."""
    before = read_darwin_cpu_counters(os.getpid())
    cpu = resource.getrusage(resource.RUSAGE_SELF)
    start = time.perf_counter_ns()
    result = call(*args)
    wall = time.perf_counter_ns() - start
    usage = resource.getrusage(resource.RUSAGE_SELF)
    after = read_darwin_cpu_counters(os.getpid())
    counts = {key: after[key] - before[key] for key in before}
    if min(counts.values()) <= 0:
        raise RuntimeError("missing Darwin CPU counters")
    return result, dict(
        wall_ns=wall,
        user_s=usage.ru_utime - cpu.ru_utime,
        system_s=usage.ru_stime - cpu.ru_stime,
        **counts,
    )


def run_pair(case, data, directory, order):
    results, measurements = {}, []
    with workdir(directory):
        for name in order:
            native = name == "native"
            if case == "joint":
                source = data / "sdintimaging"
                ms = shutil.copytree(source / "papersky_standard.ms", name + ".ms")
                record, sample = measured(
                    joint.run_joint_cube,
                    tasks if native else casatasks,
                    source,
                    name,
                    str(ms),
                )
                if not isinstance(record, dict):
                    raise RuntimeError(f"{name} returned no SDINT summary. Check the CASA log.")
                sample.update(
                    iterations=int(record["iterdone"]),
                    majors=int(record["nmajordone"]),
                    stop=int(record["stopcode"]),
                )
            else:
                threshold = "0Jy" if case == "clean" else "1Jy"
                record, sample = measured(
                    cycle.run,
                    tools if native else casatools,
                    data / "vishead/ngc5921.ms",
                    name,
                    threshold,
                )
                sample["stop"] = int(record["stop"])
            results[name] = record
            measurements.append(dict(engine=name, **sample))
        if case == "joint":
            joint.check_joint_cube(casatools, [results["oracle"], results["native"]])
        else:
            cycle.check_modular_cycle(
                casatools,
                directory,
                results["casa"],
                results["native"],
                1 if case == "clean" else 2,
            )
    return measurements


def identity(path):
    if path.is_file():
        return sha256_file(path)
    return tree_identity(path, excluded_names=["table.lock"])["tree_sha256"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="Fresh work directory on local storage")
    parser.add_argument(
        "--case", choices=("clean", "threshold", "joint"), action="append"
    )
    args = parser.parse_args()
    if not __debug__ or casatasks.version_string() != "6.7.6.14":
        parser.error("requires assertions enabled and CASA 6.7.6.14")
    data = Path(os.environ["CASA_RS_TESTDATA_ROOT"]).resolve() / "unittest"
    cases = args.case or ["clean", "threshold", "joint"]
    paths = []
    if "joint" in cases:
        paths.extend(
            data / "sdintimaging" / ("papersky_standard." + ext)
            for ext in ("ms", "sdimage", "sdpsf", "true.im.masklist")
        )
    if set(cases) - {"joint"}:
        paths.append(data / "vishead/ngc5921.ms")
    manifest = {
        "casa": casatasks.version_string(),
        "python": platform.python_version(),
        "machine": platform.machine(),
        "macos": platform.mac_ver()[0],
        "extension_sha256": sha256_file(Path(_core.__file__)),
        "inputs_sha256": {path.name: identity(path) for path in paths},
        "thread_limits": {
            name: os.getenv(name)
            for name in (
                "OMP_NUM_THREADS",
                "VECLIB_MAXIMUM_THREADS",
                "RAYON_NUM_THREADS",
                "CASA_RS_IMAGING_MEMORY_MB",
            )
        },
        "runs": {},
    }
    out = args.out.resolve()
    out.mkdir()
    for case in cases:
        order = ["oracle" if case == "joint" else "casa", "native"]
        rows = []
        for part, engines in enumerate((order, order[::-1])):
            rows.extend(run_pair(case, data, out / f"{case}-{part}", engines))
        manifest["runs"][case] = rows
        print(case, "passed", [r["wall_ns"] / 1e9 for r in rows], flush=True)
    if manifest["inputs_sha256"] != {path.name: identity(path) for path in paths}:
        raise RuntimeError("source fixture changed during measurement")
    with (out / "result.json").open("x") as stream:
        json.dump(manifest, stream, allow_nan=False, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    main()
