# SPDX-License-Identifier: LGPL-3.0-or-later
"""The tutorial entry points must preserve archived CASA products."""

import subprocess
import sys
from pathlib import Path

import pytest


def _run(script: str, *args: str | Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, Path(__file__).with_name(script), *args], capture_output=True, text=True, check=False
    )


@pytest.mark.parametrize("destination", ["work", "data"])
def test_replay_rejects_guide_link_into_archive(tmp_path: Path, destination: str) -> None:
    archive = tmp_path / "ref" / "sim_aca"
    (archive / "casa").mkdir(parents=True)
    log = archive / "casa.log"
    log.write_text("verified")
    (tmp_path / destination).mkdir()
    (tmp_path / destination / "sim_aca").symlink_to(archive, target_is_directory=True)
    run = _run(
        "run_tutorial_parity.py", "--run", "sim_aca", "--casa-reference-root", tmp_path / "ref",
        "--work-root", tmp_path / "work", "--data-root", tmp_path / "data",
    )
    assert run.returncode != 0 and "separate" in run.stderr
    assert log.read_text() == "verified"
    assert not (archive / "native").exists()


@pytest.mark.parametrize("mode", [["--report-only"], ["--run", "sim_aca"]])
def test_report_preserves_reference_summary(tmp_path: Path, mode: list[str]) -> None:
    archive = tmp_path / "ref" / "sim_aca" / "casa"
    archive.mkdir(parents=True)
    summary = archive / "summary.json"
    summary.write_text("verified")
    run_dir = tmp_path / "work" / "sim_aca"
    run_dir.mkdir(parents=True)
    (run_dir / "comparison.json").write_text('{"passed": false}')
    run = _run(
        "run_tutorial_parity.py", *mode, "--casa-reference-root", tmp_path / "ref",
        "--work-root", tmp_path / "work", "--report", archive, "--data-root", tmp_path / "data",
    )
    assert run.returncode == 2 and "separate" in run.stderr
    assert summary.read_text() == "verified"
    assert not (tmp_path / "data").exists()


@pytest.mark.parametrize("conflict", ["native", "out", "plots"])
def test_direct_comparison_preserves_reference(tmp_path: Path, conflict: str) -> None:
    reference = tmp_path / "casa"
    reference.mkdir()
    (tmp_path / conflict).symlink_to(reference, target_is_directory=True)
    run = _run(
        "compare_products.py", "--tutorial", "sim_aca", "--casa-dir", reference,
        "--native-dir", tmp_path / "native", "--out", tmp_path / "out" / "comparison.json",
        "--plots-dir", tmp_path / "plots",
    )
    assert run.returncode == 2 and "CASA" in run.stderr
    assert not list(reference.iterdir())
