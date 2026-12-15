# SPDX-License-Identifier: LGPL-3.0-or-later
"""Long-run admission, progress and terminal receipts without a live CASA host."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_frozen_imager as runner


@pytest.fixture
def plan(tmp_path):
    binary = tmp_path / "casars-imager"
    binary.write_bytes(b"test candidate")
    (tmp_path / "ref.image").mkdir()
    return {
        "purpose": "turnaround",
        "revision": "a" * 40,
        "binary_sha256": runner.sha256_file(binary),
        "input_id": "c" * 64,
        "reference_id": "d" * 64,
        "casa_python": sys.executable,
        "reference_prefix": str(tmp_path / "ref"),
        "exclusive_host": True,
        "retention": "compact",
        "major_cycles": 5,
        "argv": [
            str(binary),
            "--ms",
            str(tmp_path),
            "--stage-timing",
            "--spw",
            "0:0~63",
            "--nmajor",
            "5",
            "--gridder",
            "standard",
        ],
        "expected": {"workers": 4, "backend": "metal", "precision": "f32"},
        "stages": {
            "preparation": 1,
            "setup": 2,
            "first_major": 31,
            "subsequent_major": 15,
            "products": 9,
            "comparison": 8,
        },
        "rss_bytes": 10000,
        "minimum_disk_bytes": 8192,
        "swap_growth_bytes": 1000,
        "wall_seconds": 180,
        "comparison": {
            "mode": "full",
            "products": [".image"],
            "tolerances": {"contract_version": 2},
        },
    }


def test_progress_ignores_noise_and_unfinished_phases(plan):
    log = [
        'imaging phase phase="setup" completed=true seconds=2.0',
        'phase="major cycle 1" completed=true seconds=28.5',
        'phase="major cycle 2" completed=false seconds=11',
        'phase="minor cycle 1" completed=true seconds=0.812',
        'phase="preparation" completed=true seconds=0.4',
    ]
    stages = runner.phase_events(log)
    assert stages == {"preparation": 0.4, "setup": 2, "major cycle 1": 28.5}
    assert runner.forecast(plan, stages, 32) == {
        "elapsed_s": 32,
        "major_cycles": 1,
        "finish_s": 109,
        "completed_units": 3,
        "total_units": 9,
    }
    with pytest.raises(ValueError, match="invalid phase"):
        runner.phase_events(log + log)


def test_rate_uses_completed_cycles_and_cost_of_publication(plan):
    stages = {"preparation": 1, "setup": 2, "major cycle 1": 31, "major cycle 2": 42}
    late = runner.forecast(plan, stages, 76)
    assert late["finish_s"] == pytest.approx(76 + 3 * 42 * 1.1 + 9 + 8)
    assert runner.check_limits(plan, late, 9000, 0) == "forecast"
    done = runner.forecast(plan, stages | {"products": 8, "comparison": 10}, 94)
    assert done["completed_units"] == done["total_units"] == 6
    assert done["finish_s"] == 94
    assert runner.check_limits(plan, done, 8000, 0) == "disk_floor"
    assert runner.check_limits(plan, done, 9000, 1001) == "swap_growth"


def test_turnaround_binds_binary_host_input_mode_and_plan(plan, tmp_path):
    runner.verify(plan)
    proof = tmp_path / "terminal.json"
    proof.write_text(
        json.dumps(
            {
                "purpose": "turnaround",
                "status": "passed",
                "binding": runner.binding(plan),
            }
        )
    )
    plan.update(purpose="final", turnaround=str(proof))
    plan["argv"][5] = "0:0~511"
    runner.verify(plan)
    for override in (
        {"revision": "e" * 40},
        {"input_id": "f" * 64},
        {"expected": dict(plan["expected"], workers=1)},
        {"argv": plan["argv"][:-1] + ["awproject"]},
    ):
        with pytest.raises(ValueError, match="stale turnaround"):
            runner.verify(plan | override)
    Path(plan["argv"][0]).write_bytes(b"rebuilt")
    with pytest.raises(ValueError, match="executable changed"):
        runner.launch(plan, tmp_path / "job")
    assert runner.load(tmp_path / "job/terminal.json")["status"] == "fixture-invalid"
    with pytest.raises(FileExistsError):
        runner.launch(plan, tmp_path / "job")


def test_guard_before_launch_and_receipt_retention(plan, tmp_path):
    with (
        patch.object(runner, "swap_bytes", return_value=0),
        patch.object(runner, "run_guarded") as guard,
    ):
        terminal = runner.launch(plan | {"wall_seconds": 50}, tmp_path / "job")
        guard.assert_not_called()
        assert terminal["status"] == "rate-aborted"
        assert runner.load(tmp_path / "job/terminal.json") == terminal
        assert runner.load(tmp_path / "job/launch.json")["retention"] == "compact"


def test_classification_does_not_treat_measured_failures_as_passes():
    g = {"stop_reason": None, "complete": True}
    result = {"status": "completed", "tolerance_evaluation": {"status": "passed"}}
    assert runner.classify(g, result) == "passed"
    assert (
        runner.classify(g, result | {"status": "out_of_tolerance"})
        == "scientifically-failed"
    )
    assert runner.classify(g, None) == "execution-failed"
    assert runner.classify(g | {"stop_reason": "rss_cap"}, result) == "resource-aborted"
    assert runner.classify(g | {"stop_reason": "forecast"}, result) == "rate-aborted"
