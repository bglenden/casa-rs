# SPDX-License-Identifier: LGPL-3.0-or-later
"""Classification of actual product failures and historical notes."""

import json
from pathlib import Path

import pytest
from html_report import classify_result, collect_results_from_work_root
from run_tutorial_parity import write_summary


@pytest.mark.parametrize(
    "failure",
    [
        {"native_exists": False},
        {"shape_equal": False},
        {"finite": False},
        {"error": "reader failed", "nrms": 0.002},
        {"metadata": {"unit": False}, "nrms": 0.002},
        {"nrms": None},
    ],
)
def test_known_product_does_not_explain_missing_evidence(failure: dict) -> None:
    status, differences = classify_result({
        "passed": False,
        "known_disposition_products": ["out.image"],
        "product_notes": {"out.image": "minor cycle difference"},
        "comparison": {"images": {"out.image": {"passed": False, **failure}}},
    })
    assert status == "FAIL"
    assert differences[0]["category"] == "Unexpected Failure"
    assert "minor cycle difference" not in differences[0]["reason"]


def test_independent_checks_beside_known_residual() -> None:
    comparison = {"passed": False, "images": {"out.residual": {"passed": False, "nrms": 0.002}}}
    result = {"passed": False, "known_disposition_products": ["out.residual"], "comparison": comparison}
    assert classify_result(result)[0] == "KNOWN_DISPOSITION"
    comparison.update({
        "summary_diffs": ["imfit_sgra.flux missing"],
        "overlay_points": {"phase_96s.txt": {"passed": False}},
        "snr_stats": {"passed": False, "errors": ["SNR differs"]},
    })
    status, differences = classify_result(result)
    assert status == "FAIL"
    assert {d["product"] for d in differences if d["category"] == "Unexpected Failure"} == {
        "summary", "phase_96s.txt", "snr_stats"
    }


def test_rebuild_does_not_publish_false_passes(tmp_path: Path) -> None:
    cases = {
        "truncated": '{"passed":',
        "string": '{"passed":"false"}',
        "invalid": '{"passed":true,"measurement_sets":{"out.ms":{"passed":false,"nrms":{"DATA":null}}}}',
        "control": '{"passed":true,"measurement_set":{"data_nrms":0.0001,"uvw_max_m":0}}',
    }
    registry = []
    for name, raw in cases.items():
        folder = tmp_path / name
        folder.mkdir()
        (folder / "comparison.json").write_text(raw)
        for engine in ("casa", "native"):
            (folder / f"{engine}.log").write_text(f"$ mock (engine={engine}, rc=0, elapsed=1.0s)\n")
        registry.append({"id": name, "script": name, "phase": "1", "product_notes": {"absent": "old"}})

    html_path = write_summary(collect_results_from_work_root(tmp_path, registry), tmp_path)
    results = json.loads((tmp_path / "summary.json").read_text())
    assert [r["id"] for r in results if r["passed"]] == ["control"]
    assert "out.ms" in (tmp_path / "summary.md").read_text()
    html = html_path.read_text()
    assert "DATA: -" in html and "no comparison recorded" in html
    assert "within tolerance" not in html
