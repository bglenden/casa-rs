# SPDX-License-Identifier: LGPL-3.0-or-later
"""Standalone comparisons can be rerun in the same report directory."""

import json
import sys
from pathlib import Path

import compare_products
import pytest
from html_report import collect_results_from_work_root


@pytest.mark.parametrize("failure", ["read", "serialize"])
def test_direct_error_replaces_previous_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    run_dir = tmp_path / "guide"
    output = run_dir / "comparison.json"
    for engine in ("casa", "native"):
        (run_dir / engine).mkdir(parents=True)
        (run_dir / f"{engine}.log").write_text(f"$ mock (engine={engine}, rc=0, elapsed=2s)\n")
    output.write_text('{"passed":true,"fits":{"out.fits":{"passed":true}}}')
    registry = [{"id": "guide", "script": "guide.py", "phase": "test"}]
    assert collect_results_from_work_root(tmp_path, registry)[0]["passed"]

    def compare(*args, **kwargs):
        if failure == "read":
            raise RuntimeError("missing FITS product")
        return {"passed": False, "nrms": float("inf")}

    monkeypatch.setitem(compare_products.COMPARATORS, "guide", compare)
    monkeypatch.setattr(sys, "argv", [
        "compare", "--tutorial", "guide", "--casa-dir", str(run_dir / "casa"),
        "--native-dir", str(run_dir / "native"), "--out", str(output),
    ])
    with pytest.raises(RuntimeError if failure == "read" else ValueError) as exc:
        compare_products.main()

    result = json.loads(output.read_text())
    assert result["passed"] is False and str(exc.value) in result["error"]
    assert not collect_results_from_work_root(tmp_path, registry)[0]["passed"]
