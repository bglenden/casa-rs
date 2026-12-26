# SPDX-License-Identifier: LGPL-3.0-or-later
"""Exercise the guide verdict while isolating its numeric table/image readers."""

import json
import sys
from pathlib import Path
from types import SimpleNamespace

import compare_tranche3
import compare_tranche5
import pytest
from compare_r11 import compare_vla_sgra_source_subtraction


def test_selected_fit_requires_evidence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "casatools", SimpleNamespace(version_string=lambda: "test"))
    monkeypatch.setattr(compare_tranche5, "compare_deterministic_ms", lambda *a, **kw: {"passed": True})
    monkeypatch.setattr(compare_tranche5, "compare_sim_deterministic_image", lambda *a, **kw: {"passed": True})
    casa, native = tmp_path / "casa", tmp_path / "native"
    for root in (casa, native):
        for config in "ABC":
            for kind in ("sub", "addPNT"):
                (root / f"VLA-SgrA-Sband-{config}config-{kind}.ms").mkdir(parents=True)

    summary = {"listobs": {"nfields": 1, "numrecords": 2, "scan_1": {}}}
    fit = {"flux_value": [0.25], "converged": [True]}

    def compare(reference: dict, candidate: dict) -> dict:
        for root, result in ((casa, reference), (native, candidate)):
            (root / "summary.json").write_text(json.dumps({**summary, **result}))
        return compare_vla_sgra_source_subtraction(casa, native)

    control = {"imfit_sgra": fit}
    assert not compare(control, control)["passed"]  # No image comparisons.
    for root in (casa, native):
        image = root / "SgrA-Aonly.image"
        image.mkdir()
        (image / "table.dat").touch()
        (image / "table.info").write_text("Type = Image")
    assert compare(control, {"imfit_sgra": {**fit, "flux_value": [0.2501]}})["passed"]
    for reference, candidate in (
        ({}, {}),
        ({"imfit_sgra": {}}, control),
        (control, {"imfit_sgra": None}),
        (control, {"imfit_sgra": {**fit, "converged": [False]}}),
        (control, {"imfit_sgra": {**fit, "flux_value": [0.251]}}),
    ):
        result = compare(reference, candidate)
        assert not result["passed"] and "imfit_sgra" in result["summary_diffs"][0]


def test_flag_summary_keeps_zero_counts_and_rejects_empty_reference_buckets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "casatools", SimpleNamespace(version_string=lambda: "test"))
    monkeypatch.setattr(compare_tranche3, "compare_deterministic_ms", lambda *a, **kw: {"passed": True})
    monkeypatch.setattr(compare_tranche3, "compare_caltable", lambda *a, **kw: {"passed": True})
    casa, native = tmp_path / "casa", tmp_path / "native"
    for root in (casa, native):
        for suffix in (".ms", "-hanning.ms", "-hanning.initPh", "-hanning.initBP"):
            (root / f"SNR_G55_10s{suffix}").mkdir(parents=True)

    stage = {"total": 12000, "flagged": 0, "field": {"a": {"flagged": 0}}, "spw": {"0": {"flagged": 0}}}

    def compare(final: dict) -> dict:
        for root, last in ((casa, final), (native, stage)):
            summary = {
                "listobs": {"nfields": 1, "numrecords": 2, "scan_1": {}},
                "flag_summaries": {"after_tfcrop": stage, "final": last},
            }
            (root / "summary.json").write_text(json.dumps(summary))
        return compare_tranche3.compare_vla_g55_flagging(casa, native)

    assert compare({**stage, "total": 12001})["passed"]
    assert not compare({**stage, "total": 12002})["passed"]
    result = compare({**stage, "field": {}, "spw": {}})
    assert not result["passed"]
    assert set(result["imstat"]["flag_summary_final"]["diffs"]) == {"field", "spw"}
