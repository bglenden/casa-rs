# SPDX-License-Identifier: LGPL-3.0-or-later
"""Missing products on both sides must not disappear from a guide verdict."""

import json
import sys
from pathlib import Path
from types import SimpleNamespace

import compare_products
import compare_tranche3
import compare_tranche5
import pytest


@pytest.mark.parametrize(
    ("guide", "count", "name"),
    [
        ("alma_first_look_selfcal", 30, "selfcal_amp.image"),
        ("alma_first_look_imaging", 19, "twhya_cont_auto.pbcor.image"),
        ("alma_first_look_line_imaging", 13, "twhya_n2hp.mask"),
    ],
)
def test_missing_images_cannot_pass_with_matching_listobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, guide: str, count: int, name: str,
) -> None:
    tools = SimpleNamespace(version_string=lambda: "test", image=object, quanta=object, regionmanager=object)
    monkeypatch.setitem(sys.modules, "casatools", tools)
    monkeypatch.setattr(compare_products, "compare_vla_ms", lambda *a, **kw: {"passed": True})
    monkeypatch.setattr(compare_tranche5, "compare_deterministic_ms", lambda *a, **kw: {"passed": True})
    casa, native = tmp_path / "casa", tmp_path / "native"
    obs = {"nfields": 1, "numrecords": 2, "scan_1": {}}
    for root in (casa, native):
        root.mkdir()
        (root / "summary.json").write_text(json.dumps({"listobs": obs, "smoothed_listobs": obs}))
        (root / "twhya_selfcal.ms.contsub").mkdir()
        (root / "twhya_smoothed.ms").mkdir()

    result = compare_products.COMPARATORS[guide](casa, native)
    assert result["listobs"]["passed"] and not result["passed"]
    assert len(result["images"]) == count
    assert result["images"][name] == {"casa_exists": False, "native_exists": False, "passed": False}
    if guide == "alma_first_look_selfcal":
        assert len(result["caltables"]) == len(result["measurement_sets"]) == 4
        assert not result["caltables"]["amp.cal"]["passed"]
        assert not result["measurement_sets"]["twhya_selfcal.ms"]["passed"]


def test_available_product_keeps_reference_order_and_full_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    casa, native = tmp_path / "casa", tmp_path / "native"
    for root in (casa, native):
        (root / "dirty.sumwt").mkdir(parents=True)
    (casa / "dirty.pb").mkdir()

    def compare(candidate, reference, name, *_):
        return {"passed": (candidate, reference, name) == (native / "dirty.sumwt", casa / "dirty.sumwt", "dirty.sumwt")}

    monkeypatch.setitem(sys.modules, "casatools", SimpleNamespace())
    monkeypatch.setattr(compare_tranche3, "_load_tclean_compare", lambda: (SimpleNamespace(compare_product=compare), None))
    result = compare_tranche3._compare_tclean_targets(casa, native, [("dirty", ("pb", "sumwt"))])
    assert result["dirty.pb"] == {"casa_exists": True, "native_exists": False, "passed": False}
    assert result["dirty.sumwt"]["passed"]
