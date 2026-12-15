#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Prevent generated implementation labels from overstating evidence (#980, #1053)."""

import copy
import importlib.util
import json
import re
import runpy
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import casa_compat_semantics as semantics

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("inventory", ROOT / "scripts/check-casa-inventory.py")
INVENTORY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(INVENTORY)


class SemanticReferenceTests(unittest.TestCase):
    def setUp(self):
        self.record = INVENTORY.load_inventory()["tclean"]
        self.surface = INVENTORY.load_surfaces()["tclean"]
        self.data = semantics.load(ROOT, "tclean")

    def test_every_casa_parameter_has_one_reviewed_row(self):
        semantics.validate(self.data, self.record, self.surface)
        self.assertEqual(len(self.data["parameters"]), 92)
        del self.data["parameters"]["mask"]
        with self.assertRaisesRegex(ValueError, "coverage"):
            semantics.validate(self.data, self.record, self.surface)

    def test_tclean_case_classifier_uses_the_revision_named_by_each_binding(self):
        classifier = runpy.run_path(str(ROOT / "tools/casa-compat/classify_tclean_test_cases.py"))
        surface = classifier["Surface"]()
        refusals = classifier["Refusals"](surface, {"spw": "0:1~3"}, ["a.ms", "b.ms"], "out")
        refusals.catalog()
        self.assertEqual(refusals.bad_shape, set())
        refusals = classifier["Refusals"](surface, {"spw": [False]}, "a.ms", "out")
        refusals.catalog()
        self.assertEqual(refusals.bad_shape, {"spw"})

    def test_tclean_inventory_replays_the_reviewed_upstream_cases(self):
        with tempfile.TemporaryDirectory() as scratch:
            matrix_path = Path(scratch) / "cases.json"
            subprocess.run(
                [
                    sys.executable,
                    "-I",
                    str(ROOT / "tools/casa-compat/extract_tclean_test_cases.py"),
                    "--output",
                    str(matrix_path),
                    "--summary",
                    str(Path(scratch) / "summary.json"),
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            cases = json.loads(matrix_path.read_bytes())["cases"]
        scope_path = ROOT / "resources/casa-compat/tclean-case-scope.json"
        reviewed = json.loads(scope_path.read_bytes())["cases"]
        self.assertEqual(cases.keys(), reviewed.keys())
        self.assertEqual(
            {name for name, case in cases.items() if "casa_skip" in case},
            {name for name, case in reviewed.items() if case.get("casa_skip")},
        )
        sequence = cases["test_onefield.test_onefield_restart_mfs.1+2+3+4"]["sequence"]
        first, second = sequence[:2]
        self.assertEqual(first["vis"], "refim_twochan.ms")
        self.assertEqual(first["imagename"], second["imagename"])
        self.assertEqual(second["depends_on"], [1])
        self.assertIs(first["params"]["calcpsf"], True)
        self.assertIs(first["params"]["calcres"], False)
        self.assertIs(second["params"]["calcpsf"], False)
        self.assertIs(second["params"]["calcres"], True)

    def test_runtime_default_only_cannot_be_promoted_by_an_annotation(self):
        binding = next(b for b in self.surface["bindings"] if b["name"] == "interactive")
        self.assertEqual(semantics.implementation(binding, {"status": "Implemented"}), "Default only")
        del binding["unimplemented"]
        self.assertEqual(semantics.implementation(binding, {"status": "Partial"}), "Partial")

    def test_conditional_refusals_are_rendered_from_the_runtime_gate(self):
        rotation = next(b for b in self.surface["bindings"] if b["name"] == "rotatepastep")
        self.assertEqual(semantics.condition(rotation["unimplemented"]["applies_when"]), "gridder='awprojectft'")

        compute = next(b for b in self.surface["bindings"] if b["name"] == "computepastep")
        gate = compute["unimplemented"]["applies_when"]
        self.assertEqual(semantics.condition(gate), "(gridder='awphpg' or gridder='awprojectft')")
        gate["predicates"][1]["value"]["value"] = "awproject"
        self.assertEqual(semantics.condition(gate), "(gridder='awphpg' or gridder='awproject')")

    def test_signature_recording_does_not_become_a_passing_behavior_result(self):
        self.assertNotEqual(self.data["evidence"]["signature"]["state"], "passed")
        self.data["evidence"]["signature"]["state"] = "passed"
        with self.assertRaisesRegex(ValueError, "exact oracle/revision"):
            semantics.validate(self.data, self.record, self.surface)

    def test_unknown_evidence_and_unapproved_deviations_are_rejected(self):
        original = copy.deepcopy(self.data)
        self.data["parameters"]["mask"]["evidence"] = ["invented-pass"]
        with self.assertRaisesRegex(ValueError, "unknown semantic evidence"):
            semantics.validate(self.data, self.record, self.surface)
        self.data = original
        del self.data["decisions"][0]["owner_decision"]
        with self.assertRaisesRegex(ValueError, "owner decision"):
            semantics.validate(self.data, self.record, self.surface)

    def test_evidence_sources_must_exist_at_the_pinned_revision(self):
        self.data["evidence"]["reader"]["links"].append("does-not-exist.rs")
        with self.assertRaisesRegex(ValueError, "absent at its pinned revision"):
            semantics.validate_source_links(ROOT, self.data)

    def test_evidence_pins_must_outlive_their_branch(self):
        with tempfile.TemporaryDirectory() as scratch:
            repo = Path(scratch)

            def git(*args):
                return subprocess.run(
                    ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@t",
                     "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgSign=false", *args],
                    text=True, capture_output=True, check=True,
                ).stdout.strip()

            git("init", "-q", "-b", "main")
            git("commit", "-q", "--allow-empty", "-m", "on main")
            on_main = git("rev-parse", "HEAD")
            git("checkout", "-q", "-b", "feature")
            git("commit", "-q", "--allow-empty", "-m", "evidence on a pull request's branch")
            on_branch = git("rev-parse", "HEAD")
            git("checkout", "-q", "main")

            # Before its squash merge, only the pull request's branch holds the pin.
            self.assertEqual(semantics.undurable_pins(repo, {on_main, on_branch}), [on_branch])
            # evidence-pins keeps it: a merge of the pinned commit, as EVIDENCE-PINS.md says.
            keeper = git("commit-tree", f"{on_main}^{{tree}}", "-p", on_main, "-p", on_branch, "-m", "keep")
            git("update-ref", "refs/heads/evidence-pins", keeper)
            git("branch", "-q", "-D", "feature")
            self.assertEqual(semantics.undurable_pins(repo, {on_main, on_branch}), [])
            git("update-ref", "-d", "refs/heads/evidence-pins")
            self.assertEqual(semantics.undurable_pins(repo, {on_main, on_branch}), [on_branch])
            git("branch", "-q", "-m", "main", "trunk")
            with self.assertRaisesRegex(ValueError, "checked against main"):
                semantics.undurable_pins(repo, {on_main})

    def test_valid_mask_nan_cannot_pass_the_paired_product_comparison(self):
        spec = importlib.util.spec_from_file_location("lifecycle", ROOT / "tools/casa-compat/tclean_lifecycle_probe.py")
        probe = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(probe)
        with self.assertRaisesRegex(AssertionError, "nonfinite"):
            probe.require_finite_masked([float("nan")], [True])
        with self.assertRaisesRegex(AssertionError, "empty"):
            probe.require_finite_masked([1.0], [False])
        probe.require_finite_masked([float("nan"), 1.0], [False, True])


def quanta_review() -> tuple[dict, dict]:
    """A reviewed file for CASA's `quanta` class, every method refused."""
    signatures = INVENTORY.load_tool_signatures()["quanta"]
    evidence = {"signature": {
        "kind": "Signature inventory", "state": "recorded", "scope": "CASA 6.7.6.14's names and defaults.",
        "links": ["frontends/casars-python/python/tests/data/casa_quanta_signatures.json"],
    }}
    methods = {name: {"status": "Not implemented", "scope": "Refused.", "evidence": ["signature"], "issue": 1053}
               for name in signatures["methods"]}
    data = {"schema_version": 1, "tool": "quanta", "casa_version": "6.7.6.14", "audit_revision": "0" * 40,
            "methods": methods, "behaviors": [], "decisions": [], "evidence": evidence}
    return data, signatures


class CoverageTests(unittest.TestCase):
    def test_coverage_lists_each_upstream_entry_once(self):
        generator = runpy.run_path(str(ROOT / "scripts/generate-casa-coverage.py"))
        index = json.loads((INVENTORY.INVENTORY / "inventory.json").read_text(encoding="utf-8"))
        page = generator["PAGE"].read_text(encoding="utf-8")
        tasks = page.split("## Tasks\n")[1].split("## Tools\n")[0]
        names = re.findall(r"^\| `(\w+)` \|", tasks, re.M)
        self.assertCountEqual(names, index["tasks"] + index["unimplemented_tasks"])
        reasons = INVENTORY.load_unimplemented_reasons(index["unimplemented_tasks"], index["unimplemented_tools"])
        self.assertIn("\n".join(generator["task_rows"](index, reasons)), tasks)
        expected = generator["upstream_methods"](index)
        self.assertCountEqual(re.findall(r"^### (\w+)$", page, re.M), expected.keys())
        for tool, methods in expected.items():
            section = page.split(f"### {tool}\n")[1].split("### ")[0]
            listed = [m for row in section.splitlines() if row.startswith("| ")
                      for m in re.findall(r"`(\w+)`", row)]
            self.assertCountEqual(listed, methods, tool)
        self.assertIn("| [imager](#imager) | 59 | 10 | 4 | 45 |", page)
        self.assertIn("| `sdintimaging` | Partial |", tasks)


class ToolReferenceTests(unittest.TestCase):
    def test_a_tool_review_covers_every_casa_method(self):
        data, signatures = quanta_review()
        semantics.validate_tool(data, signatures)
        del data["methods"]["convert"]
        with self.assertRaisesRegex(ValueError, "method coverage differs: \\['convert'\\]"):
            semantics.validate_tool(data, signatures)

    def test_a_refused_or_partial_method_names_its_issue(self):
        data, signatures = quanta_review()
        data["methods"]["convert"] = {"status": "Partial", "scope": "Some units.", "evidence": ["signature"]}
        with self.assertRaisesRegex(ValueError, "convert: a Partial method names the issue"):
            semantics.validate_tool(data, signatures)
        data["methods"]["convert"]["status"] = "Implemented"
        semantics.validate_tool(data, signatures)

    def test_a_tool_status_is_one_of_the_tool_statuses(self):
        data, signatures = quanta_review()
        data["methods"]["convert"]["status"] = "Default only"
        with self.assertRaisesRegex(ValueError, "invalid semantic implementation status"):
            semantics.validate_tool(data, signatures)

    def test_a_tool_review_names_casas_class_and_version(self):
        data, signatures = quanta_review()
        data["casa_version"] = "6.7.6.13"
        with self.assertRaisesRegex(ValueError, "oracle version mismatch"):
            semantics.validate_tool(data, signatures)

    def test_a_tool_renders_one_row_per_method_with_its_own_anchors(self):
        data, signatures = quanta_review()
        lines = semantics.render_tool(data, signatures)
        rows = [line for line in lines if line.startswith("| `")]
        self.assertEqual(len(rows), len(signatures["methods"]))
        convert = next(row for row in rows if row.startswith("| `convert`"))
        # CASA 6.7.6.14's `qa.convert(v=[], outunit=[])`.
        self.assertIn("| `v=[], outunit=[]` |", convert)
        self.assertIn("Not implemented (#1053)", convert)
        self.assertIn("[signature](#quanta-evidence-signature)", convert)
        self.assertIn('<a id="quanta-evidence-signature"></a>', lines)


class EvidenceStateTests(unittest.TestCase):
    def test_evidence_states_are_enumerated_outside_the_grandfathered_files(self):
        data, _ = quanta_review()
        data["evidence"]["signature"]["state"] = "recorded on the Mac"
        with self.assertRaisesRegex(ValueError, "is not one of"):
            semantics.validate_records(data, "quanta", data["methods"].values())
        semantics.validate_records(data, "tclean", data["methods"].values())

    def test_superseded_evidence_names_its_replacement(self):
        data, _ = quanta_review()
        data["evidence"]["signature"]["state"] = "superseded"
        with self.assertRaisesRegex(ValueError, "superseded_by"):
            semantics.validate_records(data, "quanta", data["methods"].values())
        data["evidence"]["signature"]["superseded_by"] = "signature"
        semantics.validate_records(data, "quanta", data["methods"].values())

    def test_only_the_grandfathered_files_keep_free_text_states(self):
        self.assertEqual(semantics.FREE_TEXT_STATES, {"tclean"})


class DecisionRecordTests(unittest.TestCase):
    def test_a_record_links_to_its_heading_in_the_deviations_document(self):
        review = ROOT / "resources/casa-compat/semantics/tools/simulator.json"
        data = json.loads(review.read_text(encoding="utf-8"))
        heading = "`sm.predict` phases a moved `observemany` pointing on its field"
        destination = (
            f"https://github.com/bglenden/casa-rs/blob/{data['audit_revision']}/"
            "docs/CASA%20%28C%2B%2B%29%20bugs.md"
            "#smpredict-phases-a-moved-observemany-pointing-on-its-field"
        )
        record = f"- Record: [{heading}]({destination})"
        self.assertTrue(
            record in semantics.render_records(data, "simulator", "tool"),
            f"missing pinned decision link: {record}",
        )

    def test_a_record_must_name_a_heading_at_the_audit_revision(self):
        data, _ = quanta_review()
        data["audit_revision"] = semantics.subprocess.run(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
        data["evidence"]["signature"]["links"] = []
        data["decisions"] = [{"id": "x", "state": "Proposed", "record": "The tools convert quantities whose units do not conform",
                              "inputs": "i", "casa": "c", "ours": "o", "rationale": "r", "impact": "m", "evidence": []}]
        # HEAD is a pull request's own commit in its CI, which the pin-durability check
        # (test_evidence_pins_must_outlive_their_branch) rightly refuses; this law is the records'.
        with mock.patch.object(semantics, "undurable_pins", return_value=[]):
            semantics.validate_source_links(ROOT, data)
            data["decisions"][0]["record"] = "A heading the document lacks"
            with self.assertRaisesRegex(ValueError, "name no heading"):
                semantics.validate_source_links(ROOT, data)


class UnimplementedInventoryTests(unittest.TestCase):
    def test_current_inventory_and_unimplemented_reasons_validate(self):
        unimplemented_tasks, tools, unimplemented_tools = INVENTORY.load_inventory_lists()
        reasons = INVENTORY.load_unimplemented_reasons(unimplemented_tasks, unimplemented_tools)
        self.assertEqual(set(reasons["tasks"]), set(unimplemented_tasks))
        self.assertEqual(set(reasons["tools"]), set(unimplemented_tools))
        self.assertIn("tablerow", tools)

    def test_missing_extra_overlap_or_bad_category_fails_validation(self):
        unimplemented_tasks, _tools, unimplemented_tools = INVENTORY.load_inventory_lists()
        base_reasons = INVENTORY.load_unimplemented_reasons(unimplemented_tasks, unimplemented_tools)
        base_index = json.loads(
            (ROOT / "resources/casa-compat/casa-6.7.6.14/inventory.json").read_text(encoding="utf-8")
        )
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            index_path = root / "inventory.json"
            reasons_path = root / "unimplemented.json"

            # Overlapping task fails load_inventory_lists
            bad_index = copy.deepcopy(base_index)
            bad_index["unimplemented_tasks"] = sorted([*bad_index["unimplemented_tasks"], bad_index["tasks"][0]])
            index_path.write_text(json.dumps(bad_index), encoding="utf-8")
            with self.assertRaisesRegex(INVENTORY.InventoryError, "implemented tasks as unimplemented"):
                INVENTORY.load_inventory_lists(index_path=index_path)

            # Missing task key fails load_unimplemented_reasons
            bad_reasons = copy.deepcopy(base_reasons)
            del bad_reasons["tasks"][unimplemented_tasks[0]]
            reasons_path.write_text(json.dumps(bad_reasons), encoding="utf-8")
            with self.assertRaisesRegex(INVENTORY.InventoryError, "tasks keys do not match"):
                INVENTORY.load_unimplemented_reasons(unimplemented_tasks, unimplemented_tools, reasons_path)

            # Extra tool key fails load_unimplemented_reasons
            bad_reasons = copy.deepcopy(base_reasons)
            bad_reasons["tools"]["madeup_tool"] = {"category": "niche_legacy_plumbing", "reason": "extra"}
            reasons_path.write_text(json.dumps(bad_reasons), encoding="utf-8")
            with self.assertRaisesRegex(INVENTORY.InventoryError, "tools keys do not match"):
                INVENTORY.load_unimplemented_reasons(unimplemented_tasks, unimplemented_tools, reasons_path)

            # Unknown category fails load_unimplemented_reasons
            bad_reasons = copy.deepcopy(base_reasons)
            bad_reasons["tools"][unimplemented_tools[0]]["category"] = "unknown_cat"
            reasons_path.write_text(json.dumps(bad_reasons), encoding="utf-8")
            with self.assertRaisesRegex(INVENTORY.InventoryError, "unknown category"):
                INVENTORY.load_unimplemented_reasons(unimplemented_tasks, unimplemented_tools, reasons_path)

            # Empty reason fails load_unimplemented_reasons
            bad_reasons = copy.deepcopy(base_reasons)
            bad_reasons["tasks"][unimplemented_tasks[0]]["reason"] = "   "
            reasons_path.write_text(json.dumps(bad_reasons), encoding="utf-8")
            with self.assertRaisesRegex(INVENTORY.InventoryError, "non-empty reason"):
                INVENTORY.load_unimplemented_reasons(unimplemented_tasks, unimplemented_tools, reasons_path)

    def test_rendered_report_separates_implemented_and_unimplemented_tools(self):
        report = INVENTORY.render(
            INVENTORY.load_inventory(),
            INVENTORY.load_surfaces(),
            INVENTORY.load_tool_signatures(),
        )
        self.assertIn("## Unimplemented CASA tasks", report)
        self.assertIn("## Unimplemented CASA tools", report)
        self.assertIn("https://github.com/bglenden/casa-rs/issues/2759", report)
        tools_section = report.split("## Tools\n", 1)[1].split("## Unimplemented CASA tools\n", 1)[0]
        unimpl_tools_section = report.split("## Unimplemented CASA tools\n", 1)[1]
        self.assertIn("| tablerow | `casars.tools` | — | no |", tools_section)
        self.assertIn("| synthesisimager | `casars.tools` | 31 |", tools_section)
        self.assertNotIn("| `synthesisimager` |", unimpl_tools_section)
        self.assertNotIn("| atcafiller |", tools_section)
        self.assertIn("| `atcafiller` | Niche, legacy, or internal plumbing |", unimpl_tools_section)


if __name__ == "__main__":
    unittest.main()
