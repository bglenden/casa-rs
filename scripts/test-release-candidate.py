#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Exercise promotion and reuse with a disposable Git repository, offline."""

from contextlib import chdir, redirect_stderr, redirect_stdout
import hashlib
import io
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import release_candidate as rc
import retire_release_candidates as retire

TAG = "v1.2.3-rc10"
FINAL = "1.2.3"
REPO = "example/casa-rs"
MANIFEST = """[workspace.package]
version = "1.2.3-rc10"
[workspace.dependencies]
casa-example = { path = "libs/casa/example", version = "1.2.3-rc10" }
other = "1"
"""
LOCK = """version = 4
[[package]]
name = "casa-example"
version = "1.2.3-rc10"
dependencies = ["other"]
[[package]]
name = "other"
version = "1.0.0"
source = "registry+example"
checksum = "deadbeef"
"""


def commit():
    rc.git("add", "-A")
    rc.git("commit", "-q", "-m", "fixture")
    return rc.revision("HEAD")


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        # Ignore the enclosing user's Git settings, hooks and any staged files.
        sandbox = tempfile.TemporaryDirectory()
        self.addCleanup(sandbox.cleanup)
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GITHUB_REPOSITORY=REPO)
        self.enterContext(patch.dict(os.environ, env, clear=True))
        self.enterContext(chdir(sandbox.name))
        rc.git("init", "-q", "-b", "release/1.2")
        rc.git("config", "user.name", "Test")
        rc.git("config", "user.email", "test@example.invalid")
        Path("Cargo.toml").write_text(MANIFEST)
        Path("Cargo.lock").write_text(LOCK)
        Path("docs").mkdir()
        Path("docs/install.md").write_text("Install the RC")
        Path("script.py").write_text("print(42)")
        Path("scripts").mkdir()
        source = hashlib.sha256(b"source").hexdigest()
        Path("scripts/build-fftw.sh").write_text(f"source_sha256={source}\n")
        self.base = commit()
        rc.git("tag", "v1.2.3-rc9")
        rc.git("tag", "-a", TAG, "-m", "RC")
        self.enterContext(patch.object(rc, "api", side_effect=self.response))

    def response(self, path):
        if path == "git/ref/heads/release/1.2":
            return {"object": {"sha": rc.revision("HEAD")}}
        if path.startswith("git/ref/tags/"):
            return {"object": {"type": "commit", "sha": rc.revision("HEAD")}}
        if path == f"releases/tags/{TAG}":
            return {"tag_name": TAG, "prerelease": True, "draft": False}
        if path.endswith("/jobs?per_page=100"):
            return {"jobs": [{"name": n, "conclusion": "success"} for n in rc.CI_JOBS]}
        if path.endswith("/artifacts?per_page=100"):
            return {"artifacts": [{"name": n, "expired": False} for n in rc.HOSTED_ASSETS]}
        self.assertIn(path, ["actions/runs/123", "actions/runs/456"])
        workflow = "ci" if path.endswith("456") else "python-release"
        return {
            "event": "workflow_dispatch", "status": "completed", "conclusion": "success",
            "head_repository": {"full_name": REPO}, "head_sha": rc.revision("HEAD"),
            "path": f".github/workflows/{workflow}.yml",
        }

    def promote(self):
        rc.check_promotion(TAG, prepare=True)
        Path("docs/install.md").write_text("Install the final version")
        return commit()

    def test_version_and_prose_only(self):
        self.promote()
        self.assertEqual(rc.check_promotion(TAG), self.base)
        self.assertEqual(Path("Cargo.toml").read_text(), MANIFEST.replace("-rc10", ""))
        self.assertEqual(Path("Cargo.lock").read_text(), LOCK.replace("-rc10", ""))
        self.assertEqual(rc.python_version(TAG[1:]), "1.2.3rc10")

    def test_unsafe_edits(self):
        self.promote()
        for name, change in (
            ("Cargo.toml", lambda p: p.write_text(p.read_text().replace('other = "1"', 'other = "2"'))),
            ("Cargo.lock", lambda p: p.write_text(p.read_text().replace("deadbeef", "bad"))),
            ("Cargo.lock", lambda p: p.write_text(LOCK)),
            ("script.py", lambda p: p.write_text("print(99)")),
            ("script.py", lambda p: p.rename("docs/example.md")),
            ("docs/install.md", lambda p: p.chmod(0o755)),
            ("docs/install.md", lambda p: (p.unlink(), p.symlink_to("../script.py"))),
            ("docs/other.md", lambda p: p.write_text("new")),
            ("pyproject.toml", lambda p: p.write_text("version=2")),
        ):
            with self.subTest(path=name):
                change(Path(name))
                commit()
                with self.assertRaises(ValueError):
                    rc.check_promotion(TAG)
                rc.git("restore", "--source=HEAD^", "--staged", "--worktree", ".")
                commit()

    def test_refuse_wrong_rc_and_dirty_manifests(self):
        for tag in ("v1.2.3-rc9", "v1.2.4-rc1", "1.2.3", "main", "--all", TAG):
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                rc.check_promotion(tag)
        Path("Cargo.lock").write_text("modified")
        with self.assertRaises(ValueError):
            rc.check_promotion(TAG, prepare=True)
        self.assertEqual(Path("Cargo.toml").read_text(), MANIFEST)

    def test_unrelated_rc(self):
        rc.git("checkout", "--orphan", "unrelated", "-q")
        Path("docs/install.md").write_text("different history")
        commit()
        with self.assertRaises(subprocess.CalledProcessError):
            rc.check_promotion(TAG)

    def test_ordinary_tag_and_manual_build(self):
        self.assertEqual(rc.plan(TAG[1:], f"refs/tags/{TAG}")["mode"], "build")
        self.assertEqual(rc.plan("1.2.3-rc9", "refs/tags/v1.2.3-rc9")["mode"], "build")
        self.assertEqual(rc.plan(TAG[1:], "refs/heads/main")["mode"], "build")
        with self.assertRaises(ValueError):
            rc.plan(FINAL, f"refs/tags/{TAG}")

    def test_reuse_final(self):
        self.promote()
        with redirect_stderr(io.StringIO()):
            body = rc.receipt(FINAL, "123", TAG, "1" * 64, "github+pypi")
            rc.git("tag", "-a", f"v{FINAL}", "-m", body)
            outputs = rc.plan(FINAL, f"refs/tags/v{FINAL}")
        self.assertEqual(outputs["mode"], "reuse")
        self.assertEqual(outputs["run"], "123")
        self.assertEqual(outputs["channel"], "github+pypi")
        self.assertEqual(outputs["digest"], "1" * 64)

    def test_reuse_when_checkout_overwrites_annotated_tag_ref(self):
        with redirect_stderr(io.StringIO()):
            body = rc.receipt(TAG[1:], "123", "456", "1" * 64, "github")
        # Simulate actions/checkout fetching the tag commit directly into refs/tags/<tag>.
        rc.git("tag", "-f", TAG, "HEAD")
        self.assertEqual(rc.git("cat-file", "-t", f"refs/tags/{TAG}").strip(), b"commit")
        outer_sha, inner_sha = "b" * 40, "a" * 40
        target_sha = rc.revision("HEAD")

        def api_with_remote_tag(path):
            if path == f"git/ref/tags/{TAG}":
                return {"object": {"type": "tag", "sha": outer_sha}}
            if path == f"git/tags/{outer_sha}":
                return {"object": {"type": "tag", "sha": inner_sha}}
            if path == f"git/tags/{inner_sha}":
                return {"object": {"type": "commit", "sha": target_sha}, "message": f"{body}\n"}
            return self.response(path)

        with patch.object(rc, "api", side_effect=api_with_remote_tag):
            outputs = rc.plan(TAG[1:], f"refs/tags/{TAG}")
        self.assertEqual(outputs["mode"], "reuse")
        self.assertEqual(outputs["run"], "123")
        self.assertEqual(outputs["digest"], "1" * 64)
        self.assertEqual(outputs["channel"], "github")

        target_sha = "0" * 40
        with patch.object(rc, "api", side_effect=api_with_remote_tag), self.assertRaisesRegex(
            ValueError, "tag object does not point to HEAD",
        ):
            rc.plan(TAG[1:], f"refs/tags/{TAG}")

    def test_moved_rc_with_identical_tree(self):
        rc.git("commit", "--allow-empty", "-q", "-m", "same tree, different commit")
        other = rc.revision("HEAD")
        self.promote()
        with redirect_stderr(io.StringIO()):
            body = rc.receipt(FINAL, "123", TAG, "0" * 64, "github")
            self.assertIn(f"{TAG}@{self.base}", body)
            rc.git("tag", "-a", f"v{FINAL}", "-m", body)
            rc.git("tag", "-f", "-a", TAG, other, "-m", "moved")
            with self.assertRaisesRegex(ValueError, "receipt changed"):
                rc.plan(FINAL, f"refs/tags/v{FINAL}")

    def test_unpublished_rc(self):
        self.promote()
        with patch.object(rc, "api", return_value={"prerelease": True, "draft": True}):
            with self.assertRaises(ValueError):
                rc.receipt(FINAL, "123", TAG, "0" * 64, "github")

    def test_hybrid_and_rc_channels(self):
        self.promote()
        with redirect_stderr(io.StringIO()):
            body = rc.receipt(FINAL, "local", TAG, "0" * 64, "github")
            rc.git("tag", "-a", f"v{FINAL}", "-m", body)
            self.assertEqual(rc.plan(FINAL, f"refs/tags/v{FINAL}")["mode"], "local")
        with self.assertRaises(ValueError):
            rc.receipt(TAG[1:], "123", "456", "1" * 64, "github+pypi")

    def test_reuse_release_ci_and_reject_shorter_jobs(self):
        rc.receipt(TAG[1:], "123", "456", "1" * 64, "github")
        with patch.object(rc, "api", side_effect=[self.response("actions/runs/456"), {"jobs": []}]):
            with self.assertRaisesRegex(ValueError, "coverage"):
                rc.check_run("456", "ci", self.base)

    def test_reject_stale_artifacts(self):
        for field, value in [
            ("head_sha", "e" * 40), ("head_repository", {"full_name": "fork/repo"}),
            ("event", "pull_request"), ("path", ".github/workflows/other.yml"),
            ("conclusion", "failure"), ("status", "in_progress"),
        ]:
            with self.subTest(field=field), patch.object(rc, "api", return_value={
                **self.response("actions/runs/123"), field: value,
            }), self.assertRaises(ValueError):
                rc.check_run("123", "python-release", self.base)
        artifacts = self.response("actions/runs/123/artifacts?per_page=100")
        artifacts["artifacts"][0]["expired"] = True
        with patch.object(rc, "api", side_effect=[self.response("actions/runs/123"), artifacts]):
            with self.assertRaisesRegex(ValueError, "expired"):
                rc.check_run("123", "python-release", self.base)

    def test_reject_malformed_tag_receipt(self):
        self.promote()
        rc.git("tag", "-a", f"v{FINAL}", "-m", rc.MAGIC + " malformed")
        with self.assertRaises(ValueError):
            rc.plan(FINAL, f"refs/tags/v{FINAL}")

    def test_file_set_and_digest(self):
        directory = Path("dist")
        directory.mkdir()
        self.enterContext(redirect_stderr(io.StringIO()))
        (directory / "build-fftw.sh").write_bytes(Path("scripts/build-fftw.sh").read_bytes())
        (directory / "fftw-3.3.11.tar.gz").write_bytes(b"source")
        source = directory / "casa_rs_python-1.2.3.tar.gz"
        source.write_bytes(b"sdist")
        for abi in ("cp310", "cp311", "cp312"):
            for platform in ("macosx_11_0_arm64", "manylinux2014_x86_64.manylinux_2_17_x86_64"):
                (directory / f"casa_rs_python-1.2.3-{abi}-{abi}-{platform}.whl").write_bytes(b"wheel")
        before = rc.asset_digest(directory, FINAL)
        source.write_bytes(b"changed")
        self.assertNotEqual(rc.asset_digest(directory, FINAL), before)
        with self.assertRaises(ValueError):
            rc.asset_digest(directory, TAG[1:])
        source.unlink()
        with self.assertRaises(ValueError):
            rc.asset_digest(directory, FINAL)


class RetirementTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(patch.dict(os.environ, GITHUB_REPOSITORY=retire.REPO))
        self.old = self.row(TAG)
        self.final = self.row("v" + FINAL, 2)
        self.commit = "a" * 40
        self.pinned = "b" * 40
        self.ref = "c" * 40
        files = {name: "1" * 64 for name in rc.asset_names(FINAL)}
        self.final["assets"] = [dict(name=n, state="uploaded", size=1, digest=f"sha256:{d}")
                                for n, d in files.items()]
        self.message = f"{rc.MAGIC} {self.commit} 123 {TAG}@{self.pinned} {rc.bundle_digest(files)} github"
        self.routes = {
            "releases/tags/v" + FINAL: self.final,
            "git/ref/tags/v" + FINAL: {"object": {"type": "tag", "sha": self.ref}},
            "git/tags/" + self.ref: {"message": self.message, "object": {"type": "commit", "sha": self.commit}},
            "git/ref/tags/" + TAG: {"object": {"type": "commit", "sha": self.pinned}},
            "releases?per_page=100&page=1": [self.old, self.final],
            "releases/1": dict(self.old),
        }
        for module in (rc, retire):
            self.enterContext(patch.object(module, "api", side_effect=self.routes.__getitem__))
        self.delete = self.enterContext(patch.object(retire.subprocess, "run"))

    @staticmethod
    def row(tag, number=1):
        return dict(tag_name=tag, id=number, draft=False, prerelease="-rc" in tag,
                    published_at="2026-12-20", immutable=False)

    def test_exact_version_and_numeric_rc_order(self):
        for tag in ["v1.2.3-rc1", "v1.2.3-rc9"]:
            self.assertTrue(retire.superseded(self.row(tag), TAG))
        for tag in [TAG, "v1.2.3-rc11", "v1.2.4-rc1", "v1.1.3-rc1", "v1.2.3", "v1.2.3-rc01", "test"]:
            self.assertFalse(retire.superseded(self.row(tag), TAG))
        self.assertTrue(retire.superseded(self.old, "v" + FINAL))
        for field, value in [("draft", True), ("published_at", None), ("immutable", True), ("prerelease", False)]:
            self.assertFalse(retire.superseded(dict(self.old, **{field: value}), "v" + FINAL))

    def test_dry_run_and_paginated_delete_by_release_id_only(self):
        self.routes["releases?per_page=100&page=1"] = [self.final] * 100
        self.routes["releases?per_page=100&page=2"] = [self.old]
        retire.retire("v" + FINAL)
        self.delete.assert_not_called()
        retire.retire("v" + FINAL, apply=True)
        self.delete.assert_called_once_with(
            ["gh", "api", "--method", "DELETE", f"repos/{retire.REPO}/releases/1"], check=True)
        # The RC release can now be absent, while its Git tag remains mandatory.
        rc.published("v" + FINAL)
        self.routes["git/ref/tags/" + TAG]["object"]["sha"] = "d" * 40
        with self.assertRaisesRegex(ValueError, "accepted RC tag mismatch"):
            rc.published("v" + FINAL)

    def test_new_rc_then_idempotent_retry(self):
        next_rc = "v1.2.3-rc11"
        assets = [dict(self.final["assets"][0], name=name) for name in rc.asset_names(next_rc[1:])]
        successor = dict(self.row(next_rc, 3), assets=assets)
        self.routes["releases/tags/" + next_rc] = successor
        self.routes["git/ref/tags/" + next_rc] = {"object": {"type": "commit", "sha": self.commit}}
        rows = [self.old, successor, self.row("v1.3.0-rc1", 4)]
        self.routes["releases?per_page=100&page=1"] = rows
        retire.retire(next_rc, apply=True)
        rows.remove(self.old)
        retire.retire(next_rc, apply=True)
        self.delete.assert_called_once_with(
            ["gh", "api", "--method", "DELETE", f"repos/{retire.REPO}/releases/1"], check=True)

    def test_no_delete_if_replacement_changes_during_listing(self):
        with patch.object(retire, "published", side_effect=[(2, "a", "b"), (3, "a", "b")]):
            with self.assertRaisesRegex(ValueError, "replacement release changed"):
                retire.retire("v" + FINAL, apply=True)
        self.delete.assert_not_called()

    def test_no_delete_on_bad_replacement_or_changed_candidate(self):
        for field, value in [("draft", True), ("prerelease", True), ("assets", []),
                             ("assets", self.final["assets"] * 2)]:
            with patch.dict(self.final, {field: value}), self.assertRaises(ValueError):
                retire.retire("v" + FINAL, apply=True)
        with patch.dict(self.final["assets"][0], digest="sha256:" + "2" * 64), self.assertRaises(ValueError):
            retire.retire("v" + FINAL, apply=True)
        with patch.dict(self.routes["releases/1"], tag_name="v1.2.3-rc8"), self.assertRaises(ValueError):
            retire.retire("v" + FINAL, apply=True)
        with patch.dict(os.environ, GITHUB_REPOSITORY="other/repo"), self.assertRaises(ValueError):
            retire.retire("v" + FINAL, apply=True)
        with self.assertRaises(ValueError):
            retire.retire("../../bad", apply=True)
        self.delete.assert_not_called()


if __name__ == "__main__":
    unittest.main()
