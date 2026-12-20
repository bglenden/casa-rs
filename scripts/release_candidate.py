#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Prepare and verify a promotion, or bind a tag to a tested release bundle."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tomllib

NUMBER = r"(?:0|[1-9][0-9]*)"
FINAL = rf"{NUMBER}\.{NUMBER}\.{NUMBER}"
RC = rf"v({FINAL})-rc([1-9][0-9]*)"
RELEASE = rf"({FINAL})(?:-rc([1-9][0-9]*))?"
PROSE = {"CHANGELOG.md", "README.md", "frontends/casars-python/README.md", "tutorials/README.md"}
MAGIC = "casa-rs-release-v1"
CI_JOBS = {"ci_scope", "rust_checks", "python_package", "docs", "lint_test", "perf_tools", "smoke", "coverage"}
HOSTED_ASSETS = {"release-assets-linux-x86_64", "release-assets-macos-arm64", "python-sdist"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def git(*args):
    return subprocess.check_output(["git", *args])


def revision(ref):
    return git("rev-parse", "--verify", f"{ref}^{{commit}}").decode().strip()


def manifest_version(content):
    version = tomllib.loads(content.decode())["workspace"]["package"]["version"]
    require(re.fullmatch(RELEASE, version), f"invalid release version {version!r}")
    return version


def python_version(version):
    return version.replace("-rc", "rc")


def promotion_files(tag):
    """Derive both expected manifests from the RC, changing only local versions."""
    match = re.fullmatch(RC, tag)
    require(match, "expected an RC tag such as v1.0.0-rc3")
    version, sequence = match.groups()
    latest = max(
        (int(m[2]) for t in git("tag", "--list", f"v{version}-rc*").decode().splitlines()
         if (m := re.fullmatch(RC, t))), default=0,
    )
    require(latest == int(sequence), f"{tag} is not the latest RC for {version}")
    base = revision(f"refs/tags/{tag}")
    git("merge-base", "--is-ancestor", base, "HEAD")
    old = tag[1:]
    files = {path: git("show", f"{base}:{path}") for path in ("Cargo.toml", "Cargo.lock")}
    require(manifest_version(files["Cargo.toml"]) == old, f"workspace version does not match {tag}")
    workspace = tomllib.loads(files["Cargo.toml"].decode())["workspace"]
    workspace["package"]["version"] = version
    for dep in workspace.get("dependencies", {}).values():
        if isinstance(dep, dict) and "path" in dep and "version" in dep:
            require(dep["version"] == old, "unexpected workspace dependency pin")
            dep["version"] = version
    lock = tomllib.loads(files["Cargo.lock"].decode())
    for package in lock["package"]:
        if "source" not in package:
            require(package["version"] == old, "unexpected local lockfile version")
            package["version"] = version
    for path, data in files.items():
        updated = data.replace(f'version = "{old}"'.encode(), f'version = "{version}"'.encode())
        parsed = tomllib.loads(data.decode())
        if path == "Cargo.toml":
            parsed["workspace"] = workspace
        else:
            parsed = lock
        require(tomllib.loads(updated.decode()) == parsed,
                f"{path} needs changes beyond workspace versions, use full qualification")
        files[path] = updated
    return base, files


def check_promotion(tag, prepare=False):
    base, expected = promotion_files(tag)
    raw = git("diff", "--raw", "--no-renames", "--no-ext-diff", "-z", base, "HEAD", "--").split(b"\0")
    for entry, name in zip(raw[0:-1:2], raw[1::2], strict=True):
        path = name.decode()
        modes = entry.split()
        require(modes[:2] == [b":100644", b"100644"] and modes[-1] == b"M",
                f"added, removed, renamed or changed file mode for {path!r}")
        require(path in expected or path in PROSE or (path.startswith("docs/") and path.endswith(".md")),
                f"outside promotion scope: {path!r}")
    if prepare:
        for path in expected:
            require(Path(path).read_bytes() == git("show", f"{base}:{path}"),
                    f"will not overwrite changes in {path}")
        for path, value in expected.items():
            Path(path).write_bytes(value)
    else:
        for path, value in expected.items():
            require(git("show", f"HEAD:{path}") == value, f"not an exact final version update in {path}")
    return base


def asset_names(version):
    prefix = f"casa_rs_python-{python_version(version)}"
    files = {f"{prefix}.tar.gz", "build-fftw.sh", "fftw-3.3.11.tar.gz"}
    for platform in ("macosx_11_0_arm64", "manylinux2014_x86_64.manylinux_2_17_x86_64"):
        for abi in ("cp310", "cp311", "cp312"):
            files.add(f"{prefix}-{abi}-{abi}-{platform}.whl")
    return files


def bundle_digest(digests):
    return hashlib.sha256(json.dumps(digests, sort_keys=True).encode()).hexdigest()


def asset_digest(directory, version):
    """Pin the precise filenames and contents, including the two FFTW assets."""
    files = asset_names(version)
    actual = {p.name for p in directory.iterdir()}
    require(actual == files, f"unexpected or missing release assets: {sorted(files ^ actual)}")
    digests = {}
    for name in sorted(files):
        path = directory / name
        require(path.is_file() and not path.is_symlink() and path.stat().st_size, f"invalid asset: {name}")
        with path.open("rb") as source:
            digests[name] = hashlib.file_digest(source, "sha256").hexdigest()
        print(digests[name], name, file=sys.stderr)
    recipe = git("show", "HEAD:scripts/build-fftw.sh")
    require((directory / "build-fftw.sh").read_bytes() == recipe, "wrong FFTW recipe")
    require(f'source_sha256={digests["fftw-3.3.11.tar.gz"]}'.encode() in recipe, "wrong FFTW source")
    return bundle_digest(digests)


def api(path):
    repo = os.environ.get("GITHUB_REPOSITORY", "bglenden/casa-rs")
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{repo}/{path}"]))


def remote_tag(tag):
    """Return the commit and annotation independently of checkout's local tag type."""
    require(re.fullmatch("v" + RELEASE, tag), "expected a version tag")
    obj = api(f"git/ref/tags/{tag}")["object"]
    annotation = None
    while obj["type"] == "tag":
        annotation = api(f"git/tags/{obj['sha']}")
        obj = annotation["object"]
    require(obj["type"] == "commit", f"{tag} does not point to a commit")
    return obj["sha"], annotation["message"].strip() if annotation else ""


def published(tag):
    """Audit a public bundle against enduring Git refs without replaying a publication."""
    match = re.fullmatch("v" + RELEASE, tag)
    require(match, "expected a version tag")
    release = api(f"releases/tags/{tag}")
    require(release["tag_name"] == tag and release["published_at"] and not release["draft"]
            and release["prerelease"] == bool(match[2]), f"invalid publication for {tag}")
    hashes = {}
    for item in release["assets"]:
        name = item["name"]
        require(name not in hashes and item["state"] == "uploaded" and item["size"] > 0
                and re.fullmatch(r"sha256:[0-9a-f]{64}", item["digest"] or ""), f"bad asset {name}")
        hashes[name] = item["digest"][7:]
    require(hashes.keys() == asset_names(tag[1:]), f"incomplete or unexpected assets for {tag}")
    digest = bundle_digest(hashes)
    commit, message = remote_tag(tag)
    if MAGIC in message:
        magic, sha, _, qualification, expected, _ = message.split()
        require(magic == MAGIC and sha == commit and expected == digest, "published receipt mismatch")
        if qualification.startswith("v"):
            rc, _, pinned = qualification.partition("@")
            require(not match[2] and re.fullmatch(RC, rc) and rc.startswith(tag + "-rc")
                    and remote_tag(rc)[0] == pinned, "accepted RC tag mismatch")
    return release["id"], commit, digest


def check_run(run_id, workflow, sha):
    require(re.fullmatch(r"[1-9][0-9]*", run_id), "expected a numeric Actions run ID")
    path = f"actions/runs/{run_id}"
    run = api(path)
    require(run["head_repository"]["full_name"] == os.environ["GITHUB_REPOSITORY"]
            and run["head_sha"] == sha and run["event"] == "workflow_dispatch"
            and run["path"] == f".github/workflows/{workflow}.yml"
            and run["status"] == "completed" and run["conclusion"] == "success",
            f"run {run_id} must be a successful {workflow} dispatch on {sha} in this repository")
    if workflow == "ci":
        jobs = {j["name"] for j in api(f"{path}/jobs?per_page=100")["jobs"] if j["conclusion"] == "success"}
        require(CI_JOBS <= jobs, f"missing successful release jobs: {sorted(CI_JOBS - jobs)}")
    else:
        artifacts = api(f"{path}/artifacts?per_page=100")["artifacts"]
        available = [a["name"] for a in artifacts if not a["expired"]]
        require(sorted(available) == sorted(HOSTED_ASSETS), f"missing, duplicate or expired assets for {run_id}")


def receipt(version, rehearsal, qualification, digest, channel):
    require(re.fullmatch(r"[0-9a-f]{64}", digest), "invalid bundle digest")
    require(channel == "github" or (channel == "github+pypi" and "-rc" not in version),
            "choose GitHub, or GitHub and PyPI for a final release")
    sha = revision("HEAD")
    if qualification.startswith("v"):
        require(qualification.startswith(f"v{version}-rc"), "the RC must have the same release number")
        base = check_promotion(qualification)
        release = api(f"releases/tags/{qualification}")
        require(release["prerelease"] and not release["draft"] and release["tag_name"] == qualification,
                "the accepted RC must be a published prerelease")
        print(f"Reusing qualification from {qualification} ({base})", file=sys.stderr)
        # A tag can move between approval and publication. Pin the peeled
        # commit as well, even when a second ancestor has an identical tree.
        qualification = f"{qualification}@{base}"
    else:
        check_run(qualification, "ci", sha)
    if rehearsal != "local":
        check_run(rehearsal, "python-release", sha)
    return f"{MAGIC} {sha} {rehearsal} {qualification} {digest} {channel}"


def plan(version, ref):
    """Ordinary tags take the full path. Invalid reuse requests block publication."""
    values = {"version": version, "python_version": python_version(version), "mode": "build"}
    if ref.startswith("refs/tags/"):
        require(ref == f"refs/tags/v{version}" and revision(ref) == revision("HEAD"),
                "tag does not match checked-out version and commit")
        if git("cat-file", "-t", ref).strip() == b"tag":
            contents = git("for-each-ref", "--format=%(contents)", ref).decode().strip()
        else:
            target, contents = remote_tag(f"v{version}")
            require(target == revision("HEAD"), "tag object does not point to HEAD")
        if MAGIC in contents:
            magic, sha, run, qualification, digest, channel = contents.split()
            require(magic == MAGIC and sha == revision("HEAD"), "stale or malformed release receipt")
            branch = "release/" + ".".join(version.split(".")[:2])
            require(api(f"git/ref/heads/{branch}")["object"]["sha"] == sha, f"{branch} moved")
            evidence = qualification.partition("@")[0]
            require(contents == receipt(version, run, evidence, digest, channel), "receipt changed")
            values.update(mode="local" if run == "local" else "reuse", run=run, digest=digest, channel=channel)
    return values


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for command in ("prepare", "check"):
        sub.add_parser(command).add_argument("rc", help="accepted RC tag")
    verify = sub.add_parser("assets")
    verify.add_argument("directory", type=Path)
    verify.add_argument("--digest")
    bind = sub.add_parser("receipt", help="write the annotated tag message to stdout without tagging")
    bind.add_argument("directory", type=Path)
    bind.add_argument("--rehearsal", required=True, help="Python Release run ID or local for hybrid publication")
    evidence = bind.add_mutually_exclusive_group(required=True)
    evidence.add_argument("--rc", help="accepted RC tag for final promotion")
    evidence.add_argument("--ci", help="release-scope CI run ID for full qualification")
    bind.add_argument("--channel", choices=("github", "github+pypi"), default="github")
    sub.add_parser("published", help="audit the release, asset hashes and retained tags").add_argument("tag")
    sub.add_parser("workflow")
    args = parser.parse_args()
    if args.command == "published":
        _, commit, digest = published(args.tag)
        print(f"{args.tag} {commit} {digest}")
        return
    if args.command in {"check", "prepare"}:
        base = check_promotion(args.rc, prepare=args.command == "prepare")
        print(f"{args.command} succeeded for {args.rc} ({base})")
        return
    version = manifest_version(git("show", "HEAD:Cargo.toml"))
    if args.command == "workflow":
        outputs = plan(version, os.environ["GITHUB_REF"])
        print(outputs)
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            for key, value in outputs.items():
                print(f"{key}={value}", file=output)
        return
    digest = asset_digest(args.directory, version)
    if args.command == "receipt":
        os.environ.setdefault("GITHUB_REPOSITORY", subprocess.check_output(
            ["gh", "repo", "view", "--json", "nameWithOwner", "--jq", ".nameWithOwner"], text=True).strip())
        print(receipt(version, args.rehearsal, args.rc or args.ci, digest, args.channel))
    else:
        if args.digest is not None:
            require(args.digest == digest, "release asset digest does not match the rehearsal")
        print(digest)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as error:
        sys.exit(f"release candidate: {error}")
