#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Remove superseded GitHub prereleases and their assets. Never delete Git tags."""

import argparse
import os
import re
import subprocess
import sys

from release_candidate import RC, RELEASE, api, published, remote_tag, require

REPO = "bglenden/casa-rs"


def superseded(row, successor):
    """An RC can only supersede a lower RC number for the same X.Y.Z."""
    old = re.fullmatch(RC, row["tag_name"])
    new = re.fullmatch("v" + RELEASE, successor)
    return bool(old and new and old[1] == new[1] and (new[2] is None or int(old[2]) < int(new[2]))
                and row["prerelease"] and row["published_at"] and not row["draft"] and not row["immutable"])


def candidates(successor):
    # Complete pagination before deleting anything so rows cannot shift between pages.
    page = 1
    found = []
    while True:
        rows = api(f"releases?per_page=100&page={page}")
        found.extend(row for row in rows if superseded(row, successor))
        if len(rows) < 100:
            return found
        page += 1


def retire(successor, apply=False):
    require(os.environ.get("GITHUB_REPOSITORY", REPO) == REPO, "unexpected repository")
    verified = published(successor)
    print(f"Replacement {successor} at {verified[1]}, bundle {verified[2]}", flush=True)
    for row in candidates(successor):
        tag = row["tag_name"]
        original = remote_tag(tag)
        print(f"{tag} at {original[0]} superseded by {successor}", flush=True)
        if not apply:
            continue
        # Refuse to act on a stale listing, an incomplete replacement or a missing source tag.
        require(published(successor) == verified, "replacement release changed")
        path = f"releases/{row['id']}"
        current = api(path)
        require(current["id"] == row["id"] and current["tag_name"] == tag
                and superseded(current, successor), "candidate changed")
        subprocess.run(["gh", "api", "--method", "DELETE", f"repos/{REPO}/{path}"], check=True)
        require(remote_tag(tag) == original, f"source tag changed for {tag}")
        print(f"Removed release {row['id']}, retained {tag}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("successor", help="published tag, such as v1.2.3-rc2 or v1.2.3")
    parser.add_argument("--apply", action="store_true", help="delete the listed releases and assets")
    args = parser.parse_args()
    try:
        retire(args.successor, args.apply)
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as error:
        sys.exit(f"retire RCs: {error}")
