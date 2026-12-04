# SPDX-License-Identifier: LGPL-3.0-or-later
"""Internal durable-storage contracts for imaging evidence workloads.

Workload manifests already carry a human-readable ``run.storage_label``.  This
module binds selected labels to machine-enforced storage requirements without
putting dataset-specific path branches in the generic workload runner.
"""

from __future__ import annotations

from dataclasses import dataclass
import os
import pathlib
from typing import Any, Iterable

from perf_paths import SAFE_TO_DELETE_MARKER, configured_root

from .errors import HarnessError


REQUIREMENT_SCHEMA_VERSION = 1
REQUIREMENT_KIND = "imaging_evidence_storage_requirement"
VLASS_ROOT_ENV = "CASA_RS_VLASS_EVIDENCE_ROOT"
VLASS_MINIMUM_FREE_BYTES = 1 << 40
VLASS_FORBIDDEN_PATH_PARTS = ("_tmp_safe_to_delete",)
DRY_EVIDENCE_ROOT = pathlib.Path("/__casa_rs_dry_run__")


@dataclass(frozen=True)
class _StoragePolicy:
    root_env: str
    minimum_free_bytes: int
    forbidden_path_parts: tuple[str, ...]

    def record(self, policy_id: str, *, dry_run: bool = False) -> dict[str, Any]:
        try:
            root = configured_root(
                self.root_env,
                DRY_EVIDENCE_ROOT if dry_run and not os.environ.get(self.root_env) else None,
            )
        except ValueError as error:
            raise HarnessError(f"{policy_id}: {error}") from error
        return {
            "schema_version": REQUIREMENT_SCHEMA_VERSION,
            "kind": REQUIREMENT_KIND,
            "policy_id": policy_id,
            "required_root": str(root),
            "minimum_free_bytes": self.minimum_free_bytes,
            "forbidden_path_parts": list(self.forbidden_path_parts),
        }


# This is contract data owned by the evidence workload, not selection logic in
# the generic runner.  Keep the exact issue boundary and stop threshold stable.
_POLICIES = {
    "vlass-archive": _StoragePolicy(
        root_env=VLASS_ROOT_ENV,
        minimum_free_bytes=VLASS_MINIMUM_FREE_BYTES,
        forbidden_path_parts=VLASS_FORBIDDEN_PATH_PARTS,
    ),
}
_DATASET_POLICY_PREFIXES = {
    "vlass-fragment": "vlass-archive",
}


def requirement_for_storage_label(
    storage_label: str, *, dry_run: bool = False
) -> dict[str, Any] | None:
    """Return an immutable-plan record for a known durable storage label."""

    policy = _POLICIES.get(storage_label)
    return None if policy is None else policy.record(storage_label, dry_run=dry_run)


def requirement_for_workload(
    *, dataset_key: str, storage_label: str, dry_run: bool = False
) -> dict[str, Any] | None:
    """Bind protected dataset families to their manifest storage policy."""

    expected_policy = next(
        (
            policy_id
            for prefix, policy_id in _DATASET_POLICY_PREFIXES.items()
            if dataset_key.startswith(prefix)
        ),
        None,
    )
    if expected_policy is not None and storage_label != expected_policy:
        raise HarnessError(
            f"dataset {dataset_key!r} requires storage policy {expected_policy!r}"
        )
    return requirement_for_storage_label(storage_label, dry_run=dry_run)


def _canonical_requirement(
    value: dict[str, Any] | None, *, dry_run: bool = False,
) -> dict[str, Any] | None:
    if value is None:
        return None
    policy_id = value.get("policy_id")
    if not isinstance(policy_id, str) or policy_id not in _POLICIES:
        raise HarnessError("unknown imaging evidence storage policy")
    expected = _POLICIES[policy_id].record(policy_id, dry_run=dry_run)
    if value != expected:
        raise HarnessError(
            f"imaging evidence storage requirement {policy_id!r} was modified"
        )
    return expected


def disposable_path_reason(
    path: pathlib.Path, forbidden_parts: Iterable[str],
) -> str | None:
    forbidden = sorted(set(forbidden_parts).intersection(path.parts))
    if forbidden:
        return ", ".join(forbidden)
    for ancestor in (path, *path.parents):
        marker = ancestor / SAFE_TO_DELETE_MARKER
        if marker.exists() or marker.is_symlink():
            return str(marker)
    return None


def validate_requirement_paths(
    value: dict[str, Any] | None, *, paths: Iterable[pathlib.Path], dry_run: bool = False
) -> None:
    """Validate evidence paths against a canonical requirement."""

    expected = _canonical_requirement(value, dry_run=dry_run)
    if expected is None:
        return

    required_root = pathlib.Path(expected["required_root"])
    for path in paths:
        if path != required_root and required_root not in path.parents:
            raise HarnessError(
                f"durable evidence path must be under {required_root}: {path}"
            )
        if reason := disposable_path_reason(path, expected["forbidden_path_parts"]):
            raise HarnessError(
                f"durable evidence path is disposable ({reason}): {path}"
            )


def validate_requirement_capacity(
    value: dict[str, Any] | None, *, available_bytes: int
) -> None:
    """Validate current free space against a canonical requirement."""

    expected = _canonical_requirement(value)
    if expected is None:
        return
    minimum_free_bytes = int(expected["minimum_free_bytes"])
    if available_bytes < minimum_free_bytes:
        raise HarnessError(
            f"evidence volume has {available_bytes} free bytes; stop threshold is "
            f"{minimum_free_bytes} bytes"
        )


def resolve_evidence_path(
    requirement: dict[str, Any], value: str, *, dry_run: bool = False
) -> str:
    """Bind a manifest path to its configured root and check symlink targets."""

    path = pathlib.Path(value).expanduser()
    if not path.is_absolute():
        path = pathlib.Path(requirement["required_root"]) / path
    resolved = path.resolve()
    validate_requirement_paths(requirement, paths=(path, resolved), dry_run=dry_run)
    return str(resolved)
