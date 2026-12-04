"""Configured benchmark and scratch paths."""

from __future__ import annotations

import os
import pathlib
import shutil


ARTIFACT_ROOT_ENV = "CASA_RS_IMPERF_ARTIFACT_ROOT"
DATA_ROOT_ENV = "CASA_RS_IMPERF_DATA_ROOT"
FALLBACK_ARTIFACT_ROOT = pathlib.Path("target/imperformance-artifacts")
SAFE_TO_DELETE_MARKER = "README_SAFE_TO_DELETE.txt"


def default_artifact_root() -> pathlib.Path:
    """Return the default root for large generated ImPerformance artifacts."""

    configured = os.environ.get(ARTIFACT_ROOT_ENV)
    if configured:
        return pathlib.Path(configured).expanduser()
    return FALLBACK_ARTIFACT_ROOT


def artifact_path(*parts: str) -> pathlib.Path:
    """Return a path under the default artifact root."""

    path = default_artifact_root()
    for part in parts:
        path /= part
    return path


def configured_root(env: str, explicit: pathlib.Path | None) -> pathlib.Path:
    """Resolve an explicitly selected storage root."""

    if explicit is None:
        value = os.environ.get(env)
        if not value:
            raise ValueError(f"set {env} or supply the root on the command line")
        explicit = pathlib.Path(value)
    return explicit.expanduser().resolve()


def require_free_space(root: pathlib.Path, required_bytes: int) -> None:
    """Preflight a new or existing directory on its actual filesystem."""

    for path in (root, *root.parents):
        if path.exists():
            if not path.is_dir():
                raise ValueError(f"staging path is not a directory: {path}")
            available = shutil.disk_usage(path).free
            if available < required_bytes:
                raise ValueError(
                    f"{path} has {available} free bytes; staging needs "
                    f"at least {required_bytes} bytes"
                )
            return


def mark_safe_to_delete(root: pathlib.Path) -> None:
    """Create a marker documenting that generated artifacts may be removed."""

    root.mkdir(parents=True, exist_ok=True)
    marker = root / SAFE_TO_DELETE_MARKER
    if marker.exists():
        return
    marker.write_text(
        "This directory contains generated casa-rs ImPerformance artifacts.\n"
        "It is safe to delete when no benchmark run is actively using it.\n"
        "Recreate the contents by rerunning the relevant suites/perf/imager command.\n",
        encoding="utf-8",
    )
