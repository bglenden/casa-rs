"""Download and refresh CASA measures and runtime data for casa-rs."""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from . import _core

StrPath = str | os.PathLike[str]

__all__ = [
    "MeasuresUpdateResult",
    "default_measures_path",
    "update_measures",
    "main",
]


@dataclass(frozen=True)
class MeasuresUpdateResult:
    """Result returned by `update_measures`."""

    path: Path
    """Installed measures data root directory."""

    casarundata_version: str
    """Archive filename of the installed `casarundata` bundle."""

    measures_version: str
    """Archive filename of the overlaid `WSRT_Measures` bundle."""

    measures_site: str
    """Resolved mirror URL from which the measures overlay was fetched."""

    previous_path: Path | None = None
    """Location of the retained previous tree, if the updater replaced one."""


def default_measures_path() -> Path:
    """Return the default destination for CASA measures runtime data.

    Uses `CASA_RS_MEASURESPATH` when set and non-empty; otherwise returns
    `~/.casa/data`.
    """

    return Path(_core.default_measures_path())


def update_measures(
    path: StrPath | None = None,
    *,
    casarundata_site: str | None = None,
    measures_sites: Sequence[str] | None = None,
) -> MeasuresUpdateResult:
    """Download or refresh CASA measures and runtime data into `path`.

    The destination must be missing, empty, or managed by this updater.
    A refresh keeps the previous tree at `previous_path`, including any
    local additions or edits.

    Args:
        path: Destination directory. When omitted, defaults to
            `default_measures_path()` (`CASA_RS_MEASURESPATH` or `~/.casa/data`).
        casarundata_site: Optional mirror URL for `casarundata-*.tar.gz`
            archives.
        measures_sites: Optional sequence of mirror URLs (tried in order) for
            `WSRT_Measures_*.ztar` overlays.

    Returns:
        Installed path and archive version metadata.

    Raises:
        TypeError: If `measures_sites` is passed as a single `str` or `bytes`.
        ValueError: If `measures_sites` is empty.
        RuntimeError: If downloading, extracting, or installing fails.
    """

    if isinstance(measures_sites, (str, bytes)):
        raise TypeError(
            "measures_sites must be a sequence of URL strings, not a single string"
        )

    target = os.fspath(path) if path is not None else None
    sites = list(measures_sites) if measures_sites is not None else None
    raw = _core.update_measures(
        target,
        casarundata_site=casarundata_site,
        measures_sites=sites,
    )
    previous = raw["previous_path"]
    return MeasuresUpdateResult(
        path=Path(raw["path"]),
        casarundata_version=raw["casarundata_version"],
        measures_version=raw["measures_version"],
        measures_site=raw["measures_site"],
        previous_path=Path(previous) if previous is not None else None,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="casars-update-measures",
        description=(
            "Download or refresh CASA measures and runtime data "
            "(including ephemerides, IERS tables, and alma/simmos antenna "
            "configurations) for casa-rs."
        ),
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help=(
            "Destination directory for the measures data tree "
            "(default: $CASA_RS_MEASURESPATH or ~/.casa/data)."
        ),
    )
    parser.add_argument(
        "--casarundata-site",
        default=None,
        help="Override mirror URL for casarundata-*.tar.gz archives.",
    )
    parser.add_argument(
        "--measures-site",
        action="append",
        dest="measures_sites",
        default=None,
        help=(
            "Override mirror URL for WSRT_Measures_*.ztar overlays "
            "(may be passed more than once)."
        ),
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for the `casars-update-measures` command."""

    args = _build_parser().parse_args(argv)
    try:
        target = args.data_dir if args.data_dir is not None else default_measures_path()
        print(f"Updating CASA measures data in {target}...", flush=True)
        result = update_measures(
            target,
            casarundata_site=args.casarundata_site,
            measures_sites=args.measures_sites,
        )
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    print(f"Installed: {result.path}")
    if result.previous_path is not None:
        print(f"Previous data retained at: {result.previous_path}")
    print(f"casarundata: {result.casarundata_version}")
    print(f"measures: {result.measures_version}")
    print(f"site: {result.measures_site}")
    return 0


if __name__ == "__main__":  # pragma: no cover - script entrypoint
    raise SystemExit(main())
