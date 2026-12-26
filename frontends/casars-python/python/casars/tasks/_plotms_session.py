# SPDX-License-Identifier: LGPL-3.0-or-later
"""Isolated stateful PlotMS multi-plot session and overlay execution."""

from __future__ import annotations

import logging
import tempfile
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_LOGGER = logging.getLogger("casars.plotms")

_PRESENTATION_KEYS = (
    "xaxis",
    "yaxis",
    "averagedata",
    "avgchannel",
    "avgtime",
    "customsymbol",
    "symbolshape",
    "symbolsize",
    "symbolcolor",
    "symbolfill",
    "symboloutline",
    "customflaggedsymbol",
    "flaggedsymbolshape",
    "flaggedsymbolsize",
    "flaggedsymbolcolor",
    "flaggedsymbolfill",
    "flaggedsymboloutline",
    "coloraxis",
    "colorizeoverlay",
    "xconnector",
    "timeconnector",
    "plotrange",
    "title",
    "titlefont",
    "xlabel",
    "xaxisfont",
    "ylabel",
    "yaxisfont",
    "showmajorgrid",
    "majorwidth",
    "majorstyle",
    "majorcolor",
    "showminorgrid",
    "minorwidth",
    "minorstyle",
    "minorcolor",
    "showlegend",
    "legendposition",
    "xselfscale",
    "yselfscale",
    "xsharedaxis",
    "ysharedaxis",
    "dpi",
    "width",
    "height",
    "highres",
    "expformat",
    "overwrite",
)

_REPLAY_EXCLUDED_VALUES = frozenset({
    "plotfile",
    "expformat",
    "overwrite",
    "showgui",
    "clearplots",
    "plotindex",
    "gridrows",
    "gridcols",
    "rowindex",
    "colindex",
})


def _copy_value(value: Any) -> Any:
    if isinstance(value, list):
        return list(value)
    if isinstance(value, tuple):
        return tuple(value)
    if isinstance(value, dict):
        return dict(value)
    return value


@dataclass(frozen=True)
class PlotMsSlot:
    """Lightweight recipe for one PlotMS `plotindex` slot (retains no data arrays)."""

    values: dict[str, Any]
    workspace: Path
    options: dict[str, Any]
    cell: tuple[int, int]
    fixed_x: tuple[float, float] | None
    fixed_y: tuple[float, float] | None
    explicit_title: bool
    explicit_xlabel: bool
    explicit_ylabel: bool

    def replay_values(self) -> dict[str, Any]:
        """Explicit task overrides for rendering this slot into a standalone figure payload."""
        replay = {
            key: _copy_value(value)
            for key, value in self.values.items()
            if key not in _REPLAY_EXCLUDED_VALUES
        }
        replay["plotfile"] = ""
        replay["showgui"] = True
        replay["clearplots"] = True
        replay["plotindex"] = 0
        replay["gridrows"] = 1
        replay["gridcols"] = 1
        replay["rowindex"] = 0
        replay["colindex"] = 0
        return replay


class PlotMsSession:
    """Isolated per-context table of active PlotMS `plotindex` slots."""

    def __init__(self) -> None:
        self._slots: list[PlotMsSlot] = []
        self._grid: tuple[int, int] = (1, 1)

    @property
    def num_plots(self) -> int:
        return len(self._slots)

    @property
    def slots(self) -> tuple[PlotMsSlot, ...]:
        return tuple(self._slots)

    @property
    def grid(self) -> tuple[int, int]:
        return self._grid

    def clear(self) -> None:
        self._slots.clear()
        self._grid = (1, 1)

    def resolve_index(self, clearplots: bool, plotindex: int) -> tuple[int, bool]:
        if plotindex < 0:
            raise ValueError("a negative plotindex is not valid.")
        if clearplots and plotindex > 0:
            raise ValueError("a nonzero plotindex is not valid when clearing plots.")
        if clearplots:
            return 0, False
        if plotindex > len(self._slots):
            return len(self._slots), True
        return plotindex, False

    def candidate_slots(self, clearplots: bool, target_index: int, slot: PlotMsSlot) -> list[PlotMsSlot]:
        if clearplots:
            return [slot]
        updated = list(self._slots)
        if target_index < len(updated):
            updated[target_index] = slot
        else:
            updated.append(slot)
        return updated

    def commit(self, slots: list[PlotMsSlot], grid: tuple[int, int]) -> None:
        self._slots = list(slots)
        self._grid = grid


_ACTIVE_SESSION: ContextVar[PlotMsSession | None] = ContextVar("casars_plotms_session", default=None)


def current_plotms_session() -> PlotMsSession:
    """Return the active PlotMS session for the current context, creating one lazily."""
    session = _ACTIVE_SESSION.get()
    if session is None:
        session = PlotMsSession()
        _ACTIVE_SESSION.set(session)
    return session


def reset_plotms_session() -> None:
    """Clear all active PlotMS slots in the current context."""
    session = _ACTIVE_SESSION.get()
    if session is not None:
        session.clear()


@contextmanager
def plotms_session(session: PlotMsSession | None = None) -> Iterator[PlotMsSession]:
    """Run PlotMS calls within an isolated session that cleans up on exit."""
    owned = session is None
    active = PlotMsSession() if session is None else session
    token = _ACTIVE_SESSION.set(active)
    try:
        yield active
    finally:
        if owned:
            active.clear()
        _ACTIVE_SESSION.reset(token)


def build_slot_recipe(
    values: Mapping[str, Any],
    arguments: Mapping[str, Any],
    workspace: Path,
) -> PlotMsSlot:
    """Snapshot a lightweight, array-free recipe for one PlotMS slot."""
    options = {key: _copy_value(arguments[key]) for key in _PRESENTATION_KEYS if key in arguments}
    overrides = {key: _copy_value(value) for key, value in values.items()}
    limits = options.get("plotrange")
    if not isinstance(limits, (list, tuple)):
        import numpy as np

        # Detach views only in the recipe. The native resolver must still validate the original dtype.
        if isinstance(limits, np.ndarray) and limits.ndim == 1 and not np.ma.is_masked(limits):
            limits = limits.tolist()
            options["plotrange"] = overrides["plotrange"] = limits
        else:
            limits = ()
    # Equal endpoints request automatic bounds, as in native plot_limits.
    fixed_x = fixed_y = None
    if len(limits) == 4:
        xmin, xmax, ymin, ymax = map(float, limits)
        if xmin != xmax:
            fixed_x = (xmin, xmax)
        if ymin != ymax:
            fixed_y = (ymin, ymax)
    return PlotMsSlot(
        values=overrides,
        workspace=workspace,
        options=options,
        cell=(int(arguments["rowindex"]), int(arguments["colindex"])),
        fixed_x=fixed_x,
        fixed_y=fixed_y,
        explicit_title=bool(str(arguments.get("title") or "")),
        explicit_xlabel=bool(str(arguments.get("xlabel") or "")),
        explicit_ylabel=bool(str(arguments.get("ylabel") or "")),
    )


def execute_plotms_call(
    values: dict[str, Any],
    arguments: Mapping[str, Any],
    *,
    run_single: Any,
    resolve_surface: Any,
    native_module: Any,
    render_plots: Any,
    require_plotting: Any,
    task_parameter_error: type[Exception],
    task_execution_error: type[Exception],
    task_result_error: type[Exception],
    make_completion: Any,
) -> Any:
    """Execute one public `plotms` call against the active context session."""
    session = current_plotms_session()
    clearplots = bool(arguments["clearplots"])
    requested_index = arguments["plotindex"]
    if isinstance(requested_index, int) and not isinstance(requested_index, bool):
        target_index, clamped = session.resolve_index(clearplots, requested_index)
        if clamped:
            _LOGGER.warning("Invalid plot index, setting to %d", target_index)
            values["plotindex"] = target_index
    else:
        target_index = 0

    workspace = Path.cwd().resolve()
    slot = build_slot_recipe(values, arguments, workspace)
    candidate = session.candidate_slots(clearplots, target_index, slot)
    effective_grid = (max(1, int(arguments["gridrows"])), max(1, int(arguments["gridcols"])))

    if len(candidate) == 1:
        result = run_single("plotms", **values).value
        session.commit(candidate, effective_grid)
        return result

    plotfile = str(arguments.get("plotfile") or "")
    export = str(arguments.get("expformat") or Path(plotfile).suffix.lstrip(".")).lower()
    is_text = bool(plotfile) and export in ("txt", "text")
    show = bool(arguments["showgui"])
    overwrite = bool(arguments["overwrite"])

    if plotfile:
        if export not in ("txt", "text", "png", "jpg", "jpeg", "pdf", "ps"):
            return run_single("plotms", **values).value
        destination = workspace / plotfile
        if destination.exists() and not overwrite:
            raise RuntimeError(
                f"plot file {destination} exists and overwrite is false, cannot write the file"
            )

    if is_text:
        result = run_single("plotms", **values).value
        session.commit(candidate, effective_grid)
        return result

    if plotfile or show:
        require_plotting()

    resolved_latest = resolve_surface("plotms", workspace=workspace, **values)
    native = native_module()

    def _run_slot_native(slot_recipe: PlotMsSlot, payload_path: Path) -> Any:
        resolved_slot = resolve_surface("plotms", workspace=slot_recipe.workspace, **slot_recipe.replay_values())
        slot_values, slot_originals = resolved_slot._task_values()
        reply = native.run_native_task(
            "plotms",
            slot_recipe.workspace,
            slot_values,
            slot_originals,
            {
                "argument_text": resolved_slot._task_argument_text(),
                "plot_payload": payload_path,
                "applycal_value_only": False,
                "bandpass_completed_pages": None,
                "table_write": None,
            },
        )
        if reply.status != "succeeded":
            completion = make_completion("plotms", reply, resolved_slot, slot_recipe.workspace)
            if reply.status == "refused":
                raise task_parameter_error(completion)
            raise task_execution_error(completion)
        return reply

    with tempfile.TemporaryDirectory(prefix="casars-plots-") as directory:
        temp_root = Path(directory)
        # Validate and build the incoming slot first so a failed addition exits
        # immediately without rebuilding earlier slots or mutating the session.
        new_payload = temp_root / f"slot_{target_index}.bin"
        new_payload.touch()
        replies: dict[int, tuple[Any, Path]] = {
            target_index: (_run_slot_native(candidate[target_index], new_payload), new_payload),
        }
        for slot_index, existing in enumerate(candidate):
            if slot_index == target_index:
                continue
            slot_payload = temp_root / f"slot_{slot_index}.bin"
            slot_payload.touch()
            replies[slot_index] = (_run_slot_native(existing, slot_payload), slot_payload)

        merged_payload = temp_root / "arrays.bin"
        slot_inputs = [
            {
                "plot_index": slot_index,
                "cell": list(entry.cell),
                "result": replies[slot_index][0],
                "payload_path": replies[slot_index][1],
                "fixed_x": entry.fixed_x,
                "fixed_y": entry.fixed_y,
                "explicit_title": entry.explicit_title,
                "explicit_xlabel": entry.explicit_xlabel,
                "explicit_ylabel": entry.explicit_ylabel,
            }
            for slot_index, entry in enumerate(candidate)
        ]
        output_path = Path(plotfile) if plotfile else None
        figures = native.compose_plotms_overlay(
            slot_inputs,
            list(effective_grid),
            merged_payload,
            output_path,
            show,
        )
        if plotfile or show:
            slot_options = {slot_index: entry.options for slot_index, entry in enumerate(candidate)}
            try:
                render_plots(
                    figures,
                    merged_payload,
                    workspace,
                    resolved_latest,
                    slot_options=slot_options,
                )
            except Exception as error:
                raise task_result_error(f"plotms plot rendering failed: {error}") from error

    session.commit(candidate, effective_grid)
    return None
