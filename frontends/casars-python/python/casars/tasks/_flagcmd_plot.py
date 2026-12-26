"""Render flagcmd action='plot' PNG pages with matplotlib."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any


def render_flagcmd(plot: Mapping[str, Any], workspace: Path) -> None:
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    plotfiles = [str(p) for p in plot.get("plotfiles", [])]
    if not plotfiles:
        return
    antennas = [str(a) for a in plot.get("antennas", [])]
    entries = list(plot.get("entries", []))
    start = float(plot.get("ms_start_mjd_s", 0.0))
    end = float(plot.get("ms_end_mjd_s", 0.0))
    if not (end > start):
        end = start + 1.0

    per_page = 28
    pages = max(1, (len(antennas) + per_page - 1) // per_page)
    for page_idx, raw_path in enumerate(plotfiles[:pages]):
        target = Path(raw_path)
        if not target.is_absolute():
            target = workspace / target
        target.parent.mkdir(parents=True, exist_ok=True)

        chunk = antennas[page_idx * per_page : (page_idx + 1) * per_page] or ["ALL"]
        ant_index = {name: idx for idx, name in enumerate(chunk)}
        fig = Figure(figsize=(10, max(4, 0.35 * len(chunk) + 1.5)))
        FigureCanvasAgg(fig)
        ax = fig.subplots()
        for entry in entries:
            reason = str(entry.get("reason", "") or "")
            t0 = float(entry.get("time", start))
            dt = max(float(entry.get("interval", 0.0)), (end - start) * 0.005)
            ant_str = str(entry.get("antenna", "") or "").strip()
            targets = (
                [p.strip().removesuffix("&&*") for p in ant_str.split(",") if p.strip()]
                if ant_str
                else ["ALL"]
            )
            for ant in targets:
                if ant in ant_index:
                    y = ant_index[ant]
                    ax.plot([t0 - 0.5 * dt, t0 + 0.5 * dt], [y, y], lw=3, label=reason or None)
        ax.set_yticks(range(len(chunk)))
        ax.set_yticklabels(chunk)
        ax.set_xlim(start, end)
        ax.set_xlabel("Time (MJD s)")
        ax.set_ylabel("Antenna")
        ax.set_title("Flag Commands")
        fig.tight_layout()
        fig.savefig(target, dpi=100)
