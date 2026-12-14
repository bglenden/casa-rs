"""Render a prepared plotants figure with Matplotlib."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast


def render_plotants(plot: dict[str, Any], workspace: Path) -> None:
    import numpy as np
    from matplotlib import pyplot as plt
    from matplotlib.projections.polar import PolarAxes

    with plt.ioff():
        figure = plt.figure()
        shown = False
        try:
            if plot["logpos"]:
                axis = cast(PolarAxes, figure.add_subplot(1, 1, 1, projection="polar"))
                axis.set_theta_zero_location("N")
                axis.set_theta_direction(-1)
                axis.set_xticklabels([])
                axis.set_yticklabels([])
                axis.grid(False)

                rmin = float(plot["rmin"])
                rmax = float(plot["rmax"])
                angles = np.arange(0, 2.01 * np.pi, 0.01 * np.pi)
                is_vlba = bool(plot.get("is_vlba", False))
                for cr in plot.get("polar_circles", ()):
                    radius = np.ones(len(angles)) * np.log(cr)
                    axis.plot(angles, radius, "k:")
                    inc = (0.1 * 1e8 / cr) if is_vlba else (0.1 * 10000.0 / cr)
                    if cr > 100:
                        for angle in np.arange(inc / 2.0, 2 * np.pi + 0.05, inc):
                            axis.plot([angle, angle], [np.log(0.95 * cr), np.log(1.05 * cr)], "k-")
                    label_text = f"{int(cr / 1000)} km" if cr >= 1000 else f"{int(cr)}m"
                    if not (cr >= 1000 and np.log(cr) >= rmax):
                        angle0 = -20.0 * np.pi / 180.0
                        axis.text(angle0, np.log(cr), label_text, size=8, va="top")
                        axis.text(angle0 + np.pi, np.log(cr), label_text, size=8, va="top")

                for pt in plot["points"]:
                    r_log = float(pt["r"])
                    axis.plot(pt["theta"], r_log, "ko", ms=5, mfc="r")
                    yoff = 0.1 if pt["halign"] == "center" else 0.0
                    axis.text(
                        pt["theta"],
                        r_log + yoff,
                        " " + pt["label"],
                        size=8,
                        va=pt["valign"],
                        ha=pt["halign"],
                        rotation=pt["rotation"],
                        weight="semibold",
                    )
                axis.set_rmax(rmax)
                axis.set_rmin(rmin)
                figure.subplots_adjust(top=0.88)
            else:
                axis = figure.add_subplot(111)
                for pt in plot["points"]:
                    x = float(pt["x"])
                    y = float(pt["y"])
                    axis.plot(x, y, "ro")
                    if pt["halign"] == "center":
                        y -= 10.0
                    axis.text(
                        x,
                        y,
                        " " + pt["label"],
                        size=8,
                        va=pt["valign"],
                        ha=pt["halign"],
                        rotation=pt["rotation"],
                        weight="semibold",
                    )
                axis.set_xlabel(plot["xlabel"])
                axis.set_ylabel(plot["ylabel"])
                axis.margins(0.1, 0.1)

            axis.set_title(plot["title"], {"fontsize": 12})
            figfile = plot.get("figfile")
            if figfile:
                output = workspace / Path(figfile)
                output.parent.mkdir(parents=True, exist_ok=True)
                figure.savefig(output)
            if plot.get("showgui"):
                import matplotlib

                if matplotlib.get_backend().lower() != "agg":
                    plt.show(block=False)
                    shown = True
        finally:
            if not shown:
                plt.close(figure)
