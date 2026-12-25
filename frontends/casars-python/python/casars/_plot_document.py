"""Draw native plot documents; all scientific preparation belongs to Rust."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import numpy as np


def array_view(payload: Any, descriptor: Mapping[str, Any]) -> np.ndarray:
    """Map a Rust-validated little-endian view without copying its bytes."""

    dtype = {"f32_le": np.dtype("<f4"), "f64_le": np.dtype("<f8")}[descriptor["dtype"]]
    return np.ndarray(
        tuple(descriptor["shape"]),
        dtype=dtype,
        buffer=payload,
        offset=descriptor["offset_bytes"],
        strides=tuple(descriptor["strides_bytes"]) or None,
    )


def render_document(document: Mapping[str, Any], *, payload: Any = None, figure: Any = None, use_native_limits: bool = True, axes: Any = None, preserve_titles: bool = False):
    """Return editable Matplotlib figures from native-prepared artists."""

    from matplotlib import pyplot as plt

    if axes is not None:
        if len(axes) != len(document["panels"] or [document]):
            raise ValueError("one supplied axes is required for each panel")
        if figure is None:
            figure = axes[0].figure
        if any(axis.figure is not figure for axis in axes):
            raise ValueError("supplied axes must belong to the supplied figure")
    owned = figure is None
    if owned:
        figure = plt.figure()
    try:
        return _render_document(document, payload, figure, use_native_limits, axes, preserve_titles)
    except BaseException:
        if owned:
            plt.close(figure)
        raise


def _render_document(document, payload, figure, use_native_limits, axes, preserve_titles):
    panels = document["panels"] or [document]
    layout = document.get("layout") or {}
    rows, columns = layout.get("rows", len(panels)), layout.get("columns", 1)
    first_panel = layout.get("first_panel")
    supplied_axes = axes is not None
    if axes is None:
        row, column = first_panel or (0, 0)
        start = row * columns + column + 1
        axes = [
            figure.add_subplot(
                rows,
                columns,
                cell[0] * columns + cell[1] + 1
                if (cell := panel.get("grid_cell")) is not None
                else start + index,
            )
            for index, panel in enumerate(panels)
        ]
    for panel, axis in zip(panels, axes, strict=True):
        ordinates = panel.get("axes", ())[1:]
        targets, ordinate_axes = {}, []
        for index, ordinate in enumerate(ordinates):
            target = axis if index == 0 else axis.twinx()
            if ordinate.get("draws_on_trailing_edge"):
                target.yaxis.tick_right()
                target.yaxis.set_label_position("right")
            ordinate_axes.append(target)
            if "id" in ordinate:
                targets[ordinate["id"]] = target
        for layer in panel["layers"]:
            _draw_layer(figure, targets.get(layer.get("y_axis_id"), axis), layer, payload,
                        native_bounds=use_native_limits and bool(panel.get("axes")))
        for annotation in panel.get("annotations", ()):
            style = annotation.get("style") or {}
            kwargs = {}
            if style.get("axes_relative"):
                kwargs["transform"] = axis.transAxes
            for field, keyword in (("horizontal_alignment", "ha"), ("vertical_alignment", "va"), ("font_size", "fontsize")):
                if style.get(field) is not None:
                    kwargs[keyword] = style[field]
            if style.get("background"):
                kwargs["bbox"] = {"facecolor": style["background"], "alpha": 0.7}
            axis.text(annotation["x"], annotation["y"], annotation["text"], **kwargs)
        font = {} if layout.get("font_size") is None else {"fontsize": layout["font_size"]}
        title_font = font if panel.get("title_font_size") is None else {"fontsize": panel["title_font_size"]}
        if not preserve_titles:
            axis.set_title(panel.get("title", ""), **title_font)
        if panel.get("frame_visible") is not None:
            axis.set_frame_on(panel["frame_visible"])
        if font:
            axis.tick_params(labelsize=layout["font_size"])
        if panel.get("axes"):
            x = panel["axes"][0]
            axis.set_xlabel(x["label"], **font)
            if use_native_limits:
                axis.set_xlim(x["lower"], x["upper"])
            axis.set_xscale(_matplotlib_scale(x))
        for y, target in zip(ordinates, ordinate_axes, strict=True):
            target.set_ylabel(y["label"], **font)
            if use_native_limits:
                target.set_ylim(y["lower"], y["upper"])
            target.set_yscale(_matplotlib_scale(y))
        aspect = panel.get("aspect") or layout.get("aspect")
        if aspect == "equal_data_limits":
            if panel.get("axes"):
                axis.set_aspect("equal", adjustable="datalim")
            else:
                # With no native bounds, CASA's axis('equal') also restores
                # autoscaling after a caller explicitly fixed both limits.
                axis.axis("equal")
        elif aspect:
            axis.set_aspect(aspect)
        if document["show_legend"] and len(panel["layers"]) > 1:
            axis.legend()
    if not supplied_axes and first_panel is None:
        figure.suptitle(document.get("title", ""))
    if layout.get("margins"):
        left, right, bottom, top, wspace, hspace = layout["margins"]
        figure.subplots_adjust(left=left, right=right, bottom=bottom, top=top, wspace=wspace, hspace=hspace)
    return figure, axes[0] if len(axes) == 1 else axes


def _matplotlib_scale(axis):
    scale = axis.get("scale", "linear")
    return "linear" if isinstance(scale, Mapping) else scale


def render_current(document, payload_path, preserve_title=False):
    """Draw one native simutil panel on Matplotlib's current axes."""

    from matplotlib import pyplot as plt

    axis = plt.gca()
    payload = np.memmap(payload_path, dtype="u1", mode="r")
    render_document(document, payload=payload, figure=axis.figure, axes=[axis], preserve_titles=preserve_title)


_MARKER_BATCH = 1_000_000


def _batched_markers(axis, x, y, **style):
    """Keep one styled legend entry while drawing every mapped point in order."""

    from matplotlib.lines import Line2D

    class BatchedMarkers(Line2D):
        def draw(self, renderer):
            # Line2D copies its inputs and caches the transformed path. Keep
            # those allocations local to a single batch, including on redraw.
            try:
                for start in range(0, len(x), _MARKER_BATCH):
                    self.set_data(x[start:start + _MARKER_BATCH], y[start:start + _MARKER_BATCH])
                    super().draw(renderer)
            finally:
                self.set_data([], [])
                self.recache()
                self.stale = False

        def get_data(self, orig=True):
            # PlotMS custom mesh fills also use the original marker positions.
            return x, y

    # Ask the axes to apply its configured property cycle, without giving
    # Matplotlib the full arrays. Plot documents already carry axis limits.
    prototype, = axis.plot([], [], **style)
    prototype.remove()
    line = BatchedMarkers([], [])
    line.update_from(prototype)
    line.set_label(prototype.get_label())
    line.set_gid(prototype.get_gid())
    axis.add_line(line)
    # PlotMS adjusts margins on shared axes before the first draw. Give
    # Matplotlib the same finite data limits as a single, unbatched line.
    for start in range(0, len(x), _MARKER_BATCH):
        stop = start + _MARKER_BATCH
        axis.update_datalim(np.column_stack((x[start:stop], y[start:stop])))


def _draw_layer(figure, axis, layer, payload, *, native_bounds=False):
    from matplotlib.patches import Circle

    data = layer.get("data")
    style = layer.get("style") or {}
    color = style.get("color")
    if data and data["kind"] == "image":
        image = axis.imshow(
            array_view(payload, data["pixels"]), extent=data["extent"],
            vmin=data["range"][0], vmax=data["range"][1], cmap=data["color_map"],
            interpolation=data["interpolation"], origin=data["origin"],
        )
        if data["color_bar"]:
            bar = figure.colorbar(image, ax=axis, pad=0)
            if data.get("color_bar_font_size") is not None:
                bar.ax.tick_params(labelsize=data["color_bar_font_size"])
        return
    if data:
        x, y = array_view(payload, data["x"]), array_view(payload, data["y"])
    else:
        x, y = layer["x_values"], layer["y_values"]
    if data and data["kind"] == "circles":
        radii = array_view(payload, data["radii"])
        box = None
        if data.get("anchored"):
            from matplotlib.offsetbox import AuxTransformBox

            box = AuxTransformBox(axis.transData)
            box.set_alpha(0.7)
        for xc, yc, radius in zip(x, y, radii, strict=True):
            circle_color = {"facecolor": color} if data["filled"] else {"edgecolor": color}
            circle = Circle((xc, yc), radius=radius, fill=data["filled"], linewidth=layer["line_width"], **circle_color)
            if box is None:
                axis.add_patch(circle)
            else:
                box.add_artist(circle)
        if box is not None:
            from matplotlib.offsetbox import AnchoredOffsetbox

            anchored = AnchoredOffsetbox(loc="lower left", pad=0.2, borderpad=0, child=box, frameon=False)
            anchored.set_alpha(0.7)
            axis.add_artist(anchored)
        return
    if layer["kind"] == "interval":
        for start, end, lane in zip(layer["interval_x_start"], layer["interval_x_end"], layer["interval_y"], strict=True):
            axis.plot([start, end], [lane, lane], color=color, linewidth=layer["line_width"])
    elif data or layer["kind"] == "line":
        plot = axis.plot
        if (native_bounds and data and data["kind"] == "points" and layer["kind"] == "scatter"
                and not style.get("line_style") and len(x) > _MARKER_BATCH):
            from functools import partial

            plot = partial(_batched_markers, axis)
        plot(
            x, y, label=layer["title"], color=color, gid=layer.get("id"),
            marker=style.get("marker") or "None",
            linestyle=style.get("line_style") or ("-" if layer["kind"] == "line" else "None"),
            linewidth=layer["line_width"], alpha=layer["opacity"],
        )
    else:
        axis.scatter(x, y, label=layer["title"], s=layer["symbol_size"], color=color, alpha=layer["opacity"])
