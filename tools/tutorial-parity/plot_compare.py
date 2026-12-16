#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Generate and validate side-by-side visual comparisons of tutorial PNG plots."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from PIL import Image, ImageDraw, ImageFont

PNG_MAGIC = b"\x89PNG"
PADDING = 16
HEADER_HEIGHT = 36
SUBHEADER_HEIGHT = 28
DIVIDER_COLOR = (204, 204, 204)
TEXT_COLOR = (30, 30, 30)
SUBTEXT_COLOR = (70, 70, 70)


def is_valid_png(path: Path) -> bool:
    """Return True if path exists and starts with the PNG magic bytes."""
    if not path.is_file():
        return False
    try:
        with path.open("rb") as handle:
            return handle.read(len(PNG_MAGIC)) == PNG_MAGIC
    except OSError:
        return False


def inspect_png(path: Path) -> dict[str, Any]:
    """Validate a PNG file and check dimensions and non-blank pixel range."""
    if not path.is_file():
        return {"exists": False, "valid": False, "size": None, "non_blank": False}
    if not is_valid_png(path):
        return {"exists": True, "valid": False, "size": None, "non_blank": False}
    try:
        with Image.open(path) as opened:
            img = opened.convert("RGB")
            width, height = img.size
            if width <= 0 or height <= 0:
                return {"exists": True, "valid": False, "size": [width, height], "non_blank": False}
            extrema = img.getextrema()
    except OSError:
        return {"exists": True, "valid": False, "size": None, "non_blank": False}

    non_blank = any(lo != hi for lo, hi in extrema)
    return {
        "exists": True,
        "valid": True,
        "size": [int(width), int(height)],
        "non_blank": bool(non_blank),
    }


def _load_font(size: int) -> ImageFont.ImageFont | ImageFont.FreeTypeFont:
    try:
        return ImageFont.load_default(size=size)
    except TypeError:
        return ImageFont.load_default()


def _resize_to_height(img: Image.Image, target_h: int) -> Image.Image:
    width, height = img.size
    if height == target_h:
        return img
    target_w = max(1, round(width * (target_h / height)))
    resampling = getattr(Image, "Resampling", Image).LANCZOS
    return img.resize((target_w, target_h), resampling)


def render_side_by_side(
    casa_png: Path,
    native_png: Path,
    out_png: Path,
    *,
    title: str,
    left_label: str = "CASA 6.7.6.14",
    right_label: str = "casa-rs",
    max_panel_height: int = 1000,
) -> Path:
    """Render a side-by-side comparison PNG with headers, padding, and divider."""
    with Image.open(casa_png) as c_raw, Image.open(native_png) as n_raw:
        c_rgb = c_raw.convert("RGB")
        n_rgb = n_raw.convert("RGB")

    c_w, c_h = c_rgb.size
    n_w, n_h = n_rgb.size
    target_h = max(1, min(max(c_h, n_h), max_panel_height))
    c_panel = _resize_to_height(c_rgb, target_h)
    n_panel = _resize_to_height(n_rgb, target_h)

    left_w, _ = c_panel.size
    right_w, _ = n_panel.size
    canvas_w = PADDING * 3 + left_w + right_w + 1
    canvas_h = PADDING * 2 + HEADER_HEIGHT + SUBHEADER_HEIGHT + target_h

    canvas = Image.new("RGB", (canvas_w, canvas_h), (255, 255, 255))
    draw = ImageDraw.Draw(canvas)
    title_font = _load_font(20)
    sub_font = _load_font(15)

    draw.text((PADDING, PADDING), title, fill=TEXT_COLOR, font=title_font)

    sub_y = PADDING + HEADER_HEIGHT
    left_x = PADDING
    right_x = PADDING * 2 + left_w + 1
    draw.text((left_x, sub_y), f"{left_label} ({c_w}x{c_h})", fill=SUBTEXT_COLOR, font=sub_font)
    draw.text((right_x, sub_y), f"{right_label} ({n_w}x{n_h})", fill=SUBTEXT_COLOR, font=sub_font)

    img_y = sub_y + SUBHEADER_HEIGHT
    canvas.paste(c_panel, (left_x, img_y))
    canvas.paste(n_panel, (right_x, img_y))

    divider_x = PADDING + left_w + (PADDING // 2)
    draw.line([(divider_x, sub_y), (divider_x, img_y + target_h)], fill=DIVIDER_COLOR, width=2)

    out_png.parent.mkdir(parents=True, exist_ok=True)
    canvas.save(out_png, format="PNG")
    return out_png


def _discover_png_rel_paths(casa_dir: Path, native_dir: Path) -> list[str]:
    rels: set[str] = set()
    for base in (casa_dir, native_dir):
        if base.is_dir():
            for path in base.rglob("*.png"):
                rels.add(path.relative_to(base).as_posix())
    return sorted(rels)


def _format_side_by_side_path(out_png: Path, rel_root: Path | None) -> str:
    if rel_root is None:
        return str(out_png)
    try:
        return out_png.relative_to(rel_root).as_posix()
    except ValueError:
        return str(out_png)


def compare_png_pairs(
    casa_dir: Path,
    native_dir: Path,
    plots_dir: Path,
    rel_paths: list[str] | None = None,
    *,
    rel_root: Path | None = None,
) -> dict[str, dict[str, Any]]:
    """Inspect CASA and native PNG pairs and render side-by-side composites."""
    targets = _discover_png_rel_paths(casa_dir, native_dir) if rel_paths is None else rel_paths
    results: dict[str, dict[str, Any]] = {}
    for rel in targets:
        casa_png = casa_dir / rel
        native_png = native_dir / rel
        casa_info = inspect_png(casa_png)
        native_info = inspect_png(native_png)

        side_by_side: str | None = None
        if casa_info["valid"] and native_info["valid"]:
            safe_stem = Path(rel.replace("/", "__")).stem
            out_png = plots_dir / f"{safe_stem}.side_by_side.png"
            render_side_by_side(casa_png, native_png, out_png, title=rel)
            side_by_side = _format_side_by_side_path(out_png, rel_root)

        passed = bool(
            casa_info["valid"]
            and casa_info["non_blank"]
            and native_info["valid"]
            and native_info["non_blank"]
        )
        results[rel] = {
            "passed": passed,
            "casa_exists": casa_info["exists"],
            "native_exists": native_info["exists"],
            "casa_size": casa_info["size"],
            "native_size": native_info["size"],
            "casa_non_blank": casa_info["non_blank"],
            "native_non_blank": native_info["non_blank"],
            "side_by_side": side_by_side,
        }
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--casa-dir", required=True, type=Path)
    parser.add_argument("--native-dir", required=True, type=Path)
    parser.add_argument("--plots-dir", required=True, type=Path)
    parser.add_argument("--rel-root", type=Path)
    parser.add_argument("--json-out", type=Path)
    args = parser.parse_args()

    report = compare_png_pairs(
        args.casa_dir,
        args.native_dir,
        args.plots_dir,
        rel_root=args.rel_root,
    )
    payload = json.dumps(report, indent=2) + "\n"
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(payload, encoding="utf-8")
    sys.stdout.write(payload)
    return 0 if all(item["passed"] for item in report.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
