#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Fetch a CASA Guide MediaWiki page and convert it to Jupytext py:percent format.

Preserves all explanatory prose, section headings, formulas, tables, and notes
from the source CASA Guide web page inside ``# %% [markdown]`` cells, while
converting ``lang="python"`` blocks into ``# %%`` code cells and keeping bash
or logger blocks inside fenced Markdown blocks so the output is valid Python.
"""

from __future__ import annotations

import argparse
import html
import json
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode
from urllib.request import urlopen

CASAGUIDES_API = "https://casaguides.nrao.edu/api.php?"
CASAGUIDES_BASE = "https://casaguides.nrao.edu/index.php/"
SPDX_HEADER = "# SPDX-License-Identifier: LGPL-3.0-or-later"


def fetch_page_json(page: str | None = None, oldid: int | None = None, timeout: int = 30) -> dict[str, Any]:
    """Fetch parsed MediaWiki JSON (wikitext, revid, title) from casaguides.nrao.edu."""
    if not page and oldid is None:
        raise ValueError("Specify either page or oldid")
    params: dict[str, Any] = {
        "action": "parse",
        "prop": "wikitext|revid|displaytitle",
        "format": "json",
        "redirects": 1,
    }
    if oldid is not None:
        params["oldid"] = int(oldid)
    else:
        params["page"] = page
    with urlopen(CASAGUIDES_API + urlencode(params), timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    if "error" in payload:
        raise RuntimeError(f"MediaWiki API error: {payload['error']}")
    return payload


def _wiki_link(target: str, label: str | None = None) -> str:
    target = target.strip()
    if target.lower().startswith("category:"):
        return ""
    if target.lower().startswith(("file:", "image:")):
        filename = target.split(":", 1)[1].split("|", 1)[0].strip()
        return f"*[Guide figure: {filename}]({CASAGUIDES_BASE}{quote('File:' + filename)})*"
    anchor = ""
    if "#" in target:
        page_part, frag = target.split("#", 1)
        anchor = "#" + frag.replace(" ", "_")
    else:
        page_part = target
    url = CASAGUIDES_BASE + quote(page_part.replace(" ", "_"), safe="/:") + anchor
    text = (label or target).strip()
    return f"[{text}]({url})"


def _convert_template(inner: str) -> str:
    name = inner.split("|", 1)[0].strip()
    low = name.lower()
    if low.startswith("carta"):
        return "> *Note (original guide): CARTA / interactive viewer setup omitted in headless Python; see the source CASA Guide for GUI visualization details.*"
    if low.startswith("checked"):
        return f"*(Verified upstream for CASA {name.split(None, 1)[-1]})*"
    # Common task link templates like {{tclean_6.6.6}}, {{imhead_6.6.6}}, {{immath}}
    task_match = re.match(r"^([a-zA-Z0-9_]+?)(?:_\d+(?:\.\d+)*)?$", name)
    if task_match:
        return f"`{task_match.group(1)}`"
    return f"`{name}`"


def _convert_table(block: str) -> str:
    """Convert a simple MediaWiki table `{| ... |}` to Markdown or readable paragraphs."""
    lines = block.strip().splitlines()
    rows: list[list[str]] = []
    cur: list[str] = []
    for raw in lines[1:-1]:
        s = raw.strip()
        if s.startswith("|-"):
            if cur:
                rows.append(cur)
                cur = []
        elif s.startswith("|+") or not s:
            continue
        elif s.startswith(("!", "|")):
            sep = "!!" if s.startswith("!") and "!!" in s else "||"
            parts = s.lstrip("!|").split(sep)
            for p in parts:
                # Strip cell attributes like `width="50%" | content`
                if "|" in p and not p.strip().startswith("[["):
                    attr, rest = p.split("|", 1)
                    if "=" in attr or "px" in attr or "style" in attr:
                        p = rest
                cur.append(_convert_inline(p.replace("<br>", " ").replace("<br/>", " ").strip()))
        else:
            if cur:
                cur[-1] = (cur[-1] + " " + _convert_inline(s)).strip()
    if cur:
        rows.append(cur)
    if not rows:
        return ""
    width = max(len(r) for r in rows)
    norm = [r + [""] * (width - len(r)) for r in rows]
    out = [
        "| " + " | ".join(norm[0]) + " |",
        "| " + " | ".join(["---"] * width) + " |",
    ]
    for r in norm[1:]:
        out.append("| " + " | ".join(r) + " |")
    return "\n".join(out)


def _convert_inline(text: str) -> str:
    text = html.unescape(text)
    text = re.sub(r"<br\s*/?>", "  \n", text, flags=re.IGNORECASE)
    text = re.sub(r"</?(?:tt|code)>", "`", text, flags=re.IGNORECASE)
    text = re.sub(r"<sup>(.*?)</sup>", r"^{\1}", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"<sub>(.*?)</sub>", r"_{\1}", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"<b>(.*?)</b>", r"**\1**", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"<i>(.*?)</i>", r"*\1*", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"<font[^>]*>(.*?)</font>", r"\1", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"<center>(.*?)</center>", r"\1", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"<span[^>]*>(.*?)</span>", r"\1", text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r"\{\{([^{}]+)\}\}", lambda m: _convert_template(m.group(1)), text)
    text = re.sub(
        r"\[\[([^\[\]|]+)(?:\|([^\[\]]+))?\]\]",
        lambda m: _wiki_link(m.group(1), m.group(2)),
        text,
    )
    # External links: [https://... label] and bare [https://...]
    text = re.sub(r"\[(https?://[^\s\]]+)\s+([^\]]+)\]", r"[\2](\1)", text)
    text = re.sub(r"\[(https?://[^\s\]]+)\]", r"<\1>", text)
    # MediaWiki bold/italic
    text = re.sub(r"'''(.*?)'''", r"**\1**", text)
    text = re.sub(r"''(.*?)''", r"*\1*", text)
    return text


def _convert_prose_block(prose: str) -> str:
    # Protect inline/display math before line formatting
    math_tokens: list[str] = []

    def _keep_math(m: re.Match[str]) -> str:
        body = m.group(1).strip()
        token = f"@@MATH_{len(math_tokens)}@@"
        math_tokens.append(f"$${body}$$" if "\n" in body else f"${body}$")
        return token

    prose = re.sub(r"<math[^>]*>(.*?)</math>", _keep_math, prose, flags=re.IGNORECASE | re.DOTALL)

    # Protect MediaWiki tables
    table_tokens: list[str] = []

    def _keep_table(m: re.Match[str]) -> str:
        token = f"\n@@TABLE_{len(table_tokens)}@@\n"
        table_tokens.append(_convert_table(m.group(0)))
        return token

    prose = re.sub(r"\{\|.*?\|\}", _keep_table, prose, flags=re.DOTALL)

    out_lines: list[str] = []
    for raw_line in prose.splitlines():
        line = raw_line.rstrip()
        heading = re.match(r"^(={1,6})\s*(.*?)\s*\1\s*$", line)
        if heading:
            level = "#" * max(2, len(heading.group(1)))
            out_lines.append(f"{level} {_convert_inline(heading.group(2)).strip()}")
            continue
        bullet = re.match(r"^(\*+)\s+(.*)$", line)
        if bullet:
            indent = "  " * (len(bullet.group(1)) - 1)
            out_lines.append(f"{indent}- {_convert_inline(bullet.group(2))}")
            continue
        numbered = re.match(r"^(#+)\s+(.*)$", line)
        if numbered:
            indent = "  " * (len(numbered.group(1)) - 1)
            out_lines.append(f"{indent}1. {_convert_inline(numbered.group(2))}")
            continue
        if line.strip().startswith("@@TABLE_"):
            out_lines.append(line.strip())
            continue
        out_lines.append(_convert_inline(line))

    rendered = "\n".join(out_lines)
    for idx, val in enumerate(table_tokens):
        rendered = rendered.replace(f"@@TABLE_{idx}@@", val)
    for idx, val in enumerate(math_tokens):
        rendered = rendered.replace(f"@@MATH_{idx}@@", val)
    rendered = re.sub(r"\n{3,}", "\n\n", rendered).strip()
    return rendered


def _format_markdown_cell(markdown: str) -> str:
    lines = ["# %% [markdown]"]
    for line in markdown.splitlines():
        lines.append(f"# {line}" if line else "#")
    return "\n".join(lines)


def wikitext_to_jupytext(
    wikitext: str,
    *,
    title: str,
    page_url: str,
    oldid: int,
) -> str:
    """Convert MediaWiki wikitext into a Jupytext py:percent Python script."""
    # Strip hidden MediaWiki HTML comments before tokenizing code blocks.
    wikitext = re.sub(r"<!--.*?-->", "", wikitext, flags=re.DOTALL)
    # Tokenize <source>/<syntaxhighlight>/<pre> blocks so inner === or * lines are untouched.
    pattern = re.compile(
        r"<(?P<tag>source|syntaxhighlight|pre)(?P<attrs>[^>]*)>(?P<body>.*?)</(?P=tag)>",
        flags=re.IGNORECASE | re.DOTALL,
    )
    segments: list[tuple[str, str, str]] = []
    pos = 0
    for match in pattern.finditer(wikitext):
        if match.start() > pos:
            segments.append(("prose", "", wikitext[pos : match.start()]))
        tag = match.group("tag").lower()
        attrs = match.group("attrs") or ""
        body = html.unescape(match.group("body")).strip("\n")
        lang_match = re.search(r'lang\s*=\s*["\']?([a-zA-Z0-9_+-]+)', attrs, re.IGNORECASE)
        lang = lang_match.group(1).lower() if lang_match else ("text" if tag == "pre" else "python")
        if tag in ("source", "syntaxhighlight") and lang == "python":
            segments.append(("python", lang, body))
        else:
            segments.append(("fenced", lang, body))
        pos = match.end()
    if pos < len(wikitext):
        segments.append(("prose", "", wikitext[pos:]))

    # Merge adjacent prose and non-python fenced blocks into markdown cells,
    # keeping python code blocks as `# %%` code cells.
    cells: list[tuple[str, str]] = []
    md_buffer: list[str] = []

    def flush_md() -> None:
        text = "\n\n".join(part for part in md_buffer if part.strip()).strip()
        if text:
            cells.append(("markdown", text))
        md_buffer.clear()

    for kind, lang, content in segments:
        if kind == "prose":
            converted = _convert_prose_block(content)
            if converted:
                md_buffer.append(converted)
        elif kind == "fenced":
            fence_lang = "bash" if lang in ("bash", "sh", "shell") else "text"
            md_buffer.append(f"```{fence_lang}\n{content}\n```")
        elif kind == "python":
            flush_md()
            if content.strip():
                cells.append(("code", content))
    flush_md()

    header = "\n".join(
        [
            "# ---",
            "# jupyter:",
            "#   jupytext:",
            "#     formats: py:percent",
            "#     text_representation:",
            "#       extension: .py",
            "#       format_name: percent",
            "#       format_version: '1.3'",
            "#   kernelspec:",
            "#     display_name: Python 3",
            "#     language: python",
            "#     name: python3",
            "# ---",
            "",
            SPDX_HEADER,
            f'"""{title} (CASA Guide oldid={oldid})."""',
            "",
        ]
    )

    attribution = "\n".join(
        [
            f"# {title}",
            "",
            f"> **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [{title}]({page_url}) (revision `oldid={oldid}`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`) or convert to a notebook via `jupytext --to ipynb`.",
        ]
    )

    rendered_cells = [_format_markdown_cell(attribution)]
    for kind, body in cells:
        if kind == "markdown":
            rendered_cells.append(_format_markdown_cell(body))
        else:
            rendered_cells.append("# %%\n" + body)

    return header + "\n\n".join(rendered_cells) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--page", help="MediaWiki page title, e.g. First_Look_at_Imaging")
    parser.add_argument("--oldid", type=int, help="Optional pinned MediaWiki revision ID")
    parser.add_argument("--wikitext-json", type=Path, help="Read previously fetched parse JSON instead of network")
    parser.add_argument("--save-wikitext", type=Path, help="Optional path to save fetched parse JSON")
    parser.add_argument("--out", type=Path, required=True, help="Output Jupytext .py path")
    args = parser.parse_args()

    if args.wikitext_json is not None:
        payload = json.loads(args.wikitext_json.read_text(encoding="utf-8"))
    else:
        payload = fetch_page_json(page=args.page, oldid=args.oldid)
        if args.save_wikitext is not None:
            args.save_wikitext.parent.mkdir(parents=True, exist_ok=True)
            args.save_wikitext.write_text(json.dumps(payload, indent=1) + "\n", encoding="utf-8")

    parsed = payload["parse"]
    title = re.sub(r"<[^>]+>", "", parsed.get("displaytitle") or parsed["title"]).strip()
    revid = int(parsed["revid"])
    slug = parsed["title"].replace(" ", "_")
    page_url = f"https://casaguides.nrao.edu/index.php?title={quote(slug)}&oldid={revid}"
    text = wikitext_to_jupytext(parsed["wikitext"]["*"], title=title, page_url=page_url, oldid=revid)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(text, encoding="utf-8")
    print(f"Wrote {args.out} (title={title!r}, oldid={revid})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
