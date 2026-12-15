"""CASA tools for casa-rs, under CASA's class names (ADR-0017).

A CASA script changes only its imports::

    from casars.tools import measures, quanta, simulator

    me = measures()
    sm = simulator()
    sm.open("sim.ms")
    sm.setconfig(referencelocation=me.observatory("VLA"), ...)

Each tool is a class in the `casars._core` extension, with CASA's method
names, parameter order and defaults declared in Rust. This module adds only
the module path.
"""

from __future__ import annotations

import importlib
from typing import Any

from .._core import (
    agentflagger,
    atmosphere,
    calanalysis,
    calibrater,
    componentlist,
    coordsys,
    image,
    imagemetadata,
    imagepol,
    imager,
    iterbotsink,
    linearmosaic,
    measures,
    ms,
    msmetadata,
    mstransformer,
    quanta,
    regionmanager,
    simulator,
    singledishms,
    synthesisdeconvolver,
    synthesisimager,
    synthesisimstore,
    synthesismaskhandler,
    synthesisnormalizer,
    synthesisutils,
    table,
    tablerow,
    vpmanager,
    wvr,
)

__all__ = [
    "agentflagger",
    "atmosphere",
    "calanalysis",
    "calibrater",
    "componentlist",
    "coordsys",
    "image",
    "imagemetadata",
    "imagepol",
    "imager",
    "iterbotsink",
    "linearmosaic",
    "measures",
    "ms",
    "msmetadata",
    "mstransformer",
    "quanta",
    "regionmanager",
    "simulator",
    "singledishms",
    "synthesisdeconvolver",
    "synthesisimager",
    "synthesisimstore",
    "synthesismaskhandler",
    "synthesisnormalizer",
    "synthesisutils",
    "table",
    "tablerow",
    "vpmanager",
    "wvr",
]


def __getattr__(name: str) -> Any:
    if name == "msuvbinner":
        return importlib.import_module(".msuvbinner", __name__)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
