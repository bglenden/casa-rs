"""CASA's `msuvbinner` tool submodule."""

from __future__ import annotations

import sys
import types

from .._core import msuvbinner

__all__ = ["msuvbinner"]


class _MsUvbinnerModule(types.ModuleType):
    def __call__(self, *args: object, **kwargs: object) -> msuvbinner:
        return msuvbinner(*args, **kwargs)


sys.modules[__name__].__class__ = _MsUvbinnerModule
