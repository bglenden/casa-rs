# SPDX-License-Identifier: LGPL-3.0-or-later
"""Mutable defaults belong to a single call, including live calibration records."""

import pytest

from casars.tasks.private.callibrary import callibrary


@pytest.mark.parametrize("method", ["add", "parsetorec"])
@pytest.mark.parametrize("key", ["obsmap", "fldmap", "spwmap", "antmap"])
def test_calibration_mappings_are_live_only_when_supplied(method, key):
    first = callibrary()
    getattr(first, method)("first.cal")
    previous = first.cld["first.cal"]["0"][key]
    previous.append(9)
    try:
        second = callibrary()
        getattr(second, method)("second.cal")
        assert second.cld["second.cal"]["0"][key] == []
        explicit = []
        getattr(second, method)("second.cal", **{key: explicit})
        explicit.append(4)
        assert second.cld["second.cal"]["1"][key] is explicit
        assert second.cld["second.cal"]["0"][key] == []
    finally:
        previous.pop()
