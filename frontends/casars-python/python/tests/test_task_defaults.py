# SPDX-License-Identifier: LGPL-3.0-or-later
"""Mutable defaults belong to a single call, including live calibration records."""

import inspect

import pytest

from casars import tasks
from casars.tasks import _runner
from casars.tasks.private.callibrary import callibrary


@pytest.mark.parametrize(
    "task, parameter, default",
    [
        (tasks.importvla, "archivefiles", []),
        (tasks.simobserve, "mapsize", ["", ""]),
        (tasks.setjy, "fluxdict", {}),
    ],
)
def test_dispatch_cannot_mutate_the_next_calls_defaults(monkeypatch, task, parameter, default):
    calls = []

    def dispatch(name, values, arguments):
        calls.append((values, arguments[parameter]))

    monkeypatch.setattr(_runner, "_dispatch_casa", dispatch)
    task()
    first_values, first = calls[0]
    if isinstance(first, list):
        first.append("changed")
    else:
        first["changed"] = True
    explicit = default.copy()
    task(**{parameter: explicit})
    task()
    _, (supplied, actual), (last_values, last) = calls
    assert parameter not in first_values and parameter not in last_values
    assert supplied[parameter] is actual is explicit
    assert first is not last
    assert explicit == last == inspect.signature(task).parameters[parameter].default == default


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
