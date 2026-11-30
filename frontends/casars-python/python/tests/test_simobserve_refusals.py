"""CASA 6.7.6.14's simobserve type refusals (#1099)."""

import json
from pathlib import Path

import pytest

from casars import tasks


CASES = json.loads((Path(__file__).parent / "data" / "casa_simobserve_refusals.json").read_text())


@pytest.mark.parametrize("case", [case for case in CASES if case["type"] == "AssertionError"])
def test_integer_type_refusal_matches_casa(case: dict) -> None:
    # casa-rs raises TypeError for invalid parameter types by the #931 decision.
    with pytest.raises(TypeError) as error:
        tasks.simobserve(**case["args"])
    assert str(error.value) == case["message"]


@pytest.mark.parametrize("values, diagnostic", [
    ({"obsmode": ""}, "obsmode='int'"),
    (dict(obsmode="sd", graphics="file", thermalnoise="tsys-manual"), "Tsys thermal noise on interferometric"),
    (dict(obsmode="", sdantlist="aca.tp.cfg", thermalnoise="tsys-manual"), "interferometric observation"),
    ({"leakage": 0.01}, "leakage=0"),
    (dict(obsmode="", sdantlist="", thermalnoise="tsys-manual", graphics="screen"), "graphics='none'"),
    (dict(obsmode="", sdantlist="", thermalnoise="tsys-atm", graphics="both"), "graphics='none'"),
    ({"obsmode": "sd", "graphics": "screen"}, "graphics='none' or 'file'"),
    ({"obsmode": "sd", "graphics": "file", "thermalnoise": "tsys-atm"}, "Tsys thermal noise on interferometric"),
    ({"graphics": "file", "thermalnoise": "tsys-atm", "leakage": 0.01}, "leakage=0"),
])
def test_msv4_incompatible_options_refuse_before_the_project(tmp_path, monkeypatch, values, diagnostic):
    from casars.tasks import _runner

    def renderer_unavailable():
        raise AssertionError("the MSv4 task must refuse before importing a renderer")

    monkeypatch.setattr(_runner, "_require_plotting", renderer_unavailable)
    project = tmp_path / "sim"
    parameters = dict(thermalnoise="", graphics="none", project=str(project), outformat="msv4")
    parameters.update(values)
    with pytest.raises(tasks.TaskParameterError, match=diagnostic) as error:
        tasks.simobserve(**parameters)
    assert error.value.completion.parameter == "outformat"
    assert not project.exists()


@pytest.mark.parametrize(("graphics", "thermalnoise"), [(None, None), (None, ""), ("both", ""), ("screen", "")])
def test_fresh_msv4_interactive_modes_require_the_renderer_before_creating_products(
    tmp_path, monkeypatch, graphics, thermalnoise,
):
    from casars.tasks import _runner

    def renderer_unavailable():
        raise ModuleNotFoundError("matplotlib")

    monkeypatch.setattr(_runner, "_require_plotting", renderer_unavailable)
    parameters = dict(project=str(tmp_path / "sim"), outformat="msv4")
    if thermalnoise is not None:
        parameters["thermalnoise"] = thermalnoise
    if graphics is not None:
        parameters["graphics"] = graphics
    with pytest.raises(ModuleNotFoundError, match="matplotlib"):
        tasks.simobserve(**parameters)
    assert not list(tmp_path.iterdir())
