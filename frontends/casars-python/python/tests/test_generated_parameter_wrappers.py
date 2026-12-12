from __future__ import annotations

import ast
import importlib.util
import inspect
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from casars import parameters, tasks
from casars.tasks import _runner


REPO_ROOT = Path(__file__).resolve().parents[4]


def test_catalog_generates_one_wrapper_for_every_task() -> None:
    surfaces = parameters.catalog()["surfaces"]
    assert {surface["kind"] for surface in surfaces} == {"task"}
    task_ids = tuple(surface["id"] for surface in surfaces)
    assert len(task_ids) == len(set(task_ids))
    assert {"clearcal", "delmod", "simanalyze"} <= set(task_ids)
    assert len(tasks.TASK_SURFACES) == len(task_ids)
    assert set(tasks.TASK_SURFACES) == set(task_ids)
    # Wrappers follow the launch catalog's order, independently of the
    # parameter catalog's insertion order.
    applications = json.loads((
        REPO_ROOT / "surfaces/casa-contracts/resources/application-catalog.json"
    ).read_text())["applications"]
    assert tasks.TASK_SURFACES == tuple(item["id"] for item in applications)
    assert all(callable(getattr(tasks, name)) for name in tasks.TASK_SURFACES)
    assert not hasattr(tasks, "plotcal")


def test_a_wrapper_takes_casas_parameters_and_no_runner_plumbing() -> None:
    # #931: the runner's arguments left the CASA-named signatures; a task
    # runs in the current directory, and a profile is passed as values.
    for name in tasks.TASK_SURFACES:
        signature = inspect.signature(getattr(tasks, name))
        bindings = parameters.definition(name)["bindings"]
        assert list(signature.parameters) == [
            binding["name"]
            for binding in sorted(bindings, key=lambda binding: binding["order"])
        ], name


def _capture_runs(monkeypatch) -> dict[str, Any]:
    """Fake the runner's `run`, which a CASA-signature wrapper calls; what
    the last call sent."""

    captured: dict[str, Any] = {}

    def fake_run(task: str, **values: Any) -> object:
        captured.update(task=task, overrides=values)
        return SimpleNamespace(value={"iterdone": 0})

    monkeypatch.setattr(_runner, "run", fake_run)
    return captured


def test_generated_task_wrapper_forwards_only_explicit_casa_names(monkeypatch, tmp_path) -> None:
    # tclean takes CASA's signature (#931 PR 4e): an argument left at, or
    # given, CASA's default is not sent, and CASA's value comes back.
    monkeypatch.chdir(tmp_path)
    (tmp_path / "target.ms").mkdir()
    captured = _capture_runs(monkeypatch)
    assert tasks.tclean(
        vis="target.ms",
        imagename="target",
        imsize=1024,
        niter=0,
    ) == {"iterdone": 0}

    assert captured["task"] == "tclean"
    assert captured["overrides"] == {
        "vis": "target.ms",
        "imagename": "target",
        "imsize": 1024,
    }


def test_tclean_hogbom_default_and_explicit_strict_override(monkeypatch, tmp_path) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "target.ms").mkdir()
    captured = _capture_runs(monkeypatch)
    assert inspect.signature(tasks.tclean).parameters["hogbom_iteration_mode"].default == "casa-inclusive"
    tasks.tclean(vis="target.ms", imagename="target")
    assert "hogbom_iteration_mode" not in captured["overrides"]
    tasks.tclean(vis="target.ms", imagename="target", hogbom_iteration_mode="strict")
    assert captured["overrides"]["hogbom_iteration_mode"] == "strict"


def test_importvla_wrapper_preserves_the_archive_path_list(monkeypatch, tmp_path) -> None:
    # importvla takes CASA's signature (#931 PR 4c): its wrapper runs the
    # task through the runner's `run` and returns CASA's value.
    captured: dict[str, Any] = {}

    def fake_run(task: str, **values: Any) -> object:
        captured.update(task=task, overrides=values)
        return SimpleNamespace(value=None)

    monkeypatch.setattr(_runner, "run", fake_run)
    monkeypatch.chdir(tmp_path)
    archivefiles = ["raw/one.exp", "raw/two.xp1"]
    Path("raw").mkdir()
    for archive in archivefiles:
        Path(archive).touch()
    assert tasks.importvla(archivefiles=archivefiles, vis="target.ms") is None

    assert captured["task"] == "importvla"
    assert captured["overrides"] == {"archivefiles": archivefiles, "vis": "target.ms"}
    default = inspect.signature(tasks.importvla).parameters["frequencytol"].default
    assert repr(default) == "'150000.0Hz'"
    tasks.importvla(archivefiles=archivefiles, vis="target.ms", frequencytol="150000.0Hz")
    assert captured["overrides"]["frequencytol"] == "150000.0Hz"


def test_generated_tclean_wrapper_preserves_vlass_awproject_controls(monkeypatch, tmp_path) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "vlass.ms").mkdir()
    captured = _capture_runs(monkeypatch)
    tasks.tclean(
        vis="vlass.ms",
        imagename="vlass",
        field="1107~1127,1512~1532,1542~1562",
        spw="2~17",
        uvrange="<12km",
        intent="OBSERVE_TARGET#UNSPECIFIED",
        stokes="I",
        gridder="awproject",
        wprojplanes=32,
        cfcache="cf-cache/vlass",
        cf_resident_mb=256,
        usepointing=True,
        pointingoffsetsigdev=[0.0],
        conjbeams=True,
        normtype="flatnoise",
        deconvolver="mtmfs",
        nterms=2,
        scales=[0, 5, 12],
        parallel=False,
        gridprecision="f64",
    )

    assert captured["task"] == "tclean"
    overrides = captured["overrides"]
    assert overrides["field"] == "1107~1127,1512~1532,1542~1562"
    # CASA's defaults, stokes='I' and parallel=False, are left for the task
    # to resolve.
    assert "stokes" not in overrides and "parallel" not in overrides
    assert overrides["gridder"] == "awproject"
    assert overrides["cfcache"] == "cf-cache/vlass"
    assert overrides["usepointing"] is True
    assert overrides["conjbeams"] is True
    assert overrides["scales"] == [0, 5, 12]
    assert overrides["gridprecision"] == "f64"


def test_generated_tclean_wrapper_preserves_explicit_native_evla_source(monkeypatch, tmp_path) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "vlass.ms").mkdir()
    captured = _capture_runs(monkeypatch)
    tasks.tclean(
        vis="vlass.ms",
        imagename="native",
        gridder="awproject",
        aw_cf_source="native-evla",
        native_cf_cache="private/native-cache",
        evla_surface="models/EVLA.surface",
        native_cf_policy="generate-missing",
        native_cf_working_size=256,
        native_cf_oversampling=20,
        native_cf_cache_bytes=2147483648,
        native_cf_maximum_cells=1024,
    )
    assert captured["overrides"] == {
        "vis": "vlass.ms", "imagename": "native", "gridder": "awproject",
        "aw_cf_source": "native-evla", "native_cf_cache": "private/native-cache",
        "evla_surface": "models/EVLA.surface", "native_cf_policy": "generate-missing",
        "native_cf_working_size": 256, "native_cf_oversampling": 20,
        "native_cf_cache_bytes": 2147483648, "native_cf_maximum_cells": 1024,
    }


def _stub_functions(path: Path) -> dict[str, ast.FunctionDef]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    return {
        node.name: node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
    }


def _annotations(function: ast.FunctionDef) -> dict[str, str]:
    """A wrapper's annotations: a CASA signature's positional parameters as
    well as the keyword-only ones."""

    return {
        argument.arg: ast.unparse(argument.annotation)
        for argument in [*function.args.args, *function.args.kwonlyargs]
        if argument.annotation is not None
    }


def test_generated_stubs_use_catalog_domains_and_surface_refinements() -> None:
    task_functions = _stub_functions(
        REPO_ROOT / "frontends/casars-python/python/casars/tasks/_catalog.pyi"
    )

    # These CASA cVariant parameters acquired intentionally unrestricted
    # values in the regridding and flagging implementations. Pin the exact
    # set so an accidental catch-all on any other parameter still fails.
    variant_parameters = {
        ("mstransform", "start"), ("mstransform", "width"),
        ("mstransform", "phasecenter"), ("flagdata", "datacolumn"),
        ("flagdata", "lowerlimit"), ("flagdata", "upperlimit"),
        ("flagdata", "winsize"), ("flagdata", "extendpols"),
    }
    actual_variants = set()
    for surface in parameters.catalog()["surfaces"]:
        annotations = _annotations(task_functions[surface["id"]])
        for binding in surface["bindings"]:
            if annotations[binding["name"]] == "ParameterData":
                actual_variants.add((surface["id"], binding["name"]))
            explicit = binding["projections"]["python"].get("type_hint")
            if explicit is not None:
                assert annotations[binding["name"]] == ast.unparse(
                    ast.parse(explicit, mode="eval")
                )
    assert actual_variants == variant_parameters

    tclean = _annotations(task_functions["tclean"])
    assert tclean["imsize"] == "int | list[int] | tuple[int, ...]"
    assert tclean["cell"] == "str | list[str] | tuple[str, ...]"
    assert tclean["write_pb"] == "bool"

    imhead = _annotations(task_functions["imhead"])
    assert imhead["hdvalue"] == "str | bool | int | float | dict[str, ParameterData] | list[ParameterData]"

    importvla = _annotations(task_functions["importvla"])
    assert importvla["archivefiles"] == "StrPath | list[StrPath] | tuple[StrPath, ...]"

    msexplore = _annotations(task_functions["msexplore"])
    assert "plot_output" in msexplore
    assert "plot_width" not in msexplore
    assert "plot_height" not in msexplore

    plotms = _annotations(task_functions["plotms"])
    assert plotms["plotfile"] == "StrPath"
    assert plotms["width"] == "int"
    assert plotms["height"] == "int"
    assert plotms["yaxis"] == "str | list[str] | tuple[str, ...]"
    assert plotms["symbolsize"] == "int | list[int] | tuple[int, ...]"


def test_generator_honors_explicit_python_type_hint_metadata() -> None:
    script = REPO_ROOT / "scripts/generate-python-parameter-wrappers.py"
    spec = importlib.util.spec_from_file_location("parameter_wrapper_generator", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    binding = {
        "name": "example",
        "projections": {"python": {"name": "example", "type_hint": "bytes"}},
    }
    assert module.binding_annotation(binding, {}) == "bytes"


def test_tclean_vis_missing_path_precedence_and_data_dir_vector(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    existing = tmp_path / "existing.ms"
    existing.mkdir()
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    data_vis = data_dir / "data_dir_vis.ms"
    data_vis.mkdir()
    monkeypatch.setenv("CASA_RS_MEASURESPATH", str(data_dir))
    captured = _capture_runs(monkeypatch)

    cases: list[tuple[Any, str]] = [
        (
            ["existing.ms", "/missing.ms"],
            'all elements of the vis vector parameter must be a path that exists '
            """(at least one element of "['existing.ms', '/missing.ms']" does not exist)""",
        ),
        (17, "the vis parameter must be a path that exists ('17' does not exist)"),
        ([17], "the vis parameter must be a path that exists ('[17]' does not exist)"),
        (
            "",
            'all elements of the vis vector parameter must be a path that exists '
            '(at least one element of "[\'\']" does not exist)',
        ),
        (
            "missing.ms",
            'all elements of the vis vector parameter must be a path that exists '
            '(at least one element of "missing.ms" does not exist)',
        ),
        (
            "Missing.ms",
            'all elements of the vis vector parameter must be a path that exists '
            '(at least one element of "[\'Missing.ms\']" does not exist)',
        ),
        (
            ["./missing.ms"],
            "the vis parameter must be a path that exists ('['./missing.ms']' does not exist)",
        ),
        (
            ("./missing.ms",),
            'all elements of the vis vector parameter must be a path that exists '
            '(at least one element of "[\'./missing.ms\']" does not exist)',
        ),
        (
            [Path("./missing.ms")],
            "the vis parameter must be a path that exists ('['missing.ms']' does not exist)",
        ),
        (
            [str(existing), "~/definitely-missing-casars-test.ms"],
            "all elements of the vis vector parameter must be a path that exists ",
        ),
    ]
    for vis, expected in cases:
        with pytest.raises(AssertionError) as error:
            tasks.tclean(vis=vis, mask=17)  # type: ignore[arg-type]
        message = str(error.value)
        if vis == [str(existing), "~/definitely-missing-casars-test.ms"]:
            assert message.startswith(expected), message
        else:
            assert message == expected, message

    tasks.tclean(vis=["data_dir_vis.ms"], imagename="out")
    assert captured["overrides"]["vis"] == [str(data_vis)]

@pytest.mark.parametrize(("task", "parameter"), [
    ("concat", "vis"), ("tsdimaging", "infiles"), ("importvla", "archivefiles"),
])
def test_required_path_vectors_precede_later_errors(task, parameter, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    Path("input").mkdir()
    for value, displayed in [
        ("./absent", "['./absent']"),
        (["input", "./absent"], repr([str(tmp_path / "input"), "./absent"])),
        (42, "42"),
    ]:
        with pytest.raises(AssertionError) as error:
            getattr(tasks, task)(**{parameter: value})
        assert str(error.value) == (
            "all elements of the vector parameter must be a path that exists "
            f'(at least one element of "{displayed}" does not exist)'
        )


@pytest.mark.parametrize(("task", "first", "second", "named"), [
    ("listcal", "vis", "caltable", "vis"),
    ("polfromgain", "vis", "tablein", "vis"),
    ("smoothcal", "vis", "tablein", "vis"),
    ("rerefant", "vis", "tablein", "vis"),
    ("appendantab", "vis", "antab", "vis"),
    ("feather", "highres", "lowres", "lowres"),
])
def test_required_path_pair_uses_casa_error_key_order(tmp_path, task, first, second, named):
    call = getattr(tasks, task)
    low = str(tmp_path / "a")
    high = str(tmp_path / "z")
    for left, right, parameter in [(low, high, named), (high, low, named),
                                  (str(tmp_path), high, second), (high, str(tmp_path), first)]:
        with pytest.raises(AssertionError) as error:
            call(**{first: left, second: right})
        assert str(error.value) == (
            f"the {parameter} parameter must be a path that exists ('{high}' does not exist)"
        )


def test_missing_path_can_collide_with_a_parameter_name(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(AssertionError) as error:
        tasks.listcal(vis="vis", caltable="caltable")
    assert str(error.value) == "the path parameter must contain a path that exists ('vis' does not exist)"


@pytest.mark.parametrize("task,count", [("applycal", 1), ("listobs", 1), ("concat", 1), ("tclean", 3)])
def test_required_path_null(task, count):
    with pytest.raises(AssertionError) as error:
        getattr(tasks, task)(vis=None)
    assert str(error.value) == str({"vis": ["null value not allowed"] * count})


def test_single_missing_path_masks_parameter_key(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(AssertionError) as error:
        tasks.applycal(vis="vis")
    assert str(error.value) == "the path parameter must contain a path that exists ('vis' does not exist)"
    with pytest.raises(AssertionError) as error:
        tasks.tclean(vis="vis")
    assert str(error.value) == (
        "all elements of the vector parameter must be a path that exists "
        '(at least one element of "vis" does not exist)'
    )


def test_null_path_combines_with_other_type_errors(monkeypatch):
    def reject_run(*args, **kwargs):
        pytest.fail("invalid parameters must not reach task execution")

    monkeypatch.setattr(_runner, "_execute", reject_run)
    with pytest.raises(AssertionError) as error:
        tasks.tclean(vis=None, mask=17, stokes="false")
    assert str(error.value) == (
        "{'mask': ['must be of cStr type', 'must be of cStrVec type'], "
        "'stokes': ['unallowed value false'], "
        "'vis': ['null value not allowed', 'null value not allowed', 'null value not allowed']}"
    )
    with pytest.raises(TypeError) as error:
        tasks.tclean(vis=str(Path.cwd()), threshold=None, nterms=None)
    assert str(error.value) == (
        "{'nterms': ['null value not allowed'], 'threshold': ['null value not allowed']}"
    )


@pytest.mark.parametrize("size", [1.0, 1.5, [1.5], [1, 1.5], [None], (1, None)])
def test_null_path_preserves_integer_union_refusals(size):
    with pytest.raises(AssertionError) as error:
        tasks.tclean(vis=None, imsize=size, phasecenter=1.5)
    assert str(error.value) == (
        "{'imsize': ['must be of cInt type', 'must be of cIntVec type'], "
        "'phasecenter': ['must be of cInt type', 'must be of cStr type'], "
        "'vis': ['null value not allowed', 'null value not allowed', 'null value not allowed']}"
    )


def test_required_path_valid_does_not_dispatch_invalid_union_types(monkeypatch):
    def reject_run(*args, **kwargs):
        pytest.fail("invalid union types must not reach execution")

    monkeypatch.setattr(_runner, "_execute", reject_run)
    with pytest.raises(TypeError) as error:
        tasks.tclean(vis=str(Path.cwd()), phasecenter=1.5)
    assert str(error.value) == "{'phasecenter': ['must be of cInt type', 'must be of cStr type']}"
    with pytest.raises(TypeError) as error:
        tasks.tclean(vis=str(Path.cwd()), cell=["1arcsec", 1])
    assert str(error.value) == (
        "{'cell': ['must be of cIntVec type', 'must be of cStr type', 'must be of cFloat type', "
        "'must be of cStrVec type', 'must be of cInt type', 'must be of cFloatVec type']}"
    )


@pytest.mark.parametrize("fields", ["single-field", "all-fields"])
def test_frozen_vlass_profiles_reach_tclean_unchanged(fields, monkeypatch, tmp_path):
    """Use the canonical sparse inputs without opening a large MeasurementSet."""
    try:
        import tomllib
    except ModuleNotFoundError:  # Python 3.10, supplied by pytest
        import tomli as tomllib

    path = REPO_ROOT / "resources/test-profiles" / f"vlass-{fields}-awproject.toml"
    profile = tomllib.loads(path.read_text(encoding="utf-8"))
    values = profile["parameters"]
    monkeypatch.chdir(tmp_path)
    for vis in values["vis"]:
        (tmp_path / vis).mkdir()
    captured = _capture_runs(monkeypatch)
    tasks.tclean(**values)
    assert captured["task"] == profile["casars"]["surface"]
    assert captured["overrides"] == values
