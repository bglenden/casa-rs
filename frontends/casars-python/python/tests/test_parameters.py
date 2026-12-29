from __future__ import annotations

from pathlib import Path
import json

import pytest

from casars import parameters
from casars.parameters import ParameterOrigin, TaskParameters


REPO_ROOT = Path(__file__).resolve().parents[4]


@pytest.mark.parametrize(
    ("surface", "name", "state"),
    [("flagdata", "timedev", ""), ("flagdata", "timedev", "none"),
     ("tclean", "cf_resident_mb", "auto")],
)
def test_zero_dimensional_optional_values_match_scalar_states(
    tmp_path: Path, surface: str, name: str, state: str,
) -> None:
    import numpy as np

    plain = TaskParameters.defaults(surface, workspace=tmp_path)
    array = TaskParameters.defaults(surface, workspace=tmp_path)
    plain[name] = state
    array[name] = np.array(state)
    assert array[name] == plain[name]


@pytest.mark.parametrize("name", ["phasecenter", "start", "width", "psfphasecenter"])
def test_malformed_numpy_scalar_profile_is_rejected_before_number_as_text(
    tmp_path: Path, name: str,
) -> None:
    payload = {"kind": "numpy_scalar", "value": {"dtype": "int8", "value": {"kind": "integer", "value": 1000}}}
    current = parameters.definition("tclean")["contract_version"]
    profile = f'''[casars]
format = 1
surface = "tclean"
kind = "task"
contract = {current}

[parameters]

[typed_parameters]
{name} = '{json.dumps(payload)}'
'''
    with pytest.raises((TypeError, ValueError), match="invalid value"):
        TaskParameters("tclean", base_source="file", profile_toml=profile, workspace=tmp_path)


def test_catalog_and_definition_are_projected_from_rust() -> None:
    catalog = parameters.catalog()
    application_catalog = REPO_ROOT / "surfaces/casa-contracts/resources/application-catalog.json"
    expected = json.loads(application_catalog.read_text(encoding="utf-8"))["applications"]
    assert {surface["id"] for surface in catalog["surfaces"]} == {item["id"] for item in expected}
    assert {surface["kind"] for surface in catalog["surfaces"]} == {"task"}

    imager = parameters.definition("tclean")
    assert imager["kind"] == "task"
    assert {binding["name"] for binding in imager["bindings"]} >= {
        "vis",
        "imagename",
        "imsize",
        "cell",
    }
    embedded = parameters.contract_bundle("tclean")
    referenced = {
        binding["concept"]["id"] for binding in embedded["surface"]["bindings"]
    }
    assert {concept["id"] for concept in embedded["catalog"]["concepts"]} == referenced


def test_task_parameters_mutate_reset_save_reload_and_track_origins(
    tmp_path: Path,
) -> None:
    values = TaskParameters.defaults("flagmanager", workspace=tmp_path)
    assert values.origins["mode"] is ParameterOrigin.DEFAULT
    assert [(item.code, item.parameter) for item in values.diagnostics] == [
        ("missing_required", "vis")
    ]

    values["vis"] = Path("example.ms")
    values["comment"] = "before editing"
    assert values["vis"] == ["example.ms"]
    assert values.origins["vis"] is ParameterOrigin.OVERRIDE
    assert values.is_dirty
    assert values.diagnostics == ()

    # A value of the wrong type raises TypeError, a refused value ValueError
    # (#931); either leaves the parameter as it was.
    with pytest.raises(TypeError, match="invalid value for vis"):
        values["vis"] = 12
    assert values["vis"] == ["example.ms"]
    with pytest.raises(ValueError, match="mode"):
        values["mode"] = "frobnicate"
    assert values["mode"] == "list"

    profile = tmp_path / "flagmanager.toml"
    assert values.save(profile) == profile
    text = profile.read_text(encoding="utf-8")
    assert 'vis = ["example.ms"]' in text
    assert 'comment = "before editing"' in text
    assert "mode =" not in text

    loaded = TaskParameters.load("flagmanager", profile, workspace=tmp_path)
    assert loaded["comment"] == "before editing"
    assert loaded.origins["comment"] is ParameterOrigin.BASE_PROFILE
    loaded.reset("comment")
    # CASA's default (#931 PR 4c).
    assert loaded["comment"] == ""
    assert loaded.origins["comment"] is ParameterOrigin.DEFAULT
    loaded.revert()
    assert loaded["comment"] == "before editing"

    profile.write_text(text.replace("before editing", "after reload"), encoding="utf-8")
    loaded.reload()
    assert loaded["comment"] == "after reload"

    inferred = parameters.load(profile, workspace=tmp_path)
    assert isinstance(inferred, TaskParameters)
    assert inferred.surface == "flagmanager"
    assert inferred["comment"] == "after reload"


def test_load_infers_surface_with_the_authoritative_toml_parser(tmp_path: Path) -> None:
    version = parameters.definition("flagmanager")["contract_version"]
    profile = tmp_path / "single-quoted.toml"
    profile.write_text(
        f"""[casars]
format = 1
surface = 'flagmanager'
kind = 'task'
contract = {version}

[parameters]
vis = ['target.ms']
comment = 'parsed by Rust'
""",
        encoding="utf-8",
    )

    loaded = parameters.load(profile, workspace=tmp_path)
    assert isinstance(loaded, TaskParameters)
    assert loaded.surface == "flagmanager"
    assert loaded["vis"] == ["target.ms"]
    assert loaded["comment"] == "parsed by Rust"

    profile.write_text(
        f"""[casars]
format = 1
kind = 'task'
contract = {version}

[parameters]
vis = ['target.ms']
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="parse parameter profile"):
        parameters.load(profile, workspace=tmp_path)


def test_last_and_last_successful_use_managed_workspace_slots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("CASA_RS_STATE_DIR", raising=False)
    values = TaskParameters.defaults("flagmanager", workspace=tmp_path)
    values.set_many({"vis": "target.ms", "comment": "remember me"})
    assert values.write_last().name == "last.toml"
    assert values.write_last(successful=True).name == "last-successful.toml"

    attempted = TaskParameters.last("flagmanager", workspace=tmp_path)
    successful = TaskParameters.last_successful("flagmanager", workspace=tmp_path)
    assert attempted["comment"] == "remember me"
    assert successful["vis"] == ["target.ms"]

    with pytest.raises(ValueError):
        TaskParameters.defaults("imexplore")


def test_documented_template_is_non_activating_toml_reference() -> None:
    template = parameters.documented_template("flagmanager")
    assert "[parameters]" in template
    assert "# mode" in template


def test_shared_cross_surface_profile_matches_canonical_expected_values() -> None:
    profile = REPO_ROOT / "resources/test-profiles/imager-cross-surface.toml"
    expected_path = profile.with_suffix(".expected.json")
    expected = json.loads(expected_path.read_text(encoding="utf-8"))
    loaded = parameters.load(profile, workspace=REPO_ROOT)

    assert loaded.surface == expected["surface"]
    assert {name: loaded[name] for name in expected["values"]} == expected["values"]
    invocation = loaded.provider_invocation()
    assert invocation.protocol_name == "casa_imager_task"
    assert invocation.protocol_version == IMAGER_TASK_PROTOCOL_VERSION
    assert json.loads(invocation.stdin or "null") == expected["request"]


IMAGER_TASK_PROTOCOL_VERSION = 13

NATIVE_AW = {
    "gridder": "awproject",
    "aw_cf_source": "native-evla",
    "native_cf_cache": "native-cache",
    "evla_surface": "models/EVLA.surface",
    "native_cf_policy": "generate-missing",
    "native_cf_working_size": 256,
    "native_cf_oversampling": 20,
    "native_cf_cache_bytes": 2147483648,
    "native_cf_maximum_cells": 1024,
    "wprojplanes": 32,
}


@pytest.mark.parametrize(
    ("name", "overrides"),
    [
        ("continuum", {}),
        (
            "cube",
            {
                "specmode": "cube",
                "channel_count": 4,
                "perchanweightdensity": False,
            },
        ),
        ("mosaic", {"gridder": "mosaic", "usepointing": True}),
        ("native-aw", NATIVE_AW),
    ],
)
def test_imager_python_profiles_round_trip_exact_provider_requests(
    tmp_path: Path,
    name: str,
    overrides: dict[str, object],
) -> None:
    values = TaskParameters.defaults("tclean", workspace=tmp_path)
    values.set_many(
        {"vis": f"{name}.ms", "imagename": f"products/{name}", **overrides}
    )
    before = values.provider_invocation()
    profile = values.save(tmp_path / f"{name}.toml")
    after = TaskParameters.load("tclean", profile, workspace=tmp_path).provider_invocation()

    assert before == after
    assert before.protocol_name == "casa_imager_task"
    assert before.protocol_version == IMAGER_TASK_PROTOCOL_VERSION
    request = json.loads(before.stdin or "null")
    assert request["surface"] == "tclean"
    values = request["values"]
    assert values["vis"] == [f"{name}.ms"]
    for parameter, value in overrides.items():
        assert values[parameter] == value, parameter


@pytest.mark.parametrize("slot", ["file", "last", "last_successful"])
def test_stale_profile_is_rejected_without_rewriting_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, slot: str
) -> None:
    monkeypatch.delenv("CASA_RS_STATE_DIR", raising=False)
    current = parameters.definition("tclean")["contract_version"]
    source = f'''[casars]
format = 1
surface = "tclean"
kind = "task"
contract = {current - 1}
[parameters]
vis = ["unused.ms"]
imagename = "unused"
cell = "1arcsec"
'''
    if slot == "file":
        path = tmp_path / "legacy.toml"
        load = lambda: parameters.load("tclean", path, workspace=tmp_path)
    else:
        filename = "last.toml" if slot == "last" else "last-successful.toml"
        path = tmp_path / ".casa-rs" / "parameters" / "tclean" / filename
        load = lambda: getattr(parameters, slot)("tclean", workspace=tmp_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source, encoding="utf-8")
    with pytest.raises(ValueError, match="too old.*recreate the profile"):
        load()
    assert path.read_text(encoding="utf-8") == source


@pytest.mark.parametrize("surface", [
    "applycal", "gaincal", "bandpass", "blcal", "polcal", "fringefit", "accor",
])
def test_python_gaintable_preserves_literal_comma_through_profile(tmp_path, surface):
    task = TaskParameters.defaults(surface, workspace=tmp_path)
    task["vis"] = "data.ms"
    if surface != "applycal":
        task["caltable"] = "out.cal"
    literal = "a.cal,b.cal"
    task["gaintable"] = Path(literal)
    assert json.loads(task.provider_invocation().stdin)["values"]["gaintable"] == [literal]
    profile = tmp_path / "gains.toml"
    task.save(profile)
    assert TaskParameters.load(surface, profile, workspace=tmp_path)["gaintable"] == [literal]
    # A scalar in a hand-written profile retains the documented list syntax.
    profile.write_text(profile.read_text().replace('["a.cal,b.cal"]', '"a.cal,b.cal"'))
    assert TaskParameters.load(surface, profile, workspace=tmp_path)["gaintable"] == ["a.cal", "b.cal"]


def test_gaintable_edits_keep_slots_and_roll_back_invalid_paths(tmp_path):
    class BytesPath:
        def __fspath__(self):
            return b"not,text"

    task = TaskParameters.defaults("applycal", workspace=tmp_path)
    slots = ["one.cal", "", "a.cal,b.cal"]
    task.set_many({"vis": "data.ms", "gaintable": slots})
    with pytest.raises(TypeError, match="parameter paths must resolve to text"):
        task.set_many({"vis": "other.ms", "gaintable": BytesPath()})
    assert task["vis"] == ["data.ms"]
    assert task["gaintable"] == slots
    task["gaintable"] = "a.cal,b.cal"
    assert task.copy()["gaintable"] == ["a.cal,b.cal"]
    task.reset("gaintable")
    assert task["gaintable"] == []


def test_inactive_applycal_spwmap_preserves_the_callers_collection(tmp_path):
    import json
    from casars.parameters import TaskParameters

    task = TaskParameters.defaults("applycal", workspace=tmp_path)
    task.set_many(dict(vis="data.ms", docallib=True, callib="apply.callib", spwmap=[999]))
    request = json.loads(task.provider_invocation().stdin)
    assert request["values"]["spwmap"] == [999]
    task.set_many({"docallib": False})
    request = json.loads(task.provider_invocation().stdin)
    assert request["values"]["spwmap"] == [[999]]
