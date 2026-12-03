"""`casars.tools.simulator`: CASA's `sm` tool (ADR-0017, #841).

The signatures are compared with the installed CASA binding's, recorded by
`tools/simulation/dump_casa_tool_signatures.py` in
`data/casa_simulator_signatures.json` (and with a live CASA when one is
importable), and with the object-surface bundle built from the same Rust
table. The behaviour tests follow CASA 6.7.6's probed outcomes.
"""

from __future__ import annotations

from contextlib import closing
import gc
import gzip
import inspect
import json
import logging
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
from typing import Any
import warnings

import numpy as np
import pytest

import casars
from casars.data import schema_bundle
from _table_readback import open_table, read_column
from casars.tools import simulator

DATA = Path(__file__).parent / "data"
LOGGER = "casars.tools.simulator"
CASA = json.loads((DATA / "casa_simulator_signatures.json").read_text(encoding="utf-8"))

# Four VLA pads, ITRF metres.
X = [-1601185.4, -1601155.4, -1601125.4, -1601095.4]
Y = [-5041977.5, -5041977.5, -5041977.5, -5041977.5]
Z = [3554875.9, 3554875.9, 3554875.9, 3554875.9]
# Near transit at the VLA at 2020-01-01 00:00 UTC.
DIRECTION = "J2000 23h30m00 34d00m00"
REFERENCE = "UTC 2020/01/01/00:00:00"

IMPLEMENTED = {
    "open", "openfromms", "close", "done", "name", "type", "summary", "setconfig",
    "setfeed", "setspwindow", "setfield", "setmosaicfield", "settimes", "setlimits",
    "setauto", "observe", "observemany", "setdata", "setseed", "setnoise", "corrupt",
    "reset", "predict", "setoptions", "setvp", "setgain", "setleakage", "setapply", "settrop",
}
NOT_YET_IMPLEMENTED: set[str] = set()
DISABLED_IN_CASA = {"setbandpass", "setpa", "setpointingerror"}
OPEN_EXTENSION = {"name": "outformat", "kind": "KEYWORD_ONLY", "default": "'msv2'"}


@pytest.fixture(scope="module")
def measures(tmp_path_factory: pytest.TempPathFactory) -> None:
    """Skip when no measures runtime is installed: `open` loads one.

    `scripts/test-python-package.sh` provides the bundled snapshot.
    """
    sm = simulator()
    try:
        sm.open(str(tmp_path_factory.mktemp("measures") / "probe.ms"))
    except RuntimeError as error:
        if "measures data" not in str(error):
            raise
        pytest.skip(f"no measures runtime: {error}")
    sm.close()


needs_measures = pytest.mark.usefixtures("measures")


def public_methods(cls: type) -> set[str]:
    return {name for name in dir(cls) if not name.startswith("_") and callable(getattr(cls, name))}


def describe(function: Any) -> list[dict[str, str | None]]:
    """Parameters without `self`, as the dump script records them."""
    described = []
    for parameter in inspect.signature(function).parameters.values():
        if parameter.name == "self":
            continue
        default = None if parameter.default is inspect.Parameter.empty else repr(parameter.default)
        described.append({"name": parameter.name, "kind": parameter.kind.name, "default": default})
    return described


def test_the_tool_is_importable_from_casars_tools() -> None:
    assert casars.tools.simulator is simulator
    assert simulator.__module__ == "casars.tools"
    assert simulator().type() == "Simulator"


def test_every_casa_method_exists_with_casas_signature() -> None:
    assert public_methods(simulator) == set(CASA["methods"])
    assert IMPLEMENTED | NOT_YET_IMPLEMENTED | DISABLED_IN_CASA | {"oldsetnoise"} == set(
        CASA["methods"]
    )
    for name, parameters in CASA["methods"].items():
        expected = parameters + [OPEN_EXTENSION] if name == "open" else parameters
        assert describe(getattr(simulator, name)) == expected, name


def test_signatures_match_a_live_casa_when_one_is_importable() -> None:
    casatools = pytest.importorskip("casatools")
    live = casatools.simulator
    assert public_methods(simulator) == {
        name for name, _ in inspect.getmembers(live, inspect.isfunction) if not name.startswith("_")
    }
    for name in public_methods(simulator):
        expected = describe(getattr(live, name))
        if name == "open":
            expected.append(OPEN_EXTENSION)
        assert describe(getattr(simulator, name)) == expected, name


CONSTRUCTOR = [("memory_budget", None), ("backend", "auto"), ("workers", None)]


def test_the_constructor_adds_only_keyword_only_controls() -> None:
    # CASA's constructor takes (*args, **kwargs) and ignores them.
    assert [entry["kind"] for entry in CASA["constructor"]] == ["VAR_POSITIONAL", "VAR_KEYWORD"]
    parameters = inspect.signature(simulator).parameters.values()
    assert [(p.name, p.kind, p.default) for p in parameters] == [
        (name, inspect.Parameter.KEYWORD_ONLY, default) for name, default in CONSTRUCTOR
    ]
    with pytest.raises(TypeError):
        simulator(1)  # type: ignore[misc]


@pytest.mark.parametrize(
    ("controls", "message"),
    [
        ({"memory_budget": 0}, "memory_budget must be a positive number of bytes, not 0"),
        ({"memory_budget": -1}, "memory_budget must be a positive number of bytes, not -1"),
        ({"workers": 0}, "workers must be a positive number of threads, not 0"),
        ({"workers": -2}, "workers must be a positive number of threads, not -2"),
        ({"backend": "gpu"}, "backend must be 'auto', 'cpu' or 'metal', not 'gpu'"),
        ({"backend": "CPU"}, "backend must be 'auto', 'cpu' or 'metal', not 'CPU'"),
    ],
)
def test_constructor_controls_out_of_range_raise_value_error(
    controls: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError) as raised:
        simulator(**controls)
    assert str(raised.value) == message


def test_the_constructor_takes_each_backend() -> None:
    assert simulator(backend="auto", workers=1, memory_budget=1 << 30).type() == "Simulator"
    assert simulator(backend="cpu").type() == "Simulator"
    # 'metal' needs a device: on a machine without one it raises at once.
    try:
        simulator(backend="metal")
    except RuntimeError as error:
        assert "Metal device" in str(error)


def test_the_bundle_describes_the_class_signatures() -> None:
    bundle = schema_bundle()
    objects = {entry["name"]: entry for entry in bundle["semantic"]["objects"]}
    contract = objects["simulator"]
    projection = next(
        entry for entry in bundle["projections"]["python"]["objects"] if entry["name"] == "simulator"
    )
    assert (projection["module"], projection["class_name"]) == ("casars.tools", "simulator")
    methods = {method["name"]: method for method in contract["methods"]}
    assert set(methods) == public_methods(simulator)
    assert set(projection["method_parameters"]) == set(methods)
    assert projection["method_keyword_only"] == {"open": ["outformat"]}
    for name, method in methods.items():
        properties = method["parameters_schema"].get("properties", {})
        order = projection["method_parameters"][name]
        assert set(order) == set(properties), name
        signature = inspect.signature(getattr(simulator, name)).parameters
        found = [p for p in signature.values() if p.name != "self"]
        assert [p.name for p in found] == order, name
        for parameter in found:
            default = properties[parameter.name]["default"]
            keyword_only = projection["method_keyword_only"].get(name, [])
            expected_kind = (inspect.Parameter.KEYWORD_ONLY if parameter.name in keyword_only
                             else inspect.Parameter.POSITIONAL_OR_KEYWORD)
            assert parameter.kind is expected_kind
            assert parameter.default == default, (name, parameter.name)
            assert type(parameter.default) is type(default), (name, parameter.name)
    constructor = contract["constructors"][0]["parameters_schema"]["properties"]
    # The schema's properties are unordered; the projection carries the order.
    assert projection["constructor_keyword_only"] == [name for name, _ in CONSTRUCTOR]
    assert set(constructor) == {name for name, _ in CONSTRUCTOR}
    for name, default in CONSTRUCTOR:
        assert constructor[name]["default"] == default, name
    status = bundle["annotations"]["python"]["objects"]["simulator"]["method_status"]
    assert {name for name, value in status.items() if value == "implemented"} == IMPLEMENTED
    assert {name for name, value in status.items() if value == "not_yet_implemented"} == (
        NOT_YET_IMPLEMENTED
    )


def configure(sm: simulator, *, autocorrelations: bool = True, telescope: str = "VLA",
              stokes: str = "RR LL", duplicate_names: bool = False) -> None:
    assert sm.setconfig(
        telescopename=telescope, x=X, y=Y, z=Z, dishdiameter=[25.0], mount=["ALT-AZ"],
        antname=["A"] if duplicate_names else ["A1", "A2", "A3", "A4"],
        padname=["P"] if duplicate_names else ["P1", "P2", "P3", "P4"],
        coordsystem="global",
    )
    assert sm.setspwindow(
        spwname="L", freq="1.4GHz", deltafreq="1MHz", freqresolution="1MHz", nchannels=4,
        stokes=stokes,
    )
    assert sm.settimes(integrationtime="10s", usehourangle=False, referencetime=REFERENCE)
    assert sm.setfield(sourcename="F", sourcedirection=DIRECTION)
    if not autocorrelations:
        assert sm.setauto(0.0)


@needs_measures
@pytest.mark.parametrize(
    ("autocorrwt", "rows", "auto_rows"),
    [(1.0, 20, 8), (0.0, 12, 0), (float("nan"), 12, 0)],
    ids=["auto", "cross-only", "nonfinite-weight"],
)
def test_explicit_msv4_session_reopens_as_msv4(
    tmp_path: Path, capfd, autocorrwt: float, rows: int, auto_rows: int
) -> None:
    path = tmp_path / "explicit.ms"  # The format is independent of the suffix.
    sm = simulator()
    assert sm.open(str(path), outformat="msv4")
    configure(sm)
    assert sm.setauto(autocorrwt)
    assert sm.observe("F", "L", starttime="0s", stoptime="20s")
    assert not path.exists()
    assert sm.close()
    assert "SIGMA is not carried" in capfd.readouterr().err
    assert not (path / "table.dat").exists()

    reopened = tmp_path / "reopened.ms"
    result = casars.tasks.msconvert(
        vis=str(path), outputvis=str(reopened), outformat="msv2", padding="omitted"
    )
    assert result.successful, result.describe()
    assert result.value["informat"] == "msv4"
    with closing(open_table(reopened)) as table:
        assert table.nrows() == rows
        baseline = [read_column(table, key) for key in ("ANTENNA1", "ANTENNA2")]
        assert np.count_nonzero(np.equal(*baseline)) == auto_rows
        np.testing.assert_array_equal(np.unique(read_column(table, "TIME")),
                                      58849.0 * 86400.0 + np.array([5.0, 15.0]))


def _msv4_append_fixture(path: Path) -> None:
    sm = simulator(backend="cpu")
    assert sm.open(str(path), outformat="msv4")
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="20s")
    assert sm.close()


def _msv4_append_session(path: Path, budget: int = 512 << 20) -> simulator:
    sm = simulator(backend="cpu", memory_budget=budget)
    assert sm.openfromms(str(path))
    assert sm.settimes(integrationtime="10s", usehourangle=False, referencetime=REFERENCE)
    return sm


def _run_in_clean_process(request: pytest.FixtureRequest) -> bool:
    """Run tight-budget tests in a clean process so prior tests' process caches
    (`PROCESS_CACHES`) do not consume the small test budget."""
    if os.environ.get("CASARS_SIMULATOR_ISOLATED_BUDGET") == "1":
        return False
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            "-o",
            "addopts=",
            f"{request.path}::{request.node.name}",
        ],
        env={**os.environ, "CASARS_SIMULATOR_ISOLATED_BUDGET": "1"},
        check=True,
        timeout=180,
    )
    return True


def _stored_msv4_files(path: Path) -> dict[Path, bytes]:
    return {file.relative_to(path): file.read_bytes()
            for file in path.rglob("*") if file.is_file()}


@needs_measures
def test_msv4_append_keeps_old_datasets_and_observation_identity(tmp_path: Path) -> None:
    path = tmp_path / "append.ps.zarr"
    _msv4_append_fixture(path)
    original = next(child for child in path.iterdir() if child.is_dir())
    info = original / "zarr.json"
    original_group = json.loads(info.read_text())
    original_group["attributes"]["observation_info"].update(
        release_date="2020-01-01T01:02:03.123456+00:00",
        observing_log="Preserve the original session's log.",
    )
    info.write_text(json.dumps(original_group))
    private = original / "VISIBILITY" / "zarr.json"
    private.chmod(0o600)
    previous = _stored_msv4_files(path)

    sm = _msv4_append_session(path)
    assert sm.observe("F_0", "L_0", starttime="20s", stoptime="40s")
    assert _stored_msv4_files(path) == previous
    assert sm.close()
    appended = next(child for child in path.iterdir() if child.is_dir() and child != original)
    actual = _stored_msv4_files(path)
    assert {key: actual[key] for key in previous} == previous
    new_group = json.loads((appended / "zarr.json").read_text())["attributes"]
    assert private.stat().st_mode & 0o777 == 0o600
    assert new_group["observation_info"] == original_group["attributes"]["observation_info"]
    assert new_group["creation_date"] != new_group["observation_info"]["release_date"]

    vis = tmp_path / "reopened.ms"
    report = casars.tasks.msconvert(
        vis=str(path), outputvis=str(vis), outformat="msv2", padding="omitted"
    )
    assert report.successful, report.describe()
    with closing(open_table(vis)) as table:
        assert table.nrows() == 40
        np.testing.assert_array_equal(read_column(table, "OBSERVATION_ID"), np.zeros(40))
        np.testing.assert_array_equal(np.unique(read_column(table, "TIME")),
                                      58849.0 * 86400.0 + np.array([5, 15, 25, 35]))
        np.testing.assert_array_equal(np.unique(read_column(table, "SCAN_NUMBER")), [1, 2])
    with closing(open_table(vis / "OBSERVATION")) as table:
        assert table.nrows() == 1


def _msv4_scratch_append_fixture(tmp_path: Path) -> Path:
    path = tmp_path / "scratch.ps.zarr"
    _project_append_groups(_msv2_scratch_append_fixture(tmp_path), path)
    return path


def _msv2_scratch_append_fixture(tmp_path: Path) -> Path:
    from casars.tools import table as table_tool

    native = tmp_path / "casa.ms"
    fixture = REPO_ROOT / "libs/casa/casa-simulation/tests/data/sm_existing_append/base.ms"
    shutil.copytree(fixture, native)
    with closing(table_tool()) as table:
        assert table.open(str(native / "ANTENNA"), nomodify=False)
        for key, prefix in (("NAME", "DA"), ("STATION", "A")):
            assert table.putcol(key, np.asarray([f"{prefix}{row:02}" for row in range(table.nrows())]))
    return native


def _project_append_groups(native: Path, path: Path) -> None:
    result = casars.tasks.msconvert(
        vis=str(native), outputvis=str(path), outformat="msv4",
        datagroups=["base", "corrected", "model"],
    )
    assert result.successful, result.describe()
    source, = (child for child in path.iterdir() if child.is_dir())
    attrs = json.loads((source / "zarr.json").read_text())["attributes"]
    for group in attrs["data_groups"].values():
        header = source / group["correlated_data"] / "zarr.json"
        metadata = json.loads(header.read_text())
        # The CASA fixture's scratch columns lack a unit keyword.
        metadata["attributes"]["units"] = "Jy"
        header.write_text(json.dumps(metadata))


@needs_measures
def test_msv4_plain_append_keeps_all_scratch_groups(tmp_path: Path) -> None:
    path = _msv4_scratch_append_fixture(tmp_path)
    original = _stored_msv4_files(path)
    sm = simulator(backend="cpu", workers=4)
    assert sm.openfromms(str(path))
    assert sm.settimes(integrationtime="10s", usehourangle=False,
                       referencetime="UTC 2024/06/01/00:00:00")
    assert sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s")
    assert _stored_msv4_files(path) == original
    assert sm.close()
    after = _stored_msv4_files(path)
    assert {key: after[key] for key in original} == original

    restored = simulator(backend="cpu")
    assert restored.openfromms(str(path))
    assert restored.close()
    vis = tmp_path / "readback.ms"
    report = casars.tasks.msconvert(
        vis=str(path), outputvis=str(vis), outformat="msv2", padding="omitted",
        datagroups=["base", "corrected", "model"],
    )
    assert report.successful, report.describe()
    with closing(open_table(vis)) as table:
        assert table.nrows() == 216
        old = read_column(table, "SCAN_NUMBER") <= 2
        assert old.sum() == 144
        for column, sentinel in (("DATA", 3 + 4j), ("CORRECTED_DATA", -5 + 6j), ("MODEL_DATA", 7 - 2j)):
            values = read_column(table, column)
            np.testing.assert_array_equal(values[old], sentinel, err_msg=column)
            np.testing.assert_array_equal(values[~old], 0, err_msg=column)


@needs_measures
@pytest.mark.parametrize("rename_original", [False, True])
def test_msv4_append_then_increment_selected_field(tmp_path: Path, rename_original: bool) -> None:
    path = _msv4_scratch_append_fixture(tmp_path)
    original, = (child for child in path.iterdir() if child.is_dir())
    if rename_original:
        original.rename(path / "~z")
    fixture = REPO_ROOT / "libs/casa/casa-simulation/tests/data/sm_existing_append"
    component = shutil.copytree(fixture / "point.cl", tmp_path / "point.cl")
    before = _stored_msv4_files(path)
    sm = simulator(backend="cpu", workers=4)
    assert sm.openfromms(str(path))
    assert sm.settimes(integrationtime="10s", usehourangle=False,
                       referencetime="UTC 2024/06/01/00:00:00")
    assert sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s")
    assert sm.setdata(fieldid=[0], spwid=[0])
    assert sm.predict(complist=str(component), incremental=True)
    assert _stored_msv4_files(path) == before
    assert sm.close()

    # The staged append and the subsequent DATA program may change only
    # visibility chunks in the original partition.
    attrs = json.loads(before[next(key for key in before
                                  if len(key.parts) == 2 and key.name == "zarr.json")])
    variables = {group["correlated_data"] for group in attrs["attributes"]["data_groups"].values()}
    after = _stored_msv4_files(path)
    assert any(after[key] != data for key, data in before.items()
               if len(key.parts) > 2 and key.parts[1] in variables)
    for key, data in before.items():
        if len(key.parts) < 3 or key.parts[1] not in variables or key.name == "zarr.json":
            assert after[key] == data, key

    vis = tmp_path / "readback.ms"
    report = casars.tasks.msconvert(
        vis=str(path), outputvis=str(vis), outformat="msv2", padding="omitted",
        datagroups=["base", "corrected", "model"],
    )
    assert report.successful, report.describe()
    with gzip.open(fixture.with_name("sm_existing_append_casa.json.gz"), "rt") as file:
        expected = next(case["after"]["rows"] for case in json.load(file)["cases"]
                        if case["name"] == "append_then_selected_increment")
    expected.sort(key=lambda row: (row["time"], *row["antennas"]))
    with closing(open_table(vis)) as table:
        assert table.nrows() == len(expected) == 216
        order = np.lexsort(tuple(read_column(table, column)
                                 for column in ("ANTENNA2", "ANTENNA1", "TIME")))
        for column, key in (("TIME", "time"), ("FIELD_ID", "field"), ("SCAN_NUMBER", "scan_number"),
                            ("OBSERVATION_ID", "observation_id"), ("EXPOSURE", "exposure"),
                            ("INTERVAL", "interval")):
            np.testing.assert_array_equal(read_column(table, column)[order],
                                          [row[key] for row in expected], err_msg=column)
        np.testing.assert_array_equal(read_column(table, "WEIGHT")[order],
                                      [row["weight"] for row in expected])
        np.testing.assert_allclose(read_column(table, "UVW")[order],
                                   [row["uvw"] for row in expected], rtol=1e-4, atol=1e-4)
        flags = read_column(table, "FLAG")[order]
        count, correlations, channels = flags.shape
        expected_flags = np.asarray([row["flags"] for row in expected]).reshape(
            count, channels, correlations
        )
        np.testing.assert_array_equal(flags, expected_flags.swapaxes(1, 2))
        for column in ("DATA", "CORRECTED_DATA", "MODEL_DATA"):
            data = read_column(table, column)[order]
            pairs = np.asarray([row[column.lower()] for row in expected])
            values = (pairs[..., 0] + 1j * pairs[..., 1]).reshape(count, channels, correlations)
            values = values.swapaxes(1, 2)
            np.testing.assert_allclose(data, values, rtol=1e-4, atol=1e-6, err_msg=column)


@needs_measures
@pytest.mark.parametrize("change", ["unit", "field-order", "missing-model"])
def test_msv4_append_prediction_discards_failed_stage(tmp_path: Path, change: str) -> None:
    path = _msv4_scratch_append_fixture(tmp_path)
    sibling = shutil.copytree(path, tmp_path / "sibling.ps.zarr")
    original_sibling = _stored_msv4_files(sibling)
    fixture = REPO_ROOT / "libs/casa/casa-simulation/tests/data/sm_existing_append"
    component = shutil.copytree(fixture / "point.cl", tmp_path / "point.cl")
    sm = simulator(backend="cpu")
    assert sm.openfromms(str(path))
    assert sm.settimes(integrationtime="10s", usehourangle=False,
                       referencetime="UTC 2024/06/01/00:00:00")
    assert sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s")
    assert sm.setdata(fieldid=[0])
    assert sm.predict(complist=str(component), incremental=True)
    dataset, = (child for child in path.iterdir() if child.is_dir())
    if change == "field-order":
        from casars.tools import table as table_tool

        # Encode a valid reordered coordinate through the normal converter.
        # The existing field/source subgroup already contains both fields.
        native = tmp_path / "casa.ms"
        with closing(table_tool()) as table:
            assert table.open(str(native), nomodify=False)
            assert table.putcol("FIELD_ID", 1 - read_column(table, "FIELD_ID"))
        variant = tmp_path / "swapped.ps.zarr"
        report = casars.tasks.msconvert(vis=str(native), outputvis=str(variant), outformat="msv4")
        assert report.successful, report.describe()
        swapped, = variant.glob("*/field_name/c/0")
        original = dataset / "field_name" / "c" / "0"
        assert original.read_bytes() != swapped.read_bytes()
        shutil.copyfile(swapped, original)
    else:
        header = dataset / ("VISIBILITY/zarr.json" if change == "unit" else "zarr.json")
        changed = json.loads(header.read_text())
        if change == "unit":
            changed["attributes"]["units"] = "mJy"
        else:
            del changed["attributes"]["data_groups"]["model"]
        header.write_text(json.dumps(changed))
    previous = _stored_msv4_files(path)
    before = set(tmp_path.iterdir())
    message = {
        "unit": "DATA update requires Jy",
        "field-order": "prediction coordinates changed",
        "missing-model": "data group layout changed",
    }[change]
    with pytest.raises(NotImplementedError, match=message):
        sm.close()
    assert _stored_msv4_files(path) == previous
    assert _stored_msv4_files(sibling) == original_sibling
    assert set(tmp_path.iterdir()) == before


def _plan_append_simple_noise(path: Path, field: str, window: str, workers: int) -> simulator:
    sm = simulator(backend="cpu", workers=workers)
    assert sm.openfromms(str(path))
    assert sm.settimes(integrationtime="10s", usehourangle=False,
                       referencetime="UTC 2024/06/01/00:00:00")
    assert sm.observe(field, window, starttime="40s", stoptime="60s")
    assert sm.setdata(fieldid=[0], spwid=[0])
    assert sm.setseed(617)
    assert sm.setnoise(mode="simplenoise", simplenoise="0.1Jy")
    assert sm.corrupt()
    return sm


@needs_measures
@pytest.mark.parametrize("workers", [1, 4])
def test_append_then_simple_noise_updates_selected_old_and_new_rows(tmp_path: Path, workers: int) -> None:
    msv4 = _msv4_scratch_append_fixture(tmp_path)
    if workers == 4:
        original, = (child for child in msv4.iterdir() if child.is_dir())
        original.rename(msv4 / "~z")
    products = []
    for source, field, window, suffix in (
        (tmp_path / "casa.ms", "target", "band6", ".ms"),
        (msv4, "target_0", "band6_0", ".ps.zarr"),
    ):
        noisy = shutil.copytree(source, tmp_path / f"noisy{suffix}")
        if suffix == ".ms":
            # The native append starts a process-wide table and FFT cache.
            # Keep its persistent charge outside the small-budget MSv4 tests.
            subprocess.run(
                [sys.executable, "-c",
                 "from sys import argv\nfrom test_tools_simulator import _plan_append_simple_noise\n"
                 "assert _plan_append_simple_noise(*argv[1:4], int(argv[4])).close()",
                 str(noisy), field, window, str(workers)],
                cwd=Path(__file__).parent, check=True,
            )
        else:
            previous = _stored_msv4_files(noisy)
            sm = _plan_append_simple_noise(noisy, field, window, workers)
            assert _stored_msv4_files(noisy) == previous
            assert sm.close()
            current = _stored_msv4_files(noisy)
            dataset = next(key for key in previous if len(key.parts) == 2 and key.name == "zarr.json")
            groups = json.loads(previous[dataset])["attributes"]["data_groups"]
            changed = {groups[group]["correlated_data"] for group in ("base", "corrected")}
            for key, data in previous.items():
                if len(key.parts) < 3 or key.parts[1] not in changed or key.name == "zarr.json":
                    assert current[key] == data, key
            reopened = tmp_path / "noisy-reopened.ms"
            report = casars.tasks.msconvert(
                vis=str(noisy), outputvis=str(reopened), outformat="msv2", padding="omitted",
                datagroups=["base", "corrected", "model"],
            )
            assert report.successful, report.describe()
            noisy = reopened
        with closing(open_table(noisy)) as table:
            assert table.nrows() == 216
            order = np.lexsort(tuple(read_column(table, column)
                                     for column in ("ANTENNA2", "ANTENNA1", "TIME")))
            values = {column: read_column(table, column)[order] for column in (
                "TIME", "ANTENNA1", "ANTENNA2", "FIELD_ID", "SCAN_NUMBER", "EXPOSURE", "UVW",
                "FLAG", "WEIGHT", "DATA", "CORRECTED_DATA", "MODEL_DATA",
            )}
            products.append(values)
            selected = values["FIELD_ID"] == 0
            appended = values["SCAN_NUMBER"] == 3
            assert (selected & ~appended).sum() == (selected & appended).sum() == 72
            assert (~selected).sum() == 72
            np.testing.assert_array_equal(values["DATA"][~selected], 3 + 4j)
            np.testing.assert_array_equal(values["CORRECTED_DATA"][~selected], -5 + 6j)
            np.testing.assert_array_equal(values["CORRECTED_DATA"][selected], values["DATA"][selected])
            np.testing.assert_array_equal(values["MODEL_DATA"][~appended], 7 - 2j)
            np.testing.assert_array_equal(values["MODEL_DATA"][appended], 0)
            uncorrupted = np.where(appended[selected], 0, 3 + 4j)
            assert np.all(np.any(values["DATA"][selected] != uncorrupted[:, None, None], axis=(1, 2)))
    native, processing_set = products
    for column in native:
        if column == "UVW":
            np.testing.assert_allclose(processing_set[column], native[column], rtol=0, atol=1e-3)
        else:
            np.testing.assert_array_equal(processing_set[column], native[column], err_msg=column)


@needs_measures
def test_msv4_append_predicts_before_selected_simple_noise(tmp_path: Path) -> None:
    path = _msv4_scratch_append_fixture(tmp_path)
    sibling = shutil.copytree(path, tmp_path / "sibling.ps.zarr")
    preserved = _stored_msv4_files(sibling)
    fixture = REPO_ROOT / "libs/casa/casa-simulation/tests/data/sm_existing_append"
    component = shutil.copytree(fixture / "point.cl", tmp_path / "point.cl")
    products = []
    for label in ("predicted", "combined"):
        output = shutil.copytree(path, tmp_path / f"{label}.ps.zarr")
        original = _stored_msv4_files(output)
        sm = simulator(backend="cpu", workers=1)
        assert sm.openfromms(str(output))
        assert sm.settimes(integrationtime="10s", usehourangle=False,
                           referencetime="UTC 2024/06/01/00:00:00")
        assert sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s")
        assert sm.setdata(fieldid=[0], spwid=[0])
        assert sm.predict(complist=str(component), incremental=True)
        if label == "combined":
            assert sm.setseed(617)
            assert sm.setnoise(mode="simplenoise", simplenoise="0.1Jy")
            assert sm.corrupt()
        assert _stored_msv4_files(output) == original
        assert sm.close()
        vis = tmp_path / f"{label}.ms"
        report = casars.tasks.msconvert(
            vis=str(output), outputvis=str(vis), outformat="msv2", padding="omitted",
            datagroups=["base", "corrected", "model"],
        )
        assert report.successful, report.describe()
        with closing(open_table(vis)) as table:
            assert table.nrows() == 216
            order = np.lexsort(tuple(read_column(table, col) for col in ("ANTENNA2", "ANTENNA1", "TIME")))
            products.append({col: read_column(table, col)[order] for col in (
                "TIME", "ANTENNA1", "ANTENNA2", "FIELD_ID", "DATA_DESC_ID", "SCAN_NUMBER",
                "UVW", "FLAG", "WEIGHT", "EXPOSURE", "DATA", "CORRECTED_DATA", "MODEL_DATA",
            )})
    predicted, combined = products
    selected = predicted["FIELD_ID"] == 0
    appended = predicted["SCAN_NUMBER"] == 3
    assert (selected & appended).sum() == (selected & ~appended).sum() == 72
    assert (~selected).sum() == 72
    for column in predicted:
        if column in ("DATA", "CORRECTED_DATA"):
            np.testing.assert_array_equal(combined[column][~selected], predicted[column][~selected])
        else:
            np.testing.assert_array_equal(combined[column], predicted[column], err_msg=column)
    noise = (combined["DATA"] - predicted["DATA"])[selected]
    assert np.all(np.any(noise != 0, axis=(1, 2)))
    assert 0.08 < noise.real.std() < 0.12
    assert 0.08 < noise.imag.std() < 0.12
    np.testing.assert_array_equal(combined["CORRECTED_DATA"][selected], combined["DATA"][selected])
    assert _stored_msv4_files(sibling) == preserved


def _apply_ordered_append_steps(output: str, component: str, *steps: str) -> None:
    field, window = ("target_0", "band6_0") if output.endswith(".ps.zarr") else ("target", "band6")
    sm = simulator(backend="cpu", workers=1)
    assert sm.openfromms(output)
    assert sm.settimes(integrationtime="10s", usehourangle=False,
                       referencetime="UTC 2024/06/01/00:00:00")
    if "append" in steps:
        assert sm.setdata(fieldid=[0], spwid=[0])
    else:
        steps = ("append", *steps)
    for step in steps:
        if step == "append":
            assert sm.observe(field, window, starttime="40s", stoptime="60s")
            assert sm.setdata(fieldid=[0], spwid=[0])
        elif step == "noise":
            assert sm.setseed(617)
            assert sm.setnoise(mode="simplenoise", simplenoise="2e-8Jy")
            assert sm.corrupt()
        else:
            if step == "predict-zero":
                assert sm.setdata(fieldid=[0], spwid=[0],
                                  msselect="SCAN_NUMBER < 3 AND real(DATA[1,1]) == 0")
            assert sm.predict(complist=component, incremental=True)
    assert sm.close()


@needs_measures
@pytest.mark.parametrize("outformat", ["msv2", "msv4"])
@pytest.mark.parametrize("noise_position", ["after-append", "before-append"])
def test_append_applies_selected_simple_noise_before_incremental_prediction(
    tmp_path: Path, outformat: str, noise_position: str,
) -> None:
    from casars.tools import table as table_tool

    native = _msv2_scratch_append_fixture(tmp_path)
    fixture = REPO_ROOT / "libs/casa/casa-simulation/tests/data/sm_existing_append"
    component = shutil.copytree(fixture / "point.cl", tmp_path / "point.cl")
    suffix = ".ps.zarr" if outformat == "msv4" else ".ms"
    columns = (
        "TIME", "ANTENNA1", "ANTENNA2", "FIELD_ID", "SCAN_NUMBER", "UVW", "FLAG",
        "WEIGHT", "EXPOSURE", "DATA", "CORRECTED_DATA", "MODEL_DATA",
    )

    def run(name: str, steps: tuple[str, ...]) -> dict[str, np.ndarray]:
        output = shutil.copytree(source, tmp_path / (name + suffix))
        arguments = (str(output), str(component), *steps)
        if outformat == "msv2":
            # The native writer charges process-wide caches. Small-budget
            # MSv4 tests in this process must start without that charge.
            subprocess.run(
                [sys.executable, "-c",
                 "from sys import argv\nfrom test_tools_simulator import _apply_ordered_append_steps\n"
                 "_apply_ordered_append_steps(*argv[1:])", *arguments],
                cwd=Path(__file__).parent, check=True,
            )
        else:
            _apply_ordered_append_steps(*arguments)
        if outformat == "msv4":
            vis = tmp_path / f"{name}.ms"
            report = casars.tasks.msconvert(
                vis=str(output), outputvis=str(vis), outformat="msv2", padding="omitted",
                datagroups=["base", "corrected", "model"],
            )
            assert report.successful, report.describe()
            output = vis
        with closing(open_table(output)) as table:
            assert table.nrows() == 216
            data = {key: read_column(table, key) for key in columns}
            assert table.getcoldesc("DATA")["valueType"] == "complex"
            order = np.lexsort((data["ANTENNA2"], data["ANTENNA1"], data["TIME"]))
            return {key: value[order] for key, value in data.items()}

    with closing(table_tool()) as table:
        assert table.open(str(native), nomodify=False)
        old_selected = read_column(table, "FIELD_ID") == 0
        data = read_column(table, "DATA").copy()
        data[old_selected] = 0
        assert table.putcol("DATA", np.moveaxis(data, 0, -1))
    if outformat == "msv4":
        source = tmp_path / "zero.ps.zarr"
        _project_append_groups(native, source)
    else:
        source = native
    predicted = run("predicted", ("predict",))
    selected = predicted["FIELD_ID"] == 0
    appended = predicted["SCAN_NUMBER"] == 3
    assert (selected & appended).sum() == (selected & ~appended).sum() == 72
    assert (~selected).sum() == 72
    with closing(table_tool()) as table:
        assert table.open(str(native), nomodify=False)
        keys = [read_column(table, key) for key in ("ANTENNA2", "ANTENNA1", "TIME")]
        old_order = np.lexsort(keys)
        np.testing.assert_array_equal(keys[2][old_order], predicted["TIME"][~appended])
        # A stored visibility of -p cancels the same component prediction p.
        data[old_order[old_selected[old_order]]] = -predicted["DATA"][selected & ~appended]
        assert table.putcol("DATA", np.moveaxis(data, 0, -1))
    if outformat == "msv4":
        source = tmp_path / "cancellation.ps.zarr"
        _project_append_groups(native, source)

    cancellation = run("cancellation-only", ("predict",))
    noise_steps = ("noise", "append") if noise_position == "before-append" else ("noise",)
    noisy = run("noisy", noise_steps)
    forward = run("forward", ("predict", "noise"))
    reverse = run("reverse", (*noise_steps, "predict"))
    np.testing.assert_array_equal(cancellation["DATA"][selected & ~appended], 0)
    # The table tool promotes reads to complex128; the stored add rounds to f32.
    sequential = (noisy["DATA"].astype(np.complex64) + predicted["DATA"].astype(np.complex64))
    original = selected & ~appended
    assert np.count_nonzero(sequential[original] - forward["DATA"][original]) > 500
    if noise_position == "before-append":
        np.testing.assert_array_equal(noisy["DATA"][appended], 0)
        np.testing.assert_array_equal(reverse["DATA"][appended], predicted["DATA"][appended])
    for key in columns:
        if key in ("DATA", "CORRECTED_DATA"):
            np.testing.assert_array_equal(reverse[key][selected], sequential[selected])
            np.testing.assert_array_equal(reverse[key][~selected], cancellation[key][~selected])
        else:
            np.testing.assert_array_equal(reverse[key], forward[key], err_msg=key)
    if outformat == "msv2":
        queried = run("queried", (*noise_steps, "predict", "predict-zero"))
        visits = selected & ~appended & (reverse["DATA"][:, 0, 0].real == 0)
        assert 0 < np.count_nonzero(visits) < 72
        changed = np.any(queried["DATA"] != reverse["DATA"], axis=(1, 2))
        np.testing.assert_array_equal(changed, visits)
        np.testing.assert_array_equal(queried["CORRECTED_DATA"][~visits],
                                      reverse["CORRECTED_DATA"][~visits])
        np.testing.assert_array_equal(queried["MODEL_DATA"], reverse["MODEL_DATA"])


@needs_measures
def test_msv4_append_refuses_noise_and_prediction_with_different_selections(tmp_path: Path) -> None:
    path = _msv4_scratch_append_fixture(tmp_path)
    fixture = REPO_ROOT / "libs/casa/casa-simulation/tests/data/sm_existing_append"
    component = shutil.copytree(fixture / "point.cl", tmp_path / "point.cl")
    previous = _stored_msv4_files(path)
    sm = simulator(backend="cpu")
    assert sm.openfromms(str(path))
    assert sm.settimes(integrationtime="10s", usehourangle=False,
                       referencetime="UTC 2024/06/01/00:00:00")
    assert sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s")
    assert sm.setdata(fieldid=[0], spwid=[0])
    assert sm.setnoise(mode="simplenoise", simplenoise="0.1Jy")
    assert sm.corrupt()
    assert sm.setdata(fieldid=[1], spwid=[0])
    assert sm.predict(complist=str(component), incremental=True)
    before = set(tmp_path.iterdir())
    with pytest.raises(NotImplementedError, match="the same field and window selection"):
        sm.close()
    assert _stored_msv4_files(path) == previous
    assert set(tmp_path.iterdir()) == before


def _existing_scratch_append_session(path: Path) -> simulator:
    sm = simulator(backend="cpu", workers=1)
    assert sm.openfromms(str(path))
    assert sm.settimes(integrationtime="10s", usehourangle=False,
                       referencetime="UTC 2024/06/01/00:00:00")
    return sm


@needs_measures
def test_msv4_prediction_before_append_updates_only_original_selection(tmp_path: Path) -> None:
    source = _msv4_scratch_append_fixture(tmp_path)
    fixture = REPO_ROOT / "libs/casa/casa-simulation/tests/data/sm_existing_append"
    component = shutil.copytree(fixture / "point.cl", tmp_path / "point.cl")
    original = _stored_msv4_files(source)
    dataset = next(path for path in original if len(path.parts) == 2 and path.name == "zarr.json")
    groups = json.loads(original[dataset])["attributes"]["data_groups"]
    visibility = {group["correlated_data"] for group in groups.values()}
    observations = []
    for predict in (False, True):
        label = "predicted" if predict else "append-only"
        output = shutil.copytree(source, tmp_path / f"{label}.ps.zarr")
        sm = _existing_scratch_append_session(output)
        if predict:
            assert sm.setdata(fieldid=[0], spwid=[0])
            assert sm.predict(complist=str(component), incremental=True)
        assert sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s")
        assert _stored_msv4_files(output) == original
        assert sm.close()
        after = _stored_msv4_files(output)
        for key, contents in original.items():
            if len(key.parts) < 3 or key.parts[1] not in visibility or key.name == "zarr.json":
                assert after[key] == contents, key
        path = tmp_path / f"{label}.ms"
        report = casars.tasks.msconvert(
            vis=str(output), outputvis=str(path), outformat="msv2", padding="omitted",
            datagroups=["base", "corrected", "model"],
        )
        assert report.successful, report.describe()
        with closing(open_table(path)) as table:
            assert table.nrows() == 216
            order = np.lexsort(tuple(read_column(table, key) for key in ("ANTENNA2", "ANTENNA1", "TIME")))
            observations.append({key: read_column(table, key)[order] for key in (
                "TIME", "FIELD_ID", "SCAN_NUMBER", "ANTENNA1", "ANTENNA2", "DATA_DESC_ID",
                "UVW", "WEIGHT", "FLAG", "EXPOSURE", "DATA", "CORRECTED_DATA", "MODEL_DATA",
            )})

    plain, predicted = observations
    appended = plain["SCAN_NUMBER"] == 3
    selected = (plain["FIELD_ID"] == 0) & ~appended
    assert selected.sum() == appended.sum() == 72
    for key, actual in predicted.items():
        if key in ("DATA", "CORRECTED_DATA", "MODEL_DATA"):
            assert np.all(np.any(actual[selected] != plain[key][selected], axis=(1, 2))), key
            np.testing.assert_array_equal(actual[~selected], plain[key][~selected], err_msg=key)
            np.testing.assert_array_equal(actual[appended], 0, err_msg=key)
        else:
            np.testing.assert_array_equal(actual, plain[key], err_msg=key)
    assert _stored_msv4_files(source) == original


@needs_measures
@pytest.mark.parametrize("profile", ["replace", "mixed-scan-extents"])
def test_msv4_prediction_before_append_refuses_other_profiles(tmp_path: Path, profile: str) -> None:
    source = _msv4_scratch_append_fixture(tmp_path)
    fixture = REPO_ROOT / "libs/casa/casa-simulation/tests/data/sm_existing_append"
    component = shutil.copytree(fixture / "point.cl", tmp_path / "point.cl")
    sibling = shutil.copytree(source, tmp_path / "sibling.ps.zarr")
    before = set(tmp_path.iterdir())
    original = _stored_msv4_files(source)
    sm = _existing_scratch_append_session(source)
    assert sm.setdata(fieldid=[0], spwid=[0])
    assert sm.predict(complist=str(component), incremental=profile != "replace")
    if profile == "replace":
        with pytest.raises(NotImplementedError, match="before observe or observemany"):
            sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s")
    else:
        assert sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s")
        assert sm.setdata(fieldid=[0], spwid=[0])
        assert sm.predict(complist=str(component), incremental=True)
        with pytest.raises(NotImplementedError, match="only one subsequent simple-noise application"):
            sm.close()
    assert _stored_msv4_files(source) == _stored_msv4_files(sibling) == original
    assert set(tmp_path.iterdir()) == before


@needs_measures
@pytest.mark.parametrize("early_field", [0, 1])
@pytest.mark.parametrize("early_operation", ["predict", "noise"])
def test_msv4_prediction_and_noise_across_append(
    tmp_path: Path, early_field: int, early_operation: str,
) -> None:
    source = _msv4_scratch_append_fixture(tmp_path)
    fixture = REPO_ROOT / "libs/casa/casa-simulation/tests/data/sm_existing_append"
    component = shutil.copytree(fixture / "point.cl", tmp_path / "point.cl")
    original = _stored_msv4_files(source)
    products = []
    for label, predict, noise in (
        ("append-only", False, False), ("predicted", True, False),
        ("noisy", False, True), ("combined", True, True),
    ):
        output = shutil.copytree(source, tmp_path / f"{label}.ps.zarr")
        sm = _existing_scratch_append_session(output)
        enabled = {"predict": predict, "noise": noise}
        later_operation = "noise" if early_operation == "predict" else "predict"
        for step, field in ((early_operation, early_field), ("append", 0), (later_operation, 0)):
            if step == "append":
                assert sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s")
            elif enabled[step]:
                assert sm.setdata(fieldid=[field], spwid=[0])
                if step == "predict":
                    assert sm.predict(complist=str(component), incremental=True)
                else:
                    assert sm.setseed(617)
                    assert sm.setnoise(mode="simplenoise", simplenoise="0.1Jy")
                    assert sm.corrupt()
        assert _stored_msv4_files(output) == original
        assert sm.close()
        vis = tmp_path / f"{label}.ms"
        report = casars.tasks.msconvert(
            vis=str(output), outputvis=str(vis), outformat="msv2", padding="omitted",
            datagroups=["base", "corrected", "model"],
        )
        assert report.successful, report.describe()
        with closing(open_table(vis)) as table:
            assert table.nrows() == 216
            order = np.lexsort(tuple(read_column(table, key) for key in ("ANTENNA2", "ANTENNA1", "TIME")))
            products.append({key: read_column(table, key)[order] for key in (
                "TIME", "FIELD_ID", "SCAN_NUMBER", "ANTENNA1", "ANTENNA2", "DATA_DESC_ID",
                "UVW", "WEIGHT", "FLAG", "EXPOSURE", "DATA", "CORRECTED_DATA", "MODEL_DATA",
            )})

    plain, predicted, noisy, combined = products
    appended = plain["SCAN_NUMBER"] == 3
    old = (plain["FIELD_ID"] == early_field) & ~appended
    target = plain["FIELD_ID"] == 0
    assert appended.sum() == old.sum() == 72 and target.sum() == 144
    if early_operation == "predict":
        model, noise = old, target
        np.testing.assert_array_equal(combined["MODEL_DATA"][appended], 0)
    else:
        model, noise = target, old
        for key in ("DATA", "CORRECTED_DATA", "MODEL_DATA"):
            np.testing.assert_array_equal(noisy[key][appended], 0, err_msg=key)
            np.testing.assert_array_equal(combined[key][appended], predicted[key][appended], err_msg=key)
    assert np.all(np.any(predicted["MODEL_DATA"][model] != plain["MODEL_DATA"][model], axis=(1, 2)))
    np.testing.assert_array_equal(noisy["MODEL_DATA"], plain["MODEL_DATA"])
    np.testing.assert_array_equal(combined["MODEL_DATA"], predicted["MODEL_DATA"])
    for key, actual in combined.items():
        if key in ("DATA", "CORRECTED_DATA"):
            np.testing.assert_array_equal(actual[noise & ~model], noisy[key][noise & ~model], err_msg=key)
            np.testing.assert_array_equal(actual[~noise], predicted[key][~noise], err_msg=key)
        elif key != "MODEL_DATA":
            np.testing.assert_array_equal(actual, plain[key], err_msg=key)
    np.testing.assert_array_equal(combined["CORRECTED_DATA"][noise], combined["DATA"][noise])
    mixed_draws = (combined["DATA"] - predicted["DATA"])[noise]
    standalone_draws = (noisy["DATA"] - plain["DATA"])[noise]
    assert np.all(np.any(mixed_draws != 0, axis=(1, 2)))
    np.testing.assert_allclose(mixed_draws, standalone_draws, rtol=0, atol=1e-6)
    assert _stored_msv4_files(source) == original


@needs_measures
@pytest.mark.parametrize(("mode", "settings"), [
    ("tsys-manual", {"tau": 0.065, "tatmos": 20.0, "tground": 275.0, "senscoeff": -1.0}),
    ("tsys-atm", {"pwv": "0.8mm", "tground": 269.0, "senscoeff": -1.0}),
])
def test_msv4_append_tsys_uses_selected_window_and_stored_exposure(
    tmp_path: Path, mode: str, settings: dict[str, float | str]
) -> None:
    draws = []
    for exposure in (10, 20):
        path = tmp_path / f"source-{exposure}.ps.zarr"
        sm = simulator(backend="cpu", workers=1)
        assert sm.open(str(path), outformat="msv4")
        configure(sm)
        assert sm.setspwindow(spwname="H", freq="1.45GHz", deltafreq="1MHz",
                              freqresolution="1MHz", nchannels=4, stokes="RR LL")
        assert sm.observe("F", "L", starttime="0s", stoptime="10s")
        assert sm.settimes(integrationtime=f"{exposure}s", usehourangle=False,
                           referencetime=REFERENCE)
        # Vary the stored exposure without moving the integration centre.
        assert sm.observe("F", "H", starttime=f"{15 - exposure // 2}s",
                           stoptime=f"{15 + exposure // 2}s")
        assert sm.close()

        assert sm.openfromms(str(path))
        assert sm.settimes(integrationtime="20s", usehourangle=False, referencetime=REFERENCE)
        assert sm.observe("F_0", "H_1", starttime="40s", stoptime="60s")
        assert sm.setdata(spwid=[1])
        assert sm.setseed(617)
        assert sm.setnoise(mode=mode, **settings)
        assert sm.corrupt()
        assert sm.close()

        data = {}
        # Read each stored dataset. The converter cannot combine datasets
        # with different integration intervals within the same window.
        for index, dataset in enumerate(child for child in path.iterdir() if child.is_dir()):
            subset = tmp_path / f"subset-{exposure}-{index}.ps.zarr"
            subset.mkdir()
            shutil.copyfile(path / "zarr.json", subset / "zarr.json")
            shutil.copytree(dataset, subset / dataset.name)
            reopened = tmp_path / f"read-{exposure}-{index}.ms"
            report = casars.tasks.msconvert(
                vis=str(subset), outputvis=str(reopened), outformat="msv2", padding="omitted",
            )
            assert report.successful, report.describe()
            with closing(open_table(reopened)) as table:
                assert table.nrows() == 10
                scan, = np.unique(read_column(table, "SCAN_NUMBER"))
                expected = [10.0, exposure, 20.0][scan - 1]
                np.testing.assert_array_equal(read_column(table, "EXPOSURE"), expected)
                data[scan] = read_column(table, "DATA")
        assert set(data) == {1, 2, 3}
        np.testing.assert_array_equal(data[1], 0)
        assert all(np.all(np.any(data[scan] != 0, axis=(1, 2))) for scan in (2, 3))
        draws.append((data[2], data[3]))
    np.testing.assert_allclose(draws[1][0], draws[0][0] / np.sqrt(2), rtol=3e-6, atol=1e-7)
    np.testing.assert_array_equal(draws[1][1], draws[0][1])


@needs_measures
@pytest.mark.parametrize("incompatible", ["unit", "flags", "field-source"])
def test_msv4_full_group_append_refuses_incompatible_scratch(tmp_path: Path, incompatible: str) -> None:
    path = _msv4_scratch_append_fixture(tmp_path)
    stored, = (child for child in path.iterdir() if child.is_dir())
    header = stored / "zarr.json"
    group = json.loads(header.read_text())
    corrected = group["attributes"]["data_groups"]["corrected"]
    if incompatible == "unit":
        variable = stored / corrected["correlated_data"] / "zarr.json"
        metadata = json.loads(variable.read_text())
        metadata["attributes"]["units"] = "mJy"
        variable.write_text(json.dumps(metadata))
        message = "corrected and model groups must use Jy"
    elif incompatible == "flags":
        shutil.copytree(stored / corrected["flag"], stored / "FLAG_CORRECTED")
        corrected["flag"] = "FLAG_CORRECTED"
        header.write_text(json.dumps(group))
        message = "groups must share base flags"
    else:
        base = stored / corrected["field_and_source"]
        alternate = stored / "field_and_source_corrected_xds"
        shutil.copytree(base, alternate)
        for direction, field in ((0.1, base), (0.2, alternate)):
            phase = field / "FIELD_PHASE_CENTER_DIRECTION" / "zarr.json"
            metadata = json.loads(phase.read_text())
            # The phase centres and names are equal. These actual source
            # directions differ in each subgroup; absent chunks read the fill.
            metadata["fill_value"] = direction
            source = field / "SOURCE_DIRECTION"
            source.mkdir()
            (source / "zarr.json").write_text(json.dumps(metadata))
        corrected["field_and_source"] = alternate.name
        header.write_text(json.dumps(group))
        message = "groups must share the same field_and_source dataset"
    previous = _stored_msv4_files(path)
    sm = simulator(backend="cpu")
    assert sm.openfromms(str(path))
    assert sm.settimes(integrationtime="10s", usehourangle=False,
                       referencetime="UTC 2024/06/01/00:00:00")
    with pytest.raises(NotImplementedError, match=message):
        sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s")
    assert sm.close()
    assert _stored_msv4_files(path) == previous


@needs_measures
@pytest.mark.parametrize(
    ("many", "project", "late_name"),
    [(False, "continued", False), (True, "continued", False),
     (False, "CASA simulation", False), (True, "continued", True)],
    ids=["single", "two-fields", "same-project", "late-original-name"],
)
def test_msv4_append_creates_one_new_observing_session(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], many: bool, project: str, late_name: bool
) -> None:
    path = _msv4_scratch_append_fixture(tmp_path)
    existing, = (child for child in path.iterdir() if child.is_dir())
    if late_name:
        existing = existing.rename(path / "~z")
    original = _stored_msv4_files(path)
    before = json.loads((existing / "zarr.json").read_text())["attributes"]["observation_info"]
    sm = simulator(backend="cpu", workers=4)
    assert sm.openfromms(str(path))
    assert sm.settimes(integrationtime="10s", usehourangle=False,
                       referencetime="UTC 2024/06/01/00:00:00")
    if many:
        assert sm.observemany(
            sourcenames=["target_0", "offset_1"], spwname="band6_0",
            starttimes=["40s", "60s"], stoptimes=["60s", "80s"],
            add_observation=True, project=project, observer="CASA simulator",
        )
    else:
        assert sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s",
                          add_observation=True, project=project, observer="CASA simulator")
    assert _stored_msv4_files(path) == original
    assert sm.close()
    assert "OBSERVATION.TIME_RANGE" in capfd.readouterr().err
    after = _stored_msv4_files(path)
    assert {key: after[key] for key in original} == original

    appended = sorted(child for child in path.iterdir() if child.is_dir() and child != existing)
    assert len(appended) == (2 if many else 1)
    headers = [json.loads((child / "zarr.json").read_text())["attributes"] for child in appended]
    info = headers[0]["observation_info"]
    assert all(record["observation_info"] == info for record in headers)
    assert info["project_UID"] == project
    assert info["observer"] == ["CASA simulator"]
    assert info["release_date"] == "1858-11-17T00:00:00.000000"
    assert all(record["creation_date"] != info["release_date"] for record in headers)
    assert info["session_reference_UID"] != before.get("session_reference_UID")
    assert all(set(record["data_groups"]) == {"base", "corrected", "model"} for record in headers)
    original_antennas = _stored_msv4_files(existing / "antenna_xds")
    for child in appended:
        antennas = _stored_msv4_files(child / "antenna_xds")
        assert json.loads(antennas.pop(Path("zarr.json")))["attributes"]["overall_telescope_name"] == "Unknown"
        assert antennas == {key: value for key, value in original_antennas.items()
                            if key != Path("zarr.json")}

    reopened = simulator(backend="cpu")
    assert reopened.openfromms(str(path))
    assert reopened.close()
    vis = tmp_path / "readback.ms"
    report = casars.tasks.msconvert(
        vis=str(path), outputvis=str(vis), outformat="msv2", padding="omitted",
        datagroups=["base", "corrected", "model"],
    )
    assert report.successful, report.describe()
    with closing(open_table(vis)) as table:
        scans = read_column(table, "SCAN_NUMBER")
        old = scans <= 2
        assert old.sum() == 144
        assert (~old).sum() == (144 if many else 72)
        np.testing.assert_array_equal(read_column(table, "OBSERVATION_ID")[old], 0)
        np.testing.assert_array_equal(read_column(table, "OBSERVATION_ID")[~old], 1)
        for column in ("DATA", "CORRECTED_DATA", "MODEL_DATA"):
            np.testing.assert_array_equal(read_column(table, column)[~old], 0)
        np.testing.assert_array_equal(np.unique(scans[~old]), [3, 4] if many else [3])
    with closing(open_table(vis / "OBSERVATION")) as table:
        assert read_column(table, "PROJECT") == ["CASA simulation", project]
        assert read_column(table, "TELESCOPE_NAME") == ["ALMA", "Unknown"]
        assert read_column(table, "RELEASE_DATE")[1] == 0.0
    with closing(open_table(vis / "POINTING")) as table:
        assert table.nrows() == (64 if many else 48)

    if many:
        # An older dataset can omit its optional overall name. Its
        # fallback must leave the other session's declaration intact.
        header = existing / "antenna_xds" / "zarr.json"
        metadata = json.loads(header.read_text())
        del metadata["attributes"]["overall_telescope_name"]
        header.write_text(json.dumps(metadata))
        mixed = tmp_path / "mixed.ms"
        report = casars.tasks.msconvert(vis=str(path), outputvis=str(mixed),
                                         outformat="msv2", padding="omitted")
        assert report.successful, report.describe()
        with closing(open_table(mixed / "OBSERVATION")) as table:
            assert read_column(table, "TELESCOPE_NAME") == ["ALMA", "Unknown"]


@needs_measures
def test_msv4_conversion_keeps_telescope_without_optional_declaration(tmp_path: Path) -> None:
    path = _msv4_scratch_append_fixture(tmp_path)
    header, = path.glob("*/antenna_xds/zarr.json")
    metadata = json.loads(header.read_text())
    del metadata["attributes"]["overall_telescope_name"]
    header.write_text(json.dumps(metadata))
    vis = tmp_path / "native.ms"
    report = casars.tasks.msconvert(vis=str(path), outputvis=str(vis), outformat="msv2")
    assert report.successful, report.describe()
    with closing(open_table(vis / "OBSERVATION")) as table:
        assert read_column(table, "TELESCOPE_NAME") == ["ALMA"]


@needs_measures
@pytest.mark.parametrize("oversized", ["project", "pointings", "header"])
def test_msv4_append_admits_the_new_observation_before_copying(
    request: pytest.FixtureRequest, tmp_path: Path, oversized: str
) -> None:
    if _run_in_clean_process(request):
        return
    path = _msv4_scratch_append_fixture(tmp_path)
    original = _stored_msv4_files(path)
    sm = simulator(backend="cpu", memory_budget=4 << 20)
    assert sm.openfromms(str(path))
    assert sm.settimes(integrationtime="10s", usehourangle=False,
                       referencetime="UTC 2024/06/01/00:00:00")
    if oversized == "header":
        assert sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s",
                          add_observation=True, project="P" * (512 << 10))
        with pytest.raises(RuntimeError, match="new MSv4 observing session's header"):
            sm.close()
    else:
        with pytest.raises(RuntimeError, match="MSv4 simulator's appended scan plan"):
            if oversized == "project":
                sm.observe("target_0", "band6_0", starttime="40s", stoptime="60s",
                           add_observation=True, project="P" * (4 << 20))
            else:
                sm.observemany(sourcenames=["target_0"] * 100_000, spwname="band6_0",
                               starttimes=["40s"] * 100_000, stoptimes=["50s"] * 100_000,
                               add_observation=True)
        assert sm.close()
    assert _stored_msv4_files(path) == original
    assert all(not entry.name.startswith(".scratch.ps.zarr") for entry in tmp_path.iterdir())


@needs_measures
def test_msv4_refused_first_field_leaves_the_next_hour_angle_unchanged(
    request: pytest.FixtureRequest, tmp_path: Path
) -> None:
    if _run_in_clean_process(request):
        return
    source = _msv4_scratch_append_fixture(tmp_path)
    results = []
    for initial_failure in (True, False):
        path = tmp_path / f"trial-{initial_failure}.ps.zarr"
        shutil.copytree(source, path)
        original = _stored_msv4_files(path)
        sm = simulator(backend="cpu", memory_budget=4 << 20)
        assert sm.openfromms(str(path))
        assert sm.settimes(integrationtime="10s", usehourangle=True,
                           referencetime="UTC 2024/06/01/00:00:00")
        if initial_failure:
            with pytest.raises(RuntimeError, match="extending stored simulation integrations"):
                sm.observemany(sourcenames=["target_0"] * 25_000, spwname="band6_0",
                               starttimes=["40s"] * 25_000, stoptimes=["50s"] * 25_000,
                               add_observation=True)
            assert _stored_msv4_files(path) == original
        assert sm.observe("offset_1", "band6_0", starttime="40s", stoptime="60s")
        assert sm.close()
        vis = tmp_path / f"trial-{initial_failure}.ms"
        report = casars.tasks.msconvert(vis=str(path), outputvis=str(vis),
                                         outformat="msv2", padding="omitted")
        assert report.successful, report.describe()
        with closing(open_table(vis)) as table:
            appended = read_column(table, "SCAN_NUMBER") == 3
            assert appended.sum() == 72
            results.append(read_column(table, "TIME")[appended])
    np.testing.assert_array_equal(*results)


@needs_measures
@pytest.mark.parametrize("reverse", [False, True], ids=["name-length", "scan-order"])
def test_msv4_append_uses_max_scan_with_long_dataset_names(tmp_path: Path, reverse: bool) -> None:
    path = tmp_path / "append.ps.zarr"
    sm = simulator(backend="cpu")
    assert sm.open(str(path), outformat="msv4")
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="20s")
    assert sm.observe("F", "L", starttime="20s", stoptime="40s")
    assert sm.close()
    first, second = sorted(entry for entry in path.iterdir() if entry.is_dir())
    short, long = ("a", "z" * 253)
    first.rename(path / (long if reverse else short))
    second.rename(path / (short if reverse else long))
    previous = _stored_msv4_files(path)

    continuation = _msv4_append_session(path)
    assert continuation.observe("F_0", "L_0", starttime="40s", stoptime="60s")
    assert continuation.close()
    actual = _stored_msv4_files(path)
    assert {name: actual[name] for name in previous} == previous
    created = {name.parts[0] for name in actual.keys() - previous.keys()}
    assert len(created) == 1 and len(next(iter(created))) < 64
    vis = tmp_path / "reopened.ms"
    report = casars.tasks.msconvert(
        vis=str(path), outputvis=str(vis), outformat="msv2", padding="omitted"
    )
    assert report.successful, report.describe()
    with closing(open_table(vis)) as table:
        assert table.nrows() == 60
        np.testing.assert_array_equal(np.unique(read_column(table, "SCAN_NUMBER")), [1, 2, 3])


@needs_measures
@pytest.mark.parametrize("metadata_change", ["missing-processor", "overall-telescope"])
def test_msv4_append_inherits_telescope_and_missing_processor(
    tmp_path: Path, metadata_change: str
) -> None:
    path = tmp_path / "append.ps.zarr"
    _msv4_append_fixture(path)
    source = next(entry for entry in path.iterdir() if entry.is_dir())
    group = source / "zarr.json"
    antennas = source / "antenna_xds"
    if metadata_change == "missing-processor":
        metadata = json.loads(group.read_text())
        del metadata["attributes"]["processor_info"]
        group.write_text(json.dumps(metadata))
    else:
        metadata = json.loads((antennas / "zarr.json").read_text())
        metadata["attributes"]["overall_telescope_name"] = "Merged Array"
        (antennas / "zarr.json").write_text(json.dumps(metadata))
    previous = _stored_msv4_files(path)

    sm = _msv4_append_session(path)
    assert sm.observe("F_0", "L_0", starttime="20s", stoptime="40s")
    assert sm.close()
    result = next(entry for entry in path.iterdir() if entry.is_dir() and entry != source)
    old_attributes = json.loads(group.read_text())["attributes"]
    new_attributes = json.loads((result / "zarr.json").read_text())["attributes"]
    assert ("processor_info" in new_attributes) == ("processor_info" in old_attributes)
    assert new_attributes.get("processor_info") == old_attributes.get("processor_info")
    assert _stored_msv4_files(result / "antenna_xds") == _stored_msv4_files(antennas)
    current = _stored_msv4_files(path)
    assert {name: current[name] for name in previous} == previous


@needs_measures
@pytest.mark.parametrize("profile", ["unit", "consolidated", "replacement", "budget", "grown-root"])
def test_msv4_append_refusal_preserves_the_store(
    request: pytest.FixtureRequest, tmp_path: Path, profile: str
) -> None:
    if profile in ("budget", "grown-root") and _run_in_clean_process(request):
        return
    path = tmp_path / "kept.ps.zarr"
    _msv4_append_fixture(path)
    if profile == "unit":
        unit = next(path.glob("*/VISIBILITY/zarr.json"))
        metadata = json.loads(unit.read_text())
        metadata["attributes"]["units"] = "mJy"
        unit.write_text(json.dumps(metadata))
    if profile == "consolidated":
        root = path / "zarr.json"
        metadata = json.loads(root.read_text())
        metadata["consolidated_metadata"] = {
            "kind": "inline", "must_understand": False, "metadata": {},
        }
        root.write_text(json.dumps(metadata))
    sm = _msv4_append_session(path, 4 << 20 if profile in ("budget", "grown-root") else 512 << 20)
    previous = _stored_msv4_files(path)
    if profile == "unit":
        with pytest.raises(NotImplementedError, match="base Jy group"):
            sm.observe("F_0", "L_0", starttime="20s", stoptime="40s")
    else:
        stop = "1000000s" if profile == "budget" else "40s"
        assert sm.observe("F_0", "L_0", starttime="20s", stoptime=stop)
        if profile == "replacement":
            displaced = tmp_path / "displaced.ps.zarr"
            path.rename(displaced)
            shutil.copytree(displaced, path)
            (path / "replacement-marker").write_bytes(b"foreign")
            assert _stored_msv4_files(displaced) == previous
            previous = _stored_msv4_files(path)
        if profile == "grown-root":
            root = path / "zarr.json"
            metadata = json.loads(root.read_text())
            metadata["attributes"]["note"] = "A" * (2 << 20)
            root.write_text(json.dumps(metadata))
            previous = _stored_msv4_files(path)
        expected = {
            "consolidated": (NotImplementedError, "consolidated metadata"),
            "replacement": (RuntimeError, "changed since the stored scans"),
            "budget": (RuntimeError, "resource policy"),
            "grown-root": (RuntimeError, "append's stored root metadata"),
        }
        kind, message = expected[profile]
        with pytest.raises(kind, match=message):
            sm.close()
    assert _stored_msv4_files(path) == previous
    assert all(not entry.name.startswith(".kept.ps.zarr") for entry in tmp_path.iterdir())


@needs_measures
def test_creation_format_refusals_leave_existing_session_or_product(tmp_path: Path) -> None:
    path = tmp_path / "kept.ms"
    sm = simulator()
    assert sm.open(str(path), outformat="msv4")
    with pytest.raises(ValueError, match="outformat"):
        sm.open(str(tmp_path / "invalid"), outformat="fits")
    assert sm.name() == str(path)
    assert not list(tmp_path.iterdir())
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="20s")
    assert sm.close()

    original = (path / "zarr.json").read_bytes()
    assert sm.open(str(path), outformat="msv4")
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="10s")
    with pytest.raises(RuntimeError, match="exists"):
        sm.close()
    assert (path / "zarr.json").read_bytes() == original
    assert list(tmp_path.iterdir()) == [path]


@needs_measures
@pytest.mark.parametrize("duplicate_names", [False, True])
def test_empty_or_ambiguous_msv4_does_not_publish(tmp_path: Path, duplicate_names: bool) -> None:
    sm = simulator()
    assert sm.open(str(tmp_path / "invalid.ps.zarr"), outformat="msv4")
    if duplicate_names:
        configure(sm, duplicate_names=True)
        assert sm.observe("F", "L", starttime="0s", stoptime="10s")
    expected = "distinct antenna names" if duplicate_names else "needs a populated dataset"
    with pytest.raises(NotImplementedError, match=expected):
        sm.close()
    assert not list(tmp_path.iterdir())


@needs_measures
def test_msv4_refuses_an_unadmitted_time_axis(
    request: pytest.FixtureRequest, tmp_path: Path
) -> None:
    if _run_in_clean_process(request):
        return
    sm = simulator(memory_budget=32 << 20, workers=1, backend="cpu")
    assert sm.open(str(tmp_path / "too-long.ps.zarr"), outformat="msv4")
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="10000000s")
    with pytest.raises(RuntimeError, match="MSv4 catalogue and grid coordinates"):
        sm.close()
    assert not list(tmp_path.iterdir())


@needs_measures
@pytest.mark.parametrize("field", ["short", "long" * 1024], ids=["short", "long"])
def test_msv4_admits_the_label_width_at_fixed_grid_shape(
    request: pytest.FixtureRequest, tmp_path: Path, field: str
) -> None:
    if _run_in_clean_process(request):
        return
    path = tmp_path / "field.ps.zarr"
    sm = simulator(memory_budget=32 << 20, workers=1, backend="cpu")
    assert sm.open(str(path), outformat="msv4")
    assert sm.setconfig(telescopename="VLA", x=X[:2], y=Y[:2], z=Z[:2],
                        dishdiameter=[25.0], antname=["A1", "A2"], padname=["P1", "P2"])
    assert sm.setspwindow(spwname="L", freq="1.4GHz", deltafreq="1MHz",
                          freqresolution="1MHz", nchannels=1, stokes="RR")
    assert sm.settimes(integrationtime="10s", usehourangle=False, referencetime=REFERENCE)
    assert sm.setfield(sourcename=field, sourcedirection=DIRECTION)
    assert sm.setauto(0)
    assert sm.observe(field, "L", starttime="0s", stoptime="40960s")
    if field == "short":
        assert sm.close()
        assert (path / "zarr.json").is_file()
    else:
        with pytest.raises(RuntimeError, match="MSv4 catalogue and grid coordinates"):
            sm.close()
        assert not list(tmp_path.iterdir())


@needs_measures
@pytest.mark.parametrize("weight", [float("inf"), 1e100], ids=["infinite", "f32-overflow"])
def test_msv4_refuses_nonfinite_weights_without_losing_rows(tmp_path: Path, weight: float) -> None:
    path = tmp_path / "nonfinite.ps.zarr"
    sm = simulator(backend="cpu", workers=1)
    assert sm.open(str(path), outformat="msv4")
    configure(sm)
    assert sm.setauto(weight)
    assert sm.observe("F", "L", starttime="0s", stoptime="10s")
    with pytest.raises(NotImplementedError, match="nonfinite visibility weights.*padding"):
        sm.close()
    assert not list(tmp_path.iterdir())

    legacy = tmp_path / "legacy.ms"
    assert sm.open(str(legacy))
    configure(sm)
    assert sm.setauto(weight)
    assert sm.observe("F", "L", starttime="0s", stoptime="10s")
    assert sm.close()
    with closing(open_table(legacy)) as table:
        assert table.nrows() == 10
        autos = np.equal(read_column(table, "ANTENNA1"), read_column(table, "ANTENNA2"))
        assert np.count_nonzero(autos) == 4
        values = read_column(table, "WEIGHT")
        assert np.isposinf(values[autos]).all()
        assert np.isfinite(values[~autos]).all()


@needs_measures
@pytest.mark.parametrize("offset", [0.0, 2e-4], ids=["feed-identities", "beam-offset"])
def test_msv4_refuses_unrepresentable_feed_layouts(tmp_path: Path, offset: float) -> None:
    path = tmp_path / "feeds.ps.zarr"
    sm = simulator(backend="cpu", workers=1)
    assert sm.open(str(path), outformat="msv4")
    configure(sm)
    assert sm.setfeed(mode="list", x=[0., offset], y=[0., 0.], pol=["R", "R"])
    assert sm.observe("F", "L", starttime="0s", stoptime="10s")
    with pytest.raises(NotImplementedError, match="multiple feed IDs or nonzero feed offsets"):
        sm.close()
    assert not list(tmp_path.iterdir())

    native = tmp_path / "feeds.ms"
    assert sm.open(str(native))
    configure(sm)
    assert sm.setfeed(mode="list", x=[0., offset], y=[0., 0.], pol=["R", "R"])
    assert sm.observe("F", "L", starttime="0s", stoptime="10s")
    assert sm.close()
    with closing(open_table(native)) as main:
        assert read_column(main, "FEED1").tolist() == [0] * 10 + [1] * 10
    with closing(open_table(native / "FEED")) as feed:
        np.testing.assert_array_equal(read_column(feed, "BEAM_OFFSET")[1], [[offset] * 2, [0.] * 2])


@needs_measures
@pytest.mark.parametrize("signal", [True, False], ids=["ordinary-sig", "false-sig"])
def test_msv4_reports_source_lines_and_nondefault_signal_state(
    tmp_path: Path, capfd, signal: bool
) -> None:
    sm = simulator(backend="cpu", workers=1)
    assert sm.open(str(tmp_path / "reported.ps.zarr"), outformat="msv4")
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="10s", state_sig=signal)
    assert sm.close()
    report = capfd.readouterr().err
    state_losses = [line for line in report.splitlines() if line.startswith("simulator: MSv4: STATE")]
    assert bool(state_losses) == (not signal)
    for name in ("REST_FREQUENCY", "TRANSITION", "SYSVEL"):
        assert f"SOURCE.{name} is not carried" in report

    native = tmp_path / "metadata.ms"
    assert sm.open(str(native))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="10s", state_sig=signal)
    assert sm.close()
    with closing(open_table(native / "STATE")) as state:
        assert bool(read_column(state, "SIG")[0]) == signal
    with closing(open_table(native / "SPECTRAL_WINDOW")) as window:
        reference_frequency = read_column(window, "REF_FREQUENCY")[0]
    with closing(open_table(native / "SOURCE")) as source:
        # setfield records the first window's persisted reference frequency.
        np.testing.assert_array_equal(read_column(source, "REST_FREQUENCY")[0], [reference_frequency])
        np.testing.assert_array_equal(read_column(source, "TRANSITION")[0], ["X"])
        np.testing.assert_array_equal(read_column(source, "SYSVEL")[0], [0.0])


@needs_measures
def test_an_sm_script_writes_the_measurement_set(tmp_path: Path) -> None:
    ms = tmp_path / "sm.ms"
    sm = simulator()
    assert sm.open(str(ms))
    assert sm.name() == str(ms)
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    assert not ms.exists()
    assert sm.close()
    assert sm.name() == ""

    main = open_table(ms)
    # 4 antennas with autocorrelations (CASA writes them until setauto(0)):
    # 10 baselines in each of 3 integrations.
    assert main.nrows() == 30
    assert {"ANTENNA1", "ANTENNA2", "DATA", "FLAG", "TIME", "UVW", "WEIGHT"} <= set(
        main.colnames()
    )
    times = read_column(main, "TIME")
    reference_s = 58849.0 * 86400.0
    assert np.allclose(np.unique(times), reference_s + np.array([5.0, 15.0, 25.0]))
    assert read_column(open_table(ms / "ANTENNA"), "NAME") == ["A1", "A2", "A3", "A4"]
    assert read_column(open_table(ms / "FIELD"), "NAME") == ["F"]
    assert np.allclose(
        read_column(open_table(ms / "SPECTRAL_WINDOW"), "CHAN_FREQ"),
        1.4e9 + 1e6 * np.arange(4),
    )


@needs_measures
def test_setauto_zero_drops_the_autocorrelations(tmp_path: Path) -> None:
    sm = simulator()
    sm.open(str(tmp_path / "cross.ms"))
    configure(sm, autocorrelations=False)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    sm.done()
    assert open_table(tmp_path / "cross.ms").nrows() == 18


@needs_measures
def test_open_writes_the_previous_session(tmp_path: Path) -> None:
    sm = simulator(memory_budget=256 << 20)
    sm.open(str(tmp_path / "first.ms"))
    configure(sm)
    sm.observe("F", "L", starttime="0s", stoptime="10s")
    sm.open(str(tmp_path / "second.ms"))
    assert open_table(tmp_path / "first.ms").nrows() == 10
    assert sm.name() == str(tmp_path / "second.ms")
    sm.close()


@needs_measures
def test_a_write_failure_at_close_raises(tmp_path: Path) -> None:
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("", encoding="utf-8")
    sm = simulator()
    sm.open(str(blocker / "x.ms"))
    configure(sm)
    sm.observe("F", "L", starttime="0s", stoptime="10s")
    with pytest.raises(RuntimeError):
        sm.close()
    # The session is gone either way.
    assert sm.name() == ""
    assert sm.close() is True


def test_methods_before_open_return_false_and_log_only_setconfig(
    caplog: pytest.LogCaptureFixture,
) -> None:
    sm = simulator()
    with caplog.at_level(logging.INFO, logger=LOGGER):
        assert sm.name() == ""
        assert sm.type() == "Simulator"
        assert sm.summary() is False
        # Arguments are not converted before open, as in CASA.
        assert sm.settimes(integrationtime="10 furlong") is False
        assert sm.setfield(sourcedirection="J2000 10h 20d") is False
        assert sm.setspwindow(refcode="BOGUS") is False
        assert sm.observe("F", "L") is False
        assert sm.setlimits() is False
        assert sm.setauto() is False
        assert sm.setfeed(mode="perfect R L") is False
        assert sm.setbandpass() is False
        assert sm.setseed() is False
        assert sm.setnoise(simplenoise="10 furlong") is False
        assert sm.corrupt() is False
        assert sm.reset() is False
        assert sm.setoptions(ftmachine="mosaic", location="garbage") is False
        assert sm.setvp(vptable="vp.tab", usedefaultvp=False, parangleinc="10 furlong") is False
        assert sm.predict() is False
        assert caplog.messages == []
        assert sm.setconfig() is False
        assert caplog.messages == ["The sm tool must be opened first."]
        assert sm.close() is True
        assert sm.done() is True


def opened(tmp_path: Path) -> simulator:
    sm = simulator()
    sm.open(str(tmp_path / "x.ms"))
    return sm


@needs_measures
def test_casa_refusals_log_an_error_and_return_false(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    sm = opened(tmp_path)
    configure(sm)
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.setfeed(mode="") is False
        assert sm.setspwindow(spwname="none", nchannels=0) is False
        assert sm.setfield(sourcename="") is False
        assert sm.observe("F", "X", starttime="0s", stoptime="10s") is False
        assert sm.observe("G", "L", starttime="0s", stoptime="10s") is False
        assert sm.setconfig(x=[0.0], y=[0.0], z=[0.0], coordsystem="Global") is False
        assert sm.setpa() is False
    assert caplog.messages == [
        "Currently, only perfect R L or perfect X Y feeds or list are recognized",
        "must provide nchannels",
        # The default direction `[]` is CASA's unconvertible direction too.
        "Could not convert source direction to a Direction Measure.",
        "must provide a source name",
        "Spectral window named X not yet defined",
        "Field named G not yet defined",
        "Unknown coordinate system type: Global",
        "Caught exception: Corruption by simulated errors temporarily disabled (06Nov20 gmoellen)",
    ]
    sm.close()


@needs_measures
def test_casa_conversion_failures_log_and_continue(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    sm = opened(tmp_path)
    configure(sm)
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        # CASA logs these and continues at the J2000 pole and MJD 0.
        assert sm.setfield(sourcename="pole", sourcedirection="garbage") is True
        assert sm.settimes(integrationtime="10s", referencetime="") is True
        assert sm.setconfig(x=[0.0], y=[0.0], z=[0.0], coordsystem="local", referencelocation=1.0)
    assert caplog.messages == [
        "Could not convert source direction to a Direction Measure.",
        "Could not convert referencetime to an Epoch Measures",
        "Could not convert referencelocation 1 to a Position Measures",
    ]
    sm.close()
    phase = read_column(open_table(tmp_path / "x.ms" / "FIELD"), "PHASE_DIR")
    assert np.allclose(phase[1].ravel(), [0.0, np.pi / 2])


@pytest.mark.parametrize(
    ("call", "message"),
    [
        (lambda sm: sm.settimes(integrationtime="-1s"), "Failed AlwaysAssert"),
        (lambda sm: sm.settimes(integrationtime="10 furlong"), "in converting quantity"),
        (lambda sm: sm.settimes(integrationtime="10Jy"), "Cannot convert Jy to s"),
        (lambda sm: sm.settimes(referencetime="12:30:00"), "non-conforming unit type 'deg'"),
        (lambda sm: sm.setfield(sourcedirection="J2000 10h 20d"), "cos illegal unit type 'h'"),
        (lambda sm: sm.setspwindow(refcode="BOGUS"), "Invalid frequency reference 'BOGUS'"),
        (lambda sm: sm.setconfig(x=[0.0, 1.0], y=[0.0], z=[0.0, 1.0]), "Failed AlwaysAssert"),
        (lambda sm: sm.setconfig(referencelocation="NOWHERE"), "Could not understand Position"),
        (lambda sm: sm.oldsetnoise(), "deprecated in CASA"),
        (lambda sm: sm.setnoise(simplenoise="0.1K"), "Cannot convert K to Jy"),
        (lambda sm: sm.setnoise(pground="garbage"), "in converting quantity"),
    ],
)
@needs_measures
def test_casa_exceptions_raise_runtime_error(tmp_path: Path, call: Any, message: str) -> None:
    sm = opened(tmp_path)
    with pytest.raises(RuntimeError, match=message):
        call(sm)
    sm.close()


@pytest.mark.parametrize("method", sorted(NOT_YET_IMPLEMENTED))
def test_unimplemented_methods_raise_not_implemented(method: str) -> None:
    with pytest.raises(NotImplementedError, match=f"{method} is not yet implemented in casa-rs"):
        getattr(simulator(), method)()


@needs_measures
def test_vector_arguments_take_scalars_and_sequences(tmp_path: Path) -> None:
    sm = opened(tmp_path)
    assert sm.setconfig(x=(X[0], X[1]), y=np.array(Y[:2]), z=Z[:2], antname="A", mount="ALT-AZ")
    assert sm.setfeed(mode="perfect X Y", x=0.0, y=[0.0], pol="X")
    with pytest.raises(TypeError):
        sm.setconfig(x="0.0")
    sm.close()
    antennas = open_table(tmp_path / "x.ms" / "ANTENNA")
    assert read_column(antennas, "NAME") == ["A", "A"]


@needs_measures
def test_observemany_writes_a_scan_per_run_of_one_field(tmp_path: Path) -> None:
    sm = opened(tmp_path)
    configure(sm, autocorrelations=False)
    assert sm.setfield(sourcename="G", sourcedirection="J2000 23h40m00 30d00m00")
    # F twice, the second pointing moved off F's centre; then G.
    assert sm.observemany(
        sourcenames=["F", "F", "G"], spwname="L", starttimes=["0s", "10s", "20s"],
        stoptimes=["10s", "20s", "30s"], directions=["", "J2000 23h30m30 34d00m00", ""],
    )
    sm.close()
    main = open_table(tmp_path / "x.ms")
    # 4 antennas, no autocorrelations: 6 baselines in each of 3 integrations.
    assert main.nrows() == 18
    scans = read_column(main, "SCAN_NUMBER")
    fields = read_column(main, "FIELD_ID")
    assert list(scans) == [1] * 12 + [2] * 6
    assert list(fields) == [0] * 12 + [1] * 6
    # POINTING follows each pointing's phase centre: F's, the moved one, G's.
    directions = np.asarray(read_column(open_table(tmp_path / "x.ms" / "POINTING"), "DIRECTION"))
    pointed = {tuple(np.round(cell.reshape(2), 9)) for cell in directions}
    moved = (round(np.radians(352.625 - 360.0), 9), round(np.radians(34.0), 9))
    f_centre = (round(np.radians(352.5 - 360.0), 9), round(np.radians(34.0), 9))
    g_centre = (round(np.radians(355.0 - 360.0), 9), round(np.radians(30.0), 9))
    assert pointed == {f_centre, moved, g_centre}


@needs_measures
def test_observemany_pads_one_name_as_casa_does_and_raises_for_mismatched_lists(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    sm = opened(tmp_path)
    configure(sm)
    # casatools pads one name with empty ones (casacore's Vector::resize), so
    # the second pointing's field is "" and CASA returns False; casa-rs plans
    # nothing, where CASA has already added rows.
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.observemany(
            sourcenames="F", spwname="L", starttimes=["0s", "10s"], stoptimes=["10s", "20s"]
        ) is False
    assert "Field 1:  not yet defined" in caplog.text
    # One direction is padded the same way: only the first pointing moves.
    assert sm.observemany(
        sourcenames=["F", "F"], spwname="L", starttimes=["0s", "10s"],
        stoptimes=["10s", "20s"], directions=["J2000 23h30m30 34d00m00"],
    )
    with pytest.raises(RuntimeError, match="AlwaysAssert"):
        sm.observemany(
            sourcenames=["F"], spwname="L", starttimes=["0s", "10s"], stoptimes=["10s"]
        )
    with pytest.raises(RuntimeError, match="AlwaysAssert"):
        sm.observemany(
            sourcenames=["F", "F", "F"], spwname="L", starttimes=["0s", "10s"],
            stoptimes=["10s", "20s"],
        )
    sm.close()
    assert len(set(read_column(open_table(tmp_path / "x.ms"), "SCAN_NUMBER"))) == 1


@needs_measures
def test_setdata_takes_subsets_and_header_queries(tmp_path: Path) -> None:
    sm = opened(tmp_path)
    configure(sm)
    assert sm.setfield(sourcename="G", sourcedirection="J2000 23h40m00 30d00m00")
    assert sm.observe("F", "L", starttime="0s", stoptime="10s")
    assert sm.observe("G", "L", starttime="10s", stoptime="20s")
    # simobserve's selections: every field, or none.
    assert sm.setdata(fieldid=list(range(2)))
    assert sm.setdata(fieldid=[])
    assert sm.setdata(spwid=0, fieldid=(0, 1), msselect="")
    assert sm.setdata(fieldid=[1])
    assert sm.setdata(fieldid=[0, 1], msselect="ANTENNA1==0")
    assert sm.setdata(fieldid=[1], msselect="1") is False
    assert sm.setdata(fieldid=[1], msselect="TRUE+TRUE>0") is False
    assert sm.setdata(fieldid=[1], msselect="TRUE OR (TRUE+TRUE>0)") is False
    assert sm.setdata(fieldid=[0, 1], msselect="UVW[1]>0")
    with pytest.raises(NotImplementedError, match="#1053"):
        sm.setdata(fieldid=[0, 1], msselect="gcount()>0")
    with pytest.raises(TypeError):
        sm.setdata(fieldid="0")
    sm.close()


@needs_measures
def test_selected_components_retain_call_order_and_observe_resets_selection(tmp_path: Path) -> None:
    from casars.tools import componentlist

    path = tmp_path / "point.cl"
    cl = componentlist()
    assert cl.addcomponent(flux=1.0, fluxunit="Jy", dir=DIRECTION, shape="point", freq="1.4GHz")
    assert cl.rename(str(path))
    assert cl.close(log=False)
    sm = opened(tmp_path)
    configure(sm)
    assert sm.setfield(sourcename="G", sourcedirection=DIRECTION)
    assert sm.observe("F", "L", starttime="0s", stoptime="10s")
    assert sm.observe("G", "L", starttime="10s", stoptime="20s")
    assert sm.setdata(fieldid=[1], msselect="ANTENNA1!=ANTENNA2")
    assert sm.predict(complist=str(path))
    assert sm.setdata(fieldid=[0], msselect="ANTENNA1==0")
    assert sm.predict(complist=str(path), incremental=True)
    assert sm.observe("G", "L", starttime="20s", stoptime="30s")
    assert sm.predict(complist=str(path), incremental=True)
    assert sm.close()
    table = open_table(tmp_path / "x.ms")
    fields = np.asarray(read_column(table, "FIELD_ID"))
    first = np.asarray(read_column(table, "ANTENNA1"))
    second = np.asarray(read_column(table, "ANTENNA2"))
    scans = np.asarray(read_column(table, "SCAN_NUMBER"))
    earlier = scans < np.max(scans)
    selected = earlier & (((fields == 1) & (first != second)) | ((fields == 0) & (first == 0)))
    assert selected.any() and (~selected).any()
    data = np.asarray(read_column(table, "DATA"))
    np.testing.assert_allclose(data[selected], 2.0, rtol=0, atol=1e-6)
    np.testing.assert_allclose(data[~selected], 1.0, rtol=0, atol=1e-6)


@needs_measures
def test_setmosaicfield_adds_a_grid_centred_on_its_centre(tmp_path: Path) -> None:
    sm = opened(tmp_path)
    configure(sm)
    assert sm.setmosaicfield(
        sourcename="M", fieldcenter=DIRECTION, xmosp=3, ymosp=1, mosspacing="1arcmin"
    )
    assert sm.observe("M_1", "L", starttime="0s", stoptime="10s")
    sm.close()
    fields = open_table(tmp_path / "x.ms" / "FIELD")
    assert read_column(fields, "NAME") == ["F", "M_0", "M_1", "M_2"]
    centres = np.asarray(read_column(fields, "PHASE_DIR")).reshape(4, 2)
    ra = np.unwrap(centres[1:, 0])
    dec = centres[1:, 1]
    spacing = np.radians(1.0 / 60.0) / np.cos(np.radians(34.0))
    # The middle field sits on the centre; its neighbours a spacing either side.
    assert np.allclose(centres[2], centres[0], atol=1e-12)
    assert np.allclose(np.diff(ra), spacing, atol=1e-12)
    assert np.allclose(dec, np.radians(34.0), atol=1e-12)


@needs_measures
def test_a_dropped_tool_with_planned_scans_warns_and_writes_nothing(tmp_path: Path) -> None:
    ms = tmp_path / "dropped.ms"
    sm = simulator()
    sm.open(str(ms))
    configure(sm)
    sm.observe("F", "L", starttime="0s", stoptime="10s")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        del sm
        gc.collect()
    assert [w.category for w in caught] == [ResourceWarning]
    assert "nothing was written" in str(caught[0].message)
    assert not ms.exists()


def write_session(path: Path, explicit: bool) -> None:
    """One session through defaults omitted, or passed explicitly as CASA's."""
    sm = simulator()
    sm.open(str(path))
    if explicit:
        sm.setconfig(
            telescopename="VLA", x=X, y=Y, z=Z, dishdiameter=[0.0], offset=[0.0],
            mount=["ALT-AZ"], antname=["A"], padname=["P"], coordsystem="global",
            referencelocation=[],
        )
        sm.setfeed(mode="perfect R L", x=[0.0], y=[0.0], pol=["R"])
        sm.setspwindow(
            spwname="XBAND", freq="1.4GHz", deltafreq="1MHz", freqresolution=[],
            refcode="TOPO", nchannels=1, stokes="RR LL",
        )
        sm.settimes(integrationtime="10s", usehourangle=True, referencetime="2020/01/01")
        sm.setfield(sourcename="SOURCE", sourcedirection=DIRECTION, calcode="", distance=[])
        sm.setlimits(shadowlimit=1e-06, elevationlimit=[])
        sm.setauto(autocorrwt=0.0)
        assert sm.observe(
            sourcename="SOURCE", spwname="XBAND", starttime="0s", stoptime="30s",
            add_observation=False, state_sig=True, state_ref=False, state_cal=0.0,
            state_load=0.0, state_sub_scan=0, state_obs_mode="OBSERVE_TARGET.ON_SOURCE",
            observer="CASA simulator", project="CASA simulation",
        )
    else:
        sm.setconfig(x=X, y=Y, z=Z)
        sm.setfeed(mode="perfect R L")
        sm.setspwindow(freq="1.4GHz", deltafreq="1MHz")
        sm.settimes(integrationtime="10s", referencetime="2020/01/01")
        sm.setfield(sourcedirection=DIRECTION)
        sm.setlimits()
        sm.setauto()
        assert sm.observe("SOURCE", "XBAND", starttime="0s", stoptime="30s")
    sm.close()


@needs_measures
def test_omitted_arguments_behave_as_casas_defaults(tmp_path: Path) -> None:
    write_session(tmp_path / "omitted.ms", explicit=False)
    write_session(tmp_path / "explicit.ms", explicit=True)
    checked = {
        "": ["TIME", "ANTENNA1", "ANTENNA2", "UVW", "STATE_ID", "FLAG"],
        "ANTENNA": ["NAME", "STATION", "MOUNT", "DISH_DIAMETER", "POSITION"],
        "FEED": ["POLARIZATION_TYPE"],
        "SPECTRAL_WINDOW": ["NAME", "CHAN_FREQ", "NUM_CHAN", "MEAS_FREQ_REF"],
        "POLARIZATION": ["CORR_TYPE"],
        "FIELD": ["NAME", "CODE", "PHASE_DIR"],
        "STATE": ["SIG", "REF", "CAL", "LOAD", "SUB_SCAN", "OBS_MODE"],
        "OBSERVATION": ["OBSERVER", "PROJECT", "TELESCOPE_NAME"],
    }
    for subtable, columns in checked.items():
        omitted = open_table(tmp_path / "omitted.ms" / subtable)
        explicit = open_table(tmp_path / "explicit.ms" / subtable)
        assert omitted.nrows() == explicit.nrows() > 0, subtable
        for column in columns:
            left, right = read_column(omitted, column), read_column(explicit, column)
            assert np.array_equal(np.asarray(left), np.asarray(right)), (subtable, column)
    # Hour-angle mode by default: the scan is centred on transit, not on the
    # reference time; 4 antennas without autocorrelations in 3 integrations.
    assert open_table(tmp_path / "omitted.ms").nrows() == 18


def noisy(path: Path, seed: int | None, **controls: Any) -> np.ndarray:
    """DATA of a 300 s session after `setseed(seed)`, 0.1 Jy and one corrupt."""
    sm = simulator(**controls)
    sm.open(str(path))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="300s")
    if seed is not None:
        assert sm.setseed(seed) is True
    assert sm.setnoise(mode="simplenoise", simplenoise="0.1Jy") is True
    assert sm.corrupt() is True
    sm.close()
    return np.asarray(read_column(open_table(path), "DATA"))


@needs_measures
def test_setnoise_and_corrupt_add_casas_thermal_noise_at_close(tmp_path: Path) -> None:
    data = noisy(tmp_path / "noisy.ms", 5)
    main = open_table(tmp_path / "noisy.ms")
    # 4 antennas with autocorrelations: 10 rows in each of 30 integrations.
    assert data.shape == (300, 2, 4)
    auto = np.asarray(read_column(main, "ANTENNA1")) == np.asarray(read_column(main, "ANTENNA2"))
    cross = data[~auto]
    # Each real and imaginary part has σ² = 0.01, within five standard errors.
    tolerance = 5 * 0.01 * np.sqrt(2 / cross.size)
    assert abs(np.var(cross.real) - 0.01) < tolerance
    assert abs(np.var(cross.imag) - 0.01) < tolerance
    # Autocorrelations get real noise only.
    assert np.all(data[auto].imag == 0.0)
    assert np.var(data[auto].real) > 0.005
    assert np.array_equal(np.asarray(read_column(main, "WEIGHT")), np.ones((300, 2)))


@needs_measures
def test_openfromms_corrupts_the_measurement_set_closed_before(tmp_path: Path) -> None:
    # One session corrupting before close, and another closing first and
    # corrupting after openfromms, write the same DATA.
    expected = noisy(tmp_path / "one.ms", 5)
    path = tmp_path / "two.ms"
    sm = simulator()
    sm.open(str(path))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="300s")
    assert sm.openfromms(str(path)) is True  # writes the open session first
    assert sm.name() == str(path)
    assert sm.setseed(5) is True
    assert sm.setnoise(mode="simplenoise", simplenoise="0.1Jy") is True
    assert sm.corrupt() is True
    sm.close()
    assert np.array_equal(np.asarray(read_column(open_table(path), "DATA")), expected)
    assert sm.openfromms(str(path)) is True
    assert sm.settimes(integrationtime="10s", usehourangle=False, referencetime=REFERENCE)
    assert sm.observe("F", "L", starttime="300s", stoptime="310s")
    sm.close()
    extended = np.asarray(read_column(open_table(path), "DATA"))
    assert extended.shape == (310, 2, 4)
    assert np.array_equal(extended[:300], expected)
    assert np.count_nonzero(extended[300:]) == 0
    with pytest.raises(RuntimeError):
        sm.openfromms(str(tmp_path / "missing.ms"))


@needs_measures
def test_the_seed_decides_the_draws(tmp_path: Path) -> None:
    first = noisy(tmp_path / "first.ms", 5)
    assert np.array_equal(noisy(tmp_path / "again.ms", 5), first)
    assert not np.array_equal(noisy(tmp_path / "other.ms", 6), first)
    # CASA's binding keeps a seed's low 32 bits.
    assert np.array_equal(noisy(tmp_path / "wrapped.ms", 5 + 2**32), first)
    # Without setseed, CASA's simulator seed 11111, not the binding default.
    assert np.array_equal(noisy(tmp_path / "default.ms", None), noisy(tmp_path / "s.ms", 11111))
    assert not np.array_equal(noisy(tmp_path / "unset.ms", None), noisy(tmp_path / "b.ms", 185349251))


@needs_measures
def test_the_controls_do_not_change_what_close_writes(tmp_path: Path) -> None:
    first = noisy(tmp_path / "default.ms", 5)
    for name, controls in [
        ("one.ms", {"workers": 1}),
        ("four.ms", {"workers": 4, "backend": "cpu"}),
        ("budget.ms", {"memory_budget": 256 << 20, "workers": 3}),
    ]:
        assert np.array_equal(noisy(tmp_path / name, 5, **controls), first), name


@needs_measures
def test_a_budget_too_small_for_close_raises_and_writes_nothing(
    request: pytest.FixtureRequest, tmp_path: Path
) -> None:
    if _run_in_clean_process(request):
        return
    sm = simulator(memory_budget=1 << 20)
    sm.open(str(tmp_path / "small.ms"))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    with pytest.raises(RuntimeError, match="MeasurementSet writer needs .* bytes"):
        sm.close()
    assert not (tmp_path / "small.ms").exists()
    assert sm.name() == ""


@needs_measures
def test_setnoise_outcomes_follow_casa(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    sm = opened(tmp_path)
    configure(sm)
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        # Before observe CASA has no rows to size the term on.
        assert sm.setnoise(simplenoise="0.1Jy") is False
        assert sm.observe("F", "L", starttime="0s", stoptime="30s")
        assert sm.setnoise(mode="bogus") is False
    assert caplog.messages[0].startswith("Caught exception: Error in Simulator::create_corrupt")
    assert caplog.messages[1:] == ["Caught exception: unsupported mode bogus in setnoise()"]
    assert sm.setnoise(mode="tsys-manual", OTF=False)
    assert sm.reset()
    caplog.clear()
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.setnoise(mode="tsys-manual", pwv="200mm") is False
        # A pwv without units is metres, as in CASA.
        assert sm.setnoise(mode="tsys-manual", pwv=5) is False
        assert sm.setnoise(mode="tsys-manual", tau=50.0) is False
        assert sm.setnoise(mode="tsys-atm", pwv="200mm") is False
    assert caplog.messages[0].startswith("Caught exception:  you input PWV=200mm")
    assert caplog.messages[1].startswith("Caught exception:  you input PWV=5000mm")
    assert "Tsys" in caplog.messages[2] and "poorly defined" in caplog.messages[2]
    assert caplog.messages[3].startswith("Caught exception:  you input PWV=200mm")
    with pytest.raises(RuntimeError, match="Cannot convert Jy to mm"):
        sm.setnoise(mode="tsys-manual", pwv="1Jy")
    with pytest.raises(RuntimeError, match="Cannot convert"):
        sm.setnoise(mode="tsys-atm", altitude="5Jy")
    # None of those added a term; `[]` is 0 Jy.
    assert sm.setnoise() is True
    assert sm.setnoise(mode="tsys-manual") is True
    assert sm.setnoise(mode="tsys-atm") is True
    assert sm.reset() is True
    assert sm.corrupt() is True
    sm.close()
    data = np.asarray(read_column(open_table(tmp_path / "x.ms"), "DATA"))
    assert np.all(data == 0)


@needs_measures
def test_offline_noise_reuses_its_saved_additive_field(tmp_path: Path) -> None:
    sm = simulator()
    assert sm.open(str(tmp_path / "data.ms"))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    assert sm.setseed(19)
    assert sm.setnoise(simplenoise="0.25Jy", OTF=False, table=str(tmp_path / "noise.cal"))
    assert sm.corrupt() and sm.corrupt()
    assert sm.close()
    saved = open_table(tmp_path / "noise.A.cal")
    assert saved.getkeyword("VisCal") == "A Noise"
    assert saved.nrows() == 3 * 10
    parameters = np.asarray(read_column(saved, "CPARAM"))
    data = np.asarray(read_column(open_table(tmp_path / "data.ms"), "DATA"))
    assert parameters.shape == (30, 4, 4)
    assert np.array_equal(data, -2 * parameters[:, [0, 3], :])


@needs_measures
@pytest.mark.parametrize("mode, vis_cal", [("tsys-manual", "T Jones"), ("tsys-atm", "Tf Jones")])
def test_setnoise_writes_its_tsys_table_after_reset(tmp_path: Path, mode: str, vis_cal: str) -> None:
    sm = simulator()
    assert sm.open(str(tmp_path / "data.ms"))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    assert sm.setnoise(mode=mode, table=str(tmp_path / "noise_.cal"), pwv="1mm")
    assert sm.reset()
    assert sm.close()
    table = open_table(tmp_path / "noise.T.cal")
    assert table.getkeyword("VisCal") == vis_cal
    assert table.nrows() == 3 * 4
    gains = np.asarray(read_column(table, "CPARAM"))
    assert gains.size == 3 * 4 * (1 if mode == "tsys-manual" else 4)
    assert np.all(np.isfinite(gains)) and np.all(gains.real > 0)
    assert np.all(gains.imag == 0)


@needs_measures
@pytest.mark.parametrize("mode", ["tsys-manual", "tsys-atm"])
def test_offline_tsys_reuses_unit_a_noise(tmp_path: Path, mode: str) -> None:
    sm = simulator()
    assert sm.open(str(tmp_path / "data.ms"))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    assert sm.setseed(19)
    assert sm.setnoise(mode=mode, OTF=False, simplenoise="99Jy", pwv="1mm", tau=0.05,
                       table=str(tmp_path / "noise.cal"))
    assert sm.corrupt() and sm.corrupt()
    assert sm.reset() and sm.close()
    a = np.asarray(read_column(open_table(tmp_path / "noise.A.cal"), "CPARAM"))
    t = np.asarray(read_column(open_table(tmp_path / "noise.T.cal"), "CPARAM"))[:, 0, :]
    main = open_table(tmp_path / "data.ms")
    data = np.asarray(read_column(main, "DATA"))
    p = np.asarray(read_column(main, "ANTENNA1"))
    q = np.asarray(read_column(main, "ANTENNA2"))
    integration = np.arange(30) // 10
    denominator = t[integration * 4 + p] * t[integration * 4 + q].conj()
    expected = -2 * a[:, [0, 3], :] / denominator[:, None, :]
    assert np.linalg.norm(data - expected) / np.linalg.norm(expected) < 1e-3
    assert abs(np.mean(a.real**2) - 1) < 0.4


def tsys_atm_data(path: Path, **site: Any) -> np.ndarray:
    """DATA of 300 s in four 1 GHz channels from 180 GHz, up the 183 GHz
    water line, after one `tsys-atm` term of seed 5 with `site`."""
    sm = simulator()
    sm.open(str(path))
    configure(sm)
    assert sm.setspwindow(
        spwname="W", freq="180GHz", deltafreq="1GHz", freqresolution="1GHz", nchannels=4,
        stokes="RR LL",
    )
    assert sm.observe("F", "W", starttime="0s", stoptime="300s")
    assert sm.setseed(5) is True
    assert sm.setnoise(mode="tsys-atm", **site) is True
    assert sm.corrupt() is True
    sm.close()
    return np.asarray(read_column(open_table(path), "DATA"))


@needs_measures
def test_tsys_atm_noise_rises_up_the_water_line(tmp_path: Path) -> None:
    site = {
        "pwv": "2mm", "pground": "550mbar", "relhum": 30.0, "altitude": "5050m",
        "waterheight": "1500m",
    }
    data = tsys_atm_data(tmp_path / "site.ms", **site)
    main = open_table(tmp_path / "site.ms")
    auto = np.asarray(read_column(main, "ANTENNA1")) == np.asarray(read_column(main, "ANTENNA2"))
    variance = np.var(data[~auto].real, axis=(0, 1))
    # Each channel nearer the line sees a hotter, more opaque sky.
    assert np.all(np.diff(variance) > 0), variance
    assert variance[-1] > 3 * variance[0], variance
    # Jy² per real/imaginary draw. CASA 6.7.6.14 measures and ATM on the true
    # 180–183 GHz grid, with the radiometer equation in
    # tools/simulation/compare_sm_ms.py::tsys_atm_sigma(mapping="channel").
    # Unlike CASA's simulator, this reference evaluates at each CHAN_FREQ.
    expected = np.array([5.702156e-4, 2.261890e-3, 2.697023e-2, 9.275296e-1])
    cross = data[~auto].astype(np.complex128)
    measured = np.mean(np.abs(cross) ** 2, axis=(0, 1)) / 2.
    # 720 independent quadrature draws per channel: five standard errors
    # in a Gaussian second moment are ~26%, with a margin for ATM differences.
    np.testing.assert_allclose(measured, expected, rtol=.28, atol=0.)
    # The site's values decide the noise; a ground pressure without units is
    # in pascals, at most 100 mbar, which CASA takes as unset.
    default = tsys_atm_data(tmp_path / "default.ms")
    assert not np.array_equal(default, data)
    assert np.array_equal(tsys_atm_data(tmp_path / "pascals.ms", pground=550), default)


@needs_measures
def test_setgain_and_setleakage_follow_casa(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    sm = opened(tmp_path)
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="60s")
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.setgain(mode="table") is False
    assert caplog.messages == ["Cannot yet read from table"]
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.setgain(mode="drift") is False
    assert caplog.messages[-1] == "Caught exception: unsupported mode drift in setgain()"
    # A second corrupt gains the first one's noise: DATA differs from the
    # same noise without gains.
    assert sm.setseed(5) is True
    assert sm.setnoise(mode="simplenoise", simplenoise="0.1Jy") is True
    assert sm.corrupt() is True
    assert sm.setgain(amplitude=[0.05], table=str(tmp_path / "g.cal")) is True
    assert sm.setgain(mode="random", amplitude=[0.02, 0.01]) is True
    assert sm.corrupt() is True
    sm.close()
    gained = np.asarray(read_column(open_table(tmp_path / "x.ms"), "DATA"))
    # The fbm gains' table, written at close: a G Jones row for each of the
    # 6 integrations and 4 antennas.
    table = open_table(tmp_path / "g.cal")
    assert table.getkeyword("VisCal") == "G Jones"
    assert table.nrows() == 6 * 4
    # setapply of that table corrupts as its gains did.
    sm = simulator()
    sm.open(str(tmp_path / "applied.ms"))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="60s")
    assert sm.setapply(table=str(tmp_path / "g.cal"), type="G", interp="nearest",
                       calwt=True, t=25.0, opacity=0.25) is True
    with pytest.raises(RuntimeError, match="aipslin"):
        sm.setapply(table=str(tmp_path / "g.cal"), interp="aipslin")
    assert sm.corrupt() is True
    sm.close()
    sm = simulator()
    sm.open(str(tmp_path / "plain.ms"))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="60s")
    assert sm.setseed(5) is True
    assert sm.setnoise(mode="simplenoise", simplenoise="0.1Jy") is True
    assert sm.corrupt() is True
    assert sm.corrupt() is True
    sm.close()
    plain = np.asarray(read_column(open_table(tmp_path / "plain.ms"), "DATA"))
    assert gained.shape == plain.shape
    assert not np.array_equal(gained, plain)
    # Leakage needs the cross hands, which RR LL lacks.
    sm = opened(tmp_path / "leak")
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="20s")
    assert sm.setleakage(amplitude=[0.05], offset=[0.01]) is True
    with pytest.raises(RuntimeError, match="JonesGenLin"):
        sm.corrupt()


@needs_measures
@pytest.mark.parametrize("kind", ["G", "D", "T", "T_valid"])
@pytest.mark.parametrize("interp", ["nearest", "linear"])
def test_table_application_uses_valid_and_neutral_parameters(tmp_path: Path, kind: str, interp: str) -> None:
    from casars.tools import table as table_tool

    path, calibration = tmp_path / "x.ms", tmp_path / "terms.cal"
    sm = opened(tmp_path)
    configure(sm, stokes="RR RL LR LL")
    assert sm.observe("F", "L", starttime="0s", stoptime="20s")
    assert sm.setseed(5)
    assert sm.setnoise(simplenoise="0.1Jy")
    assert sm.corrupt()
    sm.close()
    before = open_table(path)
    columns = ("DATA", "FLAG", "FLAG_ROW", "WEIGHT", "SIGMA")
    expected = {name: np.asarray(read_column(before, name)).copy() for name in columns}
    assert np.any(expected["DATA"] != 0)
    sm = simulator()
    assert sm.openfromms(str(path))
    if kind == "D":
        assert sm.setleakage(table=str(calibration), amplitude=[0.05])
    else:
        assert sm.setgain(table=str(calibration), amplitude=[0.05])
    sm.close()
    tb = table_tool()
    assert tb.open(str(calibration), nomodify=False)
    if kind.startswith("T"):
        for column in ("CPARAM", "FLAG", "PARAMERR", "SNR"):
            values = np.asarray(tb.getcol(column))[:1, :, :]
            if column == "CPARAM":
                values = np.full_like(values, 2 + 0j)
            assert tb.putcol(column, values)
        assert tb.putkeyword("VisCal", "T Jones")
        assert tb.putinfo({"subType": "T Jones"})
    flags = np.asarray(tb.getcol("FLAG"))
    assert tb.putcol("FLAG", np.full_like(flags, kind != "T_valid", dtype=bool))
    tb.close()
    sm = simulator()
    assert sm.openfromms(str(path))
    assert sm.setapply(table=str(calibration), type="T" if kind.startswith("T") else kind,
                       interp=interp)
    assert sm.corrupt()
    sm.close()
    after = open_table(path)
    if kind == "T_valid":
        # The independent scalar equation: (2+0j) * conj(2+0j) = 4.
        expected["DATA"] *= 4
    for name in columns:
        np.testing.assert_array_equal(read_column(after, name), expected[name], err_msg=name)


@needs_measures
@pytest.mark.parametrize("kind", ["B", "Tf", "Df"])
@pytest.mark.parametrize("flagged", [False, True])
def test_frequency_table_application_matches_the_receptor_equations(tmp_path: Path, kind: str, flagged: bool) -> None:
    from casars.tools import table as table_tool

    path, calibration = tmp_path / "x.ms", tmp_path / "frequency.cal"
    sm = opened(tmp_path)
    configure(sm, stokes="RR RL LR LL")
    assert sm.observe("F", "L", starttime="0s", stoptime="20s")
    assert sm.setseed(5)
    assert sm.setnoise(simplenoise="0.1Jy")
    assert sm.corrupt()
    sm.close()
    before = open_table(path)
    expected = {name: np.asarray(read_column(before, name)).copy() for name in ("DATA", "FLAG", "FLAG_ROW", "WEIGHT", "SIGMA")}
    sm = simulator()
    assert sm.openfromms(str(path))
    assert sm.setgain(table=str(calibration), amplitude=[0.0])
    sm.close()
    receptors = 1 if kind == "Tf" else 2
    coefficients = np.array([[1.0, 1.2, 1.4, 1.6], [0.8, 0.9, 1.0, 1.1]], dtype=np.complex64)[:receptors]
    if kind == "Df":
        coefficients *= 0.05 + 0.03j
    tb = table_tool()
    assert tb.open(str(calibration), nomodify=False)
    rows = np.asarray(tb.getcol("TIME")).size
    for column in ("CPARAM", "FLAG", "PARAMERR", "SNR"):
        values = np.repeat(coefficients[:, :, None], rows, axis=2) if column == "CPARAM" else np.full((receptors, 4, rows), flagged if column == "FLAG" else 0, dtype=bool if column == "FLAG" else np.float32)
        assert tb.putcol(column, values)
    assert tb.putkeyword("VisCal", kind + " Jones")
    assert tb.putinfo({"subType": kind + " Jones"})
    tb.close()
    window = open_table(path / "SPECTRAL_WINDOW")
    assert tb.open(str(calibration / "SPECTRAL_WINDOW"), nomodify=False)
    for column in ("NUM_CHAN", "CHAN_FREQ", "CHAN_WIDTH", "EFFECTIVE_BW", "RESOLUTION"):
        assert tb.putcol(column, np.moveaxis(np.asarray(read_column(window, column)), 0, -1))
    tb.close()
    sm = simulator()
    assert sm.openfromms(str(path))
    assert sm.setapply(table=str(calibration), type=kind, interp="linear,linear")
    assert sm.corrupt()
    sm.close()
    if not flagged:
        # get_column exposes row, correlation, channel for this DATA column.
        data = expected["DATA"]
        if kind == "Df":
            xx, yy = data[:, 0, :].copy(), data[:, 3, :].copy()
            data[:, 1, :] += coefficients[0] * yy + coefficients[1].conj() * xx
            data[:, 2, :] += coefficients[1] * xx + coefficients[0].conj() * yy
        else:
            pairs = ((0, 0), (0, 1), (1, 0), (1, 1))
            for correlation, (left, right) in enumerate(pairs):
                data[:, correlation, :] *= coefficients[0 if receptors == 1 else left] * coefficients[0 if receptors == 1 else right].conj()
    after = open_table(path)
    for name, reference in expected.items():
        actual = read_column(after, name)
        if name == "DATA":
            np.testing.assert_allclose(actual, reference, rtol=2e-6, atol=1e-7)
        else:
            np.testing.assert_array_equal(actual, reference, err_msg=name)


@needs_measures
@pytest.mark.parametrize("kind", ["G", "T"])
@pytest.mark.parametrize("mode", ["cubic", "spline"])
def test_higher_time_interpolation_matches_closed_form(tmp_path: Path, kind: str, mode: str) -> None:
    from casars.tools import table as table_tool

    path, calibration = tmp_path / "x.ms", tmp_path / "time.cal"
    sm = opened(tmp_path)
    configure(sm, stokes="RR RL LR LL")
    assert sm.observe("F", "L", starttime="0s", stoptime="40s")
    assert sm.setseed(5)
    assert sm.setnoise(simplenoise="0.1Jy")
    assert sm.corrupt()
    sm.close()
    before = open_table(path)
    names = ("DATA", "TIME", "FLAG", "FLAG_ROW", "WEIGHT", "SIGMA")
    expected = {name: np.asarray(read_column(before, name)).copy() for name in names}
    sm = simulator()
    assert sm.openfromms(str(path))
    assert sm.setgain(mode="fbm", table=str(calibration), amplitude=[0.0, 0.0])
    sm.close()
    tb = table_tool()
    assert tb.open(str(calibration), nomodify=False)
    times = np.asarray(tb.getcol("TIME"))
    knots = np.unique(times)
    assert len(knots) == 4
    receptors = 1 if kind == "T" else 2
    values = np.asarray([1., 2., .5, 1.25], dtype=np.complex64)[np.searchsorted(knots, times)]
    shape = (receptors, 1, len(times))
    for column, data in (("CPARAM", np.broadcast_to(values, shape).copy()),
                         ("FLAG", np.zeros(shape, dtype=bool)),
                         ("PARAMERR", np.zeros(shape, dtype=np.float32)),
                         ("SNR", np.ones(shape, dtype=np.float32))):
        assert tb.putcol(column, data)
    assert tb.putcol("TIME", times - 5)
    assert tb.putkeyword("VisCal", kind + " Jones")
    assert tb.putinfo({"subType": kind + " Jones"})
    tb.close()
    sm = simulator()
    assert sm.openfromms(str(path))
    assert sm.setapply(table=str(calibration), interp=mode)
    assert sm.corrupt()
    sm.close()
    amplitudes = np.asarray([135/64, 81/64, 19/64, 5/4] if mode == "cubic"
                            else [289/160, 203/160, 47/80, 5/4])
    index = np.rint((expected["TIME"] - expected["TIME"].min()) / 10).astype(int)
    expected["DATA"] *= amplitudes[index, None, None] ** 2
    after = open_table(path)
    for name, reference in expected.items():
        actual = np.asarray(read_column(after, name))
        if name == "DATA":
            np.testing.assert_allclose(actual, reference, rtol=2e-6, atol=1e-7)
        else:
            np.testing.assert_array_equal(actual, reference, err_msg=name)


@needs_measures
def test_settrop_follows_casa(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    sm = opened(tmp_path)
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="60s")
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.settrop(mode="1d") is False
    assert caplog.messages[-1] == "Caught exception: unsupported mode 1d in settrop()"
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.settrop(mode="individual", pwv=0.0) is False
    assert "undefined PWV" in caplog.messages[-1]
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.settrop(mode="individual", simint=120.0) is False
    assert "setEvenSlots" in caplog.messages[-1]
    assert sm.settrop(mode="test", pwv=0.01, simint=20.0, table=str(tmp_path / "custom.cal"))
    assert sm.reset()
    assert sm.settrop(mode="test", pwv=0.01, table=str(tmp_path / "ramp.cal"))
    assert sm.reset()
    assert sm.settrop(mode="individual", table=str(tmp_path / "t.cal"), pwv=1.0) is True
    assert sm.settrop(pwv=1.0, deltapwv=0.01) is True
    assert sm.corrupt() is True
    sm.close()
    custom = open_table(tmp_path / "custom.cal")
    assert custom.nrows() == 3 * 4
    assert np.array_equal(np.diff(np.unique(read_column(custom, "TIME"))), [20., 20.])
    # The individual term's table, written at close: a Tf Jones row for each
    # of the 6 integrations and 4 antennas, phase only, a value a channel.
    ramp = open_table(tmp_path / "ramp.cal")
    assert ramp.nrows() == 6 * 4
    assert np.allclose(np.abs(np.asarray(read_column(ramp, "CPARAM"))), 1.0, atol=1e-6)
    table = open_table(tmp_path / "t.cal")
    assert table.getkeyword("VisCal") == "Tf Jones"
    assert table.nrows() == 6 * 4
    cparam = np.asarray(read_column(table, "CPARAM"))
    assert cparam.size == 6 * 4 * 4
    assert np.allclose(np.abs(cparam), 1.0, atol=1e-6)
    assert np.any(np.angle(cparam) != 0)


@needs_measures
def test_setnoise_tsys_manual_scales_the_unit_draws_by_each_rows_sigma(tmp_path: Path) -> None:
    # A tsys-manual term draws a 1 Jy simplenoise term's values of the same
    # seed, scaled by each row's σ (CASA's unit ANoise scaled by its T).
    def run(name: str, **noise: Any) -> np.ndarray:
        sm = simulator()
        sm.open(str(tmp_path / name))
        configure(sm)
        assert sm.observe("F", "L", starttime="0s", stoptime="300s")
        assert sm.setseed(5) is True
        assert sm.setnoise(**noise) is True
        assert sm.corrupt() is True
        sm.close()
        return np.asarray(read_column(open_table(tmp_path / name), "DATA"))

    unit = run("unit.ms", mode="simplenoise", simplenoise="1Jy")
    tsys = run("tsys.ms", mode="tsys-manual", tau=0.1)
    sigma = (tsys.real * unit.real).sum(axis=(1, 2)) / (unit.real**2).sum(axis=(1, 2))
    assert np.allclose(tsys, sigma[:, None, None] * unit, rtol=1e-5, atol=0)
    # 25 m dishes near the zenith, Tsys about 124 K, in 1 MHz and 10 s:
    # about 0.22 Jy.
    assert np.all((sigma > 0.15) & (sigma < 0.3))
    # The parameters reach the model: a double-sideband receiver doubles
    # Tsys and so σ.
    double = run("double.ms", mode="tsys-manual", tau=0.1, rxtype=1)
    assert np.allclose(double, 2 * tsys, rtol=1e-5, atol=0)


@needs_measures
def test_corrupt_raises_for_three_correlations(tmp_path: Path) -> None:
    sm = opened(tmp_path)
    configure(sm)
    assert sm.setspwindow(spwname="T", freq="1.4GHz", deltafreq="1MHz", nchannels=4, stokes="XX XY YY")
    assert sm.observe("F", "T", starttime="0s", stoptime="30s")
    assert sm.setnoise(simplenoise="0.1Jy") is True
    with pytest.raises(RuntimeError, match="No such VisVector type"):
        sm.corrupt()
    sm.reset()
    sm.close()


def test_predict_opens_its_images_first_even_before_open(tmp_path: Path) -> None:
    # CASA's binding opens every named image before it asks the simulator,
    # so a missing or unreadable image raises whether or not a session is
    # open.
    with pytest.raises(RuntimeError, match="does not exist"):
        simulator().predict(imagename=str(tmp_path / "missing.image"))
    plain = tmp_path / "plain.txt"
    plain.write_text("x", encoding="utf-8")
    with pytest.raises(RuntimeError, match="Unable to open image"):
        simulator().predict(imagename=[str(plain)])


@needs_measures
def test_predict_outcomes_follow_casa(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    sm = opened(tmp_path)
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    missing = tmp_path / "model.cl"
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.predict() is False
        assert sm.predict(imagename=[""]) is False
        assert sm.predict(complist=str(missing)) is False
    assert caplog.messages == ["Failed to create SkyEquation: No model images found"] * 2 + [
        f"Failed to create SkyEquation: ComponentList {missing} not readable"
    ]
    with pytest.raises(RuntimeError, match="does not exist"):
        sm.predict(imagename=str(tmp_path / "missing.image"))
    sm.close()
    assert np.all(np.asarray(read_column(open_table(tmp_path / "x.ms"), "DATA")) == 0)


@needs_measures
def test_a_list_the_cl_tool_writes_is_predicted(tmp_path: Path) -> None:
    # The cl tool's list read by sm.predict(complist=...), as simobserve
    # uses the two: a 1 Jy point at the phase centre, with no beam, is 1 Jy
    # on RR and LL of every cross-correlation, in every channel.
    from casars.tools import componentlist

    path = tmp_path / "point.cl"
    cl = componentlist()
    assert cl.addcomponent(flux=1.0, fluxunit="Jy", dir=DIRECTION, shape="point",
                           freq="1.4GHz")
    assert cl.rename(str(path)) is True
    assert cl.close(log=False) is True

    sm = opened(tmp_path)
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    assert sm.predict(complist=str(path)) is True
    sm.close()
    table = open_table(tmp_path / "x.ms")
    data = np.asarray(read_column(table, "DATA"))
    cross = np.asarray(read_column(table, "ANTENNA1")) != np.asarray(read_column(table, "ANTENNA2"))
    assert cross.any()
    np.testing.assert_allclose(data[cross], 1.0, atol=1e-6)


REPO_ROOT = Path(__file__).resolve().parents[4]


def sky_model(tmp_path: Path) -> Path:
    """The one-plane Stokes I model around DIRECTION that the fixture
    example writes."""
    root = tmp_path / "fixtures"
    subprocess.run(
        ["cargo", "run", "-q", "-p", "casars-python", "--example", "make_python_fixtures", "--",
         str(root)],
        cwd=REPO_ROOT,
        check=True,
    )
    return root / "simulator_model.image"


@needs_measures
@pytest.mark.parametrize(("outformat", "corrupt"), [
    ("msv2", False), ("msv4", False), ("msv2", True), ("msv4", True),
])
def test_single_dish_sdgrid_creation_preserves_complex_autocorrelations(tmp_path, outformat, corrupt):
    model = sky_model(tmp_path)
    path = tmp_path / ("dish.ms" if outformat == "msv2" else "dish.ps.zarr")
    sm = simulator(backend="cpu", workers=1)
    assert sm.open(str(path), outformat=outformat)
    assert sm.setconfig(
        telescopename="VLA", x=X[:1], y=Y[:1], z=Z[:1], dishdiameter=[25.0],
        mount=["ALT-AZ"], antname=["A1"], padname=["P1"], coordsystem="global",
    )
    assert sm.setspwindow(
        spwname="L", freq="1.4GHz", deltafreq="1MHz", freqresolution="1MHz",
        nchannels=4, stokes="RR LL",
    )
    assert sm.setfeed(mode="perfect R L")
    assert sm.setfield(sourcename="F", sourcedirection=DIRECTION)
    assert sm.settimes(integrationtime="10s", usehourangle=False, referencetime=REFERENCE)
    assert sm.setoptions(ftmachine="sd", gridfunction="BOX")
    assert sm.setauto(1.0)
    assert sm.observe("F", "L", starttime="0s", stoptime="20s")
    assert sm.predict(imagename=str(model), incremental=False)
    if corrupt:
        assert sm.setseed(617)
        assert sm.setnoise(mode="simplenoise", simplenoise="0.1Jy")
        assert sm.corrupt()
    assert not path.exists()
    if outformat == "msv4" and corrupt:
        with pytest.raises(NotImplementedError, match="SDGrid creation with corruption"):
            sm.close()
        assert not path.exists()
        assert not list(tmp_path.glob(".*dish*"))
        return
    assert sm.close()

    if outformat == "msv4":
        assert (path / "zarr.json").is_file()
        reopened = tmp_path / "reopened.ms"
        result = casars.tasks.msconvert(vis=str(path), outputvis=str(reopened), outformat="msv2")
        assert result.successful and result.value["informat"] == "msv4"
        path = reopened
    with closing(open_table(path)) as table:
        assert table.nrows() == 2
        data = np.asarray(read_column(table, "DATA"))
        assert data.dtype.kind == "c" and data.size == 16
        if corrupt:
            assert np.isfinite(data).all() and np.any(data != 1.0 + 0.0j)
        else:
            # CASA 6.7.6.14 returns the one-Jy central pixel in each BOX sample.
            np.testing.assert_array_equal(data, 1.0 + 0.0j)
        for column in ("ANTENNA1", "ANTENNA2", "UVW", "FLAG", "FLAG_ROW"):
            np.testing.assert_array_equal(read_column(table, column), 0)
        np.testing.assert_array_equal(read_column(table, "WEIGHT"), 1.0)
        np.testing.assert_array_equal(read_column(table, "EXPOSURE"), 10.0)
        np.testing.assert_array_equal(read_column(table, "TIME"),
                                      58849.0 * 86400.0 + np.array([5.0, 15.0]))


@needs_measures
def test_auto_predicts_on_the_metal_device_as_the_cpu_does(tmp_path: Path) -> None:
    # 'auto' predicts on the machine's Metal device when it has one, which
    # agrees with the CPU to 1e-4 of the largest visibility.
    try:
        simulator(backend="metal")
    except RuntimeError as error:
        pytest.skip(f"no Metal device: {error}")
    model = sky_model(tmp_path)

    def predicted(name: str, backend: str) -> np.ndarray:
        sm = simulator(backend=backend)
        sm.open(str(tmp_path / name))
        configure(sm)
        assert sm.observe("F", "L", starttime="0s", stoptime="300s")
        assert sm.predict(imagename=str(model)) is True
        sm.close()
        return np.asarray(read_column(open_table(tmp_path / name), "DATA"))

    cpu = predicted("cpu.ms", "cpu")
    auto = predicted("auto.ms", "auto")
    scale = np.abs(cpu).max()
    assert scale > 0.5
    difference = np.abs(auto - cpu).max()
    assert difference <= 1e-4 * scale
    # The device rounds differently: the CPU's bits would mean it predicted both.
    assert difference > 0


@needs_measures
def test_wproject_predicts_and_refuses_as_casa_does(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # WProjectFT pads by 1 whatever `padding` says and predicts the
    # autocorrelations as zero (`usezero` off); one plane returns False, as
    # CASA's WPConvFunc refuses it, and fewer raise where CASA crashes.
    model = sky_model(tmp_path)

    def predicted(name: str, **options: object) -> np.ndarray:
        sm = simulator()
        sm.open(str(tmp_path / name))
        configure(sm)
        assert sm.observe("F", "L", starttime="0s", stoptime="60s")
        assert sm.setoptions(**options) is True
        assert sm.predict(imagename=str(model)) is True
        sm.close()
        return np.asarray(read_column(open_table(tmp_path / name), "DATA"))

    w = predicted("w.ms", ftmachine="wproject", wprojplanes=8, padding=1.5)
    assert np.array_equal(w, predicted("w-padded.ms", ftmachine="wproject", wprojplanes=8))
    gridft = predicted("ft.ms")
    table = open_table(tmp_path / "w.ms")
    autos = np.asarray(read_column(table, "ANTENNA1")) == np.asarray(read_column(table, "ANTENNA2"))
    assert autos.any()
    assert np.all(w[autos] == 0)
    assert np.all(np.abs(w[~autos]).max(axis=(1, 2)) > 0)
    assert np.all(np.abs(gridft[autos]) > 0)

    sm = opened(tmp_path)
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    assert sm.setoptions(ftmachine="wproject", wprojplanes=1) is True
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.predict(imagename=str(model)) is False
    assert caplog.messages == ["Caught exception: Convolution function integral is not positive"]
    assert sm.setoptions(ftmachine="wproject", wprojplanes=0) is True
    with pytest.raises(RuntimeError, match="at least two planes"):
        sm.predict(imagename=str(model))
    sm.close()


@needs_measures
def test_msv4_refuses_multi_antenna_sdgrid_creation_before_shutdown(tmp_path: Path) -> None:
    path = tmp_path / "single-dish.ps.zarr"
    sm = simulator()
    assert sm.open(str(path), outformat="msv4")
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="10s")
    assert sm.setoptions(ftmachine="sd", gridfunction="BOX")
    assert sm.predict(imagename=str(sky_model(tmp_path)))
    with pytest.raises(NotImplementedError, match="SDGrid prediction requires a single antenna"):
        sm.close()
    assert not path.exists()


@needs_measures
def test_total_power_samples_the_model_at_the_pointing(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # setoptions(ftmachine='sd') samples the model in the image plane, as
    # CASA's SDGrid does: the autocorrelations carry it and the
    # cross-correlations nothing. BOX takes the pixel nearest the pointing,
    # the fixture's 1 Jy point. PB uses the telescope's supported pattern
    # and requires an image wider than its convolution support.
    model = sky_model(tmp_path)
    sm = simulator()
    sm.open(str(tmp_path / "sd.ms"))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="60s")
    assert sm.setoptions(ftmachine="sd", gridfunction="BOX") is True
    assert sm.predict(imagename=str(model)) is True
    sm.close()
    table = open_table(tmp_path / "sd.ms")
    data = np.asarray(read_column(table, "DATA"))
    autos = np.asarray(read_column(table, "ANTENNA1")) == np.asarray(read_column(table, "ANTENNA2"))
    assert autos.any() and (~autos).any()
    assert np.all(data[autos] == 1.0)
    assert np.all(data[~autos] == 0)

    sm = opened(tmp_path)
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    for kernel in ("GAUSS", "GJINC"):
        assert sm.setoptions(ftmachine="sd", gridfunction=kernel) is True
        assert sm.predict(imagename=str(model)) is True
    assert sm.setoptions(ftmachine="sd", gridfunction="PB") is True
    # VLA is now supported. This tiny image is refused with CASA's model
    # geometry outcome, rather than the former unsupported-telescope error.
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.predict(imagename=str(model)) is False
    assert "smaller than or equal to gridding support" in caplog.messages[-1]
    sm.close()


@needs_measures
def test_setvp_applies_the_vla_and_evla_default_patterns(tmp_path: Path) -> None:
    # The VLA's Airy pattern of window 0's band and the EVLA's polynomial
    # fits differ; neither squints a Stokes I model, so RR and LL agree.
    model = sky_model(tmp_path)

    def predicted(name: str, telescope: str) -> np.ndarray:
        sm = simulator()
        sm.open(str(tmp_path / name))
        configure(sm, telescope=telescope)
        assert sm.observe("F", "L", starttime="0s", stoptime="60s")
        assert sm.setvp(dovp=True, usedefaultvp=False) is True
        assert sm.predict(imagename=str(model)) is True
        sm.close()
        return np.asarray(read_column(open_table(tmp_path / name), "DATA"))

    vla = predicted("vla.ms", "VLA")
    evla = predicted("evla.ms", "EVLA")
    for data in (vla, evla):
        assert np.abs(data).max() > 0
        # DATA is [row, correlation, channel]: RR and LL.
        assert np.array_equal(data[:, 0, :], data[:, 1, :])
    assert not np.allclose(vla, evla)

    sm = opened(tmp_path)
    configure(sm, telescope="SMA")
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    assert sm.setvp() is True
    assert sm.predict(imagename=str(model)) is True
    sm.close()


@needs_measures
def test_setoptions_and_setvp_follow_casa(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    sm = opened(tmp_path)
    configure(sm)
    assert sm.setoptions(padding=1.5) is True
    # CASA keeps a padding of at least 1 and ignores the rest.
    assert sm.setoptions(padding=0.5) is True
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        assert sm.setoptions(location=1.0) is True
    assert caplog.messages == ["Could not convert location 1 to a Position Measures"]
    for machine in ("mosaic", "both", "pbwproject"):
        assert sm.setoptions(ftmachine=machine) is True
    assert sm.setoptions(gridfunction="BOX") is True
    assert sm.setvp() is True
    assert sm.setvp(dovp=False, parangleinc="5deg") is True
    # CASA records the selected table and reads it when predicting.
    assert sm.setvp(usedefaultvp=False, vptable=str(tmp_path / "missing.vp")) is True
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    with pytest.raises(RuntimeError, match="voltage-pattern table"):
        sm.predict(imagename=str(sky_model(tmp_path)))
    with pytest.raises(RuntimeError, match="in converting quantity"):
        sm.setvp(parangleinc="10 furlong")
    sm.close()


@needs_measures
def test_setconfig_lets_other_threads_run_while_the_session_works(tmp_path: Path) -> None:
    """The session's work runs without the GIL (ADR-0017).

    With a switch interval longer than the test, this thread keeps the GIL
    until a call releases it, so the counting thread, which counts only while
    it holds the GIL, counts during `setconfig` only if `setconfig` releases
    it. The tool is dropped without scans, so nothing is written.
    """
    sm = opened(tmp_path)
    antennas = 100_000
    x = np.linspace(-5000.0, 5000.0, antennas)
    y = np.linspace(5000.0, -5000.0, antennas)
    z = np.zeros(antennas)
    counted = 0
    stop = threading.Event()

    def count() -> None:
        nonlocal counted
        while not stop.is_set():
            counted += 1
            time.sleep(0.0002)

    interval = sys.getswitchinterval()
    counter = threading.Thread(target=count)
    sys.setswitchinterval(1000.0)
    try:
        counter.start()
        during = []
        for _ in range(5):
            before = counted
            assert sm.setconfig(
                x=x, y=y, z=z, dishdiameter=[25.0], antname=["A"], padname=["P"],
                coordsystem="local", referencelocation="VLA",
            )
            during.append(counted - before)
            if during[-1]:
                break
    finally:
        stop.set()
        counter.join()
        sys.setswitchinterval(interval)
    assert any(during), f"no other thread ran during setconfig: {during}"


@needs_measures
@pytest.mark.parametrize("mode", ["simplenoise", "tsys-manual", "tsys-atm"])
@pytest.mark.parametrize("otf", [False, True])
def test_noise_later_observations_keep_original_window_coverage(tmp_path: Path, mode: str, otf: bool) -> None:
    sm = simulator()
    path = tmp_path / "later.ms"
    assert sm.open(str(path))
    configure(sm)
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    assert sm.setseed(19)
    assert sm.setnoise(mode=mode, OTF=otf, simplenoise="1Jy", pwv="1mm", table=str(tmp_path / "noise.cal"))
    assert sm.observe("F", "L", starttime="3600s", stoptime="3620s")
    assert sm.setspwindow(spwname="later", freq="1.4GHz", deltafreq="1MHz",
                          freqresolution="1MHz", nchannels=4, stokes="RR LL")
    assert sm.observe("F", "later", starttime="3620s", stoptime="3640s")
    assert sm.corrupt() and sm.close()
    main = open_table(path)
    data = np.asarray(read_column(main, "DATA"))
    assert data.shape[0] == 70
    assert np.any(data[:30]) and np.any(data[30:50])
    assert np.all(data[50:] == 0)
    if not otf:
        saved = open_table(tmp_path / "noise.A.cal")
        a = np.asarray(read_column(saved, "CPARAM"))
        integration = np.minimum(np.arange(50) // 10, 2)
        baseline = np.arange(50) % 10
        expected = -a[integration * 10 + baseline][:, [0, 3], :]
        if mode != "simplenoise":
            t = np.asarray(read_column(open_table(tmp_path / "noise.T.cal"), "CPARAM"))[:, 0, :]
            p = np.asarray(read_column(main, "ANTENNA1"))[:50]
            q = np.asarray(read_column(main, "ANTENNA2"))[:50]
            expected /= (t[integration * 4 + p] * t[integration * 4 + q].conj())[:, None, :]
        assert np.linalg.norm(data[:50] - expected) / np.linalg.norm(expected) < 1e-3
        assert open_table(tmp_path / "noise.A.cal" / "SPECTRAL_WINDOW").nrows() == 1
    assert open_table(path / "SPECTRAL_WINDOW").nrows() == 2


@needs_measures
def test_multiple_list_feeds_write_their_offsets_and_observation_rows(tmp_path: Path) -> None:
    sm = opened(tmp_path)
    configure(sm)
    assert sm.setfeed(mode="list", x=[0., 0.0002], y=[0., -0.0001], pol=["X", "R"])
    assert sm.observe("F", "L", starttime="0s", stoptime="30s")
    assert sm.setnoise(simplenoise="0.1Jy") and sm.corrupt() and sm.close()
    feeds = open_table(tmp_path / "x.ms" / "FEED")
    assert feeds.nrows() == 8
    assert np.array_equal(read_column(feeds, "FEED_ID"), [0, 1] * 4)
    assert np.array_equal(np.asarray(read_column(feeds, "POLARIZATION_TYPE"))[1], ["L", "R"])
    assert np.array_equal(np.asarray(read_column(feeds, "BEAM_OFFSET"))[1], [[0.0002, 0.0002], [-0.0001, -0.0001]])
    main = open_table(tmp_path / "x.ms")
    assert main.nrows() == 60
    assert np.array_equal(read_column(main, "FEED1"), [0] * 30 + [1] * 30)
    assert np.array_equal(read_column(main, "FEED1"), read_column(main, "FEED2"))
    data = np.asarray(read_column(main, "DATA"))
    assert np.all(np.isfinite(data)) and np.any(data[:30]) and np.any(data[30:])
