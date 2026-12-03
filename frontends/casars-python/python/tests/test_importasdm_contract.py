# SPDX-License-Identifier: LGPL-3.0-or-later
"""Release-pinned ASDM signature and side-effect-free profile refusals."""

import ast
import inspect
import json
from pathlib import Path

import pytest

from casars import tasks


def test_importasdm_keeps_the_installed_casa_signature():
    fixture = (Path(__file__).resolve().parents[4]
               / "resources/casa-compat/casa-6.7.6.14/tasks/importasdm.json")
    parameters = list(inspect.signature(tasks.importasdm).parameters.values())
    outformat = parameters.pop()
    assert (outformat.name, outformat.kind, outformat.default) == (
        "outformat", inspect.Parameter.KEYWORD_ONLY, "msv2",
    )
    recorded = json.loads(fixture.read_text())["parameters"]
    assert [(p.name, p.kind.name, p.default) for p in parameters] == [
        (p["name"], p["kind"], ast.literal_eval(p["default"])) for p in recorded
    ]


def test_required_archive_uses_the_casa_exception():
    with pytest.raises(AssertionError, match="the asdm parameter must be a path that exists"):
        tasks.importasdm()


@pytest.mark.parametrize(
    "parameter, overrides",
    [
        ("flagbackup", {"flagbackup": True, "applyflags": True}),
        ("process_syspower", {"process_syspower": True, "applyflags": True}),
        ("applyflags", {"applyflags": False}),
        ("tbuff", {"tbuff": -1.0, "applyflags": True}),
    ],
)
def test_unsupported_msv4_combinations_refuse_before_reading_or_writing(tmp_path, parameter, overrides):
    archive = tmp_path / "archive"
    archive.mkdir()
    output = tmp_path / "output.ps.zarr"
    options = {"flagbackup": False, "process_syspower": False, "scans": "1", **overrides}
    with pytest.raises(tasks.TaskParameterError) as failure:
        tasks.importasdm(asdm=archive, vis=output, outformat="msv4", **options)
    assert failure.value.completion.parameter == parameter
    # The directory is deliberately empty. A source or writer access before
    # validation would instead fail as a malformed archive or leave a stage.
    assert list(tmp_path.iterdir()) == [archive]


@pytest.mark.parametrize(
    "parameter, value",
    [("savecmds", True), ("outfile", "online-flags.txt")],
)
def test_unsupported_flag_command_file_refuses_before_publication(tmp_path, parameter, value):
    archive = tmp_path / "archive"
    archive.mkdir()
    with pytest.raises(ValueError, match=rf'parameter "{parameter}" is not implemented.*#644'):
        tasks.importasdm(
            asdm=archive, vis=tmp_path / "output.ms", flagbackup=False, **{parameter: value},
        )
    assert list(tmp_path.iterdir()) == [archive]


def test_existing_output_is_preserved_before_archive_admission(tmp_path):
    archive = tmp_path / "archive"
    archive.mkdir()
    output = tmp_path / "output.ms"
    output.mkdir()
    sentinel = output / "keep"
    sentinel.write_bytes(b"existing data")
    with pytest.raises(tasks.TaskParameterError) as failure:
        tasks.importasdm(asdm=archive, vis=output, flagbackup=False, process_syspower=False)
    assert failure.value.completion.parameter == "vis"
    assert sentinel.read_bytes() == b"existing data"
    assert set(tmp_path.iterdir()) == {archive, output}
