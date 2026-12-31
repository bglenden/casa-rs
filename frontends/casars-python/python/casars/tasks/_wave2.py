"""CASA Wave 2 task parameter checks, return conversions, and error mappings."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Mapping
from os import PathLike
from typing import Any

WAVE2_TASKS = frozenset({
    "uvcontsub",
    "phaseshift",
    "fixvis",
    "fixplanets",
    "cvel2",
    "conjugatevis",
    "visstat",
    "vishead",
    "listvis",
    "listhistory",
    "flagcmd",
    "defintent",
    "asdmsummary",
    "listsdm",
    "plotants",
    "importuvfits",
    "importfitsidi",
    "listfits",
    "msuvbin",
    "msuvbinflag",
})

_REQ_VIS_TASKS = frozenset({
    "uvcontsub",
    "phaseshift",
    "fixvis",
    "fixplanets",
    "cvel2",
    "conjugatevis",
    "visstat",
    "vishead",
    "listvis",
    "listhistory",
    "flagcmd",
    "defintent",
    "plotants",
    "msuvbin",
})


def _to_vishead_tuple(entry: Any) -> Any:
    if isinstance(entry, list) and len(entry) == 2 and isinstance(entry[1], dict):
        return (entry[0], entry[1])
    return entry


def _check_text_or_dict(
    name: str,
    value: Any,
    schema_type_error: Callable[..., AssertionError],
) -> None:
    if value is None:
        raise AssertionError(str({name: ["null value not allowed"] * 3}))
    if not isinstance(value, (str, Mapping)):
        raise schema_type_error(name, "cStr", "cDict")


def call_wave2(
    name: str,
    values: dict[str, Any],
    arguments: Mapping[str, Any],
    run: Callable[..., Any],
) -> Any:
    from ._errors import schema_type_error
    from ._runner import TaskExecutionError, TaskParameterError, _validate_required_path

    if name in _REQ_VIS_TASKS:
        _validate_required_path(values, "vis", arguments["vis"], search_data=True)
    elif name == "msuvbinflag":
        _validate_required_path(values, "binnedvis", arguments["binnedvis"], search_data=True)
    elif name == "asdmsummary":
        _validate_required_path(values, "asdm", arguments["asdm"], search_data=True)
    elif name == "listsdm":
        _validate_required_path(values, "sdm", arguments["sdm"], search_data=True)
    elif name in ("importuvfits", "listfits"):
        _validate_required_path(values, "fitsfile", arguments["fitsfile"], search_data=True)
    elif name == "importfitsidi":
        raw = arguments["fitsidifile"]
        if isinstance(raw, (list, tuple)):
            if not raw:
                raise ValueError("importfitsidi requires at least one input file")
            resolved = []
            for item in raw:
                probe: dict[str, Any] = {"fitsidifile": item}
                _validate_required_path(probe, "fitsidifile", item, search_data=True)
                resolved.append(probe["fitsidifile"])
            values["fitsidifile"] = resolved
        else:
            _validate_required_path(values, "fitsidifile", raw, search_data=True)

    if name == "uvcontsub":
        _check_text_or_dict("fitspec", arguments["fitspec"], schema_type_error)
        datacol = str(arguments["datacolumn"]).strip().lower()
        assert datacol in ("data", "corrected", "model", "float_data", "lag_data"), (
            f"Unsupported uvcontsub datacolumn: {arguments['datacolumn']}"
        )
        fitmethod = str(arguments["fitmethod"]).strip().lower()
        if fitmethod not in ("gsl", "casacore"):
            raise ValueError(f"Unrecognized fit method: {arguments['fitmethod']}")
        outputvis = arguments["outputvis"]
        if not outputvis:
            raise ValueError("parameter outputvis: a name is required for the output MS")
        if os.path.exists(outputvis):
            raise ValueError(f"Output MS ({outputvis}) already exists, refusing to overwrite it")
        if arguments["fitorder"] < 0:
            raise ValueError("fitorder must be nonnegative")
    elif name == "phaseshift":
        pc = arguments["phasecenter"]
        _check_text_or_dict("phasecenter", pc, schema_type_error)
        if not pc:
            raise ValueError("phasecenter parameter must be specified")
        outputvis = arguments["outputvis"]
        if not outputvis or os.path.exists(outputvis):
            raise RuntimeError(f"Invalid or existing outputvis: {outputvis}")
    elif name == "cvel2":
        outputvis = arguments["outputvis"]
        assert outputvis != "", "Must provide output data set name in parameter outputvis."
        assert not os.path.exists(outputvis), f"Output MS {outputvis} already exists - will not overwrite."
        assert not os.path.exists(f"{outputvis}.flagversions"), (
            f'The flagversions "{outputvis}.flagversions" for the output MS already exist. Please delete.'
        )
    elif name == "conjugatevis":
        if isinstance(arguments["spwlist"], int):
            values["spwlist"] = [arguments["spwlist"]]
        outputvis = arguments["outputvis"]
        if outputvis != "" and (not isinstance(outputvis, str) or len(outputvis.split()) < 1):
            raise ValueError("parameter outputvis is invalid")
    elif name == "importuvfits":
        vis = arguments["vis"]
        if isinstance(vis, (str, PathLike)) and vis and os.path.exists(vis):
            print(
                f"SEVERE  importuvfits::ms::fromfits  Output MS {vis} already exists - user does not want to remove it.",
                file=sys.stderr,
            )
            raise RuntimeError(f"Output MS {vis} already exists - user does not want to remove it.")

    try:
        result = run(name, **values).value
    except TaskExecutionError as error:
        msg = error.completion.message or ""
        if name == "listsdm" and "No such file or directory:" in msg:
            raise FileNotFoundError(msg) from error
        if name == "listhistory":
            print(f"SEVERE  listhistory  {msg}", file=sys.stderr)
            raise RuntimeError(msg) from error
        if name == "fixplanets" and msg.startswith("InvalidTime: "):
            raise TypeError(msg.removeprefix("InvalidTime: ")) from error
        if name == "importuvfits":
            print(f"SEVERE  importuvfits  {msg}", file=sys.stderr)
            raise RuntimeError(msg) from error
        if name == "fixvis" and msg.startswith("Parameter distances"):
            raise ValueError(msg) from error
        if name == "flagcmd" and (
            msg.startswith((
                "Unsupported action",
                "Unsupported inpmode",
                "You have set overwrite to False",
            ))
            or "needs an MS as inpfile" in msg
        ):
            raise ValueError(msg) from error
        if name in (
            "uvcontsub",
            "phaseshift",
            "fixvis",
            "fixplanets",
            "cvel2",
            "conjugatevis",
            "visstat",
            "vishead",
            "listvis",
            "flagcmd",
            "defintent",
            "asdmsummary",
            "plotants",
            "importfitsidi",
            "listfits",
            "msuvbin",
            "msuvbinflag",
        ):
            raise RuntimeError(msg) from error
        raise
    except TaskParameterError as error:
        if name in ("cvel2", "listsdm", "listhistory", "importuvfits", "listfits", "plotants"):
            raise AssertionError(error.completion.message) from error
        raise

    if name == "vishead":
        mode = str(arguments.get("mode", "") or "").strip().lower()
        if mode in ("", "list") and isinstance(result, dict):
            return {k: _to_vishead_tuple(v) for k, v in result.items()}
        if mode == "get":
            return _to_vishead_tuple(result)
    return result
