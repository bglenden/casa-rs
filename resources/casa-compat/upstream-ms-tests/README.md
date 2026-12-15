# CASA MeasurementSet task tests

The suite files come from `casatasks/tests/tasks/` and `casatools/tests/tools/` in the
[CASA 6.7.6.14 release](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatasks/tests/tasks?at=refs%2Ftags%2F6.7.6.14)
at commit `9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2`. Trailing whitespace
is removed. Upstream assertions and copyright notices are retained. See the
[upstream license](../upstream-image-tests/6.7.6.14/LICENSE).

`tools/casa-compat/upstream_ms_suite.py` runs the selected MeasurementSet or
flagging module (listed below) under installed CASA and under the
corresponding public `casars.tasks` or `casars.tools` entry point (or
standalone with `--no-casa` via `run_upstream_release_suites.py`). Other CASA tools and tasks still build fixtures
and independently read outputs. Each run has its own fixture copy, working
directory and JUnit report. Fixture copies preserve `table.lock`, which in
some upstream datasets contains the current subtable row counts.

The public tool modules are `msmetadata`, `ms`, `ms_createmultims`,
`ms_statwt`, and `msuvbinner` (the underlying C++ tool for `msuvbin`;
`msuvbin` has no standalone `test_task_msuvbin.py` and is also exercised by
`test_task_msuvbinflag.py`). There is no standalone `mstransformer` tool
test module in CASA 6.7.6.14. The task modules cover `flagdata`,
`flagmanager`, `split`, `mstransform`, `importvla`, `uvcontsub`,
`phaseshift`, `fixvis`, `fixplanets`, `cvel2`, `conjugatevis`, `visstat`,
`vishead`, `listvis`, `listhistory`, `flagcmd`, `defintent`,
`asdmsummary`, `listsdm`, `plotants`, `importuvfits`, `importfitsidi`,
`msuvbinflag`, and `listfits`. The general `ms` and multi-MS modules use
the `mstool` fixture group, and `msmetadata` uses its own group. For a
focused run, use `--fixture` to stage only the files used by the selected
cases. Open native tool behavior differences are tracked on #1029 and
#1030.

The native `agentflagger` currently supports calibration tables. Use
`--only 'test_tsys or test_bpass'` for its two supported upstream groups.
The remaining groups use the MeasurementSet or GUI tool surfaces.

The stock `split::test_updateFlagcmd1` and
`mstransform::test_split_update_flagcmd` use lazy ASDM-backed MeasurementSets.
The default replay preserves their `AsdmStMan` visibility columns and reads
the original BDF payloads. Add `--eager-asdm-fixtures` to run a control with
materialized input on both implementations.

The [R1.1 checks](../../../tools/casa-compat/test_r11_native_outputs.py)
exercise all ten invalid `uvcontsub` dictionaries and require no partial
output. They also check overwrite behavior in `conjugatevis` using data
and a stale file, since `time.ctime` cannot distinguish two writes in one
second. For `phaseshift` they compare both frames, including the
unmodified field, rotated data and UVW. The copied suites retain CASA's
unconditional cleanup, timestamp comparison and exact direction checks.
