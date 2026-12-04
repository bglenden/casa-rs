# Calibration Tasks User Guide

This guide shows how to run the casa-rs calibration tasks from the
`calibrate` command line and from Python.

## The calibration surfaces

The `calibrate` executable and the in-process Python wrappers share the
same native calibration providers. The application catalog exposes these
task surfaces:

- `calibrate`: the general surface; `--mode` selects `apply`,
  `export_corrected_data`, `fluxscale`, `gencal`, `solve_bandpass`,
  `solve_gain`, `stats`, or `summary`
- `gaincal`, `bandpass`, `applycal`, `fluxscale`, `gencal`, `clearcal`,
  `delmod`, `uvsub`: CASA's tasks, with CASA 6.7.6's parameters and defaults

Every surface is a one-shot task. Run it as `calibrate <surface>`
(`calibrate bandpass --ms ...`; `calibrate` alone is the general surface),
which resolves a parameter profile (Defaults, Last, Last Successful, or a
TOML file), applies overrides, saves Last state in the workspace, and runs
the task. See
[Task Parameter Profiles](task-parameters.md) for sources and managed Last
files, and the [generated parameter reference](https://bglenden.github.io/casa-rs/reference/task-parameters/)
for every parameter and its CLI flag.

Use a writable copy of the dataset when you intend to apply calibration,
because `applycal` (and `calibrate --mode apply`) writes `CORRECTED_DATA` in
place, as CASA's does. As in CASA, a `calflag` run first saves the flags to the
next `applycal_N` flag version (`flagbackup`, default on), so
`flagmanager` can restore them; `--no-flagbackup` skips it, and `calonly` and
`trial` change no flags and save none.

## `ngc5921.ms` walkthrough

Expected field roles:

- field `0`: flux/bandpass calibrator
- field `1`: phase calibrator
- field `2`: target

Recommended reference antenna: `VA15`.

```bash
workdir=$(mktemp -d /tmp/casars-cal.XXXXXX)
cp -R /path/to/casatestdata/measurementset/vla/ngc5921.ms "$workdir/ngc5921.ms"
cd "$workdir"
```

1. Solve a phase-only gain on field `0`:

   ```bash
   calibrate gaincal --vis ngc5921.ms --caltable ngc5921.G0 \
     --refant VA15 --gaintype G --calmode p --solint inf \
     --field 0 --spw 0 --smodel 1,0,0,0
   ```

2. Solve the bandpass on field `0`, applying the gain table on the fly:

   ```bash
   calibrate bandpass --vis ngc5921.ms --caltable ngc5921.B0 \
     --refant VA15 --gaintable ngc5921.G0 --field 0 --smodel 1,0,0,0
   ```

3. Apply both tables to field `0`:

   ```bash
   calibrate applycal --vis ngc5921.ms \
     --gaintable ngc5921.G0,ngc5921.B0 --field 0
   ```

4. Inspect the solutions and the corrected data with `calibrate --mode stats`
   or `--mode summary`, and `plotms`.

The CASA-named surfaces take CASA's chain: the `--gaintable` list, with the
positional `--gainfield`, `--interp` and `--spwmap` lists, so the i-th table
takes the i-th entry of each and a table past the end of a list takes CASA's
default (every field, `linear`, no window map); `--calwt` gives one flag for
every table or one per table. A flag's value is split at commas, so an entry
that holds a comma, such as CASA's `interp='nearest,linear'`, is given as a
Python list: `--interp "['linear', 'nearest,linear']"`, and so is a window
map per table: `--spwmap '[[0, 0], []]'`. `--docallib --callib FILE` applies a
CASA calibration library instead. `--applymode trial` reports the apply plan
without changing the MeasurementSet. `calibrate --mode apply` keeps casa-rs's
own `--gaintables` with `;`-separated per-table lists.

With an empty `smodel`, `gaincal` and channelized `bandpass` (`bandtype='B'`)
look for the selected field's virtual model, then its `MODEL_DATA` column,
and fall back to a 1 Jy point source. Supply a point source for `BPOLY`
when the selected data has a stored model. A CASA parameter casa-rs does
not implement yet is taken only at its default, and a
CASA value such as `gaintype='GSPLINE'` is refused until implemented. These
errors name [#979](https://github.com/bglenden/casa-rs/issues/979).
The [CASA compatibility reference](https://bglenden.github.io/casa-rs/reference/casa-compatibility/) lists them.

Channelized bandpass can average selected channels before solving. Use
`solint='inf,4ch'` for four channels per solution or `solint='25s,3MHz'`
to set a 25-second time interval and a 3 MHz frequency interval.

Use `calibrate gaincal --template` to see every parameter with its default,
and `--save-params FILE` to keep a run's resolved profile for reuse with
`--params FILE`.

Use `gaintype='K'` to solve antenna delays or `gaintype='KCROSS'` to solve
the shared cross-hand delay. Supply a reference antenna and select at least
two frequency channels. KCROSS needs four correlations. The output stores
delays in nanoseconds as `FPARAM` and can be supplied to `applycal` or to a
subsequent solve as a prior calibration table.

## Python

The generated `casars.tasks` functions run in process through
`casars._core`, stream logs to `sys.stderr`, and leave Last profiles
untouched. `gaincal` and `bandpass` return CASA-shaped dictionaries with
`apply_tables`, `solve_tables`, `selectvis` and `solvestats`. `fluxscale`
returns flux densities per field and window. `applycal` and `gencal`
return `None`. Use `tasks.calibrate(...)` or `tasks.run("gaincal", ...)`
for a `TaskCompletion`. Parameter refusals raise `TaskParameterError`,
and a task that starts and fails raises `TaskExecutionError`. See the
[API reference](python/api.md) for the exceptions and their completions.

```python
from casars import tasks

solved = tasks.gaincal(vis="ngc5921.ms", caltable="ngc5921.G0", refant="VA15",
                       gaintype="G", calmode="p", solint="inf", field="0", spw="0",
                       smodel=[1, 0, 0, 0])
solved["selectvis"]["antennas"]   # the antennas the solve selected
```

Re-create older saved profiles from the current template. On the CASA-named
surfaces, `gainfield`, `interp`, `spwmap` and per-table `calwt` values
follow `gaintable` order. Use `docallib=True` for a CASA calibration library.

Scientific products follow each CASA task's lifecycle: `gaincal` and
`bandpass` replace an existing calibration table unless `append=True`;
`fluxscale` refuses an existing flux table unless `append=True`; `gencal`
adds specified real corrections to its existing table; gain-curve generation
replaces its absolute coefficients. Append requires a
compatible calibration type, MeasurementSet identity and spectral metadata.
A solve with no successful solutions returns its statistics without writing
or replacing a table. New products are staged before publication so a failed
run preserves the prior product.

On these CASA-named tasks, `overwrite=True` controls only the `output` report.
On the native `calibrate` workflow, it also permits replacing its scientific
output (including corrected-data exports); without it an existing output is
refused. Report collisions are checked before the scientific operation runs.

Reports cannot overlap scientific inputs or outputs, including prior calibration
tables and gain-curve sources. Append retains additional local keyword subtables.

Scientific publication reserves the destination across processes. An interrupted
writer leaves its reservation and staging or backup directories beside the
product; a later writer refuses them. Inspect those directories and recover the
prior product before removing the reservation and retrying. Append refuses
symbolic-link subtables rather than risking their loss during replacement.

## Reset and remove visibility models

`tasks.clearcal(vis, field='', spw='', intent='', addmodel=False)` resets
`CORRECTED_DATA` from `DATA` and initializes an existing `MODEL_DATA` to an
unpolarized unit model on the same selected rows and channels. Any missing
scratch columns it creates are initialized across the whole MeasurementSet.
Set `addmodel=True` to create `MODEL_DATA` when it is absent.

`tasks.delmod(vis, otf=True, field='', scr=False)` removes the virtual model
recipes for the selected fields. An empty `field` selects all fields.
Set `scr=True` to drop the whole `MODEL_DATA` column. Set `otf=False` to
retain the virtual recipes. Both tasks update the MeasurementSet in place
and return `None`.

`tasks.uvsub(vis, reverse=False)` writes the residual to `CORRECTED_DATA`.
When the corrected column is absent, it starts from the observed data. It
reads a field's virtual model, its scratch model, or the default unit model
in that order. Set `reverse=True` to add the model. The `casars.tools.ms`
tool exposes the same operation through `uvsub(reverse=False)` on a
MeasurementSet opened with `nomodify=False`.

## Current limitations

- there is not yet a dedicated `setjy` task
