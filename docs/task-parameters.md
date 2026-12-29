# Task Parameter Profiles

Truth class: normative user contract
Status: implemented
Verification: `just docs-check`; `<executable> --help` (for example
`imexplore --help`)

`casa-rs` uses one parameter model for its one-shot tasks. A profile can be
loaded by a task executable's command line or manipulated from Python without
changing the parameter names or their meaning. Every parameter surface is a
task (ADR-0017).

This guide describes the implemented interface from ADR-0006, including
current-only surface evolution. Provider JSON requests, results, and
progress remain machine transports; TOML is the sole human-authored
parameter-profile format.

The [generated parameter reference](https://bglenden.github.io/casa-rs/reference/task-parameters/) lists every
cataloged task surface, its parameters, and their canonical concept revisions,
types, units, defaults, groups, and summaries.

## Sparse TOML format

Parameter profiles are UTF-8 TOML with an ASCII-oriented syntax. They are
designed to paste cleanly into Markdown:

```toml
[casars]
format = 1
surface = "tclean"
kind = "task"
contract = 42

[parameters]
vis = "data/target.ms"
imagename = "products/target"
imsize = 1024
cell = "0.2arcsec"
field = "target"
spw = "0:32~255"
specmode = "cube"
weighting = "briggs"
niter = 10000
threshold = "2mJy"
```

Only required values and values that differ semantically from current defaults
are written. Resetting a field removes its override and reveals the current
default. Quantities are compared by value and dimension, so equivalent values
such as `"0.001Jy"` and `"1mJy"` do not create a false override.

Files do not execute code. Includes, URL loading, environment expansion, shell
expressions, and executable selection are not part of the format. Unknown,
duplicate, inactive, or wrong-surface parameters are errors with source
locations where possible. A compound value is replaced as one value; profiles
are not recursive merge patches.

Use the version emitted by the current executable's profile template.
Older and newer profile versions are rejected with an error. To use an old
file, start from the current template and copy the values you still need,
using current parameter names. An omitted optional value uses the current
default.

Relative dataset and product paths resolve against the explicit workspace or
the process current directory. They do not resolve relative to the profile file
merely because the file lives elsewhere.

## Checking the VLASS imaging profiles

The two sparse profiles in `resources/test-profiles/` select one field
(`vlass-single-field-awproject.toml`) or all 63 fields
(`vlass-all-fields-awproject.toml`). Both request AWProject, POINTING,
spectral windows 2 through 17, two Taylor terms and a common restoring
beam. The default backend is `auto`. Inspect either profile without
starting an imaging run from the repository root.

```sh
casars-imager --params resources/test-profiles/vlass-single-field-awproject.toml --show
```

In Python, load the same file with
`profile = casars.parameters.load("resources/test-profiles/vlass-single-field-awproject.toml")`.
Inspect `profile["field"]` and `profile["cfcache"]` before running
`casars.tasks.tclean(**profile)` in the workspace containing the input
MeasurementSet and the matching CASA cache. Both profiles name the cache
explicitly. Backend selection leaves that path unchanged.

## Native EVLA AW convolution functions

With `gridder = "awproject"`, `aw_cf_source = "casa-import"` is the default and
requires an explicit `cfcache` input directory. CASA `CFS_`/`WTCFS_` cells are
imported read-only; `auto` does not select or create a cache.

Select `aw_cf_source = "native-evla"` to use the frozen homogeneous 25 m EVLA
dish model without CASA at runtime. Supply `evla_surface` (the explicit dish
surface input file), `native_cf_cache` (a separate private cache directory),
`native_cf_working_size`, `native_cf_oversampling`, `native_cf_cache_bytes`, and
`native_cf_maximum_cells`. Sampling and resource bounds are explicit request
parameters, not inferred from a cache's contents. The native cache is **not
CASA-readable** and cannot also be supplied as `cfcache`.

`native_cf_policy` defaults to `"reuse-only"`: an incomplete or invalid cache
fails without generation. `"generate-missing"` fills an empty cache or
adds absent cells to a matching cache. A different request manifest or
foreign cells cause an error and leave the cache intact. Use a different
`native_cf_cache` to keep both selections. Only `"regenerate"` clears and
replaces the existing cells, and it requires exclusive access. Neither source falls back to the other. These parameters are
available through the same CLI flags, task JSON, sparse profiles, and generated
Python wrapper. Profiles store the requested paths/action/bounds, not compiled
plans, generated cells, cache inventory, or publication state. This exposes the
frozen EVLA case, not general telescope support.

The native cells follow tclean's terms as CASA's `AWProjectFT` reads them:
`aterm`, `psterm`, `wbawp` (cells at each window's frequency, or at the image
reference frequency alone; without the aperture CASA drops it), `conjbeams`
(the weight cell's conjugate beam) and `wprojplanes` (one plane is co-planar).
An imported CASA cache already holds the cells its run made; with it only
`conjbeams` changes the run, choosing the cell each sample grids with.

## Single-node `tclean` parallelism

`tclean`'s `parallel` parameter applies only to multi-node/multi-process
distributed imaging, which `casa-rs` does not yet implement. Single-node runs
always use balanced host multithreading and memory admission
(`ResourcePolicy::Balanced`), including when `parallel = false` (matching CASA
C++ OpenMP multithreading when `parallel=False`).

## Sources and precedence

Every task run resolves its parameters from exactly one base source:

- Defaults
- Last attempted
- Last successful
- an explicit profile file

Resolution order is:

```text
current defaults
  -> one base source
  -> explicit CLI or Python overrides
```

Dataset-derived suggestions are explicit values, not hidden defaults. Choosing
another base source replaces the base rather than merging into it.

Command-line and Python calls start from Defaults unless a source is specified.
A missing managed profile is distinct from an unreadable or invalid one:
asking for Last when no Last file exists is reported as missing, and a present
corrupt Last file is reported as an error and is never silently replaced by
Defaults.

## Managed Last files

By default, managed state lives under the workspace:

```text
<workspace>/.casa-rs/parameters/<surface-id>/last.toml
<workspace>/.casa-rs/parameters/<surface-id>/last-successful.toml
```

Last records command-line runs. Last attempted is saved after resolution and
validation, immediately before execution. Last successful changes only after a
successful result. Cancellation or failure leaves Last successful unchanged.
`--no-save-last` skips both writes for one run.

A Python task call saves neither file; reading an existing Last
(`parameters.last(...)`) and writing one explicitly
(`TaskParameters.write_last()`) remain available. A task executable's
`--json-run`, the path Python's calls take, reads and writes no Last either.
Last therefore has one owner: the task front end, for a command-line run of a
task executable.

`casa-task-runtime::ParameterRuntime` owns source resolution and managed Last
persistence; the CLI and Python projections call that boundary rather than
keeping their own Last-state logic.

Set `CASA_RS_STATE_DIR` to redirect managed state in automation. This changes
the state location, not the workspace used for relative task paths.

Automatic Last updates never overwrite an explicit profile file.

## CLI contract

Each task runs from its own executable, which the application catalog names
(`calibrate`, `imexplore`, `casars-imager`, `simobserve`, ...). Every task
executable runs on the shared task front end in `casa-task-runtime`, so all
take the same command line; `--help` prints it with the surface's
parameters.

```text
<executable> [SURFACE] [SOURCE] [OVERRIDES] [CONTROLS]
<executable> [SURFACE] --show [SOURCE] [OVERRIDES] [--save-params FILE]
<executable> [SURFACE] --template | --profile-template | --describe [NAME] | --validate FILE
<executable> --json-run <SOURCE> | --json-schema | --protocol-info
```

- `SURFACE` is the first word of a family executable, which hosts several
  surfaces: `calibrate` (`calibrate`, `applycal`, `gaincal`, `bandpass`,
  `fluxscale`, `gencal`), `imexplore` (`imhead`, `imstat`), `msexplore`
  (`msexplore`, `plotms`) and `mstransform` (`mstransform`, `split`,
  `hanningsmooth`, `importasdm`). Without it the first hosted surface runs.
  Other executables host one surface.
- `SOURCE` is exactly one of `--defaults` (the default), `--last`,
  `--last-successful` or `--params FILE`.
- `OVERRIDES` are the flags the surface declares, or `--unset NAME`, which
  removes an override.
- `CONTROLS` are `--workspace DIR` (where relative paths resolve and Last and
  Last Successful live), `--save-params FILE` (also write the run's resolved
  sparse profile) and `--no-save-last`.

For example:

```text
calibrate gaincal --ms ngc5921.ms --out ngc5921.G0 --refant VA15 --solint inf
imexplore imstat --last --show --save-params imstat.toml
```

The non-executing actions resolve the same sources and overrides and run
nothing: `--show` prints the resolved parameters, and with
`--save-params FILE` saves them as a sparse profile; `--template` writes a
documented example with defaults and units in comments, whose commented
defaults are not active overrides; `--describe [NAME]` describes the surface
or one parameter; `--validate FILE` checks a profile against the surface.
Overrides use the generated CLI flag spellings listed in the generated
parameter reference, or the parameter's own name, such as `--vis` or
`--threshold`; some surfaces declare their own spellings, such as
calibrate's `--ms` and `--out`.

A list's command-line form is comma-separated (`--archivefiles a.exp,b.exp`).
A flag repeated for a list without a fixed size adds to it, so
`--archivefile a.exp --archivefile b.exp` names both archives; any other
repeated flag takes its last value. A path list given as one string, on the
command line, in a profile or in a `--json-run` request, is split at its
commas before each path is normalized. In Python a scalar `gaintable` names
one file even when its name contains a comma. Pass a list such as
`gaintable=["a.cal", "b.cal"]` to apply multiple tables.
A refused value names its parameter, on the command line as in a reply's
`parameter`.

There are no run-time confirmations. CASA's own parameters are the consent:
`overwrite=true` replaces a product, and a task that changes data in place
does so, as in CASA. Where CASA guards a change, casa-rs does too, for example
`applycal` and `flagdata` saving the flags to a new flag version first
(`flagbackup`, default on). No task takes a confirmation flag.

The machine actions (`--protocol-info`, `--json-schema`, `--json-run`) are
the same on every task executable; `--json-run` gives a typed reply
([provider contracts](provider-contracts.md#the-shared-task-front-end-and-typed-replies)).
A spelling the surface declares is always its parameter: imregrid's
`--template` is its template image, so there `--profile-template` writes the
profile. A run started from a task's command line enters its `--workspace`
first, so its relative paths resolve there, as they do for a Python call in
its workspace.

## Python contract

The Python API exposes the same profile model:

```python
from casars import parameters, tasks

p = parameters.defaults("tclean", workspace="project")
p.update(
    vis="data/target.ms",
    imagename="products/target",
    imsize=1024,
    cell="0.2arcsec",
)
p.save("profiles/target-imaging.toml")

result = p.run()                          # in the draft's workspace
result = tasks.run("tclean", p, niter=0)  # the draft, with one more value
```

Companion constructors are `parameters.last(...)`,
`parameters.last_successful(...)`, and `parameters.load(path, ...)`.
`TaskParameters` supports mapping-style updates, `reset(name)`, `reload()`,
`save(path)`, `provider_invocation()`, and `run(**values)`. As a mapping, a
draft holds the parameters that have a value, so a loaded profile runs
through a CASA-named wrapper, in the current directory, as
`tasks.gaincal(**parameters.load(path))`. The
invocation exposes the provider protocol name/version, the arguments (the
surface's fixed arguments, then `--json-run -`), and the exact canonical
request stdin.

`tasks.run(task, parameters=None, /, *, workspace=None, **values)` accepts
every catalog task. It starts from the draft, or Defaults, sets `values`,
and runs in `workspace`: the draft's, or the current directory. The
CASA-named wrappers take the surface's parameters and run in the current
directory. The extension executes the task in-process and resolves relative
task paths in the selected workspace. It streams logs to `sys.stderr` at the
configured threshold, WARN by default. `CASA_RS_LOG_STDERR_PRIORITY=INFO`
also shows INFO lines such as task start and completion. Ctrl-C requests
cancellation. Python raises `KeyboardInterrupt` after the task worker exits.

The runner raises `ValueError` for contract validation failures and
`TypeError` for values of the wrong type. A task that refuses its parameters
raises `TaskParameterError` (a `ValueError`). A task that fails during
execution raises `TaskExecutionError` (a `RuntimeError`). Both errors carry
a `completion` with the status, message and related parameter when known.
`TaskResultError` indicates a result that could not be projected.

`tasks.run` returns a `TaskCompletion` with its `workspace`, `logs`, CASA
return `value`, and the contract-declared products (`result`, `products`).

The CASA-named wrappers and their type stubs are generated from the catalog,
under `casars.tasks`; there is no second provider-specific task API. A
surface that names its CASA task (`casa_task`; every surface but the casa-rs
tasks `calibrate`, `msexplore` and `msconvert`, and `plotms`) has CASA's exact
signature: CASA's parameters in CASA's order, positional or by keyword, with
CASA's defaults, then casa-rs's own controls, keyword-only. Its wrapper
returns CASA's value: `imstat`'s statistics dictionary with NumPy arrays,
`immath`'s `True`, `flagdata`'s summary dictionary in summary mode and `{}`
in its other modes, `flagmanager`'s version list in list mode, `gaincal`'s
and `bandpass`'s tables and selected data, `fluxscale`'s flux densities,
`None` for most tasks. A parameter casa-rs does not implement yet is taken
only at CASA's
default and refused at any other value, naming its issue; the wrapper's
docstring lists them. The other wrappers take keyword arguments and return
the `TaskCompletion`.
[CASA compatibility](https://bglenden.github.io/casa-rs/reference/casa-compatibility/) compares each surface
with its CASA task.

## What profiles intentionally exclude

- `casars.tools.image` and `casars.tools.table` object-handle lifecycle
- progress files, executable overrides, Last controls, and telemetry
- saved region and mask mutations, which are dataset artifacts
- an exact resolved historical replay record

If exact run replay is needed, record a separate run manifest containing the
fully resolved invocation and versions. A sparse profile records user intent
under the current contract and defaults.
