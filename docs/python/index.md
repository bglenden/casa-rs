# Python Support

The `casa-rs-python` package imports as `casars`. Follow
[Install](../install.md) to install a Python wheel and measures data.

```python
from casars import tasks
from casars.tools import table

stats = tasks.imstat("target.image")

tb = table()
tb.open("observation.ms")
try:
    print(tb.nrows(), tb.colnames())
finally:
    tb.close()
```

- `casars.tasks` runs CASA-shaped tasks in process. Use the
  [compatibility reference](https://bglenden.github.io/casa-rs/reference/casa-compatibility/)
  to check supported options before moving a script from CASA.
- `casars.tools` provides stateful image, table, and other CASA tool classes.
  Use the [data guide](data.md) for editing recipes and the
  [format matrix](measurement-sets.md#python-format-support) for MeasurementSets.
- `casars.measures` (and the `casars-update-measures` command) downloads or
  refreshes the CASA measures and runtime data tree used for astronomical
  conversions and simulation.
- `casars.parameters` loads and saves the same sparse TOML profiles used
  by the CLI. The [profile guide](../task-parameters.md) explains workspace
  resolution and Last state.
- Use [the API reference](api.md) for task return types, errors, and
  individual tool methods.

See [CASA task and tool coverage](../casa-coverage.md) for implementation status and scope by method.

## Plotting and image inspection

Install the `plot` extra to render with Matplotlib. Use
`casars.data.measurement_set_plot` and `casars.data.plot_matplotlib` for
plot data, or `casars.imexplore.imshow` for image planes. See the
[MS plotting examples](measurement-sets.md#export-uv-coverage).
