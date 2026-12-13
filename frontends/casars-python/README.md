# casa-rs-python

Native Python tasks and tools for CASA workflows. The installed package
imports as `casars`:

```python
from casars import tasks
from casars.tools import table

stats = tasks.imstat("target.image")
print(stats["rms"])

tb = table()
tb.open("observation.ms")
try:
    print(tb.nrows())
finally:
    tb.close()
```

The Python package exposes 106 of 127 `casatasks` and 28 of 39 top-level
`casatools` classes from CASA 6.7.6.14. It also provides `plotms` from
`casaplotms`, the local tasks `calibrate`, `msconvert` and `msexplore`, and
the `casars.tools.msuvbinner` submodule. See the compatibility reference
for supported modes and measured behavior.

Tasks run in the Python process. Run `casars-update-measures` to download or
refresh CASA measures data (unless `~/.casa/data` is already populated), and
install the `plot` extra for Matplotlib rendering.

- [Install a Python wheel](https://bglenden.github.io/casa-rs/install/)
- [CASA task and tool compatibility](https://bglenden.github.io/casa-rs/reference/casa-compatibility/)
- [Python API](https://bglenden.github.io/casa-rs/python/api/)

### Declination in synthesis parameters

Use explicit degrees for declination, for example
`J2000 12:00:00 +01d00m00s` or `J2000 12:00:00 +01.00.00`.
In `synthesisutils.checkimageparams` and `checkgridparams`, a colon
in either angle means hours. A declination of `+01:00:00` therefore
places the center at **+15°**. Both tools warn when the latitude uses
colons. Explicit degree units also work across task-specific parsers.
