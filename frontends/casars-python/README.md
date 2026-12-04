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

Tasks run in the Python process. Use the suite for standalone executables
and the `plot` extra for Matplotlib rendering.

- [Install a wheel or suite](https://bglenden.github.io/casa-rs/install/)
- [CASA task and tool compatibility](https://bglenden.github.io/casa-rs/reference/casa-compatibility/)
- [Python API](https://bglenden.github.io/casa-rs/python/api/)
