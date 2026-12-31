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

The Python package exposes 107 of 127 `casatasks` and 30 of 39 top-level
`casatools` classes from CASA 6.7.6.14. It also provides `plotms` from
`casaplotms`, the local tasks `calibrate`, `msconvert` and `msexplore`, and
the `casars.tools.msuvbinner` submodule. Check the
[coverage tables](https://github.com/bglenden/casa-rs/blob/main/docs/casa-coverage.md)
for partial implementations and restrictions on individual parameters.
The package targets headless use and excludes MPI, HPG and interactive viewers.

Tasks run in the Python process. Run `casars-update-measures` to download or
refresh CASA measures data (unless `~/.casa/data` is already populated), and
install the `plot` extra for Matplotlib rendering.

- [Install the 1.3.0-rc1 wheel](https://github.com/bglenden/casa-rs/blob/v1.3.0-rc1/docs/install.md)
- [CASA task and tool compatibility](https://bglenden.github.io/casa-rs/reference/casa-compatibility/)
- [Python API](https://bglenden.github.io/casa-rs/python/api/)

### Joint single-dish and interferometric imaging

`sdintimaging` uses the shared imager for `usedata="int"`, `"sd"` and
`"sdint"`. Cube products use the `.joint.cube` prefix. For Taylor products
under `.joint.multiterm`, set `specmode="mfs"`, `deconvolver="mtmfs"`
and an explicit positive `nchan`. A single plane uses `nterms=1`.
Legacy VLA mosaic cubes use the reference frequency of spectral window 0.

For single-dish data, supply `sdimage` with frequency on pixel axis 3 and
a restoring beam for each plane. The imager can derive a PSF from the beams
when `sdpsf` is empty. Joint imaging accepts Stokes I, including extraction
from a full-Stokes input. Use the joint products for downstream analysis.
Some CASA scratch tables under `.int.cube` and `.sd.cube` are internal to
the native pipeline. See [#2750](https://github.com/bglenden/casa-rs/issues/2750).

For output plane size N pixels, largest single-dish input plane S pixels
and C channels, the single-dish stage reserves
`N × (192 + 32 × C) + 16 × S × C + 4 MiB` bytes. This covers two retained
float32 cubes, an optional mosaic sensitivity cube, regridding buffers and
padded FFT scratch. Wideband mosaic Taylor imaging retains one additional
float32 beam plane and uses channel scratch for float64 accumulation.

Image metadata records the planned peak product memory (`memreq`) and
available product budget (`memavail`) in GiB. The writer retains two
numbers per product plan. No extra image planes are retained.

### Declination in synthesis parameters

Use explicit degrees for declination, for example
`J2000 12:00:00 +01d00m00s` or `J2000 12:00:00 +01.00.00`.
In `synthesisutils.checkimageparams` and `checkgridparams`, a colon
in either angle means hours. A declination of `+01:00:00` therefore
places the center at **+15°**. Both tools warn when the latitude uses
colons. Explicit degree units also work across task-specific parsers.

### Partitioning a spectral cube

Pass a dictionary of numbered image fields to
`synthesisutils.cubeimagepartition`. Supply a single spectral grid per
field, either a CASA coordinate record in `csys` or explicit frequency
quantities for `start` and `width` (also accepted as `freqstart` and
`freqstep`). For example, this produces three images with 3, 2 and
2 channels in descending frequency order.

```python
from casars.tools import synthesisutils

fields = {"0": {"imagename": "cube", "nchan": 7,
                "start": "1.42GHz", "width": "-1MHz"}}
parts = synthesisutils().cubeimagepartition(fields, npart=3)
```

The partitioner rejects ambiguous or missing grids, extrapolation beyond
tabulated frequencies, and requests for more parts than channels.
These choices avoid CASA 6.7.6.14's hardcoded start frequencies and
dropped remainder channels.

### Modular continuum deconvolution

`synthesisdeconvolver` supports saved, even-sized, single-polarization
continuum stores with binary masks and Högbom, Clark or two-term MT-MFS
CLEAN. Call `setupdeconvolution`,
then `initminorcycle` and `setupmask`. Call `initminorcycle` before
each `executeminorcycle` to refresh the statistics and reset the cycle
summary. Without a saved or initialized mask, no components are cleaned.
`restore` and `pbcor` publish images at the store prefix. For MT-MFS,
set `deconvolver="mtmfs", nterms=2, scales=[0]`. Supply three normalized
PSF moments, a fitted beam on `.psf.tt0` and both residual terms.
Restoration writes both Taylor images, `.alpha` and `.alpha.error`.
PB correction divides both images by `.pb.tt0`. Additional scales and
terms, automatic masking and the interactive viewer are unsupported.
See [#2755](https://github.com/bglenden/casa-rs/issues/2755).

### Modular imaging

`synthesisimager` currently accepts a single selected MS field with a
standard Stokes I grid or an AW-projection (`awproject`, `awprojectft`, `awp`;
Stokes `I`, `RR`, `LL` or `V`) grid, natural, uniform or Briggs weighting, and
an explicit output channel count. Set `phasecenter=""` to use the selected
field. For continuum imaging, normalize the raw PSF, weight (for AW) and
residual with `synthesisnormalizer`. Cubes require `normalizerinfo` and are
normalized during the major pass. Each operation runs the shared imaging
application in a private temporary directory and publishes only the requested
products. This recomputes the gridding pass for separate PSF, PB and residual
calls.

For AW-projection grids, `drygridding()` writes CASA-compatible `uvgrid.im`
and blank `[2, 2, 1, 1]` `CFS_*`/`WTCFS_*` stubs into `cfcache`; `fillcfcache()`
fills only the requested entries atomically while preserving unrelated entries;
and `reloadcfcache()` validates every paired cell, coordinate geometry, PA
coverage and pixel finiteness before retaining only an O(1) summary
(zero pixel buffers or file locks between calls). For standard grids,
`drygridding()`, `fillcfcache(..., ftmname='standard', ...)` and
`reloadcfcache()` are no-ops. HPG (`awphpg`) and MPI are unsupported.
See [#2793](https://github.com/bglenden/casa-rs/issues/2793).

For continuum imaging, `apparentsens()` makes the PSF and returns the
effective and relative sensitivity. Uniform and Briggs weighting can
exchange a single untapered `.gridwt` image with CASA. Use
`getweightdensity()` to write it and `setweightdensity(path)` to load
a snapshot on a matching grid. Calling `setweighting()` clears that
snapshot. Natural weighting returns an empty density path.

For a partitioned image, pass the full product prefix as `imagename` and the
contributing prefixes as `partimagenames` to
`synthesisnormalizer.setupnormalizer()`. The normalizer supports single-term
and multi-term (`deconvolver="mtmfs"`, `nterms >= 1`) stores, `facets >= 1`,
multi-channel and multi-polarization cubes with per-plane PSF beam sets, and
4D/5D uniform, normalized Briggs, absolute Briggs (`d2 != 1`), UV-tapered
(`dofilter`), and per-channel `.gridwt` density products. It gathers density
planes across partitions, merges field-map keys, and recomputes normalized
Briggs coefficients from the combined weights. Pass the path returned by
`scatterweightdensity()` to each imager's `setweightdensity()`. CASA copies
pixels to the partitions and keeps the combined coefficient in the global
file. Operations stream one 2D spatial plane (or facet sub-plane) at a time
plus O(maps) scalar accumulators and image tile caches, and stage newly
created outputs atomically so failures leave no partial files behind.

For continuum or cube prediction, select a writable copy with
`readonly=False, usescratch=True` and provide a matching, unmasked
`.model`. Both `predictmodel()` and a final major cycle can update the
selected `MODEL_DATA` cells. Cubes share a single density plane across
channels. Per-channel density, virtual models and cube sensitivity are
outside the supported profile.

For standalone image formation without modular CLEAN side products,
`makeimage(type=..., image=...)` supports `observed`, `corrected`,
`model`, `residual` and `psf` across `standard`, `wproject` and `mosaic`
Stokes I grids (continuum and spectral cubes). Single-dish grids
(`gridder="singledish"` / `"sd"` with `BOX`, `SF`, `GAUSS`, `GJINC` or
`PB` kernels) support `makesdimage()` (unnormalized `.image`, `.weight`
and `.sumwt`), `makesdpsf()` (`.psf`, `.weight` and `.sumwt`) and
`makeimage()` (`singledish`, `singledish-observed`, `coverage`, `psf`,
`observed`, `corrected`, `model` and `residual`). Persisted `compleximage`
output, `holography`, `clipminmax=True` and pointing columns other than
`DIRECTION`/`TARGET` are refused explicitly ([#2792](https://github.com/bglenden/casa-rs/issues/2792)).
On this local backend `hpg_enabled()` returns false. The method inventory
lists `inithpg`, `initmpi` and `releasempi` as unsupported. See
[#2751](https://github.com/bglenden/casa-rs/issues/2751) and
[#2792](https://github.com/bglenden/casa-rs/issues/2792).

[Run a modular CLEAN cycle](examples/synthesis_cycle.py) with the
`unittest/vishead/ngc5921.ms` CASA test fixture. The example creates a
new directory, copies its input there, and writes predictions only to
the copy. Use a fresh destination for each run.

```sh
python examples/synthesis_cycle.py "$CASA_RS_TESTDATA_ROOT/unittest/vishead/ngc5921.ms" run-one
python examples/synthesis_cycle.py "$CASA_RS_TESTDATA_ROOT/unittest/vishead/ngc5921.ms" run-two --threshold 1Jy
```

The first run stops at the iteration limit (code 1). The second stops
at the threshold before cleaning (code 2). Inspect `sky.image` and
`sky.image.pbcor` in each directory.
