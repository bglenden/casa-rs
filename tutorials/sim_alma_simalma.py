# ---
# jupyter:
#   jupytext:
#     formats: py:percent
#     text_representation:
#       extension: .py
#       format_name: percent
#       format_version: '1.3'
#   kernelspec:
#     display_name: Python 3
#     language: python
#     name: python3
# ---

# SPDX-License-Identifier: LGPL-3.0-or-later
"""Simalma CASA 6.6.6 (CASA Guide oldid=41638)."""
# %% [markdown]
# # Simalma CASA 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [Simalma CASA 6.6.6](https://casaguides.nrao.edu/index.php?title=Simalma_CASA_6.6.6&oldid=41638) (revision `oldid=41638`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.
# >
# > *Script note:* In Python/CASA 6 and `casa-rs`, `simalma(...)` is called directly with explicit keyword arguments rather than interactive `default()`/`inp`/`go` globals. Set `graphics="file"` for headless PNG export.

# %%
import json
import os
import shutil
from pathlib import Path

ENGINE = os.environ.get("CASA_RS_TUTORIAL_ENGINE", "native").lower()
if ENGINE not in ("native", "casa"):
    raise ValueError(f"Unsupported CASA_RS_TUTORIAL_ENGINE={ENGINE!r}; expected 'native' or 'casa'")

if ENGINE == "casa":
    from casatasks import simalma  # type: ignore[import-not-found]
else:
    from casars.tasks import simalma

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
os.chdir(WORK_DIR)

# %% [markdown]
# *(Verified upstream for CASA checked_6.6.6)*
# This guide demonstrates how to use **simalma**, a CASA task that simplifies the process of simulating observations that combine data from the main 12 m array with data from the ALMA Compact Array (ACA) and total power (TP) antennas.
#
# To learn how to create a script of the Python code on this page see [Extracting scripts from these tutorials](https://casaguides.nrao.edu/index.php/Extracting_scripts_from_these_tutorials).
# __NOTOC__
#
# ALMA consists of the main array of 12m antennas plus the ACA, which includes an array of 7 m antennas and a separate set of 12 m antennas used for Total Power measurements.  CASA enables users to simulate observations using any or all of these components.
#
# ## Simulating Observations with the Main 12 m Array and the ACA: Manual Combination of the Data
#
# One could simulate observations that use the main array plus the ACA by generating the data for each component separately and then "manually" combining and imaging the data.  The approach is to use **simobserve** to generate simulated uv data sets for each component separately, and then combine and image the resulting Measurement Sets using `simanalyze`.  This technique is general and can be used to simulate observations using multiple 12m array configurations, as well.  Total power observations can be simulated either in an independent run of **simobserve**, or integrated with one of the interferometric simulations.  Note that if you simulate total power and interferometric observations simultaneously with **simobserve**, they must have the same set of pointing centers and the same integration and total time.  These are not realistic conditions.  For example, to reduce edge effects, the Total Power antennas should observe a larger area on the sky than the main array antennas, by about 1/2 of a primary beam.  So, it is generally better to generate the total power data with a separate run of **simobserve**.
#
# This "manual" method of combining main-array data with ACA data is described in the [ACA Simulation](https://casaguides.nrao.edu/index.php/ACA_Simulation) guide.
#
# ## The simalma task
#
# The **simalma** task has been available in CASA since CASA version 4.1, but received an [upgrade in CASA 6.1.1](https://casadocs.readthedocs.io/en/v4.7-v6.1/notebooks/introduction.html#Release-Notes-5.7/6.1).  This task takes one set of parameters describing the region of the sky to observe, and makes the appropriate calls to **simobserve** and `simanalyze`.  Here we give an example showing how to use **simalma**.
#
# ##### Set simalma as current task
# Reset all parameters to default, then set the project name to *m51* and allow `simalma` to overwrite files

# %%
# Our project name will be "m51", and all simulation products will be placed in a subdirectory "m51/"
project = "m51"
overwrite = True
shutil.rmtree(project, ignore_errors=True)

# %% [markdown]
# ##### Specify sky model image
# In this example, we'll use an Halpha image of M51 as the model of the sky.   You will need to download necessary fits image here: https://bulk.cv.nrao.edu/almadata/public/casaguides/SimALMA
#
# Once the file M51ha.fits.tgz has been download, unpack it as follows:
#
# ```bash
# # in bash
# # In a terminal outside CASA
# tar -xvzf M51ha.fits.tgz
# ```
#
# Note that **simalma** will not modify your original input image.  Rather, it will make a copy *m51/m51.skymodel*.
#
# To make the M51 Halpha image more suitable to a sub-millimeter ALMA observation, we will modify most of the header parameters from the FITS file.  We will:
# - place the source in the southern hemisphere with the *indirection* parameter,
# - set the pixel size to 0.1arcsec, to simulate an observation of a galaxy that is smaller in angular size than M51. (M51 itself would require a quite large mosaic, and in any case we'd like the angular scale of pixels in the input model to be significantly smaller than the synthesized beam.)
# - set the peak brightness to 0.004 Jy/pixel
# - set the center observing frequency to 330GHz, and since it's a 2D image we'll set the single "channel" width to be 50MHz.  These parameters are plausible for observing a sub-mm emission line in a galaxy.

# %%
# Set model image parameters:
indirection = "J2000 23h59m59.96s -34d59m59.50s"
incell = "0.1arcsec"
inbright = "0.004"
incenter = "330.076GHz"
inwidth = "50MHz"

# %% [markdown]
# ----
#
# ##### Set up Observing Parameters, and Run
# *[Guide figure: m51.alma.cycle8.3.skymodel.png](https://casaguides.nrao.edu/index.php/File%3Am51.alma.cycle8.3.skymodel.png)*
#
# We will simulate observations using the main array in "configuration number 3" from Cycle 11.  To that we will add the ACA cycle 11 array.  This configuration affords ~0.5 arcsec resolution.  Here is a  [list of configuration files available in CASA 6.6.6](https://casaguides.nrao.edu/index.php/Antenna_Configurations_Models_in_CASA#CASA_6.6.6).

# %%
# In CASA
antennalist = ["alma.cycle12.3.cfg", "aca.cycle12.cfg"] 

# %% [markdown]
# We set the skymodel parameter to read from the M51 fits file we downloaded earlier:

# %%
# In CASA
skymodel = "M51ha.fits"

# %% [markdown]
# We'll set the 12m array observing time to 30 minutes:

# %%
# In CASA
totaltime = "1800s" 

# %% [markdown]
# The 7 m array observing time is set by default to be twice the 12 m Array time.  So in this instance, the 7 m array will observe for 1 hour.  The user can set this to a different value by entering the 12 m time and the 7 m time as a 2-element array in the `totaltime` parameter.  See the documentation for `simalma` for details.
#
# For this simulation we will also "single-dish" total power observations with two antennas from the 12 m Total Power Array.  A typical observation with the Total Power Array will last 4 times the total time of the 12 m main array.
#
# In CASA 6.6.6 simulations, the total power observations are simulated in a single track.  So the total time of a TP observations should be roughly 8 hours or less, depending on the target declination, to ensure that the target position remains above the horizon.  Until this limitation is addressed in a future CASA release, you should limit simulations that include the TP Array to short total integration times.

# %%
# In CASA
tpnant = 2
tptime = "7200s" 

# %% [markdown]
# We set the precipitable water vapor to 0.6 mm to represent observations in nominal weather.  The simulation will add noise to the data based on this setting.

# %%
# In CASA
pwv = 0.6

# %% [markdown]
# To cover all of the galaxy according to our rescaled pixel size, we will need a 1 arcmin mosaic, and we will let `simalma` calculate the pointings for us:

# %%
# In CASA
mapsize = "1arcmin"

# %% [markdown]
# We also set the number of iterations for cleaning of the signal (deconvolution and restoration) to 100.

# %%
# In CASA
niter = 100

# %% [markdown]
# Finally, you can check the input settings and run the simulation.

# %%
dryrun = False

simalma_kwargs: dict[str, object] = dict(
    project=project,
    dryrun=dryrun,
    skymodel=skymodel,
    inbright=inbright,
    indirection=indirection,
    incell=incell,
    incenter=incenter,
    inwidth=inwidth,
    antennalist=antennalist,
    totaltime=totaltime,
    tpnant=tpnant,
    tptime=tptime,
    pwv=pwv,
    mapsize=mapsize,
    niter=niter,
    graphics="file",
    overwrite=overwrite,
)
if ENGINE == "native" and os.environ.get("CASA_RS_TUTORIAL_ALIGN_CASA_UTC") == "1":
    simalma_kwargs["hourangle"] = "35s"
simalma(**simalma_kwargs)

summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    Path(summary_path).write_text(
        json.dumps({"project": project, "antennalist": antennalist, "pwv": pwv}, indent=2) + "\n",
        encoding="utf-8",
    )

# %% [markdown]
# ### What does simalma do?
#
# *[Guide figure: m51.alma.cycle8.3.observe.png](https://casaguides.nrao.edu/index.php/File%3Am51.alma.cycle8.3.observe.png)*
#
# #### Generate visibilities and images for each array
# The `simalma` task first calls `simobserve` to simulate the visibilities for each of the three array components: the 12 m Main Array, the 7 m Array, and the 12 m Total Power Array.  The `simobserve` task generates a figure showing the elevation of the target, the antenna layout, the uv coverage, and the synthesized dirty beam.
#
# Next `simalma` generates an image from each of the three array components, separately.  This step is not essential to getting the final result from the combined arrays, but it provides a useful diagnostic.  The  images will be named according to the `antennalist` parameter above. For example, the ALMA 12m image is called `m51.alma.cycle8.3.noisy.image`.
#
# <p>
#
# *[Guide figure: m51.aca.cycle8.3.skymodel.png](https://casaguides.nrao.edu/index.php/File%3Am51.aca.cycle8.3.skymodel.png)*
#
# It is useful to know that `simalma` generates a version of the input sky model convolved to the ACA resolution.  In this example it is called `m51.aca.tp.cycle8.skymodel.flat.regrid.conv`.  That image can be useful to better understand the simulation results.
#
# Note that the total power map covers the same region as the main array mosaic, with an extra pointing position added around the outside edge of the map so that the total power map is larger than the interferometric mosaic.   (Total power maps usually have additional noise and artifacts at their edges).  Furthermore, a square raster pattern is used instead of the hexagonal pattern of the interferometric array maps.
# *[Guide figure: m51.aca.tp.cycle8.3.skymodel.png](https://casaguides.nrao.edu/index.php/File%3Am51.aca.tp.cycle8.3.skymodel.png)*
#
# #### Combine the UV data from the 3 components and make the final image
#
# Next `simalma` uses `simanalyze` to combine the three measurement sets and create a single image. It accomplishes this in the following manner.
#
# First, `simalma` concatenates the two sets of interferometric visibilities, and images them.  Diagnostic graphics with "concat" in their names are generated:
#
# *[Guide figure: m51.concat.cycle8.3.image.png](https://casaguides.nrao.edu/index.php/File%3Am51.concat.cycle8.3.image.png)*
#
# Finally it combines the total power image with the concatenated interferometric image using the CASA task `feather`.
#
# Note, there are many ways to combine data from separate observations.  If you are dealing with real ALMA data, you may wish to discuss options with scientists at your ARC.
#
# ## Some notes for combining data "manually"
#
# 1. When combining interferometric data from different arrays "manually", it is critical to set the relative data weights properly.  Simulated data have weights=1, since the thermal noise is generated uniformly per baseline.  However, in reality the 7m baselines have lower sensitivity than the 12m baselines, and their weights must be decreased by the sensitivity ratio.  `simalma` uses the `visweightscale` parameter of `concat` to apply that lower weight of (7/12)**2 to the 7m visibilities.  If you wish to combine data manually, you must do this step yourself.
# 1. When combining the single dish and interferometric maps in the image plane using the `feather` task, one must use the interferometric map *without* the primary beam correction, and first multiply the total power map by the interferometric sensitivity image (".flux") -- this ensures that noise effects are properly handled on the edges of each map.   After running `feather`, the output is masked to 0.2 times the interferometric primary beam, since the total power map was created larger than the interferometric map on purpose, so the edges of the combined image do not contain any interferometric information.:
#
# *[Guide figure: m51.combine.cycle8.3.png](https://casaguides.nrao.edu/index.php/File%3Am51.combine.cycle8.3.png)*
#
# ## References
# The following references were mentioned in this guide:
#
# - [ACA Simulation](https://casaguides.nrao.edu/index.php/ACA_Simulation)
#
# Some additional resources that may be helpful:
#
# - [Simulation CASA docs](https://casadocs.readthedocs.io/en/stable/notebooks/simulation.html)
# - [I-TRAIN #15: ALMA simulations with CASA](https://www.youtube.com/watch?v=XlKH8XMDmHI&list=PLSPuDgCIX-pbJTT8Q9KdBVFsVBsIzlu2p&index=13)
#
# For more general resources, see [ALMA_Tutorials#Resources](https://casaguides.nrao.edu/index.php/ALMA_Tutorials#Resources)
