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
"""ACA Simulation CASA 6.5.4 (CASA Guide oldid=36834)."""
# %% [markdown]
# # ACA Simulation CASA 6.5.4
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [ACA Simulation CASA 6.5.4](https://casaguides.nrao.edu/index.php?title=ACA_Simulation_CASA_6.5.4&oldid=36834) (revision `oldid=36834`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.
# >
# > *Script note:* In Python/CASA 6 and `casa-rs`, each `simobserve(...)` and `simanalyze(...)` step is invoked directly with explicit keyword arguments rather than interactive `default()` globals, with `graphics="file"` for headless PNG export.

# %%
import json
import os
import shutil
import tempfile
from pathlib import Path

ENGINE = os.environ.get("CASA_RS_TUTORIAL_ENGINE", "native").lower()
if ENGINE not in ("native", "casa"):
    raise ValueError(f"Unsupported CASA_RS_TUTORIAL_ENGINE={ENGINE!r}; expected 'native' or 'casa'")

if ENGINE == "casa":
    from casatasks import simanalyze, simobserve  # type: ignore[import-not-found]
else:
    from casars.tasks import simanalyze, simobserve

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
os.chdir(WORK_DIR)
_HA_KWARGS: dict[str, object] = (
    {"hourangle": "35s"}
    if ENGINE == "native" and os.environ.get("CASA_RS_TUTORIAL_ALIGN_CASA_UTC") == "1"
    else {}
)

# %% [markdown]
# *(Verified upstream for CASA checked_6.5.4)*
#
# ## Overview: ALMA 12m + ACA (7m) + Total Power
#
# We can simulate ALMA observations that use the main array of 12 m antennas augmented by the ACA and Total Power antennas by generating simulated observations for each component separately, and then combining the Measurement Sets in `simanalyze`.  This technique is general and can be used to simulate observations using multiple 12 m array configurations, as well.  Total power observations can be simulated either in an independent run of `simobserve`, or along with an interferometric simulation.  Note that if you simulate total power and an interferometric observation simultaneously with `simobserve`, they must have the same set of pointing centers and the same integration and total time, which is probably not realistic. (For example it is generally recommended to observe a larger area by 1/2 primary beam in total power mode to combine with a 12 m ALMA mosaic).
#
# To create a script of the Python code on this page, see: [Extracting scripts from these tutorials](https://casaguides.nrao.edu/index.php/Extracting_scripts_from_these_tutorials)
#
# Note that this guide is written for interactive CASA, so the script won't run correctly with *"casa -c script.py"* or *"execfile('script.py')"* in this case. However, it will run by copy and pasting the commands into terminal.

# %%
## interactive CASA ##
# default("taskname")
# parameter1 = value1
# parameter2 = value2
# taskname()

## scripted CASA ##
# taskname(parameter1=value1, parameter2=value2)

# %% [markdown]
# One advantage of interactive CASA is that python global variables will carry forward into following tasks, so they don't need to be redefined every time. Be aware that any defined parameter will override the default value for any of the following tasks that contain that parameter, unless the task is initiated with *default("taskname")*.
#
# ##### Set simobserve as current task
# Reset all parameters to default, and then set the project name to *m51c*.

# %%
# Our project name will be m51c, and all simulation products will be placed in a subdirectory m51c/
project = "m51c"
shutil.rmtree(project, ignore_errors=True)

# %% [markdown]
# ##### Specify sky model image
# We'll use an H-alpha image of M51 as a model of the sky, for this example.   The *curl* command will copy the file from a URL and rename it.

# %%
# Model sky = H-alpha image of M51 (staged in WORK_DIR; source URL: https://casaguides.nrao.edu/images/3/3f/M51ha.fits.txt)
skymodel = "M51ha.fits"
if not Path(skymodel).is_file():
    raise FileNotFoundError(f"Expected {skymodel} in {WORK_DIR}")

# %% [markdown]
# Note that `simobserve` will not modify your original input image.  Rather, it will make a copy: *m51c/m51c.skymodel*
#
# We will override most of the parameters in the Halpha FITS image to make the image more suitable to a sub-millimeter ALMA observation.

# %%
# In CASA

# Set model image parameters:
indirection = "B1950 23h59m59.96s -34d59m59.50s"
incell = "0.1arcsec"
inbright = "0.004"
incenter = "330.076GHz"
inwidth = "50MHz"

# %% [markdown]
# These parameters are plausible for observing a sub-mm emission line in a galaxy:
# - place the source in the southern hemisphere with the *indirection* parameter,
# - set the pixel size to 0.1arcsec, to simulate an observation of a galaxy that is smaller in angular size. (M51 itself would require a quite large mosaic, and in any case we'd like the input model pixels to be significantly smaller than the synthesized beam.)
# - set the peak brightness to 0.004 Jy/pixel
# - set the frequency to 330GHz
# - since it's a 2D image we'll set the single "channel" width to be 50MHz.
#
# ## Simulate 12m interferometric observation
# *[Guide figure: M51c.ALMA_0.5arcsec.skymodel.png](https://casaguides.nrao.edu/index.php/File%3AM51c.ALMA_0.5arcsec.skymodel.png)*
#
# We'll begin by simulating the observation as seen by the main 12 m ALMA array.  We'll have `simobserve` calculate a hexagonal mosaic of pointings.
#
# The interface for `simobserve` provides an **integration** parameter, which is the dwell time at each pointing in the mosaic.  We'll set that to 10s.  A real observation might dwell on each pointing for ~20s and record 3 sets of visibilities (i.e. 6s integration time) for each pointing.  `simobserve` does not currently offer a capability to reproduce this behaviour exactly, but the difference in UV coverage should be very minor between the real observation and the simulated one.  You could try setting **integration** to ~20s, which would more closely match the dwell time for some real observations.

# %%
# In CASA

# have simobserve calculate mosaic pointing locations:
setpointings       =  True
integration        =  "10s"
mapsize            =  "1arcmin"
maptype            =  "hex"
pointingspacing    =  "9arcsec"      # this could also be specified in units of the primary beam, e.g. "0.5PB"

# %% [markdown]
# ##### Calculate Visibilities
# When you provide a desired resolution in the **antennalist** parameter, `simobserve` will determine what array configuration to use.

# %%
# In CASA

obsmode            =  "int"
antennalist        =  "ALMA;0.5arcsec"
totaltime          =  "3600s"

# %% [markdown]
# Run `simobserve`, displaying graphics to the screen and also writing graphics output to files that can be found in the project directory, *m51c*.

# %%
graphics = "file"
simobserve(
    project=project,
    skymodel=skymodel,
    indirection=indirection,
    incell=incell,
    inbright=inbright,
    incenter=incenter,
    inwidth=inwidth,
    setpointings=setpointings,
    integration=integration,
    mapsize=mapsize,
    maptype=maptype,
    pointingspacing=pointingspacing,
    obsmode=obsmode,
    antennalist=antennalist,
    totaltime=totaltime,
    graphics=graphics,
    overwrite=True,
    **_HA_KWARGS,
)

# %% [markdown]
# ## Simulate 12m total power observation
# *[Guide figure: M51c.aca.tp.skymodel.png](https://casaguides.nrao.edu/index.php/File%3AM51c.aca.tp.skymodel.png)*
#
# Next we'll simulate a total power raster map of the same area, on a square grid.  CASA simulation tools can not simulate
# true on-the-fly mapping (with smearing on timescales smaller than an integration time), but a square grid with a short integration time will provide a very accurate approximation.
#
# By virtue of CASA's global parameters, we already have project and image world coordinate system parameters set correctly.
#
# We need to change the mapping parameters to specify a square region a bit larger than the interferometric map.

# %%
# In CASA

integration        =  "10s"
mapsize            =  "1.3arcmin"
maptype            =  "square"

# %% [markdown]
# We'll observe on a different day.  This doesn't really matter, but if you choose to simulate two different 12m ALMA configurations and combine them, you will have issues concatenating the datasets if they are simulated on the same day with the same antenna names. So, it's a good habit to change the day.

# %%
# In CASA

obsmode            = "sd"
sdantlist          = "aca.tp.cfg"
sdant              = 0
refdate            = "2012/12/01"
totaltime          =  "2h"

# %% [markdown]
# Run `simobserve`, displaying graphics to screen and to files.

# %%
simobserve(
    project=project,
    skymodel=skymodel,
    indirection=indirection,
    incell=incell,
    inbright=inbright,
    incenter=incenter,
    inwidth=inwidth,
    setpointings=True,
    integration=integration,
    mapsize=mapsize,
    maptype=maptype,
    obsmode=obsmode,
    sdantlist=sdantlist,
    sdant=sdant,
    refdate=refdate,
    totaltime=totaltime,
    graphics=graphics,
    overwrite=True,
    **_HA_KWARGS,
)

# %% [markdown]
# ## Simulate 7m ACA observation
# *[Guide figure: M51c.aca.i.skymodel.png](https://casaguides.nrao.edu/index.php/File%3AM51c.aca.i.skymodel.png)*
#
# Next we'll add an ACA mosaic, with its larger primary beam.

# %%
# In CASA

integration        =  "10s"
mapsize            =  "1arcmin"
maptype            =  "hex"
pointingspacing    =  "15arcsec"

# %% [markdown]
# We can specify an integral number of times to repeat the mosaic by setting **totaltime** to an integer string without units.

# %%
# In CASA

obsmode            = "int"
refdate            = "2012/12/02"
antennalist        =  "aca.i.cfg"
totaltime          =  "3"

# %% [markdown]
# Run `simobserve`, displaying graphics to screen and to files.

# %%
simobserve(
    project=project,
    skymodel=skymodel,
    indirection=indirection,
    incell=incell,
    inbright=inbright,
    incenter=incenter,
    inwidth=inwidth,
    setpointings=True,
    integration=integration,
    mapsize=mapsize,
    maptype=maptype,
    pointingspacing=pointingspacing,
    obsmode=obsmode,
    refdate=refdate,
    antennalist=antennalist,
    totaltime=totaltime,
    graphics=graphics,
    overwrite=True,
    **_HA_KWARGS,
)

# %% [markdown]
# ## Deconvolve the visibilities back into an image
#
# Next we use `simanalyze` to combine the three measurement sets and create a single image.
#
# <font color="red">
# WARNING: There is a [known issue](https://casadocs.readthedocs.io/en/latest/notebooks/introduction.html#simobserve-/-simanalyze) with `simanalyze` in CASA 6. This section is validated for CASA 5.6.
# </font>
#
# There are many ways to do this, and you may wish to discuss options with scientists at your ARC. In this example we will use the total power image as a model when deconvolving the ACA image, and then use the result as a model when deconvolving the 12m interferometric image.  This method tends to give low weight to the large spatial scales, but is simple to illustrate.
#
# It's possible to get better results if one used multiscale clean in the `tclean` task (again using the lower resolution image as a model when deconvolving the higher resolution one).  An alternative would be to create an image independently from each dataset, and then use the CASA `feather` task to combine them entirely in the image plane.
#
# If given a total power and interferometric measurement set, `simanalyze` will automatically create the total power image,
# then use it as a model and deconvolve the interferometric image.
#
# <div style="background-color: #E0FFFF; padding: 10px; font-family: 'Consolas', monospace;>
# If you decide to concatenate the two measurement sets and image all visibilities simultaneously, it is critical that the relative weights be set between the two different interferometric arrays. Simulated data has weights=1, since the thermal noise is generated uniformly per baseline. However, in reality the 7m baselines have lower sensitivity than the 12m baselines, and their weights must be decreased by that sensitivity ratio. `simalma` uses the **visweightscale** parameter of `concat` to apply that lower weight of (7./12)**2 to the 7m visibilities. If you wish to combine data manually, you must do this step yourself (see the guide: [simalma_CASA_6.5.4](https://casaguides.nrao.edu/index.php/simalma_CASA_6.5.4)).
# </div>
#
# #### First image total power and ACA with total power as a model
# *[Guide figure: M51c.aca.i.analysis.casa5.4.png](https://casaguides.nrao.edu/index.php/File%3AM51c.aca.i.analysis.casa5.4.png)*

# %%
project = "m51c"
vis = f"{project}.aca.i.ms,{project}.aca.tp.sd.ms"
imsize = [512, 512]
cell = "0.2arcsec"
analyze = True
showpsf = False
showresidual = False
showconvolved = True
casa_simanalyze_feather_bug = False
try:
    simanalyze(
        project=project,
        image=True,
        vis=vis,
        imsize=imsize,
        cell=cell,
        analyze=analyze,
        showpsf=showpsf,
        showresidual=showresidual,
        showconvolved=showconvolved,
        graphics="file",
        overwrite=True,
    )
except TypeError as exc:
    if ENGINE == "casa" and str(exc) == "'module' object is not callable":
        casa_simanalyze_feather_bug = True
        print(f"Known upstream CASA 6 simanalyze feather bug: {exc}")
    else:
        raise

# %% [markdown]
# #### Next add the 12m interferometric data
# *[Guide figure: M51c.ALMA_0.5arcsec.analysis.casa5.4.png](https://casaguides.nrao.edu/index.php/File%3AM51c.ALMA_0.5arcsec.analysis.casa5.4.png)*
# Here we explicitly have to set the *modelimage* to the result from the previous run.

# %%
project = "m51c"
vis = f"{project}.ALMA_0.5arcsec.ms"
imsize = [512, 512]
cell = "0.1arcsec"
modelimage = f"{project}.aca.i.image"
analyze = True
showpsf = False
showresidual = False
showconvolved = True
# CASA 6.7.6.14 retags the input as Jy/pixel in place. Pass a private
# copy to both engines so the original restored image stays in Jy/beam.
with tempfile.TemporaryDirectory(dir=WORK_DIR) as scratch:
    start_model = Path(scratch) / modelimage
    shutil.copytree(Path(project) / modelimage, start_model)
    simanalyze(
        project=project,
        image=True,
        vis=vis,
        imsize=imsize,
        cell=cell,
        modelimage=str(start_model),
        analyze=analyze,
        showpsf=showpsf,
        showresidual=showresidual,
        showconvolved=showconvolved,
        graphics="file",
        overwrite=True,
    )

summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    Path(summary_path).write_text(
        json.dumps(
            {
                "project": project,
                "ms_files": sorted(p.name for p in Path(project).glob("*.ms")),
                "casa_simanalyze_feather_bug": casa_simanalyze_feather_bug,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
