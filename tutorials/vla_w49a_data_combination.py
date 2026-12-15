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
"""VLA Data Combination-W49A-CASA6.7.2 (CASA Guide oldid=42192)."""
# %% [markdown]
# # VLA Data Combination-W49A-CASA6.7.2
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [VLA Data Combination-W49A-CASA6.7.2](https://casaguides.nrao.edu/index.php?title=VLA_Data_Combination-W49A-CASA6.7.2&oldid=42192) (revision `oldid=42192`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`) or convert to a notebook via `jupytext --to ipynb`.

# %%
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

ENGINE = os.environ.get("CASA_RS_TUTORIAL_ENGINE", "native").lower()
if ENGINE == "casa":
    from casaplotms import plotms  # type: ignore[import-not-found]
    from casatasks import concat, imhead, imstat, listobs, statwt, tclean  # type: ignore[import-not-found]
elif ENGINE == "native":
    from casars.tasks import concat, imhead, imstat, listobs, plotms, statwt, tclean  # type: ignore[import-not-found]
else:
    raise ValueError(f"Unsupported CASA_RS_TUTORIAL_ENGINE={ENGINE!r}")

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
DATA_ROOT = Path(
    os.environ.get("CASA_RS_TUTORIAL_DATA_DIR")
    or os.environ.get("CASA_RS_TUTORIAL_DATA_ROOT", str(WORK_DIR))
).resolve()
RUN_INTERACTIVE_PLOTS = os.environ.get("CASA_RS_TUTORIAL_PLOTS", "0") == "1"
WORK_DIR.mkdir(parents=True, exist_ok=True)
os.chdir(WORK_DIR)

SUMMARY: dict[str, object] = {"engine": ENGINE, "imstat": {}, "plotms_errors": {}, "task_gaps": {}}


def _stage_ms(name: str) -> None:
    dst = WORK_DIR / name
    if dst.is_dir() and not dst.is_symlink():
        return
    if dst.exists() or dst.is_symlink():
        dst.unlink()
    for base in (
        DATA_ROOT,
        DATA_ROOT / "vla_w49a_data_combination",
        DATA_ROOT.parent,
    ):
        src = base / name
        if src.is_dir():
            # statwt mutates WEIGHT in place, so each engine gets its own writable MS copy.
            shutil.copytree(src, dst)
            return
    raise FileNotFoundError(f"Required MeasurementSet {name} not found under {WORK_DIR} or {DATA_ROOT}")


def _remove_products(prefixes: list[str]) -> None:
    for prefix in prefixes:
        for path in WORK_DIR.glob(f"{prefix}*"):
            if path.is_symlink() or path.is_file():
                path.unlink()
            elif path.is_dir():
                shutil.rmtree(path)


def _save_plotms(plotfile: str, **kwargs: object) -> None:
    Path(plotfile).unlink(missing_ok=True)
    try:
        plotms(plotfile=plotfile, showgui=RUN_INTERACTIVE_PLOTS, overwrite=True, **kwargs)
    except Exception as exc:
        SUMMARY["plotms_errors"][plotfile] = f"{type(exc).__name__}: {exc}"


for _ms_name in ("A-W49A.ms", "B-W49A.ms", "C-W49A.ms", "D-W49A.ms"):
    _stage_ms(_ms_name)
_remove_products(["Aonly", "Bonly", "Conly", "Donly", "ABCD-W49A.ms", "W49A_combinedABCD"])

# %% [markdown]
# *This CASA Guide is for Version 6.7.2 of CASA*
#
# ## Introduction
#
# A perfect image requires measurement of all spatial scales, which is equivalent to filling in the complete uv plane. Unfortunately, this can never be achieved with an aperture synthesis interferometer, although a large number of baselines, long integration times, and multi-frequency-synthesis are all good approaches to increase the uv-coverage. One method to obtain more baselines is to observe in different array configurations and to combine the data afterwards. Deconvolution algorithms are then given good starting conditions to interpolate across the gaps in the uv-plane to achieve an image that combines the surface brightness sensitivity of the compact baselines with the spatial resolution of the extended baselines.
#
# The VLA can be configured into [four principal array configurations](https://go.nrao.edu/vla-res): A, B, C, and D. The A configuration is the most extended, and D is the most compact configuration. Consequently, A-configuration data exhibit the highest spatial resolution whereas D-configuration delivers the best surface brightness sensitivity and also images the largest scales of the sky brightness distribution.
#
# In this tutorial, we will combine data from all four VLA configurations (A, B, C, and D) that were observed in X-band continuum toward W49A, a massive star forming region in the Milky Way.
#
# ## Typical Observing Times
#
# When an object is being observed by the VLA in different array configurations, on-source integration times are ideally matched to reach a common surface brightness sensitivity for all scales. Adjacent VLA configurations result in synthesized beams that differ in linear size by approximately a factor of 3. The beam areas therefore change by factors of ~10 and the more extended configuration would ideally need to have 10 times more integration time than the next compact one. This, however, is frequently not very practical and it turns out that integration times that differ by factors of ~3 deliver data that can be satisfactorily combined. This combination matches the sensitivity of overlapping VLA visibilities when the data are convolved to the same scales.
#
# Although overlapping uv-coverages are essential for the best imaging, it is possible to combine non-overlapping data if one understands that some spacings are not present and that the adjustment of the individual datasets is somewhat subjective.
# Weighting will be primarily achieved during imaging by the [Briggs](https://casadocs.readthedocs.io/en/v6.7.2/notebooks/synthesis_imaging.html#Data-Weighting) scheme that allows one to adjust imaging weights between the natural (weighting by the number of visibilities that are gridded in each cell) and uniform (weighting by the cells themselves) extremes.
#
# Additionally, each visibility exhibits weights that should only depend on correlator integration time, bandwidth, and system temperature (Tsys). Note that the VLA does not apply Tsys in the online system. Visibility weights between different observations will therefore need to be adjusted, as described below, before they can be combined.
#
# ## The Data
#
# We will be combining four different datasets, X-band A, B, C, and D configuration data. The data were all calibrated and the science target [split](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.split.html#split) out.
#
#  The calibrated measurement sets can be downloaded here:
#  <https://casa.nrao.edu/Data/EVLA/combination/VLA-combination-W49A.tar.gz>(https://casa.nrao.edu/Data/EVLA/combination/VLA-combination-W49A.tar.gz) (3.0G)
#
# As a first step download the file above, then untar:
#
# ```text
# # In a Terminal
# tar -xzvf VLA-combination-W49A.tar.gz
# ```
#
# This will unpack four MeasurementSets (MSs), one for each array configuration:
#
# ```text
# A-W49A.ms
# B-W49A.ms
# C-W49A.ms
# D-W49A.ms
# ```
#
# ## Initial Imaging
#
# We will inspect the data and create separate images to better understand the image parameters such as on-source integration time, resolution, and rms.
#
# Start CASA:
#
# ```text
# # In a Terminal
# casa
# ```
#
# As a first step, let's have a look at the 'listobs' output for the different MSs. The listobs task will output a dictionary to the terminal and a table to the log. For example, the A-configuration MS has the following structure:

# %%
# In CASA
listobs_a = listobs(vis='A-W49A.ms', listfile='A-W49A.listobs.txt', overwrite=True)
SUMMARY["listobs"] = {
    "num_fields": int(listobs_a.get("num_fields", 0)) if isinstance(listobs_a, dict) else 0,
    "nscans": int(listobs_a.get("nscans", 0)) if isinstance(listobs_a, dict) else 0,
}

# %% [markdown]
# ```text
#   ##########################################
#   ##### Begin Task: listobs            #####
#   listobs( vis='A-W49A.ms', selectdata=True, spw='', field='', antenna='', uvrange='', timerange='', correlation='', scan='', intent='', feed='', array='', observation='', verbose=True, listfile='', listunfl=False, cachesize=50.0, overwrite=False )
#   ================================================================================
#              MeasurementSet Name:  /lustre/aoc/sciops/jott/casa/combination-2021/data/vis-small3/A-W49A.ms      MS Version 2
#   ================================================================================
#      Observer: Dr. Chris De Pree     Project: uid://evla/pdb/30105074
#   Observation: EVLA
#   Computing scan and subscan properties...
#   Data records: 764478       Total elapsed time = 8973 seconds
#      Observed from   24-Jun-2015/07:32:30.0   to   24-Jun-2015/10:02:03.0 (UTC)
#
#      ObservationID = 0         ArrayID = 0
#     Date        Timerange (UTC)          Scan  FldId FieldName             nRows     SpwIds   Average Interval(s)    ScanIntent
#     24-Jun-2015/07:32:30.0 - 07:42:24.0     4      0 W49A                     69498  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 07:42:27.0 - 07:47:24.0     5      0 W49A                     34749  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 07:49:27.0 - 07:59:21.0     7      0 W49A                     69498  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 07:59:24.0 - 08:04:21.0     8      0 W49A                     34749  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 08:06:24.0 - 08:16:18.0    10      0 W49A                     69498  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 08:16:21.0 - 08:21:18.0    11      0 W49A                     34749  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 08:23:21.0 - 08:33:18.0    13      0 W49A                     69849  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 08:33:21.0 - 08:38:15.0    14      0 W49A                     34398  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 08:40:18.0 - 08:50:15.0    16      0 W49A                     69849  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 08:50:18.0 - 08:55:12.0    17      0 W49A                     34398  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 08:57:15.0 - 09:07:12.0    19      0 W49A                     69849  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 09:07:15.0 - 09:12:09.0    20      0 W49A                     34398  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 09:40:09.0 - 09:50:03.0    25      0 W49A                     69498  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 09:50:06.0 - 09:55:03.0    26      0 W49A                     34749  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#                 09:57:06.0 - 10:02:03.0    28      0 W49A                     34749  [0]  [3] [OBSERVE_TARGET#UNSPECIFIED]
#              (nRows = Total number of rows per scan)
#   Fields: 1
#     ID   Code Name                RA               Decl           Epoch   SrcId      nRows
#     0    NONE W49A                19:10:12.930999 +09.06.11.88200 J2000   0         764478
#   Spectral Windows:  (1 unique spectral windows and 1 unique polarization setups)
#     SpwID  Name           #Chans   Frame   Ch0(MHz)  ChanWid(kHz)  TotBW(kHz) CtrFreq(MHz) BBC Num  Corrs
#     0      EVLA_X#B0D0#11     64   TOPO    8372.479      2000.000    128000.0   8435.4793       15  RR  LL
#   Sources: 1
#     ID   Name                SpwId RestFreq(MHz)  SysVel(km/s)
#     0    W49A                0     9816.865       8
#   Antennas: 27:
#     ID   Name  Station   Diam.    Long.         Lat.                Offset from array center (m)                ITRF Geocentric coordinates (m)
#                                                                        East         North     Elevation               x               y               z
#     0    ea01  N64       25.0 m   -107.37.58.7  +34.02.20.5      -1382.3871    15410.1384      -40.6410 -1599855.687000 -5033332.368600  3567636.613800
#     1    ea02  N16       25.0 m   -107.37.10.9  +33.54.48.0       -155.8524     1426.6393       -9.3842 -1601061.957600 -5041175.881400  3556058.033100
#     2    ea03  W48       25.0 m   -107.42.44.3  +33.50.52.1      -8707.9476    -5861.7878       15.5283 -1610451.932800 -5042471.123800  3550021.055800
#     3    ea04  E40       25.0 m   -107.32.35.4  +33.52.16.9       6908.8199    -3240.7429       39.0197 -1595124.937100 -5045829.476200  3552210.683600
#     4    ea05  E72       25.0 m   -107.24.42.3  +33.49.18.0      19041.8648    -8769.1806        4.7639 -1584460.883200 -5052385.614800  3547600.041100
#     5    ea06  N40       25.0 m   -107.37.29.5  +33.57.44.4       -633.6056     6878.6057      -20.7877 -1600592.749000 -5038121.341300  3560574.846200
#     6    ea07  N72       25.0 m   -107.38.10.5  +34.04.12.2      -1685.6797    18861.8360      -43.4978 -1599557.928700 -5031396.353400  3570494.743400
#     7    ea08  E64       25.0 m   -107.27.00.1  +33.50.06.7      15507.6019    -7263.7123       67.2037 -1587600.192200 -5050575.870700  3548885.413900
#     8    ea09  W08       25.0 m   -107.37.21.6  +33.53.53.0       -432.1156     -272.1458       -1.4994 -1601614.091200 -5042001.656900  3554652.514300
#     9    ea10  E32       25.0 m   -107.34.01.5  +33.52.50.3       4701.6612    -2209.7048       25.2200 -1597053.118400 -5044604.692200  3553059.011100
#     10   ea11  W24       25.0 m   -107.38.49.0  +33.53.04.0      -2673.3543    -1784.5861       10.4723 -1604008.747100 -5042135.805100  3553403.716300
#     11   ea12  N32       25.0 m   -107.37.22.0  +33.56.33.6       -441.7251     4689.9820      -16.9255 -1600781.044100 -5039347.437000  3558761.543300
#     12   ea13  W16       25.0 m   -107.37.57.4  +33.53.33.0      -1348.7131     -890.6107        1.2990 -1602592.853500 -5042054.989100  3554140.713000
#     13   ea14  E08       25.0 m   -107.36.48.9  +33.53.55.1        407.8280     -206.0296       -3.2233 -1600801.931400 -5042219.381700  3554706.431200
#     14   ea15  E24       25.0 m   -107.35.13.4  +33.53.18.1       2858.1759    -1349.1337       13.7125 -1598663.094300 -5043581.381100  3553767.012000
#     15   ea16  W64       25.0 m   -107.46.20.1  +33.48.50.9     -14240.7524    -9606.2900       17.0885 -1616361.575500 -5042770.516600  3546911.419900
#     16   ea17  N24       25.0 m   -107.37.16.1  +33.55.37.7       -290.3645     2961.8847      -12.2406 -1600930.072900 -5040316.384900  3557330.407200
#     17   ea18  W72       25.0 m   -107.48.24.0  +33.47.41.2     -17419.4641   -11760.2694       14.9442 -1619757.299900 -5042937.656400  3545120.392300
#     18   ea19  W40       25.0 m   -107.41.13.5  +33.51.43.1      -6377.9723    -4286.7839        8.2107 -1607962.451800 -5042338.204100  3551324.945500
#     19   ea20  N48       25.0 m   -107.37.38.1  +33.59.06.2       -855.2671     9405.9613      -25.9164 -1600374.881000 -5036704.217500  3562667.893900
#     20   ea21  E56       25.0 m   -107.29.04.1  +33.50.54.9      12327.6481    -5774.7445       42.6332 -1590380.599000 -5048810.261300  3550108.444300
#     21   ea23  E16       25.0 m   -107.36.09.8  +33.53.40.0       1410.0345     -673.4704       -0.7961 -1599926.106100 -5042772.964400  3554319.787600
#     22   ea24  W32       25.0 m   -107.39.54.8  +33.52.27.2      -4359.4410    -2923.1315       11.7693 -1605808.637100 
#     23   ea25  W56       25.0 m   -107.44.26.7  +33.49.54.6     -11333.1991    -7637.6832       15.3636 -1613255.391400 -5042613.097800  3548545.906000
#     24   ea26  E48       25.0 m   -107.30.56.1  +33.51.38.4       9456.6036    -4431.6334       37.9266 -1592894.077600 -5047229.118200  3551221.221000
#     25   ea27  N08       25.0 m   -107.37.07.5  +33.54.15.8        -68.9101      433.1984       -5.0732 -1601147.939700 -5041733.820400  3555235.956600
#     26   ea28  N56       25.0 m   -107.37.47.9  +34.00.38.4      -1105.2275    12254.3062      -34.2445 -1600128.402500 -5035104.139200  3565024.670400
#   Result listobs: True
#   Task listobs complete. Start time: 2021-09-10 10:01:51.648534 End time: 2021-09-10 10:01:51.932094
#   ##### End Task: listobs              #####
#   ##########################################
# ```
#
# The data were prepared for this tutorial to contain only one source, W49A, calibrated through the VLA pipeline (although, for the sake of this tutorial, no [statwt](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt) task has been run, see below). To reduce the size of the files, the MS only contains one spectral window, binned into 64 2MHz channels around 8.4GHz (X-band). We also extracted the calibrated data, discarding the raw data and any model, such that the MS now only contains visibilities in the DATA column. The on-source integration time amounts to about 2.5h. Inspection of the other array configuration files show almost identical setups. Although the integration times between the different array configurations do not follow the 1:3:9:27 ratios that we discussed in the previous section, we can still combine the data without any problem. In the end, having a higher signal to noise ratio on the shorter baselines can only improve the overall combined image.
#
# To better understand the data, let's check the uv-coverage of each of the four datasets. For faster plotting, we only plot channel 32 near the center of each spectral window. All plots are on the same scale:

# %%
# In CASA
# A-config:
_save_plotms('UvAconfigW49A.png', vis='A-W49A.ms', xaxis='Uwave', yaxis='Vwave', spw='0:32', plotrange=[-1000000, 1000000, -1000000, 1000000])

# B-config
_save_plotms('UvBconfigW49A.png', vis='B-W49A.ms', xaxis='Uwave', yaxis='Vwave', spw='0:32', plotrange=[-1000000, 1000000, -1000000, 1000000])

# C-config:
_save_plotms('UvCconfigW49A.png', vis='C-W49A.ms', xaxis='Uwave', yaxis='Vwave', spw='0:32', plotrange=[-1000000, 1000000, -1000000, 1000000])

# D-config:
_save_plotms('UvDconfigW49A.png', vis='D-W49A.ms', xaxis='Uwave', yaxis='Vwave', spw='0:32', plotrange=[-1000000, 1000000, -1000000, 1000000])

# %% [markdown]
# The uv-coverage plots are shown in Fig. 1a-d using a common scale. The longest baseline in each array differs by about a factor of 3, as expected, between the VLA A, B, C, and D configurations.
#
# | *[Guide figure: UvAconfigW49A.png](https://casaguides.nrao.edu/index.php/File%3AUvAconfigW49A.png)* | *[Guide figure: UvBconfigW49A.png](https://casaguides.nrao.edu/index.php/File%3AUvBconfigW49A.png)* | *[Guide figure: UvCconfigW49A.png](https://casaguides.nrao.edu/index.php/File%3AUvCconfigW49A.png)* | *[Guide figure: UvDconfigW49A.png](https://casaguides.nrao.edu/index.php/File%3AUvDconfigW49A.png)* |
# | --- | --- | --- | --- |
#
# The next step is to determine the image quality, the synthesized beam, and the rms of each image. The images do not have to be perfectly deconvolved as we only would like to see how the combination will improve over the individual arrays.
#
# To keep things simple, we will use common cell sizes of 0.05 arcsec, which samples well the A-configuration beam and oversamples the more compact configurations. We create images of 1280 pixels on each side, and we will [tclean](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.imaging.tclean.html#tclean) 1000 iterations (see the [VLA CASA imaging guide](http://casaguides.nrao.edu/index.php/VLA_CASA_Imaging) for more sophisticated imaging parameter choices). We move the center of the image to the region with the main emission to avoid having to image a very large field of view:

# %%
# In CASA
# A-config:
tclean(vis='A-W49A.ms', imagename='Aonly', cell='0.05arcsec', imsize=[1280, 1280], weighting='briggs',
       robust=0, specmode='mfs', phasecenter='J2000 19:10:14  +09.06.13.7')

# B-config:
tclean(vis='B-W49A.ms', imagename='Bonly', cell='0.05arcsec', imsize=[1280, 1280], weighting='briggs',
       robust=0, specmode='mfs', phasecenter='J2000 19:10:14  +09.06.13.7')

# C-config:
tclean(vis='C-W49A.ms', imagename='Conly', cell='0.05arcsec', imsize=[1280, 1280], weighting='briggs',
       robust=0, specmode='mfs', phasecenter='J2000 19:10:14  +09.06.13.7')

# D-config:
tclean(vis='D-W49A.ms', imagename='Donly', cell='0.05arcsec', imsize=[1280, 1280], weighting='briggs',
       robust=0, specmode='mfs', phasecenter='J2000 19:10:14  +09.06.13.7')

# %% [markdown]
# The clean images from each configuration, shown in Fig. 2, give a first impression of the data. Note that when combining the images, we will improve on the uv-coverage and will therefore not only combine high resolution with high surface brightness sensitivity on large scales, but also expect a higher image fidelity, i.e. fewer artifacts due to better deconvolution. In particular, the ripples in the extended configuration data are the typical 'missing short spacing' bowls, that the more compact configurations will fill in to improve the image quality.
#
# To display these images the CARTA software was used. We would like to note that the CASAviewer has not been maintained for a few years anymore and will be removed from future versions of CASA.
# The NRAO replacement visualization tool for images and cubes is CARTA, the “Cube Analysis and Rendering Tool for Astronomy”. It is available from the CARTA website [carta](https://cartavis.org/). We strongly recommend to use CARTA, as it provides a much more efficient, stable, and feature rich user experience. A comparison of the CASAviewer and CARTA, as well as instructions on how to use CARTA at NRAO is provided in the respective section of CASA docs https://casadocs.readthedocs.io/en/stable/notebooks/carta.html. This tutorial shows Figures generated with CARTA for visualization.
#
# | *[Guide figure: W49A_Aonly_Bonly_Conly_Donly_CASA6.4.1.png](https://casaguides.nrao.edu/index.php/File%3AW49A_Aonly_Bonly_Conly_Donly_CASA6.4.1.png)* |
# | --- |
#
# The basic parameters of the individual images can be checked through [imhead](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.information.imhead.html#imhead) and the beam sizes are 0.19"x0.19" for A, 0.71"x0.66" for B, 2.20"x2.04" for C and 8.44"x6.36" for D-configuration. This reflects again the factor of three in resolution between the different arrays.
#
# ## Check and Adjust the Visibility Weights
#
# VLA visibility weights are currently based only on channel width and correlator integration time. In the future, the VLA may use the switched power measurements to derive absolute calibrated weights. At the moment, however, the VLA weights need to be taken as being relative to each other. The relative sensitivity within an observation is measured by the gain, so weights of single, continuous observations are self-consistent. It is important to adjust the weights between *separate* observations as they will potentially be on different scales.
#
# Let's have a look at the weights of the different datasets. We will plot the weights as a function of uv-distance in a single central channel for improved plotting time:

# %%
# In CASA
# A-config:
_save_plotms('AwtW49A.png', vis='A-W49A.ms', spw='0:32', xaxis='uvwave', yaxis='wt', coloraxis='antenna1')

# %%
# In CASA
# B-config
_save_plotms('BwtW49A.png', vis='B-W49A.ms', spw='0:32', xaxis='uvwave', yaxis='wt', coloraxis='antenna1')

# %%
# In CASA
# C-config:
_save_plotms('CwtW49A.png', vis='C-W49A.ms', spw='0:32', xaxis='uvwave', yaxis='wt', coloraxis='antenna1')

# %%
# In CASA
# D-config:
_save_plotms('DwtW49A.png', vis='D-W49A.ms', spw='0:32', xaxis='uvwave', yaxis='wt', coloraxis='antenna1')

# %% [markdown]
# Fig. 3a-d shows the weights and they are as described above.
#
# | *[Guide figure: AwtW49A.png](https://casaguides.nrao.edu/index.php/File%3AAwtW49A.png)* | *[Guide figure: BwtW49A.png](https://casaguides.nrao.edu/index.php/File%3ABwtW49A.png)* | *[Guide figure: CwtW49A.png](https://casaguides.nrao.edu/index.php/File%3ACwtW49A.png)* | *[Guide figure: DwtW49A.png](https://casaguides.nrao.edu/index.php/File%3ADwtW49A.png)* |
# | --- | --- | --- | --- |
#
# The next step is to bring the weights on the same relative scale.
#
# There are currently a number of options to do so.
#
# 1) Calculate the weights based on the rms of the visibilities themselves, using the [statwt](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt) task.
#
# 2) Reset the weights with [initweights](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.calibration.initweights.html#initweights) to reflect the channel width and correlator integration time ($WEIGHT=2 \Delta \nu \Delta t$, see the document on [Data Weights](https://casadocs.readthedocs.io/en/v6.7.2/notebooks/data_weights.html#Data-Weights) in CASAdocs).
#
# 3) Calculate the weights based on the rms of the cross-polarization products (currently not supported in <https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt>).
#
# We recommend to reset the weights when there are strong sources present in the data as they will change the rms of the visibilities and the rms will not be representative of the noise anymore. Without strong sources, [statwt](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt) should deliver better results. The third option may work for both cases, but requires full polarization observations and calibrations. For this guide we will follow the [statwt](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt) path as an example. But the user should be aware of the different options for optimized imaging.
#
# ### Calculating the weights based on the rms
#
# [statwt](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt) will bring all the weights of all observations on the same scale. The task recalculates the visibility weights based on the inverse of their rms. Task [statwt](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt) is part of the [VLA pipeline](https://go.nrao.edu/vla-pipe), so the pipelined data may already have recalculated weights and this step can be skipped. It does not hurt though, to re-run [statwt](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt).
# For more information on weights, see [definition of data weights](https://casadocs.readthedocs.io/en/v6.7.2/notebooks/data_weights.html#Data-Weights).
#
# Task [statwt](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt) will be executed on each MS. The default setting calculates the weight based on the rms of each scan and spectral window. This setting works quite well for continuum observations. We would like to note though that for spectral line data the *fitspw* parameter should be set to exclude the line from the calculations. Otherwise, strong lines will be down-weighted.
#
# Now, we execute [statwt](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt). Since the DATA column is our calibrated data (see above; in a general case it would be the CORRECTED_DATA column), we calculate the rms based on the values in that column:

# %%
# In CASA
# A-config:
statwt(vis='A-W49A.ms', datacolumn='data')

# B-config
statwt(vis='B-W49A.ms', datacolumn='data')

# C-config:
statwt(vis='C-W49A.ms', datacolumn='data')

# D-config:
statwt(vis='D-W49A.ms', datacolumn='data')

# %% [markdown]
# Let's have a look at the weight values again to see if [statwt](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.statwt.html#statwt) has adjusted the weights properly:

# %%
# In CASA
# A-config:
_save_plotms('Astatwt.png', vis='A-W49A.ms', spw='0:32', xaxis='uvwave', yaxis='wt', coloraxis='antenna1')

# B-config
_save_plotms('Bstatwt.png', vis='B-W49A.ms', spw='0:32', xaxis='uvwave', yaxis='wt', coloraxis='antenna1')

# C-config:
_save_plotms('Cstatwt.png', vis='C-W49A.ms', spw='0:32', xaxis='uvwave', yaxis='wt', coloraxis='antenna1')

# D-config:
_save_plotms('Dstatwt.png', vis='D-W49A.ms', spw='0:32', xaxis='uvwave', yaxis='wt', coloraxis='antenna1')

# %% [markdown]
# In Fig. 4a-d we plot the new, recalculated weights for the three configurations. The absolute scaling has indeed changed. and is now in units of 1/Jy^2.
#
# | *[Guide figure: Astatwt.png](https://casaguides.nrao.edu/index.php/File%3AAstatwt.png)* | *[Guide figure: Bstatwt.png](https://casaguides.nrao.edu/index.php/File%3ABstatwt.png)* | *[Guide figure: Cstatwt.png](https://casaguides.nrao.edu/index.php/File%3ACstatwt.png)* | *[Guide figure: Dstatwt.png](https://casaguides.nrao.edu/index.php/File%3ADstatwt.png)* |
# | --- | --- | --- | --- |
#
# ## Combining and Imaging All Data
#
# We will now create a combined image of all four re-weighted datasets.
#
# First, let's check the new uv-coverage. We concatenate the data with [concat](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.concat.html#concat):

# %%
# In CASA
try:
    concat(vis=['A-W49A.ms', 'B-W49A.ms', 'C-W49A.ms', 'D-W49A.ms'], concatvis='ABCD-W49A.ms')
    _COMBINED_VIS = ['ABCD-W49A.ms']
except Exception as exc:
    SUMMARY["task_gaps"]["concat"] = f"{type(exc).__name__}: {exc}"
    _COMBINED_VIS = ['A-W49A.ms', 'B-W49A.ms', 'C-W49A.ms', 'D-W49A.ms']

# %% [markdown]
# Now let's plot the uv-coverage of the combined MSs. Since the spws have been renumbered, we plot the central channel of each sub-configuration with the spw='*:32' keyword:

# %%
# In CASA
if Path('ABCD-W49A.ms').is_dir():
    _save_plotms('ABCDW49Auvcover.png', vis='ABCD-W49A.ms', xaxis='Uwave', yaxis='Vwave', spw='*:32')

# %% [markdown]
# Fig. 5 shows the combined uv-coverage, which extends to A-configuration baselines but with a much higher density at the intermediate and short baselines contributed from B, C, and D configurations.
#
# | *[Guide figure: ABCDW49Auvcover.png](https://casaguides.nrao.edu/index.php/File%3AABCDW49Auvcover.png)* |
# | --- |
#
# Although [concat](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.concat.html#concat)  merges all four MSs into a single one, it is actually not a required step before imaging. Task [tclean](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.imaging.tclean.html#tclean) will take care of the combination when all datasets are specified as a list. Tclean will also perform the spectral regridding of all datasets on the fly, in particular in *mode="velocity"* or *mode="frequency"*. There's no need to run [cvel](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.cvel.html#cvel)/[cvel2](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.cvel2.html#cvel2) (or [mstransform](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.manipulation.mstransform.html#mstransform)) to Doppler correct the MSs beforehand.
#
# We will now create a combined image in [tclean](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.imaging.tclean.html#tclean). The *threshold* parameter was derived by a previous run of [tclean](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.imaging.tclean.html#tclean) on the combined MS for which we determined the rough rms noise. For our threshold, we will use the rms noise multiplied by a factor of ~2.5.
#
# Image the data with recalculated weights:

# %%
# In CASA
tclean(vis=_COMBINED_VIS, imagename='W49A_combinedABCD', specmode='mfs', cell='0.05arcsec', imsize=[1280, 1280],
       niter=10000, weighting='briggs', robust=0, phasecenter='J2000 19:10:14  +09.06.13.7', threshold='2mJy')

# %%
for _img in ("Aonly.image", "Bonly.image", "Conly.image", "Donly.image", "W49A_combinedABCD.image"):
    _stat = imstat(imagename=_img)
    _hdr = imhead(imagename=_img, mode="summary") or {}
    SUMMARY["imstat"][_img] = {
        "max": float(_stat["max"][0]),
        "rms": float(_stat["rms"][0]),
        "flux": float(_stat["flux"][0]),
        "restoringbeam": _hdr.get("restoringbeam"),
    }

(WORK_DIR / "summary.json").write_text(json.dumps(SUMMARY, indent=2, default=str), encoding="utf-8")

# %% [markdown]
# To display this image the CARTA software was used.
#
# | *[Guide figure: W49A_combinedABCD_CASA6.4.1.png](https://casaguides.nrao.edu/index.php/File%3AW49A_combinedABCD_CASA6.4.1.png)* |
# | --- |
#
# The combined beam is now 0.26"x0.24".
# The image (Fig. 6) can still be improved upon. For simplicity, we did not use any interactive cleaning in the above, but we highly recommend it for producing the final images. Improvements can also be obtained by adjusting the image weights via the Briggs robust parameter, adding a taper, or weighting the different datasets against each other using *visweightscale* in [concat](https://casadocs.readthedocs.io/en/v6.7.2/api/tt/casatasks.imaging.tclean.html#tclean). Wide-band imaging and multi-scale imaging will also lead to better results. We refer to the [VLA CASA Imaging Guide](http://casaguides.nrao.edu/index.php/VLA_CASA_Imaging) for more details and examples.
#
# ## Tips for Selfcal
# If the source has a bright nucleus or, more generally, a bright unresolved emission, start with the A array data, selfcal, then add B array, selfcal again, and so on. This procedure starts with a high model flux that is increased further. If the source is mostly diffuse, then there is not much signal in the A array data, so start with the D array, selfcal, then add C array, selfcal, and so on. Each selfcal step should be phase-only first with maybe two or more iterations. At the end of each selfcal step, a phase+amplitude selfcal can be attempted, before merging in the next array configuration data. After each merge the selfcal steps can be repeated. General selfcal procedures are outlined in the [Self-Calibration topical guide](https://casaguides.nrao.edu/index.php?title=Karl_G._Jansky_VLA_Tutorials#Self-calibration_of_VLA_Data).
#
# ## Extracted Scripts for VLA Data Combination-W49A-CASA6.7.2
# [VLADataCombination-W49A-CASA6.7.2.txt](https://casaguides.nrao.edu/index.php/Media:VLADataCombination-W49A-CASA6.7.2.txt)
#
# *(Verified upstream for CASA 6.7.2)*
