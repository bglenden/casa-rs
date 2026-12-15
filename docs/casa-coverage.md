# CASA task and tool coverage

CASA 6.7.6.14 · 128 tasks including `plotms` · 39 top-level tool classes with 1,108 public methods. The tables also list the `msuvbinner` submodule and the `simutil` Python helper separately.

Use [tasks](#tasks) to check a call or [tools](#tools) to find a method. The [compatibility reference](https://bglenden.github.io/casa-rs/reference/casa-compatibility/) gives signatures, reviewed parameters and evidence. R1.1 covers headless use. MPI, HPG and interactive GUI workflows are outside this profile.

- **Implemented** covers the declared behavior of a reviewed task or a supported method. A method without a separate review uses the binding's declared scope.
- **Partial** means some inputs or modes are unsupported. Default-only parameters reject non-default values.
- **Available** means the task has a native entry point and lacks a full parameter review. A matching signature alone does not establish scientific equivalence.
- **Not implemented** includes missing entry points and explicit refusals. Disabled and deprecated methods in CASA are counted separately.

## Tasks

| Task | Status | Scope and evidence |
| --- | --- | --- |
| `accor` | Available | Entry point verified. Parameter review pending. |
| `apparentsens` | Available | Entry point verified. Parameter review pending. |
| `appendantab` | Available | Entry point verified. Parameter review pending. |
| `applycal` | Partial | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#applycal) |
| `asdmsummary` | Available | Entry point verified. Parameter review pending. |
| `bandpass` | Available | Entry point verified. Parameter review pending. |
| `blcal` | Available | Entry point verified. Parameter review pending. |
| `calstat` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#calstat) |
| `clearcal` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#clearcal) |
| `clearstat` | Not implemented | Clears lingering casacore C++ table locks in an interactive CASA session. Unnecessary in casa-rs's stateless task execution. |
| `concat` | Partial | Entry point verified. Parameter review pending. Default only on `respectname`, `timesort`. |
| `conjugatevis` | Available | Entry point verified. Parameter review pending. |
| `cvel` | Not implemented | Deprecated CASA predecessor superseded by `cvel2` (and `mstransform`), both implemented in casa-rs. |
| `cvel2` | Available | Entry point verified. Parameter review pending. |
| `deconvolve` | Partial | Entry point verified. Parameter review pending. Default only on `interactive`. |
| `defintent` | Available | Entry point verified. Parameter review pending. |
| `delmod` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#delmod) |
| `exportasdm` | Not implemented | Writes MeasurementSets back into raw ALMA/EVLA ASDM XML+BDF archives. Niche archival export outside standard reduction workflows. |
| `exportfits` | Available | Entry point verified. Parameter review pending. |
| `exportuvfits` | Not implemented | Legacy UVFITS visibility exporter. Modern interoperability workflows exchange MSv2/MSv4 directories or FITS images (`exportfits`). |
| `feather` | Available | Entry point verified. Parameter review pending. |
| `fixplanets` | Available | Entry point verified. Parameter review pending. |
| `fixvis` | Available | Entry point verified. Parameter review pending. |
| `flagcmd` | Available | Entry point verified. Parameter review pending. |
| `flagdata` | Available | Entry point verified. Parameter review pending. |
| `flagmanager` | Partial | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#flagmanager) |
| `fluxscale` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#fluxscale) |
| `fringefit` | Available | Entry point verified. Parameter review pending. |
| `ft` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#ft) |
| `gaincal` | Available | Entry point verified. Parameter review pending. |
| `gencal` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#gencal) |
| `getantposalma` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#getantposalma) |
| `getcalmodvla` | Available | Entry point verified. Parameter review pending. |
| `getephemtable` | Available | Entry point verified. Parameter review pending. |
| `getjyperkalma` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#getjyperkalma) |
| `hanningsmooth` | Available | Entry point verified. Parameter review pending. |
| `imbaseline` | Available | Entry point verified. Parameter review pending. |
| `imcollapse` | Available | Entry point verified. Parameter review pending. |
| `imcontsub` | Available | Entry point verified. Parameter review pending. |
| `imdev` | Available | Entry point verified. Parameter review pending. |
| `imfit` | Available | Entry point verified. Parameter review pending. |
| `imhead` | Available | Entry point verified. Parameter review pending. |
| `imhistory` | Available | Entry point verified. Parameter review pending. |
| `immath` | Available | Entry point verified. Parameter review pending. |
| `immoments` | Available | Entry point verified. Parameter review pending. |
| `impbcor` | Available | Entry point verified. Parameter review pending. |
| `importasap` | Not implemented | Legacy ASAP/ATNF Scantable single-dish format importer superseded by modern SDM/MSv2/MSv4 workflows. |
| `importasdm` | Partial | Entry point verified. Parameter review pending. Default only on `createmms`, `separationaxis`, `numsubms`, `corr_mode`, `srt`, `time_sampling`, `ocorr_mode`, `compression`, `lazy`, `asis`, `wvr_corrected_data`, `ignore_time`, `savecmds`, `outfile`, `overwrite`, `bdfflags`, `with_pointing_correction`, `polyephem_tabtimestep`. Eager import of selected fixed-field scans. |
| `importatca` | Not implemented | Telescope-specific importer for legacy ATCA RPFITS raw data. |
| `importfits` | Available | Entry point verified. Parameter review pending. |
| `importfitsidi` | Available | Entry point verified. Parameter review pending. |
| `importgmrt` | Not implemented | Telescope-specific importer for legacy GMRT LTA/FITS raw correlator files. |
| `importmiriad` | Not implemented | Telescope-specific importer for legacy MIRIAD visibility datasets (use `importuvfits` for standard UVFITS interchange). |
| `importnro` | Not implemented | Telescope-specific importer for Nobeyama 45m NOSTAR single-dish raw format. |
| `importuvfits` | Available | Entry point verified. Parameter review pending. |
| `importvla` | Available | Entry point verified. Parameter review pending. |
| `impv` | Available | Entry point verified. Parameter review pending. |
| `imrebin` | Available | Entry point verified. Parameter review pending. |
| `imreframe` | Available | Entry point verified. Parameter review pending. |
| `imregrid` | Available | Entry point verified. Parameter review pending. |
| `imsmooth` | Available | Entry point verified. Parameter review pending. |
| `imstat` | Available | Entry point verified. Parameter review pending. |
| `imsubimage` | Available | Entry point verified. Parameter review pending. |
| `imtrans` | Available | Entry point verified. Parameter review pending. |
| `imval` | Available | Entry point verified. Parameter review pending. |
| `initweights` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#initweights) |
| `listcal` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#listcal) |
| `listfits` | Available | Entry point verified. Parameter review pending. |
| `listhistory` | Available | Entry point verified. Parameter review pending. |
| `listobs` | Available | Entry point verified. Parameter review pending. |
| `listpartition` | Not implemented | Summarizes sub-MS partitions inside a CASA Multi-MS container. casa-rs operates natively on single MeasurementSets. |
| `listsdm` | Available | Entry point verified. Parameter review pending. |
| `listvis` | Available | Entry point verified. Parameter review pending. |
| `makemask` | Available | Entry point verified. Parameter review pending. |
| `mstransform` | Available | Entry point verified. Parameter review pending. |
| `msuvbin` | Available | Entry point verified. Parameter review pending. |
| `msuvbinflag` | Available | Entry point verified. Parameter review pending. |
| `nrobeamaverage` | Not implemented | Nobeyama 45m on-the-fly multi-beam averaging utility specific to NRO reductions. |
| `partition` | Not implemented | Creates CASA Multi-MS (MMS) directory trees for MPI cluster execution. casa-rs parallelizes natively across threads/GPU. |
| `pccor` | Available | Entry point verified. Parameter review pending. |
| `phaseshift` | Available | Entry point verified. Parameter review pending. |
| `plotants` | Available | Entry point verified. Parameter review pending. |
| `plotbandpass` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#plotbandpass) |
| `plotms` | Partial | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#plotms) Default only on `plotindex`, `extendflag`, `extcorr`, `extchannel`, `clearplots`. |
| `plotprofilemap` | Not implemented | Specialized multi-panel image profile map plotter outside headless core data-reduction workflows. |
| `plotweather` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#plotweather) |
| `polcal` | Available | Entry point verified. Parameter review pending. |
| `polfromgain` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#polfromgain) |
| `predictcomp` | Available | Entry point verified. Parameter review pending. |
| `rerefant` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#rerefant) |
| `rmfit` | Available | Entry point verified. Parameter review pending. |
| `rmtables` | Not implemented | CASA shell helper for deleting table directories while invalidating casacore's global table cache. Use standard filesystem removal (`shutil.rmtree` / `rm -rf`). |
| `sdatmcor` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#sdatmcor) |
| `sdbaseline` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#sdbaseline) |
| `sdcal` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#sdcal) |
| `sdfit` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#sdfit) |
| `sdfixscan` | Available | Entry point verified. Parameter review pending. |
| `sdgaincal` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#sdgaincal) |
| `sdintimaging` | Partial | Entry point verified. Parameter review pending. Default only on `interactive`. Conditional limits on `computepastep`, `rotatepastep`. Stokes I. Use an explicit channel count for multi-term MFS. |
| `sdpolaverage` | Available | Entry point verified. Parameter review pending. |
| `sdsidebandsplit` | Not implemented | Niche double-sideband Fourier sideband-deconvolution task for legacy DSB single-dish observations. |
| `sdsmooth` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#sdsmooth) |
| `sdtimeaverage` | Available | Entry point verified. Parameter review pending. |
| `setjy` | Available | Entry point verified. Parameter review pending. |
| `simalma` | Available | Entry point verified. Parameter review pending. |
| `simanalyze` | Partial | Entry point verified. Parameter review pending. Default only on `interactive`. |
| `simobserve` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#simobserve) |
| `slsearch` | Not implemented | Queries local CASA spectral-line Splatalogue tables. External/online line-catalog lookup is outside core reduction. |
| `smoothcal` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#smoothcal) |
| `specfit` | Available | Entry point verified. Parameter review pending. |
| `specflux` | Available | Entry point verified. Parameter review pending. |
| `specsmooth` | Available | Entry point verified. Parameter review pending. |
| `splattotable` | Not implemented | Converts exported Splatalogue ASCII dumps into casacore spectral-line tables. |
| `split` | Available | Entry point verified. Parameter review pending. |
| `spxfit` | Available | Entry point verified. Parameter review pending. |
| `statwt` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#statwt) |
| `tclean` | Partial | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#tclean) Default only on `interactive`. Conditional limits on `computepastep`, `rotatepastep`. |
| `testconcat` | Not implemented | Metadata-only Multi-MS concatenation helper for CASA's partitioned MS workflow. Use `concat` instead. |
| `tsdimaging` | Partial | Entry point verified. Parameter review pending. Default only on `field`, `scan`, `timerange`, `outframe`, `mode`, `veltype`, `specmode`, `interpolation`, `pointingcolumn`, `convertfirst`, `projection`, `stokes`, `clipminmax`. |
| `uvcontsub` | Available | Entry point verified. Parameter review pending. |
| `uvcontsub_old` | Not implemented | Deprecated CASA predecessor superseded by `uvcontsub` (implemented in casa-rs). |
| `uvmodelfit` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#uvmodelfit) |
| `uvsub` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#uvsub) |
| `virtualconcat` | Not implemented | Creates Multi-MS virtual links across sub-MS directories. Use `concat` on standard MeasurementSets. |
| `vishead` | Available | Entry point verified. Parameter review pending. |
| `visstat` | Available | Entry point verified. Parameter review pending. |
| `widebandpbcor` | Available | Entry point verified. Parameter review pending. |
| `wvrgcal` | Implemented | [Parameter review](https://bglenden.github.io/casa-rs/reference/casa-compatibility/#wvrgcal) |

## Tools

Select a class to see every public method grouped by status. Counts exclude Python internals, constructors and casa-rs extensions.

| Class | Total | Implemented | Partial | Not implemented | Disabled in CASA | Deprecated in CASA |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [agentflagger](#agentflagger) | 19 | 19 | 0 | 0 | 0 | 0 |
| [atcafiller](#atcafiller) | 4 | 0 | 0 | 4 | 0 | 0 |
| [atmosphere](#atmosphere) | 69 | 69 | 0 | 0 | 0 | 0 |
| [calanalysis](#calanalysis) | 25 | 25 | 0 | 0 | 0 | 0 |
| [calibrater](#calibrater) | 37 | 27 | 10 | 0 | 0 | 0 |
| [componentlist](#componentlist) | 61 | 61 | 0 | 0 | 0 | 0 |
| [coordsys](#coordsys) | 69 | 69 | 0 | 0 | 0 | 0 |
| [functional](#functional) | 7 | 0 | 0 | 7 | 0 | 0 |
| [image](#image) | 103 | 103 | 0 | 0 | 0 | 0 |
| [imagemetadata](#imagemetadata) | 8 | 8 | 0 | 0 | 0 | 0 |
| [imagepol](#imagepol) | 34 | 34 | 0 | 0 | 0 | 0 |
| [imager](#imager) | 59 | 10 | 4 | 45 | 0 | 0 |
| [iterbotsink](#iterbotsink) | 12 | 11 | 1 | 0 | 0 | 0 |
| [linearmosaic](#linearmosaic) | 5 | 5 | 0 | 0 | 0 | 0 |
| [logsink](#logsink) | 23 | 0 | 0 | 23 | 0 | 0 |
| [measures](#measures) | 48 | 48 | 0 | 0 | 0 | 0 |
| [miriadfiller](#miriadfiller) | 1 | 0 | 0 | 1 | 0 | 0 |
| [ms](#ms) | 77 | 77 | 0 | 0 | 0 | 0 |
| [msmetadata](#msmetadata) | 103 | 103 | 0 | 0 | 0 | 0 |
| [mstransformer](#mstransformer) | 5 | 5 | 0 | 0 | 0 | 0 |
| [msuvbinner](#msuvbinner) | 3 | 2 | 1 | 0 | 0 | 0 |
| [quanta](#quanta) | 57 | 57 | 0 | 0 | 0 | 0 |
| [regionmanager](#regionmanager) | 23 | 23 | 0 | 0 | 0 | 0 |
| [sakura](#sakura) | 2 | 0 | 0 | 2 | 0 | 0 |
| [sdm](#sdm) | 3 | 0 | 0 | 3 | 0 | 0 |
| [sidebandseparator](#sidebandseparator) | 9 | 0 | 0 | 9 | 0 | 0 |
| [simulator](#simulator) | 33 | 23 | 6 | 0 | 3 | 1 |
| [simutil](#simutil) | 57 | 54 | 1 | 2 | 0 | 0 |
| [singledishms](#singledishms) | 15 | 15 | 0 | 0 | 0 | 0 |
| [spectralline](#spectralline) | 10 | 0 | 0 | 10 | 0 | 0 |
| [synthesisdeconvolver](#synthesisdeconvolver) | 10 | 1 | 8 | 1 | 0 | 0 |
| [synthesisimager](#synthesisimager) | 31 | 2 | 16 | 13 | 0 | 0 |
| [synthesisimstore](#synthesisimstore) | 1 | 1 | 0 | 0 | 0 | 0 |
| [synthesismaskhandler](#synthesismaskhandler) | 2 | 2 | 0 | 0 | 0 | 0 |
| [synthesisnormalizer](#synthesisnormalizer) | 17 | 4 | 13 | 0 | 0 | 0 |
| [synthesisutils](#synthesisutils) | 16 | 2 | 14 | 0 | 0 | 0 |
| [table](#table) | 83 | 83 | 0 | 0 | 0 | 0 |
| [tablerow](#tablerow) | 4 | 4 | 0 | 0 | 0 | 0 |
| [vlafiller](#vlafiller) | 1 | 0 | 0 | 1 | 0 | 0 |
| [vpmanager](#vpmanager) | 21 | 21 | 0 | 0 | 0 | 0 |
| [wvr](#wvr) | 1 | 1 | 0 | 0 | 0 | 0 |

## Methods

### agentflagger

| Status | Methods |
| --- | --- |
| Implemented | `deleteflagversion`, `done`, `getflagversionlist`, `init`, `open`, `parseagentparameters`, `parseantintparameters`, `parseclipparameters`, `parseelevationparameters`, `parseextendparameters` |
| Implemented | `parsemanualparameters`, `parsequackparameters`, `parsesummaryparameters`, `parsetfcropparameters`, `printflagselection`, `restoreflagversion`, `run`, `saveflagversion`, `selectdata` |

### atcafiller

Low-level C++ filler backend for legacy ATCA RPFITS data (paired with `importatca`).

| Status | Methods |
| --- | --- |
| Not implemented | `fill`, `opacities`, `open`, `select` |

### atmosphere

| Status | Methods |
| --- | --- |
| Implemented | `addSpectralWindow`, `close`, `done`, `getAbsCOLines`, `getAbsDryCont`, `getAbsH2OCont`, `getAbsH2OLines`, `getAbsN2OLines`, `getAbsO2Lines`, `getAbsO3Lines` |
| Implemented | `getAbsTotalDry`, `getAbsTotalWet`, `getAirMass`, `getAtmVersion`, `getAverageTebbSky`, `getAverageTrjSky`, `getBandwidth`, `getBasicAtmParms`, `getCOLinesOpacity`, `getCOLinesPathLength` |
| Implemented | `getChanFreq`, `getChanNum`, `getChanSep`, `getDispersivePathLength`, `getDispersivePhaseDelay`, `getDispersiveWetPathLength`, `getDispersiveWetPhaseDelay`, `getDryContOpacity`, `getDryOpacity`, `getDryOpacitySpec` |
| Implemented | `getGroundWH2O`, `getH2OContOpacity`, `getH2OLinesOpacity`, `getMaxFreq`, `getMinFreq`, `getN2OLinesOpacity`, `getN2OLinesPathLength`, `getNonDispersiveDryPathLength`, `getNonDispersiveDryPhaseDelay`, `getNonDispersivePathLength` |
| Implemented | `getNonDispersivePhaseDelay`, `getNonDispersiveWetPathLength`, `getNonDispersiveWetPhaseDelay`, `getNumChan`, `getNumLayers`, `getNumSpectralWindows`, `getO2LinesOpacity`, `getO2LinesPathLength`, `getO3LinesOpacity`, `getO3LinesPathLength` |
| Implemented | `getProfile`, `getRefChan`, `getRefFreq`, `getSkyBackgroundTemperature`, `getSpectralWindow`, `getTebbSky`, `getTebbSkySpec`, `getTrjSky`, `getTrjSkySpec`, `getUserWH2O` |
| Implemented | `getWetOpacity`, `getWetOpacitySpec`, `initAtmProfile`, `initSpectralWindow`, `listAtmosphereTypes`, `setAirMass`, `setSkyBackgroundTemperature`, `setUserWH2O`, `updateAtmProfile` |

### calanalysis

| Status | Methods |
| --- | --- |
| Implemented | `antenna`, `antenna1`, `antenna2`, `calname`, `close`, `feed`, `field`, `fit`, `freq`, `get` |
| Implemented | `msname`, `numantenna`, `numantenna1`, `numantenna2`, `numchannel`, `numfeed`, `numfield`, `numspw`, `numtime`, `open` |
| Implemented | `partype`, `polbasis`, `spw`, `time`, `viscal` |

### calibrater

| Status | Methods |
| --- | --- |
| Implemented | `accumulate`, `close`, `createcaltable`, `delmod`, `done`, `fluxscale`, `initcalset`, `initweights`, `linpolcor`, `listcal` |
| Implemented | `modelfit`, `open`, `parsecallibfile`, `plotcal`, `rerefant`, `reset`, `selectvis`, `setcorrdepflags`, `setptmodel`, `setsolvebandpoly` |
| Implemented | `setsolvegainspline`, `setvi`, `smooth`, `specifycal`, `state`, `updatecaltable`, `validatecallib` |
| Partial | `activityrec`, `correct`, `corrupt`, `posangcal`, `returndict`, `setapply`, `setcallib`, `setmodel`, `setsolve`, `solve` |

### componentlist

| Status | Methods |
| --- | --- |
| Implemented | `add`, `addcomponent`, `asciitocomponentlist`, `close`, `concatenate`, `convertfluxpol`, `convertfluxunit`, `convertfrequnit`, `convertrefdir`, `convertshape` |
| Implemented | `deselect`, `done`, `edit`, `fromrecord`, `getcomponent`, `getfluxerror`, `getfluxpol`, `getfluxunit`, `getfluxvalue`, `getfreq` |
| Implemented | `getfreqframe`, `getfrequnit`, `getfreqvalue`, `getkeyword`, `getlabel`, `getrefdir`, `getrefdirdec`, `getrefdirframe`, `getrefdirra`, `getshape` |
| Implemented | `getspectrum`, `haskeyword`, `indices`, `iscomponentlist`, `isphysical`, `length`, `open`, `purge`, `putkeyword`, `recover` |
| Implemented | `remove`, `rename`, `replace`, `sample`, `select`, `selected`, `setflux`, `setfreq`, `setfreqframe`, `setlabel` |
| Implemented | `setrefdir`, `setrefdirframe`, `setshape`, `setspectrum`, `setstokesspectrum`, `shapetype`, `simulate`, `sort`, `spectrumtype`, `summarize` |
| Implemented | `torecord` |

### coordsys

| Status | Methods |
| --- | --- |
| Implemented | `addcoordinate`, `axesmap`, `axiscoordinatetypes`, `conversiontype`, `convert`, `convertdirection`, `convertmany`, `coordinatetype`, `copy`, `done` |
| Implemented | `epoch`, `findaxis`, `findaxisbyname`, `findcoordinate`, `frequencytofrequency`, `frequencytovelocity`, `fromrecord`, `getconversiontype`, `increment`, `lineartransform` |
| Implemented | `names`, `naxes`, `ncoordinates`, `newcoordsys`, `observer`, `parentname`, `projection`, `referencecode`, `referencepixel`, `referencevalue` |
| Implemented | `reorder`, `replace`, `restfrequency`, `setconversiontype`, `setdirection`, `setepoch`, `setincrement`, `setlineartransform`, `setnames`, `setobserver` |
| Implemented | `setparentname`, `setprojection`, `setreferencecode`, `setreferencelocation`, `setreferencepixel`, `setreferencevalue`, `setrestfrequency`, `setspectral`, `setstokes`, `settabular` |
| Implemented | `settelescope`, `setunits`, `stokes`, `subimage`, `summary`, `telescope`, `toabs`, `toabsmany`, `topixel`, `topixelmany` |
| Implemented | `torecord`, `torel`, `torelmany`, `toworld`, `toworldmany`, `transpose`, `type`, `units`, `velocitytofrequency` |

### functional

Legacy C++ analytic 1D/2D function-evaluation wrapper. Standard Python workflows use NumPy/SciPy directly.

| Status | Methods |
| --- | --- |
| Not implemented | `done`, `f`, `gaussian1d`, `gaussian2d`, `ndim`, `polynomial`, `powerlogpoly` |

### image

| Status | Methods |
| --- | --- |
| Implemented | `adddegaxes`, `addnoise`, `beamarea`, `beamforconvolvedsize`, `boundingbox`, `boxcar`, `brightnessunit`, `calc`, `calcmask`, `close` |
| Implemented | `collapse`, `commonbeam`, `continuumsub`, `convertflux`, `convolve`, `convolve2d`, `coordmeasures`, `coordsys`, `crop`, `decimate` |
| Implemented | `decompose`, `deconvolvecomponentlist`, `deconvolvefrombeam`, `deviation`, `dohistory`, `done`, `fft`, `findsources`, `fitcomponents`, `fitprofile` |
| Implemented | `fitsheader`, `fromarray`, `fromcomplist`, `fromfits`, `fromimage`, `fromrecord`, `fromshape`, `getchunk`, `getprofile`, `getregion` |
| Implemented | `getslice`, `hanning`, `haslock`, `histograms`, `history`, `imagecalc`, `imageconcat`, `insert`, `isconform`, `isopen` |
| Implemented | `ispersistent`, `lock`, `makearray`, `makecomplex`, `maketestimage`, `maskhandler`, `maxfit`, `miscinfo`, `modify`, `moments` |
| Implemented | `name`, `newimage`, `newimagefromarray`, `newimagefromfile`, `newimagefromfits`, `newimagefromimage`, `newimagefromshape`, `open`, `pad`, `pbcor` |
| Implemented | `pixeltype`, `pixelvalue`, `putchunk`, `putregion`, `pv`, `rebin`, `regrid`, `remove`, `removefile`, `rename` |
| Implemented | `replacemaskedpixels`, `restoringbeam`, `rotate`, `rotatebeam`, `sepconvolve`, `set`, `setbrightnessunit`, `setcoordsys`, `sethistory`, `setmiscinfo` |
| Implemented | `setrestoringbeam`, `shape`, `statistics`, `subimage`, `summary`, `tofits`, `topixel`, `torecord`, `toworld`, `transpose` |
| Implemented | `twopointcorrelation`, `type`, `unlock` |

### imagemetadata

| Status | Methods |
| --- | --- |
| Implemented | `add`, `close`, `done`, `get`, `list`, `open`, `remove`, `set` |

### imagepol

| Status | Methods |
| --- | --- |
| Implemented | `close`, `complexfraclinpol`, `complexlinpol`, `depolratio`, `done`, `fourierrotationmeasure`, `fraclinpol`, `fractotpol`, `imagepoltestimage`, `linpolint` |
| Implemented | `linpolposang`, `makecomplex`, `open`, `pol`, `rotationmeasure`, `sigma`, `sigmadepolratio`, `sigmafraclinpol`, `sigmafractotpol`, `sigmalinpolint` |
| Implemented | `sigmalinpolposang`, `sigmastokes`, `sigmastokesi`, `sigmastokesq`, `sigmastokesu`, `sigmastokesv`, `sigmatotpolint`, `stokes`, `stokesi`, `stokesq` |
| Implemented | `stokesu`, `stokesv`, `summary`, `totpolint` |

### imager

Legacy imager. See also [synthesisimager](#synthesisimager).

| Status | Methods |
| --- | --- |
| Implemented | `close`, `done`, `ft`, `open`, `predictcomp`, `selectvis`, `setjy`, `settaylorterms`, `ssoflux`, `uvrange` |
| Partial | `defineimage`, `setoptions`, `setsdoptions`, `setvp` |
| Not implemented | `advise`, `advisechansel`, `apparentsens`, `approximatepsf`, `boxmask`, `calcuvw`, `clean`, `clipimage`, `clipvis`, `drawmask` |
| Not implemented | `exprmask`, `feather`, `filter`, `fitpsf`, `fixvis`, `getweightgrid`, `linearmosaic`, `make`, `makeimage`, `makemodelfromsd` |
| Not implemented | `mapextent`, `mask`, `mem`, `nnls`, `pb`, `plotsummary`, `plotuv`, `plotvis`, `plotweights`, `pointingsampling` |
| Not implemented | `regionmask`, `regiontoimagemask`, `residual`, `restore`, `sensitivity`, `setbeam`, `setmfcontrol`, `setscales`, `setsmallscalebias`, `setweightgrid` |
| Not implemented | `smooth`, `stop`, `summary`, `updateresidual`, `weight` |

### iterbotsink

Headless iteration control. Pause is limited to the idle state.

| Status | Methods |
| --- | --- |
| Implemented | `changestopflag`, `cleanComplete`, `done`, `endmajorcycle`, `getiterationdetails`, `getiterationsummary`, `getminorcyclecontrols`, `mergeexecrecord`, `mergeinitrecord`, `resetminorcycleinfo` |
| Implemented | `setupiteration` |
| Partial | `pauseforinteraction` |

### linearmosaic

| Status | Methods |
| --- | --- |
| Implemented | `defineoutputimage`, `makemosaic`, `saultweightimage`, `setlinmostype`, `setoutputimage` |

### logsink

CASA C++ logging daemon wrapper. casa-rs uses standard Rust/Python diagnostics.

| Status | Methods |
| --- | --- |
| Not implemented | `clearFilterMsgList`, `filter`, `filterMsg`, `getMemoryTotal`, `getNumCPUs`, `getOrigin`, `id`, `localId`, `logfile`, `ompGetNumThreads` |
| Not implemented | `ompNumThreadsTest`, `ompSetNumThreads`, `origin`, `post`, `postLocally`, `processorOrigin`, `setMemoryFraction`, `setMemoryTotal`, `setNumCPUs`, `setglobal` |
| Not implemented | `setlogfile`, `showconsole`, `version` |

### measures

| Status | Methods |
| --- | --- |
| Implemented | `addxvalue`, `asbaseline`, `baseline`, `cometangdiam`, `cometdist`, `cometname`, `comettopo`, `comettype`, `direction`, `dirshow` |
| Implemented | `doframe`, `done`, `doppler`, `earthmagnetic`, `epoch`, `expand`, `framecomet`, `framenow`, `frequency`, `getoffset` |
| Implemented | `getref`, `gettype`, `getvalue`, `ismeasure`, `linelist`, `listcodes`, `measure`, `observatory`, `obslist`, `posangle` |
| Implemented | `position`, `radialvelocity`, `rise`, `riseset`, `separation`, `shift`, `show`, `showframe`, `source`, `sourcelist` |
| Implemented | `spectralline`, `todoppler`, `tofrequency`, `toradialvelocity`, `torestfrequency`, `touvw`, `type`, `uvw` |

### miriadfiller

Low-level C++ filler backend for legacy MIRIAD visibility datasets (paired with `importmiriad`).

| Status | Methods |
| --- | --- |
| Not implemented | `fill` |

### ms

| Status | Methods |
| --- | --- |
| Implemented | `addephemeris`, `asdmref`, `close`, `concatenate`, `continuumsub`, `continuumsubold`, `contsub`, `createmultims`, `cvel`, `cvelfreqs` |
| Implemented | `done`, `fromfits`, `fromfitsidi`, `getdata`, `getdataold`, `getfielddirmeas`, `getreferencedtables`, `getscansummary`, `getspectralwindowinfo`, `hanningsmooth` |
| Implemented | `ismultims`, `iswritable`, `iterend`, `iterendold`, `iterinit`, `iterinitold`, `iternext`, `iternextold`, `iterorigin`, `iteroriginold` |
| Implemented | `lister`, `listfits`, `listhistory`, `metadata`, `msselect`, `msselectedindices`, `msseltoindex`, `name`, `ngetdata`, `niterend` |
| Implemented | `niterinit`, `niternext`, `niterorigin`, `nrow`, `nrowold`, `oldstatwt`, `open`, `partition`, `putdata`, `putdataold` |
| Implemented | `range`, `rangeold`, `regridspw`, `reset`, `select`, `selectchannel`, `selectchannelold`, `selectinit`, `selectinitold`, `selectold` |
| Implemented | `selectpolarization`, `selectpolarizationold`, `selecttaql`, `selecttaqlold`, `sort`, `split`, `statistics`, `statisticsold`, `statwt`, `summary` |
| Implemented | `testconcatenate`, `timesort`, `tofits`, `uvsub`, `virtconcatenate`, `writehistory`, `writehistory_batch` |

### msmetadata

| Status | Methods |
| --- | --- |
| Implemented | `almaspws`, `antennadiameter`, `antennaids`, `antennanames`, `antennaoffset`, `antennaposition`, `antennasforscan`, `antennastations`, `bandwidths`, `baseband` |
| Implemented | `baselines`, `chanavgspws`, `chaneffbws`, `chanfreqs`, `chanres`, `chanwidths`, `close`, `corrbit`, `corrprodsforpol`, `corrtypesforpol` |
| Implemented | `datadescids`, `done`, `effexposuretime`, `exposuretime`, `fdmspws`, `fieldnames`, `fieldsforintent`, `fieldsforname`, `fieldsforscan`, `fieldsforscans` |
| Implemented | `fieldsforsource`, `fieldsforsources`, `fieldsforspw`, `fieldsfortimes`, `intents`, `intentsforfield`, `intentsforscan`, `intentsforspw`, `meanfreq`, `name` |
| Implemented | `namesforfields`, `namesforspws`, `nantennas`, `narrays`, `nbaselines`, `nchan`, `ncorrforpol`, `nfields`, `nobservations`, `nrows` |
| Implemented | `nscans`, `nsources`, `nspw`, `nstates`, `observatorynames`, `observatoryposition`, `observers`, `open`, `phasecenter`, `pointingdirection` |
| Implemented | `polidfordatadesc`, `projects`, `propermotions`, `refdir`, `reffreq`, `restfreqs`, `rxbands`, `scannumbers`, `scansforfield`, `scansforfields` |
| Implemented | `scansforintent`, `scansforspw`, `scansforspws`, `scansforstate`, `scansfortimes`, `schedule`, `sideband`, `sourcedirs`, `sourceidforfield`, `sourceidsfromsourcetable` |
| Implemented | `sourcenames`, `sourcetimes`, `spwfordatadesc`, `spwsforbaseband`, `spwsforfield`, `spwsforfields`, `spwsforintent`, `spwsfornames`, `spwsforscan`, `spwsforscans` |
| Implemented | `statesforscan`, `statesforscans`, `subwindows`, `summary`, `tdmspws`, `timerangeforobs`, `timesforfield`, `timesforintent`, `timesforscan`, `timesforscans` |
| Implemented | `timesforspws`, `transitions`, `wvrspws` |

### mstransformer

| Status | Methods |
| --- | --- |
| Implemented | `config`, `done`, `mergespwtables`, `open`, `run` |

### msuvbinner

Import from `casars.tools.msuvbinner`. Selection excludes baseline, scan and UV range.

| Status | Methods |
| --- | --- |
| Implemented | `filloutputms`, `setoutputms` |
| Partial | `selectdata` |

### quanta

| Status | Methods |
| --- | --- |
| Implemented | `abs`, `acos`, `add`, `angle`, `asin`, `atan`, `atan2`, `canon`, `canonical`, `ceil` |
| Implemented | `check`, `checkfreq`, `compare`, `constants`, `convert`, `convertdop`, `convertfreq`, `cos`, `define`, `div` |
| Implemented | `done`, `eq`, `exp`, `fits`, `floor`, `formxxx`, `ge`, `getformat`, `getunit`, `getvalue` |
| Implemented | `gt`, `isangle`, `isquantity`, `le`, `log`, `log10`, `lt`, `map`, `maprec`, `mul` |
| Implemented | `ne`, `neg`, `norm`, `pow`, `quantity`, `setformat`, `sin`, `splitdate`, `sqrt`, `sub` |
| Implemented | `tan`, `time`, `toangle`, `tos`, `totime`, `type`, `unit` |

### regionmanager

| Status | Methods |
| --- | --- |
| Implemented | `absreltype`, `box`, `complement`, `concatenation`, `deletefromtable`, `difference`, `done`, `frombcs`, `fromfiletorecord`, `fromrecordtotable` |
| Implemented | `fromtabletorecord`, `fromtext`, `fromtextfile`, `intersection`, `ispixelregion`, `isworldregion`, `makeunion`, `namesintable`, `selectedchannels`, `setcoordinates` |
| Implemented | `tofile`, `wbox`, `wpolygon` |

### sakura

CASA-internal single-dish SIMD C++ helper binding. `casa-rs` implements single-dish array kernels natively in Rust.

| Status | Methods |
| --- | --- |
| Not implemented | `cleanup_sakura`, `initialize_sakura` |

### sdm

Low-level CASA SDM/BDF C++ binding. High-level native tasks `importasdm`, `asdmsummary`, and `listsdm` implement ASDM access in Rust.

| Status | Methods |
| --- | --- |
| Not implemented | `fromms`, `summarystr`, `toms` |

### sidebandseparator

Low-level C++ backend for `sdsidebandsplit` double-sideband deconvolution.

| Status | Methods |
| --- | --- |
| Not implemented | `close`, `done`, `open`, `separate`, `set_imageband_frequency`, `setboth`, `setlimit`, `setshift`, `setsolveother` |

### simulator

| Status | Methods |
| --- | --- |
| Implemented | `close`, `done`, `name`, `observe`, `observemany`, `open`, `reset`, `setapply`, `setauto`, `setconfig` |
| Implemented | `setfeed`, `setfield`, `setgain`, `setleakage`, `setlimits`, `setmosaicfield`, `setnoise`, `setseed`, `setspwindow`, `settimes` |
| Implemented | `settrop`, `summary`, `type` |
| Partial | `corrupt`, `openfromms`, `predict`, `setdata`, `setoptions`, `setvp` |
| Disabled in CASA | `setbandpass`, `setpa`, `setpointingerror` |
| Deprecated in CASA | `oldsetnoise` |

### simutil

| Status | Methods |
| --- | --- |
| Implemented | `applyRotate`, `approxBeam`, `average_direction`, `bandname`, `baselineLengths`, `calc_pointings2`, `cellsize`, `closereport`, `dir_m2s`, `dir_s2m` |
| Implemented | `direction_splitter`, `endfig`, `ephemeris`, `flatimage`, `getBaseTriangularTiling`, `getShiftTriangularTiling`, `getTrianglePoints`, `getTriangularTiling`, `getdatum`, `is4d` |
| Implemented | `isEven`, `isdirection`, `ismstp`, `isquantity`, `isreport`, `itrf2loc`, `itrf2locname`, `locxyz2itrf`, `long2xyz`, `median_direction` |
| Implemented | `modifymodel`, `msg`, `needsFiller`, `newfig`, `nextfig`, `noisetemp`, `openreport`, `plotants`, `polsettings`, `read_pointings` |
| Implemented | `readantenna`, `sensitivity`, `setcfg`, `sfBeam1d`, `spectral`, `statim`, `tconpc`, `tmgeod`, `utm2long`, `utm2xyz` |
| Implemented | `wrapang`, `write_pointings`, `xyz2long`, `xyz2long_old` |
| Partial | `convimage` |
| Not implemented | `imclean`, `imtclean` |

### singledishms

| Status | Methods |
| --- | --- |
| Implemented | `apply_baseline_table`, `atmcor`, `close`, `done`, `fit_line`, `importasap`, `importnro`, `name`, `open`, `set_selection` |
| Implemented | `smooth`, `subtract_baseline`, `subtract_baseline_cspline`, `subtract_baseline_sinusoid`, `subtract_baseline_variable` |

### spectralline

Low-level C++ backend for local Splatalogue spectral-line table queries (paired with `slsearch` / `splattotable`).

| Status | Methods |
| --- | --- |
| Not implemented | `chemnames`, `close`, `done`, `list`, `nrows`, `open`, `search`, `species`, `splattotable`, `torecord` |

### synthesisdeconvolver

Högbom, Clark and two-term point-scale MT-MFS. No interactive viewer.

| Status | Methods |
| --- | --- |
| Implemented | `done` |
| Partial | `checkrestoringbeam`, `estimatememory`, `executeminorcycle`, `initminorcycle`, `pbcor`, `restore`, `setupdeconvolution`, `setupmask` |
| Not implemented | `interactivegui` |

### synthesisimager

Single field, standard Stokes I grid, natural, uniform or Briggs weighting. Use `selectdata` and `defineimage` records. Continuum density exchange uses one untapered grid. See [setup and estimates](https://github.com/bglenden/casa-rs/issues/2791), [standalone imaging](https://github.com/bglenden/casa-rs/issues/2792) and [convolution functions](https://github.com/bglenden/casa-rs/issues/2793).

| Status | Methods |
| --- | --- |
| Implemented | `done`, `hpg_enabled` |
| Partial | `apparentsens`, `defineimage`, `executemajorcycle`, `getImageName`, `getcsys`, `getimstore`, `getweightdensity`, `makepb`, `makepsf`, `normalizerinfo` |
| Partial | `predictmodel`, `selectdata`, `setweightdensity`, `setweighting`, `unlockimages`, `updatenchan` |
| Not implemented | `drygridding`, `estimatememory`, `fillcfcache`, `inithpg`, `initmpi`, `makeimage`, `makesdimage`, `makesdpsf`, `releasempi`, `reloadcfcache` |
| Not implemented | `setdata`, `setimage`, `tuneselectdata` |

### synthesisimstore

| Status | Methods |
| --- | --- |
| Implemented | `done` |

### synthesismaskhandler

| Status | Methods |
| --- | --- |
| Implemented | `done`, `pruneregions` |

### synthesisnormalizer

Single-term continuum and one untapered density map. See [facets, multiple Taylor terms and density maps](https://github.com/bglenden/casa-rs/issues/2794).

| Status | Methods |
| --- | --- |
| Implemented | `done`, `getimstore`, `setimstore`, `unlockimages` |
| Partial | `dividemodelbyweight`, `dividepsfbyweight`, `divideresidualbyweight`, `divideweightbysumwt`, `gatherpsfweight`, `gatherresidual`, `gatherweightdensity`, `makepsfbeamset`, `multiplymodelbyweight`, `normalizeprimarybeam` |
| Partial | `scattermodel`, `scatterweightdensity`, `setupnormalizer` |

### synthesisutils

| Status | Methods |
| --- | --- |
| Implemented | `done`, `getOptimumSize` |
| Partial | `advisechansel`, `apply_freq_dep_pb`, `checkgridparams`, `checkimageparams`, `checkselectionparams`, `contdatapartition`, `cube_to_taylor_sum`, `cubedataimagepartition`, `cubedatapartition`, `cubeimagepartition` |
| Partial | `fitPsfBeam`, `remove_freq_dep_pb`, `taylor_coeffs_to_cube`, `updateimpars` |

### table

| Status | Methods |
| --- | --- |
| Implemented | `addcols`, `addreadmeline`, `addrows`, `browse`, `calc`, `clearlocks`, `close`, `colarraytype`, `coldatatype`, `colfieldnames` |
| Implemented | `colkeywordnames`, `colnames`, `copy`, `copyrows`, `create`, `createmultitable`, `datachanged`, `done`, `endianformat`, `fieldnames` |
| Implemented | `flush`, `fromASDM`, `fromascii`, `fromfits`, `getcell`, `getcellslice`, `getcol`, `getcoldesc`, `getcoliter`, `getcolkeyword` |
| Implemented | `getcolkeywords`, `getcolshapestring`, `getcolslice`, `getdesc`, `getdminfo`, `getkeyword`, `getkeywords`, `getvarcol`, `haslock`, `info` |
| Implemented | `iscelldefined`, `ismultiused`, `isopened`, `isscalarcol`, `isvarcol`, `iswritable`, `keywordnames`, `listlocks`, `lock`, `lockoptions` |
| Implemented | `name`, `ncols`, `nrows`, `ok`, `open`, `putcell`, `putcellslice`, `putcol`, `putcolkeyword`, `putcolkeywords` |
| Implemented | `putcolslice`, `putinfo`, `putkeyword`, `putkeywords`, `putvarcol`, `query`, `removecolkeyword`, `removecols`, `removekeyword`, `removerows` |
| Implemented | `renamecol`, `resync`, `row`, `rownumbers`, `selectrows`, `setmaxcachesize`, `showcache`, `statistics`, `summary`, `taql` |
| Implemented | `testincrstman`, `toasciifmt`, `unlock` |

### tablerow

| Status | Methods |
| --- | --- |
| Implemented | `done`, `get`, `iswritable`, `put` |

### vlafiller

Low-level C++ filler for historical VLA export tapes. High-level native task `importvla` is implemented directly in Rust.

| Status | Methods |
| --- | --- |
| Not implemented | `fill` |

### vpmanager

| Status | Methods |
| --- | --- |
| Implemented | `createantresp`, `getanttypes`, `getrespimagename`, `getuserdefault`, `getvp`, `getvps`, `loadfromtable`, `numvps`, `reset`, `saveastable` |
| Implemented | `setcannedpb`, `setpbairy`, `setpbantresptable`, `setpbcospoly`, `setpbgauss`, `setpbimage`, `setpbinvpoly`, `setpbnumeric`, `setpbpoly`, `setuserdefault` |
| Implemented | `summarizevps` |

### wvr

| Status | Methods |
| --- | --- |
| Implemented | `gcal` |

<!-- Generated with the built package by python scripts/generate-casa-coverage.py --write -->
