"""Generated CASA-named wrappers for every catalog task.

Do not edit by hand; run ``scripts/generate-python-parameter-wrappers.py``.
"""

from __future__ import annotations

from collections.abc import Mapping
from os import PathLike
from typing import Any, Literal, TypeAlias

from numpy import floating
from numpy.typing import NDArray

from ..parameters import ParameterData
from ._runner import TaskCompletion, _call_casa, _run

StrPath: TypeAlias = str | PathLike[str]
_UNSET = object()


class _ImplicitStringDefault(str):
    """A default that keeps the signature text and distinguishes explicit strings."""


def _explicit(values: Mapping[str, object], names: tuple[str, ...]) -> dict[str, ParameterData]:
    return {name: values[name] for name in names if values[name] is not _UNSET}  # type: ignore[misc]


def msexplore(
    *,
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] | object = _UNSET,
    format: Literal['json', 'text'] | object = _UNSET,
    output: StrPath | object = _UNSET,
    overwrite: bool | object = _UNSET,
    selectdata: bool | object = _UNSET,
    field: str | object = _UNSET,
    spw: str | object = _UNSET,
    timerange: str | object = _UNSET,
    uvrange: str | object = _UNSET,
    antenna: str | object = _UNSET,
    scan: str | object = _UNSET,
    correlation: str | object = _UNSET,
    observation: str | object = _UNSET,
    array: str | object = _UNSET,
    intent: str | object = _UNSET,
    feed: str | object = _UNSET,
    msselect: str | object = _UNSET,
    page_spec: StrPath | object = _UNSET,
    preset: Literal['amplitude_phase_vs_time_stacked', 'amplitude_vs_channel', 'amplitude_vs_frequency', 'amplitude_vs_time', 'amplitude_vs_uv_distance', 'amplitude_vs_velocity', 'antenna_layout', 'azimuth_vs_elevation', 'azimuth_vs_time', 'elevation_vs_time', 'flag_vs_time', 'flagrow_vs_time', 'hour_angle_vs_time', 'none', 'parallactic_angle_vs_time', 'phase_vs_channel', 'phase_vs_frequency', 'phase_vs_time', 'phase_vs_velocity', 'real_vs_imaginary', 'scan_timeline', 'sigma_spectrum_vs_time', 'sigma_vs_time', 'spectral_window_coverage', 'uv_coverage', 'weight_spectrum_vs_time', 'weight_vs_time'] | object = _UNSET,
    x_axis: str | object = _UNSET,
    y_axis: str | object = _UNSET,
    y_axis2: str | object = _UNSET,
    datacolumn: str | object = _UNSET,
    color_by: Literal['baseline', 'correlation', 'field', 'none', 'scan', 'spw'] | object = _UNSET,
    avgchannel: int | Literal['none'] | object = _UNSET,
    avgtime: float | Literal['none'] | object = _UNSET,
    avgscan: bool | object = _UNSET,
    avgfield: bool | object = _UNSET,
    avgbaseline: bool | object = _UNSET,
    avgantenna: bool | object = _UNSET,
    avgspw: bool | object = _UNSET,
    scalar: bool | object = _UNSET,
    freqframe: Literal['BARY', 'CMB', 'GALACTO', 'GEO', 'LGROUP', 'LSRD', 'LSRK', 'TOPO', 'none'] | object = _UNSET,
    restfreq: str | object = _UNSET,
    veldef: Literal['OPTICAL', 'RADIO', 'TRUE'] | object = _UNSET,
    iteraxis: Literal['correlation', 'field', 'none', 'scan', 'spw'] | object = _UNSET,
    gridrows: int | object = _UNSET,
    gridcols: int | object = _UNSET,
    xselfscale: bool | object = _UNSET,
    yselfscale: bool | object = _UNSET,
    xsharedaxis: bool | object = _UNSET,
    ysharedaxis: bool | object = _UNSET,
    title: str | object = _UNSET,
    xlabel: str | object = _UNSET,
    ylabel: str | object = _UNSET,
    symbol_size: float | Literal['none'] | object = _UNSET,
    showlegend: bool | object = _UNSET,
    legendposition: Literal['exteriorBottom', 'exteriorLeft', 'exteriorRight', 'exteriorTop', 'lowerLeft', 'lowerRight', 'upperLeft', 'upperRight'] | object = _UNSET,
    showmajorgrid: bool | object = _UNSET,
    showminorgrid: bool | object = _UNSET,
    headeritems: str | object = _UNSET,
    max_points: int | object = _UNSET,
    plot_output: StrPath | object = _UNSET,
    plot_format: Literal['txt'] | object = _UNSET,
    flag_action: Literal['flag', 'none', 'unflag'] | object = _UNSET,
    flag_xmin: float | Literal['none'] | object = _UNSET,
    flag_xmax: float | Literal['none'] | object = _UNSET,
    flag_ymin: float | Literal['none'] | object = _UNSET,
    flag_ymax: float | Literal['none'] | object = _UNSET,
    flag_plotindex: int | Literal['none'] | object = _UNSET,
    flag_panel: str | object = _UNSET,
    flag_extcorr: bool | object = _UNSET,
    flag_extchannel: bool | object = _UNSET,
    flag_selected: bool | object = _UNSET,
    flag_apply: bool | object = _UNSET,
    flag_output: StrPath | object = _UNSET,
) -> TaskCompletion:
    """explore and export common MeasurementSet plotms-style plots

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        format: Execution report format
            Example value: text
        output: Optional destination for a MeasurementSet summary report.
        overwrite: Replace an existing output file
            Example value: false
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        field: CASA field selector.
            Example value: 0
        spw: Comma-separated SPECTRAL_WINDOW_ID integers
            Example value: 0,2
        timerange: Inclusive TIME range in MJD seconds
            Example value: 5184000000~5184003600
        uvrange: UV range selector.
        antenna: Comma-separated antenna ids matched against ANTENNA1/ANTENNA2
        scan: Comma-separated scan numbers
        correlation: Correlation selector.
        observation: Comma-separated OBSERVATION_ID integers
        array: Comma-separated ARRAY_ID integers
        intent: Intent selector.
        feed: Feed selector.
        msselect: Raw TaQL WHERE expression to AND with the structured selectors
        page_spec: Load a JSON multi-plot page spec instead of the single-plot axis/preset flags
        preset: Use a named common plot preset
            Example value: gain_phase_vs_time
        x_axis: Explicit x axis when not using a preset
        y_axis: Explicit y axis when not using a preset
        y_axis2: Optional second y axis rendered on the right side
        datacolumn: Visibility data column used by the surface.
            Example value: data
        color_by: Metadata axis used to group series colors
            Example value: field
        avgchannel: Channel bin size for channel/frequency plots
        avgtime: Time averaging window in seconds
        avgscan: Permit time averaging across scan boundaries
            Example value: false
        avgfield: Permit time averaging across field boundaries
            Example value: false
        avgbaseline: Average across selected baselines
            Example value: false
        avgantenna: Form per-antenna averages across contributing baselines
            Example value: false
        avgspw: Average across selected spectral windows
            Example value: false
        scalar: Use scalar averaging instead of vector averaging
            Example value: false
        freqframe: Render frequency and velocity axes in the requested frame
        restfreq: Rest frequency used for velocity-style cube axes
        veldef: Velocity definition used for velocity axes
            Example value: RADIO
        iteraxis: Split the plot into one panel per iteraxis value
        gridrows: Requested grid row count for iterated plots
            Example value: 1
        gridcols: Requested grid column count for iterated plots
            Example value: 1
        xselfscale: Use per-panel X bounds on iterated plots
            Example value: false
        yselfscale: Use per-panel Y bounds on iterated plots
            Example value: false
        xsharedaxis: Force a shared X axis across iterated panels
            Example value: false
        ysharedaxis: Force a shared Y axis across iterated panels
            Example value: false
        title: Override the plot title
        xlabel: Override the x-axis label
        ylabel: Override the y-axis label
        symbol_size: Scatter marker radius in rendered pixels
        showlegend: Show a legend for grouped series
            Example value: false
        legendposition: Position the legend inside or outside the plot
            Example value: upperRight
        showmajorgrid: Show major grid lines
            Example value: false
        showminorgrid: Show minor grid lines
            Example value: false
        headeritems: Comma-separated CASA-style page header items
        max_points: Hard cap on the total plotted points rendered by one request
            Example value: 10000000
        plot_output: Write the plot's text point manifest to PATH
        plot_format: Plot point-manifest export format
            Example value: txt
        flag_action: Stage a rectangular flag or unflag edit against the plotted scatter points
        flag_xmin: Inclusive minimum X value for the staged edit region
        flag_xmax: Inclusive maximum X value for the staged edit region
        flag_ymin: Inclusive minimum Y value for the staged edit region
        flag_ymax: Inclusive maximum Y value for the staged edit region
        flag_plotindex: Multi-plot page child plot index to target for staged edits
        flag_panel: Iterated panel key to target for staged edits, for example scan-1
        flag_extcorr: Extend staged edits across all correlations on matching channels
            Example value: false
        flag_extchannel: Extend staged edits across all channels on matching correlations
            Example value: false
        flag_selected: Apply the flag action to every FLAG sample in the selected MAIN rows
            Example value: false
        flag_apply: Apply the staged flag edit to MAIN FLAG / FLAG_ROW; omit for preview-only
            Example value: false
        flag_output: Write the staged flag-edit preview JSON to PATH
    """
    return _run("msexplore", _explicit(locals(), ('vis', 'format', 'output', 'overwrite', 'selectdata', 'field', 'spw', 'timerange', 'uvrange', 'antenna', 'scan', 'correlation', 'observation', 'array', 'intent', 'feed', 'msselect', 'page_spec', 'preset', 'x_axis', 'y_axis', 'y_axis2', 'datacolumn', 'color_by', 'avgchannel', 'avgtime', 'avgscan', 'avgfield', 'avgbaseline', 'avgantenna', 'avgspw', 'scalar', 'freqframe', 'restfreq', 'veldef', 'iteraxis', 'gridrows', 'gridcols', 'xselfscale', 'yselfscale', 'xsharedaxis', 'ysharedaxis', 'title', 'xlabel', 'ylabel', 'symbol_size', 'showlegend', 'legendposition', 'showmajorgrid', 'showminorgrid', 'headeritems', 'max_points', 'plot_output', 'plot_format', 'flag_action', 'flag_xmin', 'flag_xmax', 'flag_ymin', 'flag_ymax', 'flag_plotindex', 'flag_panel', 'flag_extcorr', 'flag_extchannel', 'flag_selected', 'flag_apply', 'flag_output')))

def listobs(
    vis: StrPath = '',
    selectdata: bool = True,
    spw: str = '',
    field: str = '',
    antenna: str = '',
    uvrange: str = '',
    timerange: str = '',
    correlation: str = '',
    scan: str = '',
    intent: str = '',
    feed: str = '',
    array: str = '',
    observation: str | int = '',
    verbose: bool = True,
    listfile: StrPath = '',
    listunfl: bool = False,
    cachesize: float = 50.0,
    overwrite: bool = False,
) -> Any:
    """Summarize a selected MeasurementSet by field and scan

    CASA's ``listobs``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        spw: CASA flagdata spw selector.
            Example value: 0:5~12
        field: CASA flagdata field selector.
            Example value: 0
        antenna: CASA flagdata antenna selector.
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        timerange: CASA flagdata timerange selector.
            Example value: 09:00:00~09:30:00
        correlation: CASA flagging agent correlation selection.
            Example value: XX
        scan: CASA flagdata scan selector.
        intent: CASA flagdata intent selector.
        feed: CASA feed IDs and feed pair selection.
            Example value: 0
        array: CASA subarray selection by ARRAY_ID.
            Example value: 0
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        verbose: Verbose logging.
            Example value: false
        listfile: Write the task's listing to a new text file. Empty writes to the terminal.
            Example value: solutions.txt
        listunfl: Calculate and display fractions of unflagged data as effective row counts.
        cachesize: CASA metadata cache size in MiB. The native reader controls its own budget.
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(listobs, locals())

def calibrate(
    *,
    mode: Literal['apply', 'export_corrected_data', 'fluxscale', 'gencal', 'solve_bandpass', 'solve_gain', 'stats', 'summary'] | object = _UNSET,
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] | object = _UNSET,
    outputvis: StrPath | object = _UNSET,
    summary_paths: StrPath | list[StrPath] | tuple[StrPath, ...] | Literal['none'] | object = _UNSET,
    gaintables: StrPath | list[StrPath] | tuple[StrPath, ...] | Literal['none'] | object = _UNSET,
    table_path: StrPath | object = _UNSET,
    callib: StrPath | object = _UNSET,
    gainfield: str | object = _UNSET,
    interp: str | object = _UNSET,
    spwmap: str | object = _UNSET,
    apply_mode: Literal['calflag', 'calonly', 'trial'] | object = _UNSET,
    calwt: str | object = _UNSET,
    output: StrPath | object = _UNSET,
    overwrite: bool | object = _UNSET,
    parang: bool | object = _UNSET,
    format: Literal['json', 'text'] | object = _UNSET,
    stats_axis: Literal['amp', 'imag', 'phase', 'real'] | object = _UNSET,
    stats_datacolumn: str | object = _UNSET,
    use_flags: bool | object = _UNSET,
    out_table: StrPath | object = _UNSET,
    refant: str | object = _UNSET,
    gain_type: Literal['g', 't'] | object = _UNSET,
    solve_mode: Literal['ap', 'p'] | object = _UNSET,
    solint: str | object = _UNSET,
    gain_combine: str | object = _UNSET,
    gain_model_source: Literal['model-column', 'point'] | object = _UNSET,
    smodel: str | object = _UNSET,
    min_snr: float | object = _UNSET,
    bandpass_combine: Literal['field', 'none', 'scan', 'scan,field'] | object = _UNSET,
    bandtype: Literal['b', 'bpoly'] | object = _UNSET,
    solnorm: bool | object = _UNSET,
    fluxscale_input: StrPath | object = _UNSET,
    reference_fields: str | object = _UNSET,
    transfer_fields: str | object = _UNSET,
    refspwmap: str | object = _UNSET,
    gainthreshold: float | Literal['none'] | object = _UNSET,
    incremental: bool | object = _UNSET,
    selectdata: bool | object = _UNSET,
    field: str | object = _UNSET,
    spw: str | object = _UNSET,
    antenna: str | object = _UNSET,
    scan: str | object = _UNSET,
    observation: str | object = _UNSET,
    array: str | object = _UNSET,
    timerange: str | object = _UNSET,
    msselect: str | object = _UNSET,
    caltype: Literal['antpos', 'gceff', 'opac', 'none'] | object = _UNSET,
    parameter: str | object = _UNSET,
    gaincurve_table: StrPath | object = _UNSET,
    flagbackup: bool | object = _UNSET,
    minblperant: int | object = _UNSET,
    degamp: int | object = _UNSET,
    degphase: int | object = _UNSET,
) -> TaskCompletion:
    """apply, inspect, and solve CASA-style calibration workflows

    Parameters:
        mode: Calibration workflow to run
            Example value: apply
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        outputvis: Output MeasurementSet path.
        summary_paths: Calibration-table paths for summary mode
            Example value: phase.gcal
        gaintables: Calibration-table paths to apply in order
            Example value: phase.gcal
        table_path: Calibration-table path for stats mode
        callib: CASA callibrary file describing the calibration-table chain
        gainfield: Semicolon-separated gainfield overrides aligned to --gaintables (single value applies to all)
        interp: Semicolon-separated interpolation modes aligned to --gaintables: linear, nearest, nearest,linear
        spwmap: Semicolon-separated SPW maps aligned to --gaintables; each MAP is a comma-separated integer list
        apply_mode: How to handle flags and mutation during apply
            Example value: calflag
        calwt: Comma-separated weight-update flags aligned to --gaintables (single value applies to all)
        output: Optional destination for a calibration task report.
        overwrite: Replace an existing output file
            Example value: false
        parang: Apply the parallactic-angle P Jones term during calibration
            Example value: false
        format: Execution report format
            Example value: text
        stats_axis: Complex axis to summarize in stats mode
            Example value: amp
        stats_datacolumn: Calibration-table column to inspect in stats mode
        use_flags: Include flagged values in stats calculations
            Example value: false
        out_table: Output calibration-table path for solve, fluxscale, and gencal workflows
        refant: Reference antenna name or id for solve workflows
        gain_type: Gain family for solve-gain mode
            Example value: g
        solve_mode: Gain solve mode for solve-gain mode
            Example value: p
        solint: Gain solution interval such as inf, int, or 30s
            Example value: inf
        gain_combine: Gain solve combine axes such as scan or scan,field
            Example value: none
        gain_model_source: Visibility model source for solve-gain mode
            Example value: point
        smodel: Point-source Stokes model for solve-gain and solve-bandpass
            Example value: 1,0,0,0
        min_snr: Minimum gain solution SNR before flagging
            Example value: 3.0
        bandpass_combine: Bandpass combine axes
            Example value: none
        bandtype: Bandpass output family for solve-bandpass mode
            Example value: b
        solnorm: Normalize solved amplitudes to unity average amplitude
            Example value: false
        fluxscale_input: Input gain table for fluxscale mode
        reference_fields: Reference fields for fluxscale mode
        transfer_fields: Optional transfer-field restriction for fluxscale mode
        refspwmap: Optional fluxscale reference spectral-window remap
        gainthreshold: Reject unstable transfer factors above this threshold in fluxscale mode
        incremental: Write incremental correction factors instead of absolute transfer gains
            Example value: false
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        field: CASA field selector.
            Example value: 0
        spw: Comma-separated SPECTRAL_WINDOW_ID integers
            Example value: 0,2
        antenna: Comma-separated antenna ids matched against ANTENNA1/ANTENNA2
        scan: Comma-separated scan numbers
        observation: Comma-separated OBSERVATION_ID integers
        array: Comma-separated ARRAY_ID integers
        timerange: Inclusive TIME range in MJD seconds
            Example value: 5184000000~5184003600
        msselect: Raw TaQL WHERE expression to AND with the structured selectors
        caltype: Generated calibration family.
        parameter: Numeric parameter list for the selected generated calibration type.
        gaincurve_table: Optional gaincurve input table for gceff.
        flagbackup: Create a flagmanager backup before mutating flags.
            Example value: true
        minblperant: Minimum unflagged baselines an antenna needs to be solved for
            Example value: 4
        degamp: Polynomial degree of a BPOLY bandpass's amplitude
            Example value: 3
        degphase: Polynomial degree of a BPOLY bandpass's phase
            Example value: 3
    """
    return _run("calibrate", _explicit(locals(), ('mode', 'vis', 'outputvis', 'summary_paths', 'gaintables', 'table_path', 'callib', 'gainfield', 'interp', 'spwmap', 'apply_mode', 'calwt', 'output', 'overwrite', 'parang', 'format', 'stats_axis', 'stats_datacolumn', 'use_flags', 'out_table', 'refant', 'gain_type', 'solve_mode', 'solint', 'gain_combine', 'gain_model_source', 'smodel', 'min_snr', 'bandpass_combine', 'bandtype', 'solnorm', 'fluxscale_input', 'reference_fields', 'transfer_fields', 'refspwmap', 'gainthreshold', 'incremental', 'selectdata', 'field', 'spw', 'antenna', 'scan', 'observation', 'array', 'timerange', 'msselect', 'caltype', 'parameter', 'gaincurve_table', 'flagbackup', 'minblperant', 'degamp', 'degphase')))

_IMPORTVLA_DEFAULTS: dict[str, Any] = {
    'archivefiles': [],
}

def importvla(
    archivefiles: StrPath | list[StrPath] | tuple[StrPath, ...] = _IMPORTVLA_DEFAULTS['archivefiles'],
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    bandname: Literal['', '4', 'C', 'K', 'Ka', 'L', 'P', 'Q', 'S', 'U', 'X'] = '',
    frequencytol: str | float = _ImplicitStringDefault('150000.0Hz'),
    project: str = '',
    starttime: str = '',
    stoptime: str = '',
    applytsys: bool = True,
    autocorr: bool = False,
    antnamescheme: Literal['new', 'old'] = 'new',
    keepblanks: bool = False,
    evlabands: bool = False,
    *,
    outformat: Literal['msv2', 'msv4'] = 'msv2',
) -> Any:
    """scan or import old VLA export archives from disk

    CASA's ``importvla``: its parameters, defaults and return value.

    Parameters:
        archivefiles: Input VLA export archive paths.
            Example value: archive.exp
        vis: Output MeasurementSet path; defaults to ./<first-archive-stem>.ms for imports
            Example value: calibrated.ms
        bandname: Optional CASA `importvla` band selector
        frequencytol: Spectral-window matching tolerance in Hz, as a number or CASA quantity
            Example value: 150000.0Hz
        project: Optional project-code selector
            Example value: sim
        starttime: Optional inclusive CASA-style start time
        stoptime: Optional inclusive CASA-style stop time
        applytsys: Apply nominal sensitivity scaling
            Example value: true
        autocorr: Keep auto-correlation rows
            Example value: false
        antnamescheme: Use CASA `new` or `old` antenna names
            Example value: new
        keepblanks: Preserve blank source names
            Example value: false
        evlabands: Use EVLA band centers and bandwidths for band selection
            Example value: false
        outformat: MeasurementSet format produced by the VLA archive import.
            Example value: msv2
    """
    return _call_casa(importvla, locals())

def importasdm(
    asdm: StrPath = '',
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    createmms: bool = False,
    separationaxis: str = 'auto',
    numsubms: str | int = 'auto',
    corr_mode: str = 'all',
    srt: str = 'all',
    time_sampling: str = 'all',
    ocorr_mode: str = 'ca',
    compression: bool = False,
    lazy: bool = False,
    asis: str = '',
    wvr_corrected_data: str = 'no',
    scans: str = '',
    ignore_time: bool = False,
    process_syspower: bool = True,
    process_caldevice: bool = True,
    process_pointing: bool = True,
    process_flags: bool = True,
    tbuff: float = 0.0,
    applyflags: bool = False,
    savecmds: bool = False,
    outfile: str | list[str] | tuple[str, ...] = '',
    flagbackup: bool = True,
    verbose: bool = False,
    overwrite: bool = False,
    bdfflags: bool = False,
    with_pointing_correction: bool = False,
    convert_ephem2geo: bool = True,
    polyephem_tabtimestep: float = 0.0,
    *,
    outformat: Literal['msv2', 'msv4'] = 'msv2',
) -> Any:
    """Import selected fixed-field ALMA ASDM or VLA SDM scans into an eager MeasurementSet.

    CASA's ``importasdm``: its parameters, defaults and return value.
    Only CASA's defaults are accepted for ``createmms``, ``separationaxis``,
    ``numsubms``, ``corr_mode``, ``srt``, ``time_sampling``, ``ocorr_mode``,
    ``compression``, ``lazy``, ``asis``, ``wvr_corrected_data``,
    ``ignore_time``, ``savecmds``, ``outfile``, ``overwrite``, ``bdfflags``,
    ``with_pointing_correction``, ``polyephem_tabtimestep`` where CASA reads
    them (see #644).

    Parameters:
        asdm: Name of input ASDM file (directory)
        vis: Output MeasurementSet path; defaults to ./<first-archive-stem>.ms for imports
            Example value: calibrated.ms
        createmms: Write a multi-MS rather than one MeasurementSet.
            Example value: false
        separationaxis: Axis a multi-MS is partitioned along.
            Example value: 'auto'
        numsubms: Number of sub-MeasurementSets in a multi-MS: 'auto' or a count.
            Example value: 'auto'
        corr_mode: Correlation mode to be considered on input.
        srt: Spectral resolution type.
        time_sampling: Specifies the time sampling (INTEGRATION and/or
        ocorr_mode: Output data for correlation mode AUTO_ONLY (ao) or
        compression: Produce compressed columns in the resulting measurement
        lazy: Make the MS DATA column read the ASDM Binary data
        asis: Creates verbatim copies of the ASDM tables in the output
        wvr_corrected_data: Specifies which values are considerd in the ASDM binary
        scans: Processes only the scans specified in the option's value.
        ignore_time: All the rows of the tables Feed, History, Pointing,
        process_syspower: s processed if and only if this
        process_caldevice: The CalDevice table is processed if and only if this
        process_pointing: The Pointing table is processed if and only if this
        process_flags: Create online flags based on the Flag.xml, Antenna.xml
        tbuff: Time padding buffer (seconds)
        applyflags: Apply the online flags to the MS.
        savecmds: Save the flag commands to an ASCII file given by the
        outfile: Filename or list of filenames where to save the online
            Example value: flags.txt
        flagbackup: Create a flagmanager backup before mutating flags.
            Example value: true
        verbose: Verbose logging.
            Example value: false
        overwrite: Replace an existing output file
            Example value: false
        bdfflags: Set the MS FLAG column according to the ASDM _binary_
        with_pointing_correction: Add (ASDM::Pointing::encoder -
        convert_ephem2geo: if True, convert any attached ephemerides to the GEO
        polyephem_tabtimestep: Timestep (days) for the tabulation of polynomial
        outformat: MeasurementSet format written by the transform.
            Example value: msv2
    """
    return _call_casa(importasdm, locals())

_TCLEAN_DEFAULTS: dict[str, Any] = {
    'imsize': [100],
    'cell': [],
    'restfreq': [],
    'pointingoffsetsigdev': [],
    'scales': [],
    'restoringbeam': [],
    'uvtaper': [''],
}

def tclean(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    selectdata: bool = True,
    field: str | list[str] | tuple[str, ...] = '',
    spw: str | list[str] | tuple[str, ...] = '',
    timerange: str | list[str] | tuple[str, ...] = '',
    uvrange: str | list[str] | tuple[str, ...] = '',
    antenna: str | list[str] | tuple[str, ...] = '',
    scan: str | list[str] | tuple[str, ...] = '',
    observation: str = '',
    intent: str | list[str] | tuple[str, ...] = '',
    datacolumn: str = 'corrected',
    imagename: StrPath = '',
    imsize: int | list[int] | tuple[int, ...] = _TCLEAN_DEFAULTS['imsize'],
    cell: str | list[str] | tuple[str, ...] = _TCLEAN_DEFAULTS['cell'],
    phasecenter: str = '',
    stokes: str = 'I',
    projection: str = 'SIN',
    startmodel: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    specmode: Literal['cont', 'cube', 'cubedata', 'cubesource', 'mfs', 'mvc'] = 'mfs',
    reffreq: str = '',
    nchan: int = -1,
    start: str = '',
    width: str = '',
    outframe: str = 'LSRK',
    veltype: str = 'radio',
    restfreq: str | list[str] | tuple[str, ...] = _TCLEAN_DEFAULTS['restfreq'],
    interpolation: Literal['cubic', 'linear', 'nearest'] = 'linear',
    perchanweightdensity: bool = True,
    gridder: Literal['awp2', 'awphpg', 'awproject', 'awprojectft', 'ft', 'ftmosaic', 'gridft', 'imagemosaic', 'mosaic', 'mosaicft', 'standard', 'widefield', 'wproject', 'wprojectft'] = 'standard',
    facets: int = 1,
    psfphasecenter: str = '',
    wprojplanes: int = 1,
    vptable: str = '',
    mosweight: bool = True,
    aterm: bool = True,
    psterm: bool = False,
    wbawp: bool = True,
    conjbeams: bool = False,
    cfcache: StrPath = '',
    usepointing: bool = False,
    computepastep: float = 360.0,
    rotatepastep: float = 360.0,
    pointingoffsetsigdev: float | list[float] | tuple[float, ...] = _TCLEAN_DEFAULTS['pointingoffsetsigdev'],
    pblimit: float = 0.2,
    normtype: Literal['flatnoise', 'flatsky', 'pbsquare'] = 'flatnoise',
    deconvolver: Literal['asp', 'clark', 'clark_exp', 'clarkstokes', 'clarkstokes_exp', 'hogbom', 'mem', 'mtmfs', 'multiscale'] = 'hogbom',
    scales: float | list[float] | tuple[float, ...] = _TCLEAN_DEFAULTS['scales'],
    nterms: int = 2,
    smallscalebias: float = 0.0,
    fusedthreshold: float = 0.0,
    largestscale: int = -1,
    restoration: bool = True,
    restoringbeam: str | list[str] | tuple[str, ...] = _TCLEAN_DEFAULTS['restoringbeam'],
    pbcor: bool = False,
    outlierfile: StrPath = '',
    weighting: Literal['briggs', 'briggsabs', 'briggsbwtaper', 'natural', 'radial', 'superuniform', 'uniform'] = 'natural',
    robust: float = 0.5,
    noise: str = '1.0Jy',
    npixels: int = 0,
    uvtaper: str | list[str] | tuple[str, ...] = _TCLEAN_DEFAULTS['uvtaper'],
    niter: int = 0,
    gain: float = 0.1,
    threshold: str | float = 0.0,
    nsigma: float = 0.0,
    cycleniter: int = -1,
    cyclefactor: float = 1.0,
    minpsffraction: float = 0.05,
    maxpsffraction: float = 0.8,
    interactive: bool = False,
    nmajor: int = -1,
    fullsummary: bool = False,
    usemask: Literal['auto-multithresh', 'pb', 'user'] = 'user',
    mask: str | list[str] | tuple[str, ...] = '',
    pbmask: float = 0.0,
    sidelobethreshold: float = 3.0,
    noisethreshold: float = 5.0,
    lownoisethreshold: float = 1.5,
    negativethreshold: float = 0.0,
    smoothfactor: float = 1.0,
    minbeamfrac: float = 0.3,
    cutthreshold: float = 0.01,
    growiterations: int = 75,
    dogrowprune: bool = True,
    minpercentchange: float = -1.0,
    verbose: bool = False,
    fastnoise: bool = True,
    restart: bool = True,
    savemodel: Literal['modelcolumn', 'none', 'virtual'] = 'none',
    calcres: bool = True,
    calcpsf: bool = True,
    psfcutoff: float = 0.35,
    parallel: bool = False,
    *,
    ddid: str = 'none',
    channel_start: int | Literal['none'] = 'none',
    channel_count: int | Literal['none'] = 'none',
    hogbom_iteration_mode: str = 'casa-inclusive',
    write_pb: bool = True,
    fitspw: str = 'none',
    fitorder: int = 0,
    save_continuum_residual: bool = False,
    backend: Literal['auto', 'cpu', 'gpu'] = 'auto',
    gridprecision: Literal['auto', 'f32', 'f64'] = 'auto',
    aw_cf_source: Literal['casa-import', 'native-evla'] = 'casa-import',
    cf_resident_mb: int | Literal['auto'] = 'auto',
    native_cf_cache: StrPath | Literal['none'] = 'none',
    evla_surface: StrPath | Literal['none'] = 'none',
    native_cf_policy: Literal['reuse-only', 'generate-missing', 'regenerate'] = 'reuse-only',
    native_cf_working_size: int | Literal['none'] = 'none',
    native_cf_oversampling: int | Literal['none'] = 'none',
    native_cf_cache_bytes: int | Literal['none'] = 'none',
    native_cf_maximum_cells: int | Literal['none'] = 'none',
    stage_timing: bool = False,
    metal_stage_timing: bool = False,
    science_trace: bool = False,
) -> Any:
    """Make dirty and deconvolved images of a MeasurementSet, as CASA's tclean does.

    CASA's ``tclean``: its parameters, defaults and return value.
    Only CASA's defaults are accepted for ``interactive`` where CASA reads
    them (see #980).
    Only CASA's defaults are accepted for ``computepastep``,
    ``rotatepastep`` where CASA reads them (see #1070).

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        field: CASA field selector, one per MeasurementSet or one for all
            Example value: 0
        spw: Comma-separated SPECTRAL_WINDOW_ID integers, one per MeasurementSet or one for all
            Example value: 0,2
        timerange: CASA time selection, exact text, one per MeasurementSet or one for all
            Example value: 09:00:00~09:30:00
        uvrange: UV range selector, one per MeasurementSet or one for all
        antenna: CASA antenna (baseline) selection, exact text, one per MeasurementSet or one for all
            Example value: ea05
        scan: Syntax-preserving numeric scan selection, one per MeasurementSet or one for all
            Example value: 1
        observation: Observation selection applied to every MeasurementSet
            Example value: 1
        intent: Intent selector, one per MeasurementSet or one for all
        datacolumn: Visibility data column used by the surface.
            Example value: data
        imagename: Output CASA image prefix
            Example value: result.image
        imsize: Image dimensions in pixels
            Example value: 512
        cell: Image cell size
            Example value: '1arcsec'
        phasecenter: Image centre: a direction, 'TRACKFIELD', an ephemeris, or a field id; empty for the first selected field.
            Example value: 'J2000 19h59m28.5s +40d44m01.5s'
        stokes: Stokes selector.
            Example value: I
        projection: Spherical projection of the image's direction axes.
            Example value: 'SIN'
        startmodel: CASA image in Jy/pixel that the model starts from, or one per Taylor term
            Example value: deep.model
        specmode: MFS continuum imaging; cube with CASA Doppler/frame handling; cubedata in the native data frame; or cubesource tracked in the source rest frame
            Example value: mfs
        reffreq: Reference frequency.
        nchan: Number of channels of the regridded spectral axis; -1 for all.
            Example value: -1
        start: First channel of a cube: a channel number, a frequency or a velocity; empty for the first selected channel.
            Example value: '1.4GHz'
        width: Cube-axis width as channels, frequency, or velocity
            Example value: 1
        outframe: Spectral frame of a cube's output axis
            Example value: LSRK
        veltype: Velocity convention of a cube's velocity start and axis
            Example value: RADIO
        restfreq: Rest frequencies of a cube's velocity axis; empty for the source's.
            Example value: ['1.420405752GHz']
        interpolation: Spectral interpolation mode for cube gridding
            Example value: linear
        perchanweightdensity: Use per-output-channel density estimates for cube weighting; CASA defaults this on for specmode=cube and off for cubedata
            Example value: cube:true,cubedata:false
        gridder: CASA tclean gridder family
            Example value: standard
        facets: Number of wide-field image facets
            Example value: 1
        psfphasecenter: Phase centre the mosaic PSF is made at; empty for phasecenter.
            Example value: ''
        wprojplanes: Explicit wproject plane budget
        vptable: Voltage-pattern table of the primary beams; empty for the built-in models.
            Example value: ''
        mosweight: Weigh the visibility density of each mosaic field on its own.
            Example value: true
        aterm: Include the antenna aperture illumination in the AW-projection kernels.
            Example value: true
        psterm: Include the prolate-spheroidal anti-aliasing function in the AW-projection kernels.
            Example value: false
        wbawp: Use frequency-dependent A-terms in wideband AW projection.
            Example value: true
        conjbeams: Grid with the beam at the conjugate frequency, removing the beam's spectral index.
            Example value: false
        cfcache: Read-only CASA AW convolution-function cache input
            Example value: /data/cf-cache
        usepointing: Use POINTING-table directions instead of FIELD phase centers
            Example value: false
        computepastep: Parallactic-angle step, in degrees, between computed A-terms.
            Example value: 360.0
        rotatepastep: Parallactic-angle step, in degrees, between rotated A-terms.
            Example value: 360.0
        pointingoffsetsigdev: Comma-separated AW pointing grouping/refresh thresholds; non-pairs use CASA 600,600
            Example value: 0
        pblimit: Primary-beam cutoff of .pb's support and pixel mask and of the mosaic flat-noise normalization; negative leaves uncorrected products unmasked
            Example value: 0.2
        normtype: Mosaic and AWProject sensitivity normalization policy
            Example value: flatnoise
        deconvolver: Minor-cycle algorithm used for deconvolution
            Example value: hogbom
        scales: Multiscale component sizes in pixels
        nterms: Number of Taylor terms.
            Example value: 1
        smallscalebias: CASA multiscale bias in [-1, 1]
            Example value: 0.0
        fusedthreshold: Threshold, in Jy, below which deconvolver='asp' switches to Hogbom components.
            Example value: 0.0
        largestscale: Largest scale, in pixels, deconvolver='asp' fits; -1 for no limit.
            Example value: -1
        restoration: Restore the model with the clean beam and write the restored image.
            Example value: true
        restoringbeam: Restoring beam: empty for each plane's fitted beam, 'common' for one beam over all planes, or a beam's axes and angle
            Example value: []
        pbcor: Write mosaic primary-beam-corrected image products
            Example value: false
        outlierfile: CASA outlier-field definitions for supported MFS/Hogbom image sets
        weighting: Visibility weighting policy
            Example value: natural
        robust: Briggs robust parameter when weighting=briggs or briggsbwtaper
            Example value: 0.5
        noise: Noise per visibility of weighting='briggsabs'.
            Example value: '1.0Jy'
        npixels: Size, in pixels, of the uv cell of super-uniform and Briggs weighting; 0 for the default.
            Example value: 0
        uvtaper: Gaussian taper of the imaging weights: [bmaj], [bmaj, bmin] or [bmaj, bmin, bpa]; [''] is none.
            Example value: ['10arcsec']
        niter: Minor-cycle iteration budget; ignored when Dirty Only is enabled
            Example value: 0
        gain: Minor-cycle loop gain
            Example value: 0.1
        threshold: Absolute CLEAN threshold in Jy/beam; ignored when Dirty Only is enabled
            Example value: 0.0Jy
        nsigma: Robust-RMS stopping multiplier
            Example value: 0.0
        cycleniter: Most minor-cycle iterations, per plane, before a major cycle; -1 for niter.
            Example value: -1
        cyclefactor: Scale factor used for cycle-threshold derivation
            Example value: 1.0
        minpsffraction: Lower clamp for the PSF-fraction controller term
            Example value: 0.05
        maxpsffraction: Upper clamp for the PSF-fraction controller term
            Example value: 0.8
        interactive: Interactive clean.
            Example value: false
        nmajor: Major-cycle limit; -1 keeps CASA's unlimited default
            Example value: -1
        fullsummary: Return each minor cycle's full detail in the summary record.
            Example value: false
        usemask: Clean-mask generation mode
            Example value: user
        mask: Clean mask of usemask='user': a mask image, CRTF regions, or a list of them; empty to clean everywhere.
            Example value: 'box[[100pix,100pix],[150pix,150pix]]'
        pbmask: Primary-beam level of usemask='pb', and the bound of auto-multithresh's mask.
            Example value: 0.0
        sidelobethreshold: Auto-multithresh sidelobe threshold factor
            Example value: 3.0
        noisethreshold: Auto-multithresh noise threshold factor
            Example value: 5.0
        lownoisethreshold: Auto-multithresh mask-growth threshold factor
            Example value: 1.5
        negativethreshold: Auto-multithresh negative-feature threshold factor
            Example value: 0.0
        smoothfactor: Smoothing of auto-multithresh's mask, in beams.
            Example value: 1.0
        minbeamfrac: Auto-multithresh pruning region size as a beam fraction
            Example value: 0.3
        cutthreshold: Fraction of the smoothed mask's peak auto-multithresh keeps.
            Example value: 0.01
        growiterations: Auto-multithresh constrained mask-growth iterations
            Example value: 75
        dogrowprune: Prune auto-multithresh's grown mask.
            Example value: true
        minpercentchange: Mask change, in percent, below which auto-multithresh stops updating a channel; -1 for never.
            Example value: -1.0
        verbose: Verbose logging.
            Example value: false
        fastnoise: Estimate auto-multithresh's noise from the whole residual, unmasked.
            Example value: true
        restart: Continue from the products of an earlier run with the same imagename.
            Example value: true
        savemodel: Write the predicted final model into the MeasurementSet
            Example value: none
        calcres: Compute the initial residual image.
            Example value: true
        calcpsf: Compute the PSF image.
            Example value: true
        psfcutoff: PSF beam-fit cutoff fraction
            Example value: 0.35
        parallel: Image on the host's workers (the balanced resource policy); false images on one worker
            Example value: true
        ddid: Restrict imaging to one DATA_DESC_ID
        channel_start: First selected input channel
        channel_count: Number of selected input channels
            Example value: 1
        hogbom_iteration_mode: Hogbom iteration accounting policy: casa-inclusive (default) reproduces CASA's inclusive terminal component and reported count; strict limits physical updates to the requested budget
            Example value: strict
        write_pb: Write the primary-beam image; without it or pbcor, the standard and W-projection gridders write no .pb and no PB pixel mask, unlike CASA
            Example value: false
        fitspw: Fit SPW selector.
        fitorder: Polynomial fit order.
            Example value: 0
        save_continuum_residual: Overwrite output-role selected cells in an existing CORRECTED_DATA column in place
            Example value: false
        backend: Device the major-cycle passes grid on: auto, cpu or gpu
            Example value: auto
        gridprecision: Grid arithmetic: auto, f32 or f64
            Example value: auto
        aw_cf_source: Paired AW convolution-function source
        cf_resident_mb: AW convolution-function cell cache size in MiB, or auto
            Example value: auto
        native_cf_cache: Private native AW cache directory
        evla_surface: EVLA dish surface model
        native_cf_policy: Native AW cache action
        native_cf_working_size: Native AW full FFT extent
        native_cf_oversampling: Native AW convolution oversampling
        native_cf_cache_bytes: Native AW durable-storage ceiling
        native_cf_maximum_cells: Native AW maximum catalog cells
        stage_timing: Log one timing event per imaging phase
            Example value: true
        metal_stage_timing: Log the Metal backend's timing for each gridding owner, prediction batch and wave
            Example value: true
        science_trace: Log the clean controller's science quantities at each cycle
            Example value: true
    """
    return _call_casa(tclean, locals())

_DECONVOLVE_DEFAULTS: dict[str, Any] = {
    'scales': [],
    'restoringbeam': [],
}

def deconvolve(
    imagename: StrPath = '',
    startmodel: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    deconvolver: Literal['asp', 'clark', 'clark_exp', 'clarkstokes', 'clarkstokes_exp', 'hogbom', 'mem', 'mtmfs', 'multiscale'] = 'hogbom',
    scales: float | list[float] | tuple[float, ...] = _DECONVOLVE_DEFAULTS['scales'],
    nterms: int = 2,
    smallscalebias: float = 0.0,
    fusedthreshold: float = 0.0,
    largestscale: int = -1,
    restoration: bool = True,
    restoringbeam: str | list[str] | tuple[str, ...] = _DECONVOLVE_DEFAULTS['restoringbeam'],
    niter: int = 100,
    gain: float = 0.1,
    threshold: str | float = 0.0,
    nsigma: float = 0.0,
    interactive: bool = False,
    fullsummary: bool = False,
    fastnoise: bool = True,
    usemask: Literal['auto-multithresh', 'pb', 'user'] = 'user',
    mask: str | list[str] | tuple[str, ...] = '',
    pbmask: float = 0.0,
    sidelobethreshold: float = 3.0,
    noisethreshold: float = 5.0,
    lownoisethreshold: float = 1.5,
    negativethreshold: float = 0.0,
    smoothfactor: float = 1.0,
    minbeamfrac: float = 0.3,
    cutthreshold: float = 0.01,
    growiterations: int = 75,
    dogrowprune: bool = True,
    verbose: bool = False,
) -> Any:
    """Perform image-domain deconvolution on existing PSF and residual images, as CASA's deconvolve does.

    CASA's ``deconvolve``: its parameters, defaults and return value.
    Only CASA's defaults are accepted for ``interactive`` where CASA reads
    them (see #980).

    Parameters:
        imagename: Output CASA image prefix
            Example value: result.image
        startmodel: CASA image in Jy/pixel that the model starts from, or one per Taylor term
            Example value: deep.model
        deconvolver: Minor-cycle algorithm used for deconvolution
            Example value: hogbom
        scales: Multiscale component sizes in pixels
        nterms: Number of Taylor terms.
            Example value: 1
        smallscalebias: CASA multiscale bias in [-1, 1]
            Example value: 0.0
        fusedthreshold: Threshold, in Jy, below which deconvolver='asp' switches to Hogbom components.
            Example value: 0.0
        largestscale: Largest scale, in pixels, deconvolver='asp' fits; -1 for no limit.
            Example value: -1
        restoration: Restore the model with the clean beam and write the restored image.
            Example value: true
        restoringbeam: Restoring beam: empty for each plane's fitted beam, 'common' for one beam over all planes, or a beam's axes and angle
            Example value: []
        niter: Minor-cycle iteration budget; ignored when Dirty Only is enabled
            Example value: 0
        gain: Minor-cycle loop gain
            Example value: 0.1
        threshold: Absolute CLEAN threshold in Jy/beam; ignored when Dirty Only is enabled
            Example value: 0.0Jy
        nsigma: Robust-RMS stopping multiplier
            Example value: 0.0
        interactive: Interactive clean.
            Example value: false
        fullsummary: Return each minor cycle's full detail in the summary record.
            Example value: false
        fastnoise: Estimate auto-multithresh's noise from the whole residual, unmasked.
            Example value: true
        usemask: Clean-mask generation mode
            Example value: user
        mask: Clean mask of usemask='user': a mask image, CRTF regions, or a list of them; empty to clean everywhere.
            Example value: 'box[[100pix,100pix],[150pix,150pix]]'
        pbmask: Primary-beam level of usemask='pb', and the bound of auto-multithresh's mask.
            Example value: 0.0
        sidelobethreshold: Auto-multithresh sidelobe threshold factor
            Example value: 3.0
        noisethreshold: Auto-multithresh noise threshold factor
            Example value: 5.0
        lownoisethreshold: Auto-multithresh mask-growth threshold factor
            Example value: 1.5
        negativethreshold: Auto-multithresh negative-feature threshold factor
            Example value: 0.0
        smoothfactor: Smoothing of auto-multithresh's mask, in beams.
            Example value: 1.0
        minbeamfrac: Auto-multithresh pruning region size as a beam fraction
            Example value: 0.3
        cutthreshold: Fraction of the smoothed mask's peak auto-multithresh keeps.
            Example value: 0.01
        growiterations: Auto-multithresh constrained mask-growth iterations
            Example value: 75
        dogrowprune: Prune auto-multithresh's grown mask.
            Example value: true
        verbose: Verbose logging.
            Example value: false
    """
    return _call_casa(deconvolve, locals())

_SIMOBSERVE_DEFAULTS: dict[str, Any] = {
    'direction': [],
    'mapsize': ['', ''],
}

def simobserve(
    project: str = 'sim',
    skymodel: StrPath = '',
    inbright: str = '',
    indirection: str = '',
    incell: str = '',
    incenter: str = '',
    inwidth: str = '',
    complist: StrPath = '',
    compwidth: str = '"8GHz"',
    comp_nchan: int = 1,
    setpointings: bool = True,
    ptgfile: StrPath = '$project.ptg.txt',
    integration: str = '10s',
    direction: str | list[str] | tuple[str, ...] = _SIMOBSERVE_DEFAULTS['direction'],
    mapsize: str | list[str] | tuple[str, ...] = _SIMOBSERVE_DEFAULTS['mapsize'],
    maptype: Literal['ALMA', 'ALMA-OT', 'ALMA2012', 'alma', 'hex', 'hexagonal', 'square'] = 'hexagonal',
    pointingspacing: str = '',
    caldirection: str = '',
    calflux: str = '1Jy',
    obsmode: Literal['', 'int', 'sd'] = 'int',
    refdate: str = '2014/01/01',
    hourangle: str = 'transit',
    totaltime: str = '7200s',
    antennalist: str = '',
    sdantlist: str = 'aca.tp.cfg',
    sdant: int = 0,
    outframe: str = 'LSRK',
    thermalnoise: Literal['', 'tsys-atm', 'tsys-manual'] = 'tsys-atm',
    user_pwv: float = 0.5,
    t_ground: float = 270.0,
    t_sky: float = 260.0,
    tau0: float = 0.1,
    seed: int = 11111,
    leakage: float = 0.0,
    correlator: Literal['', 'ACA', 'ACASpec', 'BLC', 'BLC_4x4bit'] = '',
    graphics: Literal['', 'both', 'file', 'none', 'screen'] = 'both',
    verbose: bool = False,
    overwrite: bool = True,
    *,
    outformat: Literal['msv2', 'msv4'] = 'msv2',
) -> Any:
    """Simulate an observation of a sky model: CASA's simobserve

    CASA's ``simobserve``: its parameters, defaults and return value.

    Parameters:
        project: Project: its directory and the first part of every file's name.
            Example value: sim
        skymodel: Sky model image: a CASA image or FITS file.
            Example value: model.fits
        inbright: Input brightness.
            Example value: 3e-5
        indirection: Input direction.
        incell: Input cell.
        incenter: Input center.
        inwidth: Input width.
        complist: Component list.
        compwidth: Component width.
            Example value: "8GHz"
        comp_nchan: Channels of a component-only simulation.
            Example value: 1
        setpointings: Generate pointings.
            Example value: true
        ptgfile: Pointing file read when pointings are not laid out.
            Example value: $project.ptg.txt
        integration: Integration time.
            Example value: 10s
        direction: Map centre, or the pointings themselves when several are given.
            Example value: J2000 19h00m00 -23d00m00
        mapsize: Map size along each axis; one value for both.
            Example value: 0.76arcsec
        maptype: Map layout: hexagonal, square, or the ALMA Observing Tool's tiling.
            Example value: hexagonal
        pointingspacing: Spacing of the map's pointings: an angle, `<n>PB`, or `nyquist`.
            Example value: 0.5arcsec
        caldirection: Phase calibrator's direction; empty for none.
            Example value: J2000 19h00m00 -22d00m00
        calflux: Phase calibrator's flux.
            Example value: 1Jy
        obsmode: Observe as an interferometer (`int`) or a single dish (`sd`); empty corrupts an existing MeasurementSet.
            Example value: int
        refdate: Date of the observation.
            Example value: 2014/01/01
        hourangle: Set the hour angle at the midpoint of the observation or use transit.
            Example value: transit
        totaltime: Total observing time.
            Example value: ['20min', '1h']
        antennalist: Antenna config list.
            Example value: ['alma.cycle1.1.cfg', 'aca.cycle1.cfg']
        sdantlist: Single dish's antenna configuration.
            Example value: aca.tp.cfg
        sdant: Antenna of the single-dish configuration that observes.
            Example value: 0
        outframe: Frequency frame of the simulated spectral window.
            Example value: LSRK
        thermalnoise: Thermal noise: an ATM atmosphere, a given one, or none.
            Example value: tsys-atm
        user_pwv: Precipitable water vapour for `tsys-atm`, mm.
            Example value: 0.5
        t_ground: Ground temperature, K.
            Example value: 270.0
        t_sky: Atmosphere temperature for `tsys-manual`, K.
            Example value: 260.0
        tau0: Zenith opacity for `tsys-manual`.
            Example value: 0.1
        seed: Random seed of the thermal noise.
            Example value: 11111
        leakage: Polarization leakage amplitude; above 0, an interferometer is simulated in full Stokes.
            Example value: 0.0
        correlator: ALMA's correlator, for its efficiency in the thermal noise.
            Example value: BLC_4x4bit
        graphics: Graphics output.
            Example value: both
        verbose: Verbose logging.
            Example value: false
        overwrite: Replace an existing output file
            Example value: false
        outformat: MeasurementSet format produced by the simulation.
            Example value: msv2
    """
    return _call_casa(simobserve, locals())

def imhead(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    mode: Literal['add', 'del', 'get', 'history', 'list', 'put', 'summary'] = 'summary',
    hdkey: str = '',
    hdvalue: str | bool | float | dict[str, ParameterData] | list[ParameterData] = '',
    verbose: bool = False,
) -> Any:
    """Inspect or update CASA image header metadata.

    CASA's ``imhead``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        mode: Header operation mode.
            Example value: summary
        hdkey: Header keyword to update when mode is put.
        hdvalue: Header value to write for add or put.
        verbose: Verbose logging.
            Example value: false
    """
    return _call_casa(imhead, locals())

_IMSTAT_DEFAULTS: dict[str, Any] = {
    'axes': [],
}

def imstat(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    axes: int | list[int] | tuple[int, ...] = _IMSTAT_DEFAULTS['axes'],
    region: str = '',
    box: str = '',
    chans: str = '',
    stokes: str = '',
    listit: bool = True,
    verbose: bool = True,
    mask: str = '',
    stretch: bool = False,
    logfile: StrPath = '',
    append: bool = True,
    algorithm: str = 'classic',
    fence: float = -1.0,
    center: str = 'mean',
    lside: bool = True,
    zscore: float = -1.0,
    maxiter: int = -1,
    clmethod: str = 'auto',
    niter: int = 3,
) -> Any:
    """Compute CASA image statistics over optional pixel, region, and channel selections.

    CASA's ``imstat``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        axes: Pixel axes to compute statistics over; [] means every axis.
            Example value: []
        region: Restrict the image to a region file or region expression.
            Example value: target.crtf
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        listit: Print the statistics and bounding box to the log.
            Example value: true
        verbose: Verbose logging.
            Example value: false
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        logfile: Fit log output.
        append: Append to logfile.
            Example value: true
        algorithm: Statistics algorithm: biweight, chauvenet, classic, fit-half or hinges-fences, minimum match, in any case.
            Example value: classic
        fence: Outlier fence.
            Example value: -1.0
        center: Center of the fit-half statistics algorithm: mean, median or zero, by minimum match of three letters for the mean and median and one for zero.
            Example value: mean
        lside: Use left side for fit-half.
            Example value: true
        zscore: Z-score cutoff.
            Example value: -1.0
        maxiter: Maximum iterations.
            Example value: -1
        clmethod: How the classic algorithm computes its statistics: auto, tiled or framework, by first letter, in any case.
            Example value: auto
        niter: Maximum biweight iterations; a negative value makes the fast, simple computation.
            Example value: 3
    """
    return _call_casa(imstat, locals())

_IMMOMENTS_DEFAULTS: dict[str, Any] = {
    'moments': [0],
}

def immoments(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    moments: int | list[int] | tuple[int, ...] = _IMMOMENTS_DEFAULTS['moments'],
    axis: int | str = 'spectral',
    region: str = '',
    box: str = '',
    chans: str = '',
    stokes: str = '',
    mask: str = '',
    includepix: float | list[float] | tuple[float, ...] = -1,
    excludepix: float | list[float] | tuple[float, ...] = -1,
    outfile: StrPath = '',
    stretch: bool = False,
    *,
    overwrite: bool = False,
) -> Any:
    """Create CASA-style image moment maps

    CASA's ``immoments``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        moments: CASA moment numbers: -1 mean spectrum, 0 integrated value, 1 intensity-weighted coordinate, 2 intensity-weighted dispersion, 3 median intensity
            Example value: [0]
        axis: Zero-based moment axis or CASA name such as spectral, RA, Dec or Stokes.
            Example value: spectral
        region: Restrict the image to a region file or region expression.
            Example value: target.crtf
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        includepix: Inclusive range of pixel values to include: [min, max] in either order; one value b is [-|b|, |b|]; -1 includes all.
            Example value: [0.002, 100.0]
        excludepix: Range of pixel values to exclude, [min, max]; -1 excludes none.
            Example value: [-0.1, 0.1]
        outfile: Write the output image to this path.
            Example value: result.image
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(immoments, locals())

def exportfits(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    fitsimage: StrPath = '',
    velocity: bool = False,
    optical: bool = False,
    bitpix: int = -32,
    minpix: float = 0,
    maxpix: float = -1,
    overwrite: bool = False,
    dropstokes: bool = False,
    stokeslast: bool = True,
    history: bool = True,
    dropdeg: bool = False,
) -> Any:
    """Export CASA images to FITS

    CASA's ``exportfits``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        fitsimage: Output FITS path
        velocity: Write spectral axis as velocity where possible
            Example value: false
        optical: Use the optical velocity convention rather than the radio one.
            Example value: false
        bitpix: Bits per pixel: -32 for floating point, 16 for scaled integers.
            Example value: -32
        minpix: Minimum pixel value of 16-bit scaling; a minpix above maxpix finds both from the data.
            Example value: 0
        maxpix: Maximum pixel value of 16-bit scaling.
            Example value: -1
        overwrite: Replace an existing output file
            Example value: false
        dropstokes: Drop the Stokes axis.
            Example value: false
        stokeslast: Put the Stokes axis last in the FITS header.
            Example value: true
        history: Write the image history to the FITS file.
            Example value: true
        dropdeg: Drop the degenerate axes from the output.
            Example value: false
    """
    return _call_casa(exportfits, locals())

_MSTRANSFORM_DEFAULTS: dict[str, Any] = {
    'tileshape': [0],
}

def mstransform(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    outputvis: StrPath = '',
    createmms: bool = False,
    separationaxis: str = 'auto',
    numsubms: str | int = 'auto',
    tileshape: list[int] | tuple[int, ...] = _MSTRANSFORM_DEFAULTS['tileshape'],
    field: str = '',
    spw: str = '',
    scan: str = '',
    antenna: str = '',
    correlation: str = '',
    timerange: str = '',
    intent: str = '',
    array: str = '',
    uvrange: str = '',
    observation: str | int = '',
    feed: str = '',
    datacolumn: str = 'corrected',
    realmodelcol: bool = False,
    keepflags: bool = True,
    usewtspectrum: bool = False,
    combinespws: bool = False,
    chanaverage: bool = False,
    chanbin: int | list[int] | tuple[int, ...] = 1,
    hanning: bool = False,
    regridms: bool = False,
    mode: str = 'channel',
    nchan: int = -1,
    start: ParameterData = 0,
    width: ParameterData = 1,
    nspw: int = 1,
    interpolation: str = 'linear',
    phasecenter: ParameterData = '',
    restfreq: str = '',
    outframe: str = '',
    veltype: str = 'radio',
    preaverage: bool = False,
    timeaverage: bool = False,
    timebin: str = '0s',
    timespan: str | list[str] | tuple[str, ...] = '',
    maxuvwdistance: float = 0.0,
    docallib: bool = False,
    callib: StrPath = '',
    douvcontsub: bool = False,
    fitspw: str = '',
    fitorder: int = 0,
    want_cont: bool = False,
    denoising_lib: bool = True,
    nthreads: int = 1,
    niter: int = 1,
    disableparallel: bool = False,
    ddistart: int = -1,
    taql: str = '',
    monolithic_processing: bool = False,
    reindex: bool = True,
    *,
    outformat: Literal['msv2', 'msv4'] = 'msv2',
) -> Any:
    """Materialize a selected MeasurementSet into a new output MS.

    CASA's ``mstransform``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        outputvis: Output MeasurementSet path.
        createmms: Write a multi-MS rather than one MeasurementSet.
            Example value: false
        separationaxis: Axis a multi-MS is partitioned along.
            Example value: 'auto'
        numsubms: Number of sub-MeasurementSets in a multi-MS: 'auto' or a count.
            Example value: 'auto'
        tileshape: Tile shape of the output data columns.
            Example value: [0]
        field: CASA field selection for MeasurementSet transforms.
            Example value: 0
        spw: CASA spw selection for MeasurementSet transforms.
            Example value: 0:5~12
        scan: CASA scan selection for MeasurementSet transforms.
        antenna: CASA antenna selection for MeasurementSet transforms.
        correlation: CASA correlation product selection with optional spectral-window qualifiers.
            Example value: XX,YY
        timerange: CASA timerange selection for MeasurementSet transforms.
            Example value: 09:00:00~09:30:00
        intent: Intent selector.
        array: CASA subarray selection by ARRAY_ID.
            Example value: 0
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        feed: CASA feed IDs and feed pair selection.
            Example value: 0
        datacolumn: Visibility data column used by the surface.
            Example value: data
        realmodelcol: Write a virtual MODEL column as a real one.
            Example value: false
        keepflags: Preserve rows that are fully flagged in the selected output.
            Example value: true
        usewtspectrum: Create WEIGHT_SPECTRUM and SIGMA_SPECTRUM in the output.
            Example value: false
        combinespws: Combine the selected spectral windows into one.
            Example value: false
        chanaverage: Average chanbin channels into one.
            Example value: false
        chanbin: Channel-averaging width as a single integer or a per-SPW integer list.
            Example value: 2
        hanning: Hanning-smooth the spectra.
            Example value: false
        regridms: Regrid the spectral axis.
            Example value: false
        mode: How the regridded spectral axis is given: 'channel', 'velocity', 'frequency' or 'channel_b'.
            Example value: 'channel'
        nchan: Number of channels of the regridded spectral axis; -1 for all.
            Example value: -1
        start: First channel number, frequency, or velocity of the regridded spectral axis.
            Example value: 0
        width: Channel width in input channels, frequency, or velocity units.
            Example value: 1
        nspw: Number of spectral windows the regridded axis is split into.
            Example value: 1
        interpolation: Interpolation the spectral regridding uses.
            Example value: 'linear'
        phasecenter: FIELD row number or CASA direction measure for the output spectral frame.
        restfreq: Rest frequency used for velocity-style cube axes
        outframe: Reference frame of the regridded spectral axis; empty keeps the input's.
            Example value: ''
        veltype: Velocity definition: 'radio' or 'optical'.
            Example value: 'radio'
        preaverage: Average channels before regridding to wider ones.
            Example value: false
        timeaverage: Average in time over timebin.
            Example value: false
        timebin: Averaging time bin, a time quantity as CASA writes it.
            Example value: '0s'
        timespan: Let time averages span 'scan', 'state' or both.
            Example value: ''
        maxuvwdistance: Largest UVW change, in metres, a time average may span.
            Example value: 0.0
        docallib: Apply calibration from callib on the fly.
            Example value: false
        callib: CASA callibrary file describing the calibration-table chain
        douvcontsub: Subtract the continuum, as uvcontsub does.
            Example value: false
        fitspw: Fit SPW selector.
        fitorder: Polynomial fit order.
            Example value: 0
        want_cont: Write the continuum fit rather than the subtracted data.
            Example value: false
        denoising_lib: Fit the continuum with the GSL denoising library.
            Example value: true
        nthreads: Threads for the continuum fit.
            Example value: 1
        niter: Iterations of the continuum's re-weighted linear fit.
            Example value: 1
        disableparallel: CASA's internal control of parallel processing.
            Example value: false
        ddistart: CASA's internal first data-description id.
            Example value: -1
        taql: TaQL expression that selects rows.
            Example value: ''
        monolithic_processing: CASA's internal control of multi-MS processing.
            Example value: false
        reindex: Re-index the output's subtable ids from zero.
            Example value: true
        outformat: MeasurementSet format written by the transform.
            Example value: msv2
    """
    return _call_casa(mstransform, locals())

def split(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    outputvis: StrPath = '',
    keepmms: bool = True,
    field: str | int = '',
    spw: str | int = '',
    scan: str | int = '',
    antenna: str | int = '',
    correlation: str | list[str] = '',
    timerange: str = '',
    intent: str = '',
    array: str | int = '',
    uvrange: str = '',
    observation: str | int = '',
    feed: str | int = '',
    datacolumn: str = 'corrected',
    keepflags: bool = True,
    width: int | str | list[int] | tuple[int, ...] = 1,
    timebin: str = '0s',
    combine: str | list[str] | tuple[str, ...] = '',
    *,
    msselect: str = '',
    outformat: Literal['msv2', 'msv4'] = 'msv2',
) -> Any:
    """Create a selected MeasurementSet subset, equivalent to CASA split.

    CASA's ``split``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        outputvis: Output MeasurementSet path.
        keepmms: Preserve MMS structure.
            Example value: true
        field: CASA field selection for MeasurementSet transforms.
            Example value: 0
        spw: CASA spw selection for MeasurementSet transforms.
            Example value: 0:5~12
        scan: CASA scan selection for MeasurementSet transforms.
        antenna: CASA antenna selection for MeasurementSet transforms.
        correlation: CASA correlation product selection with optional spectral-window qualifiers.
            Example value: XX,YY
        timerange: CASA timerange selection for MeasurementSet transforms.
            Example value: 09:00:00~09:30:00
        intent: Intent selector.
        array: CASA subarray selection by ARRAY_ID.
            Example value: 0
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        feed: CASA feed IDs and feed pair selection.
            Example value: 0
        datacolumn: Visibility data column used by the surface.
            Example value: data
        keepflags: Preserve rows that are fully flagged in the selected output.
            Example value: true
        width: Channel-averaging width as an integer, numeric string, or per-SPW integer list.
            Example value: 1
        timebin: Averaging time bin, a time quantity as CASA writes it.
            Example value: '0s'
        combine: Let time averages span scan, field or state boundaries.
            Example value: ''
        msselect: Raw TaQL WHERE expression to AND with the structured selectors
        outformat: MeasurementSet format written by the transform.
            Example value: msv2
    """
    return _call_casa(split, locals())

def hanningsmooth(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    outputvis: StrPath = '',
    keepmms: bool = True,
    field: str = '',
    spw: str = '',
    scan: str = '',
    antenna: str = '',
    correlation: str = '',
    timerange: str = '',
    intent: str = '',
    array: str = '',
    uvrange: str = '',
    observation: str | int = '',
    feed: str = '',
    smooth_spw: str | int | list[int] = '',
    datacolumn: str = 'all',
    *,
    outformat: Literal['msv2', 'msv4'] = 'msv2',
) -> Any:
    """Apply Hanning smoothing to selected MeasurementSet spectra.

    CASA's ``hanningsmooth``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        outputvis: Output MeasurementSet path.
        keepmms: Preserve MMS structure.
            Example value: true
        field: CASA field selection for MeasurementSet transforms.
            Example value: 0
        spw: CASA spw selection for MeasurementSet transforms.
            Example value: 0:5~12
        scan: CASA scan selection for MeasurementSet transforms.
        antenna: CASA antenna selection for MeasurementSet transforms.
        correlation: CASA correlation product selection with optional spectral-window qualifiers.
            Example value: XX,YY
        timerange: CASA timerange selection for MeasurementSet transforms.
            Example value: 09:00:00~09:30:00
        intent: Intent selector.
        array: CASA subarray selection by ARRAY_ID.
            Example value: 0
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        feed: CASA feed IDs and feed pair selection.
            Example value: 0
        smooth_spw: Spectral windows to smooth among those selected by spw.
            Example value: 0
        datacolumn: Visibility data column used by the surface.
            Example value: data
        outformat: MeasurementSet format written by the transform.
            Example value: msv2
    """
    return _call_casa(hanningsmooth, locals())

_APPLYCAL_DEFAULTS: dict[str, Any] = {
    'gaintable': [],
    'gainfield': [],
    'interp': [],
    'spwmap': [],
    'calwt': [True],
}

def applycal(
    vis: StrPath = '',
    field: str = '',
    spw: str = '',
    intent: str = '',
    selectdata: bool = True,
    timerange: str = '',
    uvrange: str | float | list[str] = '',
    antenna: str = '',
    scan: str = '',
    observation: str | int = '',
    msselect: str = '',
    docallib: bool = False,
    callib: str = '',
    gaintable: StrPath | list[StrPath] | tuple[StrPath, ...] = _APPLYCAL_DEFAULTS['gaintable'],
    gainfield: str | list[str] | tuple[str, ...] = _APPLYCAL_DEFAULTS['gainfield'],
    interp: str | list[str] | tuple[str, ...] = _APPLYCAL_DEFAULTS['interp'],
    spwmap: list[int] | list[list[int]] = _APPLYCAL_DEFAULTS['spwmap'],
    calwt: bool | list[bool] | tuple[bool, ...] = _APPLYCAL_DEFAULTS['calwt'],
    parang: bool = False,
    applymode: Literal['', 'calflag', 'calflagstrict', 'calonly', 'flagonly', 'flagonlystrict', 'trial'] = '',
    flagbackup: bool = True,
    *,
    output: StrPath = '',
    overwrite: bool = False,
    format: Literal['json', 'text'] = 'text',
    array: str = '',
) -> Any:
    """Apply one or more calibration tables to a MeasurementSet.

    CASA's ``applycal``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        intent: Intent selector.
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        timerange: CASA time selection passed to the MeasurementSet parser as literal text.
            Example value: 09:00:00~09:30:00
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        antenna: Applycal antenna selector text.
        scan: Applycal scan selector text.
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        msselect: Applycal msselect selector text.
        docallib: Apply calibration from callib on the fly.
            Example value: false
        callib: Calibration library path supplied verbatim to applycal.
        gaintable: Calibration tables to apply.
            Example value: ['bandpass.cal']
        gainfield: Field selection of the solutions to apply from each gain table; empty for all.
            Example value: ['']
        interp: Interpolation in time (and frequency) for each gain table; empty for 'linear'.
            Example value: ['linear']
        spwmap: Spectral-window maps per table, read only in traditional applycal.
            Example value: [0]
        calwt: Calibrate the weights as well, one flag per gain table or one for all.
            Example value: [True]
        parang: Apply the parallactic-angle P Jones term during calibration
            Example value: false
        applymode: How the calibration applies to data and flags; empty for 'calflag'.
            Example value: ''
        flagbackup: Create a flagmanager backup before mutating flags.
            Example value: true
        output: Optional destination for a calibration task report.
        overwrite: Replace an existing output file
            Example value: false
        format: Execution report format
            Example value: text
        array: Comma-separated ARRAY_ID integers
    """
    return _call_casa(applycal, locals())

_GAINCAL_DEFAULTS: dict[str, Any] = {
    'smodel': [],
    'rmsthresh': [],
    'gaintable': [],
    'gainfield': [],
    'interp': [],
    'spwmap': [],
}

def gaincal(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    caltable: StrPath = '',
    field: str = '',
    spw: str = '',
    intent: str = '',
    selectdata: bool = True,
    timerange: str = '',
    uvrange: str | float | list[str] = '',
    antenna: str = '',
    scan: str = '',
    observation: str | int = '',
    msselect: str = '',
    solint: str | float = 'inf',
    combine: str = '',
    preavg: float = -1.0,
    refant: str = '',
    refantmode: Literal['flex', 'strict'] = 'flex',
    minblperant: int = 4,
    minsnr: float = 3.0,
    solnorm: bool = False,
    normtype: Literal['mean', 'median'] = 'mean',
    gaintype: Literal['G', 'GSPLINE', 'K', 'KCROSS', 'T', 'XY+QU', 'XYf+QU'] = 'G',
    smodel: float | list[float] | tuple[float, ...] = _GAINCAL_DEFAULTS['smodel'],
    calmode: Literal['a', 'ap', 'p'] = 'ap',
    solmode: Literal['', 'L1', 'L1R', 'R'] = '',
    rmsthresh: float | list[float] | tuple[float, ...] = _GAINCAL_DEFAULTS['rmsthresh'],
    corrdepflags: bool = False,
    append: bool = False,
    splinetime: float = 3600.0,
    npointaver: int = 3,
    phasewrap: float = 180.0,
    docallib: bool = False,
    callib: StrPath = '',
    gaintable: StrPath | list[StrPath] | tuple[StrPath, ...] = _GAINCAL_DEFAULTS['gaintable'],
    gainfield: str | list[str] | tuple[str, ...] = _GAINCAL_DEFAULTS['gainfield'],
    interp: str | list[str] | tuple[str, ...] = _GAINCAL_DEFAULTS['interp'],
    spwmap: list[list[int] | tuple[int, ...]] | tuple[list[int] | tuple[int, ...], ...] = _GAINCAL_DEFAULTS['spwmap'],
    parang: bool = False,
    *,
    output: StrPath = '',
    overwrite: bool = False,
    format: Literal['json', 'text'] = 'text',
    array: str = '',
) -> Any:
    """Solve antenna gain calibration for a MeasurementSet.

    CASA's ``gaincal``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        intent: Intent selector.
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        timerange: CASA time selection passed to the MeasurementSet parser as literal text.
            Example value: 09:00:00~09:30:00
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        antenna: Applycal antenna selector text.
        scan: Applycal scan selector text.
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        msselect: Applycal msselect selector text.
        solint: Gain solution interval specified as inf, int, a time such as 30s, or seconds as a number.
            Example value: inf
        combine: Data axes a solution interval spans: 'scan', 'field', 'spw', 'obs', comma-separated; empty for none.
            Example value: 'scan'
        preavg: Pre-averaging interval in seconds within a solution interval; -1 for none.
            Example value: -1.0
        refant: Reference antenna name or id for solve workflows
        refantmode: Whether another reference antenna is used where refant has no solution.
            Example value: 'flex'
        minblperant: Minimum unflagged baselines an antenna needs to be solved for
            Example value: 4
        minsnr: Solutions below this SNR are flagged.
            Example value: 3.0
        solnorm: Normalize solved amplitudes to unity average amplitude
            Example value: false
        normtype: How solnorm normalizes the solutions: by their mean or median.
            Example value: 'mean'
        gaintype: Type of gain solution: 'G' per polarization, 'T' polarization-independent, and the others.
            Example value: 'G'
        smodel: Point-source Stokes model [I, Q, U, V] in Jy; empty for the MODEL_DATA column.
            Example value: []
        calmode: Solve for amplitude 'a', phase 'p' or both 'ap'.
            Example value: 'ap'
        solmode: Robust solving: '' for least squares, 'L1', 'R' or 'L1R'.
            Example value: ''
        rmsthresh: RMS thresholds of a robust solve, in iteration order.
            Example value: []
        corrdepflags: Keep solutions when only some correlations are flagged.
            Example value: false
        append: Append the solutions to an existing calibration table.
            Example value: false
        splinetime: Spline timescale, in seconds, of a GSPLINE solve.
            Example value: 3600.0
        npointaver: Points a GSPLINE phase solve averages.
            Example value: 3
        phasewrap: Phase step, in degrees, a GSPLINE solve treats as a wrap.
            Example value: 180.0
        docallib: Apply calibration from callib on the fly.
            Example value: false
        callib: CASA callibrary file describing the calibration-table chain
        gaintable: Calibration tables to apply.
            Example value: ['bandpass.cal']
        gainfield: Field selection of the solutions to apply from each gain table; empty for all.
            Example value: ['']
        interp: Interpolation in time (and frequency) for each gain table; empty for 'linear'.
            Example value: ['linear']
        spwmap: Spectral-window map for each gain table: the window whose solutions each data window takes.
            Example value: [[0, 0, 0, 0]]
        parang: Apply the parallactic-angle P Jones term during calibration
            Example value: false
        output: Optional destination for a calibration task report.
        overwrite: Replace an existing output file
            Example value: false
        format: Execution report format
            Example value: text
        array: Comma-separated ARRAY_ID integers
    """
    return _call_casa(gaincal, locals())

_ACCOR_DEFAULTS: dict[str, Any] = {
    'gaintable': [],
    'gainfield': [],
    'interp': [],
    'spwmap': [],
}

def accor(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    caltable: StrPath = '',
    field: str = '',
    spw: str = '',
    intent: str = '',
    selectdata: bool = True,
    timerange: str = '',
    antenna: str = '',
    scan: str = '',
    observation: str | int = '',
    msselect: str = '',
    solint: str | float = 'inf',
    combine: str = '',
    corrdepflags: bool = False,
    append: bool = False,
    docallib: bool = False,
    callib: StrPath = '',
    gaintable: StrPath | list[StrPath] | tuple[StrPath, ...] = _ACCOR_DEFAULTS['gaintable'],
    gainfield: str | list[str] | tuple[str, ...] = _ACCOR_DEFAULTS['gainfield'],
    interp: str | list[str] | tuple[str, ...] = _ACCOR_DEFAULTS['interp'],
    spwmap: list[list[int] | tuple[int, ...]] | tuple[list[int] | tuple[int, ...], ...] = _ACCOR_DEFAULTS['spwmap'],
    *,
    output: StrPath = '',
    overwrite: bool = False,
    format: Literal['json', 'text'] = 'text',
) -> Any:
    """Normalize sampler amplitudes using antenna autocorrelations.

    CASA's ``accor``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        intent: Intent selector.
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        timerange: CASA time selection passed to the MeasurementSet parser as literal text.
            Example value: 09:00:00~09:30:00
        antenna: Applycal antenna selector text.
        scan: Applycal scan selector text.
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        msselect: Applycal msselect selector text.
        solint: Gain solution interval specified as inf, int, a time such as 30s, or seconds as a number.
            Example value: inf
        combine: Data axes a solution interval spans: 'scan', 'field', 'spw', 'obs', comma-separated; empty for none.
            Example value: 'scan'
        corrdepflags: Keep solutions when only some correlations are flagged.
            Example value: false
        append: Append the solutions to an existing calibration table.
            Example value: false
        docallib: Apply calibration from callib on the fly.
            Example value: false
        callib: CASA callibrary file describing the calibration-table chain
        gaintable: Calibration tables to apply.
            Example value: ['bandpass.cal']
        gainfield: Field selection of the solutions to apply from each gain table; empty for all.
            Example value: ['']
        interp: Interpolation in time (and frequency) for each gain table; empty for 'linear'.
            Example value: ['linear']
        spwmap: Spectral-window map for each gain table: the window whose solutions each data window takes.
            Example value: [[0, 0, 0, 0]]
        output: Optional destination for a calibration task report.
        overwrite: Replace an existing output file
            Example value: false
        format: Execution report format
            Example value: text
    """
    return _call_casa(accor, locals())

_BLCAL_DEFAULTS: dict[str, Any] = {
    'gaintable': [],
    'gainfield': [],
    'interp': [],
    'spwmap': [],
}

def blcal(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    caltable: StrPath = '',
    field: str = '',
    spw: str = '',
    intent: str = '',
    selectdata: bool = True,
    timerange: str = '',
    uvrange: str | float | list[str] = '',
    antenna: str = '',
    scan: str = '',
    observation: str | int = '',
    msselect: str = '',
    solint: str | float = 'inf',
    combine: str = 'scan',
    freqdep: bool = False,
    calmode: Literal['a', 'ap', 'p'] = 'ap',
    solnorm: bool = False,
    gaintable: StrPath | list[StrPath] | tuple[StrPath, ...] = _BLCAL_DEFAULTS['gaintable'],
    gainfield: str | list[str] | tuple[str, ...] = _BLCAL_DEFAULTS['gainfield'],
    interp: str | list[str] | tuple[str, ...] = _BLCAL_DEFAULTS['interp'],
    spwmap: list[list[int] | tuple[int, ...]] | tuple[list[int] | tuple[int, ...], ...] = _BLCAL_DEFAULTS['spwmap'],
    parang: bool = False,
    *,
    output: StrPath = '',
    overwrite: bool = False,
    format: Literal['json', 'text'] = 'text',
) -> Any:
    """Solve per-baseline complex visibility calibration.

    CASA's ``blcal``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        intent: Intent selector.
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        timerange: CASA time selection passed to the MeasurementSet parser as literal text.
            Example value: 09:00:00~09:30:00
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        antenna: Applycal antenna selector text.
        scan: Applycal scan selector text.
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        msselect: Applycal msselect selector text.
        solint: Gain solution interval specified as inf, int, a time such as 30s, or seconds as a number.
            Example value: inf
        combine: Data axes a solution interval spans: 'scan', 'field', 'spw', 'obs', comma-separated; empty for none.
            Example value: 'scan'
        freqdep: Fit separate baseline responses in each selected frequency bin.
            Example value: false
        calmode: Solve for amplitude 'a', phase 'p' or both 'ap'.
            Example value: 'ap'
        solnorm: Normalize solved amplitudes to unity average amplitude
            Example value: false
        gaintable: Calibration tables to apply.
            Example value: ['bandpass.cal']
        gainfield: Field selection of the solutions to apply from each gain table; empty for all.
            Example value: ['']
        interp: Interpolation in time (and frequency) for each gain table; empty for 'linear'.
            Example value: ['linear']
        spwmap: Spectral-window map for each gain table: the window whose solutions each data window takes.
            Example value: [[0, 0, 0, 0]]
        parang: Apply the parallactic-angle P Jones term during calibration
            Example value: false
        output: Optional destination for a calibration task report.
        overwrite: Replace an existing output file
            Example value: false
        format: Execution report format
            Example value: text
    """
    return _call_casa(blcal, locals())

_FRINGEFIT_DEFAULTS: dict[str, Any] = {
    'delaywindow': [],
    'ratewindow': [],
    'gaintable': [],
    'gainfield': [],
    'interp': [],
    'spwmap': [],
    'paramactive': [],
}

def fringefit(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    caltable: StrPath = '',
    field: str = '',
    spw: str = '',
    intent: str = '',
    selectdata: bool = True,
    timerange: str = '',
    uvrange: str | float | list[str] = '',
    antenna: str = '',
    scan: str = '',
    observation: str | int = '',
    msselect: str = '',
    solint: str | float = 'inf',
    combine: str = '',
    refant: str = '',
    minsnr: float = 3.0,
    zerorates: bool = False,
    globalsolve: bool = True,
    niter: int = 100,
    delaywindow: float | list[float] | tuple[float, ...] = _FRINGEFIT_DEFAULTS['delaywindow'],
    ratewindow: float | list[float] | tuple[float, ...] = _FRINGEFIT_DEFAULTS['ratewindow'],
    append: bool = False,
    corrdepflags: bool = False,
    corrcomb: Literal['none', 'stokes', 'parallel'] = 'none',
    docallib: bool = False,
    callib: StrPath = '',
    gaintable: StrPath | list[StrPath] | tuple[StrPath, ...] = _FRINGEFIT_DEFAULTS['gaintable'],
    gainfield: str | list[str] | tuple[str, ...] = _FRINGEFIT_DEFAULTS['gainfield'],
    interp: str | list[str] | tuple[str, ...] = _FRINGEFIT_DEFAULTS['interp'],
    spwmap: list[list[int] | tuple[int, ...]] | tuple[list[int] | tuple[int, ...], ...] = _FRINGEFIT_DEFAULTS['spwmap'],
    paramactive: bool | list[bool] | tuple[bool, ...] = _FRINGEFIT_DEFAULTS['paramactive'],
    concatspws: bool = True,
    parang: bool = False,
    *,
    output: StrPath = '',
    overwrite: bool = False,
    format: Literal['json', 'text'] = 'text',
    array: str = '',
) -> Any:
    """Fit antenna phases, delays and delay rates to VLBI visibilities.

    CASA's ``fringefit``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        intent: Intent selector.
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        timerange: CASA time selection passed to the MeasurementSet parser as literal text.
            Example value: 09:00:00~09:30:00
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        antenna: Applycal antenna selector text.
        scan: Applycal scan selector text.
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        msselect: Applycal msselect selector text.
        solint: Gain solution interval specified as inf, int, a time such as 30s, or seconds as a number.
            Example value: inf
        combine: Data axes a solution interval spans: 'scan', 'field', 'spw', 'obs', comma-separated; empty for none.
            Example value: 'scan'
        refant: Reference antenna name or id for solve workflows
        minsnr: Solutions below this SNR are flagged.
            Example value: 3.0
        zerorates: Store zero delay rates after the fit.
        globalsolve: Refine FFT estimates using all connected baselines.
        niter: Maximum global fringe refinement iterations.
        delaywindow: FFT delay search bounds in nanoseconds.
        ratewindow: FFT delay-rate bounds in seconds per second.
        append: Append the solutions to an existing calibration table.
            Example value: false
        corrdepflags: Keep solutions when only some correlations are flagged.
            Example value: false
        corrcomb: Combine parallel-hand correlations before the solve.
        docallib: Apply calibration from callib on the fly.
            Example value: false
        callib: CASA callibrary file describing the calibration-table chain
        gaintable: Calibration tables to apply.
            Example value: ['bandpass.cal']
        gainfield: Field selection of the solutions to apply from each gain table; empty for all.
            Example value: ['']
        interp: Interpolation in time (and frequency) for each gain table; empty for 'linear'.
            Example value: ['linear']
        spwmap: Spectral-window map for each gain table: the window whose solutions each data window takes.
            Example value: [[0, 0, 0, 0]]
        paramactive: Enable delay, delay rate and dispersion parameters respectively.
        concatspws: Concatenate spectral windows before the fringe FFT.
        parang: Apply the parallactic-angle P Jones term during calibration
            Example value: false
        output: Optional destination for a calibration task report.
        overwrite: Replace an existing output file
            Example value: false
        format: Execution report format
            Example value: text
        array: Comma-separated ARRAY_ID integers
    """
    return _call_casa(fringefit, locals())

def pccor(
    vis: str = '',
    pccor_caltable: str = '',
    refant: str = '',
    timerange: str = 'none',
    scan: str = 'none',
    spw: str = 'none',
    antenna: str = 'none',
    cablecal_correction: bool = False,
    ff_table: str = 'none',
) -> Any:
    """Align VLBI pulse and cable calibration to a reference fringe solution.

    CASA's ``pccor``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        pccor_caltable: Name of the pulse calibration table.
        refant: Reference antenna name or id for solve workflows
        timerange: CASA time selection passed to the MeasurementSet parser as literal text.
            Example value: 09:00:00~09:30:00
        scan: Applycal scan selector text.
        spw: Applycal spw selector text.
            Example value: 0:5~12
        antenna: Applycal antenna selector text.
        cablecal_correction: Add the measured cable delay to pulse calibration.
        ff_table: Precomputed reference fringe table, or none to run fringefit.
    """
    return _call_casa(pccor, locals())

def appendantab(
    vis: str = '',
    outvis: str = '',
    antab: str = '',
    overwrite: bool = False,
    append_tsys: bool = True,
    append_gc: bool = True,
) -> Any:
    """Import ANTAB temperatures and gain curves into a copied MeasurementSet.

    CASA's ``appendantab``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        outvis: Name of the copy to receive ANTAB calibration.
        antab: Input ANTAB text containing temperature and gain records.
        overwrite: Replace an existing output file
            Example value: false
        append_tsys: Import measured system temperatures into SYSCAL.
        append_gc: Import station gain polynomials into GAIN_CURVE.
    """
    return _call_casa(appendantab, locals())

_BANDPASS_DEFAULTS: dict[str, Any] = {
    'smodel': [],
    'gaintable': [],
    'gainfield': [],
    'interp': [],
    'spwmap': [],
}

def bandpass(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    caltable: StrPath = '',
    field: str = '',
    spw: str = '',
    intent: str = '',
    selectdata: bool = True,
    timerange: str = '',
    uvrange: str | float | list[str] = '',
    antenna: str = '',
    scan: str = '',
    observation: str | int = '',
    msselect: str = '',
    solint: str | float = 'inf',
    combine: str = 'scan',
    refant: str = '',
    minblperant: int = 4,
    minsnr: float = 3.0,
    solnorm: bool = False,
    bandtype: Literal['B', 'BPOLY'] = 'B',
    smodel: float | list[float] | tuple[float, ...] = _BANDPASS_DEFAULTS['smodel'],
    corrdepflags: bool = False,
    append: bool = False,
    fillgaps: int = 0,
    degamp: int = 3,
    degphase: int = 3,
    visnorm: bool = False,
    maskcenter: int = 0,
    maskedge: int = 5,
    docallib: bool = False,
    callib: StrPath = '',
    gaintable: StrPath | list[StrPath] | tuple[StrPath, ...] = _BANDPASS_DEFAULTS['gaintable'],
    gainfield: str | list[str] | tuple[str, ...] = _BANDPASS_DEFAULTS['gainfield'],
    interp: str | list[str] | tuple[str, ...] = _BANDPASS_DEFAULTS['interp'],
    spwmap: list[list[int] | tuple[int, ...]] | tuple[list[int] | tuple[int, ...], ...] = _BANDPASS_DEFAULTS['spwmap'],
    parang: bool = False,
    *,
    output: StrPath = '',
    overwrite: bool = False,
    format: Literal['json', 'text'] = 'text',
    array: str = '',
) -> Any:
    """Solve bandpass calibration for a MeasurementSet.

    CASA's ``bandpass``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        field: CASA field selector.
            Example value: 0
        spw: Comma-separated SPECTRAL_WINDOW_ID integers
            Example value: 0,2
        intent: Intent selector.
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        timerange: Inclusive TIME range in MJD seconds
            Example value: 5184000000~5184003600
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        antenna: Comma-separated antenna ids matched against ANTENNA1/ANTENNA2
        scan: Comma-separated scan numbers
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        msselect: Raw TaQL WHERE expression to AND with the structured selectors
        solint: Gain solution interval specified as inf, int, a time such as 30s, or seconds as a number.
            Example value: inf
        combine: Data axes a solution interval spans: 'scan', 'field', 'spw', 'obs', comma-separated; empty for none.
            Example value: 'scan'
        refant: Reference antenna name or id for solve workflows
        minblperant: Minimum unflagged baselines an antenna needs to be solved for
            Example value: 4
        minsnr: Solutions below this SNR are flagged.
            Example value: 3.0
        solnorm: Normalize solved amplitudes to unity average amplitude
            Example value: false
        bandtype: Bandpass solution type: channelized 'B' or polynomial 'BPOLY'.
            Example value: 'B'
        smodel: Point-source Stokes model [I, Q, U, V] in Jy; empty for the MODEL_DATA column.
            Example value: []
        corrdepflags: Keep solutions when only some correlations are flagged.
            Example value: false
        append: Append the solutions to an existing calibration table.
            Example value: false
        fillgaps: Largest gap, in channels, filled by interpolation in a bandpass.
            Example value: 0
        degamp: Polynomial degree of a BPOLY bandpass's amplitude
            Example value: 3
        degphase: Polynomial degree of a BPOLY bandpass's phase
            Example value: 3
        visnorm: Normalize the data before the bandpass solve.
            Example value: false
        maskcenter: Channels at the window center a BPOLY fit excludes.
            Example value: 0
        maskedge: Percentage of channels at each window edge a BPOLY fit excludes.
            Example value: 5
        docallib: Apply calibration from callib on the fly.
            Example value: false
        callib: CASA callibrary file describing the calibration-table chain
        gaintable: Calibration tables to apply.
            Example value: ['bandpass.cal']
        gainfield: Field selection of the solutions to apply from each gain table; empty for all.
            Example value: ['']
        interp: Interpolation in time (and frequency) for each gain table; empty for 'linear'.
            Example value: ['linear']
        spwmap: Spectral-window map for each gain table: the window whose solutions each data window takes.
            Example value: [[0, 0, 0, 0]]
        parang: Apply the parallactic-angle P Jones term during calibration
            Example value: false
        output: Optional destination for a calibration task report.
        overwrite: Replace an existing output file
            Example value: false
        format: Execution report format
            Example value: text
        array: Comma-separated ARRAY_ID integers
    """
    return _call_casa(bandpass, locals())

_FLUXSCALE_DEFAULTS: dict[str, Any] = {
    'reference': [],
    'transfer': [],
    'refspwmap': [-1],
}

def fluxscale(
    vis: StrPath = '',
    caltable: StrPath = '',
    fluxtable: StrPath = '',
    reference: str | list[str] | tuple[str, ...] = _FLUXSCALE_DEFAULTS['reference'],
    transfer: str | list[str] | tuple[str, ...] = _FLUXSCALE_DEFAULTS['transfer'],
    listfile: str = '',
    append: bool = False,
    refspwmap: int | list[int] | tuple[int, ...] = _FLUXSCALE_DEFAULTS['refspwmap'],
    gainthreshold: float = -1.0,
    antenna: str = '',
    timerange: str = '',
    scan: str = '',
    incremental: bool = False,
    fitorder: int = 1,
    display: bool = False,
    *,
    output: StrPath = '',
    overwrite: bool = False,
    format: Literal['json', 'text'] = 'text',
) -> Any:
    """Scale gain solutions using reference calibrator fields.

    CASA's ``fluxscale``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        caltable: Gain table fluxscale reads, solved for the reference and transfer fields.
            Example value: 'gain.cal'
        fluxtable: Flux-scaled gain table fluxscale writes.
            Example value: 'flux.cal'
        reference: Fields whose flux densities are known.
            Example value: ['3C286']
        transfer: Fields whose flux densities are derived; empty for all the others.
            Example value: []
        listfile: Text file that receives the derived flux densities; empty for none.
            Example value: ''
        append: Append fluxscale's solutions to an existing flux table.
            Example value: false
        refspwmap: Reference window for each spectral window; [-1] for none.
            Example value: [-1]
        gainthreshold: Fraction from the median outside which gain amplitudes are excluded; -1 for none.
            Example value: -1.0
        antenna: CASA antenna (baseline) selection, exact text
            Example value: ea05
        timerange: CASA time selection, exact text
            Example value: 09:00:00~09:30:00
        scan: Syntax-preserving numeric scan selection
            Example value: 1
        incremental: Write incremental correction factors instead of absolute transfer gains
            Example value: false
        fitorder: Polynomial order of the spectral-index fit across spectral windows.
            Example value: 1
        display: Plot the fitted flux-density spectra.
            Example value: false
        output: Optional destination for a calibration task report.
        overwrite: Replace an existing output file
            Example value: false
        format: Execution report format
            Example value: text
    """
    return _call_casa(fluxscale, locals())

def uvsub(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    reverse: bool = False,
) -> Any:
    """Subtract or restore the current visibility model in corrected data.

    CASA's ``uvsub``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        reverse: Add the visibility model back to corrected data.
            Example value: True
    """
    return _call_casa(uvsub, locals())

def ft(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    field: str = '',
    spw: str = '',
    timerange: str = '',
    uvrange: str = '',
    antenna: str = '',
    scan: str = '',
    observation: str = '',
    intent: str = '',
    model: str | list[str] = '',
    nterms: int = 1,
    reffreq: str = '',
    complist: StrPath = '',
    incremental: bool = False,
    usescratch: bool = False,
) -> Any:
    """Predict model visibilities from component lists and model images.

    CASA's ``ft``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        timerange: CASA time selection passed to the MeasurementSet parser as literal text.
            Example value: 09:00:00~09:30:00
        uvrange: UV range selector.
        antenna: Applycal antenna selector text.
        scan: Applycal scan selector text.
        observation: Observation selection applied to every MeasurementSet
            Example value: 1
        intent: Intent selector.
        model: A model image name or a list of model image names.
        nterms: Number of Taylor terms.
            Example value: 1
        reffreq: Reference frequency.
        complist: Component list.
        incremental: Write incremental correction factors instead of absolute transfer gains
            Example value: false
        usescratch: Write MODEL_DATA.
            Example value: false
    """
    return _call_casa(ft, locals())

_SETJY_DEFAULTS: dict[str, Any] = {
    'polindex': [],
    'polangle': [],
    'fluxdict': {},
}

def setjy(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    field: str = '',
    spw: str = '',
    selectdata: bool = False,
    timerange: str | list[str] | tuple[str, ...] = '',
    scan: str | list[str] | tuple[str, ...] = '',
    intent: str = '',
    observation: str | int = '',
    scalebychan: bool = True,
    standard: Literal['Perley-Taylor 95', 'Butler-JPL-Horizons 2010', 'Perley-Butler 2010', 'Stevens-Reynolds 2016', 'Perley-Taylor 99', 'Perley-Butler 2013', 'Perley 90', 'Scaife-Heald 2012', 'manual', 'Butler-JPL-Horizons 2012', 'Perley-Butler 2017', 'fluxscale', 'Baars'] = 'Perley-Butler 2017',
    model: str = '',
    listmodels: bool = False,
    fluxdensity: float | list[float] | tuple[float, ...] = -1,
    spix: float | list[float] | tuple[float, ...] = 0.0,
    reffreq: str = '1GHz',
    polindex: list[float] | tuple[float, ...] = _SETJY_DEFAULTS['polindex'],
    polangle: list[float] | tuple[float, ...] = _SETJY_DEFAULTS['polangle'],
    rotmeas: float = 0.0,
    fluxdict: Mapping[str, ParameterData] = _SETJY_DEFAULTS['fluxdict'],
    useephemdir: bool = False,
    interpolation: Literal['nearest', 'linear', 'spline', '', 'cubic'] = 'nearest',
    usescratch: bool = True,
    ismms: bool = False,
) -> Any:
    """Populate a calibrator visibility model with setjy.

    CASA's ``setjy``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        timerange: CASA flagdata timerange selector.
            Example value: 09:00:00~09:30:00
        scan: CASA flagdata scan selector.
        intent: Intent selector.
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        scalebychan: Evaluate calibrator flux density per channel.
        standard: Flux density standard for the calibrator model.
        model: Input image or calibrator model name.
        listmodels: List available calibrator model images.
        fluxdensity: Manual Stokes I, Q, U and V flux densities in Jy.
        spix: Spectral index and curvature coefficients.
        reffreq: Reference frequency.
        polindex: Coefficients of the fractional linear polarization.
        polangle: Coefficients of the linear polarization angle in radians.
        rotmeas: Rotation measure in rad/m².
        fluxdict: Flux dictionary returned by fluxscale with incremental disabled.
        useephemdir: Use the ephemeris position for a Solar System calibrator.
        interpolation: Time interpolation of calibrator flux coefficients.
        usescratch: Write MODEL_DATA.
            Example value: false
        ismms: Allow an empty local selection while processing a Multi-MS.
    """
    return _call_casa(setjy, locals())

_UVMODELFIT_DEFAULTS: dict[str, Any] = {
    'sourcepar': [1.0, 0.0, 0.0],
    'varypar': [],
}

def uvmodelfit(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    field: str = '',
    spw: str = '',
    selectdata: bool = True,
    timerange: str = '',
    uvrange: str | float | list[str] = '',
    antenna: str = '',
    scan: str = '',
    msselect: str = '',
    niter: int = 5,
    comptype: Literal['P', 'G', 'D'] = 'P',
    sourcepar: float | list[float] | tuple[float, ...] = _UVMODELFIT_DEFAULTS['sourcepar'],
    varypar: bool | list[bool] | tuple[bool, ...] = _UVMODELFIT_DEFAULTS['varypar'],
    outfile: StrPath = '',
) -> Any:
    """Fit a single sky component to selected visibilities.

    CASA's ``uvmodelfit``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        timerange: CASA time selection passed to the MeasurementSet parser as literal text.
            Example value: 09:00:00~09:30:00
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        antenna: Applycal antenna selector text.
        scan: Applycal scan selector text.
        msselect: Applycal msselect selector text.
        niter: Visibility model fitting iteration limit.
        comptype: Single component shape.
        sourcepar: Initial model flux, direction offsets and optional ellipse.
        varypar: Which parameters the solver may vary.
        outfile: Optional fitted component-list table.
            Example value: fitted.cl
    """
    return _call_casa(uvmodelfit, locals())

def clearcal(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    field: str = '',
    spw: str = '',
    intent: str = '',
    addmodel: bool = False,
) -> Any:
    """Initialize or reset scratch visibility columns.

    CASA's ``clearcal``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        intent: Intent selector.
        addmodel: Create MODEL_DATA column.
            Example value: false
    """
    return _call_casa(clearcal, locals())

def delmod(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    otf: bool = True,
    field: str = '',
    scr: bool = False,
) -> Any:
    """Remove scratch or virtual model visibilities.

    CASA's ``delmod``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        otf: Delete OTF model.
            Example value: true
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        scr: Delete scratch model.
            Example value: false
    """
    return _call_casa(delmod, locals())

_GENCAL_DEFAULTS: dict[str, Any] = {
    'parameter': [],
}

def gencal(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    caltable: StrPath = '',
    caltype: Literal['', 'amp', 'antpos', 'antposvla', 'eff', 'eop', 'evlagain', 'gc', 'gceff', 'jyperk', 'mbd', 'opac', 'ph', 'rq', 'sbd', 'swp/rq', 'swpow', 'swpwts', 'tecim', 'tsys'] = '',
    infile: str = '',
    endpoint: str = 'asdm',
    timeout: int = 180,
    retry: int = 3,
    retry_wait_time: int = 5,
    ant_pos_time_limit: int = 0,
    spw: str = '',
    antenna: str = '',
    pol: str = '',
    parameter: float | list[float] | tuple[float, ...] = _GENCAL_DEFAULTS['parameter'],
    uniform: bool = True,
    *,
    output: StrPath = '',
    overwrite: bool = False,
    format: Literal['json', 'text'] = 'text',
    gaincurve_table: StrPath = '',
) -> Any:
    """Generate a calibration table such as antpos, gceff, or opac.

    CASA's ``gencal``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        caltype: Type of calibration gencal specifies.
            Example value: 'amp'
        infile: File some calibration types read: weather, EOP or a Jy/K table.
            Example value: ''
        endpoint: ALMA Jy/K database query endpoint.
            Example value: 'asdm'
        timeout: Seconds the antenna-position web service has to answer.
            Example value: 180
        retry: Number of attempts to contact the ALMA Jy/K database.
            Example value: 3
        retry_wait_time: Seconds between requests to the antenna-position web service.
            Example value: 5
        ant_pos_time_limit: Days before or after the observation an antenna-position correction may come from.
            Example value: 0
        spw: Comma-separated SPECTRAL_WINDOW_ID integers
            Example value: 0,2
        antenna: Comma-separated antenna ids matched against ANTENNA1/ANTENNA2
        pol: Polarizations the calibration applies to; empty for all.
            Example value: ''
        parameter: Values of the calibration, per antenna, window and polarization as caltype defines.
            Example value: [2.0]
        uniform: Take one Jy/K factor for every antenna.
            Example value: true
        output: Optional destination for a calibration task report.
        overwrite: Replace an existing output file
            Example value: false
        format: Execution report format
            Example value: text
        gaincurve_table: Optional gaincurve input table for gceff.
    """
    return _call_casa(gencal, locals())

_PLOTMS_DEFAULTS: dict[str, Any] = {
    'customsymbol': [],
    'plotrange': [],
    'callib': [],
}

def plotms(
    vis: StrPath = '',
    caltable: StrPath = '',
    gridrows: int = 1,
    gridcols: int = 1,
    rowindex: int = 0,
    colindex: int = 0,
    plotindex: int = 0,
    xaxis: Literal['parangle', 'baseline', 'delay', 'antenna position', 'swp', 'u', 'tec', 'ant-parang', 'gamp', 'Antenna1', 'UVdist', 'WeightSpectrum', 'Baseline', 'flag', 'Real', 'switchedpower', 'timeint', 'WtSp', 'Ant-Elevation', 'GainReal', 'time_interval', 'uvdist_l', 'GainAmp', 'ant1', 'flagrow', 'Wt', 'Velocity', 'opac', 'Feed2', 'corr', 'imaginary', 'gainamp', 'Vwave', 'wwave', 'Frequency', 'observation', 'feed1', 'ant-azimuth', 'rate', 'Elevation', 'Intent', 'Row', 'swpower', 'antpos', 'ant-elevation', 'antenna', 'v', 'V', 'interval', 'sigmaspectrum', 'DelayRate', 'tsys', 'gainphase', 'Ant-Parangle', 'imag', 'Radial Velocity', 'UVwave', 'Observation', 'Poln', 'W', 'timeinterval', 'Channel', 'snr', 'SNR', 'frequency', 'Interval', 'uvdistl', 'disp', 'Imag', 'dispdelay', 'Feed1', 'rho', 'Ant-RA', 'delayrate', 'spgain', 'Antenna', 'Uwave', 'SigmaSpectrum', 'Azimuth', 'Scan', 'Tsys', 'polarization', 'intent', 'phase', 'amp', 'ant-parangle', 'SigmaSp', 'freq', 'wt*amp', 'channel', 'uwave', 'Flag', 'correlation', 'FlagRow', 'TEC', 'SwPower', 'GainPhase', 'GainImag', 'ant-parallacticangle', 'real', 'Time', 'weight', 'antenna2', 'gainimag', 'gimag', 'Antenna2', 'spw', 'gphase', 'Opac', 'parang', 'Amp', 'ant-ra', 'Sigma', 'amplitude', 'Ant-DEC', 'HourAngle', 'U', 'row', 'Wt*Amp', 'gainreal', 'chan', 'Field', 'DispDelay', 'hourang', 'vwave', 'radialvelocity', 'sigma', 'Antenna Position', 'Delay', 'uvwave', 'vel', 'uvdist', 'velocity', 'hourangle', 'poln', 'ant2', 'Phase', 'azimuth', 'Corr', 'parallacticangle', 'weightspectrum', 'Ant-Azimuth', 'wtsp', '', 'Distance', 'opacity', 'antenna1', 'feed2', 'sigmasp', 'time', 'w', 'wt', 'field', 'greal', 'elevation', 'del', 'ant', 'ant-dec', 'Spw', 'scan', 'Wwave', 'ParAngle'] = '',
    xdatacolumn: Literal['model', 'corrected', 'data-model_vector', 'data-model', 'corrected/model_vector', 'residual', 'corrected-model', 'data/model', 'data/model_scalar', 'float', 'corrected/model_scalar', 'corrected/model', '', 'corrected-model_vector', 'data-model_scalar', 'corrected-model_scalar', 'data', 'data/model_vector'] = '',
    xframe: Literal['icrs', 'azelgeo', 'b1950', 'galactic', '', 'j2000'] = '',
    xinterp: Literal['', 'nearest', 'cubic spline', 'spline'] = '',
    yaxis: str | list[str] | tuple[str, ...] = '',
    ydatacolumn: str | list[str] | tuple[str, ...] = '',
    yframe: str | list[str] | tuple[str, ...] = '',
    yinterp: str | list[str] | tuple[str, ...] = '',
    yaxislocation: str | list[str] | tuple[str, ...] = '',
    selectdata: bool = True,
    field: str = '',
    spw: str = '',
    timerange: str = '',
    uvrange: str = '',
    antenna: str = '',
    scan: str = '',
    correlation: str = '',
    polarization: str = '',
    antpos: str = '',
    array: str = '',
    observation: str = '',
    intent: str = '',
    feed: str = '',
    msselect: str = '',
    averagedata: bool = True,
    avgchannel: str = '',
    avgtime: str = '',
    avgscan: bool = False,
    avgfield: bool = False,
    avgbaseline: bool = False,
    avgantenna: bool = False,
    avgspw: bool = False,
    scalar: bool = False,
    transform: bool = True,
    freqframe: Literal['LSRK', 'CMB', 'GALACTO', 'GEO', 'TOPO', 'LSRD', 'LGROUP', 'BARY', ''] = '',
    restfreq: str = '',
    veldef: Literal['RADIO', 'OPTICAL', 'TRUE'] = 'RADIO',
    phasecenter: str = '',
    extendflag: bool = False,
    extcorr: bool = False,
    extchannel: bool = False,
    iteraxis: Literal['baseline', 'Baseline', 'corr', 'antpos', 'antenna', 'Poln', 'AntPos', 'Antenna', 'Scan', 'polarization', 'correlation', 'Time', 'spw', 'Field', 'poln', 'Corr', '', 'time', 'field', 'Spw', 'scan'] = '',
    xselfscale: bool = False,
    yselfscale: bool = False,
    xsharedaxis: bool = False,
    ysharedaxis: bool = False,
    customsymbol: bool | list[bool] | tuple[bool, ...] = _PLOTMS_DEFAULTS['customsymbol'],
    symbolshape: str | list[str] | tuple[str, ...] = 'autoscaling',
    symbolsize: int | list[int] | tuple[int, ...] = 2,
    symbolcolor: str | list[str] | tuple[str, ...] = '0000ff',
    symbolfill: str | list[str] | tuple[str, ...] = 'fill',
    symboloutline: bool | list[bool] | tuple[bool, ...] = False,
    coloraxis: Literal['baseline', 'Antenna1', 'Baseline', 'ant1', 'corr', 'observation', 'Intent', 'antpos', 'Observation', 'Poln', 'Channel', 'AntPos', 'Scan', 'polarization', 'intent', 'channel', 'correlation', 'Time', 'antenna2', 'Antenna2', 'spw', 'chan', 'Field', 'poln', 'ant2', 'Corr', '', 'antenna1', 'time', 'field', 'Spw', 'scan'] = '',
    customflaggedsymbol: bool | list[bool] | tuple[bool, ...] = False,
    flaggedsymbolshape: str | list[str] | tuple[str, ...] = 'circle',
    flaggedsymbolsize: int | list[int] | tuple[int, ...] = 2,
    flaggedsymbolcolor: str | list[str] | tuple[str, ...] = 'ff0000',
    flaggedsymbolfill: str | list[str] | tuple[str, ...] = 'fill',
    flaggedsymboloutline: bool | list[bool] | tuple[bool, ...] = False,
    xconnector: Literal['', 'none', 'line', 'step'] = '',
    timeconnector: bool = False,
    plotrange: float | list[float] | tuple[float, ...] = _PLOTMS_DEFAULTS['plotrange'],
    title: str = '',
    titlefont: int = 0,
    xlabel: str = '',
    xaxisfont: int = 0,
    ylabel: str = '',
    yaxisfont: int = 0,
    showmajorgrid: bool = False,
    majorwidth: int = 1,
    majorstyle: Literal['none', 'dot', 'solid', 'dash', ''] = '',
    majorcolor: str = 'B0B0B0',
    showminorgrid: bool = False,
    minorwidth: int = 1,
    minorstyle: Literal['none', 'dot', 'solid', 'dash', ''] = '',
    minorcolor: str = 'D0D0D0',
    showlegend: bool = False,
    legendposition: Literal['exteriorRight', 'lowerRight', 'exteriorTop', 'exteriorLeft', 'lowerLeft', 'upperRight', 'upperLeft', 'exteriorBottom', ''] = '',
    plotfile: StrPath = '',
    expformat: Literal['pdf', 'jpg', 'png', 'txt', 'ps', ''] = '',
    verbose: bool = True,
    exprange: Literal['', 'current', 'all'] = '',
    highres: bool = False,
    dpi: int = -1,
    width: int = -1,
    height: int = -1,
    overwrite: bool = False,
    showgui: bool = True,
    clearplots: bool = True,
    callib: str | list[str] | tuple[str, ...] = _PLOTMS_DEFAULTS['callib'],
    headeritems: str = '',
    showatm: bool = False,
    showtsky: bool = False,
    showimage: bool = False,
    colorizeoverlay: bool = False,
) -> Any:
    """Plot selected MeasurementSet or calibration table data.

    CASA's ``plotms``: its parameters, defaults and return value.
    Only CASA's defaults are accepted for ``plotindex``, ``extendflag``,
    ``extcorr``, ``extchannel``, ``clearplots`` where CASA reads them (see
    #1032).

    Parameters:
        vis: Input MS or CalTable (blank for none)
            Example value: observation.ms
        caltable: Input calibration table.
        gridrows: Number of subplot rows
        gridcols: Number of subplot columns
        rowindex: Row location of the plot (0-based)
        colindex: Column location of the plot (0-based)
        plotindex: Index to address a subplot (0-based)
        xaxis: Plot x-axis (blank for default/current)
        xdatacolumn: Data column to use for x-axis (blank for default/current). Note that unspecified residuals are complex (vector) differences or ratios.
        xframe: Coordinate frame to use for x-axis
        xinterp: Interpolation method for x-axis
        yaxis: Plot y-axis (blank for default/current)
        ydatacolumn: Data column to use for y-axis (blank for default/current). Note that unspecified residuals are complex (vector) differences or ratios.
        yframe: Coordinate frame to use for y-axis
        yinterp: Interpolation method for y-axis
        yaxislocation: Location of the y-axis (blank for default: left)
        selectdata: Enable data selection parameters
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        timerange: Time range (blank for all)
            Example value: 09:00:00~09:30:00
        uvrange: UV range (blank for all)
        antenna: Baseline/antenna names or ids (blank for all)
        scan: Scan numbers (blank for all)
        correlation: Correlations/polarizations (blank for all)
        polarization: Polarizations (blank for all)
        antpos: Antenna positions (blank for all)
        array: (Sub)array numbers (blank for all)
        observation: Observation IDs (blank for all)
        intent: Observing intent (blank for all)
        feed: Feed numbers (blank for all)
        msselect: MSSelection TaQL string (blank for none)
        averagedata: Enable data averaging parameters
        avgchannel: Average over channel (blank = False, otherwise value in channels)
        avgtime: Average over time (blank = False, otherwise value in seconds)
        avgscan: Permit time averaging across scan boundaries
            Example value: false
        avgfield: Permit time averaging across field boundaries
            Example value: false
        avgbaseline: Average across selected baselines
            Example value: false
        avgantenna: Form per-antenna averages across contributing baselines
            Example value: false
        avgspw: Average across selected spectral windows
            Example value: false
        scalar: Use scalar averaging instead of vector averaging
            Example value: false
        transform: Enable data transformations
        freqframe: The frame in which to render frequency and velocity axes
        restfreq: Rest frequency to use for velocity conversions
        veldef: The definition in which to render velocity
        phasecenter: The direction coordinates of the desired center
        extendflag: Extend flagging to other data points not plotted
        extcorr: Extend flags based on correlation
        extchannel: Extend flags based on channel
        iteraxis: The axis over which to iterate
        xselfscale: Use per-panel X bounds on iterated plots
            Example value: false
        yselfscale: Use per-panel Y bounds on iterated plots
            Example value: false
        xsharedaxis: Force a shared X axis across iterated panels
            Example value: false
        ysharedaxis: Force a shared Y axis across iterated panels
            Example value: false
        customsymbol: Enable custom symbol(s) for unflagged points
        symbolshape: Shape of plotted unflagged symbols
        symbolsize: Size of plotted unflagged symbols
        symbolcolor: Color (name or hex code) of plotted unflagged symbols
        symbolfill: Fill type of plotted unflagged symbols
        symboloutline: Outline plotted unflagged symbols
        coloraxis: Selects data axis for colorizing
        customflaggedsymbol: Enable custom symbol(s) for flagged points
        flaggedsymbolshape: Shape of plotted flagged symbols
        flaggedsymbolsize: Size of plotted flagged symbols
        flaggedsymbolcolor: Color (name or hex code) of plotted flagged symbols
        flaggedsymbolfill: Fill type of plotted flagged symbols
        flaggedsymboloutline: Outline plotted flagged symbols
        xconnector: Set connector for data points (blank="none"; "line","step")
        timeconnector: Connect points by time rather than x-axis
        plotrange: The axes limits to use [x0,x1,y0,y1].
        title: Title at top of plot
        titlefont: Font size for plot title
        xlabel: Text for horizontal x-axis. Blank for default.
        xaxisfont: Font size for x-axis label
        ylabel: Text for vertical y-axis. Blank for default.
        yaxisfont: Font size for y-axis label
        showmajorgrid: Show major grid lines
            Example value: false
        majorwidth: Line width in pixels of major grid lines
        majorstyle: Major grid line style
        majorcolor: Color (name or hex code) of major grid lines
        showminorgrid: Show minor grid lines
            Example value: false
        minorwidth: Line width in pixels of minor grid lines
        minorstyle: Minor grid line style
        minorcolor: Color (name or hex code) of minor grid lines
        showlegend: Show a legend for grouped series
            Example value: false
        legendposition: Legend position, default upperRight.
        plotfile: Name of plot file to save automatically
        expformat: Export format type. If not provided, plotfile extension will be used to determine type.
        verbose: Include metadata in text export
        exprange: Range of iteration plots to export, one plotfile per page. Multipage pdf exports are not supported.
        highres: Use high resolution
        dpi: DPI of exported plot
        width: Width in pixels of exported plot
        height: Height in pixels of exported plot
        overwrite: Replace an existing output file
            Example value: false
        showgui: Request an interactive plot display in addition to any file output.
        clearplots: Remove any existing plots so new ones can replace them.
        callib: Calibration library string or filename for on-the-fly calibration.
        headeritems: Comma-separated list of pre-defined page header items.
        showatm: Compute and overlay the atmospheric transmission curve
        showtsky: Compute and overlay the sky temperature curve instead of transmission
        showimage: also show the atmospheric curve for the image sideband (in black)
        colorizeoverlay: Colorize the curve overlay using coloraxis
    """
    return _call_casa(plotms, locals())

_FLAGDATA_DEFAULTS: dict[str, Any] = {
    'clipminmax': [],
}

def flagdata(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    mode: Literal['antint', 'clip', 'elevation', 'extend', 'list', 'manual', 'manualflag', 'quack', 'rflag', 'shadow', 'summary', 'tfcrop', 'unflag'] = 'manual',
    autocorr: bool = False,
    inpfile: str | list[str] = '',
    reason: str | list[str] = 'any',
    tbuff: float | list[float] = 0.0,
    spw: str | list[str] = '',
    field: str | list[str] = '',
    antenna: str | list[str] = '',
    uvrange: str | list[str] = '',
    timerange: str | list[str] = '',
    correlation: str = '',
    scan: str | list[str] = '',
    intent: str | list[str] = '',
    array: str | list[str] = '',
    observation: str | int = '',
    feed: str | list[str] = '',
    clipminmax: float | list[float] | tuple[float, ...] = _FLAGDATA_DEFAULTS['clipminmax'],
    datacolumn: ParameterData = 'DATA',
    clipoutside: bool | list[bool] = True,
    channelavg: bool | list[bool] = False,
    chanbin: int | list[int] = 1,
    timeavg: bool | list[bool] = False,
    timebin: str = '0s',
    clipzeros: bool = False,
    quackinterval: float | list[float] = 1.0,
    quackmode: str | list[str] = 'beg',
    quackincrement: bool | list[bool] = False,
    tolerance: float = 0.0,
    addantenna: str | dict[str, ParameterData] = '',
    lowerlimit: ParameterData = 0.0,
    upperlimit: ParameterData = 90.0,
    ntime: str | float = 'scan',
    combinescans: bool = False,
    timecutoff: float = 4.0,
    freqcutoff: float = 3.0,
    timefit: str = 'line',
    freqfit: str = 'poly',
    maxnpieces: int = 7,
    flagdimension: str = 'freqtime',
    usewindowstats: str = 'none',
    halfwin: int = 1,
    extendflags: bool = True,
    winsize: ParameterData = 3,
    timedev: ParameterData | Literal['', 'none'] = '',
    freqdev: ParameterData | Literal['', 'none'] = '',
    timedevscale: float = 5.0,
    freqdevscale: float = 5.0,
    spectralmax: float = 1000000.0,
    spectralmin: float = 0.0,
    antint_ref_antenna: str = '',
    minchanfrac: float = 0.6,
    verbose: bool = False,
    extendpols: ParameterData = True,
    growtime: float = 50.0,
    growfreq: float = 50.0,
    growaround: bool = False,
    flagneartime: bool = False,
    flagnearfreq: bool = False,
    minrel: float = 0.0,
    maxrel: float = 1.0,
    minabs: int = 0,
    maxabs: int = -1,
    spwchan: bool = False,
    spwcorr: bool = False,
    basecnt: bool = False,
    fieldcnt: bool = False,
    name: str = 'Summary',
    action: Literal['', 'apply', 'calculate', 'none'] = 'apply',
    display: str = '',
    flagbackup: bool = True,
    savepars: bool = False,
    cmdreason: str = '',
    outfile: str = '',
    overwrite: bool = True,
    writeflags: bool = True,
) -> Any:
    """Run native CASA-style MeasurementSet flagging.

    CASA's ``flagdata``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        mode: Flagging mode.
            Example value: summary
        autocorr: Flag only the autocorrelations of the selection.
            Example value: false
        inpfile: File, files or list of flag commands to apply in list mode.
            Example value: ''
        reason: Select list-mode flag commands by their reason.
            Example value: 'any'
        tbuff: Time buffer in seconds that pads each flag command's time range.
            Example value: 0.0
        spw: CASA flagdata spw selector.
            Example value: 0:5~12
        field: CASA flagdata field selector.
            Example value: 0
        antenna: CASA flagdata antenna selector.
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        timerange: CASA flagdata timerange selector.
            Example value: 09:00:00~09:30:00
        correlation: CASA flagging agent correlation selection.
            Example value: XX
        scan: CASA flagdata scan selector.
        intent: CASA flagdata intent selector.
        array: CASA subarray selection by ARRAY_ID.
            Example value: 0
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        feed: CASA feed IDs and feed pair selection.
            Example value: 0
        clipminmax: Two values define the closed clipping range. Other lengths leave the range unset.
            Example value: []
        datacolumn: Visibility data column selected by the clip, tfcrop and rflag agents.
            Example value: 'DATA'
        clipoutside: Flag samples outside the closed clip range when true, or inside it when false.
            Example value: true
        channelavg: Average selected channels before clipping or TFCrop.
            Example value: false
        chanbin: Channel averaging width for clipping or TFCrop.
            Example value: 1
        timeavg: Average baseline integrations before clipping or TFCrop.
            Example value: false
        timebin: Averaging time bin, a time quantity as CASA writes it.
            Example value: '0s'
        clipzeros: Flag exact zero amplitudes in clip mode.
            Example value: false
        quackinterval: Quack interval in seconds.
            Example value: 0
        quackmode: Which part of each scan quack flags, as CASA names it: 'beg' its first quackinterval, 'endb' its last, 'end' all but its last, 'tail' all but its first.
            Example value: beg
        quackincrement: Quack successive intervals, taking existing flags into account.
            Example value: false
        tolerance: Shadowing in metres that shadow mode tolerates.
            Example value: 0.0
        addantenna: Antennas, from a file or dictionary, that shadow mode adds.
            Example value: ''
        lowerlimit: Lowest elevation, in degrees, that elevation mode keeps.
            Example value: 0.0
        upperlimit: Highest elevation, in degrees, that elevation mode keeps.
            Example value: 90.0
        ntime: Visibility iterator time chunk: 'scan', a duration string, or seconds.
            Example value: 'scan'
        combinescans: Let the automatic modes' time chunks span scans.
            Example value: false
        timecutoff: TFCrop time cutoff in robust sigma units.
            Example value: 4.0
        freqcutoff: TFCrop frequency cutoff in robust sigma units.
            Example value: 3.0
        timefit: Fit tfcrop makes along time: 'line' or 'poly'.
            Example value: 'line'
        freqfit: Fit tfcrop makes along frequency: 'line' or 'poly'.
            Example value: 'poly'
        maxnpieces: Number of pieces in tfcrop's piecewise polynomial fits.
            Example value: 7
        flagdimension: Directions tfcrop flags along: 'freq', 'time', 'freqtime' or 'timefreq'.
            Example value: 'freqtime'
        usewindowstats: Sliding-window statistics tfcrop adds: 'none', 'sum', 'std' or 'both'.
            Example value: 'none'
        halfwin: Half-width of tfcrop's sliding window.
            Example value: 1
        extendflags: Run post-extension after automatic flagging.
            Example value: false
        winsize: Number of time steps in rflag's sliding window.
            Example value: 3
        timedev: Explicit RFlag time threshold.
        freqdev: Explicit RFlag spectral threshold.
        timedevscale: Factor that scales rflag's time-deviation threshold.
            Example value: 5.0
        freqdevscale: Factor that scales rflag's frequency-deviation threshold.
            Example value: 5.0
        spectralmax: rflag flags a whole spectrum whose deviation exceeds this.
            Example value: 1000000.0
        spectralmin: rflag flags a whole spectrum whose deviation is below this.
            Example value: 0.0
        antint_ref_antenna: Antenna whose baselines antint mode examines.
            Example value: ''
        minchanfrac: Fraction of flagged channels at which antint flags an integration.
            Example value: 0.6
        verbose: Verbose logging.
            Example value: false
        extendpols: Extend flags across correlations.
            Example value: false
        growtime: Percentage of flagged time at which extend mode flags a whole channel.
            Example value: 50.0
        growfreq: Percentage of flagged channels at which extend mode flags a whole time step.
            Example value: 50.0
        growaround: Extend flags to points mostly surrounded by flags.
            Example value: false
        flagneartime: Flag the time steps either side of each flagged one.
            Example value: false
        flagnearfreq: Flag the channels either side of each flagged one.
            Example value: false
        minrel: Smallest flagged fraction a summary entry reports.
            Example value: 0.0
        maxrel: Largest flagged fraction a summary entry reports.
            Example value: 1.0
        minabs: Smallest flag count a summary entry reports.
            Example value: 0
        maxabs: Largest flag count a summary entry reports; -1 for no limit.
            Example value: -1
        spwchan: Report flags per spectral window and channel in the summary.
            Example value: false
        spwcorr: Report flags per spectral window and correlation in the summary.
            Example value: false
        basecnt: Report flags per baseline in the summary.
            Example value: false
        fieldcnt: Break the summary down per field.
            Example value: false
        name: Name the summary's dictionary carries.
            Example value: 'Summary'
        action: CASA's flagdata action: 'apply' writes the flags, 'calculate' computes them without writing, 'none' or '' does neither.
            Example value: apply
        display: Show data or reports while flagging: '', 'data', 'report' or 'both'.
            Example value: ''
        flagbackup: Create a flagmanager backup before mutating flags.
            Example value: true
        savepars: Save the flag commands to FLAG_CMD or to outfile.
            Example value: false
        cmdreason: Reason saved with the flag commands.
            Example value: ''
        outfile: File that receives the saved flag commands; empty for the FLAG_CMD table.
            Example value: flags.txt
        overwrite: Let savepars replace an existing command file.
            Example value: true
        writeflags: Internal flag-write argument. Flagdata derives persistence from action.
            Example value: true
    """
    return _call_casa(flagdata, locals())

def flagmanager(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    mode: Literal['delete', 'list', 'rename', 'restore', 'save'] = 'list',
    versionname: str = '',
    oldname: str = '',
    comment: str = '',
    merge: Literal['and', 'or', 'replace'] = 'replace',
) -> Any:
    """Manage MeasurementSet flag-version snapshots.

    CASA's ``flagmanager``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        mode: Flag-version operation.
            Example value: list
        versionname: Target flag-version name.
        oldname: Existing flag-version name for rename.
        comment: Comment stored with saved or renamed versions.
        merge: Merge policy for save and restore operations.
            Example value: replace
    """
    return _call_casa(flagmanager, locals())

_IMPBCOR_DEFAULTS: dict[str, Any] = {
    'pbimage': [],
}

def impbcor(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    pbimage: StrPath | NDArray[floating] | list[ParameterData] | tuple[ParameterData, ...] = _IMPBCOR_DEFAULTS['pbimage'],
    outfile: StrPath = '',
    overwrite: bool = False,
    box: str = '',
    region: StrPath | Mapping[str, ParameterData] = '',
    chans: str = '',
    stokes: str = '',
    mask: str = '',
    mode: str = 'divide',
    cutoff: float = -1.0,
    stretch: bool = False,
) -> Any:
    """Apply primary-beam correction to a CASA or FITS image

    CASA's ``impbcor``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        pbimage: Primary-beam image name or floating-point pixel array
        outfile: Write the output image to this path.
            Example value: result.image
        overwrite: Replace an existing output file
            Example value: false
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        region: CRTF text, region file, or casacore region record.
            Example value: target.crtf
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        mode: Correction mode
            Example value: divide
        cutoff: Primary-beam cutoff for division or multiplication
            Example value: -1.0
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
    """
    return _call_casa(impbcor, locals())

def impv(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    outfile: StrPath = '',
    mode: str = 'coords',
    start: str | list[float] | tuple[float, float] | list[str] | tuple[str, str] = '',
    end: str | list[float] | tuple[float, float] | list[str] | tuple[str, str] = '',
    center: str | list[float] | tuple[float, float] | list[str] | tuple[str, str] = '',
    length: float | str | Mapping[str, ParameterData] = '',
    pa: str | Mapping[str, ParameterData] = '',
    width: int | str | Mapping[str, ParameterData] = 1,
    unit: str = 'arcsec',
    overwrite: bool = False,
    region: StrPath | Mapping[str, ParameterData] = '',
    chans: str = '',
    stokes: str = '',
    mask: str = '',
    stretch: bool = False,
) -> Any:
    """Extract a CASA-style position-velocity image

    CASA's ``impv``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        outfile: Write the output image to this path.
            Example value: result.image
        mode: How the slice is given: by start and end, or by center, length and position angle.
            Example value: coords
        start: Cube-axis start channel, frequency, or velocity
        end: End pixel coordinate
        center: Center of the slice in the direction plane, given with length and pa.
            Example value: ['14:35:00', '-30.00.00']
        length: Length of the slice in the direction plane, given with center and pa.
            Example value: 30arcsec
        pa: Position angle of the slice, north through east, given with center and length.
            Example value: 45deg
        width: Odd averaging width in pixels or an angular width.
            Example value: 1
        unit: Angular unit of the output's offset axis.
            Example value: arcsec
        overwrite: Replace an existing output file
            Example value: false
        region: CASA region text, image region name, or a region record. Direction-axis cropping is refused.
            Example value: target.crtf
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
    """
    return _call_casa(impv, locals())

_IMSUBIMAGE_DEFAULTS: dict[str, Any] = {
    'keepaxes': [],
}

def imsubimage(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    outfile: StrPath = '',
    box: str = '',
    region: str = '',
    chans: str = '',
    stokes: str = '',
    mask: str = '',
    dropdeg: bool = False,
    overwrite: bool = False,
    verbose: bool = True,
    stretch: bool = False,
    keepaxes: int | list[int] | tuple[int, ...] = _IMSUBIMAGE_DEFAULTS['keepaxes'],
) -> Any:
    """Extract a CASA-style image section

    CASA's ``imsubimage``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        outfile: Write the output image to this path.
            Example value: result.image
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        region: Restrict the image to a region file or region expression.
            Example value: target.crtf
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        dropdeg: Drop the degenerate axes from the output.
            Example value: false
        overwrite: Replace an existing output file
            Example value: false
        verbose: Verbose logging.
            Example value: false
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        keepaxes: Degenerate axes to keep when dropdeg drops the others.
            Example value: []
    """
    return _call_casa(imsubimage, locals())

def imtrans(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    outfile: StrPath = '',
    order: str | int | list[str] = '',
) -> Any:
    """Permute and reverse CASA image axes

    CASA's ``imtrans``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        outfile: Write the output image to this path.
            Example value: result.image
        order: Input axes in output order. String forms can reverse axes with a minus prefix.
            Example value: 1-20
    """
    return _call_casa(imtrans, locals())

def immath(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    mode: Literal['evalexpr', 'lpoli', 'pola', 'poli', 'spix', 'tpoli'] = 'evalexpr',
    outfile: StrPath = 'immath_results.im',
    expr: str = 'IM0',
    varnames: str | list[str] | tuple[str, ...] = '',
    sigma: str = '0.0mJy/beam',
    polithresh: str = '',
    mask: str = '',
    region: str = '',
    box: str = '',
    chans: str = '',
    stokes: str = '',
    stretch: bool = False,
    imagemd: str = '',
    prec: str = 'float',
    *,
    overwrite: bool = False,
) -> Any:
    """Evaluate mathematical expressions and spectral or polarization operations on images

    CASA's ``immath``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        mode: Image math: an expression, a spectral index, or a polarization angle or intensity.
            Example value: evalexpr
        outfile: Write the output image to this path.
            Example value: result.image
        expr: Expression such as IM0 * IM1 or IM0 / IM1
        varnames: Names the expression gives the input images, in their order.
            Example value: ['line', 'cont']
        sigma: Noise standard deviation for debiasing polarized intensity.
            Example value: 0.0mJy/beam
        polithresh: Linearly polarized intensity below which the polarization angle masks pixels.
            Example value: 0.1mJy/beam
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        region: Restrict the image to a region file or region expression.
            Example value: target.crtf
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        imagemd: Image whose header metadata the output copies.
            Example value: line.image
        prec: Output pixel precision for evalexpr and spix: float or double, minimum match.
            Example value: float
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(immath, locals())

_IMREGRID_DEFAULTS: dict[str, Any] = {
    'axes': [-1],
    'shape': [-1],
}

def imregrid(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    template: StrPath | Mapping[str, ParameterData] = 'get',
    output: StrPath = '',
    asvelocity: bool = True,
    axes: int | list[int] | tuple[int, ...] = _IMREGRID_DEFAULTS['axes'],
    shape: int | list[int] | tuple[int, ...] = _IMREGRID_DEFAULTS['shape'],
    interpolation: Literal['linear', 'nearest', 'cubic'] = 'linear',
    decimate: int = 10,
    replicate: bool = False,
    overwrite: bool = False,
) -> Any:
    """Regrid a CASA image onto a template image

    CASA's ``imregrid``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        template: Template CASA image path, get selector, or coordinate and shape record
        output: Output CASA image path
        asvelocity: Regrid the spectral axis in velocity rather than frequency.
            Example value: true
        axes: Pixel axes to regrid; [-1] regrids them all.
            Example value: [-1]
        shape: Output image shape; [-1] takes the template's along the regridded axes.
            Example value: [-1]
        interpolation: Spectral interpolation mode for cube gridding
            Example value: linear
        decimate: Decimation factor of the coordinate grid computation.
            Example value: 10
        replicate: Replicate the image rather than regrid it.
            Example value: false
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(imregrid, locals())

def feather(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    highres: StrPath = '',
    lowres: StrPath = '',
    sdfactor: float = 1.0,
    effdishdiam: float = -1.0,
    lowpassfiltersd: bool = False,
    *,
    overwrite: bool = True,
) -> Any:
    """Combine high-resolution and low-resolution images in the Fourier domain

    CASA's ``feather``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        highres: High-resolution CASA image path
        lowres: Low-resolution CASA image path
        sdfactor: Single-dish scaling factor
            Example value: 1.0
        effdishdiam: Effective single-dish diameter in metres; a negative value keeps the image's beam.
            Example value: -1.0
        lowpassfiltersd: Filter the single-dish image's high spatial frequencies out.
            Example value: false
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(feather, locals())

_IMPORTFITS_DEFAULTS: dict[str, Any] = {
    'defaultaxesvalues': [],
    'beam': [],
}

def importfits(
    fitsimage: StrPath = '',
    imagename: StrPath = '',
    whichrep: int = 0,
    whichhdu: int = -1,
    zeroblanks: bool = True,
    overwrite: bool = False,
    defaultaxes: bool = False,
    defaultaxesvalues: ParameterData | list[ParameterData] | tuple[ParameterData, ...] = _IMPORTFITS_DEFAULTS['defaultaxesvalues'],
    beam: str | list[str] | tuple[str, ...] = _IMPORTFITS_DEFAULTS['beam'],
) -> Any:
    """Import a FITS image into a CASA image

    CASA's ``importfits``: its parameters, defaults and return value.

    Parameters:
        fitsimage: Input FITS image path
        imagename: Output CASA image prefix
            Example value: result.image
        whichrep: Coordinate representation to read when the FITS image has several.
            Example value: 0
        whichhdu: HDU to read when the FITS file holds several images; -1 reads the first.
            Example value: -1
        zeroblanks: Set blanked pixels to zero rather than NaN.
            Example value: true
        overwrite: Replace an existing output file
            Example value: false
        defaultaxes: Add CASA's default four axes where the FITS image lacks them.
            Example value: false
        defaultaxesvalues: Values of the degenerate axes defaultaxes adds.
            Example value: ['19h30m00', '-02d30m00', '88.5GHz', 'Q']
        beam: Restoring beam to set: major axis, minor axis and position angle.
            Example value: ['0.35arcsec', '0.24arcsec', '25deg']
    """
    return _call_casa(importfits, locals())

def msconvert(
    *,
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] | object = _UNSET,
    outputvis: StrPath | object = _UNSET,
    outformat: Literal['', 'msv2', 'msv4'] | object = _UNSET,
    datagroups: str | list[str] | tuple[str, ...] | object = _UNSET,
    partitionscheme: Literal['FIELD_ID', 'SCAN_NUMBER'] | list[Literal['FIELD_ID', 'SCAN_NUMBER']] | tuple[Literal['FIELD_ID', 'SCAN_NUMBER'], ...] | object = _UNSET,
    withpointing: bool | object = _UNSET,
    padding: Literal['flagged', 'omitted'] | object = _UNSET,
    chunks: list[int] | tuple[int, ...] | object = _UNSET,
    codec: Literal['blosc', 'none', 'zstd'] | object = _UNSET,
    nthreads: int | object = _UNSET,
    overwrite: bool | object = _UNSET,
) -> TaskCompletion:
    """Convert between MeasurementSet v2 and MSv4, in either direction.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        outputvis: Output MeasurementSet path.
        outformat: Format of the converted MeasurementSet: msv2 or msv4.
            Example value: msv4
        datagroups: Data groups to convert. Empty selects the active groups and reports omitted flag snapshots.
            Example value: []
        partitionscheme: MSv2 into MSv4: further keys the MSv2 is partitioned by, as XRADIO's partition_scheme.
            Example value: []
        withpointing: MSv4 output: convert the pointing, as XRADIO's with_pointing.
            Example value: true
        padding: MSv2 output: what a grid cell no acquisition filled becomes.
            Example value: flagged
        chunks: MSv4 output: chunk shape [time, baseline, frequency, polarization]; empty for XRADIO's default.
            Example value: []
        codec: MSv4 output: compression of the visibilities, flags and weights.
            Example value: blosc
        nthreads: MSv4 output: partitions converted at once; 0 for as many as the cores and the memory allow.
            Example value: 0
        overwrite: Replace an existing output file
            Example value: false
    """
    return _run("msconvert", _explicit(locals(), ('vis', 'outputvis', 'outformat', 'datagroups', 'partitionscheme', 'withpointing', 'padding', 'chunks', 'codec', 'nthreads', 'overwrite')))

_SIMANALYZE_DEFAULTS: dict[str, Any] = {
    'imsize': [0, 0],
    'mask': [],
    'outertaper': [],
}

def simanalyze(
    project: str = 'sim',
    image: bool = True,
    imagename: str = 'default',
    skymodel: StrPath = '',
    vis: str = 'default',
    modelimage: str = '',
    imsize: int | list[int] | tuple[int, ...] = _SIMANALYZE_DEFAULTS['imsize'],
    imdirection: str = '',
    cell: str | list[str] | tuple[str, ...] = '',
    interactive: bool = False,
    niter: int = 0,
    threshold: str = '0.1mJy',
    weighting: Literal['briggs', 'briggsabs', 'briggsbwtaper', 'natural', 'radial', 'superuniform', 'uniform'] = 'natural',
    mask: str | list[str] | tuple[str, ...] = _SIMANALYZE_DEFAULTS['mask'],
    outertaper: str | list[str] | tuple[str, ...] = _SIMANALYZE_DEFAULTS['outertaper'],
    pbcor: bool = True,
    stokes: str = 'I',
    featherimage: str = '',
    analyze: bool = False,
    showuv: bool = True,
    showpsf: bool = True,
    showmodel: bool = True,
    showconvolved: bool = False,
    showclean: bool = True,
    showresidual: bool = False,
    showdifference: bool = True,
    showfidelity: bool = True,
    graphics: Literal['', 'both', 'file', 'none', 'screen'] = 'both',
    verbose: bool = False,
    overwrite: bool = True,
    dryrun: bool = False,
    logfile: str = '',
) -> Any:
    """Image and analyze a simulated observation: CASA's simanalyze

    CASA's ``simanalyze``: its parameters, defaults and return value.
    Only CASA's defaults are accepted for ``interactive`` where CASA reads
    them (see #980).

    Parameters:
        project: Project: its directory and the first part of every file's name.
            Example value: sim
        image: CASA simanalyze image.
        imagename: CASA simanalyze imagename.
            Example value: result.image
        skymodel: Sky model image: a CASA image or FITS file.
            Example value: model.fits
        vis: CASA simanalyze vis.
            Example value: observation.ms
        modelimage: CASA simanalyze modelimage.
        imsize: CASA simanalyze imsize.
        imdirection: CASA simanalyze imdirection.
        cell: CASA simanalyze cell.
        interactive: Interactive clean.
            Example value: false
        niter: Minor-cycle iteration budget; ignored when Dirty Only is enabled
            Example value: 0
        threshold: Absolute CLEAN threshold in Jy/beam; ignored when Dirty Only is enabled
            Example value: 0.0Jy
        weighting: Visibility weighting policy
            Example value: natural
        mask: Clean mask of usemask='user': a mask image, CRTF regions, or a list of them; empty to clean everywhere.
            Example value: 'box[[100pix,100pix],[150pix,150pix]]'
        outertaper: CASA simanalyze outertaper.
        pbcor: Write mosaic primary-beam-corrected image products
            Example value: false
        stokes: Stokes selector.
            Example value: I
        featherimage: CASA simanalyze featherimage.
        analyze: CASA simanalyze analyze.
        showuv: CASA simanalyze showuv.
        showpsf: CASA simanalyze showpsf.
        showmodel: CASA simanalyze showmodel.
        showconvolved: CASA simanalyze showconvolved.
        showclean: CASA simanalyze showclean.
        showresidual: CASA simanalyze showresidual.
        showdifference: CASA simanalyze showdifference.
        showfidelity: CASA simanalyze showfidelity.
        graphics: Graphics output.
            Example value: both
        verbose: Verbose logging.
            Example value: false
        overwrite: Replace an existing output file
            Example value: false
        dryrun: CASA simanalyze dryrun.
        logfile: CASA simanalyze logfile.
    """
    return _call_casa(simanalyze, locals())

_TSDIMAGING_DEFAULTS: dict[str, Any] = {
    'infiles': [],
    'imsize': [],
}

def tsdimaging(
    infiles: StrPath | list[StrPath] | tuple[StrPath, ...] = _TSDIMAGING_DEFAULTS['infiles'],
    outfile: StrPath = '',
    overwrite: bool = False,
    field: str | list[str] | tuple[str, ...] = '',
    spw: str | list[str] | tuple[str, ...] = '',
    antenna: str | list[str] | tuple[str, ...] = '',
    scan: str | list[str] | tuple[str, ...] = '',
    intent: str | list[str] | tuple[str, ...] = 'OBSERVE_TARGET#ON_SOURCE',
    timerange: str | list[str] | tuple[str, ...] = '',
    outframe: str = '',
    mode: str = 'channel',
    nchan: int = -1,
    start: int | str = 0,
    width: int | str = 1,
    veltype: str = 'radio',
    specmode: Literal['cont', 'cube', 'cubedata', 'cubesource', 'mfs', 'mvc'] = 'cube',
    interpolation: Literal['cubic', 'linear', 'nearest', 'none'] = 'linear',
    pointingcolumn: str = 'direction',
    convertfirst: str = 'never',
    projection: str = 'SIN',
    imsize: int | list[int] | tuple[int, ...] = _TSDIMAGING_DEFAULTS['imsize'],
    cell: str | list[str] | tuple[str, ...] = '',
    phasecenter: str = '',
    stokes: str = 'I',
    gridfunction: str = 'BOX',
    convsupport: int = -1,
    truncate: float | str = -1,
    gwidth: float | str = -1,
    jwidth: float | str = -1,
    clipminmax: bool = False,
    minweight: float = 0.1,
    brightnessunit: Literal['', 'K', 'Jy/beam'] = '',
    restfreq: str | list[str] | tuple[str, ...] = '',
) -> Any:
    """Grid total-power spectra by pointing into a CASA image and weight image.

    CASA's ``tsdimaging``: its parameters, defaults and return value.
    Only CASA's defaults are accepted for ``field``, ``scan``,
    ``timerange``, ``outframe``, ``mode``, ``veltype``, ``specmode``,
    ``interpolation``, ``pointingcolumn``, ``convertfirst``, ``projection``,
    ``stokes``, ``clipminmax`` where CASA reads them (see #938).

    Parameters:
        infiles: CASA tsdimaging's infiles.
        outfile: Write the output image to this path.
            Example value: result.image
        overwrite: Replace an existing output file
            Example value: false
        field: CASA field selector, one per MeasurementSet or one for all
            Example value: 0
        spw: Comma-separated SPECTRAL_WINDOW_ID integers, one per MeasurementSet or one for all
            Example value: 0,2
        antenna: CASA antenna (baseline) selection, exact text, one per MeasurementSet or one for all
            Example value: ea05
        scan: Syntax-preserving numeric scan selection, one per MeasurementSet or one for all
            Example value: 1
        intent: Intent selector, one per MeasurementSet or one for all
        timerange: CASA time selection, exact text, one per MeasurementSet or one for all
            Example value: 09:00:00~09:30:00
        outframe: Spectral frame of a cube's output axis
            Example value: LSRK
        mode: CASA tsdimaging's mode.
        nchan: Number of channels of the regridded spectral axis; -1 for all.
            Example value: -1
        start: Native channel start or a spectral quantity.
        width: Native channel width or a spectral quantity.
        veltype: Velocity convention of a cube's velocity start and axis
            Example value: RADIO
        specmode: MFS continuum imaging; cube with CASA Doppler/frame handling; cubedata in the native data frame; or cubesource tracked in the source rest frame
            Example value: mfs
        interpolation: Spectral interpolation mode for cube gridding
            Example value: linear
        pointingcolumn: CASA tsdimaging's pointingcolumn.
        convertfirst: CASA tsdimaging's convertfirst.
        projection: Spherical projection of the image's direction axes.
            Example value: 'SIN'
        imsize: CASA tsdimaging's imsize.
        cell: CASA tsdimaging's cell.
        phasecenter: Image centre: a direction, 'TRACKFIELD', an ephemeris, or a field id; empty for the first selected field.
            Example value: 'J2000 19h59m28.5s +40d44m01.5s'
        stokes: Stokes selector.
            Example value: I
        gridfunction: CASA tsdimaging's gridfunction.
        convsupport: CASA tsdimaging's convsupport.
        truncate: CASA tsdimaging's truncate.
        gwidth: CASA tsdimaging's gwidth.
        jwidth: CASA tsdimaging's jwidth.
        clipminmax: CASA tsdimaging's clipminmax.
        minweight: CASA tsdimaging's minweight.
        brightnessunit: CASA tsdimaging's brightnessunit.
        restfreq: Rest frequencies of a cube's velocity axis; empty for the source's.
            Example value: ['1.420405752GHz']
    """
    return _call_casa(tsdimaging, locals())

_CONCAT_DEFAULTS: dict[str, Any] = {
    'vis': [],
    'visweightscale': [],
}

def concat(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = _CONCAT_DEFAULTS['vis'],
    concatvis: StrPath = '',
    freqtol: float | str | dict[str, object] = '',
    dirtol: float | str | dict[str, object] = '',
    respectname: bool = False,
    timesort: bool = False,
    copypointing: bool = True,
    visweightscale: float | list[float] | tuple[float, ...] = _CONCAT_DEFAULTS['visweightscale'],
    forcesingleephemfield: float | str | dict[str, object] = '',
    *,
    outformat: Literal['', 'msv2', 'msv4'] = '',
) -> Any:
    """Concatenate simulated interferometric MeasurementSets with per-input weights.

    CASA's ``concat``: its parameters, defaults and return value.
    Only CASA's defaults are accepted for ``respectname``, ``timesort``,
    ``forcesingleephemfield`` where CASA reads them (see #939).

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        concatvis: Name of visibility file that will contain the
        freqtol: Frequency shift tolerance for considering data as the
        dirtol: Direction shift tolerance for considering data as the
        respectname: If true, fields with a different name are not merged even
            Example value: false
        timesort: If true, sort by TIME in ascending order
            Example value: false
        copypointing: Make a proper copy of the POINTING subtable
            Example value: true
        visweightscale: List of the weight scaling factors to be applied to the
            Example value: []
        forcesingleephemfield: Make sure that there is only one joint ephemeris for every field in this list
        outformat: MeasurementSet format written by concat.
            Example value: msv2
    """
    return _call_casa(concat, locals())

_SIMALMA_DEFAULTS: dict[str, Any] = {
    'direction': [],
    'mapsize': ['', ''],
    'antennalist': ['alma.cycle1.1.cfg', 'aca.cycle1.cfg'],
    'correlator': ['BLC', 'BLC', 'ACASpec'],
    'totaltime': ['20min', '1h'],
    'imsize': [128, 128],
}

def simalma(
    project: str = 'sim',
    dryrun: bool = True,
    skymodel: StrPath = '',
    inbright: str = '',
    indirection: str = '',
    incell: str = '',
    incenter: str = '',
    inwidth: str = '',
    complist: StrPath = '',
    compwidth: str = '"8GHz"',
    setpointings: bool = True,
    ptgfile: StrPath = '$project.ptg.txt',
    integration: str = '10s',
    direction: str | list[str] | tuple[str, ...] = _SIMALMA_DEFAULTS['direction'],
    mapsize: str | list[str] | tuple[str, ...] = _SIMALMA_DEFAULTS['mapsize'],
    antennalist: str | list[str] | tuple[str, ...] = _SIMALMA_DEFAULTS['antennalist'],
    correlator: str | list[str] | tuple[str, ...] = _SIMALMA_DEFAULTS['correlator'],
    hourangle: str = 'transit',
    totaltime: str | list[str] | tuple[str, ...] = _SIMALMA_DEFAULTS['totaltime'],
    tpnant: int = 0,
    tptime: str = '0s',
    pwv: float = 0.5,
    image: bool = True,
    imsize: int | list[int] | tuple[int, ...] = _SIMALMA_DEFAULTS['imsize'],
    imdirection: str = '',
    cell: str = '',
    niter: int = 0,
    threshold: str = '0.1mJy',
    graphics: Literal['', 'both', 'file', 'none', 'screen'] = 'both',
    verbose: bool = False,
    overwrite: bool = False,
    *,
    outformat: Literal['msv2', 'msv4'] = 'msv2',
) -> Any:
    """Simulate ALMA and ACA observations and combine their images

    CASA's ``simalma``: its parameters, defaults and return value.

    Parameters:
        project: Project: its directory and the first part of every file's name.
            Example value: sim
        dryrun: CASA simanalyze dryrun.
        skymodel: Sky model image: a CASA image or FITS file.
            Example value: model.fits
        inbright: Input brightness.
            Example value: 3e-5
        indirection: Input direction.
        incell: Input cell.
        incenter: Input center.
        inwidth: Input width.
        complist: Component list.
        compwidth: Component width.
            Example value: "8GHz"
        setpointings: Generate pointings.
            Example value: true
        ptgfile: Pointing file read when pointings are not laid out.
            Example value: $project.ptg.txt
        integration: Integration time.
            Example value: 10s
        direction: Map centre, or the pointings themselves when several are given.
            Example value: J2000 19h00m00 -23d00m00
        mapsize: Map size along each axis; one value for both.
            Example value: 0.76arcsec
        antennalist: antenna position files of ALMA 12m and 7m arrays
        correlator: Name of the correlator, used to lookup the efficiency. Allowed options are based on
        hourangle: Set the hour angle at the midpoint of the observation or use transit.
            Example value: transit
        totaltime: total time of observation; vector corresponding to antennalist
        tpnant: Number of total power antennas to use (0-4)
        tptime: total observation time for total power
        pwv: Precipitable Water Vapor in mm. 0 for noise-free simulation
        image: CASA simanalyze image.
        imsize: CASA simanalyze imsize.
        imdirection: CASA simanalyze imdirection.
        cell: cell size with units or "" to equal model
        niter: Minor-cycle iteration budget; ignored when Dirty Only is enabled
            Example value: 0
        threshold: Absolute CLEAN threshold in Jy/beam; ignored when Dirty Only is enabled
            Example value: 0.0Jy
        graphics: Graphics output.
            Example value: both
        verbose: Verbose logging.
            Example value: false
        overwrite: Replace an existing output file
            Example value: false
        outformat: MeasurementSet format produced by the ALMA simulation.
            Example value: msv2
    """
    return _call_casa(simalma, locals())

_GETJYPERKALMA_DEFAULTS: dict[str, Any] = {
    'backup_hosts': [],
}

def getjyperkalma(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    caltable: StrPath = '',
    infile: str = '',
    endpoint: str = 'asdm',
    timeout: int = 180,
    retry: int = 3,
    retry_wait_time: int = 5,
    spw: str = '',
    pol: str = '',
    backup_hosts: str | list[str] | tuple[str, ...] = _GETJYPERKALMA_DEFAULTS['backup_hosts'],
    *,
    output: StrPath = '',
    overwrite: bool = False,
    format: Literal['json', 'text'] = 'text',
) -> Any:
    """Generate an ALMA Jy/K gain table from the service or a factor file.

    CASA's ``getjyperkalma``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        infile: File some calibration types read: weather, EOP or a Jy/K table.
            Example value: ''
        endpoint: ALMA Jy/K database query endpoint.
            Example value: 'asdm'
        timeout: Seconds the antenna-position web service has to answer.
            Example value: 180
        retry: Number of attempts to contact the ALMA Jy/K database.
            Example value: 3
        retry_wait_time: Seconds between requests to the antenna-position web service.
            Example value: 5
        spw: Comma-separated SPECTRAL_WINDOW_ID integers
            Example value: 0,2
        pol: Polarizations the calibration applies to; empty for all.
            Example value: ''
        backup_hosts: Jy/K database URLs to try in order after JYPERKDB_URL.
        output: Optional destination for a calibration task report.
        overwrite: Replace an existing output file
            Example value: false
        format: Execution report format
            Example value: text
    """
    return _call_casa(getjyperkalma, locals())

def getephemtable(
    objectname: str = '',
    asis: bool = False,
    timerange: str = '',
    interval: str = '5m',
    outfile: StrPath = '',
    rawdatafile: StrPath = '',
    overwrite: bool = False,
) -> Any:
    """Retrieve a solar-system ephemeris from JPL Horizons.

    CASA's ``getephemtable``: its parameters, defaults and return value.

    Parameters:
        objectname: Name or Horizons designation of the target.
        asis: Pass the supplied designation directly to Horizons.
        timerange: Start and stop times separated by a tilde, in calendar, JD or MJD form.
            Example value: 2024/01/01~2024/01/02
        interval: Integer sample count or integer duration with a Horizons unit.
        outfile: Write the MeasComet ephemeris table at this path.
            Example value: mars.tab
        rawdatafile: Optionally write the original Horizons response text.
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(getephemtable, locals())

_GETCALMODVLA_DEFAULTS: dict[str, Any] = {
    'hosts': ['http://obs.vla.nrao.edu/calmodvla'],
}

def getcalmodvla(
    outfile: StrPath = '',
    overwrite: bool = False,
    source: str = '',
    direction: str = '',
    band: str = '',
    obsdate: float | str = 0,
    refdate: float | str = 0,
    hosts: str | list[str] | tuple[str, ...] = _GETCALMODVLA_DEFAULTS['hosts'],
) -> Any:
    """Retrieve a calibrator brightness model from the VLA service.

    CASA's ``getcalmodvla``: its parameters, defaults and return value.

    Parameters:
        outfile: Write the retrieved source model as a CASA component-list table.
            Example value: calibrator.cl
        overwrite: Replace an existing output file
            Example value: false
        source: Calibrator name. Specify either the name or the direction.
        direction: Direction in FRAME LONGITUDE LATITUDE form.
        band: Case-insensitive VLA receiver band P, L, S, C, X, U, K, A or Q.
        obsdate: Observation date as numeric MJD or a YYYY-MM-DD calendar date.
        refdate: Optional reference date as numeric MJD or a YYYY-MM-DD calendar date.
        hosts: VLA calibrator-service URLs in the order they will be queried.
    """
    return _call_casa(getcalmodvla, locals())

_GETANTPOSALMA_DEFAULTS: dict[str, Any] = {
    'hosts': ['https://asa.alma.cl/uncertainties-service/uncertainties/versions/last/measurements/casa/'],
}

def getantposalma(
    outfile: StrPath = '',
    overwrite: bool = False,
    asdm: str = '',
    tw: str = '',
    snr: Literal['default'] | float = 'default',
    search: str = 'both_latest',
    hosts: str | list[str] | tuple[str, ...] = _GETANTPOSALMA_DEFAULTS['hosts'],
    firstintegration: bool = True,
    nretry: int = 0,
    rdelay: float = 3.0,
) -> Any:
    """Retrieve antenna positions from the ALMA archive.

    CASA's ``getantposalma``: its parameters, defaults and return value.

    Parameters:
        outfile: JSON file for the retrieved antenna positions.
            Example value: positions.json
        overwrite: Replace an existing output file
            Example value: false
        asdm: ASDM UID passed to the ALMA antenna-position service.
        tw: Optional pair of UTC timestamps defining the measurement window.
        snr: Minimum signal-to-noise ratio or the service default.
        search: Search algorithm sent to the ALMA service.
        hosts: ALMA service URLs in fallback order.
        firstintegration: Exclude measurements flagged as first integrations.
        nretry: Number of retries after the initial round of service requests.
        rdelay: Seconds between retries.
    """
    return _call_casa(getantposalma, locals())

_SMOOTHCAL_DEFAULTS: dict[str, Any] = {
    'field': [],
}

def smoothcal(
    vis: StrPath = '',
    tablein: StrPath = '',
    caltable: StrPath = '',
    field: str | list[str] | tuple[str, ...] = _SMOOTHCAL_DEFAULTS['field'],
    smoothtype: str = 'median',
    smoothtime: float = 60.0,
    ratesmooth: bool = False,
) -> Any:
    """Smooth selected calibration solutions in time.

    CASA's ``smoothcal``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        tablein: Existing input calibration table.
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        field: Field selection expressions. Empty selects every field.
            Example value: 0
        smoothtype: Use the median or mean smoothing filter.
        smoothtime: Full width of the smoothing window in seconds.
        ratesmooth: Use the fringe rate to predict phase wraps when smoothing fringe solutions.
    """
    return _call_casa(smoothcal, locals())

def rerefant(
    vis: StrPath = '',
    tablein: StrPath = '',
    caltable: StrPath = '',
    refantmode: Literal['flex', 'strict'] = 'flex',
    refant: str = '',
) -> Any:
    """Change the reference antenna in a calibration table.

    CASA's ``rerefant``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        tablein: Existing input calibration table.
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        refantmode: Whether another reference antenna is used where refant has no solution.
            Example value: 'flex'
        refant: Reference antenna name or id for solve workflows
    """
    return _call_casa(rerefant, locals())

def plotweather(
    vis: str = '',
    seasonal_weight: float = 0.5,
    doPlot: bool = True,
    plotName: str = '',
) -> Any:
    """Estimate zenith opacity and plot MeasurementSet weather.

    CASA's ``plotweather``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        seasonal_weight: Weight of the seasonal model in the opacity estimate.
        doPlot: Create a weather summary plot when station data are available.
        plotName: Name of the weather summary plot file.
    """
    return _call_casa(plotweather, locals())

_INITWEIGHTS_DEFAULTS: dict[str, Any] = {
    'spwmap': [],
}

def initweights(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    wtmode: Literal['delwtsp', 'nyq', 'ones', 'tsys', 'weight', 'tinttsys', 'sigma', 'delsigsp'] = 'nyq',
    tsystable: StrPath = '',
    gainfield: str = '',
    interp: str = '',
    spwmap: int | list[int] | tuple[int, ...] = _INITWEIGHTS_DEFAULTS['spwmap'],
    dowtsp: bool = False,
) -> Any:
    """Initialize MeasurementSet weights and their channel spectra.

    CASA's ``initweights``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        wtmode: Method used to initialize the visibility weights.
        tsystable: Tsys calibration table used by the Tsys weight modes.
        gainfield: Select solutions from this field in the Tsys table.
        interp: Interpolate the Tsys solutions in time and frequency.
        spwmap: Map data spectral windows to Tsys solution windows.
        dowtsp: Create WEIGHT_SPECTRUM when it is absent.
    """
    return _call_casa(initweights, locals())

_STATWT_DEFAULTS: dict[str, Any] = {
    'wtrange': [],
}

def statwt(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    selectdata: bool = True,
    field: str = '',
    spw: str = '',
    intent: str = '',
    array: str = '',
    observation: str = '',
    scan: str = '',
    combine: str = '',
    timebin: str | int = 1,
    slidetimebin: bool = False,
    chanbin: str | int = 'spw',
    minsamp: int = 2,
    statalg: str = 'classic',
    fence: float = -1.0,
    center: str = 'mean',
    lside: bool = True,
    zscore: float = -1.0,
    maxiter: int = -1,
    fitspw: str = '',
    excludechans: bool = False,
    wtrange: float | list[float] | tuple[float, ...] = _STATWT_DEFAULTS['wtrange'],
    flagbackup: bool = True,
    preview: bool = False,
    datacolumn: str = 'corrected',
) -> Any:
    """Estimate MeasurementSet weights from visibility variance.

    CASA's ``statwt``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        intent: Intent selector.
        array: Comma-separated ARRAY_ID integers
        observation: Observation selection applied to every MeasurementSet
            Example value: 1
        scan: Applycal scan selector text.
        combine: Ignore changes in these columns (scan, field, and/or state) when aggregating samples to compute weights. The value "corr" is also supported to aggregate samples across correlations.
        timebin: Length for binning in time to determine statistics. Can either be integer to be multiplied by the representative integration time, a quantity (string) in time units
        slidetimebin: Use a sliding window for time binning, as opposed to time block processing?
        chanbin: Channel bin width for computing weights. Can either be integer, in which case it is interpreted as number of channels to include in each bin, or a string "spw" or quantity with frequency units.
        minsamp: Minimum number of unflagged visibilities required for computing weights in a sample. Must be >= 2.
        statalg: Statistics algorithm to use for computing variances. Supported values are "chauvenet", "classic", "fit-half", and "hinges-fences". Minimum match is supported, although the full string must be specified for the subparameters to appear in the inputs list.
        fence: Fence value for statalg="hinges-fences". A negative value means use the entire data set (ie default to the "classic" algorithm). Ignored if statalg is not "hinges-fences".
        center: Center to use for statalg="fit-half". Valid choices are "mean", "median", and "zero". Ignored if statalg is not "fit-half".
        lside: For statalg="fit-half", real data are <=; center? If false, real data are >= center. Ignored if statalg is not "fit-half".
        zscore: For statalg="chauvenet", this is the target maximum number of standard deviations data may have to be included. If negative, use Chauvenet's criterion. Ignored if statalg is not "chauvenet".
        maxiter: For statalg="chauvenet", this is the maximum number of iterations to attempt. Iterating will stop when either this limit is reached, or the zscore criterion is met. If negative, iterate until the zscore criterion is met. Ignored if statalg is not "chauvenet".
        fitspw: Channels to include in the computation of weights. Specified as an MS select channel selection string.
        excludechans: If True: invert the channel selection in fitspw and exclude the fitspw selection from the computation of the weights.
        wtrange: Range of acceptable weights. Data with weights outside this range will be flagged. Empty array (default) means all weights are good.
        flagbackup: Create a flagmanager backup before mutating flags.
            Example value: true
        preview: Preview mode. If True, no data is changed, although the amount of data that would have been flagged is reported.
        datacolumn: Data column to use to compute weights. Supported values are "data", "corrected", "residual", and "residual_data" (case insensitive, minimum match supported).
    """
    return _call_casa(statwt, locals())

def calstat(
    caltable: StrPath = '',
    axis: str = 'amplitude',
    datacolumn: str = 'gain',
) -> Any:
    """Compute descriptive statistics for a calibration table column.

    CASA's ``calstat``: its parameters, defaults and return value.

    Parameters:
        caltable: Input calibration table.
        axis: Complex projection or a literal numeric column name.
            Example value: amplitude
        datacolumn: Column to summarize for amplitude, phase, real or imaginary statistics.
            Example value: CPARAM
    """
    return _call_casa(calstat, locals())

def listcal(
    vis: StrPath = '',
    caltable: StrPath = '',
    field: str = '',
    antenna: str = '',
    spw: str = '',
    listfile: StrPath = '',
    pagerows: int = 50,
) -> Any:
    """List selected antenna calibration solutions and flags.

    CASA's ``listcal``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        caltable: Input calibration table.
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        antenna: Applycal antenna selector text.
        spw: Applycal spw selector text.
            Example value: 0:5~12
        listfile: Write the task's listing to a new text file. Empty writes to the terminal.
            Example value: solutions.txt
        pagerows: Maximum rows per page. Zero or a negative value prints a continuous listing.
            Example value: 50
    """
    return _call_casa(listcal, locals())

_PLOTBANDPASS_DEFAULTS: dict[str, Any] = {
    'plotrange': [0.0, 0.0, 0.0, 0.0],
}

def plotbandpass(
    caltable: str = '',
    antenna: str | int | list[str] | tuple[str, ...] | list[int] | tuple[int, ...] = '',
    field: str | int | list[str] | tuple[str, ...] | list[int] | tuple[int, ...] = '',
    spw: str | int | list[str] | tuple[str, ...] | list[int] | tuple[int, ...] = '',
    yaxis: str = 'amp',
    xaxis: str = 'chan',
    figfile: str = '',
    plotrange: float | list[float] | tuple[float, ...] = _PLOTBANDPASS_DEFAULTS['plotrange'],
    caltable2: str = '',
    overlay: str = '',
    showflagged: bool = False,
    timeranges: str = '',
    buildpdf: bool = False,
    caltable3: str = '',
    markersize: int = 3,
    density: int = 108,
    interactive: bool = True,
    showpoints: str | bool = 'auto',
    showlines: str | bool = 'auto',
    subplot: str | int = '22',
    zoom: str = '',
    poln: list[str] | tuple[str, ...] | str = '',
    showatm: bool = False,
    pwv: float | str = 'auto',
    gs: str = 'gs',
    convert: str = 'convert',
    chanrange: str | list[int] | tuple[int, ...] = '',
    solutionTimeThresholdSeconds: float = 30.0,
    debug: bool = False,
    phase: list[int] | tuple[int, ...] | str = '',
    vis: str = '',
    showtsky: bool = False,
    showfdm: bool = False,
    showatmfield: int | str = '',
    lo1: str | float = '',
    showimage: bool = False,
    showatmpoints: bool = False,
    parentms: str = '',
    pdftk: str = 'pdftk',
    channeldiff: bool | float = False,
    edge: int = 8,
    resample: int = 1,
    platformingThreshold: float = 10.0,
    platformingSigma: float = 10.0,
    basebands: int | str | list[int] | tuple[int, ...] = '',
    showBasebandNumber: bool = False,
    scans: int | str | list[int] | tuple[int, ...] = '',
    figfileSequential: bool = False,
    chanrangeSetXrange: bool = False,
) -> Any:
    """Plot calibration spectra and channel derivatives.

    CASA's ``plotbandpass``: its parameters, defaults and return value.

    Parameters:
        caltable: Input calibration table.
        antenna: A comma-delimited string list of antennas (either names or integer indices) for which to display solutions. Default = all antennas.
        field: A comma-delimited string list of fields (either names or integer indices) for which to display solutions. Default = all fields.
            Example value: 0
        spw: A comma-delimited string list of spws for which to display solutions. Default = all spws.
            Example value: 0,2
        yaxis: The quantity to plot on the y-axis ("amp", "phase", "both", "tsys", append "db" for dB).
        xaxis: The quantity to plot on the x-axis ("chan" or "freq").
        figfile: Base name used to derive each saved plot and PDF name.
        plotrange: The axes limits to use [x0,x1,y0,y1].
        caltable2: A second cal table, of type BPOLY or B, to overlay on a B table
        overlay: Show multiple solutions in same frame in different colors (time, antenna, spw, baseband, or time,antenna)
        showflagged: Show the values of the solution, even if flagged
        timeranges: Show only these timeranges, the first timerange being 0
        buildpdf: If True, assemble all the pngs into a pdf
        caltable3: A third cal table, of type BPOLY, to overlay on the first two tables
        markersize: Size of points
        density: dpi to use in creating PNGs and PDFs (default=108)
        interactive: Interactive clean.
            Example value: false
        showpoints: Draw points for the data (default=F for amp, T for phase)
        showlines: Draw lines connecting the data (default=T for amp, F for phase)
        subplot: 11..81,22,32 or 42 for RowsxColumns (default=22), any 3rd digit is ignored
        zoom: "intersect" will zoom to overlap region of caltable with caltable2
        poln: Polarizations to plot: "" = all, or "RR","RL","LR","LL","XX","XY","YX","YY","RR,LL","XX,YY"
        showatm: Compute and overlay the atmospheric transmission curve
        pwv: Define the pwv to use for the showatm option: "auto" or value in mm
        gs: For buildpdf=T, full path for ghostscript command (in case it is not found)
        convert: For buildpdf=T, full path for the ImageMagick convert command (in case it is not found)
        chanrange: Set xrange ("5~100") over which to autoscale y-axis for xaxis="freq"
        solutionTimeThresholdSeconds: Consider 2 solutions simultaneous if within this interval in seconds
        debug: Print verbose messages for debugging purposes
        phase: The y-axis limits to use for phase plots when yaxis="both"
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        showtsky: Compute and overlay the sky temperature curve instead of transmission
        showfdm: when showing TDM spws, draw the locations of the corresponding FDM spws
        showatmfield: for overlay="time", use first observation of this fieldID or name
        lo1: specify the LO1 setting (in GHz) for the observation ('' = automatic)
        showimage: also show the atmospheric curve for the image sideband (in black)
        showatmpoints: Draw atmospheric curve with points instead of a line
        parentms: if showimage=T, name of the parent ms (only needed if the ms has been previously split)
        pdftk: For buildpdf=T, full path for pdftk command (in case it is not found)
        channeldiff: Set to a value > 0 (sigma) to plot derivatives of the solutions
        edge: The number of edge channels to ignore in finding outliers (for channeldiff>0)
        resample: The channel expansion factor to use when computing MAD of derivative (for channeldiff>0)
        platformingThreshold: if platformingSigma=0, then declare platforming if the amplitude derivative exceeds this percentage of the median
        platformingSigma: declare platforming if the amplitude derivative exceeds this many times the MAD
        basebands: A baseband number or list of baseband numbers for which to display solutions. Default = all.
        showBasebandNumber: Put the baseband converter number (BBC_NO) in the title of each plot
        scans: A scan or list of scans for which to display solutions. Default = all. Does not work with overlay="time".
        figfileSequential: naming scheme for pngs: False: name by spw/antenna (default), True: figfile.000.png, figfile.001.png, etc.
        chanrangeSetXrange: If True, then chanrange also sets the xrange to display
    """
    return _call_casa(plotbandpass, locals())

def predictcomp(
    objname: str = '',
    standard: Literal['Perley-Taylor 95', 'Butler-JPL-Horizons 2010', 'Perley-Butler 2010', 'Perley-Taylor 99', 'Perley-Butler 2013', 'Perley 90', 'Butler-JPL-Horizons 2012', 'Perley-Butler 2017', 'Baars'] = 'Butler-JPL-Horizons 2010',
    epoch: str = '',
    minfreq: str = '',
    maxfreq: str = '',
    nfreqs: int = 2,
    prefix: str = '',
    antennalist: str = '',
    showplot: bool = False,
    savefig: str = '',
    symb: str = '.',
    include0amp: bool = False,
    include0bl: bool = False,
    blunit: Literal['', 'klambda'] = '',
    showbl0flux: bool = False,
) -> Any:
    """Write a flux calibrator component list and optionally plot its visibility amplitudes.

    CASA's ``predictcomp``: its parameters, defaults and return value.

    Parameters:
        objname: Object to predict, using a name recognized by the flux standard.
        standard: Flux density standard for the calibrator model.
        epoch: UTC observation epoch. Use a CASA calendar date or a quantity in days.
        minfreq: First prediction frequency. Supply a quantity such as 90GHz.
        maxfreq: Last prediction frequency. An omitted or nonpositive frequency uses minfreq.
        nfreqs: Number of evenly spaced frequencies. A range uses at least two samples.
        prefix: Prefix prepended to the generated component-list name.
        antennalist: Antenna config list.
            Example value: ['alma.cycle1.1.cfg', 'aca.cycle1.cfg']
        showplot: Display the visibility-amplitude figure when an antenna configuration is provided.
        savefig: Save the visibility-amplitude figure to this path.
        symb: Matplotlib marker or format string used for each series.
        include0amp: Start the visibility-amplitude axis at zero.
        include0bl: Start the projected-baseline axis at zero.
        blunit: Display projected lengths in metres by default, or in kilolambda at the first frequency.
        showbl0flux: Include the zero-baseline flux in the legend.
    """
    return _call_casa(predictcomp, locals())

_WVRGCAL_DEFAULTS: dict[str, Any] = {
    'sourceflag': [],
    'tie': [],
    'wvrflag': [],
    'spw': [],
    'wvrspw': [],
    'refant': [],
}

def wvrgcal(
    vis: StrPath = '',
    caltable: StrPath = '',
    toffset: float = 0.0,
    segsource: bool = True,
    sourceflag: str | list[str] | tuple[str, ...] = _WVRGCAL_DEFAULTS['sourceflag'],
    tie: str | list[str] | tuple[str, ...] = _WVRGCAL_DEFAULTS['tie'],
    nsol: int = 1,
    disperse: bool = False,
    wvrflag: str | list[str] | tuple[str, ...] = _WVRGCAL_DEFAULTS['wvrflag'],
    statfield: str = '',
    statsource: str = '',
    smooth: str = '',
    scale: float = 1.0,
    spw: int | list[int] | tuple[int, ...] = _WVRGCAL_DEFAULTS['spw'],
    wvrspw: int | list[int] | tuple[int, ...] = _WVRGCAL_DEFAULTS['wvrspw'],
    reversespw: str = '',
    cont: bool = False,
    maxdistm: float = 500.0,
    minnumants: int = 2,
    mingoodfrac: float = 0.8,
    usefieldtab: bool = False,
    refant: str | list[str] | tuple[str, ...] = _WVRGCAL_DEFAULTS['refant'],
    offsetstable: StrPath = '',
    rseed: int = 0,
) -> Any:
    """Use ALMA radiometer measurements to calibrate atmospheric phase.

    CASA's ``wvrgcal``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        toffset: Shift radiometer timestamps by this many seconds.
        segsource: Fit atmospheric coefficients separately for each contiguous source group.
        sourceflag: Exclude these source names from the path solutions.
        tie: Comma-separated groups of source names or IDs that share a fit.
        nsol: Number of fits for unsegmented data.
        disperse: Apply the frequency-dependent wet-path dispersion correction.
        wvrflag: Replace radiometer data for the specified antenna names or IDs.
        statfield: Limit reported statistics to this field name or ID.
        statsource: Limit reported statistics to this source name.
        smooth: Mean smoothing interval for the output calibration table, such as 10s.
        scale: Multiply the wet path by this factor before converting it to phase.
        spw: Write corrections for these spectral-window IDs. An empty list selects all.
            Example value: [0, 2]
        wvrspw: Read radiometer data from these four-channel spectral windows.
        reversespw: Reverse the phase sign on selected spectral windows.
        cont: Fit the atmospheric continuum opacity in one fixed-interval solution.
        maxdistm: Maximum distance in meters from an antenna to a replacement radiometer.
        minnumants: Minimum number of eligible neighboring radiometers for replacement.
        mingoodfrac: Minimum good fraction required to use an antenna’s measured temperatures.
        usefieldtab: Use the FIELD direction in place of recorded POINTING elevations.
        refant: Preferred reference antenna names or IDs in order.
        offsetstable: Subtract temperatures from this matching radiometer offsets table.
        rseed: Seed the atmospheric fit. Zero selects CASA’s default seed.
    """
    return _call_casa(wvrgcal, locals())

_POLCAL_DEFAULTS: dict[str, Any] = {
    'smodel': [],
    'gaintable': [],
    'gainfield': [],
    'interp': [],
    'spwmap': [],
}

def polcal(
    vis: StrPath = '',
    caltable: StrPath = '',
    field: str = '',
    spw: str = '',
    intent: str = '',
    selectdata: bool = True,
    timerange: str = '',
    uvrange: str | float | list[str] = '',
    antenna: str = '',
    scan: str = '',
    observation: str | int = '',
    msselect: str = '',
    solint: str | float = 'inf',
    combine: str = 'obs,scan',
    preavg: float = 300.0,
    refant: str = '',
    minblperant: int = 4,
    minsnr: float = 3.0,
    poltype: Literal['Dflls', 'D', 'Dlls', 'D+QU', 'D+X', 'PosAng', 'X', 'Dfgen', 'Dfgen+X', 'Df+X', 'Df', 'Dgen+X', 'Dgen+QU', 'Df+QU', 'Dgen', 'Xfparang+QU', 'Xf', 'Dfgen+QU', 'Xj', 'Xparang+QU'] = 'D+QU',
    smodel: float | list[float] | tuple[float, ...] = _POLCAL_DEFAULTS['smodel'],
    append: bool = False,
    docallib: bool = False,
    callib: StrPath = '',
    gaintable: StrPath | list[StrPath] | tuple[StrPath, ...] = _POLCAL_DEFAULTS['gaintable'],
    gainfield: str | list[str] | tuple[str, ...] = _POLCAL_DEFAULTS['gainfield'],
    interp: str | list[str] | tuple[str, ...] = _POLCAL_DEFAULTS['interp'],
    spwmap: list[list[int] | tuple[int, ...]] | tuple[list[int] | tuple[int, ...], ...] = _POLCAL_DEFAULTS['spwmap'],
) -> Any:
    """Solve polarization leakage and cross-hand calibration.

    CASA's ``polcal``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        field: CASA field selector.
            Example value: 0
        spw: Comma-separated SPECTRAL_WINDOW_ID integers
            Example value: 0,2
        intent: Intent selector.
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        timerange: Inclusive TIME range in MJD seconds
            Example value: 5184000000~5184003600
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        antenna: Comma-separated antenna ids matched against ANTENNA1/ANTENNA2
        scan: Comma-separated scan numbers
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        msselect: Raw TaQL WHERE expression to AND with the structured selectors
        solint: Gain solution interval specified as inf, int, a time such as 30s, or seconds as a number.
            Example value: inf
        combine: Data axes a solution interval spans: 'scan', 'field', 'spw', 'obs', comma-separated; empty for none.
            Example value: 'scan'
        preavg: Pre-averaging interval in seconds within a solution interval; -1 for none.
            Example value: -1.0
        refant: Reference antenna name or id for solve workflows
        minblperant: Minimum unflagged baselines an antenna needs to be solved for
            Example value: 4
        minsnr: Solutions below this SNR are flagged.
            Example value: 3.0
        poltype: Polarization calibration solution type.
            Example value: 'D+QU'
        smodel: Point-source Stokes model [I, Q, U, V] in Jy; empty for the MODEL_DATA column.
            Example value: []
        append: Append the solutions to an existing calibration table.
            Example value: false
        docallib: Apply calibration from callib on the fly.
            Example value: false
        callib: CASA callibrary file describing the calibration-table chain
        gaintable: Calibration tables to apply.
            Example value: ['bandpass.cal']
        gainfield: Field selection of the solutions to apply from each gain table; empty for all.
            Example value: ['']
        interp: Interpolation in time (and frequency) for each gain table; empty for 'linear'.
            Example value: ['linear']
        spwmap: Spectral-window map for each gain table: the window whose solutions each data window takes.
            Example value: [[0, 0, 0, 0]]
    """
    return _call_casa(polcal, locals())

def polfromgain(
    vis: StrPath = '',
    tablein: StrPath = '',
    caltable: StrPath = '',
    paoffset: float = 0.0,
    minpacov: float = 30.0,
) -> Any:
    """Estimate fractional linear polarization from receptor gain amplitude ratios.

    CASA's ``polfromgain``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        tablein: Existing input calibration table.
        caltable: Calibration table the task writes.
            Example value: 'gain.cal'
        paoffset: Manual feed position-angle offset (degrees)
        minpacov: Minimum parallactic-angle coverage (degrees)
    """
    return _call_casa(polfromgain, locals())

_SDCAL_DEFAULTS: dict[str, Any] = {
    'spwmap': {},
}

def sdcal(
    infile: StrPath = '',
    calmode: Literal['ps', 'otfraster', 'otf', 'tsys', 'apply', 'ps,apply', 'tsys,apply', 'ps,tsys,apply', 'otfraster,apply', 'otfraster,tsys,apply', 'otf,apply', 'otf,tsys,apply'] = 'ps',
    fraction: str | float = '10%',
    noff: int = -1,
    width: float = 0.5,
    elongated: bool = False,
    applytable: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    interp: str = '',
    spwmap: list[int] | dict[int | str, list[int]] = _SDCAL_DEFAULTS['spwmap'],
    outfile: StrPath = '',
    overwrite: bool = False,
    field: str = '',
    spw: str = '',
    scan: str = '',
    *,
    intent: str = '',
) -> Any:
    """Generate and apply single-dish sky and system-temperature calibration.

    CASA's ``sdcal``: its parameters, defaults and return value.

    Parameters:
        infile: Input MeasurementSet.
            Example value: input.ms
        calmode: Single-dish sky calibration mode.
        fraction: Fraction of reference integrations selected for an edge.
        noff: Number of edge integrations in each raster row.
        width: OTF edge detector pixel width.
        elongated: Whether the OTF map is elongated.
        applytable: One calibration table or an ordered list of tables.
        interp: Time and frequency interpolation.
        spwmap: Tsys source window per science window.
        outfile: Output calibration table.
            Example value: sky.cal
        overwrite: Replace an existing output file
            Example value: false
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        scan: Applycal scan selector text.
        intent: Intent selector.
    """
    return _call_casa(sdcal, locals())

_SDGAINCAL_DEFAULTS: dict[str, Any] = {
    'spwmap': [],
}

def sdgaincal(
    infile: StrPath = '',
    calmode: Literal['doublecircle'] = 'doublecircle',
    radius: str | float = '',
    smooth: bool = True,
    antenna: str = '',
    field: str = '',
    spw: str = '',
    scan: str = '',
    intent: str = '',
    applytable: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    interp: str | list[str] | tuple[str, ...] = '',
    spwmap: list[int] | list[list[int]] | tuple[int, ...] | tuple[tuple[int, ...], ...] | dict[int, list[int]] = _SDGAINCAL_DEFAULTS['spwmap'],
    outfile: StrPath = '',
    overwrite: bool = False,
) -> Any:
    """Solve single-dish double-circle gain calibration.

    CASA's ``sdgaincal``: its parameters, defaults and return value.

    Parameters:
        infile: Input MeasurementSet.
            Example value: input.ms
        calmode: Single-dish gain calibration mode.
        radius: Central-region angular radius or the default half-primary-beam radius.
        smooth: Smooth reference powers before normalizing gain.
        antenna: Applycal antenna selector text.
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        scan: Applycal scan selector text.
        intent: Intent selector.
        applytable: One calibration table or an ordered list of tables.
        interp: One interpolation string for all prior tables or a string for each prior table.
        spwmap: One spectral-window map for all prior tables or maps per table.
        outfile: Output calibration table.
            Example value: sky.cal
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(sdgaincal, locals())

def sdsmooth(
    infile: StrPath = '',
    datacolumn: str = 'data',
    antenna: str = '',
    field: str = '',
    spw: str = '',
    timerange: str = '',
    scan: str = '',
    pol: str = '',
    intent: str = '',
    reindex: bool = True,
    kernel: str = 'gaussian',
    kwidth: int = 5,
    outfile: StrPath = '',
    overwrite: bool = False,
) -> Any:
    """Convolve selected single-dish spectra and publish a MeasurementSet.

    CASA's ``sdsmooth``: its parameters, defaults and return value.

    Parameters:
        infile: Input MeasurementSet.
            Example value: input.ms
        datacolumn: Visibility data column used by the surface.
            Example value: data
        antenna: Applycal antenna selector text.
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        timerange: CASA timerange selection for MeasurementSet transforms.
            Example value: 09:00:00~09:30:00
        scan: Applycal scan selector text.
        pol: Polarizations the calibration applies to; empty for all.
            Example value: ''
        intent: Intent selector.
        reindex: Re-index the output's subtable ids from zero.
            Example value: true
        kernel: Single-dish convolution kernel.
        kwidth: Kernel width in channels. Gaussian width is its FWHM.
        outfile: Output smoothed MeasurementSet.
            Example value: smooth.ms
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(sdsmooth, locals())

_SDBASELINE_DEFAULTS: dict[str, Any] = {
    'edge': [0, 0],
    'addwn': [0],
    'rejwn': [],
}

def sdbaseline(
    infile: StrPath = '',
    datacolumn: str = 'data',
    antenna: str = '',
    field: str = '',
    spw: str = '',
    timerange: str = '',
    scan: str = '',
    pol: str = '',
    intent: str = '',
    reindex: bool = True,
    maskmode: str = 'list',
    thresh: float = 5.0,
    avg_limit: int = 4,
    minwidth: int = 4,
    edge: list[int] = _SDBASELINE_DEFAULTS['edge'],
    blmode: str = 'fit',
    dosubtract: bool = True,
    blformat: str | list[str] = 'text',
    bloutput: str | list[str] = '',
    bltable: str = '',
    blfunc: str = 'poly',
    order: int = 5,
    npiece: int = 2,
    applyfft: bool = True,
    fftmethod: str = 'fft',
    fftthresh: float | str = 3.0,
    addwn: int | str | list[int] = _SDBASELINE_DEFAULTS['addwn'],
    rejwn: int | str | list[int] = _SDBASELINE_DEFAULTS['rejwn'],
    clipthresh: float = 3.0,
    clipniter: int = 0,
    blparam: str = '',
    verbose: bool = False,
    updateweight: bool = False,
    sigmavalue: str = 'stddev',
    showprogress: bool = False,
    minnrow: int = 1000,
    outfile: StrPath = '',
    overwrite: bool = False,
) -> Any:
    """Fit, subtract and apply spectral baselines to selected single-dish observations.

    CASA's ``sdbaseline``: its parameters, defaults and return value.

    Parameters:
        infile: Input MeasurementSet.
            Example value: input.ms
        datacolumn: Visibility data column used by the surface.
            Example value: data
        antenna: Applycal antenna selector text.
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        timerange: CASA timerange selection for MeasurementSet transforms.
            Example value: 09:00:00~09:30:00
        scan: Applycal scan selector text.
        pol: Polarizations the calibration applies to; empty for all.
            Example value: ''
        intent: Intent selector.
        reindex: Re-index the output's subtable ids from zero.
            Example value: true
        maskmode: mode of setting additional channel masks. "list" and "auto" are available now.
        thresh: S/N threshold for linefinder
        avg_limit: channel averaging for broad lines
        minwidth: the minimum channel width to detect as a line
        edge: channels to drop at beginning and end of spectrum
        blmode: baselining mode ["fit" or "apply"]
        dosubtract: subtract baseline from input data [True, False]
        blformat: format(s) of file(s) in which best-fit parameters are written ["text", "csv", "table" or ""]
        bloutput: name(s) of file(s) in which best-fit parameters are written
        bltable: name of baseline table to apply
        blfunc: baseline model function ["poly", "chebyshev", "cspline", "sinusoid", or "variable"(expert mode)]
        order: order of baseline model function
        npiece: number of element polynomials for cubic spline curve
        applyfft: automatically set wave numbers of sinusoids
        fftmethod: method for automatically set wave numbers of sinusoids
        fftthresh: threshold to select wave numbers of sinusoids
        addwn: additional wave numbers to use
        rejwn: wave numbers NOT to use
        clipthresh: clipping threshold for iterative fitting
        clipniter: maximum iteration number for iterative fitting
        blparam: text file that stores per spectrum fit parameters
        verbose: Verbose logging.
            Example value: false
        updateweight: update WEIGHT column based on sigmavalue computed over unmasked range
        sigmavalue: value used for computing weight ["stddev" or "rms"]
        showprogress: (NOT SUPPORTED YET) show progress status for large data
        minnrow: (NOT SUPPORTED YET) minimum number of input spectra to show progress status
        outfile: Output smoothed MeasurementSet.
            Example value: smooth.ms
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(sdbaseline, locals())

_SDFIT_DEFAULTS: dict[str, Any] = {
    'nfit': [0],
    'edge': [0, 0],
}

def sdfit(
    infile: StrPath = '',
    datacolumn: str = 'data',
    antenna: str = '',
    field: str = '',
    spw: str = '',
    timerange: str = '',
    scan: str = '',
    pol: str = '',
    intent: str = '',
    timebin: str = '',
    timespan: str = '',
    polaverage: Literal['', 'stokes', 'geometric'] = '',
    fitfunc: Literal['gaussian', 'lorentzian'] = 'gaussian',
    fitmode: Literal['list', 'auto'] = 'list',
    nfit: int | list[int] = _SDFIT_DEFAULTS['nfit'],
    thresh: float = 5.0,
    avg_limit: int = 4,
    minwidth: int = 4,
    edge: list[int] = _SDFIT_DEFAULTS['edge'],
    outfile: str = '',
    overwrite: bool = False,
) -> Any:
    """Fit Gaussian or Lorentzian lines to selected single-dish spectra.

    CASA's ``sdfit``: its parameters, defaults and return value.

    Parameters:
        infile: Input MeasurementSet.
            Example value: input.ms
        datacolumn: Visibility data column used by the surface.
            Example value: data
        antenna: Applycal antenna selector text.
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        timerange: CASA timerange selection for MeasurementSet transforms.
            Example value: 09:00:00~09:30:00
        scan: Applycal scan selector text.
        pol: Polarizations the calibration applies to; empty for all.
            Example value: ''
        intent: Intent selector.
        timebin: Averaging time bin, a time quantity as CASA writes it.
            Example value: '0s'
        timespan: Scan, state and field boundaries allowed within an averaging interval.
            Example value: scan
        polaverage: Polarization averaging mode.
            Example value: stokes
        fitfunc: Spectral line profile family.
        fitmode: Use explicit ranges or automatic line detection.
        nfit: Number of line components for each specified channel range.
        thresh: S/N threshold for linefinder
        avg_limit: channel averaging for broad lines
        minwidth: the minimum channel width to detect as a line
        edge: channels to drop at beginning and end of spectrum
        outfile: Optional tab-separated report of fitted line components.
            Example value: lines.txt
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(sdfit, locals())

def sdatmcor(
    infile: StrPath = '',
    datacolumn: str = 'data',
    outfile: StrPath = '',
    overwrite: bool = False,
    field: str = '',
    spw: str = '',
    scan: str = '',
    antenna: str = '',
    correlation: str = '',
    timerange: str = '',
    intent: str = '',
    observation: str = '',
    feed: str = '',
    msselect: str = '',
    outputspw: str = '',
    gainfactor: float | dict[str | int, float] | str = 1.0,
    dtem_dh: str | float = '',
    h0: str | float = '',
    atmtype: int = 2,
    atmdetail: bool = False,
    altitude: str | float = '',
    temperature: str | float = '',
    pressure: str | float = '',
    humidity: float = -1.0,
    pwv: str | float = '',
    dp: str | float = '',
    dpm: float = -1.0,
    layerboundaries: str | list[str] | list[float] = '',
    layertemperature: str | list[str] | list[float] = '',
) -> Any:
    """Correct calibrated single-dish spectra for differential atmospheric emission.

    CASA's ``sdatmcor``: its parameters, defaults and return value.

    Parameters:
        infile: Input MeasurementSet.
            Example value: input.ms
        datacolumn: Visibility data column used by the surface.
            Example value: data
        outfile: Output smoothed MeasurementSet.
            Example value: smooth.ms
        overwrite: Replace an existing output file
            Example value: false
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        scan: Applycal scan selector text.
        antenna: Applycal antenna selector text.
        correlation: CASA correlation product selection with optional spectral-window qualifiers.
            Example value: XX,YY
        timerange: CASA timerange selection for MeasurementSet transforms.
            Example value: 09:00:00~09:30:00
        intent: Intent selector.
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        feed: CASA feed IDs and feed pair selection.
            Example value: 0
        msselect: Raw TaQL WHERE expression to AND with the structured selectors
        outputspw: select spws to output, same syntax of spw.("" = all)
        gainfactor: Gain factor to multiply correction term.
        dtem_dh: temperature gradient [K/km], e.g. -5.6. ("" = Tool default)
        h0: scale height for water [km], e.g. 2.0. ("" = Tool default)
        atmtype: Atmospheric type.
        atmdetail: Expose parameters for detailed configuration of ATM model if True.
        altitude: Site altitude [m].
        temperature: Ambient temperature [K].
        pressure: Ambient pressure [mbar].
        humidity: Relative humidity [percent].
        pwv: Zenith water vapor [mm].
        dp: Initial pressure step.
        dpm: Pressure multiplicative factor for steps.
        layerboundaries: Altitude of user-defined temperature profile.
        layertemperature: User-defined temperature profile [K].
    """
    return _call_casa(sdatmcor, locals())

_MAKEMASK_DEFAULTS: dict[str, Any] = {
    'inpfreqs': [],
    'outfreqs': [],
}

def makemask(
    mode: Literal['list', 'copy', 'expand', 'delete', 'setdefaultmask'] = 'list',
    inpimage: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    inpmask: str | list[str] | tuple[str, ...] = '',
    output: StrPath = '',
    overwrite: bool = False,
    inpfreqs: str | list[int] = _MAKEMASK_DEFAULTS['inpfreqs'],
    outfreqs: str | list[int] = _MAKEMASK_DEFAULTS['outfreqs'],
) -> Any:
    """Create, copy, expand, delete, or set default image masks

    CASA's ``makemask``: its parameters, defaults and return value.

    Parameters:
        mode: Mask manipulation mode.
            Example value: 'list'
        inpimage: Input image or list of images.
        inpmask: Input mask(s), internal masks, or CRTF regions.
        output: Output CASA image path
        overwrite: Replace an existing output file
            Example value: false
        inpfreqs: Input channel or frequency range to read masks from.
        outfreqs: Output channel or frequency range onto which to expand masks.
    """
    return _call_casa(makemask, locals())

_IMFIT_DEFAULTS: dict[str, Any] = {
    'includepix': [],
    'excludepix': [],
}

def imfit(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    box: str = '',
    region: StrPath | Mapping[str, ParameterData] = '',
    chans: str | int | list[int] = '',
    stokes: str = '',
    mask: str = '',
    includepix: float | list[float] | tuple[float, ...] = _IMFIT_DEFAULTS['includepix'],
    excludepix: float | list[float] | tuple[float, ...] = _IMFIT_DEFAULTS['excludepix'],
    residual: StrPath = '',
    model: StrPath = '',
    estimates: StrPath = '',
    logfile: StrPath = '',
    append: bool = True,
    newestimates: StrPath = '',
    complist: StrPath = '',
    overwrite: bool = False,
    dooff: bool = False,
    offset: float = 0.0,
    fixoffset: bool = False,
    stretch: bool = False,
    rms: float | str | Mapping[str, ParameterData] = 0,
    noisefwhm: float | str | Mapping[str, ParameterData] = '',
    summary: StrPath = '',
) -> Any:
    """Fit two-dimensional Gaussian components to an image

    CASA's ``imfit``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        region: CRTF text, region file, or casacore region record.
            Example value: target.crtf
        chans: Channel selection for component fitting.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        includepix: Inclusive range of pixel values to include: [min, max] in either order; one value b is [-|b|, |b|]; -1 includes all.
            Example value: [0.002, 100.0]
        excludepix: Range of pixel values to exclude, [min, max]; -1 excludes none.
            Example value: [-0.1, 0.1]
        residual: Residual output image.
        model: Model output image.
        estimates: Input estimates file.
        logfile: Fit log output.
        append: Append to logfile.
            Example value: true
        newestimates: Updated estimates output.
        complist: Component list.
        overwrite: Replace an existing output file
            Example value: false
        dooff: Fit zero-level offset.
            Example value: false
        offset: Initial offset.
            Example value: 0.0
        fixoffset: Hold offset fixed.
            Example value: false
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        rms: RMS noise estimate used in uncertainty calculation.
        noisefwhm: Noise correlation beam FWHM.
        summary: Summary output.
    """
    return _call_casa(imfit, locals())

def imcontsub(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    linefile: StrPath = '',
    contfile: StrPath = '',
    fitorder: int = 0,
    region: str = '',
    box: str | list[int] | list[str] = '',
    chans: str = '',
    stokes: str = '',
) -> Any:
    """Subtract polynomial continuum from an image cube

    CASA's ``imcontsub``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        linefile: Line output image.
        contfile: Continuum output image.
        fitorder: Polynomial fit order.
            Example value: 0
        region: Restrict the image to a region file or region expression.
            Example value: target.crtf
        box: Direction pixel box selection.
            Example value: 10,15,60,75
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
    """
    return _call_casa(imcontsub, locals())

_IMCOLLAPSE_DEFAULTS: dict[str, Any] = {
    'axes': [],
}

def imcollapse(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    function: str = '',
    axes: int | str | list[int] | list[str] = _IMCOLLAPSE_DEFAULTS['axes'],
    outfile: StrPath = '',
    box: str = '',
    region: str = '',
    chans: str = '',
    stokes: str = '',
    mask: str = '',
    overwrite: bool = False,
    stretch: bool = False,
) -> Any:
    """Collapse an image along specified axes

    CASA's ``imcollapse``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        function: Collapse aggregation function.
        axes: Axes to collapse, as integer indices or axis names.
        outfile: Write the output image to this path.
            Example value: result.image
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        region: Restrict the image to a region file or region expression.
            Example value: target.crtf
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        overwrite: Replace an existing output file
            Example value: false
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
    """
    return _call_casa(imcollapse, locals())

def imsmooth(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    kernel: str = 'gauss',
    major: str | float | Mapping[str, ParameterData] = '',
    minor: str | float | Mapping[str, ParameterData] = '',
    pa: str | float | Mapping[str, ParameterData] = '',
    targetres: bool = False,
    kimage: StrPath = '',
    scale: float = -1.0,
    region: StrPath | Mapping[str, ParameterData] = '',
    box: str = '',
    chans: str = '',
    stokes: str = '',
    mask: str = '',
    outfile: StrPath = '',
    stretch: bool = False,
    overwrite: bool = False,
    beam: str | Mapping[str, ParameterData] = '',
) -> Any:
    """Smooth an image with a Gaussian, boxcar, or image kernel

    CASA's ``imsmooth``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        kernel: Image spatial smoothing kernel.
        major: Major axis size or kernel width.
        minor: Minor axis size or kernel width.
        pa: Smoothing kernel position angle.
        targetres: Interpret major/minor/pa as target beam resolution.
        kimage: Kernel image path for image convolution.
        scale: Kernel normalization scale factor.
        region: CRTF text, region file, or casacore region record.
            Example value: target.crtf
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        outfile: Write the output image to this path.
            Example value: result.image
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        overwrite: Replace an existing output file
            Example value: false
        beam: Target or kernel restoring beam record.
    """
    return _call_casa(imsmooth, locals())

def imval(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    region: StrPath | Mapping[str, ParameterData] = '',
    box: str = '',
    chans: str = '',
    stokes: str = '',
) -> Any:
    """Extract pixel values and mask from an image region

    CASA's ``imval``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        region: CRTF text, region file, or casacore region record.
            Example value: target.crtf
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
    """
    return _call_casa(imval, locals())

_IMREBIN_DEFAULTS: dict[str, Any] = {
    'factor': [],
}

def imrebin(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    outfile: StrPath = '',
    factor: int | list[int] | tuple[int, ...] = _IMREBIN_DEFAULTS['factor'],
    region: StrPath | Mapping[str, ParameterData] = '',
    box: str = '',
    chans: str = '',
    stokes: str = '',
    mask: str = '',
    dropdeg: bool = False,
    overwrite: bool = False,
    stretch: bool = False,
    crop: bool = True,
) -> Any:
    """Rebin an image by integer factors along selected axes

    CASA's ``imrebin``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        outfile: Write the output image to this path.
            Example value: result.image
        factor: Integer binning factors per axis.
        region: CRTF text, region file, or casacore region record.
            Example value: target.crtf
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        dropdeg: Drop the degenerate axes from the output.
            Example value: false
        overwrite: Replace an existing output file
            Example value: false
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        crop: Crop trailing pixels that do not form a full bin.
    """
    return _call_casa(imrebin, locals())

def imreframe(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    output: StrPath = '',
    outframe: str = 'lsrk',
    epoch: str = '',
    restfreq: str = '',
) -> Any:
    """Change the spectral reference frame or rest frequency of an image

    CASA's ``imreframe``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        output: Output CASA image path
        outframe: Spectral frame of a cube's output axis
            Example value: LSRK
        epoch: Observation epoch string for spectral frame conversion.
        restfreq: Rest frequency used for velocity-style cube axes
    """
    return _call_casa(imreframe, locals())

def imhistory(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    mode: str = 'list',
    verbose: bool = True,
    origin: str = 'imhistory',
    message: str = '',
) -> Any:
    """List or append CASA image history entries

    CASA's ``imhistory``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        mode: Image history operation mode (list or append).
        verbose: Verbose logging.
            Example value: false
        origin: Origin string recorded with appended history entries.
        message: History message or messages to append.
    """
    return _call_casa(imhistory, locals())

def specflux(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    region: StrPath | Mapping[str, ParameterData] = '',
    box: str = '',
    chans: str = '',
    stokes: str = '',
    mask: str = '',
    stretch: bool = False,
    function: str = 'flux density',
    unit: str = 'km/s',
    major: str | float | Mapping[str, ParameterData] = '',
    minor: str | float | Mapping[str, ParameterData] = '',
    logfile: StrPath = '',
    overwrite: bool = False,
) -> Any:
    """Compute and log a 1D spectral profile from an image

    CASA's ``specflux``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        region: CRTF text, region file, or casacore region record.
            Example value: target.crtf
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        function: Spectral flux profile aggregation function.
        unit: Angular unit of the output's offset axis.
            Example value: arcsec
        major: Major axis size or kernel width.
        minor: Minor axis size or kernel width.
        logfile: Fit log output.
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(specflux, locals())

_SPECFIT_DEFAULTS: dict[str, Any] = {
    'pampest': [],
    'pcenterest': [],
    'pfwhmest': [],
    'pfix': [],
    'gmampcon': [],
    'gmcentercon': [],
    'gmfwhmcon': [],
    'gmampest': [0.0],
    'gmcenterest': [0.0],
    'gmfwhmest': [0.0],
    'goodamprange': [0.0],
    'goodcenterrange': [0.0],
    'goodfwhmrange': [0.0],
}

def specfit(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    box: str = '',
    region: StrPath | Mapping[str, ParameterData] = '',
    chans: str = '',
    stokes: str = '',
    axis: int = -1,
    mask: str | list[str] = '',
    ngauss: int = 1,
    poly: int = -1,
    estimates: StrPath = '',
    minpts: int = 1,
    multifit: bool = False,
    model: StrPath = '',
    residual: StrPath = '',
    amp: StrPath = '',
    amperr: StrPath = '',
    center: StrPath = '',
    centererr: StrPath = '',
    fwhm: StrPath = '',
    fwhmerr: StrPath = '',
    integral: StrPath = '',
    integralerr: StrPath = '',
    wantreturn: bool = True,
    stretch: bool = False,
    logresults: bool = True,
    pampest: float | list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['pampest'],
    pcenterest: float | list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['pcenterest'],
    pfwhmest: float | list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['pfwhmest'],
    pfix: float | list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['pfix'],
    gmncomps: int | list[int] | tuple[int, ...] = 0,
    gmampcon: float | list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['gmampcon'],
    gmcentercon: float | list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['gmcentercon'],
    gmfwhmcon: float | list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['gmfwhmcon'],
    gmampest: list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['gmampest'],
    gmcenterest: list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['gmcenterest'],
    gmfwhmest: list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['gmfwhmest'],
    gmfix: str | list[str] | tuple[str, ...] = '',
    logfile: StrPath = '',
    append: bool = True,
    pfunc: str | list[str] | tuple[str, ...] = '',
    goodamprange: list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['goodamprange'],
    goodcenterrange: list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['goodcenterrange'],
    goodfwhmrange: list[float] | tuple[float, ...] = _SPECFIT_DEFAULTS['goodfwhmrange'],
    sigma: StrPath | float | NDArray[Any] | list[ParameterData] | tuple[ParameterData, ...] = '',
    outsigma: StrPath = '',
) -> Any:
    """Fit 1D Gaussian, Lorentzian, and polynomial models along a spectral axis

    CASA's ``specfit``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        region: CRTF text, region file, or casacore region record.
            Example value: target.crtf
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        axis: Axis index along which to operate.
        mask: Clean mask of usemask='user': a mask image, CRTF regions, or a list of them; empty to clean everywhere.
            Example value: 'box[[100pix,100pix],[150pix,150pix]]'
        ngauss: Number of Gaussian components to fit.
        poly: Degree of baseline polynomial to fit simultaneously (-1 to disable).
        estimates: Input estimates file.
        minpts: Minimum unmasked points required to fit a spectrum.
        multifit: Fit each spatial pixel individually.
        model: Model output image.
        residual: Residual output image.
        amp: Output image name prefix for fitted amplitudes.
        amperr: Output image name prefix for fitted amplitude errors.
        center: Output image name prefix for fitted centers.
        centererr: Output image name prefix for fitted center errors.
        fwhm: Output image name prefix for fitted FWHMs.
        fwhmerr: Output image name prefix for fitted FWHM errors.
        integral: Output image name prefix for fitted integrals.
        integralerr: Output image name prefix for fitted integral errors.
        wantreturn: Return fit results dictionary to Python.
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        logresults: Log fit results to the CASA logger.
        pampest: Initial polynomial/Gaussian amplitude estimates.
        pcenterest: Initial Gaussian center estimates.
        pfwhmest: Initial Gaussian FWHM estimates.
        pfix: Fixed parameter flags for profile components.
        gmncomps: Number of components per Gaussian multiplet.
        gmampcon: Amplitude ratio constraints for Gaussian multiplets.
        gmcentercon: Center offset constraints for Gaussian multiplets.
        gmfwhmcon: FWHM ratio constraints for Gaussian multiplets.
        gmampest: Initial amplitude estimates for Gaussian multiplets.
        gmcenterest: Initial center estimates for Gaussian multiplets.
        gmfwhmest: Initial FWHM estimates for Gaussian multiplets.
        gmfix: Fixed parameter specifications for Gaussian multiplets.
        logfile: Fit log output.
        append: Append to logfile.
            Example value: true
        pfunc: Profile component function types (gaussian or lorentzian).
        goodamprange: Valid amplitude range for accepted fits.
        goodcenterrange: Valid center range for accepted fits.
        goodfwhmrange: Valid FWHM range for accepted fits.
        sigma: Noise / standard deviation weights for spectral fitting.
        outsigma: Output noise image written during fitting.
    """
    return _call_casa(specfit, locals())

def specsmooth(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    outfile: StrPath = '',
    box: str = '',
    chans: str = '',
    stokes: str = '',
    region: StrPath | Mapping[str, ParameterData] = '',
    mask: str = '',
    overwrite: bool = False,
    stretch: bool = False,
    axis: int = -1,
    function: str = 'hanning',
    width: int = 2,
    dmethod: str = 'copy',
) -> Any:
    """Hanning or boxcar smooth an image along a spectral axis

    CASA's ``specsmooth``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        outfile: Write the output image to this path.
            Example value: result.image
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        region: CRTF text, region file, or casacore region record.
            Example value: target.crtf
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        overwrite: Replace an existing output file
            Example value: false
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        axis: Axis index along which to operate.
        function: Spectral smoothing kernel function.
        width: Boxcar kernel width in channels.
        dmethod: Decimation method for spectral smoothing.
    """
    return _call_casa(specsmooth, locals())

_SPXFIT_DEFAULTS: dict[str, Any] = {
    'spxest': [],
    'spxfix': [],
    'div': [],
}

def spxfit(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    box: str = '',
    region: str = '',
    chans: str = '',
    stokes: str = '',
    axis: int = -1,
    mask: str = '',
    minpts: int = 1,
    multifit: bool = False,
    spxtype: str = 'plp',
    spxest: list[float] | tuple[float, ...] = _SPXFIT_DEFAULTS['spxest'],
    spxfix: list[bool] | tuple[bool, ...] = _SPXFIT_DEFAULTS['spxfix'],
    div: str | float | list[ParameterData] = _SPXFIT_DEFAULTS['div'],
    spxsol: StrPath = '',
    spxerr: StrPath = '',
    model: StrPath = '',
    residual: StrPath = '',
    wantreturn: bool = True,
    stretch: bool = False,
    logresults: bool = True,
    logfile: StrPath = '',
    append: bool = True,
    sigma: StrPath | float | NDArray[Any] | list[ParameterData] | tuple[ParameterData, ...] = '',
    outsigma: StrPath = '',
) -> Any:
    """Fit power-law or logarithmic spectral models across frequency planes or images

    CASA's ``spxfit``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        region: Restrict the image to a region file or region expression.
            Example value: target.crtf
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        axis: Axis index along which to operate.
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        minpts: Minimum unmasked points required to fit a spectrum.
        multifit: Fit each spatial pixel individually.
        spxtype: Spectral model type (plp or ltp).
        spxest: Initial parameter estimates for spectral index fit.
        spxfix: Flags fixing spectral index parameters during fit.
        div: Frequency divisor for spectral index fitting.
        spxsol: Output image name prefix for fitted spectral index parameters.
        spxerr: Output image name prefix for spectral index parameter errors.
        model: Model output image.
        residual: Residual output image.
        wantreturn: Return fit results dictionary to Python.
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        logresults: Log fit results to the CASA logger.
        logfile: Fit log output.
        append: Append to logfile.
            Example value: true
        sigma: Noise / standard deviation weights for spectral fitting.
        outsigma: Output noise image written during fitting.
    """
    return _call_casa(spxfit, locals())

def rmfit(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    rm: StrPath = '',
    rmerr: StrPath = '',
    pa0: StrPath = '',
    pa0err: StrPath = '',
    nturns: StrPath = '',
    chisq: StrPath = '',
    sigma: float = -1.0,
    rmfg: float = 0.0,
    rmmax: float = 0.0,
    maxpaerr: float = 1e+30,
) -> Any:
    """Solve for Faraday rotation measure and intrinsic polarization angle

    CASA's ``rmfit``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        rm: Output rotation measure image.
        rmerr: Output rotation measure error image.
        pa0: Output intrinsic polarization angle image.
        pa0err: Output intrinsic polarization angle error image.
        nturns: Output image of 180-degree phase ambiguity turns.
        chisq: Output reduced chi-squared image.
        sigma: Thermal noise in Stokes Q and U.
        rmfg: Foreground rotation measure removed prior to fitting.
        rmmax: Maximum rotation measure magnitude to solve for.
        maxpaerr: Maximum allowed polarization angle error in degrees.
    """
    return _call_casa(rmfit, locals())

_IMDEV_DEFAULTS: dict[str, Any] = {
    'grid': [1, 1],
}

def imdev(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    outfile: StrPath = '',
    region: StrPath | Mapping[str, ParameterData] = '',
    box: str = '',
    chans: str = '',
    stokes: str = '',
    mask: str = '',
    overwrite: bool = False,
    stretch: bool = False,
    grid: list[int] | tuple[int, ...] = _IMDEV_DEFAULTS['grid'],
    anchor: str | list[int] = 'ref',
    xlength: str | int = '1pix',
    ylength: str | int = '1pix',
    interp: str = 'cubic',
    stattype: str = 'sigma',
    statalg: str = 'classic',
    zscore: float = -1.0,
    maxiter: int = -1,
) -> Any:
    """Compute local statistical deviation images across a grid

    CASA's ``imdev``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        outfile: Write the output image to this path.
            Example value: result.image
        region: CRTF text, region file, or casacore region record.
            Example value: target.crtf
        box: Select a rectangular pixel range with the two corner coordinates.
            Example value: 10,15,60,75
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        stokes: Stokes selector.
            Example value: I
        mask: Keep pixels where the image mask expression is true.
            Example value: "cube.image" > 0.002
        overwrite: Replace an existing output file
            Example value: false
        stretch: Stretch the mask along the image's other axes if necessary and possible.
            Example value: false
        grid: Grid spacing in pixels for local deviation estimation.
        anchor: Grid anchor pixel coordinate or 'ref'.
        xlength: Box/circle x-length in pixels or angular units.
        ylength: Box y-length in pixels or angular units.
        interp: Semicolon-separated interpolation modes aligned to --gaintables: linear, nearest, nearest,linear
        stattype: Statistic computed in each local region.
        statalg: Statistics algorithm to use for computing variances. Supported values are "chauvenet", "classic", "fit-half", and "hinges-fences". Minimum match is supported, although the full string must be specified for the subparameters to appear in the inputs list.
        zscore: Z-score cutoff.
            Example value: -1.0
        maxiter: Maximum iterations.
            Example value: -1
    """
    return _call_casa(imdev, locals())

_IMBASELINE_DEFAULTS: dict[str, Any] = {
    'edge': [0, 0],
    'addwn': [0],
    'rejwn': [],
}

def imbaseline(
    imagename: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    linefile: StrPath = '',
    output_cont: bool = False,
    bloutput: StrPath = '',
    maskmode: str = 'list',
    chans: str = '',
    thresh: float = 5.0,
    avg_limit: int = 4,
    minwidth: int = 4,
    edge: int | list[int] | tuple[int, ...] = _IMBASELINE_DEFAULTS['edge'],
    blfunc: str = 'poly',
    order: int = 5,
    npiece: int = 3,
    applyfft: bool = True,
    fftthresh: float | str = 3.0,
    addwn: int | list[int] | tuple[int, ...] = _IMBASELINE_DEFAULTS['addwn'],
    rejwn: int | list[int] | tuple[int, ...] = _IMBASELINE_DEFAULTS['rejwn'],
    blparam: str = '',
    clipniter: int = 0,
    clipthresh: float = 3.0,
    dirkernel: Literal['none', 'gaussian', 'boxcar', 'image'] = 'none',
    major: str | float | Mapping[str, ParameterData] = '',
    minor: str | float | Mapping[str, ParameterData] = '',
    pa: str | float | Mapping[str, ParameterData] = '',
    kimage: StrPath = '',
    scale: float = -1.0,
    spkernel: Literal['none', 'gaussian', 'boxcar'] = 'none',
    kwidth: int = 5,
) -> Any:
    """Fit and subtract spectral baselines across an image cube

    CASA's ``imbaseline``: its parameters, defaults and return value.

    Parameters:
        imagename: Input CASA image path
            Example value: cube.image
        linefile: Line output image.
        output_cont: Write fitted continuum image instead of continuum-subtracted line image.
        bloutput: name(s) of file(s) in which best-fit parameters are written
        maskmode: mode of setting additional channel masks. "list" and "auto" are available now.
        chans: Select channels by index or inclusive range.
            Example value: 5~12
        thresh: S/N threshold for linefinder
        avg_limit: channel averaging for broad lines
        minwidth: the minimum channel width to detect as a line
        edge: channels to drop at beginning and end of spectrum
        blfunc: baseline model function ["poly", "chebyshev", "cspline", "sinusoid", or "variable"(expert mode)]
        order: order of baseline model function
        npiece: number of element polynomials for cubic spline curve
        applyfft: automatically set wave numbers of sinusoids
        fftthresh: threshold to select wave numbers of sinusoids
        addwn: additional wave numbers to use
        rejwn: wave numbers NOT to use
        blparam: text file that stores per spectrum fit parameters
        clipniter: maximum iteration number for iterative fitting
        clipthresh: clipping threshold for iterative fitting
        dirkernel: Directional spatial smoothing kernel before baseline fitting.
        major: Major axis size or kernel width.
        minor: Minor axis size or kernel width.
        pa: Smoothing kernel position angle.
        kimage: Kernel image path for image convolution.
        scale: Kernel normalization scale factor.
        spkernel: Spectral smoothing kernel before baseline fitting.
        kwidth: Kernel width in channels. Gaussian width is its FWHM.
    """
    return _call_casa(imbaseline, locals())

def uvcontsub(
    vis: StrPath = '',
    outputvis: StrPath = '',
    field: str = '',
    spw: str = '',
    scan: str = '',
    intent: str = '',
    array: str = '',
    observation: str = '',
    datacolumn: str = 'data',
    fitspec: str | Mapping[str, ParameterData] = '',
    fitmethod: Literal['gsl', 'casacore', 'GSL', 'CASACORE'] = 'gsl',
    fitorder: int = 0,
    writemodel: bool = False,
) -> Any:
    """Subtract continuum from visibility data and write output MeasurementSet.

    CASA's ``uvcontsub``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        outputvis: Output MeasurementSet path.
        field: CASA flagdata field selector.
            Example value: 0
        spw: CASA flagdata spw selector.
            Example value: 0:5~12
        scan: CASA flagdata scan selector.
        intent: CASA flagdata intent selector.
        array: CASA subarray selection by ARRAY_ID.
            Example value: 0
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        datacolumn: Visibility data column used by the surface.
            Example value: data
        fitspec: Line-free spectral window/channel specification for continuum fitting
        fitmethod: Continuum polynomial fitting solver
        fitorder: Polynomial fit order.
            Example value: 0
        writemodel: Write fitted continuum model into MODEL_DATA column of input MS
    """
    return _call_casa(uvcontsub, locals())

def phaseshift(
    vis: StrPath = '',
    outputvis: StrPath = '',
    keepmms: bool = True,
    field: str = '',
    spw: str = '',
    scan: str = '',
    intent: str = '',
    array: str = '',
    observation: str = '',
    datacolumn: str = 'all',
    phasecenter: str | Mapping[str, ParameterData] = '',
) -> Any:
    """Shift the phase center of a MeasurementSet.

    CASA's ``phaseshift``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        outputvis: Output MeasurementSet path.
        keepmms: Preserve MMS structure.
            Example value: true
        field: CASA flagdata field selector.
            Example value: 0
        spw: CASA flagdata spw selector.
            Example value: 0:5~12
        scan: CASA flagdata scan selector.
        intent: CASA flagdata intent selector.
        array: CASA subarray selection by ARRAY_ID.
            Example value: 0
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        datacolumn: Visibility data column used by the surface.
            Example value: data
        phasecenter: FIELD row number or CASA direction measure for the output spectral frame.
    """
    return _call_casa(phaseshift, locals())

_FIXVIS_DEFAULTS: dict[str, Any] = {
    'field': [],
    'distances': [],
}

def fixvis(
    vis: StrPath = '',
    outputvis: StrPath = '',
    field: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = _FIXVIS_DEFAULTS['field'],
    refcode: str = '',
    reuse: bool = True,
    phasecenter: str = '',
    distances: str | list[str] | tuple[str, ...] = _FIXVIS_DEFAULTS['distances'],
    datacolumn: str = 'all',
) -> Any:
    """Recalculate UVW coordinates and optionally shift phase center.

    CASA's ``fixvis``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        outputvis: Output MeasurementSet path.
        field: CASA flagdata field selector.
            Example value: 0
        refcode: Target direction reference frame
        reuse: Reuse existing UVW coordinates as a starting point
        phasecenter: FIELD row number or CASA direction measure for the output spectral frame.
        distances: List of object distances for refocusing
        datacolumn: Visibility data column used by the surface.
            Example value: data
    """
    return _call_casa(fixvis, locals())

_FIXPLANETS_DEFAULTS: dict[str, Any] = {
    'field': [],
}

def fixplanets(
    vis: StrPath = '',
    field: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = _FIXPLANETS_DEFAULTS['field'],
    fixuvw: bool = False,
    direction: StrPath = '',
    refant: str | int = 0,
    reftime: str = 'first',
) -> Any:
    """Attach ephemerides or fix moving-target directions and UVW coordinates.

    CASA's ``fixplanets``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        field: CASA flagdata field selector.
            Example value: 0
        fixuvw: Recalculate UVW coordinates after changing planet/field direction
        direction: Target direction or ephemeris table name
        refant: Reference antenna name or index for UVW computation
        reftime: Reference timestamp for POINTING lookup
    """
    return _call_casa(fixplanets, locals())

def cvel2(
    vis: StrPath = '',
    outputvis: StrPath = '',
    keepmms: bool = True,
    passall: bool = False,
    field: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    spw: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    scan: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    antenna: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    correlation: str | list[str] | tuple[str, ...] = '',
    timerange: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    intent: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    array: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    uvrange: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    observation: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    feed: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    datacolumn: str = 'all',
    mode: str = 'channel',
    nchan: int = -1,
    start: str | float = 0,
    width: str | float = 1,
    interpolation: str = 'linear',
    phasecenter: str | int = '',
    restfreq: str = '',
    outframe: str = '',
    veltype: str = 'radio',
    hanning: bool = False,
) -> Any:
    """Regrid a MeasurementSet onto a uniform spectral coordinate system.

    CASA's ``cvel2``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        outputvis: Output MeasurementSet path.
        keepmms: Preserve MMS structure.
            Example value: true
        passall: Pass through unselected data unmodified
        field: CASA flagdata field selector.
            Example value: 0
        spw: CASA flagdata spw selector.
            Example value: 0:5~12
        scan: CASA flagdata scan selector.
        antenna: CASA flagdata antenna selector.
        correlation: CASA flagging agent correlation selection.
            Example value: XX
        timerange: CASA flagdata timerange selector.
            Example value: 09:00:00~09:30:00
        intent: CASA flagdata intent selector.
        array: CASA subarray selection by ARRAY_ID.
            Example value: 0
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        feed: CASA feed IDs and feed pair selection.
            Example value: 0
        datacolumn: Visibility data column used by the surface.
            Example value: data
        mode: How the regridded spectral axis is given: 'channel', 'velocity', 'frequency' or 'channel_b'.
            Example value: 'channel'
        nchan: Number of channels of the regridded spectral axis; -1 for all.
            Example value: -1
        start: First channel number, frequency, or velocity of the regridded spectral axis.
            Example value: 0
        width: Channel width in input channels, frequency, or velocity units.
            Example value: 1
        interpolation: Interpolation the spectral regridding uses.
            Example value: 'linear'
        phasecenter: FIELD row number or CASA direction measure for the output spectral frame.
        restfreq: Rest frequency used for velocity-style cube axes
        outframe: Reference frame of the regridded spectral axis; empty keeps the input's.
            Example value: ''
        veltype: Velocity definition: 'radio' or 'optical'.
            Example value: 'radio'
        hanning: Hanning-smooth the spectra.
            Example value: false
    """
    return _call_casa(cvel2, locals())

_CONJUGATEVIS_DEFAULTS: dict[str, Any] = {
    'spwlist': [],
}

def conjugatevis(
    vis: StrPath = '',
    spwlist: int | list[int] | tuple[int, ...] = _CONJUGATEVIS_DEFAULTS['spwlist'],
    outputvis: StrPath = '',
    overwrite: bool = False,
) -> Any:
    """Conjugate complex visibility columns in a MeasurementSet.

    CASA's ``conjugatevis``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        spwlist: Spectral window IDs whose visibilities should be conjugated
        outputvis: Output MeasurementSet path.
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(conjugatevis, locals())

def visstat(
    vis: StrPath = '',
    axis: Literal['data_desc_id', 'field_id', 'flag', 'imaginary', 'feed1', 'flag_row', 'interval', 'imag', 'phase', 'array_id', 'amp', 'real', 'antenna2', 'weight_spectrum', 'scan_number', 'amplitude', 'uvrange', 'antenna1', 'feed2', 'time', 'scan'] = 'amplitude',
    datacolumn: str = 'data',
    useflags: bool = True,
    spw: str = '',
    field: str = '',
    selectdata: bool = True,
    antenna: str = '',
    uvrange: str = '',
    timerange: str = '',
    correlation: str = '',
    scan: str = '',
    array: str = '',
    observation: str | int = '',
    timeaverage: bool = False,
    timebin: str = '0s',
    timespan: str | list[str] | tuple[str, ...] = '',
    maxuvwdistance: float = 0.0,
    disableparallel: bool = False,
    ddistart: int = -1,
    taql: str = '',
    monolithic_processing: bool = False,
    intent: str | int | list[str] | list[int] | tuple[str, ...] | tuple[int, ...] = '',
    reportingaxes: Literal['ddid', 'field', 'integration'] = 'ddid',
    doquantiles: bool = True,
) -> Any:
    """Compute descriptive statistics over MeasurementSet columns.

    CASA's ``visstat``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        axis: MeasurementSet quantity over which statistics are computed
        datacolumn: Visibility data column used by the surface.
            Example value: data
        useflags: Exclude flagged data from visibility statistics
        spw: CASA flagdata spw selector.
            Example value: 0:5~12
        field: CASA flagdata field selector.
            Example value: 0
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        antenna: CASA flagdata antenna selector.
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        timerange: CASA flagdata timerange selector.
            Example value: 09:00:00~09:30:00
        correlation: CASA flagging agent correlation selection.
            Example value: XX
        scan: CASA flagdata scan selector.
        array: CASA subarray selection by ARRAY_ID.
            Example value: 0
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        timeaverage: Average in time over timebin.
            Example value: false
        timebin: Averaging time bin, a time quantity as CASA writes it.
            Example value: '0s'
        timespan: Let time averages span 'scan', 'state' or both.
            Example value: ''
        maxuvwdistance: Largest UVW change, in metres, a time average may span.
            Example value: 0.0
        disableparallel: CASA's internal control of parallel processing.
            Example value: false
        ddistart: CASA's internal first data-description id.
            Example value: -1
        taql: TaQL expression that selects rows.
            Example value: ''
        monolithic_processing: CASA's internal control of multi-MS processing.
            Example value: false
        intent: CASA flagdata intent selector.
        reportingaxes: Axis over which statistics are partitioned
        doquantiles: Compute median, quartiles, and median absolute deviation
    """
    return _call_casa(visstat, locals())

_VISHEAD_DEFAULTS: dict[str, Any] = {
    'listitems': ['telescope', 'observer', 'project', 'field', 'freq_group_name', 'spw_name', 'schedule', 'schedule_type', 'release_date'],
}

def vishead(
    vis: StrPath = '',
    mode: Literal['put', 'get', 'summary', 'list', ''] = 'summary',
    listitems: str | list[str] | tuple[str, ...] = _VISHEAD_DEFAULTS['listitems'],
    hdkey: str = '',
    hdindex: str = '',
    hdvalue: str | bool | float | list[ParameterData] | tuple[ParameterData, ...] | NDArray[Any] = '',
) -> Any:
    """Inspect or edit MeasurementSet header keywords.

    CASA's ``vishead``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        mode: vishead inspection or editing mode
        listitems: Keyword names to list in list mode
        hdkey: Header keyword to update when mode is put.
        hdindex: Zero-based index when accessing array header keywords
        hdvalue: Header value to write for add or put.
    """
    return _call_casa(vishead, locals())

def listvis(
    vis: StrPath = '',
    options: str = 'ap',
    datacolumn: str = 'data',
    field: str = '',
    spw: str = '*',
    selectdata: bool = False,
    antenna: str = '',
    timerange: str = '',
    correlation: str = '',
    scan: str = '',
    feed: str = '',
    array: str = '',
    observation: str | int = '',
    uvrange: str = '',
    average: Literal['', 'none', 'chan', 'both', 'time'] = '',
    showflags: bool = False,
    pagerows: int = 50,
    listfile: StrPath = '',
) -> Any:
    """List visibility records from a MeasurementSet.

    CASA's ``listvis``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        options: Display options such as ap or ri
        datacolumn: Visibility data column used by the surface.
            Example value: data
        field: CASA flagdata field selector.
            Example value: 0
        spw: CASA flagdata spw selector.
            Example value: 0:5~12
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        antenna: CASA flagdata antenna selector.
        timerange: CASA flagdata timerange selector.
            Example value: 09:00:00~09:30:00
        correlation: CASA flagging agent correlation selection.
            Example value: XX
        scan: CASA flagdata scan selector.
        feed: CASA feed IDs and feed pair selection.
            Example value: 0
        array: CASA subarray selection by ARRAY_ID.
            Example value: 0
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        uvrange: Accepts a CASA variant and converts it to selector text during MeasurementSet selection.
            Example value: 0
        average: Averaging mode for visibility listing
        showflags: Display flag state beside listed visibilities
        pagerows: Maximum rows per page. Zero or a negative value prints a continuous listing.
            Example value: 50
        listfile: Write the task's listing to a new text file. Empty writes to the terminal.
            Example value: solutions.txt
    """
    return _call_casa(listvis, locals())

def listhistory(
    vis: StrPath = '',
) -> Any:
    """List HISTORY subtable entries of a MeasurementSet.

    CASA's ``listhistory``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
    """
    return _call_casa(listhistory, locals())

_FLAGCMD_DEFAULTS: dict[str, Any] = {
    'tablerows': [],
    'rowlist': [],
}

def flagcmd(
    vis: StrPath = '',
    inpmode: Literal['table', 'list', 'xml'] = 'table',
    inpfile: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    tablerows: int | list[int] | tuple[int, ...] = _FLAGCMD_DEFAULTS['tablerows'],
    reason: str | list[str] | tuple[str, ...] = 'any',
    useapplied: bool = False,
    tbuff: float | list[float] | tuple[float, ...] = 0.0,
    ants: str = '',
    action: Literal['apply', 'clear', 'plot', 'list', 'extract', 'unapply'] = 'apply',
    flagbackup: bool = True,
    clearall: bool = False,
    rowlist: int | list[int] | tuple[int, ...] = _FLAGCMD_DEFAULTS['rowlist'],
    plotfile: StrPath = '',
    savepars: bool = False,
    outfile: str = '',
    overwrite: bool = True,
) -> Any:
    """Manipulate and apply FLAG_CMD flagging commands.

    CASA's ``flagcmd``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        inpmode: Source mode for input flag commands
        inpfile: File, files or list of flag commands to apply in list mode.
            Example value: ''
        tablerows: Row indices of FLAG_CMD table to process
        reason: Select list-mode flag commands by their reason.
            Example value: 'any'
        useapplied: Select commands already marked as APPLIED
        tbuff: Time buffer in seconds that pads each flag command's time range.
            Example value: 0.0
        ants: Antennas to select for plotting flag commands
        action: Operation to perform on flag commands
        flagbackup: Create a flagmanager backup before mutating flags.
            Example value: true
        clearall: Clear all rows from FLAG_CMD when action is clear
        rowlist: Selected FLAG_CMD row indices
        plotfile: Name of plot file to save automatically
        savepars: Save the flag commands to FLAG_CMD or to outfile.
            Example value: false
        outfile: File that receives the saved flag commands; empty for the FLAG_CMD table.
            Example value: flags.txt
        overwrite: Let savepars replace an existing command file.
            Example value: true
    """
    return _call_casa(flagcmd, locals())

def defintent(
    vis: StrPath = '',
    intent: str = '',
    mode: str = '',
    outputvis: StrPath = '',
    scan: str = '',
    field: str = '',
    obsid: str = '',
) -> Any:
    """Add or replace scan observing intents in STATE and MAIN.

    CASA's ``defintent``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        intent: Observing intent string to assign in STATE
        mode: How the regridded spectral axis is given: 'channel', 'velocity', 'frequency' or 'channel_b'.
            Example value: 'channel'
        outputvis: Output MeasurementSet path.
        scan: CASA flagdata scan selector.
        field: CASA flagdata field selector.
            Example value: 0
        obsid: Observation ID selection
    """
    return _call_casa(defintent, locals())

def asdmsummary(
    asdm: StrPath = '',
) -> Any:
    """Summarize an ASDM/SDM dataset structure.

    CASA's ``asdmsummary``: its parameters, defaults and return value.

    Parameters:
        asdm: Name of input ASDM file (directory)
    """
    return _call_casa(asdmsummary, locals())

def listsdm(
    sdm: StrPath = '',
) -> Any:
    """Inspect SDM observation metadata and return scan summary.

    CASA's ``listsdm``: its parameters, defaults and return value.

    Parameters:
        sdm: Input Science Data Model (SDM/ASDM) directory
    """
    return _call_casa(listsdm, locals())

def plotants(
    vis: StrPath = '',
    figfile: StrPath = '',
    antindex: bool = False,
    logpos: bool = False,
    exclude: str = '',
    checkbaselines: bool = False,
    title: str = '',
    showgui: bool = True,
) -> Any:
    """Plot antenna positions of a MeasurementSet.

    CASA's ``plotants``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        figfile: Output figure filename
        antindex: Label antennas with both name and ID
        logpos: Use logarithmic radial coordinates for antenna positions
        exclude: Antenna IDs or names to exclude from plotting
        checkbaselines: Only plot antennas present in the MAIN table
        title: Override the plot title
        showgui: Request an interactive plot display in addition to any file output.
    """
    return _call_casa(plotants, locals())

def importuvfits(
    fitsfile: StrPath = '',
    vis: StrPath = '',
    antnamescheme: Literal['new', 'old'] = 'old',
) -> Any:
    """Convert a UVFITS file into a MeasurementSet.

    CASA's ``importuvfits``: its parameters, defaults and return value.

    Parameters:
        fitsfile: Input FITS file path
        vis: Output MeasurementSet path for FITS import
            Example value: imported.ms
        antnamescheme: Use CASA `new` or `old` antenna names
            Example value: new
    """
    return _call_casa(importuvfits, locals())

_IMPORTFITSIDI_DEFAULTS: dict[str, Any] = {
    'fitsidifile': [],
}

def importfitsidi(
    fitsidifile: StrPath | list[StrPath] | tuple[StrPath, ...] = _IMPORTFITSIDI_DEFAULTS['fitsidifile'],
    vis: StrPath = '',
    constobsid: bool = False,
    scanreindexgap_s: float = 0.0,
    specframe: str = 'GEO',
    coordframe: str = '',
) -> Any:
    """Convert FITS-IDI file(s) into a MeasurementSet.

    CASA's ``importfitsidi``: its parameters, defaults and return value.

    Parameters:
        fitsidifile: Input FITS-IDI file path or list of paths
        vis: Output MeasurementSet path for FITS import
            Example value: imported.ms
        constobsid: Use constant OBSERVATION_ID across FITS-IDI files
        scanreindexgap_s: Time gap threshold in seconds for scan re-indexing
        specframe: Spectral reference frame for FITS-IDI import
        coordframe: Coordinate frame override for FITS-IDI import
    """
    return _call_casa(importfitsidi, locals())

def listfits(
    fitsfile: StrPath = '',
) -> Any:
    """List FITS HDU headers and summary information.

    CASA's ``listfits``: its parameters, defaults and return value.

    Parameters:
        fitsfile: Input FITS file path
    """
    return _call_casa(listfits, locals())

_MSUVBIN_DEFAULTS: dict[str, Any] = {
    'imsize': [100],
}

def msuvbin(
    vis: StrPath = '',
    field: str = '',
    spw: str = '',
    taql: str = '',
    outputvis: StrPath = '',
    phasecenter: str = '',
    imsize: int | list[int] | tuple[int, ...] = _MSUVBIN_DEFAULTS['imsize'],
    cell: str | list[str] | tuple[str, ...] = '1arcsec',
    ncorr: int = 1,
    nchan: int = 1,
    start: str = '',
    width: str = '',
    wproject: bool = False,
    memfrac: float = 0.5,
    mode: Literal['bin', 'write_flags_back'] = 'bin',
    flagbackup: bool = False,
) -> Any:
    """Grid visibility data onto a regular UVW plane MeasurementSet.

    CASA's ``msuvbin``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        field: CASA flagdata field selector.
            Example value: 0
        spw: CASA flagdata spw selector.
            Example value: 0:5~12
        taql: TaQL expression that selects rows.
            Example value: ''
        outputvis: Output MeasurementSet path.
        phasecenter: FIELD row number or CASA direction measure for the output spectral frame.
        imsize: Image dimensions in pixels
            Example value: 512
        cell: Image cell size
            Example value: '1arcsec'
        ncorr: Number of output correlation products (1, 2, or 4)
        nchan: Number of channels of the regridded spectral axis; -1 for all.
            Example value: -1
        start: First channel number, frequency, or velocity of the regridded spectral axis.
            Example value: 0
        width: Channel width in input channels, frequency, or velocity units.
            Example value: 1
        wproject: Apply W-projection gridding when binning visibilities
        memfrac: Fraction of available memory to allocate for UV grid
        mode: msuvbin binning or flag-backpropagation mode
        flagbackup: Create a flagmanager backup before mutating flags.
            Example value: true
    """
    return _call_casa(msuvbin, locals())

def msuvbinflag(
    binnedvis: StrPath,
    method: str = 'radial_per_plane',
    nsigma: float = 5.0,
    doplot: bool = False,
) -> Any:
    """Flag outlier binned visibilities in an msuvbin MeasurementSet.

    CASA's ``msuvbinflag``: its parameters, defaults and return value.

    Parameters:
        binnedvis: Input UV-binned MeasurementSet from msuvbin
        method: Outlier flagging method over the UV grid
        nsigma: Robust-RMS stopping multiplier
            Example value: 0.0
        doplot: Generate diagnostic radial profile plots
    """
    return _call_casa(msuvbinflag, locals())

def sdtimeaverage(
    infile: StrPath = '',
    datacolumn: str = 'float_data',
    field: str = '',
    spw: str = '',
    timerange: str = '',
    scan: str = '',
    antenna: str = '',
    timebin: str = 'all',
    timespan: str = 'scan',
    outfile: StrPath = '',
) -> Any:
    """Average single-dish spectra over time bins

    CASA's ``sdtimeaverage``: its parameters, defaults and return value.

    Parameters:
        infile: Input MeasurementSet.
            Example value: input.ms
        datacolumn: Visibility data column used by the surface.
            Example value: data
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        timerange: CASA time selection passed to the MeasurementSet parser as literal text.
            Example value: 09:00:00~09:30:00
        scan: Applycal scan selector text.
        antenna: Applycal antenna selector text.
        timebin: Averaging time bin, a time quantity as CASA writes it.
            Example value: '0s'
        timespan: Scan, state and field boundaries allowed within an averaging interval.
            Example value: scan
        outfile: Output smoothed MeasurementSet.
            Example value: smooth.ms
    """
    return _call_casa(sdtimeaverage, locals())

def sdpolaverage(
    infile: StrPath = '',
    datacolumn: str = 'data',
    antenna: str = '',
    field: str = '',
    spw: str = '',
    timerange: str = '',
    scan: str = '',
    intent: str = '',
    polaverage: str = '',
    outfile: StrPath = '',
) -> Any:
    """Average single-dish spectra over orthogonal polarization pairs

    CASA's ``sdpolaverage``: its parameters, defaults and return value.

    Parameters:
        infile: Input MeasurementSet.
            Example value: input.ms
        datacolumn: Visibility data column used by the surface.
            Example value: data
        antenna: Applycal antenna selector text.
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spw: Applycal spw selector text.
            Example value: 0:5~12
        timerange: CASA time selection passed to the MeasurementSet parser as literal text.
            Example value: 09:00:00~09:30:00
        scan: Applycal scan selector text.
        intent: Intent selector.
        polaverage: Polarization averaging mode.
            Example value: stokes
        outfile: Output smoothed MeasurementSet.
            Example value: smooth.ms
    """
    return _call_casa(sdpolaverage, locals())

_SDFIXSCAN_DEFAULTS: dict[str, Any] = {
    'infiles': [],
    'direction': [],
}

def sdfixscan(
    infiles: StrPath | list[StrPath] | tuple[StrPath, ...] = _SDFIXSCAN_DEFAULTS['infiles'],
    mode: str = 'fft_mask',
    numpoly: int = 2,
    beamsize: float = 0.0,
    smoothsize: float | str = 2.0,
    direction: float | list[float] = _SDFIXSCAN_DEFAULTS['direction'],
    maskwidth: float | list[float] = 1.0,
    tmax: float = 0.0,
    tmin: float = 0.0,
    outfile: StrPath = '',
    overwrite: bool = False,
) -> Any:
    """Remove scanning stripes from single-dish images using basket-weaving or pressed-out subtraction

    CASA's ``sdfixscan``: its parameters, defaults and return value.

    Parameters:
        infiles: Input single-dish image path or list of image paths.
            Example value: ['scan_x.im', 'scan_y.im']
        mode: Scanning-noise removal mode ('fft_mask' for basket-weaving or 'model' for pressed-out).
            Example value: fft_mask
        numpoly: Polynomial order fitted along the scan direction in pressed-out mode.
            Example value: 2
        beamsize: Beam FWHM size in arcseconds for pressed-out smoothing.
            Example value: 300.0
        smoothsize: Smoothing beam size as a scale factor of beamsize or an angular quantity string.
            Example value: 2.0
        direction: Scan position angle(s) in degrees counterclockwise from the horizontal axis.
            Example value: [0.0, 90.0]
        maskwidth: Half-width percentage(s) of the Fourier-space scan mask in basket-weaving mode.
            Example value: 20.0
        tmax: Upper pixel-value threshold (0.0 with tmin=0.0 disables thresholding).
            Example value: 0.5
        tmin: Lower pixel-value threshold (0.0 with tmax=0.0 disables thresholding).
            Example value: -0.1
        outfile: Write the output image to this path.
            Example value: result.image
        overwrite: Replace an existing output file
            Example value: false
    """
    return _call_casa(sdfixscan, locals())

_WIDEBANDPBCOR_DEFAULTS: dict[str, Any] = {
    'spwlist': [0],
    'chanlist': [0],
    'weightlist': [0.0],
}

def widebandpbcor(
    vis: StrPath = '',
    imagename: StrPath = '',
    nterms: int = 2,
    threshold: str = '',
    action: Literal['calcalpha', 'pbcor'] = 'pbcor',
    reffreq: str = '',
    pbmin: float = 0.2,
    field: str = '',
    spwlist: int | list[int] | tuple[int, ...] = _WIDEBANDPBCOR_DEFAULTS['spwlist'],
    chanlist: int | list[int] | tuple[int, ...] = _WIDEBANDPBCOR_DEFAULTS['chanlist'],
    weightlist: float | list[float] | tuple[float, ...] = _WIDEBANDPBCOR_DEFAULTS['weightlist'],
) -> Any:
    """Perform wideband primary-beam correction and compute spectral index and curvature on MT-MFS images.

    CASA's ``widebandpbcor``: its parameters, defaults and return value.

    Parameters:
        vis: One input MeasurementSet path.
            Example value: 'observation.ms'
        imagename: Output CASA image prefix
            Example value: result.image
        nterms: Number of Taylor terms.
            Example value: 1
        threshold: Intensity threshold with units (e.g. '1mJy') above which spectral index and curvature are calculated.
            Example value: 1mJy
        action: Wideband PB action.
            Example value: pbcor
        reffreq: Reference frequency.
        pbmin: Minimum PB.
            Example value: 0.2
        field: CASA field selector text. Empty selects every field.
            Example value: 0
        spwlist: List of spectral window IDs at which to evaluate the primary beam.
            Example value: [0, 0]
        chanlist: List of channel indices paired with spwlist at which to evaluate the primary beam.
            Example value: [2, 9, 16]
        weightlist: List of relative weights paired with spwlist and chanlist for fitting the PB Taylor spectrum.
            Example value: [1.0, 1.0]
    """
    return _call_casa(widebandpbcor, locals())

_APPARENTSENS_DEFAULTS: dict[str, Any] = {
    'imsize': [100],
    'cell': [],
    'uvtaper': [''],
}

def apparentsens(
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    field: str | list[str] | tuple[str, ...] = '',
    spw: str | list[str] | tuple[str, ...] = '',
    intent: str | list[str] | tuple[str, ...] = '',
    selectdata: bool = True,
    timerange: str | list[str] | tuple[str, ...] = '',
    uvrange: str | list[str] | tuple[str, ...] = '',
    antenna: str | list[str] | tuple[str, ...] = '',
    scan: str | list[str] | tuple[str, ...] = '',
    observation: str | int = '',
    imsize: int | list[int] | tuple[int, ...] = _APPARENTSENS_DEFAULTS['imsize'],
    cell: str | list[str] | tuple[str, ...] = _APPARENTSENS_DEFAULTS['cell'],
    stokes: str = 'I',
    specmode: Literal['cont', 'cube', 'cubedata', 'cubesource', 'mfs', 'mvc'] = 'mfs',
    weighting: Literal['briggs', 'briggsabs', 'briggsbwtaper', 'natural', 'radial', 'superuniform', 'uniform'] = 'natural',
    robust: float = 0.5,
    npixels: int = 0,
    uvtaper: str | list[str] | tuple[str, ...] = _APPARENTSENS_DEFAULTS['uvtaper'],
) -> Any:
    """Calculate apparent point-source sensitivity and its ratio relative to natural weighting.

    CASA's ``apparentsens``: its parameters, defaults and return value.

    Parameters:
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        field: CASA field selector, one per MeasurementSet or one for all
            Example value: 0
        spw: Comma-separated SPECTRAL_WINDOW_ID integers, one per MeasurementSet or one for all
            Example value: 0,2
        intent: Intent selector, one per MeasurementSet or one for all
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        timerange: CASA time selection, exact text, one per MeasurementSet or one for all
            Example value: 09:00:00~09:30:00
        uvrange: UV range selector, one per MeasurementSet or one for all
        antenna: CASA antenna (baseline) selection, exact text, one per MeasurementSet or one for all
            Example value: ea05
        scan: Syntax-preserving numeric scan selection, one per MeasurementSet or one for all
            Example value: 1
        observation: Accepts selector text or an observation ID. Preserve the input type for HISTORY.
            Example value: 0
        imsize: Image dimensions in pixels
            Example value: 512
        cell: Image cell size
            Example value: '1arcsec'
        stokes: Stokes selector.
            Example value: I
        specmode: MFS continuum imaging; cube with CASA Doppler/frame handling; cubedata in the native data frame; or cubesource tracked in the source rest frame
            Example value: mfs
        weighting: Visibility weighting policy
            Example value: natural
        robust: Briggs robust parameter when weighting=briggs or briggsbwtaper
            Example value: 0.5
        npixels: Size, in pixels, of the uv cell of super-uniform and Briggs weighting; 0 for the default.
            Example value: 0
        uvtaper: Gaussian taper of the imaging weights: [bmaj], [bmaj, bmin] or [bmaj, bmin, bpa]; [''] is none.
            Example value: ['10arcsec']
    """
    return _call_casa(apparentsens, locals())

_SDINTIMAGING_DEFAULTS: dict[str, Any] = {
    'imsize': [],
    'cell': [],
    'restfreq': [],
    'pointingoffsetsigdev': [],
    'scales': [],
    'restoringbeam': [],
    'uvtaper': [''],
}

def sdintimaging(
    usedata: Literal['int', 'sd', 'sdint'] = 'sdint',
    sdimage: str = '',
    sdpsf: StrPath | float = '',
    sdgain: float = 1.0,
    dishdia: float = 0.0,
    vis: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    selectdata: bool = True,
    field: str | list[str] | tuple[str, ...] = '',
    spw: str | list[str] | tuple[str, ...] = '',
    timerange: str | list[str] | tuple[str, ...] = '',
    uvrange: str | list[str] | tuple[str, ...] = '',
    antenna: str | list[str] | tuple[str, ...] = '',
    scan: str | list[str] | tuple[str, ...] = '',
    observation: str = '',
    intent: str | list[str] | tuple[str, ...] = '',
    datacolumn: str = 'corrected',
    imagename: StrPath = '',
    imsize: int | list[int] | tuple[int, ...] = _SDINTIMAGING_DEFAULTS['imsize'],
    cell: str | list[str] | tuple[str, ...] = _SDINTIMAGING_DEFAULTS['cell'],
    phasecenter: str = '',
    stokes: str = 'I',
    projection: str = 'SIN',
    startmodel: StrPath | list[StrPath] | tuple[StrPath, ...] = '',
    specmode: Literal['cont', 'cube', 'cubedata', 'cubesource', 'mfs', 'mvc'] = 'mfs',
    reffreq: str = '',
    nchan: int = -1,
    start: str = '',
    width: str = '',
    outframe: str = 'LSRK',
    veltype: str = 'radio',
    restfreq: str | list[str] | tuple[str, ...] = _SDINTIMAGING_DEFAULTS['restfreq'],
    interpolation: Literal['cubic', 'linear', 'nearest'] = 'linear',
    perchanweightdensity: bool = True,
    gridder: Literal['awp2', 'awphpg', 'awproject', 'awprojectft', 'ft', 'ftmosaic', 'gridft', 'imagemosaic', 'mosaic', 'mosaicft', 'standard', 'widefield', 'wproject', 'wprojectft'] = 'standard',
    facets: int = 1,
    psfphasecenter: str = '',
    wprojplanes: int = 1,
    vptable: str = '',
    mosweight: bool = True,
    aterm: bool = True,
    psterm: bool = False,
    wbawp: bool = True,
    cfcache: StrPath = '',
    usepointing: bool = False,
    computepastep: float = 360.0,
    rotatepastep: float = 360.0,
    pointingoffsetsigdev: float | list[float] | tuple[float, ...] = _SDINTIMAGING_DEFAULTS['pointingoffsetsigdev'],
    pblimit: float = 0.2,
    deconvolver: Literal['asp', 'clark', 'clark_exp', 'clarkstokes', 'clarkstokes_exp', 'hogbom', 'mem', 'mtmfs', 'multiscale'] = 'hogbom',
    scales: float | list[float] | tuple[float, ...] = _SDINTIMAGING_DEFAULTS['scales'],
    nterms: int = 2,
    smallscalebias: float = 0.0,
    restoration: bool = True,
    restoringbeam: str | list[str] | tuple[str, ...] = _SDINTIMAGING_DEFAULTS['restoringbeam'],
    pbcor: bool = False,
    weighting: Literal['briggs', 'briggsabs', 'briggsbwtaper', 'natural', 'radial', 'superuniform', 'uniform'] = 'natural',
    robust: float = 0.5,
    noise: str = '1.0Jy',
    npixels: int = 0,
    uvtaper: str | list[str] | tuple[str, ...] = _SDINTIMAGING_DEFAULTS['uvtaper'],
    niter: int = 0,
    gain: float = 0.1,
    threshold: str | float = 0.0,
    nsigma: float = 0.0,
    cycleniter: int = -1,
    cyclefactor: float = 1.0,
    minpsffraction: float = 0.05,
    maxpsffraction: float = 0.8,
    interactive: bool = False,
    fullsummary: bool = False,
    nmajor: int = -1,
    usemask: Literal['auto-multithresh', 'pb', 'user'] = 'user',
    mask: str | list[str] | tuple[str, ...] = '',
    pbmask: float = 0.0,
    sidelobethreshold: float = 3.0,
    noisethreshold: float = 5.0,
    lownoisethreshold: float = 1.5,
    negativethreshold: float = 0.0,
    smoothfactor: float = 1.0,
    minbeamfrac: float = 0.3,
    cutthreshold: float = 0.01,
    growiterations: int = 75,
    dogrowprune: bool = True,
    minpercentchange: float = -1.0,
    verbose: bool = False,
    fastnoise: bool = True,
    restart: bool = True,
    calcres: bool = True,
    calcpsf: bool = True,
) -> Any:
    """Image interferometer data on the joint cube or multi-term grid. Single-dish combination is tracked in #2750.

    CASA's ``sdintimaging``: its parameters, defaults and return value.
    Only CASA's defaults are accepted for ``interactive`` where CASA reads
    them (see #980).
    Only CASA's defaults are accepted for ``computepastep``,
    ``rotatepastep`` where CASA reads them (see #1070).

    Parameters:
        usedata: Choose interferometer, single-dish or joint imaging.
            Example value: 'sdint'
        sdimage: Single-dish input image cube.
            Example value: ''
        sdpsf: Single-dish point spread function.
            Example value: ''
        sdgain: Relative weight of the single-dish contribution.
            Example value: 1.0
        dishdia: Effective single-dish diameter in metres.
            Example value: 0.0
        vis: Input MeasurementSet path or paths.
            Example value: input.ms
        selectdata: Whether detailed data-selection controls are enabled.
            Example value: true
        field: CASA field selector, one per MeasurementSet or one for all
            Example value: 0
        spw: Comma-separated SPECTRAL_WINDOW_ID integers, one per MeasurementSet or one for all
            Example value: 0,2
        timerange: CASA time selection, exact text, one per MeasurementSet or one for all
            Example value: 09:00:00~09:30:00
        uvrange: UV range selector, one per MeasurementSet or one for all
        antenna: CASA antenna (baseline) selection, exact text, one per MeasurementSet or one for all
            Example value: ea05
        scan: Syntax-preserving numeric scan selection, one per MeasurementSet or one for all
            Example value: 1
        observation: Observation selection applied to every MeasurementSet
            Example value: 1
        intent: Intent selector, one per MeasurementSet or one for all
        datacolumn: Visibility data column used by the surface.
            Example value: data
        imagename: Output CASA image prefix
            Example value: result.image
        imsize: CASA tsdimaging's imsize.
        cell: Image cell size
            Example value: '1arcsec'
        phasecenter: Image centre: a direction, 'TRACKFIELD', an ephemeris, or a field id; empty for the first selected field.
            Example value: 'J2000 19h59m28.5s +40d44m01.5s'
        stokes: Stokes selector.
            Example value: I
        projection: Spherical projection of the image's direction axes.
            Example value: 'SIN'
        startmodel: CASA image in Jy/pixel that the model starts from, or one per Taylor term
            Example value: deep.model
        specmode: MFS continuum imaging; cube with CASA Doppler/frame handling; cubedata in the native data frame; or cubesource tracked in the source rest frame
            Example value: mfs
        reffreq: Reference frequency.
        nchan: Number of channels of the regridded spectral axis; -1 for all.
            Example value: -1
        start: First channel of a cube: a channel number, a frequency or a velocity; empty for the first selected channel.
            Example value: '1.4GHz'
        width: Cube-axis width as channels, frequency, or velocity
            Example value: 1
        outframe: Spectral frame of a cube's output axis
            Example value: LSRK
        veltype: Velocity convention of a cube's velocity start and axis
            Example value: RADIO
        restfreq: Rest frequencies of a cube's velocity axis; empty for the source's.
            Example value: ['1.420405752GHz']
        interpolation: Spectral interpolation mode for cube gridding
            Example value: linear
        perchanweightdensity: Use per-output-channel density estimates for cube weighting; CASA defaults this on for specmode=cube and off for cubedata
            Example value: cube:true,cubedata:false
        gridder: CASA tclean gridder family
            Example value: standard
        facets: Number of wide-field image facets
            Example value: 1
        psfphasecenter: Phase centre the mosaic PSF is made at; empty for phasecenter.
            Example value: ''
        wprojplanes: Explicit wproject plane budget
        vptable: Voltage-pattern table of the primary beams; empty for the built-in models.
            Example value: ''
        mosweight: Weigh the visibility density of each mosaic field on its own.
            Example value: true
        aterm: Include the antenna aperture illumination in the AW-projection kernels.
            Example value: true
        psterm: Include the prolate-spheroidal anti-aliasing function in the AW-projection kernels.
            Example value: false
        wbawp: Use frequency-dependent A-terms in wideband AW projection.
            Example value: true
        cfcache: Read-only CASA AW convolution-function cache input
            Example value: /data/cf-cache
        usepointing: Use POINTING-table directions instead of FIELD phase centers
            Example value: false
        computepastep: Parallactic-angle step, in degrees, between computed A-terms.
            Example value: 360.0
        rotatepastep: Parallactic-angle step, in degrees, between rotated A-terms.
            Example value: 360.0
        pointingoffsetsigdev: Comma-separated AW pointing grouping/refresh thresholds; non-pairs use CASA 600,600
            Example value: 0
        pblimit: Primary-beam cutoff of .pb's support and pixel mask and of the mosaic flat-noise normalization; negative leaves uncorrected products unmasked
            Example value: 0.2
        deconvolver: Minor-cycle algorithm used for deconvolution
            Example value: hogbom
        scales: Multiscale component sizes in pixels
        nterms: Number of Taylor terms.
            Example value: 1
        smallscalebias: CASA multiscale bias in [-1, 1]
            Example value: 0.0
        restoration: Restore the model with the clean beam and write the restored image.
            Example value: true
        restoringbeam: Restoring beam: empty for each plane's fitted beam, 'common' for one beam over all planes, or a beam's axes and angle
            Example value: []
        pbcor: Write mosaic primary-beam-corrected image products
            Example value: false
        weighting: Visibility weighting policy
            Example value: natural
        robust: Briggs robust parameter when weighting=briggs or briggsbwtaper
            Example value: 0.5
        noise: Noise per visibility of weighting='briggsabs'.
            Example value: '1.0Jy'
        npixels: Size, in pixels, of the uv cell of super-uniform and Briggs weighting; 0 for the default.
            Example value: 0
        uvtaper: Gaussian taper of the imaging weights: [bmaj], [bmaj, bmin] or [bmaj, bmin, bpa]; [''] is none.
            Example value: ['10arcsec']
        niter: Minor-cycle iteration budget; ignored when Dirty Only is enabled
            Example value: 0
        gain: Minor-cycle loop gain
            Example value: 0.1
        threshold: Absolute CLEAN threshold in Jy/beam; ignored when Dirty Only is enabled
            Example value: 0.0Jy
        nsigma: Robust-RMS stopping multiplier
            Example value: 0.0
        cycleniter: Most minor-cycle iterations, per plane, before a major cycle; -1 for niter.
            Example value: -1
        cyclefactor: Scale factor used for cycle-threshold derivation
            Example value: 1.0
        minpsffraction: Lower clamp for the PSF-fraction controller term
            Example value: 0.05
        maxpsffraction: Upper clamp for the PSF-fraction controller term
            Example value: 0.8
        interactive: Interactive clean.
            Example value: false
        fullsummary: Return each minor cycle's full detail in the summary record.
            Example value: false
        nmajor: Major-cycle limit; -1 keeps CASA's unlimited default
            Example value: -1
        usemask: Clean-mask generation mode
            Example value: user
        mask: Clean mask of usemask='user': a mask image, CRTF regions, or a list of them; empty to clean everywhere.
            Example value: 'box[[100pix,100pix],[150pix,150pix]]'
        pbmask: Primary-beam level of usemask='pb', and the bound of auto-multithresh's mask.
            Example value: 0.0
        sidelobethreshold: Auto-multithresh sidelobe threshold factor
            Example value: 3.0
        noisethreshold: Auto-multithresh noise threshold factor
            Example value: 5.0
        lownoisethreshold: Auto-multithresh mask-growth threshold factor
            Example value: 1.5
        negativethreshold: Auto-multithresh negative-feature threshold factor
            Example value: 0.0
        smoothfactor: Smoothing of auto-multithresh's mask, in beams.
            Example value: 1.0
        minbeamfrac: Auto-multithresh pruning region size as a beam fraction
            Example value: 0.3
        cutthreshold: Fraction of the smoothed mask's peak auto-multithresh keeps.
            Example value: 0.01
        growiterations: Auto-multithresh constrained mask-growth iterations
            Example value: 75
        dogrowprune: Prune auto-multithresh's grown mask.
            Example value: true
        minpercentchange: Mask change, in percent, below which auto-multithresh stops updating a channel; -1 for never.
            Example value: -1.0
        verbose: Verbose logging.
            Example value: false
        fastnoise: Estimate auto-multithresh's noise from the whole residual, unmasked.
            Example value: true
        restart: Continue from the products of an earlier run with the same imagename.
            Example value: true
        calcres: Compute the initial residual image.
            Example value: true
        calcpsf: Compute the PSF image.
            Example value: true
    """
    return _call_casa(sdintimaging, locals())

TASK_SURFACES = ('msexplore', 'listobs', 'calibrate', 'importvla', 'importasdm', 'tclean', 'deconvolve', 'simobserve', 'imhead', 'imstat', 'immoments', 'exportfits', 'mstransform', 'split', 'hanningsmooth', 'applycal', 'gaincal', 'accor', 'blcal', 'fringefit', 'pccor', 'appendantab', 'bandpass', 'fluxscale', 'uvsub', 'ft', 'setjy', 'uvmodelfit', 'clearcal', 'delmod', 'gencal', 'plotms', 'flagdata', 'flagmanager', 'impbcor', 'impv', 'imsubimage', 'imtrans', 'immath', 'imregrid', 'feather', 'importfits', 'msconvert', 'simanalyze', 'tsdimaging', 'concat', 'simalma', 'getjyperkalma', 'getephemtable', 'getcalmodvla', 'getantposalma', 'smoothcal', 'rerefant', 'plotweather', 'initweights', 'statwt', 'calstat', 'listcal', 'plotbandpass', 'predictcomp', 'wvrgcal', 'polcal', 'polfromgain', 'sdcal', 'sdgaincal', 'sdsmooth', 'sdbaseline', 'sdfit', 'sdatmcor', 'makemask', 'imfit', 'imcontsub', 'imcollapse', 'imsmooth', 'imval', 'imrebin', 'imreframe', 'imhistory', 'specflux', 'specfit', 'specsmooth', 'spxfit', 'rmfit', 'imdev', 'imbaseline', 'uvcontsub', 'phaseshift', 'fixvis', 'fixplanets', 'cvel2', 'conjugatevis', 'visstat', 'vishead', 'listvis', 'listhistory', 'flagcmd', 'defintent', 'asdmsummary', 'listsdm', 'plotants', 'importuvfits', 'importfitsidi', 'listfits', 'msuvbin', 'msuvbinflag', 'sdtimeaverage', 'sdpolaverage', 'sdfixscan', 'widebandpbcor', 'apparentsens', 'sdintimaging')

__all__ = ['TASK_SURFACES', 'accor', 'apparentsens', 'appendantab', 'applycal', 'asdmsummary', 'bandpass', 'blcal', 'calibrate', 'calstat', 'clearcal', 'concat', 'conjugatevis', 'cvel2', 'deconvolve', 'defintent', 'delmod', 'exportfits', 'feather', 'fixplanets', 'fixvis', 'flagcmd', 'flagdata', 'flagmanager', 'fluxscale', 'fringefit', 'ft', 'gaincal', 'gencal', 'getantposalma', 'getcalmodvla', 'getephemtable', 'getjyperkalma', 'hanningsmooth', 'imbaseline', 'imcollapse', 'imcontsub', 'imdev', 'imfit', 'imhead', 'imhistory', 'immath', 'immoments', 'impbcor', 'importasdm', 'importfits', 'importfitsidi', 'importuvfits', 'importvla', 'impv', 'imrebin', 'imreframe', 'imregrid', 'imsmooth', 'imstat', 'imsubimage', 'imtrans', 'imval', 'initweights', 'listcal', 'listfits', 'listhistory', 'listobs', 'listsdm', 'listvis', 'makemask', 'msconvert', 'msexplore', 'mstransform', 'msuvbin', 'msuvbinflag', 'pccor', 'phaseshift', 'plotants', 'plotbandpass', 'plotms', 'plotweather', 'polcal', 'polfromgain', 'predictcomp', 'rerefant', 'rmfit', 'sdatmcor', 'sdbaseline', 'sdcal', 'sdfit', 'sdfixscan', 'sdgaincal', 'sdintimaging', 'sdpolaverage', 'sdsmooth', 'sdtimeaverage', 'setjy', 'simalma', 'simanalyze', 'simobserve', 'smoothcal', 'specfit', 'specflux', 'specsmooth', 'split', 'spxfit', 'statwt', 'tclean', 'tsdimaging', 'uvcontsub', 'uvmodelfit', 'uvsub', 'vishead', 'visstat', 'widebandpbcor', 'wvrgcal']
