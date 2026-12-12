// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stateful `mstransformer` tool session (`config`, `open`, `run`, `done`, `mergespwtables`).

use std::ops::RangeInclusive;
use std::path::PathBuf;

use casa_core::cancellation::Cancellation;
use casa_core::quanta::{Quantity, Unit};
use casa_ms::MeasurementSet;
use casa_ms::selection::MsSelection;
use casa_tables::{Table, TableOptions};

use super::selection_metadata::read_subtable_rows;
use super::task_history::TransformTaskHistory;
use super::{
    ContinuumFitOptions, MsRegridOptions, MsTransformError, MsTransformMultiMsOptions,
    MsTransformReport, MsTransformRequest, MsTransformTaskOptions, MsTransformTiling,
    TimeAverageOptions, TransformDataColumn, mstransform_task,
};

/// Configuration dictionary matching CASA 6.7.6.14 `mstransformer.config(pars)`.
#[derive(Debug, Clone)]
pub struct MsTransformerConfig {
    /// Input MeasurementSet or Multi-MS path (`inputms`).
    pub input_ms: PathBuf,
    /// Output MeasurementSet or Multi-MS path (`outputms`).
    pub output_ms: PathBuf,
    /// Data column(s) to transform (`datacolumn`).
    pub data_column: String,
    /// Field selection (`field`).
    pub field: String,
    /// Spectral window / channel selection (`spw`).
    pub spw: String,
    /// Sub-array selection (`array`).
    pub array: String,
    /// Scan selection (`scan`).
    pub scan: String,
    /// Antenna / baseline selection (`antenna`).
    pub antenna: String,
    /// Correlation selection (`correlation`).
    pub correlation: String,
    /// UV-distance selection (`uvrange`).
    pub uvrange: String,
    /// Time range selection (`timerange`).
    pub timerange: String,
    /// Observing intent selection (`intent`).
    pub intent: String,
    /// Observation ID selection (`observation`).
    pub observation: String,
    /// Feed selection (`feed`).
    pub feed: String,
    /// Optional TaQL filter (`taql`).
    pub taql: String,
    /// Re-index subtables and IDs (`reindex`).
    pub reindex: bool,
    /// First output DDI when re-indexing (`ddistart`).
    pub ddi_start: usize,
    /// Preserve flagged rows (`keepflags` — `false` adds `NOT (FLAG_ROW OR ALL(FLAG))`).
    pub keep_flags: bool,
    /// Materialize virtual MODEL_DATA as real column (`realmodelcol`).
    pub real_model_col: bool,
    /// Create/populate WEIGHT_SPECTRUM and SIGMA_SPECTRUM (`usewtspectrum`).
    pub use_wt_spectrum: bool,
    /// Output array tile shape preference (`tileshape`: `[0]`, `[1]`, or `[corr, chan, row]`).
    pub tileshape: Vec<usize>,
    /// Combine selected spectral windows (`combinespws`).
    pub combine_spws: bool,
    /// Apply channel averaging (`chanaverage`).
    pub chan_average: bool,
    /// Per-SPW or scalar channel bin width (`chanbin`).
    pub chan_bin: Vec<usize>,
    /// Apply Hanning smoothing (`hanning`).
    pub hanning: bool,
    /// Optional SPW ID ranges to Hanning-smooth (`smooth_spw`).
    pub smooth_spw: Vec<RangeInclusive<i32>>,
    /// Apply spectral regridding (`regridms`).
    pub regrid_ms: bool,
    /// Regrid mode (`mode`, `nchan`, `start`, `width`, `nspw`, `interpolation`, etc.).
    pub regrid: MsRegridOptions,
    /// Apply time averaging (`timeaverage`).
    pub time_average: bool,
    /// Time bin string (`timebin`, e.g. `"10s"`).
    pub time_bin: String,
    /// Spanning axes for time averaging (`timespan`, e.g. `"scan,state"`).
    pub timespan: String,
    /// Maximum baseline UVW distance for time averaging (`maxuvwdistance`).
    pub max_uvw_distance: f64,
    /// Minimum baselines required when time-averaging (`minbaselines`).
    pub min_baselines: usize,
    /// Apply continuum subtraction (`uvcontsub`).
    pub uvcontsub: bool,
    /// Fit SPW selection for continuum subtraction (`fitspw`).
    pub fit_spw: String,
    /// Polynomial fit order for continuum subtraction (`fitorder`).
    pub fit_order: usize,
    /// Output fitted continuum instead of continuum-subtracted data (`want_cont`).
    pub want_cont: bool,
    /// Create an MMS (`createmms`) or preserve MMS (`keepmms`).
    pub keep_mms: Option<bool>,
    /// Multi-MS partitioning configuration (`separationaxis`, `numsubms`, `monolithic`).
    pub multi_ms: Option<MsTransformMultiMsOptions>,
    /// Optional HISTORY entry to append.
    pub history: Option<TransformTaskHistory>,
    /// Optional cancellation token.
    pub cancel: Option<Cancellation>,
}

impl Default for MsTransformerConfig {
    fn default() -> Self {
        Self {
            input_ms: PathBuf::new(),
            output_ms: PathBuf::new(),
            data_column: "corrected".to_owned(),
            field: String::new(),
            spw: String::new(),
            array: String::new(),
            scan: String::new(),
            antenna: String::new(),
            correlation: String::new(),
            uvrange: String::new(),
            timerange: String::new(),
            intent: String::new(),
            observation: String::new(),
            feed: String::new(),
            taql: String::new(),
            reindex: true,
            ddi_start: 0,
            keep_flags: true,
            real_model_col: false,
            use_wt_spectrum: false,
            tileshape: vec![0],
            combine_spws: false,
            chan_average: false,
            chan_bin: vec![1],
            hanning: false,
            smooth_spw: Vec::new(),
            regrid_ms: false,
            regrid: MsRegridOptions {
                mode: "channel".to_owned(),
                nchan: -1,
                start: String::new(),
                width: String::new(),
                nspw: 1,
                interpolation: "linear".to_owned(),
                phasecenter: String::new(),
                restfreq: String::new(),
                outframe: String::new(),
                veltype: "radio".to_owned(),
                preaverage: false,
            },
            time_average: false,
            time_bin: "0s".to_owned(),
            timespan: String::new(),
            max_uvw_distance: 0.0,
            min_baselines: 0,
            uvcontsub: false,
            fit_spw: String::new(),
            fit_order: 0,
            want_cont: false,
            keep_mms: None,
            multi_ms: None,
            history: None,
            cancel: None,
        }
    }
}

/// Stateful `mstransformer` tool matching `casatools.mstransformer`.
#[derive(Debug, Default)]
pub struct MsTransformerSession {
    config: Option<MsTransformerConfig>,
    opened: Option<(MsTransformRequest, MsTransformTaskOptions)>,
}

impl MsTransformerSession {
    /// Create an unconfigured `mstransformer` session.
    pub fn new() -> Self {
        Self::default()
    }

    /// Configure the session (`mt.config(pars)`).
    ///
    /// # Errors
    /// Returns an error if `input_ms` or `output_ms` is empty.
    pub fn config(&mut self, cfg: MsTransformerConfig) -> Result<(), MsTransformError> {
        if cfg.input_ms.as_os_str().is_empty() {
            return Err(MsTransformError::OpenMeasurementSet {
                path: String::new(),
                source: casa_ms::MsError::InvalidInput("inputms must be specified".into()),
            });
        }
        if cfg.output_ms.as_os_str().is_empty() {
            return Err(MsTransformError::PrepareOutput {
                path: String::new(),
                reason: "outputms must be specified".into(),
            });
        }
        self.config = Some(cfg);
        self.opened = None;
        Ok(())
    }

    /// Open and validate the configured MS and transform options (`mt.open()`).
    ///
    /// # Errors
    /// Returns an error if [`Self::config`] has not been called, `input_ms` cannot be
    /// opened, or transform parameters are invalid.
    pub fn open(&mut self) -> Result<(), MsTransformError> {
        let cfg = self.config.as_ref().ok_or_else(|| {
            MsTransformError::Spectrum("mstransformer.config() must be called before open()".into())
        })?;

        let _input = MeasurementSet::open(&cfg.input_ms).map_err(|source| {
            MsTransformError::OpenMeasurementSet {
                path: cfg.input_ms.display().to_string(),
                source,
            }
        })?;

        let data_column = parse_mstransformer_datacolumn(&cfg.data_column)?;
        let tiling = match cfg.tileshape.as_slice() {
            [] | [0] => Some(MsTransformTiling::Standard),
            [1] => Some(MsTransformTiling::FastMosaic),
            [corr, chan, row] if *corr > 0 && *chan > 0 && *row > 0 => {
                Some(MsTransformTiling::Explicit([*corr, *chan, *row]))
            }
            _ => {
                return Err(MsTransformError::Spectrum(format!(
                    "Invalid tileshape {:?}: expected [0], [1], or [corr, chan, row]",
                    cfg.tileshape
                )));
            }
        };

        let non_empty = |text: &str| (!text.trim().is_empty()).then(|| text.to_owned());
        let width = if cfg.chan_average && cfg.chan_bin.len() == 1 {
            cfg.chan_bin[0].max(1)
        } else {
            1
        };
        let channel_widths = if cfg.chan_average && cfg.chan_bin.len() > 1 {
            Some(cfg.chan_bin.clone())
        } else {
            None
        };

        let time_averaging = if cfg.time_average {
            let seconds = parse_timebin_seconds(&cfg.time_bin)?;
            if seconds <= 0.0 {
                return Err(MsTransformError::Spectrum(
                    "Parameter timebin must be > '0s' to do time averaging".into(),
                ));
            }
            let span = cfg.timespan.to_ascii_lowercase();
            Some(TimeAverageOptions {
                interval_seconds: seconds,
                span_scans: span.contains("scan"),
                span_states: span.contains("state"),
                span_fields: span.contains("field"),
                max_uvw_distance: if cfg.max_uvw_distance > 0.0 {
                    cfg.max_uvw_distance
                } else {
                    0.0
                },
            })
        } else {
            None
        };

        let continuum = if cfg.uvcontsub {
            Some(ContinuumFitOptions {
                fit_spw: cfg.fit_spw.clone(),
                order: cfg.fit_order,
                want_continuum: cfg.want_cont,
                reweight: false,
                iterations: 1,
                threads: 1,
            })
        } else {
            None
        };

        let request = MsTransformRequest {
            input_ms: cfg.input_ms.clone(),
            output_ms: cfg.output_ms.clone(),
            spw: cfg.spw.clone(),
            width,
            data_column,
            selection: MsSelection {
                field: non_empty(&cfg.field),
                spw: non_empty(&cfg.spw),
                array: non_empty(&cfg.array),
                scan: non_empty(&cfg.scan),
                antenna: non_empty(&cfg.antenna),
                correlation: non_empty(&cfg.correlation),
                uvrange: non_empty(&cfg.uvrange),
                timerange: non_empty(&cfg.timerange),
                intent: non_empty(&cfg.intent),
                observation: non_empty(&cfg.observation),
                feed: non_empty(&cfg.feed),
                msselect: non_empty(&cfg.taql),
                ..Default::default()
            },
            keep_flags: cfg.keep_flags,
        };

        let options = MsTransformTaskOptions {
            cancel: cfg.cancel.clone(),
            use_weight_spectrum: cfg.use_wt_spectrum,
            tiling,
            preserve_ids: !cfg.reindex,
            ddi_start: cfg.ddi_start,
            hanning: cfg.hanning,
            hanning_windows: cfg.smooth_spw.clone(),
            combine_spws: cfg.combine_spws,
            continuum,
            regrid: cfg.regrid_ms.then(|| cfg.regrid.clone()),
            channel_widths,
            time_averaging,
            history: cfg.history.clone(),
            keep_mms: cfg.keep_mms,
            multi_ms: cfg.multi_ms,
            ..Default::default()
        };

        self.opened = Some((request, options));
        Ok(())
    }

    /// Execute the configured transformation (`mt.run()`).
    ///
    /// # Errors
    /// Returns an error if [`Self::open`] was not called or `mstransform_task` fails.
    pub fn run(&mut self) -> Result<MsTransformReport, MsTransformError> {
        let (request, options) = self.opened.as_ref().ok_or_else(|| {
            MsTransformError::Spectrum("mstransformer.open() must be called before run()".into())
        })?;
        mstransform_task(request, options)
    }

    /// Close and reset the session (`mt.done()`).
    pub fn done(&mut self) {
        self.opened = None;
        self.config = None;
    }

    /// Merge the `SPECTRAL_WINDOW` subtables from `filenames[1..]` into `filenames[0]`
    /// (`mt.mergespwtables(filenames)`).
    ///
    /// # Errors
    /// Returns an error if reading or appending `SPECTRAL_WINDOW` fails.
    pub fn mergespwtables(filenames: &[PathBuf]) -> Result<(), MsTransformError> {
        let Some(first) = filenames.first() else {
            return Ok(());
        };
        if filenames.len() <= 1 {
            return Ok(());
        }
        let target_spw = first.join("SPECTRAL_WINDOW");
        let mut extra_rows = Vec::new();
        for ms_path in &filenames[1..] {
            let src_spw = ms_path.join("SPECTRAL_WINDOW");
            let table = Table::open(TableOptions::new(&src_spw)).map_err(|source| {
                MsTransformError::MutateMeasurementSet {
                    path: src_spw.display().to_string(),
                    source: Box::new(source),
                }
            })?;
            let indices: Vec<usize> = (0..table.row_count()).collect();
            let rows = read_subtable_rows(&table, &indices).map_err(|source| {
                MsTransformError::MutateMeasurementSet {
                    path: src_spw.display().to_string(),
                    source: Box::new(source),
                }
            })?;
            extra_rows.extend(rows);
        }
        if !extra_rows.is_empty() {
            let mut target =
                casa_ms::open_staged_subtable_for_write(&target_spw).map_err(|source| {
                    MsTransformError::MutateMeasurementSet {
                        path: target_spw.display().to_string(),
                        source: Box::new(source),
                    }
                })?;
            target
                .append_records_in_place(&extra_rows)
                .map_err(|source| MsTransformError::MutateMeasurementSet {
                    path: target_spw.display().to_string(),
                    source: Box::new(source),
                })?;
        }
        Ok(())
    }
}

fn parse_mstransformer_datacolumn(text: &str) -> Result<TransformDataColumn, MsTransformError> {
    match text.trim().to_ascii_uppercase().as_str() {
        "" | "CORRECTED" | "CORRECTED_DATA" => Ok(TransformDataColumn::CorrectedData),
        "DATA" => Ok(TransformDataColumn::Data),
        "MODEL" | "MODEL_DATA" => Ok(TransformDataColumn::ModelData),
        "ALL" => Ok(TransformDataColumn::All),
        "FLOAT_DATA" => Ok(TransformDataColumn::FloatData),
        "LAG_DATA" => Ok(TransformDataColumn::LagData),
        "DATA,MODEL,CORRECTED" => Ok(TransformDataColumn::DataModelCorrected),
        "FLOAT_DATA,DATA" => Ok(TransformDataColumn::FloatDataAndData),
        "LAG_DATA,DATA" => Ok(TransformDataColumn::LagDataAndData),
        other => Err(MsTransformError::Spectrum(format!(
            "Unsupported datacolumn {other:?} for mstransformer"
        ))),
    }
}

fn parse_timebin_seconds(text: &str) -> Result<f64, MsTransformError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(0.0);
    }
    if let Ok(sec) = trimmed.parse::<f64>() {
        return Ok(sec);
    }
    let s = Unit::new("s").expect("second");
    let q = Quantity::read(trimmed)
        .map_err(|_| MsTransformError::Spectrum(format!("Invalid timebin {text:?}")))?;
    q.get_value_in(&s)
        .map_err(|_| MsTransformError::Spectrum(format!("Invalid timebin {text:?}")))
}
