// SPDX-License-Identifier: LGPL-3.0-or-later
//! High-level `uvcontsub` task implementation supporting `fitspec` dicts,
//! `writemodel=True`, `reindex=False`, and `goodness_of_fit` summary statistics.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use casa_core::cancellation::Cancellation;
use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::observation_io::creation::Stage;
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::selection::MsSelection;
use casa_ms::{
    MeasurementSet, MeasurementSetColumnStorage, MeasurementSetColumnWriteMode,
    MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan, MeasurementSetWritePlan,
    MeasurementSetWriteResources, MeasurementSetWriteSession, MsError, VisibilityWriteDestination,
    maximum_visibility_cell_elements,
};
use casa_numerics::continuum::{RowWeights, fit_polynomial_row};
use casa_tables::Table;
use ndarray::{ArrayD, Ix2, IxDyn, ShapeBuilder, s};

use super::evaluate;
use crate::transform::task_history::{TransformTaskHistory, append_task_history};
use crate::transform::{
    MsTransformError, MsTransformRequest, MsTransformTaskOptions, TransformChannelSelection,
    TransformDataColumn, mstransform_task, resolve_transform_channels, scalar_i32,
};

/// Specification of continuum channels and polynomial orders for [`uvcontsub`].
#[derive(Debug, Clone)]
pub enum FitSpec {
    /// Global SPW/channel selector (`""`, `"NONE"`, or CASA SPW selector like `"0:5~19"`).
    Simple(String),
    /// Per-field rules from a CASA `fitspec` dictionary.
    PerField(Vec<FieldFitRule>),
}

impl Default for FitSpec {
    fn default() -> Self {
        Self::Simple(String::new())
    }
}

/// One field entry inside a `fitspec` dictionary.
#[derive(Debug, Clone)]
pub struct FieldFitRule {
    /// Field selector key (e.g., `"0"`, `"0, 1"`, `"3C286"`).
    pub field: String,
    /// Continuum fitting rule for matching fields.
    pub spec: FieldFitSpec,
}

/// Action for a field entry inside a `fitspec` dictionary.
#[derive(Debug, Clone)]
pub enum FieldFitSpec {
    /// Skip continuum fitting (`"NONE"`) and copy visibilities untouched.
    None,
    /// Per-SPW channel and polynomial-order rules.
    BySpw(Vec<SpwFitRule>),
}

/// One SPW entry inside a per-field `fitspec` dictionary.
#[derive(Debug, Clone)]
pub struct SpwFitRule {
    /// SPW selector key (e.g., `"0"`, `"0,1"`).
    pub spw: String,
    /// Channel range selector within the SPW (empty fits all selected channels).
    pub chan: String,
    /// Polynomial fit order for these channels.
    pub fit_order: usize,
}

/// Options matching CASA 6.7.6.14 `uvcontsub`.
#[derive(Debug, Clone)]
pub struct UvContSubOptions {
    /// Input MeasurementSet path.
    pub input_ms: PathBuf,
    /// Output MeasurementSet path (must not already exist).
    pub output_ms: PathBuf,
    /// Field selection.
    pub field: String,
    /// Spectral window / channel selection.
    pub spw: String,
    /// Scan selection.
    pub scan: String,
    /// Observing intent selection.
    pub intent: String,
    /// Sub-array selection.
    pub array: String,
    /// Observation ID selection.
    pub observation: String,
    /// Data column to process (`data`, `corrected`, `model`, `float_data`, `lag_data`).
    pub data_column: String,
    /// Continuum channel / polynomial specification.
    pub fit_spec: FitSpec,
    /// Fitting method (`"gsl"` or `"casacore"`).
    pub fit_method: String,
    /// Default polynomial order when `fit_spec` is `Simple`.
    pub fit_order: usize,
    /// Write fitted continuum model into `MODEL_DATA` of `output_ms`.
    pub write_model: bool,
    /// Optional HISTORY entry to append to `output_ms`.
    pub history: Option<TransformTaskHistory>,
    /// Optional cooperative cancellation token.
    pub cancel: Option<Cancellation>,
}

impl Default for UvContSubOptions {
    fn default() -> Self {
        Self {
            input_ms: PathBuf::new(),
            output_ms: PathBuf::new(),
            field: String::new(),
            spw: String::new(),
            scan: String::new(),
            intent: String::new(),
            array: String::new(),
            observation: String::new(),
            data_column: "data".to_owned(),
            fit_spec: FitSpec::default(),
            fit_method: "gsl".to_owned(),
            fit_order: 0,
            write_model: false,
            history: None,
            cancel: None,
        }
    }
}

#[derive(Debug, Clone)]
struct ResolvedSpwRule {
    channels: Option<BTreeSet<usize>>,
    order: usize,
}

#[derive(Debug, Clone)]
enum FitPlan {
    None,
    Global {
        windows: Option<BTreeMap<i32, BTreeSet<usize>>>,
        order: usize,
    },
    ByField(BTreeMap<i32, BTreeMap<i32, ResolvedSpwRule>>),
}

impl FitPlan {
    fn rule_for(&self, field_id: i32, spw_id: i32) -> Option<(Option<&BTreeSet<usize>>, usize)> {
        match self {
            Self::None => None,
            Self::Global { windows, order } => match windows {
                None => Some((None, *order)),
                Some(map) => map.get(&spw_id).map(|chans| (Some(chans), *order)),
            },
            Self::ByField(fields) => fields
                .get(&field_id)
                .and_then(|spws| spws.get(&spw_id))
                .map(|rule| (rule.channels.as_ref(), rule.order)),
        }
    }
}

/// Run CASA 6.7.6.14-compatible `uvcontsub` on `options.input_ms`, writing the
/// continuum-subtracted MS to `options.output_ms` and returning the
/// `goodness_of_fit` summary record.
///
/// # Errors
/// Returns an error if arguments or `fitspec` are invalid, `output_ms` exists
/// or is empty, the requested data column is absent, or reading/fitting/writing fails.
pub fn uvcontsub(options: &UvContSubOptions) -> Result<RecordValue, MsTransformError> {
    if options.output_ms.as_os_str().is_empty() {
        return Err(MsTransformError::PrepareOutput {
            path: String::new(),
            reason: "parameter outputvis: a name is required for the output MS".into(),
        });
    }
    if options.output_ms.symlink_metadata().is_ok() {
        return Err(MsTransformError::PrepareOutput {
            path: options.output_ms.display().to_string(),
            reason: format!(
                "Output MS ({}) already exists, refusing to overwrite it",
                options.output_ms.display()
            ),
        });
    }
    if options.input_ms == options.output_ms {
        return Err(MsTransformError::SameInputOutput {
            path: options.input_ms.display().to_string(),
        });
    }
    let method = options.fit_method.trim().to_ascii_lowercase();
    if !matches!(method.as_str(), "gsl" | "casacore") {
        return Err(MsTransformError::Spectrum(format!(
            "Unrecognized fit method: {}",
            options.fit_method
        )));
    }
    let (data_col, source_col) = parse_uvcontsub_data_column(&options.data_column)?;

    let input = MeasurementSet::open(&options.input_ms).map_err(|source| {
        MsTransformError::OpenMeasurementSet {
            path: options.input_ms.display().to_string(),
            source,
        }
    })?;
    if !input
        .main_table()
        .schema()
        .is_some_and(|schema| schema.contains_column(source_col.name()))
    {
        return Err(MsTransformError::MissingDataColumn {
            path: options.input_ms.display().to_string(),
            column: source_col.name().to_string(),
        });
    }

    let spw_arg = match options.spw.trim() {
        "" => "*",
        s => s,
    };
    let spw_sel =
        input
            .resolve_spw_selector(spw_arg)
            .map_err(|source| MsTransformError::InvalidSpw {
                selector: options.spw.clone(),
                reason: source.to_string(),
            })?;
    let selected_channels = resolve_transform_channels(&input, &spw_sel, &options.spw)?;
    let fit_plan = resolve_fit_plan(&input, &options.fit_spec, options.fit_order)?;
    drop(input);

    if let Some(parent) = options
        .output_ms
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).map_err(|error| MsTransformError::PrepareOutput {
            path: options.output_ms.display().to_string(),
            reason: error.to_string(),
        })?;
    }

    let stage = Stage::reserve(&options.output_ms, "casa-rs-uvcontsub").map_err(|error| {
        MsTransformError::PrepareOutput {
            path: options.output_ms.display().to_string(),
            reason: error.to_string(),
        }
    })?;

    let non_empty = |s: &str| (!s.trim().is_empty()).then(|| s.to_owned());
    let transform_req = MsTransformRequest {
        input_ms: options.input_ms.clone(),
        output_ms: stage.path().to_path_buf(),
        spw: options.spw.clone(),
        width: 1,
        data_column: data_col,
        selection: MsSelection {
            field: non_empty(&options.field),
            spw: non_empty(&options.spw),
            scan: non_empty(&options.scan),
            intent: non_empty(&options.intent),
            array: non_empty(&options.array),
            observation: non_empty(&options.observation),
            ..Default::default()
        },
        keep_flags: true,
    };
    let transform_opts = MsTransformTaskOptions {
        cancel: options.cancel.clone(),
        preserve_ids: true,
        corrected_or_data: false,
        ..Default::default()
    };

    let result = (|| -> Result<RecordValue, MsTransformError> {
        mstransform_task(&transform_req, &transform_opts)?;
        let summary = apply_uvcontsub_staged(
            stage.path(),
            source_col,
            &selected_channels,
            &fit_plan,
            options.write_model,
            options.cancel.as_ref(),
        )?;
        if let Some(history) = &options.history {
            append_task_history(stage.path(), history)?;
        }
        stage
            .publish_new(&options.output_ms)
            .map_err(|error| MsTransformError::PrepareOutput {
                path: options.output_ms.display().to_string(),
                reason: error.to_string(),
            })?;
        Ok(summary)
    })();

    stage.remove();
    result
}

fn parse_uvcontsub_data_column(
    name: &str,
) -> Result<(TransformDataColumn, OptionalMainColumn), MsTransformError> {
    match name.trim().to_ascii_lowercase().as_str() {
        "" | "data" => Ok((TransformDataColumn::Data, OptionalMainColumn::Data)),
        "corrected" | "corrected_data" => Ok((
            TransformDataColumn::CorrectedData,
            OptionalMainColumn::CorrectedData,
        )),
        "model" | "model_data" => Ok((
            TransformDataColumn::ModelData,
            OptionalMainColumn::ModelData,
        )),
        "float_data" => Ok((
            TransformDataColumn::FloatData,
            OptionalMainColumn::FloatData,
        )),
        "lag_data" => Ok((TransformDataColumn::LagData, OptionalMainColumn::LagData)),
        other => Err(MsTransformError::Spectrum(format!(
            "Unsupported uvcontsub datacolumn: {other}"
        ))),
    }
}

fn resolve_fit_plan(
    ms: &MeasurementSet,
    spec: &FitSpec,
    default_order: usize,
) -> Result<FitPlan, MsTransformError> {
    match spec {
        FitSpec::Simple(text) => {
            let trimmed = text.trim();
            if trimmed == "NONE" {
                return Ok(FitPlan::None);
            }
            if trimmed.is_empty() {
                return Ok(FitPlan::Global {
                    windows: None,
                    order: default_order,
                });
            }
            let spws = ms.resolve_spw_selector(trimmed).map_err(|source| {
                MsTransformError::Spectrum(format!("invalid fitspec {trimmed:?}: {source}"))
            })?;
            let channels = resolve_transform_channels(ms, &spws, trimmed)?;
            let map = channels
                .into_iter()
                .map(|(spw_id, sel)| (spw_id, sel.channels.into_iter().collect()))
                .collect();
            Ok(FitPlan::Global {
                windows: Some(map),
                order: default_order,
            })
        }
        FitSpec::PerField(rules) => {
            let mut seen_fields = BTreeSet::new();
            let mut by_field = BTreeMap::new();
            for rule in rules {
                let fields = ms.resolve_field_selector(&rule.field).map_err(|source| {
                    MsTransformError::Spectrum(format!(
                        "invalid field selector {:?} in fitspec: {source}",
                        rule.field
                    ))
                })?;
                if fields.is_empty() {
                    return Err(MsTransformError::Spectrum(format!(
                        "field selector {:?} in fitspec matched no fields",
                        rule.field
                    )));
                }
                for &fid in &fields {
                    if !seen_fields.insert(fid) {
                        return Err(MsTransformError::Spectrum(format!(
                            "repeated field ID {fid} in fitspec"
                        )));
                    }
                }
                let spw_map = match &rule.spec {
                    FieldFitSpec::None => continue,
                    FieldFitSpec::BySpw(spw_rules) => resolve_field_spw_rules(ms, spw_rules)?,
                };
                for fid in fields {
                    by_field.insert(fid, spw_map.clone());
                }
            }
            Ok(FitPlan::ByField(by_field))
        }
    }
}

fn resolve_field_spw_rules(
    ms: &MeasurementSet,
    spw_rules: &[SpwFitRule],
) -> Result<BTreeMap<i32, ResolvedSpwRule>, MsTransformError> {
    let mut seen_spws = BTreeSet::new();
    let mut map = BTreeMap::new();
    for rule in spw_rules {
        let spw_sel = ms.resolve_spw_selector(&rule.spw).map_err(|source| {
            MsTransformError::Spectrum(format!(
                "invalid SPW selector {:?} in fitspec: {source}",
                rule.spw
            ))
        })?;
        let mut spw_ids = spw_sel.spw_ids().to_vec();
        spw_ids.sort_unstable();
        spw_ids.dedup();
        if spw_ids.is_empty() {
            return Err(MsTransformError::Spectrum(format!(
                "SPW selector {:?} in fitspec matched no SPWs",
                rule.spw
            )));
        }
        for &spw_id in &spw_ids {
            if !seen_spws.insert(spw_id) {
                return Err(MsTransformError::Spectrum(format!(
                    "repeated SPW ID {spw_id} in fitspec"
                )));
            }
        }
        let chan_trim = rule.chan.trim();
        let channels = if chan_trim.is_empty() {
            None
        } else {
            let expr = spw_ids
                .iter()
                .map(|id| format!("{id}:{chan_trim}"))
                .collect::<Vec<_>>()
                .join(",");
            let sel = ms.resolve_spw_selector(&expr).map_err(|source| {
                MsTransformError::Spectrum(format!(
                    "invalid channel selector {expr:?} in fitspec: {source}"
                ))
            })?;
            let resolved = resolve_transform_channels(ms, &sel, &expr)?;
            Some(resolved)
        };
        for spw_id in spw_ids {
            let spw_i32 = spw_id as i32;
            let ch_set = channels.as_ref().and_then(|resolved| {
                resolved
                    .get(&spw_i32)
                    .map(|sel| sel.channels.iter().copied().collect())
            });
            map.insert(
                spw_i32,
                ResolvedSpwRule {
                    channels: ch_set,
                    order: rule.fit_order,
                },
            );
        }
    }
    Ok(map)
}

#[derive(Default)]
struct ChiSqAccum {
    sum_re: f64,
    sum_im: f64,
    min_re: f64,
    min_im: f64,
    max_re: f64,
    max_im: f64,
    count: usize,
}

impl ChiSqAccum {
    fn push(&mut self, re: f64, im: f64) {
        if self.count == 0 {
            self.sum_re = re;
            self.sum_im = im;
            self.min_re = re;
            self.min_im = im;
            self.max_re = re;
            self.max_im = im;
            self.count = 1;
        } else {
            self.sum_re += re;
            self.sum_im += im;
            self.min_re = self.min_re.min(re);
            self.min_im = self.min_im.min(im);
            self.max_re = self.max_re.max(re);
            self.max_im = self.max_im.max(im);
            self.count += 1;
        }
    }

    fn to_record(&self) -> RecordValue {
        let count = self.count as f64;
        let pair = |re, im| {
            Value::Record(RecordValue::new(vec![
                RecordField::new("real", Value::Scalar(ScalarValue::Float64(re))),
                RecordField::new("imag", Value::Scalar(ScalarValue::Float64(im))),
            ]))
        };
        let chi_squared = RecordValue::new(vec![
            RecordField::new("average", pair(self.sum_re / count, self.sum_im / count)),
            RecordField::new("min", pair(self.min_re, self.min_im)),
            RecordField::new("max", pair(self.max_re, self.max_im)),
        ]);
        RecordValue::new(vec![
            RecordField::new("chi_squared", Value::Record(chi_squared)),
            RecordField::new(
                "count",
                Value::Scalar(ScalarValue::Int64(self.count as i64)),
            ),
        ])
    }
}

struct PreparedWindow {
    frequencies: Vec<f64>,
    input_to_output_channel: BTreeMap<usize, usize>,
}

fn apply_uvcontsub_staged(
    ms_path: &Path,
    source_col: OptionalMainColumn,
    selected_channels: &BTreeMap<i32, TransformChannelSelection>,
    fit_plan: &FitPlan,
    write_model: bool,
    cancel: Option<&Cancellation>,
) -> Result<RecordValue, MsTransformError> {
    let mut ms =
        MeasurementSet::open(ms_path).map_err(|source| MsTransformError::OpenMeasurementSet {
            path: ms_path.display().to_string(),
            source,
        })?;
    let total_rows = ms.row_count();
    let vis_col = if source_col == OptionalMainColumn::FloatData {
        "FLOAT_DATA"
    } else if source_col == OptionalMainColumn::LagData {
        "LAG_DATA"
    } else {
        "DATA"
    };
    let use_sigma = source_col == OptionalMainColumn::Data;
    let create_model = write_model && vis_col == "DATA";

    if total_rows == 0 {
        return Ok(build_summary_record(BTreeMap::new()));
    }

    let ddid_to_spw = crate::transform::data_description_spw_map(&ms)?;
    let windows = prepare_windows(&ms, selected_channels)?;
    let main = ms.main_table();
    let ddids = read_i32_col(main, "DATA_DESC_ID", ms_path)?;
    let fields = read_i32_col(main, "FIELD_ID", ms_path)?;
    let scans = read_i32_col(main, "SCAN_NUMBER", ms_path)?;
    let schema = main.schema();
    let has_sigma_spectrum = schema.is_some_and(|s| s.contains_column("SIGMA_SPECTRUM"));
    let has_weight_spectrum = schema.is_some_and(|s| s.contains_column("WEIGHT_SPECTRUM"));
    let has_weight = schema.is_some_and(|s| s.contains_column("WEIGHT"));
    let has_sigma = schema.is_some_and(|s| s.contains_column("SIGMA"));
    let has_flag_row = schema.is_some_and(|s| s.contains_column("FLAG_ROW"));

    let model_exists = schema.is_some_and(|s| s.contains_column("MODEL_DATA"));
    if create_model && !model_exists {
        let model_schema =
            casa_ms::build_table_schema(&[*OptionalMainColumn::ModelData.column_def()])
                .map_err(|e| write_err(ms_path, e))?;
        let def = model_schema
            .column("MODEL_DATA")
            .expect("MODEL_DATA schema")
            .clone();
        ms.main_table_mut()
            .add_column(def, None)
            .map_err(|e| write_err(ms_path, e))?;
    }

    let use_sigma_now = use_sigma || !has_weight;
    let elements = maximum_visibility_cell_elements(&ms).map_err(|e| write_err(ms_path, e))?;
    let vis_dest = VisibilityWriteDestination::new(ms.main_table(), vis_col)
        .map_err(|e| write_err(ms_path, e))?;
    let mut col_plans: Vec<MeasurementSetWriteColumnPlan> = vis_dest.plans(elements, false);
    if has_flag_row {
        col_plans.push(MeasurementSetWriteColumnPlan {
            name: "FLAG_ROW".to_owned(),
            bytes_per_row: 1,
            mode: MeasurementSetColumnWriteMode::Replace,
            storage_manager: MeasurementSetColumnStorage::Persisted,
            tile_shape: None,
            create_source_column: None,
        });
    }
    if create_model {
        col_plans.push(MeasurementSetWriteColumnPlan {
            name: "MODEL_DATA".to_owned(),
            bytes_per_row: elements
                .checked_mul(size_of::<Complex32>())
                .ok_or_else(|| MsTransformError::Spectrum("row size overflow".into()))?,
            mode: if model_exists {
                MeasurementSetColumnWriteMode::Replace
            } else {
                MeasurementSetColumnWriteMode::Create
            },
            storage_manager: MeasurementSetColumnStorage::TiledShape,
            tile_shape: None,
            create_source_column: (!model_exists).then(|| "DATA".to_owned()),
        });
    }
    let resources =
        MeasurementSetWriteResources::from_system_memory(1).map_err(|e| write_err(ms_path, e))?;
    let plan = MeasurementSetWritePlan::selected_row_mutation(
        (0..total_rows).collect(),
        col_plans,
        resources,
    )
    .map_err(|e| write_err(ms_path, e))?;

    let mut stats: BTreeMap<(i32, i32, i32, usize), ChiSqAccum> = BTreeMap::new();
    let context = FitBatchContext {
        vis_col,
        create_model,
        use_sigma: use_sigma_now,
        has_sigma_spectrum,
        has_weight_spectrum,
        has_sigma,
        has_weight,
        has_flag_row,
        ddids: &ddids,
        fields: &fields,
        scans: &scans,
        ddid_to_spw: &ddid_to_spw,
        windows: &windows,
        fit_plan,
        ms_path,
    };

    MeasurementSetWriteSession::mutate_selected_rows(
        &mut ms,
        plan,
        None,
        |reason| MsError::InvalidInput(reason.to_string()),
        |session, ms| {
            let model_dest = create_model
                .then(|| VisibilityWriteDestination::new(ms.main_table(), "MODEL_DATA"))
                .transpose()?;
            loop {
                if cancel.is_some_and(Cancellation::is_cancelled) {
                    return Err(MsError::Interrupted);
                }
                let rows = session.next_mutation_rows().map_err(as_ms_err)?.to_vec();
                if rows.is_empty() {
                    break;
                }
                let batch = process_fit_batch(
                    ms.main_table(),
                    rows,
                    &context,
                    &vis_dest,
                    model_dest.as_ref(),
                    &mut stats,
                )
                .map_err(as_ms_err)?;
                session.write_mutation_batch(ms, batch).map_err(as_ms_err)?;
            }
            Ok(())
        },
    )
    .map_err(|error| write_err(ms_path, error))?;

    Ok(build_summary_record(stats))
}

struct FitBatchContext<'a> {
    vis_col: &'static str,
    create_model: bool,
    use_sigma: bool,
    has_sigma_spectrum: bool,
    has_weight_spectrum: bool,
    has_sigma: bool,
    has_weight: bool,
    has_flag_row: bool,
    ddids: &'a [i32],
    fields: &'a [i32],
    scans: &'a [i32],
    ddid_to_spw: &'a BTreeMap<i32, i32>,
    windows: &'a BTreeMap<i32, PreparedWindow>,
    fit_plan: &'a FitPlan,
    ms_path: &'a Path,
}

fn all_cell_flags_true(flags: &ArrayValue) -> Result<bool, MsTransformError> {
    let ArrayValue::Bool(arr) = flags else {
        return Err(MsTransformError::Spectrum(
            "uvcontsub requires boolean FLAG array".into(),
        ));
    };
    Ok(arr.iter().all(|&f| f))
}

fn process_fit_batch(
    table: &Table,
    rows: Vec<usize>,
    ctx: &FitBatchContext<'_>,
    vis_dest: &VisibilityWriteDestination<'_>,
    model_dest: Option<&VisibilityWriteDestination<'_>>,
    stats: &mut BTreeMap<(i32, i32, i32, usize), ChiSqAccum>,
) -> Result<MeasurementSetMutationBatch, MsTransformError> {
    let mut vis_cells = read_array_cells(table, ctx.vis_col, &rows, ctx.ms_path)?;
    let flag_cells = read_array_cells(table, "FLAG", &rows, ctx.ms_path)?;
    let spec_col = if ctx.use_sigma && ctx.has_sigma_spectrum {
        Some("SIGMA_SPECTRUM")
    } else if !ctx.use_sigma && ctx.has_weight_spectrum {
        Some("WEIGHT_SPECTRUM")
    } else {
        None
    };
    let scalar_col = if ctx.use_sigma && ctx.has_sigma {
        Some("SIGMA")
    } else if !ctx.use_sigma && ctx.has_weight {
        Some("WEIGHT")
    } else {
        None
    };
    let spec_cells = spec_col
        .map(|col| read_array_cells(table, col, &rows, ctx.ms_path))
        .transpose()?;
    let scalar_cells = scalar_col
        .map(|col| read_array_cells(table, col, &rows, ctx.ms_path))
        .transpose()?;

    let mut model_cells = if ctx.create_model {
        Vec::with_capacity(rows.len())
    } else {
        Vec::new()
    };
    let mut flag_rows = if ctx.has_flag_row {
        Vec::with_capacity(rows.len())
    } else {
        Vec::new()
    };

    for (slot, &row) in rows.iter().enumerate() {
        let ddid = ctx.ddids[row];
        let field_id = ctx.fields[row];
        let scan_id = ctx.scans[row];
        let spw_id = ctx.ddid_to_spw.get(&ddid).copied().unwrap_or(ddid);
        let rule = ctx.fit_plan.rule_for(field_id, spw_id);
        let window = ctx.windows.get(&spw_id);
        let vis = &mut vis_cells[slot];
        let flags = &flag_cells[slot];
        if ctx.has_flag_row {
            // Match CASA FreqAxisTVI::flagRow (accumulateFlagCube): FLAG_ROW is true iff all channels/corrs are flagged.
            flag_rows.push(ScalarValue::Bool(all_cell_flags_true(flags)?));
        }
        let spec = spec_cells.as_ref().and_then(|c| c.get(slot));
        let scalar = scalar_cells.as_ref().and_then(|c| c.get(slot));

        let model_cell = fit_single_row(
            vis,
            flags,
            (spec, scalar, ctx.use_sigma),
            window,
            rule,
            ctx.create_model,
            (field_id, scan_id, spw_id),
            stats,
        )?;
        if let Some(model) = model_cell {
            model_cells.push(model);
        }
    }

    let mut columns: Vec<MeasurementSetMutationColumnBatch> = vis_dest
        .batch(table, &rows, vis_cells, None)
        .map_err(|e| write_err(ctx.ms_path, e))?;
    if ctx.has_flag_row {
        columns.push(MeasurementSetMutationColumnBatch {
            name: "FLAG_ROW".to_owned(),
            values: MeasurementSetMutationColumnValues::Scalars(flag_rows),
        });
    }
    if let Some(model_dest) = model_dest {
        columns.extend(
            model_dest
                .batch(table, &rows, model_cells, None)
                .map_err(|e| write_err(ctx.ms_path, e))?,
        );
    }
    Ok(MeasurementSetMutationBatch {
        row_indices: rows,
        columns,
    })
}

#[allow(clippy::too_many_arguments)]
fn fit_single_row(
    vis: &mut ArrayValue,
    flags: &ArrayValue,
    (spec, scalar, use_sigma): (Option<&ArrayValue>, Option<&ArrayValue>, bool),
    window: Option<&PreparedWindow>,
    rule: Option<(Option<&BTreeSet<usize>>, usize)>,
    create_model: bool,
    (field_id, scan_id, spw_id): (i32, i32, i32),
    stats: &mut BTreeMap<(i32, i32, i32, usize), ChiSqAccum>,
) -> Result<Option<ArrayValue>, MsTransformError> {
    let ArrayValue::Bool(flag_arr) = flags else {
        return Err(MsTransformError::Spectrum(
            "uvcontsub requires boolean FLAG array".into(),
        ));
    };
    let flag_view = flag_arr
        .view()
        .into_dimensionality::<Ix2>()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;

    let (Some((fit_chans_in, order)), Some(window)) = (rule, window) else {
        if create_model {
            let zeros = ArrayD::from_elem(IxDyn(flag_view.shape()), Complex32::ZERO);
            return Ok(Some(ArrayValue::Complex32(zeros)));
        }
        return Ok(None);
    };

    let n_corr = flag_view.nrows();
    let n_chan = flag_view.ncols();
    let fit_mask: Vec<bool> = match fit_chans_in {
        None => vec![true; n_chan],
        Some(input_set) => {
            let mut mask = vec![false; n_chan];
            for &in_ch in input_set {
                if let Some(&out_ch) = window.input_to_output_channel.get(&in_ch)
                    && out_ch < n_chan
                {
                    mask[out_ch] = true;
                }
            }
            mask
        }
    };
    if !fit_mask.iter().any(|&include| include) {
        if create_model {
            let zeros = ArrayD::from_elem(IxDyn(flag_view.shape()), Complex32::ZERO);
            return Ok(Some(ArrayValue::Complex32(zeros)));
        }
        return Ok(None);
    }

    let weight_at = |corr: usize, chan: usize| -> f64 {
        let raw = match spec {
            Some(ArrayValue::Float32(arr)) => arr.get([corr, chan]).copied(),
            _ => match scalar {
                Some(ArrayValue::Float32(arr)) => arr.get([corr]).copied(),
                _ => None,
            },
        }
        .unwrap_or(0.0);
        if use_sigma {
            if raw > 0.0 {
                let s = f64::from(raw);
                1.0 / (s * s)
            } else {
                0.0
            }
        } else {
            f64::from(raw)
        }
    };

    let passes = NonZeroUsize::new(1).expect("1 is nonzero");
    match vis {
        ArrayValue::Complex32(arr) => {
            let mut view = arr
                .view_mut()
                .into_dimensionality::<Ix2>()
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            let mut model_arr = create_model
                .then(|| ArrayD::from_elem(IxDyn(&[n_corr, n_chan]).f(), Complex32::ZERO));

            for corr in 0..n_corr {
                let mut spectrum = view.slice_mut(s![corr, ..]);
                let (n_fit, re_coeffs, im_coeffs) = fit_complex_spectrum(
                    &spectrum,
                    &fit_mask,
                    &flag_view,
                    &window.frequencies,
                    corr,
                    order,
                    passes,
                    &weight_at,
                );
                let terms = n_fit.min(order.saturating_add(1));

                let (chi2_re, chi2_im) = if n_fit == 0 {
                    (f64::INFINITY, f64::INFINITY)
                } else if n_fit <= terms {
                    (0.0, 0.0)
                } else {
                    let dof = (n_fit - terms) as f64;
                    let mut sum_re = 0.0_f64;
                    let mut sum_im = 0.0_f64;
                    for (chan, &include) in fit_mask.iter().enumerate() {
                        let w = weight_at(corr, chan);
                        if include && !flag_view[[corr, chan]] && w.is_finite() && w > 0.0 {
                            let x = window.frequencies[chan];
                            let fit_re = evaluate(&re_coeffs, x);
                            let fit_im = evaluate(&im_coeffs, x);
                            let dr = f64::from(spectrum[chan].re) - fit_re;
                            let di = f64::from(spectrum[chan].im) - fit_im;
                            sum_re += w * dr * dr;
                            sum_im += w * di * di;
                        }
                    }
                    (sum_re / dof, sum_im / dof)
                };
                stats
                    .entry((field_id, scan_id, spw_id, corr))
                    .or_default()
                    .push(chi2_re, chi2_im);

                for (chan, &x) in window.frequencies.iter().enumerate() {
                    let model_re = evaluate_f32(&re_coeffs, x);
                    let model_im = evaluate_f32(&im_coeffs, x);
                    let orig = spectrum[chan];
                    let sub = Complex32::new(orig.re - model_re, orig.im - model_im);
                    spectrum[chan] = sub;
                    if let Some(m) = model_arr.as_mut() {
                        m[[corr, chan]] = Complex32::new(orig.re - sub.re, orig.im - sub.im);
                    }
                }
            }
            Ok(model_arr.map(ArrayValue::Complex32))
        }
        ArrayValue::Float32(arr) => {
            let mut view = arr
                .view_mut()
                .into_dimensionality::<Ix2>()
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            for corr in 0..n_corr {
                let mut spectrum = view.slice_mut(s![corr, ..]);
                let (n_fit, coeffs) = fit_float_spectrum(
                    &spectrum,
                    &fit_mask,
                    &flag_view,
                    &window.frequencies,
                    corr,
                    order,
                    passes,
                    &weight_at,
                );
                let terms = n_fit.min(order.saturating_add(1));
                let chi2_re = if n_fit == 0 {
                    f64::INFINITY
                } else if n_fit <= terms {
                    0.0
                } else {
                    let dof = (n_fit - terms) as f64;
                    let mut sum_re = 0.0_f64;
                    for (chan, &include) in fit_mask.iter().enumerate() {
                        let w = weight_at(corr, chan);
                        if include && !flag_view[[corr, chan]] && w.is_finite() && w > 0.0 {
                            let dr = f64::from(spectrum[chan])
                                - evaluate(&coeffs, window.frequencies[chan]);
                            sum_re += w * dr * dr;
                        }
                    }
                    sum_re / dof
                };
                stats
                    .entry((field_id, scan_id, spw_id, corr))
                    .or_default()
                    .push(chi2_re, 0.0);

                for (chan, &x) in window.frequencies.iter().enumerate() {
                    spectrum[chan] -= evaluate_f32(&coeffs, x);
                }
            }
            Ok(None)
        }
        _ => Err(MsTransformError::Spectrum(
            "uvcontsub requires Complex32 or Float32 visibilities".into(),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn fit_complex_spectrum(
    spectrum: &ndarray::ArrayViewMut1<'_, Complex32>,
    fit_mask: &[bool],
    flag_view: &ndarray::ArrayView2<'_, bool>,
    frequencies: &[f64],
    corr: usize,
    order: usize,
    passes: NonZeroUsize,
    weight_at: &impl Fn(usize, usize) -> f64,
) -> (usize, Vec<f64>, Vec<f64>) {
    if order == 0 {
        let mut n_fit = 0usize;
        let mut sum_w = 0.0_f64;
        let mut sum_re = 0.0_f64;
        let mut sum_im = 0.0_f64;
        for (chan, &include) in fit_mask.iter().enumerate() {
            let w = weight_at(corr, chan);
            if include && !flag_view[[corr, chan]] && w.is_finite() && w > 0.0 {
                let v = spectrum[chan];
                n_fit += 1;
                sum_w += w;
                sum_re += w * f64::from(v.re);
                sum_im += w * f64::from(v.im);
            }
        }
        if n_fit == 0 {
            return (0, Vec::new(), Vec::new());
        }
        return (n_fit, vec![sum_re / sum_w], vec![sum_im / sum_w]);
    }

    let n_chan = fit_mask.len();
    let mut re_samples = Vec::with_capacity(n_chan);
    let mut im_values = Vec::with_capacity(n_chan);
    for (chan, &include) in fit_mask.iter().enumerate() {
        let w = weight_at(corr, chan);
        if include && !flag_view[[corr, chan]] && w.is_finite() && w > 0.0 {
            let v = spectrum[chan];
            re_samples.push((frequencies[chan], f64::from(v.re), w));
            im_values.push(f64::from(v.im));
        }
    }
    let n_fit = re_samples.len();
    let terms = n_fit.min(order.saturating_add(1));
    let re_coeffs = fit_polynomial_row(
        re_samples.iter().copied(),
        terms,
        RowWeights::Reweighted(passes),
    )
    .unwrap_or_default();
    let mut im_samples = re_samples;
    for (s, im) in im_samples.iter_mut().zip(&im_values) {
        s.1 = *im;
    }
    let im_coeffs = fit_polynomial_row(
        im_samples.iter().copied(),
        terms,
        RowWeights::Reweighted(passes),
    )
    .unwrap_or_default();
    (n_fit, re_coeffs, im_coeffs)
}

#[allow(clippy::too_many_arguments)]
fn fit_float_spectrum(
    spectrum: &ndarray::ArrayViewMut1<'_, f32>,
    fit_mask: &[bool],
    flag_view: &ndarray::ArrayView2<'_, bool>,
    frequencies: &[f64],
    corr: usize,
    order: usize,
    passes: NonZeroUsize,
    weight_at: &impl Fn(usize, usize) -> f64,
) -> (usize, Vec<f64>) {
    if order == 0 {
        let mut n_fit = 0usize;
        let mut sum_w = 0.0_f64;
        let mut sum_y = 0.0_f64;
        for (chan, &include) in fit_mask.iter().enumerate() {
            let w = weight_at(corr, chan);
            if include && !flag_view[[corr, chan]] && w.is_finite() && w > 0.0 {
                n_fit += 1;
                sum_w += w;
                sum_y += w * f64::from(spectrum[chan]);
            }
        }
        if n_fit == 0 {
            return (0, Vec::new());
        }
        return (n_fit, vec![sum_y / sum_w]);
    }

    let mut samples = Vec::with_capacity(fit_mask.len());
    for (chan, &include) in fit_mask.iter().enumerate() {
        let w = weight_at(corr, chan);
        if include && !flag_view[[corr, chan]] && w.is_finite() && w > 0.0 {
            samples.push((frequencies[chan], f64::from(spectrum[chan]), w));
        }
    }
    let n_fit = samples.len();
    let terms = n_fit.min(order.saturating_add(1));
    let coeffs = fit_polynomial_row(
        samples.iter().copied(),
        terms,
        RowWeights::Reweighted(passes),
    )
    .unwrap_or_default();
    (n_fit, coeffs)
}

fn evaluate_f32(coeffs: &[f64], x: f64) -> f32 {
    let mut acc = 0.0_f32;
    for (k, &c) in coeffs.iter().enumerate() {
        acc += (c as f32) * (x.powi(k as i32) as f32);
    }
    acc
}

fn prepare_windows(
    output_ms: &MeasurementSet,
    input_selected: &BTreeMap<i32, TransformChannelSelection>,
) -> Result<BTreeMap<i32, PreparedWindow>, MsTransformError> {
    let spw_table = output_ms
        .spectral_window()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let mut windows = BTreeMap::new();
    for (&spw_id, sel) in input_selected {
        let freqs = spw_table
            .chan_freq(spw_id as usize)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let (min_f, max_f) = freqs
            .iter()
            .copied()
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), f| {
                (lo.min(f), hi.max(f))
            });
        let mid = (min_f + max_f) * 0.5;
        let normalized = freqs
            .into_iter()
            .map(|f| {
                if min_f == max_f {
                    0.0
                } else {
                    (f - mid) / (min_f - mid)
                }
            })
            .collect();
        let input_to_output_channel = sel
            .channels
            .iter()
            .enumerate()
            .map(|(out_idx, &in_ch)| (in_ch, out_idx))
            .collect();
        windows.insert(
            spw_id,
            PreparedWindow {
                frequencies: normalized,
                input_to_output_channel,
            },
        );
    }
    Ok(windows)
}

type FieldChiSqMap = BTreeMap<i32, BTreeMap<i32, BTreeMap<i32, BTreeMap<usize, ChiSqAccum>>>>;

fn build_summary_record(stats: BTreeMap<(i32, i32, i32, usize), ChiSqAccum>) -> RecordValue {
    let mut fields_map = FieldChiSqMap::new();
    for ((field_id, scan_id, spw_id, pol_id), acc) in stats {
        fields_map
            .entry(field_id)
            .or_default()
            .entry(scan_id)
            .or_default()
            .entry(spw_id)
            .or_default()
            .insert(pol_id, acc);
    }

    let field_record = RecordValue::new(
        fields_map
            .into_iter()
            .map(|(fid, scans)| {
                let scan_record = RecordValue::new(
                    scans
                        .into_iter()
                        .map(|(sid, spws)| {
                            let spw_record = RecordValue::new(
                                spws.into_iter()
                                    .map(|(spwid, pols)| {
                                        let pol_record = RecordValue::new(
                                            pols.into_iter()
                                                .map(|(pid, acc)| {
                                                    RecordField::new(
                                                        pid.to_string(),
                                                        Value::Record(acc.to_record()),
                                                    )
                                                })
                                                .collect(),
                                        );
                                        RecordField::new(
                                            spwid.to_string(),
                                            Value::Record(RecordValue::new(vec![
                                                RecordField::new(
                                                    "polarization",
                                                    Value::Record(pol_record),
                                                ),
                                            ])),
                                        )
                                    })
                                    .collect(),
                            );
                            RecordField::new(
                                sid.to_string(),
                                Value::Record(RecordValue::new(vec![RecordField::new(
                                    "spw",
                                    Value::Record(spw_record),
                                )])),
                            )
                        })
                        .collect(),
                );
                RecordField::new(
                    fid.to_string(),
                    Value::Record(RecordValue::new(vec![RecordField::new(
                        "scan",
                        Value::Record(scan_record),
                    )])),
                )
            })
            .collect(),
    );

    let gof = RecordValue::new(vec![RecordField::new("field", Value::Record(field_record))]);
    RecordValue::new(vec![
        RecordField::new(
            "description",
            Value::Scalar(ScalarValue::String(
                "summary of data fitting results in uv-continuum subtraction".into(),
            )),
        ),
        RecordField::new("goodness_of_fit", Value::Record(gof)),
    ])
}

fn read_i32_col(table: &Table, name: &str, path: &Path) -> Result<Vec<i32>, MsTransformError> {
    let values = table
        .column_accessor(name)
        .and_then(|col| col.scalar_cells_owned())
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: path.display().to_string(),
            source: Box::new(source),
        })?;
    values
        .into_iter()
        .enumerate()
        .map(|(row, value)| scalar_i32(value.as_ref(), name, row))
        .collect()
}

fn read_array_cells(
    table: &Table,
    name: &str,
    rows: &[usize],
    path: &Path,
) -> Result<Vec<ArrayValue>, MsTransformError> {
    table
        .column_accessor(name)
        .and_then(|col| col.array_cells_owned_uncached(rows))
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: path.display().to_string(),
            source: Box::new(source),
        })?
        .into_iter()
        .enumerate()
        .map(|(slot, value)| {
            value.ok_or_else(|| {
                MsTransformError::Spectrum(format!("missing {name} array at row {}", rows[slot]))
            })
        })
        .collect()
}

fn write_err(path: &Path, error: impl std::fmt::Display) -> MsTransformError {
    MsTransformError::WriteMeasurementSet {
        path: path.display().to_string(),
        reason: error.to_string(),
    }
}

fn as_ms_err(error: impl std::fmt::Display) -> MsError {
    MsError::InvalidInput(error.to_string())
}
