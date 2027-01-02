// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fit and persist legacy polynomial bandpass tables.

mod fit;

use crate::solve::control::SolveControl;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::schema::SubtableId;
use casa_numerics::solve_weighted_least_squares;
use casa_tables::{ColumnSchema, Table, TableError, TableOptions, TableSchema};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use super::{
    BPolySolutionRow, BandpassSolutionRow, BandpassSolveCuts, BandpassSolveError,
    BandpassSolveReport, BandpassSolveRequest, empty_report,
};
use crate::constants::{
    COL_ANTENNA1, COL_ARRAY_ID, COL_CAL_DESC_ID, COL_FIELD_ID, COL_FLAG, COL_INTERVAL,
    COL_N_POLY_AMP, COL_N_POLY_PHASE, COL_OBSERVATION_ID, COL_PARAMERR, COL_PHASE_UNITS,
    COL_POLY_COEFF_AMP, COL_POLY_COEFF_PHASE, COL_SCALE_FACTOR, COL_SCAN_NUMBER, COL_SNR, COL_TIME,
    COL_TIME_EXTRA_PREC, COL_VALID_DOMAIN, COL_WEIGHT, LEGACY_CAL_DESC_KEYWORD,
};
use crate::selected_data::SelectedData;
use crate::session::CalibrationSolveContext;
use crate::solve::grouping::SolveAccumulator;
use crate::solve_stats::{IntervalStages, SolveStats, SolveStatsBuilder, ToolSolveActivity};
use crate::writer::{
    CalibrationTableDescriptor, CalibrationTableWriter, set_fixed_unit_keyword,
    set_measinfo_keyword,
};

const LEGACY_CAL_HISTORY_KEYWORD: &str = "CAL_HISTORY";

pub(super) fn modern_gather(
    ms: &MeasurementSet,
    request: &BandpassSolveRequest,
    context: CalibrationSolveContext,
    groups: impl Iterator<Item = SolveAccumulator>,
    activity: &mut ToolSolveActivity,
) -> Result<BandpassSolveReport, BandpassSolveError> {
    let mut stats = SolveStatsBuilder::new(
        2,
        crate::solve::spectral_window_ids(ms)?,
        &context.available_antennas,
    );
    for group in groups {
        if group.gather_attempted() {
            return Err(BandpassSolveError::UnsupportedConfiguration {
                reason: "the modern visibility iterator cannot fit BPOLY".into(),
            });
        }
        stats.interval(&IntervalStages::of(&group, 0));
    }
    stats.track_activity(Some(activity));
    Ok(empty_report(
        request,
        context.refant_id,
        context.selected_data,
        stats.finish(),
    ))
}

pub(super) fn solve_polynomial(
    ms: &MeasurementSet,
    request: &BandpassSolveRequest,
    context: CalibrationSolveContext,
    groups: impl Iterator<Item = SolveAccumulator>,
    bin_widths: &BTreeMap<i32, usize>,
    mut activity: Option<&mut ToolSolveActivity>,
    (mode, control): (crate::output::CalibrationOutputMode, SolveControl<'_>),
) -> Result<BandpassSolveReport, BandpassSolveError> {
    let cuts = request
        .cuts
        .expect("polynomial solver with configured cuts");
    let window = ms
        .spectral_window()
        .map_err(|source| BandpassSolveError::OpenMeasurementSet {
            path: ms
                .path()
                .map(|path| path.display().to_string())
                .unwrap_or_default(),
            source,
        })?;
    let descriptions = context
        .rows
        .iter()
        .map(|row| (row.data_desc_id, row))
        .collect::<BTreeMap<_, _>>();
    let mut frequencies_by_description = BTreeMap::new();
    for (id, row) in descriptions {
        let spw = row.data_spw_id;
        let frequencies = window.chan_freq(spw as usize).map_err(|source| {
            BandpassSolveError::OpenMeasurementSet {
                path: ms
                    .path()
                    .map(|path| path.display().to_string())
                    .unwrap_or_default(),
                source,
            }
        })?;
        let (channels, _) = crate::solve::grouping::polynomial::channel_selection(
            row.channel_selection.as_ref(),
            frequencies.len(),
        )?;
        let spacing = frequencies
            .windows(2)
            .next()
            .map_or(1.0, |pair| (pair[1] - pair[0]).abs());
        frequencies_by_description.insert(
            id,
            (
                super::metadata::average_frequencies(
                    &frequencies,
                    &channels,
                    bin_widths.get(&spw).copied().unwrap_or(1),
                ),
                spacing,
            ),
        );
    }
    let combined_window = request.combine.spectral_windows.then(|| {
        context
            .rows
            .iter()
            .map(|row| row.data_spw_id)
            .min()
            .expect("selected windows")
    });
    if combined_window.is_some()
        && frequencies_by_description
            .values()
            .map(|(channels, _)| channels.len())
            .min()
            != frequencies_by_description
                .values()
                .map(|(channels, _)| channels.len())
                .max()
    {
        if activity.is_some() {
            return Err(BandpassSolveError::UnsupportedConfiguration {
                reason:
                    "spectral windows with different selected channel counts cannot be combined"
                        .into(),
            });
        }
        tracing::warn!(
            "Spectral windows with different selected channel counts cannot be combined"
        );
        control.check()?;
        return Ok(empty_report(
            request,
            context.refant_id,
            context.selected_data,
            SolveStats::default(),
        ));
    }
    if let Some(activity) = activity.as_deref_mut() {
        activity.initialize(window.row_count());
    }
    let mut channel_count = 0;
    let mut fitted = Vec::new();
    for group in groups {
        control.check()?;
        let Some(polynomial) = &group.polynomial else {
            continue;
        };
        let frequencies = polynomial
            .descriptions()
            .iter()
            .map(|id| {
                let (frequencies, spacing) = &frequencies_by_description[id];
                (*id, (frequencies.as_slice(), *spacing))
            })
            .collect::<BTreeMap<_, _>>();
        let output_window = combined_window.unwrap_or(group.spw_id);
        if frequencies.is_empty() {
            if let Some(activity) = activity.as_deref_mut() {
                activity.count_mapped_interval(group.spw_id, output_window, false, false);
            }
            continue;
        }
        let mut rows = match fit::fit_interval(
            &group,
            &frequencies,
            &context.available_antennas,
            context.refant_id,
            request,
            cuts,
            control,
        ) {
            Ok(rows) => rows,
            Err(error @ BandpassSolveError::FitPolynomial { .. }) if activity.is_none() => {
                tracing::warn!("{error}");
                break;
            }
            Err(error) => return Err(error),
        };
        if let Some(activity) = activity.as_deref_mut() {
            activity.count_mapped_interval(group.spw_id, output_window, true, !rows.is_empty());
        }
        if !rows.is_empty() {
            if let Some(spw) = combined_window {
                for row in &mut rows {
                    row.spw_id = spw;
                }
            }
            channel_count = frequencies
                .values()
                .map(|(channels, _)| channels.len())
                .max()
                .unwrap_or(0);
            fitted.extend(rows);
        }
    }
    if fitted.is_empty() {
        control.check()?;
        return Ok(empty_report(
            request,
            context.refant_id,
            context.selected_data,
            SolveStats::default(),
        ));
    }
    let report = write_polynomial_rows(
        ms,
        request,
        context.refant_id,
        &fitted,
        channel_count,
        mode,
        control,
    )?;
    Ok(BandpassSolveReport {
        selected_data: context.selected_data,
        ..report
    })
}

pub(super) fn write_bpoly_caltable(
    ms: &MeasurementSet,
    request: &BandpassSolveRequest,
    refant_id: i32,
    rows: &[BandpassSolutionRow],
    mode: crate::output::CalibrationOutputMode,
    control: SolveControl<'_>,
) -> Result<BandpassSolveReport, BandpassSolveError> {
    let fitted_rows = fit_bpoly_rows(
        ms,
        rows,
        request.amplitude_degree,
        request.phase_degree,
        request.cuts,
        &request.selection,
        control,
    )?;
    let channel_count = rows.first().map(|row| row.channel_count).unwrap_or(0);
    write_polynomial_rows(
        ms,
        request,
        refant_id,
        &fitted_rows,
        channel_count,
        mode,
        control,
    )
}

fn polynomial_row_fields(
    row: &BPolySolutionRow,
    cal_desc_id: i32,
    window_name: String,
    column_count: usize,
    casa_layout: bool,
) -> Vec<RecordField> {
    let unset = if casa_layout { -1 } else { 0 };
    let mut fields = Vec::with_capacity(column_count);
    fields.extend([
        RecordField::new(
            COL_TIME,
            Value::Scalar(ScalarValue::Float64(row.time_seconds)),
        ),
        RecordField::new(
            COL_TIME_EXTRA_PREC,
            Value::Scalar(ScalarValue::Float64(0.0)),
        ),
        RecordField::new(
            COL_FIELD_ID,
            Value::Scalar(ScalarValue::Int32(row.field_id)),
        ),
        RecordField::new(
            COL_ANTENNA1,
            Value::Scalar(ScalarValue::Int32(row.antenna_id)),
        ),
        RecordField::new("FEED1", Value::Scalar(ScalarValue::Int32(unset))),
        RecordField::new(
            COL_INTERVAL,
            Value::Scalar(ScalarValue::Float64(row.interval_seconds)),
        ),
        RecordField::new(
            COL_SCAN_NUMBER,
            Value::Scalar(ScalarValue::Int32(row.scan_number)),
        ),
        RecordField::new(
            COL_OBSERVATION_ID,
            Value::Scalar(ScalarValue::Int32(row.observation_id)),
        ),
        RecordField::new(COL_ARRAY_ID, Value::Scalar(ScalarValue::Int32(unset))),
        RecordField::new("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(-1))),
        RecordField::new("STATE_ID", Value::Scalar(ScalarValue::Int32(-1))),
        RecordField::new("PHASE_ID", Value::Scalar(ScalarValue::Int32(-1))),
        RecordField::new("PULSAR_BIN", Value::Scalar(ScalarValue::Int32(-1))),
        RecordField::new("PULSAR_GATE_ID", Value::Scalar(ScalarValue::Int32(-1))),
        RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(unset))),
        RecordField::new(
            "FREQ_GROUP_NAME",
            Value::Scalar(ScalarValue::String(window_name)),
        ),
        RecordField::new(
            "FIELD_NAME",
            Value::Scalar(ScalarValue::String(String::new())),
        ),
        RecordField::new(
            "FIELD_CODE",
            Value::Scalar(ScalarValue::String(String::new())),
        ),
        RecordField::new(
            "SOURCE_NAME",
            Value::Scalar(ScalarValue::String(String::new())),
        ),
        RecordField::new(
            "SOURCE_CODE",
            Value::Scalar(ScalarValue::String(String::new())),
        ),
        RecordField::new(
            "CALIBRATION_GROUP",
            Value::Scalar(ScalarValue::Int32(unset)),
        ),
        RecordField::new(
            COL_CAL_DESC_ID,
            Value::Scalar(ScalarValue::Int32(cal_desc_id)),
        ),
        RecordField::new("CAL_HISTORY_ID", Value::Scalar(ScalarValue::Int32(unset))),
    ]);
    fields
}

fn append_reference_fields(
    fields: &mut Vec<RecordField>,
    row: &BPolySolutionRow,
    refant_id: i32,
    casa_layout: bool,
    from_casa_task: bool,
) {
    let unit = Complex32::new(1.0, 0.0);
    let (gain_shape, reference_shape, direction_shape): (&[usize], &[usize], &[usize]) =
        if casa_layout {
            (&[1, 1, 1, 1], &[1, 1, 1], &[2, 1, 1, 1])
        } else {
            (&[1], &[1], &[2])
        };

    let reference_frequency_hz = (row.valid_domain_hz[0] + row.valid_domain_hz[1]) / 2.0;
    fields.extend([
        RecordField::new(
            "GAIN",
            Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                IxDyn(gain_shape).f(),
                if casa_layout {
                    Complex32::default()
                } else {
                    unit
                },
            ))),
        ),
        RecordField::new(
            "SIDEBAND_REF",
            Value::Scalar(ScalarValue::Complex32(Complex32::new(1.0, 0.0))),
        ),
        RecordField::new(
            "REF_ANT",
            Value::Array(ArrayValue::Int32(ArrayD::from_elem(
                IxDyn(reference_shape).f(),
                if from_casa_task || casa_layout {
                    refant_id
                } else {
                    row.antenna_id
                },
            ))),
        ),
        RecordField::new(
            "REF_FEED",
            Value::Array(ArrayValue::Int32(ArrayD::zeros(IxDyn(reference_shape).f()))),
        ),
        RecordField::new(
            "REF_RECEPTOR",
            Value::Array(ArrayValue::Int32(ArrayD::zeros(IxDyn(reference_shape).f()))),
        ),
        RecordField::new(
            "REF_FREQUENCY",
            Value::Array(ArrayValue::Float64(ArrayD::from_elem(
                IxDyn(reference_shape).f(),
                reference_frequency_hz,
            ))),
        ),
        RecordField::new(
            "MEAS_FREQ_REF",
            Value::Scalar(ScalarValue::Int32(i32::from(casa_layout))),
        ),
        RecordField::new(
            "REF_DIRECTION",
            Value::Array(ArrayValue::Float64(ArrayD::zeros(
                IxDyn(direction_shape).f(),
            ))),
        ),
        RecordField::new("MEAS_DIR_REF", Value::Scalar(ScalarValue::Int32(0))),
    ]);
}

fn append_diagnostic_fields(fields: &mut Vec<RecordField>, casa_layout: bool) {
    let diagnostic_shape: &[usize] = if casa_layout { &[1, 1, 1, 1] } else { &[2] };
    let status_weight = if casa_layout { 0.0 } else { 1.0 };
    fields.extend([
        RecordField::new(
            "TOTAL_SOLUTION_OK",
            Value::Scalar(ScalarValue::Bool(!casa_layout)),
        ),
        RecordField::new("TOTAL_FIT", Value::Scalar(ScalarValue::Float32(0.0))),
        RecordField::new(
            "TOTAL_FIT_WEIGHT",
            Value::Scalar(ScalarValue::Float32(status_weight)),
        ),
        RecordField::new(
            "SOLUTION_OK",
            Value::Array(ArrayValue::Bool(ArrayD::from_elem(
                IxDyn(diagnostic_shape).f(),
                !casa_layout,
            ))),
        ),
        RecordField::new(
            "FIT",
            Value::Array(ArrayValue::Float32(ArrayD::zeros(
                IxDyn(diagnostic_shape).f(),
            ))),
        ),
        RecordField::new(
            "FIT_WEIGHT",
            Value::Array(ArrayValue::Float32(ArrayD::from_elem(
                IxDyn(diagnostic_shape).f(),
                status_weight,
            ))),
        ),
        RecordField::new(
            COL_FLAG,
            Value::Array(ArrayValue::Bool(ArrayD::from_elem(
                IxDyn(diagnostic_shape).f(),
                casa_layout,
            ))),
        ),
    ]);
    if !casa_layout {
        fields.push(RecordField::new(
            COL_PARAMERR,
            Value::Array(ArrayValue::from_f32_vec(vec![0.0, 0.0])),
        ));
    }
    fields.push(RecordField::new(
        COL_SNR,
        Value::Array(ArrayValue::Float32(ArrayD::from_elem(
            IxDyn(diagnostic_shape).f(),
            status_weight,
        ))),
    ));
    if !casa_layout {
        fields.push(RecordField::new(
            COL_WEIGHT,
            Value::Array(ArrayValue::from_f32_vec(vec![1.0, 1.0])),
        ));
    }
}

fn append_polynomial_fields(
    fields: &mut Vec<RecordField>,
    row: &BPolySolutionRow,
    use_radians: bool,
) {
    let flat_amp = row
        .amp_coefficients
        .iter()
        .flat_map(|coefficients| coefficients.iter().copied())
        .collect::<Vec<_>>();
    let flat_phase = row
        .phase_coefficients
        .iter()
        .flat_map(|coefficients| coefficients.iter().copied())
        .collect::<Vec<_>>();
    let amp_shape = IxDyn(&[1, 1, 1, flat_amp.len()]).f();
    let phase_shape = IxDyn(&[1, 1, 1, flat_phase.len()]).f();
    fields.extend([
        RecordField::new(
            "POLY_TYPE",
            Value::Scalar(ScalarValue::String("CHEBYSHEV".to_string())),
        ),
        RecordField::new(
            "POLY_MODE",
            Value::Scalar(ScalarValue::String("A&P".to_string())),
        ),
        RecordField::new(
            COL_SCALE_FACTOR,
            Value::Scalar(ScalarValue::Complex32(row.scale_factor)),
        ),
        RecordField::new(
            COL_N_POLY_AMP,
            Value::Scalar(ScalarValue::Int32(
                i32::try_from(row.amp_coefficients.first().map_or(0, Vec::len))
                    .expect("small BPOLY amp coefficient count"),
            )),
        ),
        RecordField::new(
            COL_N_POLY_PHASE,
            Value::Scalar(ScalarValue::Int32(
                i32::try_from(row.phase_coefficients.first().map_or(0, Vec::len))
                    .expect("small BPOLY phase coefficient count"),
            )),
        ),
        RecordField::new(
            COL_PHASE_UNITS,
            Value::Scalar(ScalarValue::String(
                if use_radians { "RADIANS" } else { "RAD" }.to_string(),
            )),
        ),
        RecordField::new(
            COL_VALID_DOMAIN,
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(
                    IxDyn(&[2]).f(),
                    vec![row.valid_domain_hz[0], row.valid_domain_hz[1]],
                )
                .expect("BPOLY valid domain should reshape"),
            )),
        ),
        RecordField::new(
            COL_POLY_COEFF_AMP,
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(amp_shape, flat_amp)
                    .expect("BPOLY amp coefficients should reshape"),
            )),
        ),
        RecordField::new(
            COL_POLY_COEFF_PHASE,
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(phase_shape, flat_phase)
                    .expect("BPOLY phase coefficients should reshape"),
            )),
        ),
    ]);
}

fn write_polynomial_rows(
    ms: &MeasurementSet,
    request: &BandpassSolveRequest,
    refant_id: i32,
    fitted_rows: &[BPolySolutionRow],
    channel_count: usize,
    mode: crate::output::CalibrationOutputMode,
    control: SolveControl<'_>,
) -> Result<BandpassSolveReport, BandpassSolveError> {
    control.check()?;
    // Existing casa-rs BPOLY tables used rank-one placeholder arrays and
    // two extra diagnostic columns. Keep that layout when appending to one.
    let casa_layout = mode != crate::output::CalibrationOutputMode::Append
        || !request.output_table.exists()
        || !Table::open_metadata_only(TableOptions::new(&request.output_table))
            .map_err(|source| BandpassSolveError::SaveCalibrationTable {
                path: request.output_table.display().to_string(),
                source: Box::new(source),
            })?
            .schema()
            .is_some_and(|schema| schema.contains_column(COL_PARAMERR));
    let columns = legacy_polynomial_columns(casa_layout);
    let column_count = columns.len();
    let schema = TableSchema::new(columns).expect("valid BPOLY schema");
    let mut writer = CalibrationTableWriter::with_mode(
        ms,
        CalibrationTableDescriptor {
            output: &request.output_table,
            schema,
            subtype: "BPOLY",
            parameter_type: None,
            measurement_set_name: ms
                .path()
                .map(|path| path.display().to_string())
                .unwrap_or_else(|| "<in-memory>".to_string()),
            include_polarization_basis: false,
            time_extra_precision_column: Some(COL_TIME_EXTRA_PREC),
        },
        mode,
    )?;
    {
        let table = writer.table_mut();
        table
            .keywords_mut()
            .upsert(LEGACY_CAL_DESC_KEYWORD, Value::table_ref("././CAL_DESC"));
        table.keywords_mut().upsert(
            LEGACY_CAL_HISTORY_KEYWORD,
            Value::table_ref("././CAL_HISTORY"),
        );
        set_fixed_unit_keyword(table, COL_VALID_DOMAIN, &["Hz"]);
        set_fixed_unit_keyword(table, "REF_FREQUENCY", &["Hz"]);
        set_measinfo_keyword(
            table,
            "REF_FREQUENCY",
            "frequency",
            Some(if casa_layout { "LSRK" } else { "TOPO" }),
        );
        set_fixed_unit_keyword(table, "REF_DIRECTION", &["rad", "rad"]);
        set_measinfo_keyword(table, "REF_DIRECTION", "direction", Some("J2000"));
    }

    let cal_desc_ids = fitted_rows
        .iter()
        .map(|row| row.spw_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .enumerate()
        .map(|(cal_desc_id, spw_id)| {
            (
                spw_id,
                i32::try_from(cal_desc_id).expect("small BPOLY CAL_DESC id set"),
            )
        })
        .collect::<BTreeMap<_, _>>();

    let window_names = ms
        .spectral_window()
        .ok()
        .map(|window| {
            cal_desc_ids
                .keys()
                .map(|&id| (id, window.freq_group_name(id as usize).unwrap_or_default()))
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();
    for (index, row) in fitted_rows.iter().enumerate() {
        if index.is_multiple_of(256) {
            control.check()?;
        }
        let mut fields = polynomial_row_fields(
            row,
            cal_desc_ids[&row.spw_id],
            window_names.get(&row.spw_id).cloned().unwrap_or_default(),
            column_count,
            casa_layout,
        );
        append_reference_fields(
            &mut fields,
            row,
            refant_id,
            casa_layout,
            request.cuts.is_some(),
        );
        append_diagnostic_fields(&mut fields, casa_layout);
        append_polynomial_fields(&mut fields, row, casa_layout || request.cuts.is_some());
        writer.append(RecordValue::new(fields))?;
    }

    writer.copy_subtables(&[
        (SubtableId::Observation, "OBSERVATION"),
        (SubtableId::Antenna, "ANTENNA"),
        (SubtableId::Field, "FIELD"),
        (SubtableId::History, "HISTORY"),
        (SubtableId::SpectralWindow, "SPECTRAL_WINDOW"),
    ])?;

    let descriptions = writer.output_path().join("CAL_DESC");
    write_legacy_cal_desc(
        descriptions.clone(),
        &cal_desc_ids,
        |spw| {
            fitted_rows
                .iter()
                .find(|row| row.spw_id == spw)
                .map_or(1, |row| row.amp_coefficients.len() as i32)
        },
        casa_layout,
        ms.path()
            .and_then(|path| path.file_name())
            .and_then(|name| name.to_str())
            .unwrap_or_default(),
    )
    .map_err(|source| BandpassSolveError::SaveCalibrationTable {
        path: descriptions.display().to_string(),
        source: Box::new(source),
    })?;
    let history = writer.output_path().join("CAL_HISTORY");
    write_legacy_history(&history).map_err(|source| BandpassSolveError::SaveCalibrationTable {
        path: history.display().to_string(),
        source: Box::new(source),
    })?;
    writer.save_main_with_control(control)?;

    let field_ids = fitted_rows
        .iter()
        .map(|row| row.field_id)
        .collect::<BTreeSet<_>>();
    let spw_ids = fitted_rows
        .iter()
        .map(|row| row.spw_id)
        .collect::<BTreeSet<_>>();
    Ok(BandpassSolveReport {
        output_table: request.output_table.clone(),
        table_subtype: "BPOLY".to_string(),
        refant_antenna_id: refant_id,
        field_ids: field_ids.iter().copied().collect(),
        spectral_window_ids: spw_ids.iter().copied().collect(),
        solution_row_count: fitted_rows.len(),
        channel_count,
        selected_data: SelectedData::default(),
        selection_failed: false,
        solve_stats: SolveStats::default(),
    })
}

pub(crate) fn legacy_polynomial_columns(casa_layout: bool) -> Vec<ColumnSchema> {
    let gain_rank = Some(if casa_layout { 4 } else { 1 });
    let reference_rank = Some(if casa_layout { 3 } else { 1 });
    let direction_rank = Some(if casa_layout { 4 } else { 1 });
    let mut columns = vec![
        ColumnSchema::scalar(COL_TIME, casa_core::PrimitiveType::Float64),
        ColumnSchema::scalar(COL_TIME_EXTRA_PREC, casa_core::PrimitiveType::Float64),
        ColumnSchema::scalar(COL_FIELD_ID, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_ANTENNA1, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("FEED1", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_INTERVAL, casa_core::PrimitiveType::Float64),
        ColumnSchema::scalar(COL_SCAN_NUMBER, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_OBSERVATION_ID, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_ARRAY_ID, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("PROCESSOR_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("STATE_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("PHASE_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("PULSAR_BIN", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("PULSAR_GATE_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("FREQ_GROUP", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("FREQ_GROUP_NAME", casa_core::PrimitiveType::String),
        ColumnSchema::scalar("FIELD_NAME", casa_core::PrimitiveType::String),
        ColumnSchema::scalar("FIELD_CODE", casa_core::PrimitiveType::String),
        ColumnSchema::scalar("SOURCE_NAME", casa_core::PrimitiveType::String),
        ColumnSchema::scalar("SOURCE_CODE", casa_core::PrimitiveType::String),
        ColumnSchema::scalar("CALIBRATION_GROUP", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_CAL_DESC_ID, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("CAL_HISTORY_ID", casa_core::PrimitiveType::Int32),
        ColumnSchema::array_variable("GAIN", casa_core::PrimitiveType::Complex32, gain_rank),
        ColumnSchema::scalar("SIDEBAND_REF", casa_core::PrimitiveType::Complex32),
        ColumnSchema::array_variable("REF_ANT", casa_core::PrimitiveType::Int32, reference_rank),
        ColumnSchema::array_variable("REF_FEED", casa_core::PrimitiveType::Int32, reference_rank),
        ColumnSchema::array_variable(
            "REF_RECEPTOR",
            casa_core::PrimitiveType::Int32,
            reference_rank,
        ),
        ColumnSchema::array_variable(
            "REF_FREQUENCY",
            casa_core::PrimitiveType::Float64,
            reference_rank,
        ),
        ColumnSchema::scalar("MEAS_FREQ_REF", casa_core::PrimitiveType::Int32),
        ColumnSchema::array_variable(
            "REF_DIRECTION",
            casa_core::PrimitiveType::Float64,
            direction_rank,
        ),
        ColumnSchema::scalar("MEAS_DIR_REF", casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar("TOTAL_SOLUTION_OK", casa_core::PrimitiveType::Bool),
        ColumnSchema::scalar("TOTAL_FIT", casa_core::PrimitiveType::Float32),
        ColumnSchema::scalar("TOTAL_FIT_WEIGHT", casa_core::PrimitiveType::Float32),
        ColumnSchema::array_variable("SOLUTION_OK", casa_core::PrimitiveType::Bool, gain_rank),
        ColumnSchema::array_variable("FIT", casa_core::PrimitiveType::Float32, gain_rank),
        ColumnSchema::array_variable("FIT_WEIGHT", casa_core::PrimitiveType::Float32, gain_rank),
        ColumnSchema::array_variable(COL_FLAG, casa_core::PrimitiveType::Bool, gain_rank),
        ColumnSchema::array_variable(COL_PARAMERR, casa_core::PrimitiveType::Float32, Some(1)),
        ColumnSchema::array_variable(COL_SNR, casa_core::PrimitiveType::Float32, gain_rank),
        ColumnSchema::array_variable(COL_WEIGHT, casa_core::PrimitiveType::Float32, Some(1)),
        ColumnSchema::scalar("POLY_TYPE", casa_core::PrimitiveType::String),
        ColumnSchema::scalar("POLY_MODE", casa_core::PrimitiveType::String),
        ColumnSchema::scalar(COL_SCALE_FACTOR, casa_core::PrimitiveType::Complex32),
        ColumnSchema::scalar(COL_N_POLY_AMP, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_N_POLY_PHASE, casa_core::PrimitiveType::Int32),
        ColumnSchema::scalar(COL_PHASE_UNITS, casa_core::PrimitiveType::String),
        ColumnSchema::array_variable(COL_VALID_DOMAIN, casa_core::PrimitiveType::Float64, Some(1)),
        ColumnSchema::array_variable(
            COL_POLY_COEFF_AMP,
            casa_core::PrimitiveType::Float64,
            Some(4),
        ),
        ColumnSchema::array_variable(
            COL_POLY_COEFF_PHASE,
            casa_core::PrimitiveType::Float64,
            Some(4),
        ),
    ];
    if casa_layout {
        columns.retain(|column| !matches!(column.name(), COL_PARAMERR | COL_WEIGHT));
    }
    columns
}

fn fit_bpoly_rows(
    ms: &MeasurementSet,
    rows: &[BandpassSolutionRow],
    amplitude_degree: usize,
    phase_degree: usize,
    cuts: Option<BandpassSolveCuts>,
    selection: &casa_ms::MsSelection,
    control: SolveControl<'_>,
) -> Result<Vec<BPolySolutionRow>, BandpassSolveError> {
    let spectral_window =
        ms.spectral_window()
            .map_err(|source| BandpassSolveError::OpenMeasurementSet {
                path: ms
                    .path()
                    .map(|path| path.display().to_string())
                    .unwrap_or_else(|| "<in-memory>".to_string()),
                source,
            })?;
    let mut frequencies_by_spw = BTreeMap::<i32, Vec<f64>>::new();
    rows.iter()
        .map(|row| {
            control.check()?;
            let channel_frequencies_hz = match frequencies_by_spw.entry(row.spw_id) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let spw_row = usize::try_from(row.spw_id).map_err(|_| {
                        BandpassSolveError::UnsupportedParameterShape {
                            path: "SPECTRAL_WINDOW row id".to_string(),
                            shape: vec![row.spw_id as usize],
                        }
                    })?;
                    let channel_frequencies_hz =
                        spectral_window.chan_freq(spw_row).map_err(|source| {
                            BandpassSolveError::OpenMeasurementSet {
                                path: ms
                                    .path()
                                    .map(|path| path.display().to_string())
                                    .unwrap_or_else(|| "<in-memory>".to_string()),
                                source,
                            }
                        })?;
                    let selected = selection.channel_selection_for_spw(row.spw_id);
                    let selected_frequencies = crate::solve::grouping::selected_channels(
                        selected.as_ref(),
                        channel_frequencies_hz.len(),
                    )?
                    .into_iter()
                    .map(|channel| channel_frequencies_hz[channel])
                    .collect::<Vec<_>>();
                    entry.insert(selected_frequencies)
                }
            };
            fit_bpoly_row(
                row,
                channel_frequencies_hz,
                [amplitude_degree, phase_degree],
                cuts,
            )
        })
        .collect()
}

/// `row`'s channel solutions fitted with `BPOLY`'s polynomials over the
/// window, of `[amplitude, phase]` degrees: each receptor's log amplitudes
/// and unwrapped phases at its unflagged channels, leaving out the edges
/// `cuts` masks. A receptor with no such channel keeps a unit gain.
pub(super) fn fit_bpoly_row(
    row: &BandpassSolutionRow,
    channel_frequencies_hz: &[f64],
    degrees: [usize; 2],
    cuts: Option<BandpassSolveCuts>,
) -> Result<BPolySolutionRow, BandpassSolveError> {
    let receptor_count = 2;
    let expected_cells = row.channel_count.checked_mul(receptor_count);
    if channel_frequencies_hz.len() != row.channel_count
        || row.channel_count == 0
        || expected_cells != Some(row.gains.len())
        || expected_cells != Some(row.flags.len())
    {
        return Err(BandpassSolveError::UnsupportedParameterShape {
            path: "BPOLY fit channel grid".to_string(),
            shape: vec![channel_frequencies_hz.len(), row.channel_count],
        });
    }
    let mut min_freq = f64::INFINITY;
    let mut max_freq = f64::NEG_INFINITY;
    for &frequency_hz in channel_frequencies_hz {
        if !frequency_hz.is_finite() {
            return Err(BandpassSolveError::FitPolynomial {
                antenna_id: row.antenna_id,
                field_id: row.field_id,
                spw_id: row.spw_id,
                reason: "non-finite channel frequency in BPOLY grid".to_string(),
            });
        }
        min_freq = min_freq.min(frequency_hz);
        max_freq = max_freq.max(frequency_hz);
    }
    let valid_domain_hz = [min_freq, max_freq];
    // Both receptors take as many coefficients, as the table holds one count.
    let [amplitude_count, phase_count] =
        degrees.map(|degree| degree.saturating_add(1).min(row.channel_count));
    let mut amp_coefficients = Vec::with_capacity(receptor_count);
    let mut phase_coefficients = Vec::with_capacity(receptor_count);
    for receptor in 0..receptor_count {
        let mut channel_indices = Vec::with_capacity(row.channel_count);
        let mut frequencies_hz = Vec::with_capacity(row.channel_count);
        let mut log_amplitudes = Vec::with_capacity(row.channel_count);
        let mut phases = Vec::with_capacity(row.channel_count);
        for (channel, frequency_hz) in channel_frequencies_hz.iter().copied().enumerate() {
            let index = receptor + receptor_count * channel;
            let masked =
                cuts.is_some_and(|cuts| cuts.masks_edge_channel(channel, row.channel_count));
            if row.flags[index] || masked {
                continue;
            }
            let gain = row.gains[index];
            if !gain.is_finite() {
                continue;
            }
            let amp = f64::from(gain.re).hypot(f64::from(gain.im));
            let log_amp = amp.max(f64::from(f32::EPSILON)).ln();
            let phase = f64::from(gain.im).atan2(f64::from(gain.re));
            if !log_amp.is_finite() || !phase.is_finite() {
                continue;
            }
            channel_indices.push(channel);
            frequencies_hz.push(frequency_hz);
            log_amplitudes.push(log_amp);
            phases.push(phase);
        }
        let unwrapped_phases = unwrap_phases(&channel_indices, &phases);
        amp_coefficients.push(fit_legacy_bpoly_coefficients(
            &frequencies_hz,
            &log_amplitudes,
            valid_domain_hz,
            amplitude_count,
            row,
        )?);
        phase_coefficients.push(fit_legacy_bpoly_coefficients(
            &frequencies_hz,
            &unwrapped_phases,
            valid_domain_hz,
            phase_count,
            row,
        )?);
    }
    Ok(BPolySolutionRow {
        time_seconds: row.time_seconds,
        interval_seconds: row.interval_seconds,
        field_id: row.field_id,
        spw_id: row.spw_id,
        antenna_id: row.antenna_id,
        valid_domain_hz,
        scan_number: row.scan_number,
        observation_id: row.observation_id,
        scale_factor: Complex32::new(1.0, 0.0),
        amp_coefficients,
        phase_coefficients,
    })
}

/// `coefficient_count` coefficients of the polynomial through `values` at
/// `frequencies_hz`. Fewer points than coefficients fit as many
/// coefficients as there are points, and the rest are zero.
fn fit_legacy_bpoly_coefficients(
    frequencies_hz: &[f64],
    values: &[f64],
    valid_domain_hz: [f64; 2],
    coefficient_count: usize,
    row: &BandpassSolutionRow,
) -> Result<Vec<f64>, BandpassSolveError> {
    let mut coefficients = vec![0.0_f64; coefficient_count];
    let fitted = coefficient_count.min(frequencies_hz.len());
    if fitted == 0 {
        return Ok(coefficients);
    }

    let mut basis = vec![0.0_f64; fitted];
    let mut rows = Vec::with_capacity(frequencies_hz.len());
    for (frequency_hz, value) in frequencies_hz.iter().copied().zip(values.iter().copied()) {
        legacy_bpoly_basis(
            valid_domain_hz[0],
            valid_domain_hz[1],
            frequency_hz,
            &mut basis,
        );
        rows.push((basis.clone(), value, 1.0));
    }
    let solved = solve_weighted_least_squares(&rows, fitted).ok_or_else(|| {
        BandpassSolveError::FitPolynomial {
            antenna_id: row.antenna_id,
            field_id: row.field_id,
            spw_id: row.spw_id,
            reason: "least-squares system was singular".to_string(),
        }
    })?;
    coefficients[..fitted].copy_from_slice(&solved);
    Ok(coefficients)
}

fn legacy_bpoly_basis(x_start: f64, x_end: f64, x: f64, basis: &mut [f64]) {
    if basis.is_empty() {
        return;
    }
    basis.fill(0.0);
    basis[0] = 0.5_f64;
    if basis.len() == 1
        || !x_start.is_finite()
        || !x_end.is_finite()
        || !x.is_finite()
        || x_end == x_start
    {
        return;
    }
    let span = x_end - x_start;
    if !span.is_finite() || span == 0.0 {
        return;
    }
    let xcap = ((x - x_start) - (x_end - x)) / span;
    if !xcap.is_finite() {
        return;
    }
    let mut t_prev = 1.0_f64;
    let mut t_curr = xcap;
    basis[1] = t_curr;
    for slot in basis.iter_mut().skip(2) {
        let t_next = 2.0_f64 * xcap * t_curr - t_prev;
        *slot = t_next;
        t_prev = t_curr;
        t_curr = t_next;
    }
}

fn wrap_to_pi(delta: f64) -> f64 {
    let tau = std::f64::consts::TAU;
    delta - tau * (delta / tau).round()
}

/// Unwrap phases along strictly increasing unflagged channel indices.
/// Contiguous channels use nearest-branch unwrapping; flagged gaps extrapolate
/// using the local (or fallback median) per-channel phase slope before snapping
/// to the nearest `2*pi` branch so ramps do not slip cycles across gaps.
fn unwrap_phases(channels: &[usize], phases: &[f64]) -> Vec<f64> {
    if phases.is_empty() {
        return Vec::new();
    }
    let mut adjacent_steps = Vec::new();
    for (chan_pair, phase_pair) in channels.windows(2).zip(phases.windows(2)) {
        if chan_pair[1] == chan_pair[0] + 1 {
            adjacent_steps.push(wrap_to_pi(phase_pair[1] - phase_pair[0]));
        }
    }
    let fallback_slope = super::postprocess::median_f64(&mut adjacent_steps);

    let mut unwrapped = Vec::with_capacity(phases.len());
    unwrapped.push(phases[0]);
    let mut run_steps = Vec::new();
    for index in 1..phases.len() {
        let gap = channels[index].saturating_sub(channels[index - 1]);
        let previous = unwrapped[index - 1];
        let next = if gap <= 1 {
            let step = wrap_to_pi(phases[index] - phases[index - 1]);
            run_steps.push(step);
            previous + step
        } else {
            let slope = if run_steps.is_empty() {
                fallback_slope
            } else {
                let tail_start = run_steps.len().saturating_sub(4);
                let mut tail = run_steps[tail_start..].to_vec();
                super::postprocess::median_f64(&mut tail)
            };
            let predicted = previous + slope * gap as f64;
            run_steps.clear();
            predicted + wrap_to_pi(phases[index] - predicted)
        };
        unwrapped.push(next);
    }
    unwrapped
}

pub(crate) fn write_legacy_history(path: &Path) -> Result<(), TableError> {
    let columns = ["CAL_PARMS", "CAL_TABLES", "CAL_SELECT", "CAL_NOTES"]
        .map(|column| ColumnSchema::scalar(column, casa_core::PrimitiveType::String));
    Table::with_schema(TableSchema::new(columns.to_vec()).expect("legacy CAL_HISTORY schema"))
        .save(TableOptions::new(path))
}

pub(crate) fn write_legacy_cal_desc(
    path: PathBuf,
    cal_desc_ids: &BTreeMap<i32, i32>,
    receptor_count: impl Fn(i32) -> i32,
    casa_layout: bool,
    ms_name: &str,
) -> Result<(), TableError> {
    use casa_core::PrimitiveType::{Float64, Int32, String as Text};
    let mut columns = vec![
        ColumnSchema::scalar("NUM_RECEPTORS", casa_core::PrimitiveType::Int32),
        ColumnSchema::array_variable(
            "SPECTRAL_WINDOW_ID",
            casa_core::PrimitiveType::Int32,
            Some(1),
        ),
    ];
    if casa_layout {
        columns.extend(
            ["NUM_SPW", "N_JONES", "MEAS_FREQ_REF"].map(|name| ColumnSchema::scalar(name, Int32)),
        );
        columns.extend(
            ["NUM_CHAN", "CHAN_RANGE"].map(|name| ColumnSchema::array_variable(name, Int32, None)),
        );
        columns.extend(
            ["CHAN_FREQ", "CHAN_WIDTH"]
                .map(|name| ColumnSchema::array_variable(name, Float64, None)),
        );
        columns.extend(["JONES_TYPE", "MS_NAME"].map(|name| ColumnSchema::scalar(name, Text)));
        columns.push(ColumnSchema::array_variable(
            "POLARIZATION_TYPE",
            Text,
            None,
        ));
    }
    let schema = TableSchema::new(columns).expect("BPOLY CAL_DESC schema");
    let mut table = Table::with_schema(schema);
    if casa_layout {
        set_fixed_unit_keyword(&mut table, "CHAN_FREQ", &["Hz"]);
        set_measinfo_keyword(&mut table, "CHAN_FREQ", "frequency", Some("REST"));
        set_fixed_unit_keyword(&mut table, "CHAN_WIDTH", &["Hz"]);
    }
    for spw_id in cal_desc_ids.keys() {
        let receptor_count = if casa_layout {
            0
        } else {
            receptor_count(*spw_id)
        };
        let mut fields = vec![
            RecordField::new(
                "NUM_RECEPTORS",
                Value::Scalar(ScalarValue::Int32(receptor_count)),
            ),
            RecordField::new(
                "SPECTRAL_WINDOW_ID",
                Value::Array(ArrayValue::from_i32_vec(vec![*spw_id])),
            ),
        ];
        if casa_layout {
            fields.extend(
                ["NUM_SPW", "N_JONES", "MEAS_FREQ_REF"]
                    .map(|name| RecordField::new(name, Value::Scalar(ScalarValue::Int32(0)))),
            );
            fields.push(RecordField::new(
                "JONES_TYPE",
                Value::Scalar(ScalarValue::String(String::new())),
            ));
            fields.push(RecordField::new(
                "MS_NAME",
                Value::Scalar(ScalarValue::String(ms_name.to_string())),
            ));
        }
        table.add_row(RecordValue::new(fields))?;
    }
    table.save(TableOptions::new(&path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_numerics::legacy_bpoly_chebyshev_value;

    fn make_row(gains: Vec<Complex32>, flags: Vec<bool>) -> BandpassSolutionRow {
        let channel_count = gains.len() / 2;
        BandpassSolutionRow {
            time_seconds: 0.0,
            interval_seconds: 1.0,
            field_id: 0,
            spw_id: 0,
            antenna_id: 1,
            refant_id: 0,
            scan_number: 1,
            observation_id: 0,
            channel_count,
            gains,
            flags,
            param_errors: vec![0.0; 2 * channel_count],
            snrs: vec![10.0; 2 * channel_count],
        }
    }

    #[test]
    fn fit_bpoly_row_descending_frequencies_produce_ascending_valid_domain_and_evaluate() {
        let channels = 16usize;
        let frequencies: Vec<f64> = (0..channels)
            .map(|ch| 100.0e9 - 1.0e6 * ch as f64)
            .collect();
        let low = frequencies[channels - 1];
        let high = frequencies[0];
        let mut gains = Vec::with_capacity(2 * channels);
        for &freq in &frequencies {
            let x = (2.0 * freq - low - high) / (high - low);
            let amp = (0.3 + 0.2 * x).exp() as f32;
            let phase = (0.1 + 0.5 * x) as f32;
            let g = Complex32::from_polar(amp, phase);
            gains.push(g);
            gains.push(g);
        }
        let row = make_row(gains, vec![false; 2 * channels]);
        let fitted = fit_bpoly_row(&row, &frequencies, [2, 2], None).unwrap();
        assert_eq!(fitted.valid_domain_hz, [low, high]);
        assert!(fitted.valid_domain_hz[0] < fitted.valid_domain_hz[1]);

        for &freq in &frequencies {
            assert!(freq >= fitted.valid_domain_hz[0] && freq <= fitted.valid_domain_hz[1]);
            let x = (2.0 * freq - low - high) / (high - low);
            let eval_amp = legacy_bpoly_chebyshev_value(
                &fitted.amp_coefficients[0],
                fitted.valid_domain_hz[0],
                fitted.valid_domain_hz[1],
                freq,
            );
            let eval_phase = legacy_bpoly_chebyshev_value(
                &fitted.phase_coefficients[0],
                fitted.valid_domain_hz[0],
                fitted.valid_domain_hz[1],
                freq,
            );
            assert!((eval_amp - (0.3 + 0.2 * x)).abs() < 1e-4);
            assert!((eval_phase - (0.1 + 0.5 * x)).abs() < 1e-4);
        }
    }

    #[test]
    fn fit_bpoly_row_unwraps_phase_ramp_across_flagged_gaps_without_cycle_slip() {
        let channels = 30usize;
        let frequencies: Vec<f64> = (0..channels)
            .map(|ch| 100.0e9 + 1.0e6 * ch as f64)
            .collect();
        // Steep linear phase ramp: +0.8 rad/ch (below Nyquist, but +4.0 rad > pi across a 4-channel gap).
        let slope = 0.8_f64;
        let true_phase = |ch: usize| 0.2 + slope * ch as f64;
        // Flag a 4-channel interior gap (10..=13) AND an early gap right after channel 0 (1..=4).
        let flagged: BTreeSet<usize> = [1, 2, 3, 4, 10, 11, 12, 13].into_iter().collect();
        let mut gains = Vec::with_capacity(2 * channels);
        let mut flags = Vec::with_capacity(2 * channels);
        for ch in 0..channels {
            let g = Complex32::from_polar(1.0, true_phase(ch) as f32);
            gains.push(g);
            gains.push(g);
            flags.push(flagged.contains(&ch));
            flags.push(flagged.contains(&ch));
        }
        let row = make_row(gains, flags);
        let fitted = fit_bpoly_row(&row, &frequencies, [1, 1], None).unwrap();
        for (ch, &freq) in frequencies.iter().enumerate() {
            let eval = legacy_bpoly_chebyshev_value(
                &fitted.phase_coefficients[0],
                fitted.valid_domain_hz[0],
                fitted.valid_domain_hz[1],
                freq,
            );
            assert!(
                (eval - true_phase(ch)).abs() < 1e-4,
                "ch={ch}: eval={eval} expected={}",
                true_phase(ch)
            );
        }
    }

    #[test]
    fn fit_bpoly_row_guards_nonfinite_inputs_and_narrow_span_basis() {
        let frequencies = [100.0e9, 100.001e9, 100.002e9, 100.003e9];
        let mut gains = vec![Complex32::from_polar(2.0, 0.3); 8];
        gains[2] = Complex32::new(f32::NAN, 0.0);
        gains[4] = Complex32::new(f32::INFINITY, 0.0);
        let row = make_row(gains, vec![false; 8]);
        let fitted = fit_bpoly_row(&row, &frequencies, [1, 1], None).unwrap();
        assert!(fitted.amp_coefficients[0].iter().all(|v| v.is_finite()));
        assert!(fitted.phase_coefficients[0].iter().all(|v| v.is_finite()));

        // Non-finite channel frequency returns FitPolynomial error.
        assert!(matches!(
            fit_bpoly_row(
                &row,
                &[100.0e9, f64::NAN, 100.002e9, 100.003e9],
                [1, 1],
                None
            ),
            Err(BandpassSolveError::FitPolynomial { .. })
        ));

        // Mismatched gains/flags length returns UnsupportedParameterShape instead of panicking.
        let mut bad_row = row;
        bad_row.gains.pop();
        assert!(matches!(
            fit_bpoly_row(&bad_row, &frequencies, [1, 1], None),
            Err(BandpassSolveError::UnsupportedParameterShape { .. })
        ));

        // Narrow positive span < f64::EPSILON matches casa-numerics evaluation.
        let mut basis = [0.0; 2];
        legacy_bpoly_basis(0.0, 1.0e-17, 1.0e-17, &mut basis);
        assert_eq!(basis, [0.5, 1.0]);
    }
}
