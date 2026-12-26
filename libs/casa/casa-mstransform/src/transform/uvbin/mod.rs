// SPDX-License-Identifier: LGPL-3.0-or-later
//! High-level `msuvbin` / `msuvbinner` UV visibility gridding and flag-writeback engine.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_core::cancellation::Cancellation;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::epoch::{EpochRef, MEpoch};
use casa_core::measures::frame::MeasFrame;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::position::MPosition;
use casa_core::measures::{MeasuresProvider, PreparedFrequencyConversion};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::columns::frequency_columns::ChanFreqColumn;
use casa_ms::derived::engine::{MsCalEngine, UvwRotation, raw_field_phase_direction};
use casa_ms::derived::parse_phase_direction;
use casa_ms::selection::{MsSelection, resolve_row_indices_with_system_budget};
use casa_ms::subtables::SubTable;
use casa_tables::{Table, TableOptions};

use crate::transform::task_history::TransformTaskHistory;
use crate::transform::{MsTransformError, data_description_spw_map, scalar_f64, scalar_i32};

mod grid;
mod writer;

pub(super) const SPEED_OF_LIGHT_M_S: f64 = 299_792_458.0;

/// Mode for [`msuvbin`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MsUvBinMode {
    /// Grid selected visibilities onto a uniform UV grid MS (creating or adding to `output_ms`).
    Bin,
    /// Propagate flags from an existing gridded `output_ms` back to `input_ms`.
    WriteFlagsBack,
}

/// Options matching CASA 6.7.6.14 `msuvbin` / `msuvbinner`.
#[derive(Debug, Clone)]
pub struct MsUvBinOptions {
    /// Input MeasurementSet path.
    pub input_ms: PathBuf,
    /// Output (or existing additive) UV-gridded MeasurementSet path.
    pub output_ms: PathBuf,
    /// Field selection (`""` = `"*"`).
    pub field: String,
    /// Spectral window / channel selection (`""` = `"*"`).
    pub spw: String,
    /// Optional TaQL filter string.
    pub taql: String,
    /// Grid phase center (`""` defaults to first selected field's `PHASE_DIR`).
    pub phasecenter: String,
    /// Grid size `[nx, ny]` pixels.
    pub imsize: [usize; 2],
    /// Sky pixel cell sizes `[cellx, celly]` as angular quantity strings (e.g. `"8arcsec"`).
    pub cell: [String; 2],
    /// Number of output polarization planes (`1`, `2`, or `4`).
    pub ncorr: usize,
    /// Number of output spectral channels (`>= 1`).
    pub nchan: usize,
    /// Frequency of the lower edge of the first channel (`""` auto-determines from input).
    pub start: String,
    /// Frequency width of each output channel (`""` auto-determines from input).
    pub width: String,
    /// Enable w-projection correction.
    pub wproject: bool,
    /// Fraction of system RAM to use (`0.01..=0.99`).
    pub memfrac: f64,
    /// Operation mode (`Bin` or `WriteFlagsBack`).
    pub mode: MsUvBinMode,
    /// Backup flags on `input_ms` before writing flags back.
    pub flagbackup: bool,
    /// Optional HISTORY entry to append.
    pub history: Option<TransformTaskHistory>,
    /// Optional cancellation token.
    pub cancel: Option<Cancellation>,
}

impl Default for MsUvBinOptions {
    fn default() -> Self {
        Self {
            input_ms: PathBuf::new(),
            output_ms: PathBuf::new(),
            field: String::new(),
            spw: String::new(),
            taql: String::new(),
            phasecenter: String::new(),
            imsize: [100, 100],
            cell: ["1arcsec".to_owned(), "1arcsec".to_owned()],
            ncorr: 1,
            nchan: 1,
            start: String::new(),
            width: String::new(),
            wproject: false,
            memfrac: 0.5,
            mode: MsUvBinMode::Bin,
            flagbackup: false,
            history: None,
            cancel: None,
        }
    }
}

/// Summary returned by [`msuvbin`].
#[derive(Debug, Clone)]
pub struct MsUvBinReport {
    /// Output gridded MS path.
    pub output_ms: PathBuf,
    /// Grid dimensions `[nx, ny]`.
    pub imsize: [usize; 2],
    /// Number of output channels.
    pub nchan: usize,
    /// Number of output correlations.
    pub ncorr: usize,
    /// Total input rows binned or checked for flag writeback.
    pub processed_rows: usize,
    /// Total gridded unflagged visibility cells (or flags written back).
    pub affected_cells: usize,
}

/// Stateful builder matching CASA's `casatools.msuvbinner` tool API.
#[derive(Debug, Clone)]
pub struct MsUvBinner {
    options: MsUvBinOptions,
}

impl MsUvBinner {
    /// Create a new `MsUvBinner` configured with grid geometry and frequency axis.
    pub fn new(options: MsUvBinOptions) -> Self {
        Self { options }
    }

    /// Select input MS and data selection (`msname`, `spw`, `field`, `taql`).
    pub fn select_data(&mut self, input_ms: PathBuf, spw: String, field: String, taql: String) {
        self.options.input_ms = input_ms;
        self.options.spw = spw;
        self.options.field = field;
        self.options.taql = taql;
    }

    /// Set the output gridded MS path.
    pub fn set_output_ms(&mut self, output_ms: PathBuf) {
        self.options.output_ms = output_ms;
    }

    /// Execute binning or flag writeback (`filloutputms`).
    pub fn fill_output_ms(&self) -> Result<MsUvBinReport, MsTransformError> {
        msuvbin(&self.options)
    }
}

#[derive(Debug, Clone)]
pub(super) struct GridSpec {
    pub(super) nx: usize,
    pub(super) ny: usize,
    pub(super) cellx_rad: f64,
    pub(super) celly_rad: f64,
    pub(super) du_m: f64,
    pub(super) dv_m: f64,
    pub(super) ncorr: usize,
    pub(super) nchan: usize,
    pub(super) fstart_hz: f64,
    pub(super) fstep_hz: f64,
    pub(super) phasecenter: MDirection,
    pub(super) corr_types: Vec<i32>,
    pub(super) stokes_names: Vec<String>,
}

impl GridSpec {
    pub(super) fn f_ref_hz(&self) -> f64 {
        self.fstart_hz + ((self.nchan / 2) as f64 + 0.5) * self.fstep_hz
    }

    pub(super) fn chan_center_hz(&self, out_ch: usize) -> f64 {
        self.fstart_hz + (out_ch as f64 + 0.5) * self.fstep_hz
    }

    pub(super) fn row_uvw(&self, iu: usize, iv: usize, w: f64) -> [f64; 3] {
        let cx = (self.nx / 2) as isize;
        let cy = (self.ny / 2) as isize;
        let u = (iu as isize - cx) as f64 * self.du_m;
        let v = (iv as isize - cy) as f64 * self.dv_m;
        [u, v, w]
    }

    pub(super) fn map_uv_at_freq(
        &self,
        u_m: f64,
        v_m: f64,
        freq_hz: f64,
    ) -> Option<(usize, usize)> {
        let scale_u = (self.nx as f64 * self.cellx_rad) / SPEED_OF_LIGHT_M_S;
        let scale_v = (self.ny as f64 * self.celly_rad) / SPEED_OF_LIGHT_M_S;
        let iu = (0.5 * self.nx as f64 + u_m * freq_hz * scale_u + 0.5).floor() as isize;
        let iv = (0.5 * self.ny as f64 + v_m * freq_hz * scale_v + 0.5).floor() as isize;
        if iu >= 0 && (iu as usize) < self.nx && iv >= 0 && (iv as usize) < self.ny {
            Some((iu as usize, iv as usize))
        } else {
            None
        }
    }

    pub(super) fn map_chan(&self, freq_hz: f64) -> Option<usize> {
        let idx = ((freq_hz - self.fstart_hz) / self.fstep_hz).floor() as isize;
        if idx >= 0 && (idx as usize) < self.nchan {
            Some(idx as usize)
        } else {
            None
        }
    }
}

/// Run CASA 6.7.6.14-compatible `msuvbin` (`bin` or `write_flags_back`).
///
/// # Errors
/// Returns an error if grid parameters are invalid, an existing `output_ms`
/// has incompatible grid geometry, selection is empty, or reading/writing fails.
pub fn msuvbin(options: &MsUvBinOptions) -> Result<MsUvBinReport, MsTransformError> {
    if options.output_ms.as_os_str().is_empty() {
        return Err(MsTransformError::PrepareOutput {
            path: String::new(),
            reason: "parameter outputvis must be set".into(),
        });
    }
    if !matches!(options.ncorr, 1 | 2 | 4) {
        return Err(MsTransformError::Spectrum(format!(
            "Invalid ncorr {} (must be 1, 2, or 4)",
            options.ncorr
        )));
    }
    if options.nchan == 0 {
        return Err(MsTransformError::Spectrum(
            "nchan has to be larger than 0".into(),
        ));
    }
    if options.imsize[0] == 0 || options.imsize[1] == 0 {
        return Err(MsTransformError::Spectrum("imsize must be positive".into()));
    }
    if options.wproject {
        tracing::warn!("The wprojection option is extremely slow; consider running without it");
    }

    let input = MeasurementSet::open(&options.input_ms).map_err(|source| {
        MsTransformError::OpenMeasurementSet {
            path: options.input_ms.display().to_string(),
            source,
        }
    })?;

    let selection_req = MsSelection {
        field: (!options.field.trim().is_empty()).then(|| options.field.clone()),
        spw: (!options.spw.trim().is_empty()).then(|| options.spw.clone()),
        msselect: (!options.taql.trim().is_empty()).then(|| options.taql.clone()),
        ..Default::default()
    };
    let selected_rows = resolve_row_indices_with_system_budget(&input, &selection_req)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    if selected_rows.is_empty() {
        return Err(MsTransformError::EmptySelection {
            path: options.input_ms.display().to_string(),
        });
    }

    let ddid_to_spw = data_description_spw_map(&input)?;
    let ddid_to_pol = data_description_pol_map(&input)?;
    let spw_freqs = read_spw_freq_widths(&input)?;
    let pol_corr_types = read_pol_corr_types(&input)?;
    let spw_chans = resolve_spw_channel_masks(&input, &options.spw, &spw_freqs)?;
    let mut freq_converter = LsrkFreqConverter::from_ms(&input)?;

    let spec = if options.output_ms.exists() {
        let (existing, grid) = read_existing_grid_spec(&options.output_ms)?;
        if options.mode == MsUvBinMode::WriteFlagsBack {
            let rotations = build_field_rotations(&input, &existing.phasecenter, &selected_rows)?;
            return grid::run_write_flags_back(
                input,
                grid,
                options,
                &existing,
                selected_rows,
                &ddid_to_spw,
                &ddid_to_pol,
                &spw_freqs,
                &spw_chans,
                &pol_corr_types,
                &rotations,
                &mut freq_converter,
            );
        }
        validate_compatible_existing(&existing, options)?;
        existing
    } else {
        if options.mode == MsUvBinMode::WriteFlagsBack {
            return Err(MsTransformError::PrepareOutput {
                path: options.output_ms.display().to_string(),
                reason: "write_flags_back requires an existing binned outputvis".into(),
            });
        }
        build_grid_spec(
            &input,
            options,
            &selected_rows,
            &ddid_to_spw,
            &ddid_to_pol,
            &spw_freqs,
            &spw_chans,
            &pol_corr_types,
            &mut freq_converter,
        )?
    };

    let field_rotations = build_field_rotations(&input, &spec.phasecenter, &selected_rows)?;
    drop(input);
    grid::run_binning(
        options,
        &spec,
        &selected_rows,
        &ddid_to_spw,
        &ddid_to_pol,
        &spw_freqs,
        &spw_chans,
        &pol_corr_types,
        &field_rotations,
        &mut freq_converter,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_grid_spec(
    input: &MeasurementSet,
    options: &MsUvBinOptions,
    selected_rows: &[usize],
    ddid_to_spw: &BTreeMap<i32, i32>,
    ddid_to_pol: &BTreeMap<i32, i32>,
    spw_freqs: &BTreeMap<i32, (Vec<f64>, Vec<f64>)>,
    spw_chans: &BTreeMap<i32, Vec<bool>>,
    pol_corr_types: &BTreeMap<i32, Vec<i32>>,
    freq_converter: &mut LsrkFreqConverter,
) -> Result<GridSpec, MsTransformError> {
    let rad = Unit::new("rad").expect("radian");
    let parse_cell = |text: &str| -> Result<f64, MsTransformError> {
        let q = Quantity::read(text.trim())
            .map_err(|_| MsTransformError::Spectrum(format!("Invalid cell angle {text:?}")))?;
        q.get_value_in(&rad)
            .map_err(|_| MsTransformError::Spectrum(format!("Invalid cell angle {text:?}")))
    };
    let cellx_rad = parse_cell(&options.cell[0])?.abs();
    let celly_rad = parse_cell(&options.cell[1])?.abs();

    let first_ddid = read_row_i32(input.main_table(), "DATA_DESC_ID", selected_rows[0])?;
    let first_field = read_row_i32(input.main_table(), "FIELD_ID", selected_rows[0])?;
    let phasecenter = if options.phasecenter.trim().is_empty() {
        raw_field_phase_direction(input, first_field as usize)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?
    } else {
        parse_phase_direction(options.phasecenter.trim()).ok_or_else(|| {
            MsTransformError::Spectrum(format!("Invalid phasecenter {:?}", options.phasecenter))
        })?
    };

    let hz = Unit::new("Hz").expect("Hz");
    let parse_freq = |text: &str| -> Result<f64, MsTransformError> {
        let q = Quantity::read(text.trim())
            .map_err(|_| MsTransformError::Spectrum(format!("Invalid frequency {text:?}")))?;
        q.get_value_in(&hz)
            .map_err(|_| MsTransformError::Spectrum(format!("Invalid frequency {text:?}")))
    };
    let (auto_fstart, auto_fend) =
        if options.start.trim().is_empty() || options.width.trim().is_empty() {
            determine_freq_range(
                input,
                selected_rows,
                ddid_to_spw,
                spw_freqs,
                spw_chans,
                freq_converter,
            )?
        } else {
            (0.0, 0.0)
        };
    let fstart_hz = if options.start.trim().is_empty() {
        auto_fstart
    } else {
        parse_freq(&options.start)?
    };
    let fstep_hz = if options.width.trim().is_empty() {
        (auto_fend - fstart_hz) / options.nchan as f64
    } else {
        parse_freq(&options.width)?
    };
    if !fstep_hz.is_finite() || fstep_hz == 0.0 {
        return Err(MsTransformError::Spectrum(
            "msuvbin channel width must be finite and non-zero".into(),
        ));
    }

    let first_pol = ddid_to_pol.get(&first_ddid).copied().unwrap_or(0);
    let in_corrs = pol_corr_types
        .get(&first_pol)
        .map(Vec::as_slice)
        .unwrap_or(&[5, 8]);
    let (corr_types, stokes_names) = resolve_output_stokes(options.ncorr, in_corrs);

    let nx = options.imsize[0];
    let ny = options.imsize[1];
    let f_ref = fstart_hz + ((options.nchan / 2) as f64 + 0.5) * fstep_hz;
    let du_lambda = 1.0 / (nx as f64 * cellx_rad);
    let dv_lambda = 1.0 / (ny as f64 * celly_rad);
    let du_m = du_lambda * SPEED_OF_LIGHT_M_S / f_ref;
    let dv_m = dv_lambda * SPEED_OF_LIGHT_M_S / f_ref;

    Ok(GridSpec {
        nx,
        ny,
        cellx_rad,
        celly_rad,
        du_m,
        dv_m,
        ncorr: options.ncorr,
        nchan: options.nchan,
        fstart_hz,
        fstep_hz,
        phasecenter,
        corr_types,
        stokes_names,
    })
}

fn resolve_spw_channel_masks(
    input: &MeasurementSet,
    spw_expr: &str,
    spw_freqs: &BTreeMap<i32, (Vec<f64>, Vec<f64>)>,
) -> Result<BTreeMap<i32, Vec<bool>>, MsTransformError> {
    let mut masks = BTreeMap::new();
    let trimmed = spw_expr.trim();
    if trimmed.is_empty() || trimmed == "*" {
        return Ok(masks);
    }
    let spw_sel = input
        .resolve_spw_selector(trimmed)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    for (&spw_id, (freqs, _)) in spw_freqs {
        if let Some(chans) = spw_sel
            .channels_of(spw_id as usize)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?
        {
            let mut mask = vec![false; freqs.len()];
            for ch in chans {
                if ch < mask.len() {
                    mask[ch] = true;
                }
            }
            masks.insert(spw_id, mask);
        }
    }
    Ok(masks)
}

fn determine_freq_range(
    input: &MeasurementSet,
    selected_rows: &[usize],
    ddid_to_spw: &BTreeMap<i32, i32>,
    spw_freqs: &BTreeMap<i32, (Vec<f64>, Vec<f64>)>,
    spw_chans: &BTreeMap<i32, Vec<bool>>,
    freq_converter: &mut LsrkFreqConverter,
) -> Result<(f64, f64), MsTransformError> {
    let main = input.main_table();
    let ddid_col = main
        .column_accessor("DATA_DESC_ID")
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let time_col = main
        .column_accessor("TIME")
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let field_col = main
        .column_accessor("FIELD_ID")
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let mut spw_field_times: BTreeMap<(i32, i32), (f64, f64)> = BTreeMap::new();
    for chunk in selected_rows.chunks(16_384) {
        let ddids = ddid_col
            .scalar_cells_owned_for_rows(chunk)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let times = time_col
            .scalar_cells_owned_for_rows(chunk)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let fields = field_col
            .scalar_cells_owned_for_rows(chunk)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        for idx in 0..chunk.len() {
            let ddid = scalar_i32(ddids[idx].as_ref(), "DATA_DESC_ID", chunk[idx])?;
            let fid = scalar_i32(fields[idx].as_ref(), "FIELD_ID", chunk[idx])?;
            let t = scalar_f64(times[idx].as_ref(), "TIME", chunk[idx])?;
            if let Some(&spw_id) = ddid_to_spw.get(&ddid) {
                let entry = spw_field_times
                    .entry((spw_id, fid))
                    .or_insert((f64::INFINITY, f64::NEG_INFINITY));
                entry.0 = entry.0.min(t);
                entry.1 = entry.1.max(t);
            }
        }
    }
    let mut lo = f64::INFINITY;
    let mut hi = f64::NEG_INFINITY;
    for ((spw_id, fid), (t_min, t_max)) in spw_field_times {
        if let Some((freqs, widths)) = spw_freqs.get(&spw_id) {
            let mask = spw_chans.get(&spw_id);
            let mut raw_lo = f64::INFINITY;
            let mut raw_hi = f64::NEG_INFINITY;
            for (ch, (&f, &w)) in freqs.iter().zip(widths.iter()).enumerate() {
                if mask.is_some_and(|m| !m.get(ch).copied().unwrap_or(false)) {
                    continue;
                }
                let half = w.abs() * 0.5;
                raw_lo = raw_lo.min(f - half);
                raw_hi = raw_hi.max(f + half);
            }
            if raw_lo.is_finite() && raw_hi.is_finite() {
                for t in [t_min, t_max] {
                    lo = lo.min(freq_converter.lsrk_scalar(t, fid, spw_id, raw_lo)?);
                    hi = hi.max(freq_converter.lsrk_scalar(t, fid, spw_id, raw_hi)?);
                }
            }
        }
    }
    if !lo.is_finite() || !hi.is_finite() || hi <= lo {
        return Err(MsTransformError::Spectrum(
            "Failed to determine frequency range in input MS".into(),
        ));
    }
    Ok((lo, hi))
}

fn resolve_output_stokes(ncorr: usize, input_corrs: &[i32]) -> (Vec<i32>, Vec<String>) {
    let is_linear = input_corrs.iter().any(|c| matches!(c, 9..=12));
    let name_for = |code: i32| -> String {
        match code {
            1 => "I",
            2 => "Q",
            3 => "U",
            4 => "V",
            5 => "RR",
            6 => "RL",
            7 => "LR",
            8 => "LL",
            9 => "XX",
            10 => "XY",
            11 => "YX",
            12 => "YY",
            _ => "I",
        }
        .to_owned()
    };
    let codes = match ncorr {
        1 => vec![if is_linear {
            9
        } else {
            input_corrs.first().copied().unwrap_or(5)
        }],
        2 => {
            if is_linear {
                vec![9, 12]
            } else {
                vec![5, 8]
            }
        }
        _ => {
            if is_linear {
                vec![9, 10, 11, 12]
            } else {
                vec![5, 6, 7, 8]
            }
        }
    };
    let names = codes.iter().map(|&c| name_for(c)).collect();
    (codes, names)
}

fn read_existing_grid_spec(
    output_ms: &Path,
) -> Result<(GridSpec, MeasurementSet), MsTransformError> {
    let table = Table::open(TableOptions::new(output_ms)).map_err(|e| {
        MsTransformError::OpenMeasurementSet {
            path: output_ms.display().to_string(),
            source: e.into(),
        }
    })?;
    let Some(Value::Record(kw)) = table.keywords().get("MSUVBIN") else {
        return Err(MsTransformError::Spectrum(format!(
            "Existing outputvis {} does not have an MSUVBIN keyword",
            output_ms.display()
        )));
    };
    let get_int = |rec: &casa_core::RecordValue, key: &str| -> Result<usize, MsTransformError> {
        match rec.get(key) {
            Some(Value::Scalar(ScalarValue::Int32(v))) if *v > 0 => Ok(*v as usize),
            Some(Value::Scalar(ScalarValue::Int64(v))) if *v > 0 => Ok(*v as usize),
            _ => Err(MsTransformError::Spectrum(format!(
                "Missing or invalid MSUVBIN.{key}"
            ))),
        }
    };
    let nx = get_int(kw, "nx")?;
    let ny = get_int(kw, "ny")?;
    let npol = get_int(kw, "npol")?;
    let nchan = get_int(kw, "nchan")?;

    let Value::Record(csys) = kw
        .get("csys")
        .ok_or_else(|| MsTransformError::Spectrum("Missing MSUVBIN.csys".into()))?
    else {
        return Err(MsTransformError::Spectrum("Invalid MSUVBIN.csys".into()));
    };
    let Value::Record(dir0) = csys
        .get("direction0")
        .ok_or_else(|| MsTransformError::Spectrum("Missing MSUVBIN.csys.direction0".into()))?
    else {
        return Err(MsTransformError::Spectrum("Invalid direction0".into()));
    };
    let (cellx_rad, celly_rad) = match dir0.get("cdelt") {
        Some(Value::Array(ArrayValue::Float64(arr))) if arr.len() >= 2 => {
            let s = arr.as_slice().unwrap();
            (s[0].abs(), s[1].abs())
        }
        _ => {
            return Err(MsTransformError::Spectrum(
                "Missing direction0.cdelt".into(),
            ));
        }
    };
    let (ra, dec) = match dir0.get("crval") {
        Some(Value::Array(ArrayValue::Float64(arr))) if arr.len() >= 2 => {
            let s = arr.as_slice().unwrap();
            (s[0], s[1])
        }
        _ => (0.0, 0.0),
    };
    let sys = match dir0.get("system") {
        Some(Value::Scalar(ScalarValue::String(s))) => s.as_str(),
        _ => "J2000",
    };
    let dir_ref = sys
        .parse()
        .unwrap_or(casa_core::measures::direction::DirectionRef::J2000);
    let phasecenter = MDirection::from_angles(ra, dec, dir_ref);

    let Value::Record(spec2) = csys
        .get("spectral2")
        .ok_or_else(|| MsTransformError::Spectrum("Missing MSUVBIN.csys.spectral2".into()))?
    else {
        return Err(MsTransformError::Spectrum("Invalid spectral2".into()));
    };
    let Value::Record(wcs) = spec2
        .get("wcs")
        .ok_or_else(|| MsTransformError::Spectrum("Missing spectral2.wcs".into()))?
    else {
        return Err(MsTransformError::Spectrum("Invalid spectral2.wcs".into()));
    };
    let fstep_hz = match wcs.get("cdelt") {
        Some(Value::Scalar(v)) => scalar_f64(Some(v), "cdelt", 0)?,
        _ => {
            return Err(MsTransformError::Spectrum(
                "Missing spectral2.wcs.cdelt".into(),
            ));
        }
    };
    let chan0_hz = match wcs.get("crval") {
        Some(Value::Scalar(v)) => scalar_f64(Some(v), "crval", 0)?,
        _ => {
            return Err(MsTransformError::Spectrum(
                "Missing spectral2.wcs.crval".into(),
            ));
        }
    };
    let fstart_hz = chan0_hz - 0.5 * fstep_hz;

    let stokes_names = match csys.get("stokes1") {
        Some(Value::Record(st1)) => match st1.get("stokes") {
            Some(Value::Array(ArrayValue::String(arr))) => arr.iter().cloned().collect(),
            _ => vec!["RR".to_owned()],
        },
        _ => vec!["RR".to_owned()],
    };

    drop(table);
    let ms =
        MeasurementSet::open(output_ms).map_err(|source| MsTransformError::OpenMeasurementSet {
            path: output_ms.display().to_string(),
            source,
        })?;
    let pol_map = read_pol_corr_types(&ms)?;
    let corr_types = pol_map.get(&0).cloned().unwrap_or_else(|| vec![5; npol]);

    let f_ref = fstart_hz + ((nchan / 2) as f64 + 0.5) * fstep_hz;
    let du_m = (1.0 / (nx as f64 * cellx_rad)) * SPEED_OF_LIGHT_M_S / f_ref;
    let dv_m = (1.0 / (ny as f64 * celly_rad)) * SPEED_OF_LIGHT_M_S / f_ref;

    Ok((
        GridSpec {
            nx,
            ny,
            cellx_rad,
            celly_rad,
            du_m,
            dv_m,
            ncorr: npol,
            nchan,
            fstart_hz,
            fstep_hz,
            phasecenter,
            corr_types,
            stokes_names,
        },
        ms,
    ))
}

fn validate_compatible_existing(
    existing: &GridSpec,
    options: &MsUvBinOptions,
) -> Result<(), MsTransformError> {
    if existing.nx != options.imsize[0]
        || existing.ny != options.imsize[1]
        || existing.ncorr != options.ncorr
        || existing.nchan != options.nchan
    {
        return Err(MsTransformError::Spectrum(format!(
            "Existing grid ({}x{}, ncorr={}, nchan={}) does not match requested ({}x{}, ncorr={}, nchan={})",
            existing.nx,
            existing.ny,
            existing.ncorr,
            existing.nchan,
            options.imsize[0],
            options.imsize[1],
            options.ncorr,
            options.nchan
        )));
    }
    Ok(())
}

pub(super) fn build_field_rotations(
    input: &MeasurementSet,
    target_dir: &MDirection,
    selected_rows: &[usize],
) -> Result<BTreeMap<i32, Option<UvwRotation>>, MsTransformError> {
    let field_col = input
        .main_table()
        .column_accessor("FIELD_ID")
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let mut fids = std::collections::BTreeSet::new();
    for chunk in selected_rows.chunks(16_384) {
        let cells = field_col
            .scalar_cells_owned_for_rows(chunk)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        for (i, cell) in cells.into_iter().enumerate() {
            fids.insert(scalar_i32(cell.as_ref(), "FIELD_ID", chunk[i])?);
        }
    }
    let engine = MsCalEngine::for_calibration(input)
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let field_table = input
        .field()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let mut map = BTreeMap::new();
    for fid in fids {
        let idx = fid as usize;
        let old_dir = raw_field_phase_direction(input, idx)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let t = field_table
            .time(idx)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let target_in_old = engine
            .convert_direction(t, target_dir, old_dir.refer())
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let (ra0, dec0) = old_dir.as_angles();
        let (ra1, dec1) = target_in_old.as_angles();
        if (ra0 - ra1).abs() < 1e-11 && (dec0 - dec1).abs() < 1e-11 {
            map.insert(fid, None);
        } else {
            let old_j2000 = engine
                .convert_direction(
                    t,
                    &old_dir,
                    casa_core::measures::direction::DirectionRef::J2000,
                )
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            let new_j2000 = engine
                .convert_direction(
                    t,
                    target_dir,
                    casa_core::measures::direction::DirectionRef::J2000,
                )
                .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
            map.insert(fid, Some(UvwRotation::new(&old_j2000, &new_j2000)));
        }
    }
    Ok(map)
}

pub(super) fn data_description_pol_map(
    ms: &MeasurementSet,
) -> Result<BTreeMap<i32, i32>, MsTransformError> {
    let ddi = ms
        .data_description()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let mut map = BTreeMap::new();
    for row in 0..ddi.row_count() {
        let pol = ddi
            .polarization_id(row)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        map.insert(row as i32, pol);
    }
    Ok(map)
}

type SpwFreqWidthMap = BTreeMap<i32, (Vec<f64>, Vec<f64>)>;

fn read_spw_freq_widths(ms: &MeasurementSet) -> Result<SpwFreqWidthMap, MsTransformError> {
    let spw = ms
        .spectral_window()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let mut map = BTreeMap::new();
    for row in 0..spw.row_count() {
        let freqs = spw
            .chan_freq(row)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let widths = spw
            .chan_width(row)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        map.insert(row as i32, (freqs, widths));
    }
    Ok(map)
}

fn read_pol_corr_types(ms: &MeasurementSet) -> Result<BTreeMap<i32, Vec<i32>>, MsTransformError> {
    let pol = ms
        .polarization()
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    let mut map = BTreeMap::new();
    for row in 0..pol.row_count() {
        let types = pol
            .corr_type(row)
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        map.insert(row as i32, types);
    }
    Ok(map)
}

fn read_row_i32(table: &Table, name: &str, row: usize) -> Result<i32, MsTransformError> {
    let cells = table
        .column_accessor(name)
        .and_then(|c| c.scalar_cells_owned_for_rows(&[row]))
        .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
    scalar_i32(cells.first().and_then(Option::as_ref), name, row)
}

pub(super) struct LsrkFreqConverter {
    spw_refs: BTreeMap<i32, FrequencyRef>,
    obs_pos: MPosition,
    time_ref: EpochRef,
    field_dirs: BTreeMap<i32, MDirection>,
    measures: Option<Arc<dyn MeasuresProvider>>,
    conv_cache: BTreeMap<(u64, i32, i32), Option<PreparedFrequencyConversion>>,
    chan_cache: BTreeMap<(u64, i32, i32), Vec<f64>>,
}

impl LsrkFreqConverter {
    fn from_ms(ms: &MeasurementSet) -> Result<Self, MsTransformError> {
        let spw = ms
            .spectral_window()
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let chan_col = ChanFreqColumn::new(spw.table());
        let mut spw_refs = BTreeMap::new();
        for row in 0..spw.row_count() {
            let freq_ref = chan_col
                .get_frequencies(row)
                .ok()
                .and_then(|v| v.first().map(|f| f.refer()))
                .unwrap_or(FrequencyRef::LSRK);
            spw_refs.insert(row as i32, freq_ref);
        }
        let field = ms
            .field()
            .map_err(|e| MsTransformError::Spectrum(e.to_string()))?;
        let mut field_dirs = BTreeMap::new();
        for fid in 0..field.row_count() {
            if let Ok(dir) = raw_field_phase_direction(ms, fid) {
                field_dirs.insert(fid as i32, dir);
            }
        }
        let (obs_pos, time_ref) = match MsCalEngine::for_calibration(ms) {
            Ok(engine) => (
                engine.observatory_position().clone(),
                engine.time_reference(),
            ),
            Err(_) => (MPosition::new_itrf(0.0, 0.0, 0.0), EpochRef::UTC),
        };
        let measures = casa_ms::open_measures_runtime().ok();
        Ok(Self {
            spw_refs,
            obs_pos,
            time_ref,
            field_dirs,
            measures,
            conv_cache: BTreeMap::new(),
            chan_cache: BTreeMap::new(),
        })
    }

    fn conversion(
        &mut self,
        time_s: f64,
        fid: i32,
        spw_id: i32,
    ) -> Option<PreparedFrequencyConversion> {
        let src_ref = self
            .spw_refs
            .get(&spw_id)
            .copied()
            .unwrap_or(FrequencyRef::LSRK);
        if matches!(
            src_ref,
            FrequencyRef::LSRK | FrequencyRef::REST | FrequencyRef::Undefined
        ) {
            return None;
        }
        let key = (time_s.to_bits(), fid, spw_id);
        if let Some(cached) = self.conv_cache.get(&key) {
            return *cached;
        }
        let conv = self.field_dirs.get(&fid).and_then(|dir| {
            let mut frame = MeasFrame::new()
                .with_epoch(MEpoch::from_mjd_seconds(time_s, self.time_ref))
                .with_position(self.obs_pos.clone());
            if let Some(m) = &self.measures {
                frame = frame.with_measures(Arc::clone(m));
            }
            let dir_j2000 = if dir.refer() == DirectionRef::J2000 {
                dir.clone()
            } else {
                dir.convert_to(DirectionRef::J2000, &frame).ok()?
            };
            frame = frame.with_direction(dir_j2000);
            PreparedFrequencyConversion::from_measure_references(
                src_ref,
                FrequencyRef::LSRK,
                &frame,
                &frame,
            )
            .ok()
        });
        self.conv_cache.insert(key, conv);
        conv
    }

    pub(super) fn lsrk_scalar(
        &mut self,
        time_s: f64,
        fid: i32,
        spw_id: i32,
        freq_hz: f64,
    ) -> Result<f64, MsTransformError> {
        Ok(match self.conversion(time_s, fid, spw_id) {
            Some(conv) => conv.convert_hz(freq_hz),
            None => freq_hz,
        })
    }

    pub(super) fn lsrk_channels<'a>(
        &mut self,
        time_s: f64,
        fid: i32,
        spw_id: i32,
        raw_freqs: &'a [f64],
    ) -> Result<Cow<'a, [f64]>, MsTransformError> {
        let Some(conv) = self.conversion(time_s, fid, spw_id) else {
            return Ok(Cow::Borrowed(raw_freqs));
        };
        let key = (time_s.to_bits(), fid, spw_id);
        let entry = self
            .chan_cache
            .entry(key)
            .or_insert_with(|| raw_freqs.iter().map(|&f| conv.convert_hz(f)).collect());
        Ok(Cow::Owned(entry.clone()))
    }
}
