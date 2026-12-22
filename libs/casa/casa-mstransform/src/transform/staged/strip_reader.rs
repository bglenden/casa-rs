// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reusable double-buffered strip reader for fast packed-array transforms.

use std::collections::BTreeMap;

use casa_tables::{Table, TableColumn, TileReadSession};
use num_complex::Complex32;

use super::fast_hanning::StripDims;
use super::*;

pub(super) const MIN_STRIP_ROWS: usize = 1_024;
pub(super) const MAX_STRIP_ROWS: usize = 16_384;
pub(super) const STRIP_TARGET_BYTES: usize = 32 * 1024 * 1024;

pub(super) type ChannelBinsMap = BTreeMap<i32, Vec<Vec<usize>>>;

pub(super) struct FastStripAccessors<'a> {
    pub(super) flag: TableColumn<'a>,
    pub(super) uvw: TableColumn<'a>,
    pub(super) weight: TableColumn<'a>,
    pub(super) sigma: TableColumn<'a>,
    pub(super) weight_spec: Option<TableColumn<'a>>,
    pub(super) sigma_spec: Option<TableColumn<'a>>,
    pub(super) vis: Vec<TableColumn<'a>>,
    pub(super) row_tile_hint: Option<usize>,
}

pub(super) enum VisInput {
    Complex(Vec<Complex32>),
    Float(Vec<f32>),
}

impl VisInput {
    pub(super) fn cells_mut(&mut self) -> SelectedArray2DCellsMut<'_> {
        match self {
            Self::Complex(buf) => SelectedArray2DCellsMut::RowChannelComplex32(buf),
            Self::Float(buf) => SelectedArray2DCellsMut::RowChannelFloat32(buf),
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Complex(buf) => buf.len(),
            Self::Float(buf) => buf.len(),
        }
    }
}

pub(super) struct StripInputBuffers {
    pub(super) flag_session: TileReadSession,
    pub(super) uvw_session: TileReadSession,
    pub(super) weight_session: TileReadSession,
    pub(super) sigma_session: TileReadSession,
    pub(super) weight_spec_session: TileReadSession,
    pub(super) sigma_spec_session: TileReadSession,
    pub(super) vis_sessions: Vec<TileReadSession>,
    pub(super) flag_in: Vec<bool>,
    pub(super) uvw_in: Vec<f64>,
    pub(super) weight_in: Vec<f32>,
    pub(super) sigma_in: Vec<f32>,
    pub(super) weight_spec_in: Vec<f32>,
    pub(super) sigma_spec_in: Vec<f32>,
    pub(super) row_flags_in: Vec<bool>,
    pub(super) vis_in: Vec<VisInput>,
    pub(super) has_weight_spec: bool,
    pub(super) has_sigma_spec: bool,
    logged_empty_weight_spec: bool,
    logged_empty_sigma_spec: bool,
}

impl StripInputBuffers {
    pub(super) fn new(vis_kinds: &[StreamedTiledShapeValueType]) -> Self {
        let vis_in = vis_kinds
            .iter()
            .map(|kind| match kind {
                StreamedTiledShapeValueType::Complex32 => VisInput::Complex(Vec::new()),
                StreamedTiledShapeValueType::Float32 => VisInput::Float(Vec::new()),
                _ => unreachable!("FastArrayPath validates vis value types"),
            })
            .collect();
        let vis_sessions = (0..vis_kinds.len())
            .map(|_| TileReadSession::new())
            .collect();
        Self {
            flag_session: TileReadSession::new(),
            uvw_session: TileReadSession::new(),
            weight_session: TileReadSession::new(),
            sigma_session: TileReadSession::new(),
            weight_spec_session: TileReadSession::new(),
            sigma_spec_session: TileReadSession::new(),
            vis_sessions,
            flag_in: Vec::new(),
            uvw_in: Vec::new(),
            weight_in: Vec::new(),
            sigma_in: Vec::new(),
            weight_spec_in: Vec::new(),
            sigma_spec_in: Vec::new(),
            row_flags_in: Vec::new(),
            vis_in,
            has_weight_spec: false,
            has_sigma_spec: false,
            logged_empty_weight_spec: false,
            logged_empty_sigma_spec: false,
        }
    }

    fn read_scalar_weight_pair(
        &mut self,
        accessors: &FastStripAccessors<'_>,
        strip: &[usize],
        corr: usize,
    ) -> bool {
        let n = strip.len();
        for (col, buf, session) in [
            (
                &accessors.weight,
                &mut self.weight_in,
                &mut self.weight_session,
            ),
            (
                &accessors.sigma,
                &mut self.sigma_in,
                &mut self.sigma_session,
            ),
        ] {
            let shape = match col.fill_array_cells_1d_typed_uncached_with_session(
                strip,
                SelectedArray1DCellsMut::Float32(buf),
                session,
            ) {
                Ok(shape) => shape,
                Err(err) => {
                    tracing::info!(
                        column = col.name(),
                        rows = n,
                        error = %err,
                        "mstransform strip_reader rejected: scalar weight read error"
                    );
                    return false;
                }
            };
            if shape.row_count != n || shape.axis0_count != corr || buf.len() != n * corr {
                tracing::info!(
                    column = col.name(),
                    rows = n,
                    corr,
                    axis0 = shape.axis0_count,
                    buf_len = buf.len(),
                    "mstransform strip_reader rejected: scalar weight shape mismatch"
                );
                return false;
            }
        }
        true
    }

    fn read_optional_spec_pair(
        &mut self,
        accessors: &FastStripAccessors<'_>,
        strip: &[usize],
        span_start: usize,
        span_len: usize,
        corr: usize,
    ) -> bool {
        let n = strip.len();
        self.has_weight_spec = false;
        self.has_sigma_spec = false;
        for (col, buf, session, present, logged_empty) in [
            (
                accessors.weight_spec.as_ref(),
                &mut self.weight_spec_in,
                &mut self.weight_spec_session,
                &mut self.has_weight_spec,
                &mut self.logged_empty_weight_spec,
            ),
            (
                accessors.sigma_spec.as_ref(),
                &mut self.sigma_spec_in,
                &mut self.sigma_spec_session,
                &mut self.has_sigma_spec,
                &mut self.logged_empty_sigma_spec,
            ),
        ] {
            let Some(col) = col else { continue };
            let shape = match col.fill_array_cells_2d_channel_range_typed_uncached_with_session(
                strip,
                span_start,
                span_len,
                SelectedArray2DCellsMut::RowChannelFloat32(buf),
                session,
            ) {
                Ok(Some(shape)) => shape,
                Ok(None) => {
                    if !*logged_empty {
                        *logged_empty = true;
                        tracing::info!(
                            column = col.name(),
                            rows = n,
                            span_start,
                            span_len,
                            "mstransform strip_reader: optional spectral weight column is empty/uninitialized; skipping read"
                        );
                    }
                    continue;
                }
                Err(err) => {
                    tracing::info!(
                        column = col.name(),
                        rows = n,
                        span_start,
                        span_len,
                        error = %err,
                        "mstransform strip_reader rejected: spectral weight read error"
                    );
                    return false;
                }
            };
            if shape.row_count != n
                || shape.axis0_count != corr
                || shape.channel_count != span_len
                || buf.len() != n * span_len * corr
            {
                tracing::info!(
                    column = col.name(),
                    rows = n,
                    corr,
                    axis0 = shape.axis0_count,
                    chan = shape.channel_count,
                    buf_len = buf.len(),
                    "mstransform strip_reader rejected: spectral weight shape mismatch"
                );
                return false;
            }
            *present = true;
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn read_and_validate(
        &mut self,
        table: &Table,
        accessors: &FastStripAccessors<'_>,
        strip: &[usize],
        span_start: usize,
        span_len: usize,
        corr_axes: Option<&[usize]>,
        need_row_flags: bool,
    ) -> Option<usize> {
        let n = strip.len();
        let flag_shape = match accessors
            .flag
            .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                strip,
                span_start,
                span_len,
                SelectedArray2DCellsMut::RowChannelBool(&mut self.flag_in),
                &mut self.flag_session,
            ) {
            Ok(Some(shape)) => shape,
            Ok(None) => {
                tracing::info!(
                    rows = n,
                    span_start,
                    span_len,
                    "mstransform strip_reader rejected: FLAG returned None"
                );
                return None;
            }
            Err(err) => {
                tracing::info!(
                    rows = n,
                    span_start,
                    span_len,
                    error = %err,
                    "mstransform strip_reader rejected: FLAG read error"
                );
                return None;
            }
        };
        let corr = flag_shape.axis0_count;
        if corr == 0
            || flag_shape.row_count != n
            || flag_shape.channel_count != span_len
            || self.flag_in.len() != n * span_len * corr
            || corr_axes.is_some_and(|axes| axes.is_empty() || axes.iter().any(|&c| c >= corr))
        {
            tracing::info!(
                rows = n,
                corr,
                span_len,
                flag_len = self.flag_in.len(),
                "mstransform strip_reader rejected: FLAG shape mismatch"
            );
            return None;
        }

        let uvw_shape = match accessors
            .uvw
            .fill_array_cells_1d_typed_uncached_with_session(
                strip,
                SelectedArray1DCellsMut::Float64(&mut self.uvw_in),
                &mut self.uvw_session,
            ) {
            Ok(shape) => shape,
            Err(err) => {
                tracing::info!(rows = n, error = %err, "mstransform strip_reader rejected: UVW read error");
                return None;
            }
        };
        if uvw_shape.row_count != n || uvw_shape.axis0_count != 3 || self.uvw_in.len() != n * 3 {
            tracing::info!(
                rows = n,
                axis0 = uvw_shape.axis0_count,
                uvw_len = self.uvw_in.len(),
                "mstransform strip_reader rejected: UVW shape mismatch"
            );
            return None;
        }

        if !self.read_scalar_weight_pair(accessors, strip, corr)
            || !self.read_optional_spec_pair(accessors, strip, span_start, span_len, corr)
        {
            return None;
        }

        if need_row_flags {
            let mut dests = [RequiredScalarColumnDestination::new(
                "FLAG_ROW",
                RequiredScalarColumnValuesMut::Bool(&mut self.row_flags_in),
            )];
            if let Err(err) = table.required_scalar_columns_for_rows_into(strip, &mut dests) {
                tracing::info!(
                    rows = n,
                    error = %err,
                    "mstransform strip_reader rejected: FLAG_ROW read error"
                );
                return None;
            }
            if self.row_flags_in.len() != n {
                tracing::info!(
                    rows = n,
                    flag_row_len = self.row_flags_in.len(),
                    "mstransform strip_reader rejected: FLAG_ROW length mismatch"
                );
                return None;
            }
        }

        for ((vis, session), col) in self
            .vis_in
            .iter_mut()
            .zip(&mut self.vis_sessions)
            .zip(&accessors.vis)
        {
            let shape = match col.fill_array_cells_2d_channel_range_typed_uncached_with_session(
                strip,
                span_start,
                span_len,
                vis.cells_mut(),
                session,
            ) {
                Ok(Some(shape)) => shape,
                Ok(None) => {
                    tracing::info!(
                        column = col.name(),
                        rows = n,
                        span_start,
                        span_len,
                        "mstransform strip_reader rejected: visibility column returned None"
                    );
                    return None;
                }
                Err(err) => {
                    tracing::info!(
                        column = col.name(),
                        rows = n,
                        span_start,
                        span_len,
                        error = %err,
                        "mstransform strip_reader rejected: visibility column read error"
                    );
                    return None;
                }
            };
            if shape.row_count != n
                || shape.axis0_count != corr
                || shape.channel_count != span_len
                || vis.len() != n * span_len * corr
            {
                tracing::info!(
                    column = col.name(),
                    rows = n,
                    corr,
                    axis0 = shape.axis0_count,
                    chan = shape.channel_count,
                    "mstransform strip_reader rejected: visibility shape mismatch"
                );
                return None;
            }
        }

        Some(corr)
    }
}

pub(super) struct StripShape {
    pub(super) dims: StripDims,
    pub(super) single_channel: bool,
    pub(super) contiguous_unit: bool,
}

pub(super) struct StripPlan<'a> {
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) spw_id: i32,
    pub(super) bins: &'a [Vec<usize>],
    pub(super) span_start: usize,
    pub(super) span_len: usize,
    pub(super) single_channel: bool,
    pub(super) contiguous_unit: bool,
    pub(super) raw_axes: Option<&'a [usize]>,
}

pub(super) fn strip_row_limit(
    span_len: usize,
    last_corr: Option<usize>,
    read_weight_spec: bool,
    read_sigma_spec: bool,
    vis_bytes_per_sample: usize,
    row_tile_hint: Option<usize>,
) -> usize {
    let bytes_per_sample = 1
        + 4 * (usize::from(read_weight_spec) + usize::from(read_sigma_spec))
        + vis_bytes_per_sample;
    let row_bytes = span_len
        .saturating_mul(last_corr.unwrap_or(4).max(1))
        .saturating_mul(bytes_per_sample)
        .max(1);
    let raw = (STRIP_TARGET_BYTES / row_bytes).clamp(MIN_STRIP_ROWS, MAX_STRIP_ROWS);
    if let Some(tile) = row_tile_hint.filter(|&t| t <= raw) {
        let aligned = (raw / tile) * tile;
        if aligned >= MIN_STRIP_ROWS {
            return aligned;
        }
    }
    raw
}

#[allow(clippy::too_many_arguments)]
pub(super) fn plan_next_strip<'a>(
    offset: usize,
    descriptions: &[i32],
    ddid_to_spw: &BTreeMap<i32, i32>,
    channel_bins: &'a ChannelBinsMap,
    correlations: Option<&'a CorrelationSelection>,
    single_channel_only: bool,
    strip_limit_fn: impl FnOnce(usize) -> usize,
) -> Option<StripPlan<'a>> {
    if offset >= descriptions.len() {
        return None;
    }
    let ddid = descriptions[offset];
    let &spw_id = ddid_to_spw.get(&ddid)?;
    let bins = channel_bins.get(&spw_id)?;
    if bins.is_empty() || bins.iter().any(Vec::is_empty) {
        return None;
    }
    let single_channel = bins_are_single_channel(bins);
    if single_channel_only && !single_channel {
        return None;
    }
    let span_start = bins.iter().flatten().copied().min()?;
    let span_end_inc = bins.iter().flatten().copied().max()?;
    let span_len = span_end_inc - span_start + 1;
    let strip_limit = strip_limit_fn(span_len);
    let max_end = (offset + strip_limit).min(descriptions.len());
    let mut end = offset + 1;
    while end < max_end && descriptions[end] == ddid {
        end += 1;
    }
    let contiguous_unit = single_channel
        && span_len == bins.len()
        && bins
            .iter()
            .enumerate()
            .all(|(i, bin)| bin[0] == span_start + i);
    let raw_axes = correlations.and_then(|sel| sel.axes(ddid));
    Some(StripPlan {
        start: offset,
        end,
        spw_id,
        bins,
        span_start,
        span_len,
        single_channel,
        contiguous_unit,
        raw_axes,
    })
}
