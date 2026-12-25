// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stateful multi-plot overlay sessions, payload merging, and document composition.
//!
//! [`PlotOverlaySession`] tracks ordered `plotindex` entries in an isolated,
//! caller-owned container with atomic commit semantics so failed additions never
//! corrupt existing plots. [`compose_overlay_document`] merges built single-panel
//! [`PlotDocument`] layers onto shared axes (or across grid cells), enforcing
//! axis compatibility and unique per-slot layer identities.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Write};
use std::path::Path;

use super::{
    PlotAxisScale, PlotBinaryArray, PlotDocument, PlotDocumentAnnotation, PlotDocumentAxis,
    PlotDocumentLayer, PlotDocumentPanel, PlotLayerData, PlotLayout,
};

/// Alignment boundary in bytes used when concatenating binary plot payloads.
const PAYLOAD_ALIGNMENT_BYTES: u64 = 8;

/// Failure while validating, updating, or composing a multi-plot overlay.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlotOverlayError {
    /// Negative `plotindex` value.
    #[error("a negative plotindex is not valid.")]
    NegativePlotIndex,
    /// Nonzero `plotindex` requested alongside `clearplots=True`.
    #[error("a nonzero plotindex is not valid when clearing plots.")]
    NonzeroIndexWithClear,
    /// Overlay composition requires at least one plot slot.
    #[error("cannot compose an empty PlotMS overlay")]
    EmptyOverlay,
    /// Target `[rowindex, colindex]` falls outside `[gridrows, gridcols]`.
    #[error("row/col index out of range")]
    CellOutOfRange,
    /// An overlay slot carried multiple panels where a single panel was expected.
    #[error(
        "multi-plot overlay slots must carry a single panel (got {panels} panels in plotindex {plot_index})"
    )]
    MultiPanelSlot {
        /// Zero-based `plotindex` of the slot.
        plot_index: usize,
        /// Number of panels found in the slot document.
        panels: usize,
    },
    /// Two plots targeting the same grid cell cannot share an axis.
    #[error("plotindex {plot_index} cannot share {axis} axis in cell ({row}, {col}): {reason}")]
    IncompatibleSharedAxis {
        /// Zero-based `plotindex` of the conflicting slot.
        plot_index: usize,
        /// Axis role (`"x"`, `"y"`, `"y-secondary"`, or `"atmosphere"`).
        axis: String,
        /// Zero-based target grid row.
        row: u32,
        /// Zero-based target grid column.
        col: u32,
        /// Explanation of the mismatch.
        reason: String,
    },
    /// Binary payload rebasing or validation failed.
    #[error("overlay payload error: {0}")]
    Payload(String),
}

/// Resolved zero-based slot index for a stateful PlotMS update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedPlotIndex {
    /// Effective zero-based slot index.
    pub index: usize,
    /// True when `plotindex` exceeded the active slot count and was clamped to `len`.
    pub clamped: bool,
}

/// Uncommitted overlay session update that can be discarded if execution fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedOverlayUpdate<T> {
    /// Effective zero-based slot index written by this update.
    pub target_index: usize,
    /// Whether `plotindex` exceeded the active slot count and was clamped.
    pub clamped: bool,
    /// Candidate complete slot list in `plotindex` order.
    pub slots: Vec<T>,
}

/// Isolated stateful PlotMS session holding ordered `plotindex` slots.
///
/// Each instance owns its own slot table with no process-global state. Callers
/// stage updates with [`Self::stage`] (or [`Self::try_update`]) and commit only
/// after validation and data extraction succeed, ensuring failed additions
/// leave prior plots intact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlotOverlaySession<T> {
    slots: Vec<T>,
}

impl<T> Default for PlotOverlaySession<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> PlotOverlaySession<T> {
    /// Create an empty, isolated PlotMS overlay session.
    #[must_use]
    pub const fn new() -> Self {
        Self { slots: Vec::new() }
    }

    /// Number of currently active plot slots.
    #[must_use]
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// Whether the session currently holds no plot slots.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Remove all active plot slots from this session.
    pub fn clear(&mut self) {
        self.slots.clear();
    }

    /// Ordered active plot slots indexed by `plotindex`.
    #[must_use]
    pub fn slots(&self) -> &[T] {
        &self.slots
    }

    /// Retrieve the slot at `plotindex`, if present.
    #[must_use]
    pub fn get(&self, plotindex: usize) -> Option<&T> {
        self.slots.get(plotindex)
    }

    /// Validate and resolve `(clearplots, plotindex)` against the current slot count.
    ///
    /// Matches CASA `task_plotms.py`:
    /// - negative `plotindex` is rejected,
    /// - nonzero `plotindex` with `clearplots=true` is rejected,
    /// - `plotindex > len` with `clearplots=false` is clamped to `len` with `clamped=true`.
    ///
    /// # Errors
    ///
    /// Returns [`PlotOverlayError::NegativePlotIndex`] or
    /// [`PlotOverlayError::NonzeroIndexWithClear`] for invalid combinations.
    pub fn resolve_plot_index(
        &self,
        clearplots: bool,
        plotindex: i64,
    ) -> Result<ResolvedPlotIndex, PlotOverlayError> {
        if plotindex < 0 {
            return Err(PlotOverlayError::NegativePlotIndex);
        }
        let requested = usize::try_from(plotindex).unwrap_or(usize::MAX);
        if clearplots {
            if requested > 0 {
                return Err(PlotOverlayError::NonzeroIndexWithClear);
            }
            return Ok(ResolvedPlotIndex {
                index: 0,
                clamped: false,
            });
        }
        if requested > self.slots.len() {
            Ok(ResolvedPlotIndex {
                index: self.slots.len(),
                clamped: true,
            })
        } else {
            Ok(ResolvedPlotIndex {
                index: requested,
                clamped: false,
            })
        }
    }

    /// Stage a candidate slot update without mutating this session.
    ///
    /// # Errors
    ///
    /// Returns [`PlotOverlayError`] if `(clearplots, plotindex)` is invalid.
    pub fn stage(
        &self,
        clearplots: bool,
        plotindex: i64,
        slot: T,
    ) -> Result<StagedOverlayUpdate<T>, PlotOverlayError>
    where
        T: Clone,
    {
        let resolved = self.resolve_plot_index(clearplots, plotindex)?;
        let mut slots = if clearplots {
            Vec::with_capacity(1)
        } else {
            self.slots.clone()
        };
        if resolved.index < slots.len() {
            slots[resolved.index] = slot;
        } else {
            slots.push(slot);
        }
        Ok(StagedOverlayUpdate {
            target_index: resolved.index,
            clamped: resolved.clamped,
            slots,
        })
    }

    /// Commit a previously staged update into this session.
    pub fn commit(&mut self, staged: StagedOverlayUpdate<T>) {
        self.slots = staged.slots;
    }

    /// Execute a fallible build-and-compose operation transactionally.
    ///
    /// The closure receives the resolved target `plotindex`, whether clamping
    /// occurred, and the retained prior slots (`&[]` when `clearplots=true`).
    /// If the closure returns `Err`, this session is left completely unchanged.
    ///
    /// # Errors
    ///
    /// Propagates validation or caller build errors without mutating `self`.
    pub fn try_update<R, E>(
        &mut self,
        clearplots: bool,
        plotindex: i64,
        build: impl FnOnce(ResolvedPlotIndex, &[T]) -> Result<(T, R), E>,
    ) -> Result<R, E>
    where
        T: Clone,
        E: From<PlotOverlayError>,
    {
        let resolved = self.resolve_plot_index(clearplots, plotindex)?;
        let prior = if clearplots { &[][..] } else { &self.slots };
        let (slot, output) = build(resolved, prior)?;
        let staged = self.stage(clearplots, resolved.index as i64, slot)?;
        self.commit(staged);
        Ok(output)
    }
}

/// Explicit axis bounds requested for one overlay slot (`plotrange`).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct OverlayAxisRange {
    /// Explicit `[xmin, xmax]` override when nonzero.
    pub x: Option<(f64, f64)>,
    /// Explicit `[ymin, ymax]` override when nonzero.
    pub y: Option<(f64, f64)>,
}

/// One built PlotMS slot ready for overlay composition.
#[derive(Debug, Clone)]
pub struct OverlayDocumentSlot<'a> {
    /// Zero-based `plotindex` of this slot.
    pub plot_index: usize,
    /// Zero-based `[rowindex, colindex]` target cell within the figure grid.
    pub cell: [u32; 2],
    /// Single-panel [`PlotDocument`] built for this slot.
    pub document: &'a PlotDocument,
    /// Explicit `plotrange` overrides from this slot's call.
    pub fixed_range: OverlayAxisRange,
    /// Whether the caller supplied a nonempty explicit `title` on this slot.
    pub explicit_title: bool,
    /// Whether the caller supplied a nonempty explicit `xlabel` on this slot.
    pub explicit_xlabel: bool,
    /// Whether the caller supplied a nonempty explicit `ylabel` on this slot.
    pub explicit_ylabel: bool,
}

/// Add `byte_offset` to every binary array descriptor in `document`.
///
/// # Errors
///
/// Returns [`PlotOverlayError::Payload`] if any offset overflows `u64`.
pub fn rebase_binary_arrays(
    document: &mut PlotDocument,
    byte_offset: u64,
) -> Result<(), PlotOverlayError> {
    if byte_offset == 0 {
        return Ok(());
    }
    for layer in document.layers.iter_mut().chain(
        document
            .panels
            .iter_mut()
            .flat_map(|panel| &mut panel.layers),
    ) {
        rebase_layer_data(layer, byte_offset)?;
    }
    Ok(())
}

fn rebase_layer_data(
    layer: &mut PlotDocumentLayer,
    byte_offset: u64,
) -> Result<(), PlotOverlayError> {
    let Some(data) = &mut layer.data else {
        return Ok(());
    };
    let shift = |array: &mut PlotBinaryArray| -> Result<(), PlotOverlayError> {
        array.offset_bytes = array
            .offset_bytes
            .checked_add(byte_offset)
            .ok_or_else(|| PlotOverlayError::Payload("binary array offset overflow".into()))?;
        Ok(())
    };
    match data {
        PlotLayerData::Points { x, y } => {
            shift(x)?;
            shift(y)?;
        }
        PlotLayerData::Image { pixels, .. } => {
            shift(pixels)?;
        }
        PlotLayerData::Circles { x, y, radii, .. } => {
            shift(x)?;
            shift(y)?;
            shift(radii)?;
        }
    }
    Ok(())
}

/// Append `source` bytes onto `destination`, aligned to an 8-byte boundary.
///
/// Returns `(byte_offset, total_bytes)` where `byte_offset` is the starting
/// offset of `source`'s bytes within `destination` (for [`rebase_binary_arrays`])
/// and `total_bytes` is the final length of `destination`.
///
/// # Errors
///
/// Propagates underlying filesystem I/O errors.
pub fn append_payload_file(destination: &Path, source: &Path) -> io::Result<(u64, u64)> {
    let dest_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(destination)?;
    let initial_len = dest_file.metadata()?.len();
    let pad = (PAYLOAD_ALIGNMENT_BYTES - (initial_len % PAYLOAD_ALIGNMENT_BYTES))
        % PAYLOAD_ALIGNMENT_BYTES;
    let byte_offset = initial_len
        .checked_add(pad)
        .ok_or_else(|| io::Error::other("payload file length overflow"))?;
    let mut writer = BufWriter::new(dest_file);
    if pad > 0 {
        writer.write_all(&[0u8; PAYLOAD_ALIGNMENT_BYTES as usize][..pad as usize])?;
    }
    let mut reader = BufReader::new(File::open(source)?);
    let copied = io::copy(&mut reader, &mut writer)?;
    writer.flush()?;
    let total_bytes = byte_offset
        .checked_add(copied)
        .ok_or_else(|| io::Error::other("payload file length overflow"))?;
    Ok((byte_offset, total_bytes))
}

/// Tag a layer identifier with its owning `plotindex` for multi-slot documents.
#[must_use]
pub fn tag_overlay_layer_id(plot_index: usize, layer_id: &str) -> String {
    format!("p{plot_index}:{layer_id}")
}

/// Parse an overlay layer identifier created by [`tag_overlay_layer_id`].
///
/// Returns `(plot_index, original_layer_id)` when tagged, or `None` for
/// single-slot untagged identifiers.
#[must_use]
pub fn parse_overlay_layer_id(layer_id: &str) -> Option<(usize, &str)> {
    let rest = layer_id.strip_prefix('p')?;
    let (prefix, suffix) = rest.split_once(':')?;
    let plot_index = prefix.parse::<usize>().ok()?;
    Some((plot_index, suffix))
}

/// Compose one or more built PlotMS slots onto a unified [`PlotDocument`].
///
/// Slots targeting the same `[rowindex, colindex]` cell are overlaid onto shared
/// X and Y axes in ascending `plotindex` order, with union bounds across
/// non-empty layers (unless overridden by explicit `plotrange`) and unique
/// `p{plotindex}:` layer IDs. Slots targeting different cells in a multi-cell
/// grid produce one [`PlotDocumentPanel`] per occupied cell with `grid_cell` set.
///
/// # Errors
///
/// Returns [`PlotOverlayError`] if `slots` is empty, a cell is out of bounds,
/// a slot carries multiple panels, or overlaid slots have incompatible axes.
pub fn compose_overlay_document(
    slots: &[OverlayDocumentSlot<'_>],
    grid: [u32; 2],
) -> Result<PlotDocument, PlotOverlayError> {
    if slots.is_empty() {
        return Err(PlotOverlayError::EmptyOverlay);
    }
    let rows = grid[0].max(1);
    let columns = grid[1].max(1);
    for slot in slots {
        if slot.cell[0] >= rows || slot.cell[1] >= columns {
            return Err(PlotOverlayError::CellOutOfRange);
        }
        if !slot.document.panels.is_empty() && slot.document.panels.len() != 1 {
            return Err(PlotOverlayError::MultiPanelSlot {
                plot_index: slot.plot_index,
                panels: slot.document.panels.len(),
            });
        }
    }

    if slots.len() == 1 {
        let mut document = slots[0].document.clone();
        if rows > 1 || columns > 1 {
            document.layout = Some(PlotLayout {
                rows,
                columns,
                first_panel: Some(slots[0].cell),
                aspect: document.layout.as_ref().and_then(|layout| layout.aspect),
                margins: document.layout.as_ref().and_then(|layout| layout.margins),
                font_size: document
                    .layout
                    .as_ref()
                    .and_then(|layout| layout.font_size.clone()),
            });
        }
        return Ok(document);
    }

    let mut ordered: Vec<&OverlayDocumentSlot<'_>> = slots.iter().collect();
    ordered.sort_by_key(|slot| slot.plot_index);

    let mut cells: BTreeMap<(u32, u32), Vec<&OverlayDocumentSlot<'_>>> = BTreeMap::new();
    for slot in &ordered {
        cells
            .entry((slot.cell[0], slot.cell[1]))
            .or_default()
            .push(*slot);
    }

    let header_lines = merge_header_lines(&ordered);
    let show_legend = ordered.iter().any(|slot| slot.document.show_legend);
    let document_id = ordered[0].document.id.clone();

    if rows == 1 && columns == 1 {
        let cell_slots = cells
            .get(&(0, 0))
            .expect("single-cell grid contains cell (0, 0)");
        let merged = compose_cell((0, 0), cell_slots)?;
        return Ok(PlotDocument {
            id: document_id,
            title: merged.title,
            subtitle: String::new(),
            header_lines,
            axes: merged.axes,
            layers: merged.layers,
            annotations: merged.annotations,
            panels: Vec::new(),
            show_legend,
            layout: None,
        });
    }

    let mut panels = Vec::with_capacity(cells.len());
    let mut first_panel = None;
    for ((row, col), cell_slots) in cells {
        if first_panel.is_none() {
            first_panel = Some([row, col]);
        }
        let merged = compose_cell((row, col), &cell_slots)?;
        panels.push(PlotDocumentPanel {
            id: format!("cell-{row}-{col}"),
            title: merged.title,
            title_font_size: None,
            grid_cell: Some([row, col]),
            axes: merged.axes,
            layers: merged.layers,
            annotations: merged.annotations,
            aspect: merged.aspect,
            frame_visible: merged.frame_visible,
        });
    }

    Ok(PlotDocument {
        id: document_id,
        title: String::new(),
        subtitle: String::new(),
        header_lines,
        axes: Vec::new(),
        layers: Vec::new(),
        annotations: Vec::new(),
        panels,
        show_legend,
        layout: Some(PlotLayout {
            rows,
            columns,
            first_panel,
            aspect: None,
            margins: None,
            font_size: None,
        }),
    })
}

struct ComposedCell {
    title: String,
    axes: Vec<PlotDocumentAxis>,
    layers: Vec<PlotDocumentLayer>,
    annotations: Vec<PlotDocumentAnnotation>,
    aspect: Option<super::PlotAspect>,
    frame_visible: Option<bool>,
}

struct SlotPanelView<'a> {
    title: &'a str,
    axes: &'a [PlotDocumentAxis],
    layers: &'a [PlotDocumentLayer],
    annotations: &'a [PlotDocumentAnnotation],
    aspect: Option<super::PlotAspect>,
    frame_visible: Option<bool>,
}

fn slot_panel_view<'a>(document: &'a PlotDocument) -> SlotPanelView<'a> {
    if let Some(panel) = document.panels.first() {
        SlotPanelView {
            title: if panel.title.is_empty() {
                &document.title
            } else {
                &panel.title
            },
            axes: &panel.axes,
            layers: &panel.layers,
            annotations: &panel.annotations,
            aspect: panel.aspect,
            frame_visible: panel.frame_visible,
        }
    } else {
        SlotPanelView {
            title: &document.title,
            axes: &document.axes,
            layers: &document.layers,
            annotations: &document.annotations,
            aspect: document.layout.as_ref().and_then(|layout| layout.aspect),
            frame_visible: None,
        }
    }
}

fn compose_cell(
    cell: (u32, u32),
    cell_slots: &[&OverlayDocumentSlot<'_>],
) -> Result<ComposedCell, PlotOverlayError> {
    let views: Vec<(&OverlayDocumentSlot<'_>, SlotPanelView<'_>)> = cell_slots
        .iter()
        .map(|&slot| (slot, slot_panel_view(slot.document)))
        .collect();

    let mut axes = Vec::new();
    let x_axis = merge_x_axis(cell, &views)?;
    if let Some(axis) = x_axis {
        axes.push(axis);
    }

    let mut y_axis_remaps: Vec<BTreeMap<String, String>> = vec![BTreeMap::new(); views.len()];
    for role in [YAxisRole::Left, YAxisRole::Right, YAxisRole::Atmosphere] {
        if let Some(axis) = merge_y_axis_role(cell, role, &views, &mut y_axis_remaps)? {
            axes.push(axis);
        }
    }

    let mut layers = Vec::new();
    let mut annotations = Vec::new();
    for ((slot, view), remap) in views.iter().zip(&y_axis_remaps) {
        for layer in view.layers {
            let mut merged_layer = layer.clone();
            merged_layer.id = tag_overlay_layer_id(slot.plot_index, &layer.id);
            if !axes.is_empty() {
                merged_layer.x_axis_id = "x".to_string();
            }
            if let Some(mapped) = remap.get(&layer.y_axis_id) {
                merged_layer.y_axis_id = mapped.clone();
            }
            layers.push(merged_layer);
        }
        for annotation in view.annotations {
            let mut merged_annotation = annotation.clone();
            merged_annotation.id = tag_overlay_layer_id(slot.plot_index, &annotation.id);
            annotations.push(merged_annotation);
        }
    }

    let title = views
        .iter()
        .rev()
        .find(|(slot, view)| slot.explicit_title && !view.title.is_empty())
        .or_else(|| views.iter().find(|(_, view)| !view.title.is_empty()))
        .map_or_else(String::new, |(_, view)| view.title.to_string());
    let aspect = views.iter().find_map(|(_, view)| view.aspect);
    let frame_visible = views.iter().find_map(|(_, view)| view.frame_visible);

    Ok(ComposedCell {
        title,
        axes,
        layers,
        annotations,
        aspect,
        frame_visible,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum YAxisRole {
    Left,
    Right,
    Atmosphere,
}

impl YAxisRole {
    const fn id(self) -> &'static str {
        match self {
            Self::Left => "y",
            Self::Right => "y-secondary",
            Self::Atmosphere => "atmosphere",
        }
    }

    const fn draws_on_trailing_edge(self) -> bool {
        matches!(self, Self::Right | Self::Atmosphere)
    }

    fn classify(axis: &PlotDocumentAxis) -> Self {
        if axis.id == "atmosphere" {
            Self::Atmosphere
        } else if axis.draws_on_trailing_edge || axis.id == "y-secondary" {
            Self::Right
        } else {
            Self::Left
        }
    }
}

fn slot_x_axis<'a>(view: &SlotPanelView<'a>) -> Option<&'a PlotDocumentAxis> {
    view.axes
        .iter()
        .find(|axis| axis.id == "x")
        .or_else(|| view.axes.first())
}

fn axis_has_samples(view: &SlotPanelView<'_>, axis_id: &str, is_x: bool) -> bool {
    view.layers.iter().any(|layer| {
        let matches = if is_x {
            layer.x_axis_id == axis_id
        } else {
            layer.y_axis_id == axis_id
        };
        matches && layer.source_sample_count > 0
    })
}

fn merge_x_axis(
    (row, col): (u32, u32),
    views: &[(&OverlayDocumentSlot<'_>, SlotPanelView<'_>)],
) -> Result<Option<PlotDocumentAxis>, PlotOverlayError> {
    let mut base: Option<(&OverlayDocumentSlot<'_>, &PlotDocumentAxis)> = None;
    let mut merged_scale: Option<PlotAxisScale> = None;
    let mut bounds: Option<(f64, f64)> = None;
    let mut fallback_bounds: Option<(f64, f64)> = None;
    let mut fixed_x: Option<(f64, f64)> = None;
    let mut explicit_label: Option<String> = None;

    for (slot, view) in views {
        let Some(axis) = slot_x_axis(view) else {
            continue;
        };
        if let Some((first_slot, first_axis)) = base {
            let scale = check_shared_axis_compatibility(
                (row, col),
                "x",
                slot.plot_index,
                merged_scale.unwrap_or(first_axis.scale),
                first_axis,
                first_slot.explicit_xlabel,
                axis,
                slot.explicit_xlabel,
            )?;
            merged_scale = Some(scale);
        } else {
            base = Some((*slot, axis));
            merged_scale = Some(axis.scale);
        }
        if fallback_bounds.is_none() && axis.lower.is_finite() && axis.upper.is_finite() {
            fallback_bounds = Some((axis.lower, axis.upper));
        }
        if axis_has_samples(view, &axis.id, true)
            && axis.lower.is_finite()
            && axis.upper.is_finite()
        {
            bounds = Some(match bounds {
                Some((low, high)) => (low.min(axis.lower), high.max(axis.upper)),
                None => (axis.lower, axis.upper),
            });
        }
        if let Some(range) = slot.fixed_range.x {
            fixed_x = Some(range);
        }
        if slot.explicit_xlabel && !axis.label.is_empty() {
            explicit_label = Some(axis.label.clone());
        }
    }

    let Some((_, first_axis)) = base else {
        return Ok(None);
    };
    let (lower, upper) = fixed_x.or(bounds).or(fallback_bounds).unwrap_or((0.0, 1.0));
    Ok(Some(PlotDocumentAxis {
        id: "x".to_string(),
        label: explicit_label.unwrap_or_else(|| first_axis.label.clone()),
        unit: first_axis.unit.clone(),
        lower,
        upper,
        scale: merged_scale.unwrap_or(first_axis.scale),
        lane_labels: first_axis.lane_labels.clone(),
        draws_on_trailing_edge: false,
    }))
}

fn merge_y_axis_role(
    (row, col): (u32, u32),
    role: YAxisRole,
    views: &[(&OverlayDocumentSlot<'_>, SlotPanelView<'_>)],
    remaps: &mut [BTreeMap<String, String>],
) -> Result<Option<PlotDocumentAxis>, PlotOverlayError> {
    let mut base: Option<(&OverlayDocumentSlot<'_>, &PlotDocumentAxis)> = None;
    let mut merged_scale: Option<PlotAxisScale> = None;
    let mut bounds: Option<(f64, f64)> = None;
    let mut fallback_bounds: Option<(f64, f64)> = None;
    let mut fixed_y: Option<(f64, f64)> = None;
    let mut explicit_label: Option<String> = None;
    let mut auto_labels: Vec<String> = Vec::new();

    for (slot_idx, (slot, view)) in views.iter().enumerate() {
        for axis in view.axes.iter().skip(1) {
            if YAxisRole::classify(axis) != role {
                continue;
            }
            remaps[slot_idx].insert(axis.id.clone(), role.id().to_string());
            if let Some((first_slot, first_axis)) = base {
                let scale = check_shared_axis_compatibility(
                    (row, col),
                    role.id(),
                    slot.plot_index,
                    merged_scale.unwrap_or(first_axis.scale),
                    first_axis,
                    first_slot.explicit_ylabel,
                    axis,
                    slot.explicit_ylabel,
                )?;
                merged_scale = Some(scale);
            } else {
                base = Some((*slot, axis));
                merged_scale = Some(axis.scale);
            }
            if fallback_bounds.is_none() && axis.lower.is_finite() && axis.upper.is_finite() {
                fallback_bounds = Some((axis.lower, axis.upper));
            }
            if axis_has_samples(view, &axis.id, false)
                && axis.lower.is_finite()
                && axis.upper.is_finite()
            {
                bounds = Some(match bounds {
                    Some((low, high)) => (low.min(axis.lower), high.max(axis.upper)),
                    None => (axis.lower, axis.upper),
                });
            }
            if role != YAxisRole::Atmosphere
                && let Some(range) = slot.fixed_range.y
            {
                fixed_y = Some(range);
            }
            if slot.explicit_ylabel && !axis.label.is_empty() {
                explicit_label = Some(axis.label.clone());
            } else if !axis.label.is_empty() && !auto_labels.contains(&axis.label) {
                auto_labels.push(axis.label.clone());
            }
        }
    }

    let Some((_, first_axis)) = base else {
        return Ok(None);
    };
    let (lower, upper) = fixed_y.or(bounds).or(fallback_bounds).unwrap_or((0.0, 1.0));
    let label = explicit_label.unwrap_or_else(|| {
        if auto_labels.is_empty() {
            first_axis.label.clone()
        } else {
            auto_labels.join(", ")
        }
    });
    Ok(Some(PlotDocumentAxis {
        id: role.id().to_string(),
        label,
        unit: first_axis.unit.clone(),
        lower,
        upper,
        scale: merged_scale.unwrap_or(first_axis.scale),
        lane_labels: first_axis.lane_labels.clone(),
        draws_on_trailing_edge: role.draws_on_trailing_edge(),
    }))
}

#[allow(clippy::too_many_arguments)]
fn check_shared_axis_compatibility(
    (row, col): (u32, u32),
    axis_role: &str,
    plot_index: usize,
    base_scale: PlotAxisScale,
    base_axis: &PlotDocumentAxis,
    base_explicit_label: bool,
    incoming_axis: &PlotDocumentAxis,
    incoming_explicit_label: bool,
) -> Result<PlotAxisScale, PlotOverlayError> {
    let incompatible = |reason: String| PlotOverlayError::IncompatibleSharedAxis {
        plot_index,
        axis: axis_role.to_string(),
        row,
        col,
        reason,
    };
    let merged_scale = match (base_scale, incoming_axis.scale) {
        (PlotAxisScale::Linear, PlotAxisScale::Linear) => PlotAxisScale::Linear,
        (PlotAxisScale::Log, PlotAxisScale::Log) => PlotAxisScale::Log,
        (
            PlotAxisScale::MjdSecondsClock {
                reference_mjd_seconds: left,
            },
            PlotAxisScale::MjdSecondsClock {
                reference_mjd_seconds: right,
            },
        ) => PlotAxisScale::MjdSecondsClock {
            reference_mjd_seconds: left.min(right),
        },
        _ => {
            return Err(incompatible(format!(
                "incompatible axis scales ({:?} vs {:?})",
                base_scale, incoming_axis.scale
            )));
        }
    };
    let base_unit = base_axis.unit.trim();
    let incoming_unit = incoming_axis.unit.trim();
    if !base_unit.is_empty()
        && !incoming_unit.is_empty()
        && !base_unit.eq_ignore_ascii_case(incoming_unit)
    {
        return Err(incompatible(format!(
            "incompatible axis units ({base_unit:?} vs {incoming_unit:?})"
        )));
    }
    if !base_explicit_label
        && !incoming_explicit_label
        && base_unit.is_empty() != incoming_unit.is_empty()
    {
        return Err(incompatible(format!(
            "incompatible axes ({:?} vs {:?})",
            base_axis.label, incoming_axis.label
        )));
    }
    Ok(merged_scale)
}

fn merge_header_lines(ordered: &[&OverlayDocumentSlot<'_>]) -> Vec<String> {
    let mut lines = Vec::new();
    for slot in ordered {
        for line in &slot.document.header_lines {
            if !lines.contains(line) {
                lines.push(line.clone());
            }
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::document::{PlotArrayDtype, PlotLayerKind, PlotLayerStyle, PlotPayloadStrategy};

    fn scatter_doc(
        id: &str,
        title: &str,
        x_axis: PlotDocumentAxis,
        y_axis: PlotDocumentAxis,
        points: &[(f64, f64)],
        color: &str,
    ) -> PlotDocument {
        let (x_values, y_values): (Vec<f64>, Vec<f64>) = points.iter().copied().unzip();
        PlotDocument {
            id: "plotms-visibility".into(),
            title: title.into(),
            subtitle: String::new(),
            header_lines: Vec::new(),
            axes: vec![x_axis, y_axis],
            layers: vec![PlotDocumentLayer {
                id: id.into(),
                title: title.into(),
                kind: PlotLayerKind::Scatter,
                x_axis_id: "x".into(),
                y_axis_id: "y".into(),
                x_values,
                y_values,
                point_labels: Vec::new(),
                point_symbol_sizes: Vec::new(),
                interval_x_start: Vec::new(),
                interval_x_end: Vec::new(),
                interval_y: Vec::new(),
                interval_height: Vec::new(),
                interval_labels: Vec::new(),
                provenance: Vec::new(),
                color_group: "all".into(),
                symbol_size: 2.0,
                line_width: 1.0,
                opacity: 1.0,
                source_sample_count: points.len() as u64,
                payload_strategy: PlotPayloadStrategy::PointCloud,
                provenance_summary: "test".into(),
                data: None,
                style: Some(PlotLayerStyle {
                    color: Some(color.into()),
                    marker: Some("o".into()),
                    line_style: None,
                }),
            }],
            annotations: Vec::new(),
            panels: Vec::new(),
            show_legend: false,
            layout: None,
        }
    }

    fn linear_axis(id: &str, label: &str, unit: &str, lower: f64, upper: f64) -> PlotDocumentAxis {
        PlotDocumentAxis {
            id: id.into(),
            label: label.into(),
            unit: unit.into(),
            lower,
            upper,
            scale: PlotAxisScale::Linear,
            lane_labels: Vec::new(),
            draws_on_trailing_edge: false,
        }
    }

    #[test]
    fn overlay_session_supports_staging_commit_reset_isolation_and_rollback() {
        let mut session_a = PlotOverlaySession::<String>::new();
        let mut session_b = PlotOverlaySession::<String>::new();

        assert_eq!(
            session_a.resolve_plot_index(false, -1),
            Err(PlotOverlayError::NegativePlotIndex)
        );
        assert_eq!(
            session_a.resolve_plot_index(true, 1),
            Err(PlotOverlayError::NonzeroIndexWithClear)
        );

        let s0 = session_a.stage(true, 0, "12m".into()).unwrap();
        session_a.commit(s0);
        assert_eq!(session_a.slots(), &["12m"]);
        assert!(session_b.is_empty(), "sessions must remain isolated");

        // Failed second addition leaves slot 0 untouched.
        let err: Result<(), PlotOverlayError> =
            session_a.try_update(false, 1, |resolved, prior| {
                assert_eq!(resolved.index, 1);
                assert!(!resolved.clamped);
                assert_eq!(prior, &["12m"]);
                Err(PlotOverlayError::Payload("simulated failure".into()))
            });
        assert!(err.is_err());
        assert_eq!(session_a.slots(), &["12m"]);

        // Out-of-range plotindex clamps to len (1) like CASA.
        let s1 = session_a.stage(false, 5, "7m".into()).unwrap();
        assert_eq!(s1.target_index, 1);
        assert!(s1.clamped);
        session_a.commit(s1);
        assert_eq!(session_a.slots(), &["12m", "7m"]);

        // Replacing plotindex=0 preserves plotindex=1.
        let rep0 = session_a.stage(false, 0, "12m-updated".into()).unwrap();
        assert_eq!(rep0.target_index, 0);
        assert!(!rep0.clamped);
        session_a.commit(rep0);
        assert_eq!(session_a.slots(), &["12m-updated", "7m"]);

        // clearplots=True resets prior slots cleanly.
        let reset = session_a.stage(true, 0, "fresh".into()).unwrap();
        session_a.commit(reset);
        assert_eq!(session_a.slots(), &["fresh"]);

        // session_b remained completely unaffected throughout.
        let sb = session_b.stage(true, 0, "isolated".into()).unwrap();
        session_b.commit(sb);
        assert_eq!(session_b.slots(), &["isolated"]);
        assert_eq!(session_a.slots(), &["fresh"]);
    }

    #[test]
    fn compose_overlay_unites_shared_axes_preserves_order_and_tags_layers() {
        let doc0 = scatter_doc(
            "0-visibility-0-0",
            "Weight vs. UV Distance",
            linear_axis("x", "UV Distance (m)", "m", 10.0, 40.0),
            linear_axis("y", "Weight", "", 1.0, 2.0),
            &[(10.0, 1.0), (40.0, 2.0)],
            "#000000",
        );
        let doc1 = scatter_doc(
            "0-visibility-0-0",
            "Weight vs. UV Distance",
            linear_axis("x", "UV Distance (m)", "m", 50.0, 90.0),
            linear_axis("y", "Weight", "", 3.0, 4.0),
            &[(50.0, 3.0), (90.0, 4.0)],
            "#ff0000",
        );

        let composed = compose_overlay_document(
            &[
                OverlayDocumentSlot {
                    plot_index: 0,
                    cell: [0, 0],
                    document: &doc0,
                    fixed_range: OverlayAxisRange::default(),
                    explicit_title: false,
                    explicit_xlabel: false,
                    explicit_ylabel: false,
                },
                OverlayDocumentSlot {
                    plot_index: 1,
                    cell: [0, 0],
                    document: &doc1,
                    fixed_range: OverlayAxisRange::default(),
                    explicit_title: false,
                    explicit_xlabel: false,
                    explicit_ylabel: false,
                },
            ],
            [1, 1],
        )
        .expect("compatible overlay");

        assert!(composed.panels.is_empty());
        assert_eq!(composed.axes.len(), 2);
        assert_eq!(
            (composed.axes[0].lower, composed.axes[0].upper),
            (10.0, 90.0)
        );
        assert_eq!((composed.axes[1].lower, composed.axes[1].upper), (1.0, 4.0));
        assert_eq!(composed.layers.len(), 2);
        assert_eq!(composed.layers[0].id, "p0:0-visibility-0-0");
        assert_eq!(composed.layers[1].id, "p1:0-visibility-0-0");
        assert_eq!(
            parse_overlay_layer_id(&composed.layers[1].id),
            Some((1, "0-visibility-0-0"))
        );
        assert_eq!(composed.layers[0].x_values, vec![10.0, 40.0]);
        assert_eq!(composed.layers[1].x_values, vec![50.0, 90.0]);
    }

    #[test]
    fn compose_overlay_rejects_incompatible_shared_axes() {
        let doc0 = scatter_doc(
            "0-visibility-0-0",
            "Weight vs. UV Distance",
            linear_axis("x", "UV Distance (m)", "m", 10.0, 40.0),
            linear_axis("y", "Weight", "", 1.0, 2.0),
            &[(10.0, 1.0)],
            "#000000",
        );
        let mut time_x = linear_axis("x", "Time", "", 100.0, 200.0);
        time_x.scale = PlotAxisScale::MjdSecondsClock {
            reference_mjd_seconds: 0,
        };
        let doc1 = scatter_doc(
            "0-visibility-0-0",
            "Amp vs. Time",
            time_x,
            linear_axis("y", "Amplitude", "", 0.0, 5.0),
            &[(100.0, 1.0)],
            "#ff0000",
        );

        let err = compose_overlay_document(
            &[
                OverlayDocumentSlot {
                    plot_index: 0,
                    cell: [0, 0],
                    document: &doc0,
                    fixed_range: OverlayAxisRange::default(),
                    explicit_title: false,
                    explicit_xlabel: false,
                    explicit_ylabel: false,
                },
                OverlayDocumentSlot {
                    plot_index: 1,
                    cell: [0, 0],
                    document: &doc1,
                    fixed_range: OverlayAxisRange::default(),
                    explicit_title: false,
                    explicit_xlabel: false,
                    explicit_ylabel: false,
                },
            ],
            [1, 1],
        )
        .expect_err("clock and linear x axes cannot share one cell");
        assert!(matches!(
            err,
            PlotOverlayError::IncompatibleSharedAxis {
                plot_index: 1,
                row: 0,
                col: 0,
                ..
            }
        ));
    }

    #[test]
    fn append_payload_file_aligns_and_rebases_binary_views() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("merged.bin");
        let src = dir.path().join("slot1.bin");
        std::fs::write(&dest, [1u8, 2, 3, 4]).unwrap(); // 4 bytes (unaligned to 8)
        std::fs::write(&src, 42.0_f64.to_le_bytes()).unwrap();

        let (offset, total) = append_payload_file(&dest, &src).unwrap();
        assert_eq!(offset, 8);
        assert_eq!(total, 16);

        let mut doc = scatter_doc(
            "0-visibility-0-0",
            "t",
            linear_axis("x", "UV Distance (m)", "m", 0.0, 1.0),
            linear_axis("y", "Weight", "", 0.0, 1.0),
            &[],
            "#ff0000",
        );
        doc.layers[0].payload_strategy = PlotPayloadStrategy::BinaryArrays;
        doc.layers[0].data = Some(PlotLayerData::Points {
            x: PlotBinaryArray {
                offset_bytes: 0,
                shape: vec![1],
                strides_bytes: vec![],
                dtype: PlotArrayDtype::F64Le,
            },
            y: PlotBinaryArray {
                offset_bytes: 0,
                shape: vec![1],
                strides_bytes: vec![],
                dtype: PlotArrayDtype::F64Le,
            },
        });
        rebase_binary_arrays(&mut doc, offset).unwrap();
        doc.validate_payload(total).unwrap();
    }
}
