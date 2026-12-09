// SPDX-License-Identifier: LGPL-3.0-or-later
//! Converting between MeasurementSet v2 and MSv4 through the observation
//! boundary: the source is read as batches like any consumer reads it, and
//! the destination is created from those batches and the source's
//! catalogue ([`to_msv4()`], [`to_msv2()`]).
//!
//! A conversion first inventories what the destination cannot hold (a
//! [`Loss`]) and refuses, before any byte is written, every loss the
//! caller did not accept ([`ConversionOptions::accept`]), as a
//! [`CreationPlan`] does; converting into an MSv2 is a plan over one
//! input. The conversion preserves each acquisition and its flags (with
//! row flags folded in), weights, UVW, time auxiliaries, and every selected
//! data group. Padding, a grid cell no acquisition filled, stays padding:
//! an MSv4 holds it as a NaN weight, and an MSv2 as a flagged row of NaN
//! data and weights, or, by the declared policy that reproduces an
//! original sparse MSv2, as no row ([`PaddingRows`]).
//!
//! Writing a field direction converts the catalogue's direction cosines
//! back to angles. That conversion can round longitude or latitude by a
//! few units in the last place. When binding catalogues across MSv2 and
//! MSv4, use `1e-12` radians per angle for
//! [`BindingTolerance::direction_rad`](casa_observation::BindingTolerance::direction_rad),
//! the tolerance exercised by the cross-store calibration tests.

mod chunks;
mod to_msv4;

use std::path::Path;

use casa_observation::ObservationError;

use casa_ms::observation_io::creation::{
    CreationInput, CreationOptions, CreationPlan, Destination, default_memory_bytes,
};
pub use casa_ms::observation_io::creation::{Loss, LossKind, PaddingRows};
pub use chunks::{BLOSC_MAX_BUFFER_BYTES, DEFAULT_CHUNK_BYTES, xradio_chunks};
pub(crate) use chunks::{resolve_chunks, resolved_xradio_chunks};
pub use to_msv4::{ChunkShape, Msv4Conversion, to_msv4, to_msv4_with};

use casa_ms::observation_io::Msv4Codec;

/// The data groups a conversion into an MSv4 of the observation
/// `catalogue` describes selects from `requested`, or its active groups,
/// `base` first, for `None`. Refuses an empty selection, duplicates, a group
/// a partition lacks, or an explicit flag snapshot. A caller can check a
/// request with it before converting.
///
/// # Errors
///
/// [`ObservationError::InvalidRequest`] naming the group refused.
pub fn selected_data_groups(
    catalogue: &casa_observation::Catalogue,
    requested: Option<&[String]>,
) -> Result<Vec<String>, ObservationError> {
    casa_ms::observation_io::creation::losses::selected_groups(catalogue, requested)
}

/// How a conversion reads its source and stores its destination.
#[derive(Clone, Debug)]
pub struct ConversionOptions {
    /// The data groups to convert, the first carrying every role; `None`
    /// converts the active groups, `base` first. Omitted flag snapshots are
    /// reported with the conversion's other losses.
    pub data_groups: Option<Vec<String>>,
    /// The losses accepted; any other refuses the conversion.
    pub accept: Vec<LossKind>,
    /// The most bytes one time range of every selected group's batches
    /// may hold together.
    pub batch_bytes: usize,
    /// MSv4 destinations: partitions converted at once, each by its own
    /// thread. An MSv2 is written by one.
    pub workers: usize,
    /// MSv4 destinations: the chunk shape `[time, baseline, frequency,
    /// polarization]`, 0 for a whole axis.
    pub chunks: [u64; 4],
    /// MSv4 destinations: the payload variables' codec.
    pub codec: Msv4Codec,
    /// MSv2 destinations: what a padded grid cell becomes.
    pub padding: PaddingRows,
    /// Software recorded as the creator.
    pub creator: String,
    /// Creation time recorded, ISO 8601.
    pub creation_date: String,
}

/// What a conversion did.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConversionReport {
    /// The losses the conversion took, all accepted.
    pub losses: Vec<Loss>,
    /// Partitions converted.
    pub partitions: usize,
    /// Batches of the first group read.
    pub batches: usize,
    /// Samples read (the grids' cells, padding included).
    pub samples: usize,
    /// MSv2 destinations: rows written, one per sample, or per acquisition
    /// with padding omitted ([`PaddingRows`]).
    pub rows: usize,
    /// MSv4 destinations: payload elements encoded, over every variable.
    pub elements: usize,
    /// MSv4 destinations: elements held toward a chunk a batch covered only
    /// partly.
    pub held_elements: usize,
}

/// Convert the store at `source` (MSv2 or MSv4) into a new MeasurementSet
/// v2 at `destination`: a [`CreationPlan`] over the one input, written as
/// [`Destination::New`].
///
/// The selected data groups ([`ConversionOptions::data_groups`]) become
/// `DATA` (`base`), `CORRECTED_DATA` (`corrected`) and `MODEL_DATA`
/// (`model`), sharing the first group's flags, weights and UVW. Partitions
/// sharing a spectral window, polarization or intents share their
/// subtable rows. Every grid cell becomes one row; padding becomes a row
/// whose every `FLAG` is set, with NaN data, weights and `UVW`, the grid's
/// interval, no exposure and `FLAG_ROW` false (its flags already exclude
/// it). With [`PaddingRows::Omitted`], padding becomes no
/// row, which reproduces an original sparse MSv2. A field that follows an
/// ephemeris gets the table casacore reads (`FIELD/EPHEM<id>_<name>.tab`)
/// and its `EPHEMERIS_ID`, its `PHASE_DIR` the offset from the body and its
/// `TIME` the epoch its catalogue entry states, or else its first time,
/// the table stamped [`ConversionOptions::creation_date`]. `SIGMA` is derived
/// from the weights, a loss the caller must accept as [`LossKind::Sigma`]
/// ([`Loss::SigmaDerived`]) unless the source's stored `SIGMA` is already
/// `1/√WEIGHT`. Names are the source's: an MSv4 converted from an
/// MSv2 holds XRADIO's suffixed names (`NAME_FIELDID`, `NAME_STATION`,
/// ...), so a round trip renames.
///
/// # Errors
///
/// As [`CreationPlan::new`] and [`CreationPlan::write`].
pub fn to_msv2(
    source: &Path,
    destination: &Path,
    options: &ConversionOptions,
) -> Result<ConversionReport, ObservationError> {
    let plan = CreationPlan::new(
        &[CreationInput::new(source)],
        &CreationOptions {
            copy_pointing: true,
            data_groups: options.data_groups.clone(),
            accept: options.accept.clone(),
            batch_bytes: options.batch_bytes,
            memory_bytes: default_memory_bytes()?,
            padding: options.padding,
            tolerance: casa_observation::MergeTolerance::default(),
            history: Vec::new(),
            creation_date: options.creation_date.clone(),
        },
        Destination::New(destination.to_path_buf()),
    )?;
    let report = plan.write()?;
    Ok(ConversionReport {
        losses: report.losses,
        partitions: report.partitions,
        batches: report.batches,
        samples: report.samples,
        rows: report.rows,
        ..ConversionReport::default()
    })
}
