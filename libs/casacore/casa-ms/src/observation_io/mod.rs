// SPDX-License-Identifier: LGPL-3.0-or-later
//! Storage adapters behind the shared observation contracts
//! (`casa-observation`): MeasurementSet v2 here, MSv4 with the `msv4`
//! feature.
//!
//! [`open`] is the one place a store's format is chosen: it returns the
//! shared [`Observation`] interface, behind which each adapter dispatches
//! once per bind and once per batch. Algorithm code takes that interface
//! and imports neither concrete adapter.
//!
//! The MSv2 adapter grids rows onto time × baseline at opening and
//! partitions them using XRADIO's grid model. It divides grids by processor
//! and separates simultaneous fields or scans where needed. Both adapters
//! deliver the same batch representation.

#[cfg(unix)]
pub mod creation;
mod field_namespace;
mod flag_versions;
#[cfg(unix)]
mod geometry;
mod grouping;
mod heap;
mod msv2;
#[cfg(feature = "msv4")]
pub(crate) use msv2::{POLYNOMIAL_TERMS, scan_rows};
#[cfg(feature = "msv4")]
mod msv4;
mod namespace;
#[cfg(unix)]
pub mod pointing_plot;
#[cfg(unix)]
pub mod selection;
pub(crate) mod summary;
mod update;

use std::path::Path;

use casa_observation::Observation;

pub use casa_observation::ObservationError;
pub use flag_versions::{FlagMerge, FlagVersionEntry};
#[cfg(all(unix, feature = "msv4"))]
pub use msv4::flag_versions::Msv4FlagVersions;

#[cfg(unix)]
pub use creation::default_memory_bytes;
pub use field_namespace::{
    FieldNamespace, Msv2FieldSelection, Msv4FieldSelection, with_field_namespace,
};
#[cfg(unix)]
pub use geometry::{
    msv2_source_count_and_channels, msv2_total_power_antenna, visit_stored_uvw,
    visit_stored_uvw_until,
};
pub use msv2::catalogue::{Feeds, read_feeds};
pub use msv2::integrations::{
    INTEGRATION_SCAN_BYTES, Msv2Acquisitions, Msv2Integration, visit_msv2_integrations,
};
pub use msv2::packed::{
    Msv2PackedError, Msv2PackedGeneration, Msv2PackedPatch, Msv2PackedRows, Msv2VisibilityBatch,
    Msv2VisibilityLayout,
};
pub use msv2::{
    MainRowKeys, Msv2Cursor, Msv2Observation, Msv2ScanSample, Msv2ScanSamples,
    Msv2SelectedBaselines, Msv2WeightSelection, visit_msv2_main_rows, visit_msv2_scan_samples,
};
#[cfg(all(unix, feature = "msv4"))]
pub use msv4::update::remove_data_group as remove_msv4_data_group;
#[cfg(all(unix, feature = "msv4"))]
pub use msv4::{AntennaGainCurve, SystemTemperatures, copy_held_msv4};
#[cfg(feature = "msv4")]
pub use msv4::{
    Msv4CatalogueSource, Msv4Codec, Msv4Cursor, Msv4Observation, Msv4ProcessingSetWriter,
    Msv4StorageOptions, Msv4TimeSelection, Msv4WriteCounters, Msv4WriteScratch, Msv4Writer,
    PhaseCalibration, STATION_NAMED, check_fields, kept_samples, unix_times,
};
pub use namespace::{
    AntennaNamespace, NamespaceAntenna, NamespaceField, NamespaceRows, NamespaceWindow,
    PersistedNamespace, antenna_namespace, calibration_subtables,
    calibration_subtables_with_declared_telescopes, persisted_namespace,
};
#[cfg(unix)]
pub use namespace::{
    CalibrationObservation, CalibrationPartition, with_bandpass_observation,
    with_calibration_observation,
};
#[cfg(all(unix, feature = "msv4"))]
pub use summary::{Msv4FlagRow, Msv4FlagSelection, Msv4SummarySource, visit_msv4_flag_rows};
pub use summary::{PlainSummaryError, summarize_plain};
#[cfg(unix)]
pub use summary::{UvCoverageSample, UvCoverageSource, summarize_uv_coverage};
pub use update::UpdateSession;
#[cfg(unix)]
pub use update::open_update;

/// When a cursor announces that a scientific group's input is complete.
///
/// A source chooses; consumers handle both. The choice is an opening
/// option only so that tests can exercise the deferred path that a source
/// without lookahead (interleaved partitions, streaming input) must take.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum GroupClosure {
    /// Mark the closing fragment `Last` or `Whole` whenever the traversal
    /// can already prove it at delivery.
    #[default]
    AtDelivery,
    /// Never mark fragments closing; send `ReadEvent::GroupEnd` once the
    /// traversal has read past the group. A test mechanism.
    Deferred,
}

/// How the MSv2 adapter divides MAIN rows into partitions, beyond the keys
/// every partition has: data description, intents (`STATE::OBS_MODE`),
/// observation, ephemeris, feed pair and processor. Within each partition,
/// two distinct fields or scans at the same time force a split by that
/// key even when the option is off. An MSv4 store is already
/// partitioned and ignores this.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PartitionScheme {
    /// Also split by `FIELD_ID`, as XRADIO's `partition_scheme=["FIELD_ID"]`.
    pub fields: bool,
    /// Also split by `SCAN_NUMBER`.
    pub scans: bool,
}

/// Options fixed when a store is opened, outside any algorithm.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OpenOptions {
    /// How group completion is announced; see [`GroupClosure`].
    pub group_closure: GroupClosure,
    /// How an MSv2 is partitioned; see [`PartitionScheme`].
    pub partition_scheme: PartitionScheme,
    /// Probe spectral weight availability before processor and explicit
    /// field and scan splits. Adaptive field and scan splits always share
    /// the probe of their original partition.
    pub weight_spectrum_unsplit: bool,
    /// Interpret an incomplete MSv2 frequency descriptor as CASA's
    /// visibility iterator does: use the row's `MEAS_FREQ_REF` for its
    /// channel frame. General measure metadata retains its own reference.
    pub visibility_frequency_frame: bool,
    /// Skip casa-rs flag-version data groups while opening MSv4. Leave
    /// scientific and foreign data groups visible. MSv2 ignores this option.
    pub omit_owned_flag_versions: bool,
}

/// Whether the store at `path` is an MSv4 processing set: a Zarr group,
/// with a `zarr.json` at its root. Anything else is taken for a
/// MeasurementSet v2, a casacore table directory; this is the one rule
/// [`open`] chooses an adapter by.
#[must_use]
pub fn is_msv4_store(path: &Path) -> bool {
    path.join("zarr.json").is_file()
}

/// Whether the directory at `path` holds a MeasurementSet, as a reader
/// would take it: an MSv4 processing set (a Zarr group whose root
/// attributes say `type: processing_set`), or a MeasurementSet v2 (a
/// casacore table whose `table.info` says `Type = Measurement Set`). A
/// subtable, an image, a calibration table or a dataset inside a
/// processing set is none.
#[must_use]
pub fn is_measurement_set(path: &Path) -> bool {
    if is_msv4_store(path) {
        return std::fs::read(path.join("zarr.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .is_some_and(|root| {
                root.get("node_type").is_none_or(|kind| kind == "group")
                    && root["attributes"]["type"] == "processing_set"
            });
    }
    std::fs::read_to_string(path.join("table.info")).is_ok_and(|info| {
        casa_tables::TableInfo::parse(&info).table_type == crate::ms::CASACORE_MS_TABLE_TYPE
    })
}

/// Presence under the XRADIO grid padding convention. Zero is a stored
/// weight: an acquisition does not become padding when it is fully flagged.
#[cfg(unix)]
fn has_finite_weight(weights: &ndarray::ArrayView2<'_, f32>) -> bool {
    weights.iter().any(|weight| weight.is_finite())
}

/// Open the observation at `path`, choosing its adapter from the store
/// ([`is_msv4_store`]): a Zarr processing set is MSv4, a casacore table
/// directory is MSv2.
///
/// # Errors
///
/// When the store cannot be opened by its adapter, or is MSv4 and the
/// `msv4` feature is off.
#[cfg(unix)]
pub fn open(
    path: impl AsRef<Path>,
    options: &OpenOptions,
) -> Result<Box<dyn Observation>, ObservationError> {
    let path = path.as_ref();
    if is_msv4_store(path) {
        #[cfg(feature = "msv4")]
        return Ok(Box::new(Msv4Observation::open_with(path, options)?));
        #[cfg(not(feature = "msv4"))]
        return Err(ObservationError::Unsupported {
            what: "an MSv4 store without casa-ms's msv4 feature",
        });
    }
    Ok(Box::new(Msv2Observation::open_with(path, options)?))
}

/// The distinct `values`, sorted: a partition's fields or scans from its
/// per-time identities.
fn distinct<T: Ord + Copy>(values: &[T]) -> Vec<T> {
    let mut distinct = values.to_vec();
    distinct.sort_unstable();
    distinct.dedup();
    distinct
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_measurement_set_requires_zarr_group_node_type() {
        let root = tempfile::tempdir().expect("tempdir");
        let group_dir = root.path().join("ps.zarr");
        std::fs::create_dir(&group_dir).expect("mkdir group");
        std::fs::write(
            group_dir.join("zarr.json"),
            r#"{"zarr_format":3,"node_type":"group","attributes":{"type":"processing_set"}}"#,
        )
        .expect("write group zarr.json");
        assert!(is_measurement_set(&group_dir));

        let array_dir = root.path().join("arr.zarr");
        std::fs::create_dir(&array_dir).expect("mkdir array");
        std::fs::write(
            array_dir.join("zarr.json"),
            r#"{"zarr_format":3,"node_type":"array","attributes":{"type":"processing_set"}}"#,
        )
        .expect("write array zarr.json");
        assert!(!is_measurement_set(&array_dir));
    }
}
