// SPDX-License-Identifier: LGPL-3.0-or-later
//! The MSv4 adapter's pointing: a dataset's `pointing_xds`
//! (`POINTING_BEAM[time_pointing | time, antenna_name, local_sky_dir_label]`)
//! over the requested times, as the boundary's series. MSv4 states no
//! interval per sample. XRADIO keeps one polynomial term (an `n_polynomial`
//! of one) and defines no origin for more, so more are refused.

use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;

use casa_core::measures::direction::DirectionRef;
use casa_observation::{
    AntennaId, AntennaPointing, ObservationError, PointingDirection, PointingRequest,
    PointingSeries,
};
use zarrs::array::{Array, ArraySubset};
use zarrs::storage::ReadableStorageTraits;

#[cfg(unix)]
use super::store::ReplacingStore;

use super::metadata::{
    array_strings, chunk_bytes, has_node, invalid, open_array, optional_array, require_layout,
    require_units, storage, text, time_reference,
};
use super::opening::handle_bytes;
#[cfg(unix)]
use super::opening::handle_bytes_from_document;
use super::read::Msv4Observation;

/// XRADIO's `frame` for a pointing direction: the celestial frames, and
/// `altaz` for casacore's `AZELGEO`.
pub(crate) const POINTING_FRAMES: [(&str, DirectionRef); 3] = [
    ("fk5", DirectionRef::J2000),
    ("icrs", DirectionRef::ICRS),
    ("altaz", DirectionRef::AZELGEO),
];

/// Pointing times read at first while searching outward for the antennas'
/// nearest samples beyond the requested times (the casa-rs writer's chunk
/// of times); each further read doubles, up to [`MOST_SEARCH_TIMES`]. Every
/// antenna is searched in one read, so a chunk is decoded about once a side
/// rather than once an antenna.
const SEARCH_TIMES: u64 = 4096;

/// The most pointing times one outward read covers.
const MOST_SEARCH_TIMES: u64 = 16_384;

/// Column indices and nearest-sample slots per requested antenna.
const ANTENNA_WORKSPACE_BYTES: usize = 128;

fn antenna_workspace(requested: usize) -> usize {
    requested
        .saturating_mul(ANTENNA_WORKSPACE_BYTES)
        .saturating_add(casa_core::memory::btree_node_bytes::<
            AntennaId,
            AntennaPointing,
        >(requested))
}

/// Small Zarr codec contexts and traversal state beside the charged chunk,
/// array handles and coordinates. The conversion API grants 1 MiB for a
/// pointing read.
const POINTING_WORKSPACE_BYTES: usize = 64 << 10;

/// The decoded coordinates, directions and final series, with the array
/// handles, string-label decode and per-antenna bookkeeping held alongside.
fn pointing_charge(
    times: usize,
    span: usize,
    search: usize,
    columns: usize,
    requested: usize,
    metadata: usize,
) -> usize {
    let read = times
        .saturating_add(
            span.saturating_add(search)
                .saturating_mul(columns)
                .saturating_mul(2),
        )
        .saturating_mul(size_of::<f64>());
    let held = requested
        .saturating_mul(span.saturating_add(2))
        .saturating_mul(4 * size_of::<f64>());
    read.saturating_add(held)
        .saturating_add(metadata)
        .saturating_add(antenna_workspace(requested))
}

/// The same coordinate handles are used to size a query and then read it.
struct PointingCoordinates<S> {
    time: Array<S>,
    names: Array<S>,
    axes: Array<S>,
    bytes: usize,
}

impl Msv4Observation {
    /// A pointing read's array metadata and string-coordinate workspace.
    /// The opening projector uses the same conservative handle and UTF32
    /// costs; its codec workspace also covers transient Zarr decode buffers.
    fn pointing_coordinates<S: ReadableStorageTraits + 'static>(
        store: &Arc<S>,
        path: &str,
        beam: &Array<S>,
        time_axis: &str,
    ) -> Result<PointingCoordinates<S>, ObservationError> {
        if beam.shape().len() < 3 {
            return Err(invalid(format!(
                "{path}/POINTING_BEAM has no pointing axes"
            )));
        }
        let time_path = format!("{path}/{time_axis}");
        let time = open_array(store, &time_path)?;
        require_layout(&time, &time_path, "float64", &[time_axis])?;
        let names_path = format!("{path}/antenna_name");
        let names = open_array(store, &names_path)?;
        require_layout(&names, &names_path, "fixed_length_utf32", &["antenna_name"])?;
        if time.shape() != [beam.shape()[0]] || names.shape() != [beam.shape()[1]] {
            return Err(invalid(format!(
                "{path}/POINTING_BEAM does not span its coordinates"
            )));
        }
        let axis_path = format!("{path}/local_sky_dir_label");
        let axes = optional_array(store, &axis_path)?
            .ok_or_else(|| invalid(format!("missing {axis_path}")))?;
        require_layout(
            &axes,
            &axis_path,
            "fixed_length_utf32",
            &["local_sky_dir_label"],
        )?;
        if axes.shape() != [2] {
            return Err(invalid(format!("{axis_path} must have two labels")));
        }
        let mut bytes = POINTING_WORKSPACE_BYTES;
        for array in [beam, &time, &names, &axes] {
            bytes = bytes
                .saturating_add(handle_bytes(array))
                .saturating_add(chunk_bytes(array)?.saturating_mul(2));
        }
        for array in [&names, &axes] {
            let fixed = array.data_type().fixed_size().unwrap_or(0);
            let per_label = fixed
                .saturating_mul(4)
                .saturating_add(size_of::<Vec<char>>() + size_of::<String>());
            let count = usize::try_from(array.shape()[0]).unwrap_or(usize::MAX);
            bytes = bytes.saturating_add(count.saturating_mul(per_label));
        }
        Ok(PointingCoordinates {
            time,
            names,
            axes,
            bytes,
        })
    }

    fn validate_pointing_request(
        &self,
        request: &PointingRequest,
    ) -> Result<(&super::read::Dataset, &casa_observation::PartitionEntry), ObservationError> {
        let (dataset, entry) = self.dataset(request.partition)?;
        if request.direction == PointingDirection::Target {
            return Err(ObservationError::Unsupported {
                what: "an MSv4 pointing target (pointing_xds holds the beam's direction only)",
            });
        }
        let (start, end) = (*request.times.start(), *request.times.end());
        if !(start.is_finite() && end.is_finite() && start <= end) {
            return Err(ObservationError::InvalidRequest {
                reason: format!("pointing times {start}..={end} s are not a finite span"),
            });
        }
        for (index, antenna) in request.antennas.iter().enumerate() {
            if request.antennas[..index].contains(antenna) {
                return Err(ObservationError::InvalidRequest {
                    reason: format!("{antenna:?} is repeated in a pointing query"),
                });
            }
            if !dataset.antennas.iter().any(|(_, id)| id == antenna) {
                return Err(ObservationError::InvalidRequest {
                    reason: format!("{antenna:?} is not an antenna of {:?}", request.partition),
                });
            }
        }
        Ok((dataset, entry))
    }

    /// The most bytes a pointing query reads and holds
    /// ([`casa_observation::Observation::pointing_bytes`]): over the
    /// datasets, a query spanning every pointing time of every antenna, or
    /// one that also searches outward from a span, whichever reads more,
    /// and the series it gives every antenna of the catalogue.
    pub(super) fn pointing_bound(&self) -> Result<usize, ObservationError> {
        let mut most = 0;
        for dataset in &self.datasets {
            let path = format!("{}/pointing_xds", dataset.path);
            let beam_path = format!("{path}/POINTING_BEAM");
            if !has_node(&self.store, &beam_path)? {
                continue;
            }
            let beam = open_array(&self.store, &beam_path)?;
            let time_axis = if has_node(&self.store, &format!("{path}/time_pointing"))? {
                "time_pointing"
            } else {
                "time"
            };
            let metadata = Self::pointing_coordinates(&self.store, &path, &beam, time_axis)?.bytes;
            let shape = beam.shape();
            let [times, antennas] =
                [shape[0], shape[1]].map(|extent| usize::try_from(extent).unwrap_or(usize::MAX));
            let search = times.min(MOST_SEARCH_TIMES as usize);
            most = most.max(pointing_charge(
                times,
                times,
                search,
                antennas,
                self.catalogue.antennas.len(),
                metadata,
            ));
        }
        Ok(most)
    }

    /// [`casa_observation::Observation::pointing`] on one dataset: each
    /// antenna's samples within the span and its nearest one each side.
    pub(super) fn read_pointing(
        &self,
        request: &PointingRequest,
    ) -> Result<PointingSeries, ObservationError> {
        self.read_pointing_from(&self.store, request)
    }

    #[cfg(unix)]
    pub(in crate::observation_io) fn read_held_pointing(
        &self,
        request: &PointingRequest,
    ) -> Result<PointingSeries, ObservationError> {
        let (dataset, _) = self.validate_pointing_request(request)?;
        let store = Arc::new(ReplacingStore::new(self.directory.clone()).map_err(storage)?);
        let path = format!("{}/pointing_xds", dataset.path);
        let beam = format!("{path}/POINTING_BEAM");
        if has_node(&store, &beam)? {
            let time = if has_node(&store, &format!("{path}/time_pointing"))? {
                "time_pointing"
            } else {
                "time"
            };
            let mut metadata = ReplacingStore::read_handle_bytes();
            if !has_node(&store, &format!("{path}/local_sky_dir_label"))? {
                return Err(invalid(format!("missing {path}/local_sky_dir_label")));
            }
            for array in ["POINTING_BEAM", time, "antenna_name", "local_sky_dir_label"] {
                let encoded = super::bound_root::array_metadata_bytes(
                    &self.directory,
                    &format!("{path}/{array}"),
                )?;
                metadata = metadata.saturating_add(handle_bytes_from_document(encoded));
            }
            if metadata > request.budget_bytes {
                return Err(ObservationError::OverBudget {
                    what: "an MSv4 pointing query",
                    required: metadata,
                    budget: request.budget_bytes,
                });
            }
        }
        self.read_pointing_from(&store, request)
    }

    fn read_pointing_from<S: ReadableStorageTraits + 'static>(
        &self,
        store: &Arc<S>,
        request: &PointingRequest,
    ) -> Result<PointingSeries, ObservationError> {
        let (dataset, entry) = self.validate_pointing_request(request)?;
        let (start, end) = (*request.times.start(), *request.times.end());
        let path = format!("{}/pointing_xds", dataset.path);
        if !has_node(store, &format!("{path}/POINTING_BEAM"))? {
            return Ok(PointingSeries::empty(DirectionRef::J2000));
        }
        let beam = open_array(store, &format!("{path}/POINTING_BEAM"))?;
        let time_axis = if has_node(store, &format!("{path}/time_pointing"))? {
            "time_pointing"
        } else {
            "time"
        };
        let shape = beam.shape().to_vec();
        let mut dimensions = vec![time_axis, "antenna_name", "local_sky_dir_label"];
        if shape.len() == 4 {
            dimensions.push("n_polynomial");
        }
        require_layout(
            &beam,
            &format!("{path}/POINTING_BEAM"),
            "float64",
            &dimensions,
        )?;
        if shape.len() == 4 && shape[3] != 1 {
            return Err(ObservationError::Unsupported {
                what: "an MSv4 pointing polynomial of more than one term (XRADIO defines no \
                       origin for its terms)",
            });
        }
        if shape[2] != 2 {
            return Err(invalid(format!(
                "{path}/POINTING_BEAM does not hold two direction axes"
            )));
        }
        let attributes = beam.attributes();
        require_units(attributes, "rad", "POINTING_BEAM")?;
        let frame_name = text(attributes, "frame", "POINTING_BEAM")?;
        let frame = POINTING_FRAMES
            .iter()
            .find(|(name, _)| *name == frame_name)
            .map(|(_, frame)| *frame)
            .ok_or(ObservationError::Unsupported {
                what: "an MSv4 pointing frame other than fk5, icrs or altaz",
            })?;
        let PointingCoordinates {
            time,
            names,
            axes,
            bytes: metadata,
        } = Self::pointing_coordinates(store, &path, &beam, time_axis)?;
        if time_reference(time.attributes(), time_axis)? != (entry.time_scale, entry.time_origin) {
            return Err(invalid(format!(
                "{path}'s times are not in its partition's time system"
            )));
        }
        let minimum = metadata
            .saturating_add(antenna_workspace(request.antennas.len()))
            .saturating_add(
                usize::try_from(shape[0])
                    .unwrap_or(usize::MAX)
                    .saturating_mul(size_of::<f64>()),
            );
        if minimum > request.budget_bytes {
            return Err(ObservationError::OverBudget {
                what: "an MSv4 pointing query",
                required: minimum,
                budget: request.budget_bytes,
            });
        }
        // XRADIO labels the two components az and alt even in fk5 and icrs.
        // The frame determines their meaning, the coordinate their order.
        let labels = array_strings(&axes)?;
        let reversed = if labels == ["az", "alt"] {
            false
        } else if labels == ["alt", "az"] {
            true
        } else {
            return Err(invalid(format!(
                "{path}/local_sky_dir_label must name az and alt once each"
            )));
        };
        let times: Vec<f64> = if shape[0] == 0 {
            Vec::new()
        } else {
            time.retrieve_array_subset_opt(
                &ArraySubset::new_with_shape(time.shape().to_vec()),
                &self.options,
            )
            .map_err(storage)?
        };
        if times.iter().any(|t| !t.is_finite()) || times.windows(2).any(|pair| pair[1] < pair[0]) {
            return Err(invalid(format!(
                "{path}/{time_axis} times must be finite and ascending"
            )));
        }
        let mut names = if shape[1] == 0 {
            Vec::new()
        } else {
            array_strings(&names)?
        };
        if times.len() as u64 != shape[0] || names.len() as u64 != shape[1] {
            return Err(invalid(format!(
                "{path}/POINTING_BEAM does not span its coordinates"
            )));
        }
        let first = times.partition_point(|time| *time < start);
        let last = times.partition_point(|time| *time <= end);
        // Read: the time coordinate, the span's values and the largest
        // outward block. Held, at most: a time, an origin and a direction for
        // each requested antenna at each time of the span and one each side.
        // No search runs when the span holds every time.
        let search = if first == 0 && last == times.len() {
            0
        } else {
            times.len().min(MOST_SEARCH_TIMES as usize)
        };
        let required = pointing_charge(
            times.len(),
            last - first,
            search,
            names.len(),
            request.antennas.len(),
            metadata,
        );
        if required > request.budget_bytes {
            return Err(ObservationError::OverBudget {
                what: "an MSv4 pointing query",
                required,
                budget: request.budget_bytes,
            });
        }
        // Each requested antenna's column; an antenna the dataset's pointing
        // does not name has no samples.
        let columns: Vec<(AntennaId, usize)> = request
            .antennas
            .iter()
            .filter_map(|antenna| {
                let name = dataset
                    .antennas
                    .iter()
                    .find(|(_, id)| id == antenna)
                    .map(|(name, _)| name)?;
                let column = names.iter().position(|known| known == name)?;
                Some((*antenna, column))
            })
            .collect();
        // XRADIO requires unique antenna names. Once the physical column
        // indices are recorded, check the whole coordinate in place.
        names.sort_unstable();
        if let Some(pair) = names.windows(2).find(|pair| pair[0] == pair[1]) {
            return Err(invalid(format!("{path}/antenna_name repeats {}", pair[0])));
        }
        let span = if columns.is_empty() || first == last {
            Vec::new()
        } else {
            self.beam_values(&beam, first as u64..last as u64, reversed)?
        };
        let wanted: Vec<usize> = columns.iter().map(|(_, column)| *column).collect();
        let before = self.nearest(&beam, &path, &wanted, first, Outward::Before, reversed)?;
        let after = self.nearest(&beam, &path, &wanted, last, Outward::After, reversed)?;
        let mut series = PointingSeries {
            store_has_pointing: shape[0] > 0 && shape[1] > 0,
            ..PointingSeries::empty(frame)
        };
        for (index, (antenna, column)) in columns.into_iter().enumerate() {
            let mut sample_times = Vec::with_capacity(last - first + 2);
            let mut coefficients = Vec::with_capacity((last - first + 2) * 2);
            if let Some((time, direction)) = before[index] {
                sample_times.push(times[time]);
                coefficients.extend_from_slice(&direction);
            }
            for (offset, &time_s) in times[first..last].iter().enumerate() {
                let at = (offset * names.len() + column) * 2;
                if let Some(direction) = pointing_sample([span[at], span[at + 1]], &path)? {
                    sample_times.push(time_s);
                    coefficients.extend_from_slice(&direction);
                }
            }
            if let Some((time, direction)) = after[index] {
                sample_times.push(times[time]);
                coefficients.extend_from_slice(&direction);
            }
            series.antennas.insert(
                antenna,
                AntennaPointing::new(sample_times.clone(), None, sample_times, 1, coefficients)?,
            );
        }
        Ok(series)
    }

    /// Directions in longitude, latitude order for every antenna at `times`.
    fn beam_values<S: ReadableStorageTraits + 'static>(
        &self,
        beam: &Array<S>,
        times: Range<u64>,
        reversed: bool,
    ) -> Result<Vec<f64>, ObservationError> {
        if times.is_empty() || beam.shape()[1] == 0 {
            return Ok(Vec::new());
        }
        let mut ranges = vec![times, 0..beam.shape()[1], 0..2];
        if beam.shape().len() == 4 {
            ranges.push(0..1);
        }
        let mut values: Vec<f64> = beam
            .retrieve_array_subset_opt(&ArraySubset::new_with_ranges(&ranges), &self.options)
            .map_err(storage)?;
        if reversed {
            for pair in values.as_chunks_mut::<2>().0 {
                pair.swap(0, 1);
            }
        }
        Ok(values)
    }

    /// Each of `columns`' nearest sample before time index `from` (the
    /// samples before it) or at or after it: reading every antenna's
    /// directions outward, a block of times at a time, until each column
    /// holds one or the times end.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "array extents are in-memory element counts"
    )]
    fn nearest<S: ReadableStorageTraits + 'static>(
        &self,
        beam: &Array<S>,
        path: &str,
        columns: &[usize],
        from: usize,
        outward: Outward,
        reversed: bool,
    ) -> Result<Vec<Nearest>, ObservationError> {
        let (times, antennas) = (beam.shape()[0], beam.shape()[1]);
        let mut found = vec![None; columns.len()];
        let (mut edge, mut size) = (from as u64, SEARCH_TIMES);
        while found.iter().any(Option::is_none) {
            let block = match outward {
                Outward::Before if edge == 0 => break,
                Outward::Before => edge.saturating_sub(size)..edge,
                Outward::After if edge >= times => break,
                Outward::After => edge..edge.saturating_add(size).min(times),
            };
            let values = self.beam_values(beam, block.clone(), reversed)?;
            let rows = (block.end - block.start) as usize;
            for (slot, column) in columns.iter().enumerate() {
                if found[slot].is_some() {
                    continue;
                }
                let at = |row: usize| (row * antennas as usize + column) * 2;
                let inspect = |row: usize| -> Result<Option<(usize, [f64; 2])>, ObservationError> {
                    let pos = at(row);
                    Ok(pointing_sample([values[pos], values[pos + 1]], path)?
                        .map(|direction| (block.start as usize + row, direction)))
                };
                match outward {
                    Outward::Before => {
                        for row in (0..rows).rev() {
                            if let Some(hit) = inspect(row)? {
                                found[slot] = Some(hit);
                                break;
                            }
                        }
                    }
                    Outward::After => {
                        for row in 0..rows {
                            if let Some(hit) = inspect(row)? {
                                found[slot] = Some(hit);
                                break;
                            }
                        }
                    }
                }
            }
            edge = match outward {
                Outward::Before => block.start,
                Outward::After => block.end,
            };
            size = (2 * size).min(MOST_SEARCH_TIMES);
        }
        Ok(found)
    }
}

/// Classify a stored `[lon, lat]` pointing direction pair: both `NaN` marks
/// an absent sample, both finite is present, and half-`NaN` or `±Inf` is invalid.
fn pointing_sample(direction: [f64; 2], path: &str) -> Result<Option<[f64; 2]>, ObservationError> {
    if direction[0].is_nan() && direction[1].is_nan() {
        Ok(None)
    } else if direction[0].is_finite() && direction[1].is_finite() {
        Ok(Some(direction))
    } else {
        Err(invalid(format!(
            "{path}/POINTING_BEAM contains a partially NaN or infinite direction"
        )))
    }
}

/// An antenna's nearest sample one side of the requested times: its time
/// index and direction.
type Nearest = Option<(usize, [f64; 2])>;

/// Which way [`Msv4Observation::nearest`] searches.
#[derive(Clone, Copy)]
enum Outward {
    Before,
    After,
}

#[cfg(test)]
mod tests {
    use std::fs;

    use casa_observation::{Observation, PartitionId};
    use serde_json::json;
    use zarrs::array::{ArrayBuilder, data_type};
    use zarrs::filesystem::FilesystemStore;

    use super::*;

    fn unpack_trial(root: &std::path::Path) -> std::path::PathBuf {
        let trial = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(trial.as_slice()))
            .unpack(root)
            .unwrap();
        root.join("ms_trial.ps.zarr")
    }

    fn write_pointing_xds(
        store_path: &std::path::Path,
        times: &[f64],
        beam_values: &[f64],
    ) -> std::path::PathBuf {
        let dataset = store_path.join("ms_trial_0");
        let group = dataset.join("pointing_xds");
        fs::create_dir_all(&group).unwrap();
        let files = Arc::new(FilesystemStore::new(&group).unwrap());
        let src_ant = dataset.join("antenna_xds/antenna_name");
        let dst_ant = group.join("antenna_name");
        fs::create_dir_all(dst_ant.join("c")).unwrap();
        fs::copy(src_ant.join("zarr.json"), dst_ant.join("zarr.json")).unwrap();
        fs::copy(src_ant.join("c/0"), dst_ant.join("c/0")).unwrap();

        let t = times.len() as u64;
        let mut time = ArrayBuilder::new(vec![t], vec![t.max(1)], data_type::float64(), f64::NAN);
        time.attributes_mut().insert("units".into(), "s".into());
        time.attributes_mut().insert("format".into(), "unix".into());
        time.attributes_mut().insert("scale".into(), "utc".into());
        let time_arr = time
            .dimension_names(Some(["time_pointing"]))
            .build(files.clone(), "/time_pointing")
            .unwrap();
        time_arr.store_metadata().unwrap();
        if !times.is_empty() {
            time_arr.store_chunk(&[0], times).unwrap();
        }

        // Write local_sky_dir_label = ["az", "alt"].
        let label_dir = group.join("local_sky_dir_label");
        fs::create_dir_all(label_dir.join("c")).unwrap();
        let meta = json!({
            "zarr_format": 3,
            "node_type": "array",
            "shape": [2],
            "data_type": {"name": "fixed_length_utf32", "configuration": {"length_bytes": 12}},
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [2]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": "",
            "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
            "attributes": {},
            "dimension_names": ["local_sky_dir_label"],
            "storage_transformers": []
        });
        fs::write(
            label_dir.join("zarr.json"),
            serde_json::to_vec(&meta).unwrap(),
        )
        .unwrap();
        let mut raw = Vec::new();
        for label in ["az\0", "alt"] {
            for ch in label.chars() {
                raw.extend_from_slice(&(ch as u32).to_le_bytes());
            }
        }
        fs::write(label_dir.join("c/0"), raw).unwrap();

        let mut beam = ArrayBuilder::new(
            vec![t, 5, 2],
            vec![t.max(1), 5, 2],
            data_type::float64(),
            f64::NAN,
        );
        beam.attributes_mut().insert("units".into(), "rad".into());
        beam.attributes_mut().insert("frame".into(), "icrs".into());
        let beam_arr = beam
            .dimension_names(Some([
                "time_pointing",
                "antenna_name",
                "local_sky_dir_label",
            ]))
            .build(files, "/POINTING_BEAM")
            .unwrap();
        beam_arr.store_metadata().unwrap();
        if !beam_values.is_empty() {
            beam_arr.store_chunk(&[0, 0, 0], beam_values).unwrap();
        }
        group
    }

    fn beam_request(times: std::ops::RangeInclusive<f64>) -> PointingRequest {
        PointingRequest {
            partition: PartitionId(0),
            direction: PointingDirection::Beam,
            antennas: vec![AntennaId(0)],
            times,
            budget_bytes: 16 << 20,
        }
    }

    #[test]
    fn pointing_rejects_unsorted_and_nan_times_and_accepts_signed_zero() {
        let scratch = tempfile::tempdir().unwrap();
        let store = unpack_trial(scratch.path());
        let valid_beam = vec![0.1_f64; 3 * 5 * 2];

        write_pointing_xds(&store, &[20.0, 10.0, 30.0], &valid_beam);
        let obs = Msv4Observation::open(&store).unwrap();
        assert!(matches!(
            obs.pointing(&beam_request(10.0..=25.0)),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("finite and ascending")
        ));

        write_pointing_xds(&store, &[10.0, f64::NAN, 30.0], &valid_beam);
        assert!(matches!(
            obs.pointing(&beam_request(10.0..=25.0)),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("finite and ascending")
        ));

        write_pointing_xds(&store, &[-0.0, 0.0, 10.0], &valid_beam);
        let series = obs.pointing(&beam_request(0.0..=10.0)).unwrap();
        assert_eq!(series.antennas[&AntennaId(0)].times_s().len(), 3);
    }

    #[test]
    fn pointing_rejects_half_nan_and_infinite_directions_in_span_and_nearest() {
        let scratch = tempfile::tempdir().unwrap();
        let store = unpack_trial(scratch.path());

        // Half-NaN inside requested span.
        let mut beam = vec![f64::NAN; 2 * 5 * 2];
        beam[0] = 0.25;
        write_pointing_xds(&store, &[10.0, 20.0], &beam);
        let obs = Msv4Observation::open(&store).unwrap();
        assert!(matches!(
            obs.pointing(&beam_request(10.0..=20.0)),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("partially NaN or infinite")
        ));

        // Infinite direction in outward nearest search.
        let mut beam = vec![f64::NAN; 2 * 5 * 2];
        beam[0] = f64::INFINITY;
        beam[1] = 0.1;
        write_pointing_xds(&store, &[10.0, 20.0], &beam);
        assert!(matches!(
            obs.pointing(&beam_request(15.0..=20.0)),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("partially NaN or infinite")
        ));
    }

    #[test]
    fn pointing_rejects_wrong_time_dtype_and_validates_request_first_in_held_read() {
        let scratch = tempfile::tempdir().unwrap();
        let store = unpack_trial(scratch.path());
        let group = write_pointing_xds(&store, &[10.0, 20.0], &[0.1; 2 * 5 * 2]);
        let obs = Msv4Observation::open(&store).unwrap();

        #[cfg(unix)]
        {
            let bad = PointingRequest {
                direction: PointingDirection::Target,
                budget_bytes: 0,
                ..beam_request(10.0..=20.0)
            };
            assert!(matches!(
                obs.read_held_pointing(&bad),
                Err(ObservationError::Unsupported { .. })
            ));
        }

        let time_meta = group.join("time_pointing/zarr.json");
        let mut doc: serde_json::Value =
            serde_json::from_slice(&fs::read(&time_meta).unwrap()).unwrap();
        doc["data_type"] = json!("int64");
        doc["fill_value"] = json!(0);
        fs::write(&time_meta, serde_json::to_vec(&doc).unwrap()).unwrap();
        assert!(matches!(
            obs.pointing(&beam_request(10.0..=20.0)),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("int64")
        ));
    }
}
