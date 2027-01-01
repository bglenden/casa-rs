// SPDX-License-Identifier: LGPL-3.0-or-later
//! A dataset's `pointing_xds`, as XRADIO's converter writes it from MSv2
//! `POINTING`: `POINTING_BEAM[time_pointing, antenna_name,
//! local_sky_dir_label]`, NaN where an antenna has no sample at a time. Each
//! sample's direction is its polynomial evaluated at its own time: XRADIO
//! keeps one term (`n_polynomial` of one) and defines no origin for more, so
//! the converter reports further terms as a loss. MSv4 states no interval
//! per sample.

use std::sync::Arc;

use casa_core::measures::{EpochView, MjdHighPrec};
use casa_observation::{AntennaEntry, AntennaId, ObservationError, PointingSeries};
use ndarray::ArrayView1;
use serde_json::json;
use zarrs::array::ArraySubset;
use zarrs::filesystem::FilesystemStore;

use super::{
    ArraySpec, canonical_time, codecs, coordinate, create_array, create_group, request_error,
    storage, strings,
};
use crate::observation_io::Msv4Codec;
use crate::observation_io::msv4::metadata::{UNIX_EPOCH_MJD, has_node, time_attributes};
use crate::observation_io::msv4::pointing::POINTING_FRAMES;

/// Pointing times per chunk of `POINTING_BEAM`, and per write.
pub(super) const CHUNK_TIMES: usize = 4096;

/// The series' samples of `antennas` (each with its catalogue id), with
/// times in `scale` from `origin`, as `path`; nothing when no antenna has a
/// sample. Of several samples of one antenna at one time the first is kept
/// (the converter reports the others as a loss). Written a chunk of times at
/// a time, so the values held are one chunk's.
pub(super) fn write_pointing(
    store: &Arc<FilesystemStore>,
    path: &str,
    antennas: &[(AntennaId, &AntennaEntry)],
    series: &PointingSeries,
    scale: casa_core::measures::EpochRef,
    origin: MjdHighPrec,
) -> Result<(), ObservationError> {
    let columns: Vec<_> = antennas
        .iter()
        .filter_map(|(id, entry)| series.antennas.get(id).map(|samples| (*entry, samples)))
        .filter(|(_, samples)| !samples.times_s().is_empty())
        .collect();
    if columns.is_empty() {
        return Ok(());
    }
    if has_node(store, path)? {
        return Err(request_error("pointing_xds was already written"));
    }
    let frame = POINTING_FRAMES
        .iter()
        .find(|(_, frame)| *frame == series.frame)
        .map(|(name, _)| *name)
        .ok_or(ObservationError::Unsupported {
            what: "writing MSv4 pointing in a frame other than J2000, ICRS or AZELGEO",
        })?;
    // XRADIO's schema types the axis by its name. Validate the time scale
    // before creating any group on disk.
    let mut time = time_attributes(scale)?;
    time.insert("type".into(), "time_pointing".into());
    // Canonicalize -0.0 to +0.0 so AntennaPointing's `<` ordering agrees with
    // `total_cmp` and bit equality; otherwise `[+0.0, -0.0, ...]` stalls.
    let mut times: Vec<f64> = columns
        .iter()
        .flat_map(|(_, samples)| samples.times_s().iter().copied().map(canonical_time))
        .collect();
    times.sort_by(f64::total_cmp);
    times.dedup_by(|next, kept| next.to_bits() == kept.to_bits());
    let view = EpochView::new(scale, origin, ArrayView1::from(&times[..]));
    let unix = MjdHighPrec::new(UNIX_EPOCH_MJD, 0.0);
    let unix_times: Vec<f64> = (0..times.len())
        .map(|index| view.seconds_since(index, unix))
        .collect();
    if unix_times.iter().any(|seconds| !seconds.is_finite()) {
        return Err(request_error("pointing timestamps are not finite"));
    }
    let buffer_len = times
        .len()
        .min(CHUNK_TIMES)
        .checked_mul(columns.len())
        .and_then(|n| n.checked_mul(2))
        .ok_or_else(|| request_error("pointing chunk buffer size overflows usize"))?;
    create_group(store, path, json!({"type": "pointing"}))?;
    coordinate(
        store,
        &format!("{path}/time_pointing"),
        json!("float64"),
        json!("NaN"),
        "time_pointing",
        &unix_times,
        serde_json::Value::Object(time),
    )?;
    let names: Vec<String> = columns
        .iter()
        .map(|(entry, _)| entry.name.clone())
        .collect();
    strings(
        store,
        &format!("{path}/antenna_name"),
        &[names.len() as u64],
        &["antenna_name"],
        &names,
    )?;
    // XRADIO labels a pointing direction's axes az and alt in every frame.
    strings(
        store,
        &format!("{path}/local_sky_dir_label"),
        &[2],
        &["local_sky_dir_label"],
        &["az", "alt"].map(String::from),
    )?;
    let shape = [times.len() as u64, names.len() as u64, 2];
    let chunks = [times.len().clamp(1, CHUNK_TIMES) as u64, shape[1], 2];
    let array = create_array(
        store,
        &format!("{path}/POINTING_BEAM"),
        ArraySpec {
            shape: &shape,
            chunks: &chunks,
            data_type: json!("float64"),
            codecs: codecs(Msv4Codec::Zstd, 8),
            fill: json!("NaN"),
            dimensions: &["time_pointing", "antenna_name", "local_sky_dir_label"],
            attributes: json!({"type": "sky_coord", "units": "rad", "frame": frame}),
        },
    )?;
    let options = super::super::codec_options();
    // Each antenna's next sample, as the chunks advance through the times.
    let mut next = vec![0_usize; columns.len()];
    let mut values = Vec::with_capacity(buffer_len);
    for (block, block_times) in times.chunks(CHUNK_TIMES).enumerate() {
        values.clear();
        values.resize(block_times.len() * columns.len() * 2, f64::NAN);
        for (column, (_, samples)) in columns.iter().enumerate() {
            let own = samples.times_s();
            for (row, time) in block_times.iter().enumerate() {
                if next[column] < own.len()
                    && canonical_time(own[next[column]]).to_bits() == time.to_bits()
                {
                    let start = (row * columns.len() + column) * 2;
                    values[start..start + 2]
                        .copy_from_slice(&samples.direction_at(next[column], *time));
                    // Later samples at the same time are not held.
                    while next[column] < own.len()
                        && canonical_time(own[next[column]]).to_bits() == time.to_bits()
                    {
                        next[column] += 1;
                    }
                }
            }
        }
        let first = (block * CHUNK_TIMES) as u64;
        let subset = ArraySubset::new_with_ranges(&[
            first..first + block_times.len() as u64,
            0..shape[1],
            0..2,
        ]);
        array
            .store_array_subset_opt(&subset, &values, &options)
            .map_err(storage)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::position::MPosition;
    use casa_core::measures::{EpochRef, MjdHighPrec};
    use casa_core::quanta::Quantity;
    use casa_observation::AntennaPointing;
    use zarrs::array::Array;

    use super::*;

    fn antenna(name: &str) -> AntennaEntry {
        AntennaEntry {
            name: name.to_string(),
            station: "S0".to_string(),
            position: MPosition::new_itrf(1.0, 2.0, 3.0),
            mount: "ALT-AZ".to_string(),
            dish_diameter: Quantity::new(12.0, "m").expect("m"),
            flagged: None,
        }
    }

    #[test]
    fn signed_zero_samples_do_not_drop_subsequent_pointing_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(FilesystemStore::new(dir.path()).expect("store"));
        let a0 = antenna("A0");
        let a1 = antenna("A1");
        let antennas = [(AntennaId(0), &a0), (AntennaId(1), &a1)];
        let p0 = AntennaPointing::new(
            vec![0.0, -0.0, 10.0, 20.0],
            None,
            vec![0.0, -0.0, 10.0, 20.0],
            1,
            vec![0.1, 0.2, 9.9, 9.9, 0.3, 0.4, 0.5, 0.6],
        )
        .expect("p0");
        let p1 = AntennaPointing::new(
            vec![-0.0, 20.0],
            None,
            vec![-0.0, 20.0],
            1,
            vec![1.1, 1.2, 1.5, 1.6],
        )
        .expect("p1");
        let series = PointingSeries {
            frame: DirectionRef::J2000,
            terms: 1,
            antennas: BTreeMap::from([(AntennaId(0), p0), (AntennaId(1), p1)]),
            store_has_pointing: true,
        };
        let origin = MjdHighPrec::new(UNIX_EPOCH_MJD, 0.0);
        write_pointing(
            &store,
            "/pointing_xds",
            &antennas,
            &series,
            EpochRef::UTC,
            origin,
        )
        .expect("write");

        let times: Vec<f64> = Array::open(store.clone(), "/pointing_xds/time_pointing")
            .expect("time")
            .retrieve_array_subset(&ArraySubset::new_with_shape(vec![3]))
            .expect("read times");
        assert_eq!(times, vec![0.0, 10.0, 20.0]);

        let beam: Vec<f64> = Array::open(store.clone(), "/pointing_xds/POINTING_BEAM")
            .expect("beam")
            .retrieve_array_subset(&ArraySubset::new_with_shape(vec![3, 2, 2]))
            .expect("read beam");
        // Row 0 (t=0): a0 kept first sample [0.1, 0.2], a1 has [1.1, 1.2].
        assert_eq!(&beam[0..4], &[0.1, 0.2, 1.1, 1.2]);
        // Row 1 (t=10): a0 must still be [0.3, 0.4] (not NaN!), a1 has NaN.
        assert_eq!(&beam[4..6], &[0.3, 0.4]);
        assert!(beam[6].is_nan() && beam[7].is_nan());
        // Row 2 (t=20): both antennas present.
        assert_eq!(&beam[8..12], &[0.5, 0.6, 1.5, 1.6]);

        // Writing pointing_xds twice must be refused.
        assert!(matches!(
            write_pointing(
                &store,
                "/pointing_xds",
                &antennas,
                &series,
                EpochRef::UTC,
                origin
            ),
            Err(ObservationError::InvalidRequest { .. })
        ));
    }

    #[test]
    fn non_utc_pointing_fails_before_creating_group() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(FilesystemStore::new(dir.path()).expect("store"));
        let a0 = antenna("A0");
        let antennas = [(AntennaId(0), &a0)];
        let p0 = AntennaPointing::new(vec![0.0], None, vec![0.0], 1, vec![0.1, 0.2]).expect("p0");
        let series = PointingSeries {
            frame: DirectionRef::J2000,
            terms: 1,
            antennas: BTreeMap::from([(AntennaId(0), p0)]),
            store_has_pointing: true,
        };
        let err = write_pointing(
            &store,
            "/pointing_xds",
            &antennas,
            &series,
            EpochRef::TAI,
            MjdHighPrec::new(UNIX_EPOCH_MJD, 0.0),
        );
        assert!(matches!(err, Err(ObservationError::Unsupported { .. })));
        assert!(!dir.path().join("pointing_xds").exists());
    }
}
