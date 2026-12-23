// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) enum IonosphereAntennaSpectrum {
    Linear {
        delay_cs: Vec<(f32, f32)>,
        rot_sc: Vec<(f32, f32)>,
    },
    Circular {
        receptor_cs: Vec<[(f32, f32); 2]>,
    },
}

impl IonosphereAntennaSpectrum {
    fn byte_len(&self) -> usize {
        match self {
            Self::Linear { delay_cs, rot_sc } => {
                delay_cs.len() * std::mem::size_of::<(f32, f32)>()
                    + rot_sc.len() * std::mem::size_of::<(f32, f32)>()
            }
            Self::Circular { receptor_cs } => {
                receptor_cs.len() * std::mem::size_of::<[(f32, f32); 2]>()
            }
        }
    }
}

pub(super) struct PositionAngleAntennaSpectrum {
    pub(super) sc: Vec<(f32, f32)>,
    pub(super) flagged: Vec<bool>,
    pub(super) all_valid: bool,
}

impl PositionAngleAntennaSpectrum {
    fn byte_len(&self) -> usize {
        self.sc.len() * std::mem::size_of::<(f32, f32)>() + self.flagged.len()
    }
}

pub(super) struct CachedPositionAngleSpectrum {
    source: Arc<CalibrationGrid>,
    spectrum: Arc<PositionAngleAntennaSpectrum>,
}

/// `(grid_ptr, data_spw_id, cal_spw_id, nchan, mode_bits, data_freq_lo_bits, data_freq_hi_bits)`
/// where `mode_bits` packs `forward` (bit 0) and `linear_freq` (bit 1).
pub(super) type PositionAngleSpectrumKey = (usize, i32, i32, usize, u8, u64, u64);

/// `(table_ptr, data_spw_id, field_id, antenna, time_bits, mode_bits, tec_bits, height_bits)`
/// where `mode_bits` packs `forward` (bit 0) and `circular` (bit 1).
type IonosphereSpectrumKey = (usize, i32, i32, i32, u64, u8, u64, u64);

pub(super) struct CachedMaterializedGrid {
    source: Arc<CalibrationGrid>,
    materialized: Arc<CalibrationGrid>,
}

#[derive(Default)]
pub(crate) struct RowGeometryCache {
    pub(super) elevations: HashMap<RowGeometryKey, f64>,
    pub(super) projected_offsets: HashMap<ProjectedOffsetKey, [f64; 3]>,
    pub(super) materialized_grids: HashMap<MaterializedGridKey, CachedMaterializedGrid>,
    pub(super) bandpass_power: bandpass::PowerCache,
    pub(super) ordered_gains: ordered_gain::Cache,
    pub(super) calibration_lookups: HashMap<CalibrationLookupKey, Option<fields::GridAtTime>>,
    pub(super) transient_lookups: HashMap<CalibrationLookupKey, Option<fields::GridAtTime>>,
    pub(super) transient_frequency_grids: HashMap<MaterializedGridKey, CachedMaterializedGrid>,
    pub(super) transient_time: Option<u64>,
    pub(super) additive_matrices: HashMap<(usize, i32), additive::CachedMatrix>,
    pub(super) last_elevation_context: Option<RowGeometryContextKey>,
    pub(super) last_elevations: Vec<Option<f64>>,
    pub(super) last_projected_context: Option<RowGeometryContextKey>,
    pub(super) last_projected_offsets: Vec<Option<LastProjectedOffset>>,
    pub(super) parallactic_angles: HashMap<(u64, i32, i32, i32, i32), f64>,
    pub(super) ionosphere_fields: HashMap<(u64, i32, i32, u64), f64>,
    pub(super) ionosphere_spectra: HashMap<IonosphereSpectrumKey, Arc<IonosphereAntennaSpectrum>>,
    pub(super) position_angle_spectra:
        HashMap<PositionAngleSpectrumKey, CachedPositionAngleSpectrum>,
}

// Bounded per-worker caches: cover a full active timestamp across antennas and
// spectral windows while keeping pooled memory to a few tens of MB even on
// wide spectral-line datasets.
const BOUNDED_GEOMETRY_CACHE_CAP: usize = 16_384;
const BOUNDED_GRID_CACHE_CAP: usize = 2_048;
const BOUNDED_IONOSPHERE_SPECTRUM_CAP: usize = 4_096;
const BOUNDED_IONOSPHERE_SPECTRUM_MAX_BYTES: usize = 24 * 1024 * 1024;

#[derive(Default)]
pub(super) struct GeometryCachePool(std::sync::Mutex<Vec<RowGeometryCache>>);

impl GeometryCachePool {
    pub(super) fn checkout(&self) -> PooledGeometryCache<'_> {
        let cache = self
            .0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .pop()
            .unwrap_or_default();
        PooledGeometryCache {
            pool: self,
            cache: Some(cache),
        }
    }
}

pub(super) struct PooledGeometryCache<'a> {
    pool: &'a GeometryCachePool,
    cache: Option<RowGeometryCache>,
}

impl std::ops::Deref for PooledGeometryCache<'_> {
    type Target = RowGeometryCache;

    fn deref(&self) -> &Self::Target {
        self.cache.as_ref().expect("cache present until drop")
    }
}

impl std::ops::DerefMut for PooledGeometryCache<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.cache.as_mut().expect("cache present until drop")
    }
}

impl Drop for PooledGeometryCache<'_> {
    fn drop(&mut self) {
        if let Some(cache) = self.cache.take() {
            self.pool
                .0
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(cache);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct RowGeometryKey {
    pub(super) time_bits: u64,
    pub(super) field_id: i32,
    pub(super) antenna_id: i32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct RowGeometryContextKey {
    pub(super) time_bits: u64,
    pub(super) field_id: i32,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct LastProjectedOffset {
    pub(super) offset_bits: [u64; 3],
    pub(super) uvw: [f64; 3],
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct ProjectedOffsetKey {
    pub(super) row: RowGeometryKey,
    pub(super) offset_bits: [u64; 3],
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct MaterializedGridKey {
    pub(super) row: RowGeometryKey,
    pub(super) kind: u8,
    pub(super) data_spw_id: i32,
    pub(super) grid_id: usize,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct CalibrationLookupKey {
    pub(super) table_index: usize,
    pub(super) field_id: i32,
    pub(super) spw_id: i32,
    pub(super) antenna_id: i32,
    pub(super) time_bits: u64,
    pub(super) interp: u8,
    pub(super) observation_id: i32,
    pub(super) scan_number: i32,
    pub(super) data_spw_id: i32,
}

impl RowGeometryCache {
    pub(super) fn elevation(
        &mut self,
        engine: &MsCalEngine,
        time_seconds: f64,
        field_id: i32,
        antenna_id: i32,
    ) -> MsResult<f64> {
        let key = RowGeometryKey::new(time_seconds, field_id, antenna_id);
        let context = RowGeometryContextKey::new(time_seconds, field_id);
        if let Ok(antenna_index) = usize::try_from(antenna_id) {
            if self.last_elevation_context == Some(context) {
                if let Some(Some(elevation)) = self.last_elevations.get(antenna_index) {
                    return Ok(*elevation);
                }
            } else {
                self.last_elevation_context = Some(context);
                self.last_elevations.clear();
            }
            if let Some(elevation) = self.elevations.get(&key).copied() {
                self.remember_last_elevation(antenna_index, elevation);
                return Ok(elevation);
            }
        } else if let Some(elevation) = self.elevations.get(&key) {
            return Ok(*elevation);
        }
        let (_az, elevation) = engine.azel(
            time_seconds,
            usize::try_from(field_id).unwrap_or(usize::MAX),
            usize::try_from(antenna_id).unwrap_or(usize::MAX),
        )?;
        if self.elevations.len() >= BOUNDED_GEOMETRY_CACHE_CAP {
            self.elevations.clear();
        }
        self.elevations.insert(key, elevation);
        if let Ok(antenna_index) = usize::try_from(antenna_id) {
            self.remember_last_elevation(antenna_index, elevation);
        }
        Ok(elevation)
    }

    pub(super) fn project_itrf_offset_to_uvw(
        &mut self,
        engine: &MsCalEngine,
        time_seconds: f64,
        field_id: i32,
        antenna_id: i32,
        offset_m: [f64; 3],
    ) -> MsResult<[f64; 3]> {
        let offset_bits = [
            offset_m[0].to_bits(),
            offset_m[1].to_bits(),
            offset_m[2].to_bits(),
        ];
        let key = ProjectedOffsetKey {
            row: RowGeometryKey::new(time_seconds, field_id, antenna_id),
            offset_bits,
        };
        let context = RowGeometryContextKey::new(time_seconds, field_id);
        if let Ok(antenna_index) = usize::try_from(antenna_id) {
            if self.last_projected_context == Some(context) {
                if let Some(Some(projected)) = self.last_projected_offsets.get(antenna_index)
                    && projected.offset_bits == offset_bits
                {
                    return Ok(projected.uvw);
                }
            } else {
                self.last_projected_context = Some(context);
                self.last_projected_offsets.clear();
            }
            if let Some(uvw) = self.projected_offsets.get(&key).copied() {
                self.remember_last_projected_offset(antenna_index, offset_bits, uvw);
                return Ok(uvw);
            }
        } else if let Some(uvw) = self.projected_offsets.get(&key) {
            return Ok(*uvw);
        }
        let uvw = engine.project_itrf_offset_to_uvw(
            time_seconds,
            usize::try_from(field_id).unwrap_or(usize::MAX),
            usize::try_from(antenna_id).unwrap_or(usize::MAX),
            offset_m,
        )?;
        if self.projected_offsets.len() >= BOUNDED_GEOMETRY_CACHE_CAP {
            self.projected_offsets.clear();
        }
        self.projected_offsets.insert(key, uvw);
        if let Ok(antenna_index) = usize::try_from(antenna_id) {
            self.remember_last_projected_offset(antenna_index, offset_bits, uvw);
        }
        Ok(uvw)
    }

    fn remember_last_elevation(&mut self, antenna_index: usize, elevation: f64) {
        if self.last_elevations.len() <= antenna_index {
            self.last_elevations.resize(antenna_index + 1, None);
        }
        self.last_elevations[antenna_index] = Some(elevation);
    }

    pub(super) fn remember_last_projected_offset(
        &mut self,
        antenna_index: usize,
        offset_bits: [u64; 3],
        uvw: [f64; 3],
    ) {
        if self.last_projected_offsets.len() <= antenna_index {
            self.last_projected_offsets.resize(antenna_index + 1, None);
        }
        self.last_projected_offsets[antenna_index] = Some(LastProjectedOffset { offset_bits, uvw });
    }

    pub(super) fn materialized_grid(
        &self,
        key: MaterializedGridKey,
        source: &Arc<CalibrationGrid>,
        transient: bool,
    ) -> Option<Arc<CalibrationGrid>> {
        let map = if transient {
            &self.transient_frequency_grids
        } else {
            &self.materialized_grids
        };
        map.get(&key)
            .filter(|entry| Arc::ptr_eq(&entry.source, source))
            .map(|entry| Arc::clone(&entry.materialized))
    }

    pub(super) fn insert_materialized_grid(
        &mut self,
        key: MaterializedGridKey,
        source: Arc<CalibrationGrid>,
        materialized: Arc<CalibrationGrid>,
        transient: bool,
    ) {
        let map = if transient {
            &mut self.transient_frequency_grids
        } else {
            &mut self.materialized_grids
        };
        if map.len() >= BOUNDED_GRID_CACHE_CAP {
            map.clear();
        }
        map.insert(
            key,
            CachedMaterializedGrid {
                source,
                materialized,
            },
        );
    }

    pub(super) fn calibration_lookup<F>(
        &mut self,
        key: CalibrationLookupKey,
        transient_time: Option<u64>,
        load: F,
    ) -> Result<Option<fields::GridAtTime>, ApplyExecutionError>
    where
        F: FnOnce() -> Result<Option<fields::GridAtTime>, ApplyExecutionError>,
    {
        let lookups = if let Some(time) = transient_time {
            if self.transient_time != Some(time) {
                self.transient_frequency_grids.clear();
                self.transient_lookups.clear();
                self.transient_time = Some(time);
            }
            &mut self.transient_lookups
        } else {
            &mut self.calibration_lookups
        };
        if let Some(grid) = lookups.get(&key) {
            return Ok(grid.clone());
        }
        let grid = load()?;
        if transient_time.is_none() && lookups.len() >= BOUNDED_GRID_CACHE_CAP {
            lookups.clear();
        }
        lookups.insert(key, grid.clone());
        Ok(grid)
    }

    pub(super) fn parallactic_angle<E>(
        &mut self,
        key: (u64, i32, i32, i32, i32),
        compute: impl FnOnce() -> Result<f64, E>,
    ) -> Result<f64, E> {
        if let Some(&angle) = self.parallactic_angles.get(&key) {
            return Ok(angle);
        }
        let angle = compute()?;
        if self.parallactic_angles.len() >= BOUNDED_GEOMETRY_CACHE_CAP {
            self.parallactic_angles.clear();
        }
        self.parallactic_angles.insert(key, angle);
        Ok(angle)
    }

    pub(super) fn ionosphere_field<E>(
        &mut self,
        key: (u64, i32, i32, u64),
        compute: impl FnOnce() -> Result<f64, E>,
    ) -> Result<f64, E> {
        if let Some(&field) = self.ionosphere_fields.get(&key) {
            return Ok(field);
        }
        let field = compute()?;
        if self.ionosphere_fields.len() >= BOUNDED_GEOMETRY_CACHE_CAP {
            self.ionosphere_fields.clear();
        }
        self.ionosphere_fields.insert(key, field);
        Ok(field)
    }

    pub(super) fn ionosphere_spectrum<E>(
        &mut self,
        key: IonosphereSpectrumKey,
        compute: impl FnOnce() -> Result<IonosphereAntennaSpectrum, E>,
    ) -> Result<Arc<IonosphereAntennaSpectrum>, E> {
        if let Some(spec) = self.ionosphere_spectra.get(&key) {
            return Ok(Arc::clone(spec));
        }
        let spec = Arc::new(compute()?);
        let entry_bytes = spec.byte_len().max(1);
        let cap = (BOUNDED_IONOSPHERE_SPECTRUM_MAX_BYTES / entry_bytes)
            .clamp(256, BOUNDED_IONOSPHERE_SPECTRUM_CAP);
        if self.ionosphere_spectra.len() >= cap {
            self.ionosphere_spectra.clear();
        }
        self.ionosphere_spectra.insert(key, Arc::clone(&spec));
        Ok(spec)
    }

    pub(super) fn position_angle_spectrum<E>(
        &mut self,
        key: PositionAngleSpectrumKey,
        source: &Arc<CalibrationGrid>,
        compute: impl FnOnce() -> Result<PositionAngleAntennaSpectrum, E>,
    ) -> Result<Arc<PositionAngleAntennaSpectrum>, E> {
        if let Some(entry) = self.position_angle_spectra.get(&key)
            && Arc::ptr_eq(&entry.source, source)
        {
            return Ok(Arc::clone(&entry.spectrum));
        }
        let spectrum = Arc::new(compute()?);
        let entry_bytes = spectrum.byte_len().max(1);
        let cap = (BOUNDED_IONOSPHERE_SPECTRUM_MAX_BYTES / entry_bytes)
            .clamp(256, BOUNDED_IONOSPHERE_SPECTRUM_CAP);
        if self.position_angle_spectra.len() >= cap {
            self.position_angle_spectra.clear();
        }
        self.position_angle_spectra.insert(
            key,
            CachedPositionAngleSpectrum {
                source: Arc::clone(source),
                spectrum: Arc::clone(&spectrum),
            },
        );
        Ok(spectrum)
    }
}

impl RowGeometryKey {
    pub(super) fn new(time_seconds: f64, field_id: i32, antenna_id: i32) -> Self {
        Self {
            time_bits: time_seconds.to_bits(),
            field_id,
            antenna_id,
        }
    }
}

impl RowGeometryContextKey {
    fn new(time_seconds: f64, field_id: i32) -> Self {
        Self {
            time_bits: time_seconds.to_bits(),
            field_id,
        }
    }
}

pub(super) fn materialized_grid_key(
    grid: &Arc<CalibrationGrid>,
    field_id: i32,
    antenna_id: i32,
    time_seconds: f64,
    data_spw_id: i32,
    cal_ref_frequency_hz: f64,
) -> Option<MaterializedGridKey> {
    match grid.as_ref() {
        CalibrationGrid::Antpos(_) => {
            Some((1, RowGeometryKey::new(time_seconds, field_id, antenna_id)))
        }
        CalibrationGrid::GainCurve(_) => {
            Some((2, RowGeometryKey::new(time_seconds, field_id, antenna_id)))
        }
        CalibrationGrid::Opacity(_) | CalibrationGrid::SpectralOpacity(_) => {
            Some((3, RowGeometryKey::new(time_seconds, field_id, antenna_id)))
        }
        // A K grid's materialization depends only on the grid, the data
        // window and the reference frequency, not on the row.
        // `CachedMaterializedGrid` retains the source `Arc` so `grid_id`
        // cannot alias a freed allocation even when `calibration_lookups`
        // clears.
        CalibrationGrid::Delay(_) => Some((5, RowGeometryKey::new(cal_ref_frequency_hz, -1, -1))),
        _ => None,
    }
    .map(|(kind, row)| MaterializedGridKey {
        row,
        kind,
        data_spw_id,
        grid_id: Arc::as_ptr(grid) as usize,
    })
}

pub(super) fn calibration_lookup_key(
    table_index: usize,
    field_id: i32,
    spw_id: i32,
    antenna_id: i32,
    time_seconds: f64,
    interp: ApplyInterpolationMode,
) -> CalibrationLookupKey {
    CalibrationLookupKey {
        table_index,
        field_id,
        spw_id,
        antenna_id,
        time_bits: time_seconds.to_bits(),
        observation_id: -1,
        scan_number: -1,
        data_spw_id: -1,
        interp: match interp {
            ApplyInterpolationMode::Nearest => 1,
            ApplyInterpolationMode::Linear => 2,
            ApplyInterpolationMode::NearestLinear => 3,
            ApplyInterpolationMode::Casa { .. } => 4,
            ApplyInterpolationMode::Invalid => 0,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delay_grid(delay_ns: f32) -> Arc<CalibrationGrid> {
        Arc::new(CalibrationGrid::Delay(DelayGrid {
            receptor_count: 1,
            channel_count: 1,
            values_ns: ArrayD::from_shape_vec(IxDyn(&[1, 1]).f(), vec![delay_ns]).unwrap(),
            flags: ArrayD::from_shape_vec(IxDyn(&[1, 1]).f(), vec![false]).unwrap(),
        }))
    }

    #[test]
    fn materialized_grid_cache_prevents_pointer_reuse_after_lookup_clear() {
        let mut cache = RowGeometryCache::default();
        let original = delay_grid(1.5);
        let weak_original = Arc::downgrade(&original);
        let materialized = delay_grid(99.0);
        let orig_key =
            materialized_grid_key(&original, -1, -1, 0.0, 0, 1.0e9).expect("delay cache key");
        let lookup_key = calibration_lookup_key(0, 0, 0, 0, 0.0, ApplyInterpolationMode::Nearest);
        cache
            .calibration_lookup(lookup_key, None, || {
                Ok(Some(fields::GridAtTime {
                    grid: Arc::clone(&original),
                    interpolated: false,
                }))
            })
            .unwrap();
        cache.insert_materialized_grid(
            orig_key,
            Arc::clone(&original),
            Arc::clone(&materialized),
            false,
        );
        // Drop the local caller handle, then force `calibration_lookups` to clear.
        let original_addr = Arc::as_ptr(&original);
        drop(original);
        for i in 1..=(BOUNDED_GRID_CACHE_CAP + 8) {
            let key = calibration_lookup_key(
                0,
                0,
                0,
                i as i32,
                i as f64,
                ApplyInterpolationMode::Nearest,
            );
            let filler = delay_grid(i as f32);
            cache
                .calibration_lookup(key, None, || {
                    Ok(Some(fields::GridAtTime {
                        grid: filler,
                        interpolated: false,
                    }))
                })
                .unwrap();
        }
        // `CachedMaterializedGrid` keeps the original source `Arc` alive so no
        // new allocation can reuse its address and hit the stale entry.
        let pinned = weak_original
            .upgrade()
            .expect("source Arc must stay pinned by CachedMaterializedGrid");
        assert_eq!(Arc::as_ptr(&pinned), original_addr);
        assert!(Arc::ptr_eq(
            &cache
                .materialized_grid(orig_key, &pinned, false)
                .expect("original entry remains valid"),
            &materialized,
        ));
        for i in 0..64 {
            let fresh = delay_grid(100.0 + i as f32);
            let fresh_key =
                materialized_grid_key(&fresh, -1, -1, 0.0, 0, 1.0e9).expect("fresh delay key");
            assert!(
                cache.materialized_grid(fresh_key, &fresh, false).is_none(),
                "distinct source Arc must never alias cached materialized entry"
            );
        }
    }
}
