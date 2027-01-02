// SPDX-License-Identifier: LGPL-3.0-or-later

//! Stateful `RegionManager` (`rg`) engine implementing all 22 CASA regionmanager methods.

use std::path::Path;

use casa_coordinates::CoordinateSystem;
use casa_core::RecordValue;
use casa_core::quanta::Quantity;
use casa_images::ImageError;

use super::crtf::{from_text, from_text_file};
use super::frombcs::{FromBcsOptions, from_bcs, selected_channels};
use super::records::{
    AbsRelMode, SLICER_DEFAULT_SENTINEL, adjust_wc_quantity, is_pixel_region, is_world_region,
    lc_slicer_record, wc_box_record, wc_compound_record, wc_concatenation_record,
    wc_polygon_record,
};
use super::table_io::{
    delete_from_table, from_file_to_record, from_record_to_table, from_table_to_record,
    names_in_table, to_file,
};

/// Stateful CASA `regionmanager` (`rg`) tool engine.
#[derive(Debug, Clone, Default)]
pub struct RegionManager {
    coords: Option<CoordinateSystem>,
    coords_record: Option<RecordValue>,
}

impl RegionManager {
    /// Construct a new `RegionManager` without attached default coordinates.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Clear default coordinate state (`rg.done`).
    pub fn done(&mut self) {
        self.coords = None;
        self.coords_record = None;
    }

    /// Set default coordinate system (`rg.setcoordinates`).
    ///
    /// # Errors
    ///
    /// Returns an error if `csys_record` cannot be parsed as a valid [`CoordinateSystem`].
    pub fn set_coordinates(&mut self, csys_record: RecordValue) -> Result<(), ImageError> {
        let coords = CoordinateSystem::from_record(&csys_record)?;
        self.coords = Some(coords);
        self.coords_record = Some(csys_record);
        Ok(())
    }

    /// Return the currently stored default coordinate system, if any.
    #[must_use]
    pub fn coordinates(&self) -> Option<&CoordinateSystem> {
        self.coords.as_ref()
    }

    /// Return CASA's string representation for numeric `absrel` code (`rg.absreltype`).
    #[must_use]
    pub fn abs_rel_type(value: i32) -> &'static str {
        AbsRelMode::name_for_code(value)
    }

    /// Return whether `region` is a pixel-coordinate region (`rg.ispixelregion`).
    pub fn is_pixel_region(region: &RecordValue) -> Result<bool, ImageError> {
        is_pixel_region(region)
    }

    /// Return whether `region` is a world-coordinate region (`rg.isworldregion`).
    pub fn is_world_region(region: &RecordValue) -> Result<bool, ImageError> {
        is_world_region(region)
    }

    /// Construct a pixel-coordinate `LCSlicer` box (`rg.box`).
    pub fn box_region(
        &self,
        blc: &[f64],
        trc: &[f64],
        inc: &[f64],
        absrel: &str,
        frac: bool,
        comment: &str,
    ) -> Result<RecordValue, ImageError> {
        let mode = AbsRelMode::parse(absrel)?;
        if blc.iter().chain(trc).chain(inc).any(|v| !v.is_finite()) {
            return Err(ImageError::InvalidMetadata(
                "box coordinates and increments must be finite".into(),
            ));
        }
        let blc_in = if blc.is_empty() { &[0.0][..] } else { blc };
        let trc_in = if trc.is_empty() { &[-1.0][..] } else { trc };
        let ndim = blc_in.len().max(trc_in.len()).max(inc.len()).max(1);
        let blc_single_default =
            !frac && mode == AbsRelMode::Abs && blc_in.len() == 1 && blc_in[0] < 0.0;
        let trc_single_default =
            !frac && mode == AbsRelMode::Abs && trc_in.len() == 1 && trc_in[0] < 0.0;

        let map_bound = |vals: &[f64], is_single_default: bool| -> Result<Vec<f32>, ImageError> {
            (0..ndim)
                .map(|i| {
                    let Some(&v) = vals.get(i) else {
                        return Ok(SLICER_DEFAULT_SENTINEL);
                    };
                    if is_single_default {
                        return Ok(SLICER_DEFAULT_SENTINEL);
                    }
                    let mapped = if mode == AbsRelMode::Abs && !frac {
                        (v + 1.0) as f32
                    } else {
                        v as f32
                    };
                    if !mapped.is_finite() {
                        return Err(ImageError::InvalidMetadata(
                            "box coordinate overflows f32".into(),
                        ));
                    }
                    Ok(mapped)
                })
                .collect()
        };
        let inc_vec: Vec<f32> = (0..ndim)
            .map(|i| {
                let mapped = inc.get(i).copied().unwrap_or(1.0) as f32;
                if !mapped.is_finite() {
                    return Err(ImageError::InvalidMetadata(
                        "box increment overflows f32".into(),
                    ));
                }
                Ok(mapped)
            })
            .collect::<Result<_, _>>()?;
        let blc_out = map_bound(blc_in, blc_single_default)?;
        let trc_out = map_bound(trc_in, trc_single_default)?;
        let flags = vec![frac; ndim];
        let ar = vec![mode as i32; ndim];
        Ok(lc_slicer_record(
            blc_out,
            trc_out,
            inc_vec,
            flags.clone(),
            flags,
            vec![false; ndim],
            ar.clone(),
            ar,
            comment,
        ))
    }

    /// Construct a world-coordinate `WCBox` (`rg.wbox`).
    pub fn wbox(
        &mut self,
        blc: &[Quantity],
        trc: &[Quantity],
        pixel_axes: &[i64],
        csys: Option<&RecordValue>,
        absrel: &[String],
        comment: &str,
    ) -> Result<RecordValue, ImageError> {
        let (system, rec) = self.resolve_coords(csys)?;
        let n_axes = blc.len().max(trc.len());
        let axes = resolve_pixel_axes(pixel_axes, n_axes, system.n_pixel_axes())?;
        if (!blc.is_empty() && blc.len() != axes.len())
            || (!trc.is_empty() && trc.len() != axes.len())
        {
            return Err(ImageError::InvalidMetadata(
                "WCBox blc, trc, and pixelaxes lengths must match".into(),
            ));
        }
        if absrel.len() > 1 && absrel.len() != axes.len() {
            return Err(ImageError::InvalidMetadata(format!(
                "WCBox absrel length ({}) must be 0, 1, or match pixelaxes length ({})",
                absrel.len(),
                axes.len()
            )));
        }
        if blc.iter().chain(trc).any(|q| !q.value().is_finite()) {
            return Err(ImageError::InvalidMetadata(
                "WCBox coordinates must be finite".into(),
            ));
        }
        let mut modes = Vec::with_capacity(axes.len());
        for i in 0..axes.len() {
            let mode = absrel
                .get(i)
                .or_else(|| absrel.first())
                .map(|s| AbsRelMode::parse(s))
                .transpose()?
                .unwrap_or(AbsRelMode::Abs);
            modes.push(mode);
        }
        let blc_pairs: Vec<(f64, String)> = if blc.is_empty() {
            vec![(0.0, "default".into()); axes.len()]
        } else {
            blc.iter()
                .zip(&modes)
                .map(|(q, &m)| adjust_wc_quantity(q, m))
                .collect()
        };
        let trc_pairs: Vec<(f64, String)> = if trc.is_empty() {
            vec![(0.0, "default".into()); axes.len()]
        } else {
            trc.iter()
                .zip(&modes)
                .map(|(q, &m)| adjust_wc_quantity(q, m))
                .collect()
        };
        let absrel_codes: Vec<i32> = modes.into_iter().map(|m| m as i32).collect();
        let out = wc_box_record(&blc_pairs, &trc_pairs, &axes, &absrel_codes, &rec, comment);
        self.cache_if_supplied(csys, system, rec);
        Ok(out)
    }

    /// Construct a world-coordinate `WCPolygon` (`rg.wpolygon`).
    pub fn wpolygon(
        &self,
        x: &[Quantity],
        y: &[Quantity],
        pixel_axes: &[i64],
        csys: Option<&RecordValue>,
        absrel: &str,
        comment: &str,
    ) -> Result<RecordValue, ImageError> {
        let (system, rec) = self.resolve_coords(csys)?;
        if x.len() != y.len() || x.len() < 3 {
            return Err(ImageError::InvalidMetadata(
                "wpolygon requires x and y vectors of equal length >= 3".into(),
            ));
        }
        let axes_vec = resolve_pixel_axes(pixel_axes, 2, system.n_pixel_axes())?;
        let [ax0, ax1] = axes_vec.as_slice() else {
            return Err(ImageError::InvalidMetadata(
                "WCPolygon - you must give 2 pixel axes".into(),
            ));
        };
        if ax0 == ax1 {
            return Err(ImageError::InvalidMetadata(
                "WCPolygon - you have specified the same pixel axis twice !".into(),
            ));
        }
        let axes = [*ax0, *ax1];
        let mode = AbsRelMode::parse(absrel)?;
        let convert_series = |qs: &[Quantity]| -> Result<(Vec<f64>, String), ImageError> {
            let target_unit = qs[0].unit().clone();
            let unit_name = target_unit.name().to_owned();
            let mut vals = Vec::with_capacity(qs.len());
            for q in qs {
                let mut v = if q.unit().name() == unit_name {
                    q.value()
                } else {
                    q.get_value_in(&target_unit)
                        .map_err(|err| ImageError::InvalidMetadata(err.to_string()))?
                };
                if !v.is_finite() {
                    return Err(ImageError::InvalidMetadata(
                        "WCPolygon coordinates must be finite".into(),
                    ));
                }
                if unit_name == "pix" && mode == AbsRelMode::Abs {
                    v += 1.0;
                }
                vals.push(v);
            }
            Ok((vals, unit_name))
        };
        let (xs, x_unit) = convert_series(x)?;
        let (ys, y_unit) = convert_series(y)?;
        Ok(wc_polygon_record(
            xs,
            &x_unit,
            ys,
            &y_unit,
            axes,
            mode as i32,
            &rec,
            comment,
        ))
    }

    /// Union of region records (`rg.makeunion`).
    pub fn make_union(regions: &[RecordValue], comment: &str) -> Result<RecordValue, ImageError> {
        wc_compound_record("WCUnion", regions, comment)
    }

    /// Intersection of region records (`rg.intersection`).
    pub fn intersection(regions: &[RecordValue], comment: &str) -> Result<RecordValue, ImageError> {
        wc_compound_record("WCIntersection", regions, comment)
    }

    /// Difference `region1 - region2` (`rg.difference`).
    pub fn difference(
        region1: &RecordValue,
        region2: &RecordValue,
        comment: &str,
    ) -> Result<RecordValue, ImageError> {
        wc_compound_record("WCDifference", &[region1.clone(), region2.clone()], comment)
    }

    /// Complement of a region (`rg.complement`).
    pub fn complement(region: &RecordValue, comment: &str) -> Result<RecordValue, ImageError> {
        wc_compound_record("WCComplement", std::slice::from_ref(region), comment)
    }

    /// Concatenation of `regions` along `box_region` (`rg.concatenation`).
    pub fn concatenation(
        box_region: &RecordValue,
        regions: &[RecordValue],
        comment: &str,
    ) -> Result<RecordValue, ImageError> {
        wc_concatenation_record(box_region, regions, comment)
    }

    /// Build a world region from box/chans/stokes/region (`rg.frombcs`).
    pub fn from_bcs(
        &mut self,
        csys: Option<&RecordValue>,
        shape: &[usize],
        options: &FromBcsOptions<'_>,
    ) -> Result<RecordValue, ImageError> {
        let (system, rec) = self.resolve_coords(csys)?;
        let out = from_bcs(&system, Some(&rec), shape, options)?;
        self.cache_if_supplied(csys, system, rec);
        Ok(out)
    }

    /// Parse inline CRTF text (`rg.fromtext`).
    pub fn from_text(
        &self,
        text: &str,
        shape: &[usize],
        csys: Option<&RecordValue>,
    ) -> Result<RecordValue, ImageError> {
        let (system, rec) = self.resolve_coords(csys)?;
        from_text(text, shape, &system, Some(&rec))
    }

    /// Parse a CRTF text file (`rg.fromtextfile`).
    pub fn from_text_file(
        &self,
        filename: &Path,
        shape: &[usize],
        csys: Option<&RecordValue>,
    ) -> Result<RecordValue, ImageError> {
        let (system, rec) = self.resolve_coords(csys)?;
        from_text_file(filename, shape, &system, Some(&rec))
    }

    /// Return zero-based selected channels for `specification` (`rg.selectedchannels`).
    pub fn selected_channels(
        &self,
        specification: &str,
        shape: &[usize],
    ) -> Result<Vec<i32>, ImageError> {
        let system = self.coords.as_ref().ok_or_else(|| {
            ImageError::InvalidMetadata(
                "CoordinateSystem must be set via setcoordinates before selectedchannels".into(),
            )
        })?;
        selected_channels(system, shape, specification)
    }

    /// Write a region record to an AipsIO region file (`rg.tofile`).
    pub fn to_file(filename: &Path, region: &RecordValue) -> Result<(), ImageError> {
        to_file(filename, region)
    }

    /// Read a region record from an AipsIO region file (`rg.fromfiletorecord`).
    pub fn from_file_to_record(
        filename: &Path,
        region_name: Option<&str>,
    ) -> Result<RecordValue, ImageError> {
        from_file_to_record(filename, region_name)
    }

    /// List region/mask names stored in `tablename` (`rg.namesintable`).
    pub fn names_in_table(tablename: &Path) -> Result<Vec<String>, ImageError> {
        names_in_table(tablename)
    }

    /// Store `region` in `tablename` (`rg.fromrecordtotable`).
    pub fn from_record_to_table(
        tablename: &Path,
        region_name: &str,
        region: &RecordValue,
        as_mask: bool,
    ) -> Result<String, ImageError> {
        from_record_to_table(tablename, region_name, region, as_mask)
    }

    /// Read a named region from `tablename` (`rg.fromtabletorecord`).
    pub fn from_table_to_record(
        tablename: &Path,
        region_name: &str,
    ) -> Result<Option<RecordValue>, ImageError> {
        from_table_to_record(tablename, region_name)
    }

    /// Delete a named region from `tablename` (`rg.deletefromtable`).
    pub fn delete_from_table(tablename: &Path, region_name: &str) -> Result<bool, ImageError> {
        delete_from_table(tablename, region_name)
    }

    fn resolve_coords(
        &self,
        csys: Option<&RecordValue>,
    ) -> Result<(CoordinateSystem, RecordValue), ImageError> {
        if let Some(rec) = csys.filter(|r| !r.is_empty()) {
            let sys = CoordinateSystem::from_record(rec)?;
            return Ok((sys, rec.clone()));
        }
        if let (Some(sys), Some(rec)) = (&self.coords, &self.coords_record) {
            return Ok((sys.clone(), rec.clone()));
        }
        Err(ImageError::InvalidMetadata(
            "CoordinateSystem record is empty and no default coordinates are set".into(),
        ))
    }

    fn cache_if_supplied(
        &mut self,
        csys: Option<&RecordValue>,
        system: CoordinateSystem,
        rec: RecordValue,
    ) {
        if csys.is_some_and(|r| !r.is_empty()) {
            self.coords = Some(system);
            self.coords_record = Some(rec);
        }
    }
}

fn resolve_pixel_axes(
    pixel_axes: &[i64],
    wanted: usize,
    ndim: usize,
) -> Result<Vec<usize>, ImageError> {
    if pixel_axes.is_empty() || pixel_axes == [-1] {
        let n = if wanted > 0 { wanted } else { ndim };
        if n > ndim {
            return Err(ImageError::ShapeMismatch {
                expected: vec![ndim],
                got: vec![n],
            });
        }
        return Ok((0..n).collect());
    }
    let mut axes = Vec::with_capacity(pixel_axes.len());
    for &ax in pixel_axes {
        let u = usize::try_from(ax).map_err(|_| {
            ImageError::InvalidMetadata(format!("negative pixel axis {ax} in region"))
        })?;
        if u >= ndim {
            return Err(ImageError::InvalidMetadata(format!(
                "pixel axis {u} out of bounds for {ndim}-D coordinate system"
            )));
        }
        axes.push(u);
    }
    Ok(axes)
}
