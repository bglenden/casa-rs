// SPDX-License-Identifier: LGPL-3.0-or-later
//! Plan physical archive identities and replay admitted scientific acquisitions.

use std::collections::BTreeMap;

use casa_core::{
    Complex32,
    measures::MEpoch,
    measures::{EpochRef, MPosition, baseline::UvwFrame},
};
use casa_observation::ObservationError;

use super::bdf::{BdfBatch, BdfError, BdfIntegration, BdfPlan};
use super::flags::{Mask, OnlineFlags};
use super::metadata::{ArchiveMetadata, MainEntry};
use super::{Result, invalid, storage, unsupported};

const NS_S: f64 = 1e-9;

pub(super) struct Plan {
    pub(super) files: Vec<BdfPlan>,
    histogram: BTreeMap<(usize, usize), usize>,
    rows: usize,
    remaining_bytes: usize,
    peak_payload_bytes: usize,
}

impl Plan {
    pub(super) fn new(metadata: &ArchiveMetadata, budget: usize) -> Result<Self> {
        let mut files = Vec::new();
        let mut histogram = BTreeMap::new();
        let mut rows = 0_usize;
        let retained = metadata.retained_bytes();
        let mut remaining = budget
            .checked_sub(retained)
            .ok_or_else(|| over_budget("ASDM metadata", retained, budget))?;
        let mut peak = 0;
        for entry in &metadata.main {
            let file = BdfPlan::open(&entry.bdf, remaining).map_err(bdf_error)?;
            bind_entry(metadata, entry, &file)?;
            remaining = remaining
                .checked_sub(file.index_bytes())
                .ok_or_else(|| over_budget("ASDM binary index", file.index_bytes(), remaining))?;
            peak = peak.max(file.payload_high_water_bytes());
            let count = file.header.antennas;
            let acquisitions = count
                .checked_mul(count.checked_add(1).ok_or_else(overflow)?)
                .and_then(|value| (value / 2).checked_mul(file.integrations.len()))
                .ok_or_else(overflow)?;
            for window in &file.header.windows {
                let by_shape = histogram
                    .entry((window.cross_products.len(), window.channels))
                    .or_insert(0_usize);
                *by_shape = by_shape.checked_add(acquisitions).ok_or_else(overflow)?;
                rows = rows.checked_add(acquisitions).ok_or_else(overflow)?;
            }
            files.push(file);
        }
        if rows == 0 {
            return Err(invalid(
                "the selected ASDM scans hold no admitted acquisitions",
            ));
        }
        remaining = remaining
            .checked_sub(peak)
            .ok_or_else(|| over_budget("ASDM decoder payload", peak, remaining))?;
        Ok(Self {
            files,
            histogram,
            rows,
            remaining_bytes: remaining,
            peak_payload_bytes: peak,
        })
    }

    pub(super) fn rows(&self) -> usize {
        self.rows
    }

    pub(super) fn peak_payload_bytes(&self) -> usize {
        self.peak_payload_bytes
    }

    pub(super) fn histogram(&self) -> &BTreeMap<(usize, usize), usize> {
        &self.histogram
    }

    pub(super) fn writer_budget(&self) -> usize {
        self.remaining_bytes
    }

    pub(super) fn replay(
        &self,
        metadata: &ArchiveMetadata,
        online_flags: Option<&OnlineFlags>,
        mut write: impl FnMut(Integration<'_, '_>) -> Result<()>,
    ) -> Result<()> {
        let measures = crate::open_measures_runtime().map_err(storage)?;
        let mut masks = vec![Mask::default(); metadata.antennas.len()];
        let mut antenna_uvw = Vec::new();
        for (entry, file) in metadata.main.iter().zip(&self.files) {
            let mut reader = file.replay().map_err(bdf_error)?;
            let phase = metadata.fields[entry.field].phase_dir;
            let [x, y, z] = metadata.antennas[entry.antennas[0]].station_position;
            let reference = MPosition::new_itrf(x, y, z);
            let origin = reference.as_itrf();
            for (index, extent) in file.integrations.iter().enumerate() {
                let (time_s, interval_s) = integration_time(extent);
                let epoch = MEpoch::from_mjd_seconds(time_s, EpochRef::UTC);
                let frame =
                    UvwFrame::new(phase, epoch, &reference, measures.clone()).map_err(storage)?;
                antenna_uvw.clear();
                antenna_uvw.extend(entry.antennas.iter().map(|&antenna| {
                    let station = metadata.antennas[antenna].station_position;
                    frame.baseline_uvw(std::array::from_fn(|axis| origin[axis] - station[axis]))
                }));
                let data = reader.read(index).map_err(bdf_error)?;
                for (window, &description) in entry.descriptions.iter().enumerate() {
                    let binding = metadata.descriptions[description];
                    let window_line = &metadata.windows[binding.window];
                    let products = &metadata.polarizations[binding.polarization].products;
                    if let Some(flags) = online_flags {
                        flags.masks(time_s, &window_line.name, products, &mut masks);
                    }
                    write(Integration {
                        entry,
                        description,
                        time_s,
                        interval_s,
                        data: &data,
                        window,
                        products: products.len(),
                        channels: window_line.frequencies.len(),
                        weight_bandwidth: window_line.effective_bw[0],
                        masks: &masks,
                        antenna_uvw: &antenna_uvw,
                    })?;
                }
            }
        }
        Ok(())
    }
}

fn bind_entry(metadata: &ArchiveMetadata, entry: &MainEntry, file: &BdfPlan) -> Result<()> {
    if file.header.uid != entry.uid
        || file.header.scan != entry.scan
        || file.header.subscan != entry.subscan
        || file.header.antennas != entry.antennas.len()
        || file.integrations.len() != entry.num_integrations
        || file.header.windows.len() != entry.descriptions.len()
    {
        return Err(invalid(format!(
            "ASDM Main and BDF descriptors disagree for {}",
            entry.bdf.display()
        )));
    }
    if entry.antennas.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(unsupported(
            "an ASDM array with nonascending output antenna IDs",
        ));
    }
    if entry.feeds.len() != entry.antennas.len() {
        return Err(invalid(
            "ASDM ConfigDescription requires one feed per antenna",
        ));
    }
    for (&description, physical) in entry.descriptions.iter().zip(&file.header.windows) {
        let binding = metadata.descriptions[description];
        let window = &metadata.windows[binding.window];
        let products = &metadata.polarizations[binding.polarization].products;
        if physical.channels != window.frequencies.len()
            || physical.cross_products != *products
            || physical.baseband != window.baseband
            || window
                .effective_bw
                .first()
                .is_none_or(|bw| !bw.is_finite() || *bw < 0.)
        {
            return Err(invalid(format!(
                "ASDM BDF baseband {} ({} channels, products {:?}) disagrees with data description {} window {} ({} channels, products {:?})",
                physical.baseband,
                physical.channels,
                physical.cross_products,
                description,
                window.name,
                window.frequencies.len(),
                products
            )));
        }
    }
    Ok(())
}

pub(super) struct Integration<'a, 'b> {
    pub(super) entry: &'a MainEntry,
    pub(super) description: usize,
    pub(super) time_s: f64,
    pub(super) interval_s: f64,
    pub(super) products: usize,
    pub(super) channels: usize,
    data: &'a BdfBatch<'b>,
    window: usize,
    weight_bandwidth: f64,
    masks: &'a [Mask],
    antenna_uvw: &'a [[f64; 3]],
}

pub(super) struct Acquisition<'a> {
    pub(super) antennas: [usize; 2],
    pub(super) feeds: [i32; 2],
    pub(super) values: &'a [Complex32],
    pub(super) uvw: [f64; 3],
    pub(super) weight: f32,
    pub(super) sigma: f32,
    pub(super) mask: Mask,
}

impl Integration<'_, '_> {
    pub(super) fn visit(
        &self,
        cell: &mut Vec<Complex32>,
        mut write: impl FnMut(Acquisition<'_>) -> Result<()>,
    ) -> Result<()> {
        let auto_weight = self.interval_s * self.weight_bandwidth;
        let weight_and_sigma = |weight: f64| {
            let weight = if weight == 0. { 1. } else { weight as f32 };
            (weight, weight.sqrt().recip())
        };
        let auto = weight_and_sigma(auto_weight);
        let cross = weight_and_sigma(2. * auto_weight);
        for (first, &ant1) in self.entry.antennas.iter().enumerate() {
            for (second, &ant2) in self.entry.antennas.iter().enumerate().skip(first) {
                self.data
                    .cell_into(self.window, first, second, cell)
                    .map_err(bdf_error)?;
                let (weight, sigma) = if first == second { auto } else { cross };
                let uvw = std::array::from_fn(|axis| {
                    self.antenna_uvw[second][axis] - self.antenna_uvw[first][axis]
                });
                write(Acquisition {
                    antennas: [ant1, ant2],
                    feeds: [self.entry.feeds[first], self.entry.feeds[second]],
                    values: cell,
                    uvw,
                    weight,
                    sigma,
                    mask: self.masks[ant1].joined(self.masks[ant2]),
                })?;
            }
        }
        Ok(())
    }
}

pub(super) fn integration_time(integration: &BdfIntegration) -> (f64, f64) {
    (
        integration.time_ns as f64 * NS_S,
        integration.interval_ns as f64 * NS_S,
    )
}

fn overflow() -> ObservationError {
    invalid("ASDM acquisition count overflows")
}

pub(super) fn over_budget(what: &'static str, required: usize, budget: usize) -> ObservationError {
    ObservationError::OverBudget {
        what,
        required,
        budget,
    }
}

fn bdf_error(error: BdfError) -> ObservationError {
    match error {
        BdfError::Budget { required, budget } => {
            over_budget("ASDM BDF index and payload", required, budget)
        }
        BdfError::Unsupported(reason) => invalid(format!("unsupported ASDM BDF layout: {reason}")),
        error => storage(error),
    }
}
