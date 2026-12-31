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
use super::metadata::{ArchiveMetadata, CorrelationMode, MainEntry, ProcessorKind};
use super::{Result, invalid, storage, unsupported};

const NS_PER_SECOND: f64 = 1_000_000_000.0;
const NS_PER_DAY: f64 = 86_400_000_000_000.0;
const SECONDS_PER_DAY: f64 = 86_400.0;

pub(super) struct Plan {
    pub(super) files: Vec<BdfPlan>,
    histogram: BTreeMap<(usize, usize), usize>,
    rows: usize,
    remaining_bytes: usize,
    peak_payload_bytes: usize,
    read_flags: bool,
}

impl Plan {
    pub(super) fn new(metadata: &ArchiveMetadata, budget: usize, read_flags: bool) -> Result<Self> {
        let mut files = Vec::new();
        let mut histogram = BTreeMap::new();
        let mut rows = 0_usize;
        let retained = metadata.retained_bytes();
        let mut remaining = budget
            .checked_sub(retained)
            .ok_or_else(|| over_budget("ASDM metadata", retained, budget))?;
        let mut peak = 0;
        // CASA skips the first integration of a packed RADIOMETER subscan when
        // its timestamp duplicates the last integration of the previous subscan
        // for the same ConfigDescription (sdm_cmpt.cc:3113, BdFlagger.inc:1494).
        let mut last_radiometer_time_ns = BTreeMap::<usize, i64>::new();
        for entry in &metadata.main {
            let mut file = BdfPlan::open(&entry.bdf, remaining, read_flags).map_err(bdf_error)?;
            bind_entry(metadata, entry, &file)?;
            if entry.processor_kind == ProcessorKind::Radiometer
                && file.header.packed_times.is_some()
                && let Some(first) = file.integrations.first()
            {
                let first_ns = first.time_ns;
                let last_ns = file.integrations.last().unwrap().time_ns;
                let skip_first = last_radiometer_time_ns.get(&entry.config_id) == Some(&first_ns);
                last_radiometer_time_ns.insert(entry.config_id, last_ns);
                if skip_first {
                    file.integrations.remove(0);
                }
            }
            remaining = remaining
                .checked_sub(file.index_bytes())
                .ok_or_else(|| over_budget("ASDM binary index", file.index_bytes(), remaining))?;
            peak = peak.max(file.payload_high_water_bytes());
            let count = file.header.antennas;
            let baselines = match entry.correlation_mode {
                CorrelationMode::CrossAndAuto => count
                    .checked_mul(count.checked_add(1).ok_or_else(overflow)?)
                    .map(|value| value / 2)
                    .ok_or_else(overflow)?,
                CorrelationMode::AutoOnly => count,
            };
            let acquisitions = baselines
                .checked_mul(file.integrations.len())
                .ok_or_else(overflow)?;
            if acquisitions > 0 {
                for window in &file.header.windows {
                    let by_shape = histogram
                        .entry((window.products.len(), window.channels))
                        .or_insert(0_usize);
                    *by_shape = by_shape.checked_add(acquisitions).ok_or_else(overflow)?;
                    rows = rows.checked_add(acquisitions).ok_or_else(overflow)?;
                }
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
            read_flags,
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

    /// Compute `(row_index, Mask)` pairs for rows touched by `online_flags`,
    /// in the exact physical row order emitted by [`Self::replay`].
    pub(super) fn online_flag_rows(
        &self,
        metadata: &ArchiveMetadata,
        online_flags: &OnlineFlags,
    ) -> Vec<(usize, Mask)> {
        let mut masks = vec![Mask::default(); metadata.antennas.len()];
        let mut updates = Vec::new();
        let mut row_index = 0usize;
        for (entry, file) in metadata.main.iter().zip(&self.files) {
            for extent in &file.integrations {
                let (time_s, _) = integration_time(extent);
                for &description in &entry.descriptions {
                    let binding = metadata.descriptions[description];
                    let window_line = &metadata.windows[binding.window];
                    let products = &metadata.polarizations[binding.polarization].products;
                    online_flags.masks(time_s, &window_line.name, products, &mut masks);
                    for (first, &ant1) in entry.antennas.iter().enumerate() {
                        let second_range = match entry.correlation_mode {
                            CorrelationMode::AutoOnly => first..=first,
                            CorrelationMode::CrossAndAuto => first..=(entry.antennas.len() - 1),
                        };
                        for second in second_range {
                            let ant2 = entry.antennas[second];
                            let mask = masks[ant1].joined(masks[ant2]);
                            if mask.products != 0 || mask.row {
                                updates.push((row_index, mask));
                            }
                            row_index += 1;
                        }
                    }
                }
            }
        }
        updates
    }

    pub(super) fn replay(
        &self,
        metadata: &ArchiveMetadata,
        online_flags: Option<&OnlineFlags>,
        mut write: impl FnMut(Integration<'_, '_>) -> Result<()>,
    ) -> Result<()> {
        let needs_uvw = metadata
            .main
            .iter()
            .any(|entry| entry.correlation_mode == CorrelationMode::CrossAndAuto);
        let measures = if needs_uvw {
            Some(crate::open_measures_runtime().map_err(storage)?)
        } else {
            None
        };
        let mut masks = vec![Mask::default(); metadata.antennas.len()];
        let mut antenna_uvw = Vec::new();
        for (entry, file) in metadata.main.iter().zip(&self.files) {
            if file.integrations.is_empty() {
                continue;
            }
            let mut reader = file.replay().map_err(bdf_error)?;
            let phase = metadata.fields[entry.field].phase_dir;
            let [x, y, z] = metadata.antennas[entry.antennas[0]].station_position;
            let reference = MPosition::new_itrf(x, y, z);
            let origin = reference.as_itrf();
            for (index, extent) in file.integrations.iter().enumerate() {
                let (time_s, interval_s) = integration_time(extent);
                antenna_uvw.clear();
                if entry.correlation_mode == CorrelationMode::CrossAndAuto {
                    let epoch = MEpoch::from_mjd_seconds(time_s, EpochRef::UTC);
                    let frame = UvwFrame::new(
                        phase,
                        epoch,
                        &reference,
                        measures
                            .as_ref()
                            .expect("measures opened for cross")
                            .clone(),
                    )
                    .map_err(storage)?;
                    antenna_uvw.extend(entry.antennas.iter().map(|&antenna| {
                        let station = metadata.antennas[antenna].station_position;
                        frame.baseline_uvw(std::array::from_fn(|axis| origin[axis] - station[axis]))
                    }));
                }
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
                        read_flags: self.read_flags,
                    })?;
                }
            }
        }
        Ok(())
    }
}

fn bind_entry(metadata: &ArchiveMetadata, entry: &MainEntry, file: &BdfPlan) -> Result<()> {
    let integrations_ok = entry.processor_kind == ProcessorKind::Radiometer
        || file.integrations.len() == entry.num_integrations;
    if file.header.uid != entry.uid
        || file.header.scan != entry.scan
        || file.header.subscan != entry.subscan
        || file.header.antennas != entry.antennas.len()
        || file.header.processor_kind != entry.processor_kind
        || file.header.correlation_mode != entry.correlation_mode
        || !integrations_ok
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
    if entry.field >= metadata.fields.len()
        || entry
            .antennas
            .last()
            .is_none_or(|&antenna| antenna >= metadata.antennas.len())
    {
        return Err(invalid(
            "ASDM Main references an out-of-range field or antenna",
        ));
    }
    if entry.feeds.len() != entry.antennas.len() {
        return Err(invalid(
            "ASDM ConfigDescription requires one feed per antenna",
        ));
    }
    for (&description, physical) in entry.descriptions.iter().zip(&file.header.windows) {
        let binding = metadata
            .descriptions
            .get(description)
            .ok_or_else(|| invalid("ASDM Main references an unknown data description"))?;
        let window = metadata
            .windows
            .get(binding.window)
            .ok_or_else(|| invalid("ASDM DataDescription references an unknown spectral window"))?;
        let products = &metadata
            .polarizations
            .get(binding.polarization)
            .ok_or_else(|| invalid("ASDM DataDescription references an unknown polarization"))?
            .products;
        let products_match = if entry.processor_kind == ProcessorKind::Radiometer {
            physical.products.len() == products.len()
                && (physical.products == *products || physical.products.as_slice() == ["I"])
        } else {
            physical.products == *products
        };
        if physical.channels != window.frequencies.len()
            || !products_match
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
                physical.products,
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
    read_flags: bool,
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

fn weight_and_sigma(weight: f64) -> (f32, f32) {
    let weight = weight as f32;
    let weight = if !weight.is_finite() || weight <= 0. {
        1.
    } else {
        weight
    };
    (weight, weight.sqrt().recip())
}

impl Integration<'_, '_> {
    pub(super) fn visit(
        &self,
        cell: &mut Vec<Complex32>,
        mut write: impl FnMut(Acquisition<'_>) -> Result<()>,
    ) -> Result<()> {
        let auto_weight = self.interval_s * self.weight_bandwidth;
        let auto = weight_and_sigma(auto_weight);
        let cross = weight_and_sigma(2. * auto_weight);
        let all_products = if self.products >= 8 {
            u8::MAX
        } else {
            (1_u8 << self.products) - 1
        };
        for (first, &ant1) in self.entry.antennas.iter().enumerate() {
            let second_end = match self.entry.correlation_mode {
                CorrelationMode::AutoOnly => first + 1,
                CorrelationMode::CrossAndAuto => self.entry.antennas.len(),
            };
            for (second, &ant2) in self.entry.antennas[first..second_end]
                .iter()
                .enumerate()
                .map(|(offset, ant)| (first + offset, ant))
            {
                self.data
                    .cell_into(self.window, first, second, cell)
                    .map_err(bdf_error)?;
                let (weight, sigma, uvw) = if first == second {
                    (auto.0, auto.1, [0.0; 3])
                } else {
                    let uvw = std::array::from_fn(|axis| {
                        self.antenna_uvw[second][axis] - self.antenna_uvw[first][axis]
                    });
                    (cross.0, cross.1, uvw)
                };
                let mut mask = self.masks[ant1].joined(self.masks[ant2]);
                if self.read_flags {
                    let bdf_products = self
                        .data
                        .bdf_flag_mask(self.window, first, second)
                        .map_err(bdf_error)?;
                    if bdf_products != 0 {
                        mask = mask.joined(Mask {
                            products: bdf_products,
                            row: self.products > 0 && (bdf_products & all_products) == all_products,
                        });
                    }
                }
                write(Acquisition {
                    antennas: [ant1, ant2],
                    feeds: [self.entry.feeds[first], self.entry.feeds[second]],
                    values: cell,
                    uvw,
                    weight,
                    sigma,
                    mask,
                })?;
            }
        }
        Ok(())
    }
}

pub(super) fn integration_time(integration: &BdfIntegration) -> (f64, f64) {
    integration_time_from_ns(integration.time_ns, integration.interval_ns)
}

fn integration_time_from_ns(time_ns: i64, interval_ns: i64) -> (f64, f64) {
    // Match CASA `sdm_cmpt.cc` (`ArrayTime(time_ns).getMJD() * 86400.0` and
    // `interval_ns / 1e9`), avoiding the +0.5 ULP bias of multiplying by
    // binary64-inexact `1e-9` which flips half-interval POINTING boundary
    // lookups (e.g. ALMA M100 TP 1.008 s integrations vs 0.048 s POINTING).
    (
        (time_ns as f64 / NS_PER_DAY) * SECONDS_PER_DAY,
        interval_ns as f64 / NS_PER_SECOND,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integration_time_matches_casa_array_time_mjd_seconds_and_interval() {
        // Boundary timestamps from ALMA M100 TP ASDM uid___A002_X85c183_X36f
        // where MAIN.TIME falls on exact 0.024 s POINTING half-interval edges.
        let cases: &[(i64, u64)] = &[
            (4_910_968_622_256_000_000, 4_910_968_622.256_f64.to_bits()),
            (
                4_910_968_782_600_000_000,
                4_910_968_782.599_999_f64.to_bits(),
            ),
            (4_910_968_783_608_000_000, 4_910_968_783.608_f64.to_bits()),
            (
                4_910_968_784_616_000_000,
                4_910_968_784.615_999_f64.to_bits(),
            ),
            (4_910_968_801_272_000_000, 4_910_968_801.272_f64.to_bits()),
            (4_910_968_813_368_000_000, 4_910_968_813.368_f64.to_bits()),
        ];
        for &(time_ns, expected_bits) in cases {
            let (time_s, interval_s) = integration_time_from_ns(time_ns, 1_008_000_000);
            assert_eq!(
                time_s.to_bits(),
                expected_bits,
                "time_ns={time_ns}: got {time_s:.12} (bits={:#x}), expected bits={expected_bits:#x}",
                time_s.to_bits()
            );
            assert_eq!(interval_s.to_bits(), 1.008_f64.to_bits());
        }
    }

    #[test]
    fn weight_and_sigma_handles_zero_subnormal_underflow_and_overflow() {
        assert_eq!(weight_and_sigma(0.0), (1.0, 1.0));
        assert_eq!(weight_and_sigma(1e-50), (1.0, 1.0));
        assert_eq!(weight_and_sigma(1e100), (1.0, 1.0));
        assert_eq!(weight_and_sigma(4.0), (4.0, 0.5));
    }

    #[test]
    fn bind_entry_rejects_out_of_range_metadata_indices_without_panicking() {
        use std::io::Write;

        let mut raw = Vec::new();
        raw.extend_from_slice(
            b"MIME-Version: 1.0\nContent-Type: multipart/mixed; boundary=\"outer\"\n\n\
              --outer\nContent-Type: text/xml\nContent-Location: 1/1/1/desc.xml\n\n\
              <sdmDataHeader byteOrder=\"Little_Endian\" projectPath=\"1/1/1/\">\
              <dataOID href=\"uid://wvr\"/><numTime>1</numTime><numAntenna>1</numAntenna>\
              <correlationMode>AUTO_ONLY</correlationMode><processorType>RADIOMETER</processorType>\
              <dataStruct type=\"true\"><baseband name=\"NOBB\">\
              <spectralWindow sw=\"1\" swbb=\"NOBB\" sdPolProducts=\"I\" numSpectralPoint=\"1\" numBin=\"1\"/>\
              </baseband><autoData size=\"1\" axes=\"TIM ANT SPP\" normalized=\"true\"/>\
              </dataStruct></sdmDataHeader>\n\
              --outer\nContent-Type: multipart/related; boundary=\"inner\"\n\
              --inner\nContent-Type: text/xml\nContent-Location: 1/1/1/desc.xml\n\n\
              <sdmDataSubsetHeader projectPath=\"1/1/1/\">\
              <schedulePeriodTime><time>1000</time><interval>200</interval></schedulePeriodTime>\
              <dataStruct ref=\"true\"/><autoData href=\"1/1/1/autoData.bin\"/></sdmDataSubsetHeader>\n\
              --inner\nContent-Type: application/octet-stream\nContent-Location: 1/1/1/autoData.bin\n\n",
        );
        raw.extend_from_slice(&1.0f32.to_le_bytes());
        raw.extend_from_slice(b"\n--inner--\n--outer--\n");
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(&raw).unwrap();
        let file = BdfPlan::open(f.path(), 8192, false).unwrap();

        let metadata = ArchiveMetadata::default();
        let entry = MainEntry {
            bdf: f.path().to_path_buf(),
            uid: "uid://wvr".into(),
            telescope: "ALMA".into(),
            config_id: 0,
            processor_kind: ProcessorKind::Radiometer,
            correlation_mode: CorrelationMode::AutoOnly,
            scan: 1,
            subscan: 1,
            field: 0,
            observation: 0,
            processor: 0,
            state: 0,
            antennas: vec![0],
            feeds: vec![0],
            descriptions: vec![0],
            num_integrations: 1,
        };
        assert!(bind_entry(&metadata, &entry, &file).is_err());
    }
}
