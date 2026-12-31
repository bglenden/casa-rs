// SPDX-License-Identifier: LGPL-3.0-or-later
use std::mem::size_of;

use casa_core::Complex32;
use casa_tables::asdm_bdf::{BdfEncoding, ByteOrder};

use super::xml::Node;
use super::{Result, add, invalid, mul, unsupported};
use crate::asdm_import::metadata::{CorrelationMode, ProcessorKind};

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct BdfWindow {
    pub(crate) baseband: String,
    pub(crate) baseband_index: usize,
    /// The BDF window id is local to its baseband.
    pub(crate) sw: usize,
    pub(crate) channels: usize,
    /// Expanded MS correlation products (e.g., 4-pol for 3-pol auto).
    pub(crate) products: Vec<String>,
    /// Stored autocorrelation product labels in `autoData` / `flags`.
    pub(crate) auto_products: Vec<String>,
    pub(super) scale: f64,
    pub(super) auto_offset: usize,
    pub(super) cross_offset: usize,
    pub(super) flag_auto_offset: usize,
    pub(super) flag_cross_offset: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct BdfHeader {
    pub(crate) uid: String,
    pub(crate) scan: u32,
    pub(crate) subscan: u32,
    pub(crate) antennas: usize,
    pub(crate) processor_kind: ProcessorKind,
    pub(crate) correlation_mode: CorrelationMode,
    /// Number of packed time integrations when `<numTime>` is present (ALMA WVR).
    pub(crate) packed_times: Option<usize>,
    pub(crate) windows: Vec<BdfWindow>,
    pub(super) project_path: String,
    pub(super) id: Option<String>,
    pub(super) order: ByteOrder,
    sizes: [Option<usize>; 5],
    /// Baseline stride in real float lanes (auto) or complex units (cross).
    pub(super) auto_stride: usize,
    pub(super) cross_stride: usize,
    /// BDF `flags.bin` layout in `u32` words per integration.
    pub(super) flags_auto_base: usize,
    pub(super) flags_auto_stride: usize,
    pub(super) flags_cross_stride: usize,
    pub(super) max_cell_bytes: usize,
}

impl BdfHeader {
    pub(super) fn parse(root: Node) -> Result<Self> {
        let layout = root.child("dataStruct")?;
        let processor_kind = match root.child("processorType")?.text.trim() {
            "CORRELATOR" => ProcessorKind::Correlator,
            "RADIOMETER" => ProcessorKind::Radiometer,
            other => return Err(unsupported(format!("BDF processorType {other}"))),
        };
        let correlation_mode = match (processor_kind, root.child("correlationMode")?.text.trim()) {
            (ProcessorKind::Correlator, "CROSS_AND_AUTO") => CorrelationMode::CrossAndAuto,
            (ProcessorKind::Correlator | ProcessorKind::Radiometer, "AUTO_ONLY") => {
                CorrelationMode::AutoOnly
            }
            (_, other) => return Err(unsupported(format!("BDF correlationMode {other}"))),
        };
        let packed_times = parse_time_layout(&root, layout, processor_kind, correlation_mode)?;
        let antennas: u32 = root
            .child("numAntenna")?
            .text
            .trim()
            .parse()
            .map_err(invalid)?;
        let min_antennas = if correlation_mode == CorrelationMode::CrossAndAuto {
            2
        } else {
            1
        };
        if antennas < min_antennas {
            return Err(invalid("too few antennas for BDF correlation mode"));
        }
        let order = match root.attr("byteOrder")? {
            "Little_Endian" => ByteOrder::LittleEndian,
            "Big_Endian" => ByteOrder::BigEndian,
            other => return Err(unsupported(format!("byte order {other}"))),
        };
        let project_path = root.attr("projectPath")?;
        let components = project_path
            .strip_suffix('/')
            .ok_or_else(|| invalid("main project path"))?
            .split('/')
            .map(str::parse::<u32>)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(invalid)?;
        let [_, scan, subscan] = components[..] else {
            return Err(invalid(
                "main project path requires execution block/scan/subscan",
            ));
        };
        let mut header = Self {
            scan,
            subscan,
            uid: root.child("dataOID")?.attr("href")?.to_owned(),
            antennas: antennas as usize,
            processor_kind,
            correlation_mode,
            packed_times,
            id: root.opt_attr("mainHeaderId").map(str::to_owned),
            project_path: project_path.to_owned(),
            order,
            sizes: [None; 5],
            windows: vec![],
            auto_stride: 0,
            cross_stride: 0,
            flags_auto_base: 0,
            flags_auto_stride: 0,
            flags_cross_stride: 0,
            max_cell_bytes: 0,
        };
        for (band_ix, band) in layout
            .children
            .iter()
            .filter(|n| n.name == "baseband")
            .enumerate()
        {
            let name = band.attr("name")?;
            if name.is_empty()
                || band.children.is_empty()
                || header.windows.iter().any(|w| w.baseband == name)
            {
                return Err(invalid("empty or duplicate baseband"));
            }
            for spw in &band.children {
                header.add_window(spw, name, band_ix)?;
            }
        }
        if header.windows.is_empty() {
            return Err(invalid("missing baseband/window"));
        }
        for part in layout.children.iter().filter(|n| n.name != "baseband") {
            header.add_part(part)?;
        }
        if header.part_size("autoData").is_err()
            || (header.correlation_mode == CorrelationMode::CrossAndAuto
                && header.part_size("crossData").is_err())
        {
            return Err(invalid("missing required BDF data attachment layout"));
        }
        Ok(header)
    }

    fn add_window(&mut self, spw: &Node, baseband: &str, band_ix: usize) -> Result<()> {
        if spw.name != "spectralWindow" || spw.attr("swbb")? != baseband {
            return Err(invalid("spectralWindow baseband association"));
        }
        if spw.attr("numBin")? != "1" {
            return Err(unsupported("multiple spectral bins"));
        }
        let sw: usize = spw.attr("sw")?.parse().map_err(invalid)?;
        if self
            .windows
            .iter()
            .any(|w| w.baseband_index == band_ix && w.sw == sw)
        {
            return Err(invalid("duplicate spectral window within baseband"));
        }
        let channels = spw.attr("numSpectralPoint")?.parse().map_err(invalid)?;
        let scale: f64 = match (self.correlation_mode, spw.opt_attr("scaleFactor")) {
            (CorrelationMode::CrossAndAuto, Some(text))
            | (CorrelationMode::AutoOnly, Some(text)) => text.parse().map_err(invalid)?,
            (CorrelationMode::AutoOnly, None) => 1.0,
            (CorrelationMode::CrossAndAuto, None) => {
                return Err(invalid("spectralWindow lacks scaleFactor"));
            }
        };
        if channels == 0 || !scale.is_finite() || scale <= 0. {
            return Err(invalid("invalid channel count or scale factor"));
        }
        let auto = spw
            .attr("sdPolProducts")?
            .split_whitespace()
            .collect::<Vec<_>>();
        let products: Vec<&str> = match self.correlation_mode {
            CorrelationMode::CrossAndAuto => {
                let cross = spw
                    .attr("crossPolProducts")?
                    .split_whitespace()
                    .collect::<Vec<_>>();
                match (cross.as_slice(), auto.as_slice()) {
                    (["XX", "YY"], ["XX", "YY"])
                    | (["RR", "LL"], ["RR", "LL"])
                    | (["XX", "XY", "YX", "YY"], ["XX", "XY", "YY"])
                    | (["RR", "RL", "LR", "LL"], ["RR", "RL", "LL"]) => cross,
                    _ => {
                        return Err(unsupported(format!(
                            "cross/auto product order {cross:?}/{auto:?}"
                        )));
                    }
                }
            }
            CorrelationMode::AutoOnly => match auto.as_slice() {
                ["I"] if self.processor_kind == ProcessorKind::Radiometer => vec!["I"],
                ["XX"]
                | ["YY"]
                | ["RR"]
                | ["LL"]
                | ["XX", "YY"]
                | ["RR", "LL"]
                | ["XX", "XY", "YX", "YY"]
                | ["RR", "RL", "LR", "LL"] => auto.clone(),
                ["XX", "XY", "YY"] => vec!["XX", "XY", "YX", "YY"],
                ["RR", "RL", "LL"] => vec!["RR", "RL", "LR", "LL"],
                _ => return Err(unsupported(format!("auto product order {auto:?}"))),
            },
        };
        let auto_lanes = BdfEncoding::Auto.units_per_channel(auto.len()).unwrap();
        let samples = mul(channels, products.len())?;
        self.max_cell_bytes = self
            .max_cell_bytes
            .max(mul(samples, size_of::<Complex32>())?);
        self.windows.push(BdfWindow {
            baseband: baseband.to_owned(),
            baseband_index: band_ix,
            sw,
            channels,
            products: products.into_iter().map(str::to_owned).collect(),
            auto_products: auto.into_iter().map(str::to_owned).collect(),
            scale,
            auto_offset: self.auto_stride,
            cross_offset: self.cross_stride,
            flag_auto_offset: 0,
            flag_cross_offset: 0,
        });
        if self.correlation_mode == CorrelationMode::CrossAndAuto {
            self.cross_stride = add(self.cross_stride, samples)?;
        }
        self.auto_stride = add(self.auto_stride, mul(channels, auto_lanes)?)?;
        Ok(())
    }

    fn part_slot(name: &str) -> Result<usize> {
        [
            "autoData",
            "crossData",
            "actualTimes",
            "actualDurations",
            "flags",
        ]
        .iter()
        .position(|&n| n == name)
        .ok_or_else(|| unsupported(format!("attachment {name}")))
    }

    pub(super) fn part_size(&self, name: &str) -> Result<usize> {
        self.sizes[Self::part_slot(name)?]
            .ok_or_else(|| invalid(format!("undeclared attachment {name}")))
    }

    fn add_part(&mut self, part: &Node) -> Result<()> {
        let axes = part.attr("axes")?.split_whitespace().collect::<Vec<_>>();
        let size: usize = part.attr("size")?.parse().map_err(invalid)?;
        let baselines = mul(self.antennas, self.antennas.saturating_sub(1))? / 2;
        let singleton = self.windows.iter().all(|w| w.channels == 1);
        let multi_spw = self
            .windows
            .windows(2)
            .any(|p| p[0].baseband_index == p[1].baseband_index);
        let expected = match part.name.as_str() {
            "crossData" => {
                if self.correlation_mode != CorrelationMode::CrossAndAuto {
                    return Err(invalid("crossData declared for AUTO_ONLY BDF"));
                }
                if !matches_data_axes(&axes, "BAL", multi_spw, singleton) {
                    return Err(unsupported(format!("crossData axes {axes:?}")));
                }
                mul(mul(baselines, self.cross_stride)?, 2)?
            }
            "autoData" => self.validate_auto_part(part, &axes, multi_spw, singleton)?,
            "actualTimes" | "actualDurations" | "flags" => {
                self.validate_aux_part(&part.name, &axes, baselines, multi_spw)?
            }
            _ => return Err(unsupported(format!("attachment {}", part.name))),
        };
        if size != expected
            || self.sizes[Self::part_slot(&part.name)?]
                .replace(size)
                .is_some()
        {
            return Err(invalid(format!(
                "{} duplicate or incorrect size {size}, expected {expected}",
                part.name
            )));
        }
        Ok(())
    }

    fn validate_auto_part(
        &self,
        part: &Node,
        axes: &[&str],
        multi_spw: bool,
        singleton: bool,
    ) -> Result<usize> {
        let normalized = part.opt_attr("normalized").unwrap_or("false");
        if !matches!(normalized, "true" | "false") {
            return Err(invalid(format!("invalid autoData normalized {normalized}")));
        }
        if self.processor_kind == ProcessorKind::Correlator && normalized != "false" {
            return Err(unsupported(
                "normalized correlator autocorrelation attachment",
            ));
        }
        if let Some(num_time) = self.packed_times {
            let single_pol_window =
                self.windows.len() == 1 && self.windows[0].auto_products.len() == 1;
            let valid = match axes {
                ["TIM", "ANT", "SPP"] => single_pol_window,
                ["TIM", "ANT", "SPP", "POL"] => self.windows.len() == 1,
                ["TIM", "ANT", "BAB", "SPP", "POL"] => !multi_spw,
                ["TIM", "ANT", "BAB", "POL"] => !multi_spw && singleton,
                ["TIM", "ANT", "BAB", "SPW", "BIN", "SPP", "STO"] => true,
                _ => false,
            };
            if !valid {
                return Err(unsupported(format!("packed autoData axes {axes:?}")));
            }
            return mul(mul(num_time, self.antennas)?, self.auto_stride);
        }
        if !matches_data_axes(axes, "ANT", multi_spw, singleton) {
            return Err(unsupported(format!("autoData axes {axes:?}")));
        }
        mul(self.antennas, self.auto_stride)
    }

    fn validate_aux_part(
        &mut self,
        name: &str,
        axes: &[&str],
        baselines: usize,
        multi_spw: bool,
    ) -> Result<usize> {
        let valid = if self.packed_times.is_some() {
            let single_pol_window =
                self.windows.len() == 1 && self.windows[0].auto_products.len() == 1;
            match axes {
                ["TIM", "ANT"] => single_pol_window,
                ["TIM", "ANT", "BAB", "POL"] | ["TIM", "ANT", "BAB", "BIN", "POL"] => !multi_spw,
                ["TIM", "ANT", "BAB", "SPW", "BIN", "POL"]
                | ["TIM", "ANT", "BAB", "SPW", "BIN", "STO"] => true,
                _ => false,
            }
        } else if self.correlation_mode == CorrelationMode::CrossAndAuto {
            match axes {
                ["BAL", "ANT", "BAB", "POL"] => !multi_spw,
                ["BAL", "ANT", "BAB", "SPW", "POL"]
                | ["BAL", "ANT", "BAB", "SPW", "BIN", "POL"]
                | ["BAL", "ANT", "BAB", "SPW", "BIN", "STO"] => true,
                _ => false,
            }
        } else {
            match axes {
                ["ANT", "BAB", "POL"] => !multi_spw,
                ["ANT", "BAB", "SPW", "POL"]
                | ["ANT", "BAB", "SPW", "BIN", "POL"]
                | ["ANT", "BAB", "SPW", "BIN", "STO"] => true,
                _ => false,
            }
        };
        if !valid {
            return Err(unsupported(format!("{name} axes {axes:?}")));
        }
        // Every valid layout without SPW enforces !multi_spw, so every window has its own slot.
        let mut cross_stride = 0usize;
        let mut auto_stride = 0usize;
        for w in &mut self.windows {
            if name == "flags" {
                w.flag_cross_offset = cross_stride;
                w.flag_auto_offset = auto_stride;
            }
            if self.correlation_mode == CorrelationMode::CrossAndAuto {
                cross_stride = add(cross_stride, w.products.len())?;
            }
            auto_stride = add(auto_stride, w.auto_products.len())?;
        }
        let cross_total = if self.correlation_mode == CorrelationMode::CrossAndAuto {
            mul(baselines, cross_stride)?
        } else {
            0
        };
        let auto_total = mul(self.antennas, auto_stride)?;
        let per_time = add(cross_total, auto_total)?;
        if name == "flags" {
            self.flags_cross_stride = cross_stride;
            self.flags_auto_stride = auto_stride;
            self.flags_auto_base = cross_total;
        }
        if let Some(num_time) = self.packed_times {
            mul(num_time, per_time)
        } else {
            Ok(per_time)
        }
    }

    pub(super) fn heap_bytes(&self) -> usize {
        let mut n = self.uid.capacity()
            + self.id.as_ref().map_or(0, String::capacity)
            + self.project_path.capacity()
            + self.windows.capacity() * size_of::<BdfWindow>();
        for w in &self.windows {
            n += w.baseband.capacity();
            for p in [&w.auto_products, &w.products] {
                n += p.capacity() * size_of::<String>()
                    + p.iter().map(String::capacity).sum::<usize>();
            }
        }
        n
    }
}

fn parse_time_layout(
    root: &Node,
    layout: &Node,
    processor_kind: ProcessorKind,
    correlation_mode: CorrelationMode,
) -> Result<Option<usize>> {
    if processor_kind == ProcessorKind::Radiometer
        && let Some(num_time_node) = root.opt_child("numTime")?
    {
        let num_time: u32 = num_time_node.text.trim().parse().map_err(invalid)?;
        if num_time == 0 {
            return Err(invalid("packed BDF numTime must be positive"));
        }
        if layout.attr("type")? != "true" {
            return Err(unsupported(format!(
                "packed RADIOMETER dataStruct type {}",
                layout.attr("type")?
            )));
        }
        return Ok(Some(usize::try_from(num_time).map_err(invalid)?));
    }
    let dims = root.child("dimensionality")?;
    if dims.text.trim() != "1" || dims.attr("axes")? != "TIM" {
        return Err(unsupported("BDF dimensionality other than 1 TIM"));
    }
    match correlation_mode {
        CorrelationMode::CrossAndAuto => {
            if layout.attr("apc")? != "AP_UNCORRECTED" || layout.attr("type")? != "CrossAndAutoData"
            {
                return Err(unsupported(
                    "expected uncorrected CrossAndAutoData BDF layout",
                ));
            }
        }
        CorrelationMode::AutoOnly => {
            if layout.attr("type")? != "AutoData" {
                return Err(unsupported(format!(
                    "expected AutoData BDF layout, found {}",
                    layout.attr("type")?
                )));
            }
            if let Some(apc) = layout.opt_attr("apc")
                && apc != "AP_UNCORRECTED"
            {
                return Err(unsupported(format!("AutoData apc {apc}")));
            }
        }
    }
    Ok(None)
}

fn matches_data_axes(axes: &[&str], first: &str, multi_spw: bool, singleton: bool) -> bool {
    axes.first().copied() == Some(first)
        && match &axes[1..] {
            ["BAB", "SPP", "POL"] => !multi_spw,
            ["BAB", "POL"] => !multi_spw && singleton,
            ["BAB", "SPW", "BIN", "SPP", "STO"] => true,
            _ => false,
        }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asdm_import::bdf::xml::root;

    #[test]
    fn rejects_num_time_overflow_and_invalid_normalized_attribute() {
        let too_large = br#"<sdmDataHeader byteOrder="Little_Endian" projectPath="1/1/1/">
            <dataOID href="uid://wvr"/><numTime>4294967296</numTime><numAntenna>1</numAntenna>
            <correlationMode>AUTO_ONLY</correlationMode><processorType>RADIOMETER</processorType>
            <dataStruct type="true"><baseband name="NOBB">
            <spectralWindow sw="1" swbb="NOBB" sdPolProducts="I" numSpectralPoint="1" numBin="1"/>
            </baseband><autoData size="1" axes="TIM ANT SPP" normalized="true"/></dataStruct>
            </sdmDataHeader>"#;
        assert!(BdfHeader::parse(root(too_large, "sdmDataHeader").unwrap()).is_err());

        let bad_norm = br#"<sdmDataHeader byteOrder="Little_Endian" projectPath="1/1/1/">
            <dataOID href="uid://wvr"/><numTime>1</numTime><numAntenna>1</numAntenna>
            <correlationMode>AUTO_ONLY</correlationMode><processorType>RADIOMETER</processorType>
            <dataStruct type="true"><baseband name="NOBB">
            <spectralWindow sw="1" swbb="NOBB" sdPolProducts="I" numSpectralPoint="1" numBin="1"/>
            </baseband><autoData size="1" axes="TIM ANT SPP" normalized="maybe"/></dataStruct>
            </sdmDataHeader>"#;
        assert!(BdfHeader::parse(root(bad_norm, "sdmDataHeader").unwrap()).is_err());
    }
}
