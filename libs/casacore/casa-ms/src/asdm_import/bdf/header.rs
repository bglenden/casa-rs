// SPDX-License-Identifier: LGPL-3.0-or-later
use std::mem::size_of;

use casa_core::Complex32;
use casa_tables::asdm_bdf::{BdfEncoding, ByteOrder};

use super::xml::Node;
use super::{Result, add, invalid, mul, unsupported};

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct BdfWindow {
    pub(crate) baseband: String,
    pub(crate) baseband_index: usize,
    /// The BDF window id is local to its baseband.
    pub(crate) sw: usize,
    pub(crate) channels: usize,
    pub(crate) cross_products: Vec<String>,
    pub(crate) auto_products: Vec<String>,
    pub(super) scale: f64,
    pub(super) auto_offset: usize,
    pub(super) cross_offset: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct BdfHeader {
    pub(crate) uid: String,
    pub(crate) scan: u32,
    pub(crate) subscan: u32,
    pub(crate) antennas: usize,
    pub(crate) windows: Vec<BdfWindow>,
    pub(super) project_path: String,
    pub(super) id: String,
    pub(super) order: ByteOrder,
    sizes: [Option<usize>; 5],
    /// Baseline stride in real float lanes (auto) or complex units (cross).
    pub(super) auto_stride: usize,
    pub(super) cross_stride: usize,
    pub(super) max_cell_bytes: usize,
}

impl BdfHeader {
    pub(super) fn parse(root: Node) -> Result<Self> {
        let dims = root.child("dimensionality")?;
        let layout = root.child("dataStruct")?;
        if dims.text.trim() != "1"
            || dims.attr("axes")? != "TIM"
            || root.child("correlationMode")?.text.trim() != "CROSS_AND_AUTO"
            || root.child("processorType")?.text.trim() != "CORRELATOR"
            || layout.attr("apc")? != "AP_UNCORRECTED"
            || layout.attr("type")? != "CrossAndAutoData"
        {
            return Err(unsupported(
                "expected time subsets of uncorrected mixed auto/cross correlator data",
            ));
        }
        let antennas: u32 = root
            .child("numAntenna")?
            .text
            .trim()
            .parse()
            .map_err(invalid)?;
        if antennas < 2 {
            return Err(invalid("too few antennas for cross-correlations"));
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
            id: root.attr("mainHeaderId")?.to_owned(),
            project_path: project_path.to_owned(),
            order,
            sizes: [None; 5],
            windows: vec![],
            auto_stride: 0,
            cross_stride: 0,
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
        if header.part_size("autoData").is_err() || header.part_size("crossData").is_err() {
            return Err(invalid("missing mixed auto/cross attachment layout"));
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
        let scale: f64 = spw.attr("scaleFactor")?.parse().map_err(invalid)?;
        if channels == 0 || !scale.is_finite() || scale <= 0. {
            return Err(invalid("invalid channel count or scale factor"));
        }
        let auto = spw
            .attr("sdPolProducts")?
            .split_whitespace()
            .collect::<Vec<_>>();
        let cross = spw
            .attr("crossPolProducts")?
            .split_whitespace()
            .collect::<Vec<_>>();
        match (cross.as_slice(), auto.as_slice()) {
            (["XX", "YY"], ["XX", "YY"])
            | (["RR", "LL"], ["RR", "LL"])
            | (["XX", "XY", "YX", "YY"], ["XX", "XY", "YY"])
            | (["RR", "RL", "LR", "LL"], ["RR", "RL", "LL"]) => {}
            _ => {
                return Err(unsupported(format!(
                    "cross/auto product order {cross:?}/{auto:?}"
                )));
            }
        }
        let auto_lanes = BdfEncoding::Auto.units_per_channel(auto.len()).unwrap();
        let samples = mul(channels, cross.len())?;
        self.max_cell_bytes = self
            .max_cell_bytes
            .max(mul(samples, size_of::<Complex32>())?);
        self.windows.push(BdfWindow {
            baseband: baseband.to_owned(),
            baseband_index: band_ix,
            sw,
            channels,
            cross_products: cross.into_iter().map(str::to_owned).collect(),
            auto_products: auto.into_iter().map(str::to_owned).collect(),
            scale,
            auto_offset: self.auto_stride,
            cross_offset: self.cross_stride,
        });
        self.cross_stride = add(self.cross_stride, samples)?;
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
        let baselines = mul(self.antennas, self.antennas - 1)? / 2;
        let singleton = self.windows.iter().all(|w| w.channels == 1);
        let multi_spw = self
            .windows
            .windows(2)
            .any(|p| p[0].baseband_index == p[1].baseband_index);
        let expected = match part.name.as_str() {
            "crossData" | "autoData" => {
                let cross = part.name == "crossData";
                if !cross && part.attr("normalized")? != "false" {
                    return Err(unsupported("normalized autocorrelation attachment"));
                }
                let first = if cross { "BAL" } else { "ANT" };
                if axes.first().copied() != Some(first)
                    || !match &axes[1..] {
                        ["BAB", "SPP", "POL"] => !multi_spw,
                        ["BAB", "POL"] => !multi_spw && singleton,
                        ["BAB", "SPW", "BIN", "SPP", "STO"] => true,
                        _ => false,
                    }
                {
                    return Err(unsupported(format!("{} axes {axes:?}", part.name)));
                }
                if cross {
                    mul(mul(baselines, self.cross_stride)?, 2)?
                } else {
                    mul(self.antennas, self.auto_stride)?
                }
            }
            "actualTimes" | "actualDurations" | "flags" => {
                if !(axes == ["BAL", "ANT", "BAB", "POL"] && !multi_spw
                    || axes == ["BAL", "ANT", "BAB", "SPW", "BIN", "STO"])
                {
                    return Err(unsupported(format!("{} axes {axes:?}", part.name)));
                }
                // Auxiliary metadata has one value per declared product, including
                // three entries (RR RL LL) for the EVLA auto instead of four floats.
                let mut values = 0;
                for w in &self.windows {
                    values = add(
                        values,
                        add(
                            mul(baselines, w.cross_products.len())?,
                            mul(self.antennas, w.auto_products.len())?,
                        )?,
                    )?;
                }
                values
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

    pub(super) fn heap_bytes(&self) -> usize {
        let mut n = self.uid.capacity()
            + self.id.capacity()
            + self.project_path.capacity()
            + self.windows.capacity() * size_of::<BdfWindow>();
        for w in &self.windows {
            n += w.baseband.capacity();
            for p in [&w.auto_products, &w.cross_products] {
                n += p.capacity() * size_of::<String>()
                    + p.iter().map(String::capacity).sum::<usize>();
            }
        }
        n
    }
}
