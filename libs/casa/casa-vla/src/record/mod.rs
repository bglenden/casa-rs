// SPDX-License-Identifier: LGPL-3.0-or-later
//! Logical-record decoding helpers for VLA export archives.

use casa_core::Complex32;

use crate::modcomp::{decode_f32, decode_f64, decode_i16, decode_i32, decode_u16, decode_u32};

/// A minimal random-access cursor over VLA logical-record bytes.
#[derive(Debug, Clone, Copy)]
pub struct ModcompCursor<'a> {
    bytes: &'a [u8],
}

impl<'a> ModcompCursor<'a> {
    /// Create a new cursor over immutable bytes.
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    /// Read a signed 32-bit integer from `offset`.
    pub fn i32_at(&self, offset: usize) -> Result<i32, String> {
        decode_i32(self.slice(offset, 4)?)
    }

    /// Read an unsigned 32-bit integer from `offset`.
    pub fn u32_at(&self, offset: usize) -> Result<u32, String> {
        decode_u32(self.slice(offset, 4)?)
    }

    /// Read a signed 16-bit integer from `offset`.
    pub fn i16_at(&self, offset: usize) -> Result<i16, String> {
        decode_i16(self.slice(offset, 2)?)
    }

    /// Read an unsigned 16-bit integer from `offset`.
    pub fn u16_at(&self, offset: usize) -> Result<u16, String> {
        decode_u16(self.slice(offset, 2)?)
    }

    /// Read a signed 8-bit integer from `offset`.
    pub fn i8_at(&self, offset: usize) -> Result<i8, String> {
        Ok(self.u8_at(offset)? as i8)
    }

    /// Read an unsigned 8-bit integer from `offset`.
    pub fn u8_at(&self, offset: usize) -> Result<u8, String> {
        Ok(self.slice(offset, 1)?[0])
    }

    /// Read a ModComp single-precision float from `offset`.
    pub fn f32_at(&self, offset: usize) -> Result<f32, String> {
        decode_f32(self.slice(offset, 4)?)
    }

    /// Read a ModComp double-precision float from `offset`.
    pub fn f64_at(&self, offset: usize) -> Result<f64, String> {
        decode_f64(self.slice(offset, 8)?)
    }

    /// Read a fixed-width ASCII field from `offset`.
    pub fn ascii_at(&self, offset: usize, len: usize) -> Result<String, String> {
        let bytes = self.slice(offset, len)?;
        Ok(String::from_utf8_lossy(bytes).into_owned())
    }

    /// Borrow a raw slice from `offset`.
    pub fn bytes_at(&self, offset: usize, len: usize) -> Result<&'a [u8], String> {
        self.slice(offset, len)
    }

    fn slice(&self, offset: usize, len: usize) -> Result<&'a [u8], String> {
        let end = offset
            .checked_add(len)
            .ok_or_else(|| format!("logical record slice overflow: offset {offset} + len {len}"))?;
        self.bytes.get(offset..end).ok_or_else(|| {
            format!(
                "logical record too short: need bytes [{offset}..{end}), have {}",
                self.bytes.len()
            )
        })
    }
}

/// Record Control Area (RCA) view onto a logical record.
///
/// This mirrors the subset of CASA's `VLARCA` API needed for archive reading
/// and later filler work.
#[derive(Debug, Clone, Copy)]
pub struct RecordControlArea<'a> {
    cursor: ModcompCursor<'a>,
}

impl<'a> RecordControlArea<'a> {
    /// Construct an RCA view over the provided logical-record bytes.
    pub fn new(bytes: &'a [u8]) -> Self {
        Self {
            cursor: ModcompCursor::new(bytes),
        }
    }

    /// Length of the logical record in bytes.
    pub fn length_bytes(&self) -> Result<u32, String> {
        let words = self.cursor.i32_at(0)?;
        if words <= 0 {
            return Err(format!("invalid logical-record length in words: {words}"));
        }
        Ok((words as u32) * 2)
    }

    /// Archive revision number.
    pub fn revision(&self) -> Result<u16, String> {
        self.cursor.u16_at(2 * 3)
    }

    /// Observation day in archive day units.
    pub fn obs_day(&self) -> Result<u32, String> {
        self.cursor.u32_at(2 * 4)
    }

    /// Offset to the SDA in bytes.
    pub fn sda_offset_bytes(&self) -> Result<u32, String> {
        self.cursor
            .u32_at(2 * 12)?
            .checked_mul(2)
            .ok_or_else(|| "SDA offset overflow".to_string())
    }

    /// Offset to the selected ADA in bytes.
    pub fn ada_offset_bytes(&self, which: usize) -> Result<u32, String> {
        let antennas = self.n_antennas()? as usize;
        if which >= antennas {
            return Err(format!("ADA index out of range: {which} >= {antennas}"));
        }
        let offset = self.cursor.u32_at(2 * 14)?;
        let words = if which == 0 {
            offset
        } else {
            let ada_size = u32::from(self.ada_size_words()?);
            let stride = u32::try_from(which)
                .ok()
                .and_then(|index| index.checked_mul(ada_size))
                .ok_or_else(|| "ADA offset overflow".to_string())?;
            offset
                .checked_add(stride)
                .ok_or_else(|| "ADA offset overflow".to_string())?
        };
        words
            .checked_mul(2)
            .ok_or_else(|| "ADA offset overflow".to_string())
    }

    /// Size of each ADA in bytes.
    pub fn ada_size_bytes(&self) -> Result<u16, String> {
        self.ada_size_words()?
            .checked_mul(2)
            .ok_or_else(|| "ADA size overflow".to_string())
    }

    /// Number of antennas in this logical record.
    pub fn n_antennas(&self) -> Result<u16, String> {
        self.cursor.u16_at(2 * 17)
    }

    /// Offset to the selected CDA in bytes.
    pub fn cda_offset_bytes(&self, which: usize) -> Result<u32, String> {
        if which >= 4 {
            return Err(format!("CDA index out of range: {which}"));
        }
        self.cursor
            .u32_at(2 * (which * 4 + 18))?
            .checked_mul(2)
            .ok_or_else(|| format!("CDA {which} offset overflow"))
    }

    /// Header size of the selected CDA baseline record in bytes.
    pub fn cda_header_bytes(&self, which: usize) -> Result<u16, String> {
        if which >= 4 {
            return Err(format!("CDA index out of range: {which}"));
        }
        self.cursor
            .u16_at(2 * (which * 4 + 20))?
            .checked_mul(2)
            .ok_or_else(|| format!("CDA {which} header size overflow"))
    }

    /// Total size of the selected CDA baseline record in bytes.
    pub fn cda_baseline_bytes(&self, which: usize) -> Result<u16, String> {
        if which >= 4 {
            return Err(format!("CDA index out of range: {which}"));
        }
        self.cursor
            .u16_at(2 * (which * 4 + 21))?
            .checked_mul(2)
            .ok_or_else(|| format!("CDA {which} baseline size overflow"))
    }

    /// Count the number of CDAs present in the logical record.
    pub fn used_cda_count(&self) -> Result<usize, String> {
        let mut count = 0;
        for which in 0..4 {
            if self.cda_offset_bytes(which)? != 0 {
                count += 1;
            }
        }
        Ok(count)
    }

    fn ada_size_words(&self) -> Result<u16, String> {
        self.cursor.u16_at(2 * 16)
    }
}

/// VLA IF identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IfId {
    /// IF A.
    A,
    /// IF B.
    B,
    /// IF C.
    C,
    /// IF D.
    D,
}

impl IfId {
    /// Zero-based IF index.
    pub fn index(self) -> usize {
        match self {
            Self::A => 0,
            Self::B => 1,
            Self::C => 2,
            Self::D => 3,
        }
    }
}

/// VLA CDA identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdaId {
    /// CDA 0.
    Cda0,
    /// CDA 1.
    Cda1,
    /// CDA 2.
    Cda2,
    /// CDA 3.
    Cda3,
}

impl CdaId {
    /// Zero-based CDA index.
    pub fn index(self) -> usize {
        match self {
            Self::Cda0 => 0,
            Self::Cda1 => 1,
            Self::Cda2 => 2,
            Self::Cda3 => 3,
        }
    }
}

/// Correlator mode codes from CASA's `VLAEnum::CorrMode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CorrelatorMode {
    /// Continuum mode.
    Continuum,
    /// One spectral product using IF A.
    A,
    /// One spectral product using IF B.
    B,
    /// One spectral product using IF C.
    C,
    /// One spectral product using IF D.
    D,
    /// Two spectral products using IFs A and B.
    Ab,
    /// Two spectral products using IFs A and C.
    Ac,
    /// Two spectral products using IFs A and D.
    Ad,
    /// Two spectral products using IFs B and C.
    Bc,
    /// Two spectral products using IFs B and D.
    Bd,
    /// Two spectral products using IFs C and D.
    Cd,
    /// Four spectral products using IFs A, B, C, and D.
    Abcd,
    /// Full-polarization spectral mode for A/C.
    Pa,
    /// Full-polarization spectral mode for B/D.
    Pb,
    /// Unknown or unsupported mode string.
    Unknown,
}

/// Frequency rest-frame code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrequencyFrame {
    /// Topocentric.
    Topocentric,
    /// Geocentric.
    Geocentric,
    /// Barycentric.
    Barycentric,
    /// LSRK.
    Lsrk,
}

/// Doppler-definition code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DopplerDefinition {
    /// Optical convention.
    Optical,
    /// Radio convention.
    Radio,
    /// Unspecified.
    Unknown,
}

/// Direction epoch code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectionEpoch {
    /// J2000.
    J2000,
    /// CASA's historic `B1950_VLA`.
    B1950Vla,
    /// Apparent.
    Apparent,
    /// Any unrecognized year code.
    Unknown(i16),
}

/// Circular IF polarization for an antenna path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircularPolarization {
    /// Right circular.
    Right,
    /// Left circular.
    Left,
}

/// Baseline Stokes product derived from IF usage and transfer-switch state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StokesProduct {
    /// RR.
    Rr,
    /// LL.
    Ll,
    /// RL.
    Rl,
    /// LR.
    Lr,
}

/// IF usage for one correlation product.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IfUsage {
    /// IF from antenna 1.
    pub ant1: IfId,
    /// IF from antenna 2.
    pub ant2: IfId,
}

/// SDA view onto a logical record.
#[derive(Debug, Clone, Copy)]
pub struct SubarrayDataArea<'a> {
    cursor: ModcompCursor<'a>,
}

impl<'a> SubarrayDataArea<'a> {
    /// Construct an SDA view over the logical-record bytes and SDA offset.
    pub fn new(record_bytes: &'a [u8], offset_bytes: u32) -> Result<Self, String> {
        let offset = offset_bytes as usize;
        let bytes = record_bytes
            .get(offset..)
            .ok_or_else(|| format!("SDA offset out of range: {offset}"))?;
        Ok(Self {
            cursor: ModcompCursor::new(bytes),
        })
    }

    /// Construct the SDA directly from a full logical record.
    pub fn from_record(record_bytes: &'a [u8]) -> Result<Self, String> {
        let rca = RecordControlArea::new(record_bytes);
        Self::new(record_bytes, rca.sda_offset_bytes()?)
    }

    /// Number of archived channels for the CDA, including channel zero.
    pub fn true_channels(&self, cda: CdaId) -> Result<u32, String> {
        let offset = 2 * 18 + if cda.index() > 1 { 1 } else { 0 };
        let byte = self.cursor.u8_at(offset)?;
        let exponent = match cda {
            CdaId::Cda0 | CdaId::Cda2 => (byte & 0xf0) >> 4,
            CdaId::Cda1 | CdaId::Cda3 => byte & 0x0f,
        };
        Ok(1_u32 << exponent)
    }

    /// Number of spectral channels exposed to the filler, excluding channel zero.
    pub fn n_channels(&self, cda: CdaId) -> Result<u32, String> {
        let channels = self.true_channels(cda)?;
        Ok(if channels > 1 { channels - 1 } else { channels })
    }

    /// Return the observed center frequency in Hz.
    pub fn observed_frequency_hz(&self, cda: CdaId) -> Result<f64, String> {
        Ok(self.edge_frequency_hz(cda)?
            + self.n_channels(cda)? as f64 / 2.0 * self.channel_width_hz(cda)?)
    }

    /// Return the lower edge frequency of the archived band in Hz.
    pub fn edge_frequency_hz(&self, cda: CdaId) -> Result<f64, String> {
        let mut which = cda.index();
        match self.correlator_mode()? {
            CorrelatorMode::Pa => which = 0,
            CorrelatorMode::Pb => which = 1,
            _ => {}
        }

        let mut edge = self.cursor.f64_at(2 * (40 + which * 4))? * 1.0e9;
        let center = self.cursor.f64_at(2 * (56 + which * 4))? * 1.0e9;
        if edge > center {
            edge -= self.correlated_bandwidth_hz(cda)?;
        }

        if self.n_channels(cda)? > 1 {
            let channel_width = self.channel_width_hz(cda)?;
            let offset = self.cursor.u16_at(2 * (162 + which))?;
            if offset > 0 {
                edge += f64::from(offset) * channel_width;
            }
            edge += 0.5 * channel_width;
        }
        Ok(edge)
    }

    /// Whether Doppler tracking was enabled for the CDA.
    pub fn doppler_tracking(&self, cda: CdaId) -> Result<bool, String> {
        let code = self.cursor.u8_at(2 * (153 + cda.index()) + 1)? as char;
        Ok(!matches!(code, 'F' | ' '))
    }

    /// Observer-supplied rest frequency in Hz.
    pub fn rest_frequency_hz(&self, cda: CdaId) -> Result<f64, String> {
        Ok(self.cursor.f64_at(2 * (137 + cda.index() * 4))? * 1.0e6)
    }

    /// Observer-supplied radial velocity in m/s.
    pub fn radial_velocity_mps(&self, cda: CdaId) -> Result<f64, String> {
        Ok(self.cursor.f64_at(2 * (121 + cda.index() * 4))? * 1.0e3)
    }

    /// Rest-frame code for the Doppler-tracked frequency.
    pub fn rest_frame(&self, cda: CdaId) -> Result<FrequencyFrame, String> {
        let code = self.cursor.u8_at(2 * (153 + cda.index()))? as char;
        Ok(match code {
            'G' => FrequencyFrame::Geocentric,
            'B' => FrequencyFrame::Barycentric,
            'L' => FrequencyFrame::Lsrk,
            _ => FrequencyFrame::Topocentric,
        })
    }

    /// Doppler convention used for the radial velocity.
    pub fn doppler_definition(&self, cda: CdaId) -> Result<DopplerDefinition, String> {
        let code = self.cursor.u8_at(2 * (153 + cda.index()) + 1)? as char;
        Ok(match code {
            'Z' => DopplerDefinition::Optical,
            'V' => DopplerDefinition::Radio,
            _ => DopplerDefinition::Unknown,
        })
    }

    /// Archived channel width in Hz.
    pub fn channel_width_hz(&self, cda: CdaId) -> Result<f64, String> {
        if self.true_channels(cda)? == 1 {
            return self.correlated_bandwidth_hz(cda);
        }
        let exponent = self.cursor.i16_at(2 * (166 + cda.index()))?;
        if !(0..31).contains(&exponent) {
            return Err(format!(
                "invalid channel width exponent for {cda:?}: {exponent}"
            ));
        }
        Ok(50.0 / f64::from(1_i32 << exponent) * 1.0e6)
    }

    /// Total correlated bandwidth in Hz.
    pub fn correlated_bandwidth_hz(&self, cda: CdaId) -> Result<f64, String> {
        let code = self.bandwidth_nibble(cda, 2 * 100)?;
        if self.true_channels(cda)? > 1 {
            Ok(match code {
                7 => 25.0 / 32.0 * 1.0e6,
                9 => 25.0 / 128.0 * 1.0e6,
                _ => 50.0 / f64::from(1_u32 << code) * 1.0e6,
            })
        } else {
            Ok(match code {
                7 => 25.0 / 128.0 * 1.0e6,
                8 => 70.0 * 1.0e6,
                9 => f64::INFINITY,
                _ => 50.0 / f64::from(1_u32 << code) * 1.0e6,
            })
        }
    }

    /// Front-end filter bandwidth in Hz.
    pub fn filter_bandwidth_hz(&self, cda: CdaId) -> Result<f64, String> {
        let code = self.bandwidth_nibble(cda, 2 * 101)?;
        Ok(match code {
            4 => f64::NAN,
            3 => 1.0e200,
            _ => 50.0 / f64::from(1_u32 << code) * 1.0e6,
        })
    }

    /// Correlator mode for the record.
    pub fn correlator_mode(&self) -> Result<CorrelatorMode, String> {
        let raw = self.cursor.ascii_at(2 * 157, 4)?;
        let canonical = raw.trim_end_matches(' ').to_ascii_uppercase();
        Ok(match canonical.as_str() {
            "" => CorrelatorMode::Continuum,
            "1A" => CorrelatorMode::A,
            "1B" => CorrelatorMode::B,
            "1C" => CorrelatorMode::C,
            "1D" => CorrelatorMode::D,
            "2AB" => CorrelatorMode::Ab,
            "2AC" => CorrelatorMode::Ac,
            "2AD" | "2A" | "2D" => CorrelatorMode::Ad,
            "2BC" => CorrelatorMode::Bc,
            "2BD" | "2B" => CorrelatorMode::Bd,
            "2CD" | "2C" => CorrelatorMode::Cd,
            "4" => CorrelatorMode::Abcd,
            "PA" => CorrelatorMode::Pa,
            "PB" => CorrelatorMode::Pb,
            _ => CorrelatorMode::Unknown,
        })
    }

    /// Number of polarization products in the CDA.
    pub fn n_polarizations(&self, cda: CdaId) -> Result<u32, String> {
        Ok(self.if_usage(cda)?.len() as u32)
    }

    /// IF usage per correlation product for the CDA.
    pub fn if_usage(&self, cda: CdaId) -> Result<Vec<IfUsage>, String> {
        use CdaId::{Cda0, Cda1, Cda2, Cda3};
        use CorrelatorMode as Mode;
        use IfId::{A, B, C, D};

        let one = |ant1, ant2| vec![IfUsage { ant1, ant2 }];
        let quad = |p0, p1| {
            vec![
                IfUsage { ant1: p0, ant2: p0 },
                IfUsage { ant1: p1, ant2: p1 },
                IfUsage { ant1: p0, ant2: p1 },
                IfUsage { ant1: p1, ant2: p0 },
            ]
        };

        Ok(match (self.correlator_mode()?, cda) {
            (Mode::Continuum, Cda0) => quad(A, C),
            (Mode::Continuum, Cda1) => quad(B, D),
            (Mode::A | Mode::Ab | Mode::Ac | Mode::Ad | Mode::Abcd | Mode::Pa, Cda0) => one(A, A),
            (Mode::B | Mode::Ab | Mode::Bc | Mode::Bd | Mode::Abcd, Cda1) => one(B, B),
            (Mode::C | Mode::Ac | Mode::Bc | Mode::Cd | Mode::Abcd, Cda2) => one(C, C),
            (Mode::D | Mode::Ad | Mode::Bd | Mode::Cd | Mode::Abcd, Cda3) => one(D, D),
            (Mode::Pa, Cda1) => one(C, C),
            (Mode::Pa, Cda2) => one(A, C),
            (Mode::Pa, Cda3) => one(C, A),
            (Mode::Pb, Cda0) => one(B, B),
            (Mode::Pb, Cda1) => one(D, D),
            (Mode::Pb, Cda2) => one(B, D),
            (Mode::Pb, Cda3) => one(D, B),
            _ => Vec::new(),
        })
    }

    /// Electronic path index selected for the CDA.
    pub fn electronic_path(&self, cda: CdaId) -> Result<u32, String> {
        Ok(match self.correlator_mode()? {
            CorrelatorMode::Pa => 0,
            CorrelatorMode::Pb => 1,
            _ if matches!(cda, CdaId::Cda0 | CdaId::Cda2) => 0,
            _ => 1,
        })
    }

    /// Subarray identifier.
    pub fn subarray_id(&self) -> Result<u16, String> {
        let id = self.cursor.i16_at(0)?;
        if id < 0 {
            return Err(format!("invalid subarray id: {id}"));
        }
        Ok(id as u16)
    }

    /// Array configuration string.
    pub fn array_configuration(&self) -> Result<String, String> {
        Ok(self
            .cursor
            .ascii_at(2 * 10, 2)?
            .trim_end_matches(' ')
            .to_string())
    }

    /// Source direction `[ra, dec]` in radians.
    pub fn source_direction_radians(&self) -> Result<[f64; 2], String> {
        Ok([self.cursor.f64_at(2 * 24)?, self.cursor.f64_at(2 * 28)?])
    }

    /// Source name with trailing blanks removed.
    pub fn source_name(&self) -> Result<String, String> {
        Ok(self
            .cursor
            .ascii_at(2, 16)?
            .trim_end_matches(' ')
            .to_string())
    }

    /// Source qualifier / scan number.
    pub fn source_qualifier(&self) -> Result<i16, String> {
        self.cursor.i16_at(2 * 9)
    }

    /// Integration time in seconds.
    pub fn integration_time_seconds(&self) -> Result<f64, String> {
        Ok(f64::from(self.cursor.i16_at(2 * 19)?) / 19.2)
    }

    /// Observation time in seconds from local midnight of the archive day.
    pub fn observation_time_seconds(&self) -> Result<f64, String> {
        let radians = self.cursor.f64_at(2 * 72)?;
        Ok(radians / (2.0 * std::f64::consts::PI) * 86_400.0
            - self.integration_time_seconds()? / 2.0)
    }

    /// Project / observation identifier with trailing blanks removed.
    pub fn observation_id(&self) -> Result<String, String> {
        Ok(self
            .cursor
            .ascii_at(2 * 11, 6)?
            .trim_end_matches(' ')
            .to_string())
    }

    /// Raw two-character observing mode code, preserving embedded spaces.
    pub fn observation_mode_code(&self) -> Result<String, String> {
        self.cursor.ascii_at(2 * 15, 2)
    }

    /// Human-readable observing mode description matching CASA.
    pub fn observation_mode_description(&self) -> Result<String, String> {
        let code = self.observation_mode_code()?;
        Ok(match code.as_str() {
            "  " => "Standard Observing",
            "D " => "Delay center determination mode",
            "H " => "Holography raster mode",
            "IR" => "Interferometer reference pointing mode",
            "IA" => "Interferometer pointing mode (IF A)",
            "IB" => "Interferometer pointing mode (IF B)",
            "IC" => "Interferometer pointing mode (IF C)",
            "ID" => "Interferometer pointing mode (IF D)",
            "JA" => "JPL mode (IF A)",
            "JB" => "JPL mode (IF B)",
            "JC" => "JPL mode (IF C)",
            "JD" => "JPL mode (IF D)",
            "PA" => "Single dish pointing mode (IF A)",
            "PB" => "Single dish pointing mode (IF B)",
            "PC" => "Single dish pointing mode (IF C)",
            "PD" => "Single dish pointing mode (IF D)",
            "S " => "Solar observing configuration",
            "SP" => "Solar observing configuration (low accuracy empheris)",
            "TB" => "Test back-end and front-end",
            "TE" => "Tipping curve",
            "TF" => "Test front-end",
            "VA" => "Self-phasing mode for VLBI phased-array (IFs A and D)",
            "VB" => "Self-phasing mode for VLBI phased-array (IFs B and C)",
            "VL" => "Self-phasing mode for VLBI phased-array (IFs C and D)",
            "VR" => "Self-phasing mode for VLBI phased-array (IFs A and B)",
            "VS" => "Single dish VLBI",
            "VX" => "Applies last phase update from source line using VA mode",
            _ => return Ok(format!("Unknown mode: {code}")),
        }
        .to_string())
    }

    /// Single-character calibration code.
    pub fn calibration_code(&self) -> Result<String, String> {
        self.cursor.ascii_at(2 * 16, 1)
    }

    /// Direction epoch code.
    pub fn direction_epoch(&self) -> Result<DirectionEpoch, String> {
        let year = self.cursor.i16_at(2 * 161)?;
        Ok(match year {
            2000 => DirectionEpoch::J2000,
            1950 => DirectionEpoch::B1950Vla,
            -1 => DirectionEpoch::Apparent,
            other => DirectionEpoch::Unknown(other),
        })
    }

    /// Whether on-line Hanning smoothing was applied.
    pub fn smoothed(&self) -> Result<bool, String> {
        let first = self.cursor.u8_at(2 * 159)? as char;
        let second = self.cursor.u8_at(2 * 159 + 1)? as char;
        Ok(first == 'H' || second == 'H')
    }

    fn bandwidth_nibble(&self, cda: CdaId, base_offset: usize) -> Result<u8, String> {
        let offset = base_offset + if cda.index() > 1 { 1 } else { 0 };
        let byte = self.cursor.u8_at(offset)?;
        // Match CASA's `VLASDA::correlatedBandwidth`/`filterBandwidth`
        // (`VLASDA.cc:765,791`) exactly: `if ((cda == CDA0) || (CDA2))`
        // evaluates `CDA2` as always true, so the upper nibble is always used.
        Ok((byte & 0xf0) >> 4)
    }
}

/// ADA view onto a logical record.
#[derive(Debug, Clone, Copy)]
pub struct AntennaDataArea<'a> {
    cursor: ModcompCursor<'a>,
}

impl<'a> AntennaDataArea<'a> {
    /// Construct an ADA view over the logical-record bytes and ADA offset.
    pub fn new(record_bytes: &'a [u8], offset_bytes: u32) -> Result<Self, String> {
        let offset = offset_bytes as usize;
        let bytes = record_bytes
            .get(offset..)
            .ok_or_else(|| format!("ADA offset out of range: {offset}"))?;
        Ok(Self {
            cursor: ModcompCursor::new(bytes),
        })
    }

    /// Return the antenna identifier attached to the steel.
    pub fn antenna_id(&self) -> Result<u8, String> {
        self.cursor.u8_at(0)
    }

    /// Return the antenna name, matching CASA's old/new-style naming logic.
    pub fn antenna_name(&self, new_style: bool) -> Result<String, String> {
        let mut id = format!("{:02}", self.antenna_id()?);
        if !new_style {
            return Ok(id);
        }
        let bits = self.cursor.i16_at(2)?;
        let fiber = (bits & 0x0040) != 0;
        if fiber {
            if self.antenna_id()? == 29 {
                id.insert_str(0, "VA");
            } else {
                id.insert_str(0, "EA");
            }
        } else {
            id.insert_str(0, "VA");
        }
        Ok(id)
    }

    /// Front-end temperature for the IF.
    pub fn front_end_temperature(&self, which: IfId) -> Result<f32, String> {
        self.cursor.f32_at(2 * (48 + which.index() * 2))
    }

    /// UVW `u` coordinate in meters.
    pub fn u_meters(&self) -> Result<f64, String> {
        Ok(self.cursor.f64_at(2 * 28)? * meters_per_nanosecond())
    }

    /// UVW `v` coordinate in meters.
    pub fn v_meters(&self) -> Result<f64, String> {
        Ok(self.cursor.f64_at(2 * 30)? * meters_per_nanosecond())
    }

    /// UVW `w` coordinate in meters.
    pub fn w_meters(&self) -> Result<f64, String> {
        Ok(self.cursor.f64_at(2 * 32)? * meters_per_nanosecond())
    }

    /// Bx coordinate in meters.
    pub fn bx_meters(&self) -> Result<f64, String> {
        Ok(self.cursor.f64_at(2 * 34)? * meters_per_nanosecond())
    }

    /// By coordinate in meters.
    pub fn by_meters(&self) -> Result<f64, String> {
        Ok(self.cursor.f64_at(2 * 38)? * meters_per_nanosecond())
    }

    /// Bz coordinate in meters.
    pub fn bz_meters(&self) -> Result<f64, String> {
        Ok(self.cursor.f64_at(2 * 42)? * meters_per_nanosecond())
    }

    /// Antenna position `[bx, by, bz]` in meters.
    pub fn position_meters(&self) -> Result<[f64; 3], String> {
        Ok([self.bx_meters()?, self.by_meters()?, self.bz_meters()?])
    }

    /// Quality/status nibble for the IF.
    pub fn if_status(&self, which: IfId) -> Result<u8, String> {
        let mut offset = 2 * 3;
        if matches!(which, IfId::C | IfId::D) {
            offset += 1;
        }
        let mut status = self.cursor.u8_at(offset)?;
        if matches!(which, IfId::A | IfId::C) {
            status >>= 4;
        }
        Ok(status & 0x0f)
    }

    /// Nominal sensitivity multiplier for the IF.
    pub fn nominal_sensitivity(&self, which: IfId) -> Result<f32, String> {
        self.cursor.f32_at(2 * (4 + which.index() * 2))
    }

    /// Circular polarization routed through the IF.
    pub fn if_polarization(&self, which: IfId) -> Result<CircularPolarization, String> {
        let bits = self.cursor.u8_at(2)?;
        let swap = (bits & 0x80) != 0;
        Ok(match which {
            IfId::A | IfId::B => {
                if swap {
                    CircularPolarization::Left
                } else {
                    CircularPolarization::Right
                }
            }
            IfId::C | IfId::D => {
                if swap {
                    CircularPolarization::Right
                } else {
                    CircularPolarization::Left
                }
            }
        })
    }

    /// Whether nominal sensitivity scaling has already been applied.
    pub fn nominal_sensitivity_applied(&self, which: IfId, revision: u16) -> Result<bool, String> {
        if revision < 25 {
            return Ok(true);
        }
        let bits = self.cursor.i16_at(2 * (64 + which.index()))?;
        Ok((bits & 0x2000) != 0)
    }

    /// Array-family label matching CASA's ADA helper.
    pub fn array_name(&self) -> Result<String, String> {
        let bits = self.cursor.i16_at(2)?;
        let fiber = (bits & 0x0040) != 0;
        if fiber {
            if self.antenna_id()? > 28 {
                Ok("VLA:_".to_string())
            } else {
                Ok("EVLA:".to_string())
            }
        } else {
            Ok("VLA:_".to_string())
        }
    }

    /// Pad label matching CASA's `VLAADA::padName()`.
    pub fn pad_name(&self) -> Result<String, String> {
        const PAD_NAMES: [(&str, f64); 74] = [
            ("W1", 77.0),
            ("W2", 49.0),
            ("W3", 96.0),
            ("W4", 156.0),
            ("W5", 229.0),
            ("W6", 312.0),
            ("W7", 406.0),
            ("W8", 510.0),
            ("W9", 623.0),
            ("W10", 747.0),
            ("W12", 1021.0),
            ("W14", 1328.0),
            ("W16", 1667.0),
            ("W18", 2041.0),
            ("W20", 2446.0),
            ("W24", 3354.0),
            ("W28", 4391.0),
            ("W32", 5470.0),
            ("W36", 6671.0),
            ("W40", 7988.0),
            ("W48", 10926.0),
            ("W56", 14206.0),
            ("W64", 17843.0),
            ("W72", 21803.0),
            ("E1", 151.0),
            ("E2", 38.0),
            ("E3", 73.0),
            ("E4", 119.0),
            ("E5", 173.0),
            ("E6", 236.0),
            ("E7", 305.0),
            ("E8", 382.0),
            ("E9", 466.0),
            ("E10", 558.0),
            ("E12", 765.0),
            ("E14", 1000.0),
            ("E16", 1257.0),
            ("E18", 1548.0),
            ("E20", 1868.0),
            ("E24", 2552.0),
            ("E28", 3331.0),
            ("E32", 4180.0),
            ("E36", 5119.0),
            ("E40", 6127.0),
            ("E48", 8325.0),
            ("E56", 10814.0),
            ("E64", 13620.0),
            ("E72", 16204.0),
            ("N1", 2.5),
            ("N2", -100.0),
            ("N3", -175.0),
            ("N4", -250.0),
            ("N5", -362.0),
            ("N6", -495.0),
            ("N7", -646.0),
            ("N8", -813.0),
            ("N9", -995.0),
            ("N10", -1193.0),
            ("N12", -1632.0),
            ("N14", -2126.0),
            ("N16", -2673.0),
            ("N18", -3271.0),
            ("N20", -3917.0),
            ("N24", -5539.0),
            ("N28", -6976.0),
            ("N32", -8770.0),
            ("N36", -10733.0),
            ("N40", -12858.0),
            ("N48", -17583.0),
            ("N56", -22919.0),
            ("N64", -28827.0),
            ("N72", -35283.0),
            ("MPD", 1148.0),
            ("VPT", -46201.0),
        ];

        let x = self.bx_meters()?;
        let prefix = self.array_name()?;
        for (name, nominal_ns) in PAD_NAMES {
            let nominal_x = nominal_ns * meters_per_nanosecond();
            if (x - nominal_x).abs() <= 0.5 {
                return Ok(format!("{prefix}{name}"));
            }
        }
        Ok("UNKNOWN".to_string())
    }
}

/// CDA view onto a logical record.
#[derive(Debug, Clone, Copy)]
pub struct CorrelatorDataArea<'a> {
    cursor: ModcompCursor<'a>,
    offset: usize,
    baseline_size_bytes: usize,
    n_antennas: usize,
    n_channels_true: usize,
}

impl<'a> CorrelatorDataArea<'a> {
    /// Construct a CDA view over the logical-record bytes.
    pub fn new(
        record_bytes: &'a [u8],
        offset_bytes: u32,
        baseline_size_bytes: u16,
        n_antennas: u16,
        n_channels_true: u32,
    ) -> Result<Self, String> {
        let offset = offset_bytes as usize;
        if offset == 0 {
            return Err("CDA is not present in this logical record".to_string());
        }
        if n_channels_true == 0 {
            return Err("CDA true channel count must be positive".to_string());
        }
        let end = offset
            .checked_add(baseline_size_bytes as usize)
            .ok_or_else(|| "CDA baseline size overflow".to_string())?;
        let _ = record_bytes
            .get(offset..end)
            .ok_or_else(|| format!("CDA offset out of range: {offset}"))?;
        Ok(Self {
            cursor: ModcompCursor::new(record_bytes),
            offset,
            baseline_size_bytes: baseline_size_bytes as usize,
            n_antennas: n_antennas as usize,
            n_channels_true: n_channels_true as usize,
        })
    }

    /// Whether the CDA is present.
    pub fn is_valid(&self) -> bool {
        self.offset != 0
    }

    /// Number of antennas represented in this CDA.
    pub fn n_antennas(&self) -> usize {
        self.n_antennas
    }

    /// Baseline record size in bytes.
    pub fn baseline_size_bytes(&self) -> usize {
        self.baseline_size_bytes
    }

    /// Number of archived channels including channel zero.
    pub fn n_channels_true(&self) -> usize {
        self.n_channels_true
    }

    /// Number of archived cross-correlation baselines.
    pub fn n_cross_correlations(&self) -> usize {
        self.n_antennas * (self.n_antennas.saturating_sub(1)) / 2
    }

    /// Decode the selected auto-correlation baseline.
    pub fn auto_corr(&self, which: usize) -> Result<BaselineRecord<'a>, String> {
        if which >= self.n_antennas {
            return Err(format!(
                "auto-correlation index out of range: {which} >= {}",
                self.n_antennas
            ));
        }
        let baseline_offset = self
            .baseline_size_bytes
            .checked_mul(which)
            .and_then(|delta| self.offset.checked_add(delta))
            .ok_or_else(|| "auto-correlation baseline offset overflow".to_string())?;
        self.baseline_at(baseline_offset)
    }

    /// Decode the selected cross-correlation baseline.
    pub fn cross_corr(&self, which: usize) -> Result<BaselineRecord<'a>, String> {
        let total = self.n_cross_correlations();
        if which >= total {
            return Err(format!(
                "cross-correlation index out of range: {which} >= {total}"
            ));
        }
        let start = self
            .baseline_size_bytes
            .checked_mul(self.n_antennas)
            .and_then(|delta| self.offset.checked_add(delta))
            .ok_or_else(|| "cross-correlation start offset overflow".to_string())?;
        let baseline_offset = self
            .baseline_size_bytes
            .checked_mul(which)
            .and_then(|delta| start.checked_add(delta))
            .ok_or_else(|| "cross-correlation baseline offset overflow".to_string())?;
        self.baseline_at(baseline_offset)
    }

    fn baseline_at(&self, offset: usize) -> Result<BaselineRecord<'a>, String> {
        let bytes = self.cursor.bytes_at(offset, self.baseline_size_bytes)?;
        if self.n_channels_true == 1 {
            Ok(BaselineRecord::Continuum(ContinuumBaselineRecord {
                cursor: ModcompCursor::new(bytes),
            }))
        } else {
            Ok(BaselineRecord::SpectralLine(SpectralLineRecord {
                cursor: ModcompCursor::new(bytes),
                n_channels_true: self.n_channels_true,
            }))
        }
    }
}

/// Decoded baseline record.
#[derive(Debug, Clone, Copy)]
pub enum BaselineRecord<'a> {
    /// Continuum-format baseline.
    Continuum(ContinuumBaselineRecord<'a>),
    /// Spectral-line baseline.
    SpectralLine(SpectralLineRecord<'a>),
}

impl<'a> BaselineRecord<'a> {
    /// Scale factor applied to raw correlation integers.
    pub fn scale(&self) -> Result<u32, String> {
        match self {
            Self::Continuum(record) => record.scale(),
            Self::SpectralLine(record) => record.scale(),
        }
    }

    /// Zero-based antenna index for antenna 1.
    pub fn ant1(&self) -> Result<u8, String> {
        match self {
            Self::Continuum(record) => record.ant1(),
            Self::SpectralLine(record) => record.ant1(),
        }
    }

    /// Zero-based antenna index for antenna 2.
    pub fn ant2(&self) -> Result<u8, String> {
        match self {
            Self::Continuum(record) => record.ant2(),
            Self::SpectralLine(record) => record.ant2(),
        }
    }

    /// Scaled complex data values.
    pub fn data(&self) -> Result<Vec<Complex32>, String> {
        match self {
            Self::Continuum(record) => record.data(),
            Self::SpectralLine(record) => record.data(),
        }
    }

    /// Per-sample flags.
    pub fn flags(&self) -> Result<Vec<bool>, String> {
        match self {
            Self::Continuum(record) => record.flags(),
            Self::SpectralLine(record) => record.flags(),
        }
    }
}

/// Continuum baseline record.
#[derive(Debug, Clone, Copy)]
pub struct ContinuumBaselineRecord<'a> {
    cursor: ModcompCursor<'a>,
}

impl<'a> ContinuumBaselineRecord<'a> {
    /// Scale factor for the archived visibility integers.
    pub fn scale(&self) -> Result<u32, String> {
        baseline_scale(&self.cursor, 0)
    }

    /// Zero-based antenna index for antenna 1.
    pub fn ant1(&self) -> Result<u8, String> {
        baseline_ant1(&self.cursor, 2)
    }

    /// Zero-based antenna index for antenna 2.
    pub fn ant2(&self) -> Result<u8, String> {
        baseline_ant2(&self.cursor, 2)
    }

    /// Four continuum correlation products.
    pub fn data(&self) -> Result<Vec<Complex32>, String> {
        let scale = self.scale()? as f32;
        let mut values = Vec::with_capacity(4);
        for index in 0..4 {
            let base = 4 + index * 6;
            let real = self.cursor.i16_at(base)? as f32 / scale;
            let imag = self.cursor.i16_at(base + 2)? as f32 / scale;
            values.push(Complex32::new(real, imag));
        }
        Ok(values)
    }

    /// Continuum correlation flags.
    pub fn flags(&self) -> Result<Vec<bool>, String> {
        Ok(self
            .cursor
            .bytes_at(2, 4)?
            .iter()
            .map(|&value| value != 0)
            .collect())
    }

    /// Continuum variances scaled like CASA's `variance()` helper.
    pub fn variance(&self) -> Result<Vec<f32>, String> {
        let scale = self.scale()? as f32;
        let mut values = Vec::with_capacity(4);
        for index in 0..4 {
            let base = 8 + index * 6;
            values.push(self.cursor.u16_at(base)? as f32 / scale);
        }
        Ok(values)
    }
}

/// Spectral-line baseline record.
#[derive(Debug, Clone, Copy)]
pub struct SpectralLineRecord<'a> {
    cursor: ModcompCursor<'a>,
    n_channels_true: usize,
}

impl<'a> SpectralLineRecord<'a> {
    /// Scale factor for the archived visibility integers.
    pub fn scale(&self) -> Result<u32, String> {
        baseline_scale(&self.cursor, self.header_offset_bytes()?)
    }

    /// Zero-based antenna index for antenna 1.
    pub fn ant1(&self) -> Result<u8, String> {
        let offset = self
            .header_offset_bytes()?
            .checked_add(2)
            .ok_or_else(|| "spectral-line header offset overflow".to_string())?;
        baseline_ant1(&self.cursor, offset)
    }

    /// Zero-based antenna index for antenna 2.
    pub fn ant2(&self) -> Result<u8, String> {
        let offset = self
            .header_offset_bytes()?
            .checked_add(2)
            .ok_or_else(|| "spectral-line header offset overflow".to_string())?;
        baseline_ant2(&self.cursor, offset)
    }

    /// Spectral-line correlations, excluding the archived channel-zero average.
    pub fn data(&self) -> Result<Vec<Complex32>, String> {
        let true_channels = self.true_channels_without_average();
        let scale = self.scale()? as f32;
        // Validate the payload slice against the baseline buffer before
        // allocating so malformed channel counts cannot trigger OOM.
        let raw = self.data_slice()?;
        let mut values = Vec::with_capacity(true_channels);
        for chunk in raw.as_chunks::<4>().0 {
            let real = i16::from_be_bytes([chunk[0], chunk[1]]) as f32 / scale;
            let imag = i16::from_be_bytes([chunk[2], chunk[3]]) as f32 / scale;
            values.push(Complex32::new(real, imag));
        }
        Ok(values)
    }

    /// CASA currently exposes spectral flags as all-false.
    pub fn flags(&self) -> Result<Vec<bool>, String> {
        let _ = self.data_slice()?;
        Ok(vec![false; self.true_channels_without_average()])
    }

    fn data_slice(&self) -> Result<&'a [u8], String> {
        let base = self
            .header_words()
            .checked_add(4)
            .and_then(|words| words.checked_mul(2))
            .ok_or_else(|| "spectral-line header offset overflow".to_string())?;
        let byte_len = self
            .true_channels_without_average()
            .checked_mul(4)
            .ok_or_else(|| "spectral-line channel byte count overflow".to_string())?;
        self.cursor.bytes_at(base, byte_len)
    }

    fn header_words(&self) -> usize {
        self.n_channels_true.div_ceil(16)
    }

    fn header_offset_bytes(&self) -> Result<usize, String> {
        self.header_words()
            .checked_mul(2)
            .ok_or_else(|| "spectral-line header offset overflow".to_string())
    }

    fn true_channels_without_average(&self) -> usize {
        self.n_channels_true.saturating_sub(1)
    }
}

fn baseline_scale(cursor: &ModcompCursor<'_>, header_offset: usize) -> Result<u32, String> {
    let offset = header_offset
        .checked_add(1)
        .ok_or_else(|| "baseline scale offset overflow".to_string())?;
    let exponent = cursor.i8_at(offset)? as i32;
    Ok(1_u32.wrapping_shl((exponent + 8) as u32))
}

fn baseline_ant1(cursor: &ModcompCursor<'_>, header_offset: usize) -> Result<u8, String> {
    let bytes = cursor.bytes_at(header_offset, 2)?;
    let high = (bytes[0] & 0xe0) >> 5;
    let low = (bytes[1] & 0x03) << 2;
    Ok(high | low)
}

fn baseline_ant2(cursor: &ModcompCursor<'_>, header_offset: usize) -> Result<u8, String> {
    let offset = header_offset
        .checked_add(1)
        .ok_or_else(|| "baseline antenna offset overflow".to_string())?;
    Ok(cursor.u8_at(offset)? & 0x1f)
}

fn meters_per_nanosecond() -> f64 {
    299_792_458.0 / 1.0e9
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod guard_tests {
    use super::{
        CdaId, CorrelatorDataArea, CorrelatorMode, ModcompCursor, RecordControlArea,
        SubarrayDataArea,
    };

    #[test]
    fn cursor_rejects_slice_addition_overflow() {
        let cursor = ModcompCursor::new(&[0_u8; 16]);
        assert!(
            cursor
                .bytes_at(usize::MAX, 1)
                .unwrap_err()
                .contains("overflow")
        );
        assert!(
            cursor
                .f64_at(usize::MAX - 2)
                .unwrap_err()
                .contains("overflow")
        );
    }

    #[test]
    fn rca_rejects_word_to_byte_and_ada_offset_overflows() {
        let mut bytes = vec![0_u8; 128];
        bytes[2 * 12..2 * 12 + 4].copy_from_slice(&0x8000_0001_u32.to_be_bytes());
        bytes[2 * 14..2 * 14 + 4].copy_from_slice(&0x8000_0000_u32.to_be_bytes());
        bytes[2 * 16..2 * 16 + 2].copy_from_slice(&0x8000_u16.to_be_bytes());
        bytes[2 * 17..2 * 17 + 2].copy_from_slice(&2_u16.to_be_bytes());
        bytes[2 * 18..2 * 18 + 4].copy_from_slice(&0x8000_0000_u32.to_be_bytes());
        bytes[2 * 20..2 * 20 + 2].copy_from_slice(&0x8000_u16.to_be_bytes());
        bytes[2 * 21..2 * 21 + 2].copy_from_slice(&0x8000_u16.to_be_bytes());

        let rca = RecordControlArea::new(&bytes);
        assert!(rca.sda_offset_bytes().unwrap_err().contains("overflow"));
        assert!(rca.ada_offset_bytes(0).unwrap_err().contains("overflow"));
        assert!(rca.ada_offset_bytes(1).unwrap_err().contains("overflow"));
        assert!(rca.ada_size_bytes().unwrap_err().contains("overflow"));
        assert!(rca.cda_offset_bytes(0).unwrap_err().contains("overflow"));
        assert!(rca.cda_header_bytes(0).unwrap_err().contains("overflow"));
        assert!(rca.cda_baseline_bytes(0).unwrap_err().contains("overflow"));
    }

    #[test]
    fn sda_rejects_out_of_range_channel_width_exponents_and_parses_lowercase_modes() {
        let mut bytes = vec![0_u8; 512];
        bytes[2 * 18] = 0x20; // 4 true channels on CDA0
        bytes[2 * 157..2 * 157 + 4].copy_from_slice(b"pa  ");

        let sda = SubarrayDataArea::new(&bytes, 0).unwrap();
        assert_eq!(sda.correlator_mode().unwrap(), CorrelatorMode::Pa);

        for bad_exp in [-1_i16, i16::MIN, 31, 32, i16::MAX] {
            bytes[2 * 166..2 * 166 + 2].copy_from_slice(&bad_exp.to_be_bytes());
            let sda = SubarrayDataArea::new(&bytes, 0).unwrap();
            assert!(
                sda.channel_width_hz(CdaId::Cda0)
                    .unwrap_err()
                    .contains("invalid channel width exponent"),
                "bad_exp={bad_exp}"
            );
        }

        bytes[2 * 166..2 * 166 + 2].copy_from_slice(&30_i16.to_be_bytes());
        let sda = SubarrayDataArea::new(&bytes, 0).unwrap();
        assert!(sda.channel_width_hz(CdaId::Cda0).unwrap() > 0.0);
    }

    #[test]
    fn cda_and_spectral_line_reject_zero_and_oversized_channel_counts_without_oom() {
        let bytes = vec![0_u8; 64];
        assert!(
            CorrelatorDataArea::new(&bytes, 4, 28, 1, 0)
                .unwrap_err()
                .contains("positive")
        );

        let cda = CorrelatorDataArea::new(&bytes, 4, 28, 1, u32::MAX).unwrap();
        let baseline = cda.auto_corr(0).unwrap();
        assert!(baseline.data().is_err());
        assert!(baseline.flags().is_err());
    }
}
