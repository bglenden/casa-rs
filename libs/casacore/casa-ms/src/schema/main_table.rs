// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column and keyword definitions for the MS main table.
//!
//! The main table holds one row per visibility sample (baseline x time).
//! Required columns include antenna IDs, time, UVW, flags, and weights.
//! Data columns (DATA, CORRECTED_DATA, etc.) are optional.
//!
//! Cf. C++ `MSMainEnums.h` and `MSTableImpl::colMapDef` for the main table.

use casa_core::PrimitiveType::{Bool, Complex32, Float32, Float64, Int32};
use casa_measures::table_measures::MeasureType;

use crate::column_def::{ColumnDef, KeywordDef, KeywordValueType};
use crate::schema::SubtableId;

/// Required columns of the MS main table.
///
/// These 21 columns must be present in every valid MeasurementSet.
/// Cf. C++ `MSMainEnums::PredefinedColumns` (required subset).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("ANTENNA1", Int32, "ID of first antenna in interferometer"),
    ColumnDef::scalar("ANTENNA2", Int32, "ID of second antenna in interferometer"),
    ColumnDef::scalar("ARRAY_ID", Int32, "ID of array or subarray"),
    ColumnDef::scalar("DATA_DESC_ID", Int32, "The data description table index"),
    ColumnDef::scalar("EXPOSURE", Float64, "The effective integration time").with_unit("s"),
    ColumnDef::scalar("FEED1", Int32, "The feed index for ANTENNA1"),
    ColumnDef::scalar("FEED2", Int32, "The feed index for ANTENNA2"),
    ColumnDef::scalar("FIELD_ID", Int32, "Unique id for this pointing"),
    ColumnDef::variable(
        "FLAG",
        Bool,
        2,
        "The data flags, array of bools with same shape as data",
    ),
    ColumnDef::variable(
        "FLAG_CATEGORY",
        Bool,
        3,
        "The flag category, NUM_CAT flags for each datum",
    ),
    ColumnDef::scalar(
        "FLAG_ROW",
        Bool,
        "Row flag - flag all data in this row if True",
    ),
    ColumnDef::scalar("INTERVAL", Float64, "The sampling interval").with_unit("s"),
    ColumnDef::scalar(
        "OBSERVATION_ID",
        Int32,
        "ID for this observation, index in OBSERVATION table",
    ),
    ColumnDef::scalar(
        "PROCESSOR_ID",
        Int32,
        "Id for backend processor, index in PROCESSOR table",
    ),
    ColumnDef::scalar(
        "SCAN_NUMBER",
        Int32,
        "Sequential scan number from on-line system",
    ),
    ColumnDef::variable(
        "SIGMA",
        Float32,
        1,
        "Estimated rms noise for channel with unity bandpass response",
    ),
    ColumnDef::scalar("STATE_ID", Int32, "ID for this observing state"),
    ColumnDef::scalar("TIME", Float64, "Modified Julian Day")
        .with_unit("s")
        .with_measure(Some(MeasureType::Epoch), "UTC"),
    ColumnDef::scalar("TIME_CENTROID", Float64, "Modified Julian Day for centroid")
        .with_unit("s")
        .with_measure(Some(MeasureType::Epoch), "UTC"),
    // Muvw has no MeasureType. Metadata writes "uvw" with casacore’s default ITRF frame (#847).
    ColumnDef::fixed(
        "UVW",
        Float64,
        &[3],
        "Vector with uvw coordinates (in meters)",
    )
    .with_unit("m")
    .with_measure(None, "ITRF"),
    ColumnDef::variable(
        "WEIGHT",
        Float32,
        1,
        "Weight for each polarization spectrum",
    ),
];

/// Optional columns of the MS main table.
///
/// Cf. C++ `MSMainEnums::PredefinedColumns` (optional subset).
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar(
        "ANTENNA3",
        Int32,
        "ID of third antenna in triple correlations",
    ),
    ColumnDef::scalar(
        "BASELINE_REF",
        Bool,
        "Reference antenna for this baseline, True for ANTENNA1",
    ),
    ColumnDef::variable("CORRECTED_DATA", Complex32, 2, "The corrected data column"),
    ColumnDef::variable("DATA", Complex32, 2, "The data column, i.e. the raw data"),
    ColumnDef::scalar("FEED3", Int32, "Feed id on ANTENNA3"),
    ColumnDef::variable(
        "FLOAT_DATA",
        Float32,
        2,
        "Floating point data - for single dish",
    ),
    ColumnDef::variable(
        "IMAGING_WEIGHT",
        Float32,
        1,
        "Weight set by imaging task (e.g. uniform weighting)",
    ),
    ColumnDef::variable(
        "LAG_DATA",
        Complex32,
        2,
        "The lag data column (NUM_CORR, NUM_LAG)",
    ),
    ColumnDef::variable("MODEL_DATA", Complex32, 2, "The model data column"),
    ColumnDef::scalar("PHASE_ID", Int32, "Id for phase switching"),
    ColumnDef::scalar("PULSAR_BIN", Int32, "Pulsar pulse-phase bin for this DATA"),
    ColumnDef::scalar(
        "PULSAR_GATE_ID",
        Int32,
        "ID for this gate, index into PULSAR_GATE table",
    ),
    ColumnDef::variable(
        "SIGMA_SPECTRUM",
        Float32,
        2,
        "Estimated rms noise for each data point",
    ),
    ColumnDef::scalar("TIME_EXTRA_PREC", Float64, "Additional precision for TIME").with_unit("s"),
    ColumnDef::fixed(
        "UVW2",
        Float64,
        &[3],
        "UVW for second pair of triple correlation",
    )
    .with_unit("m")
    .with_measure(None, "ITRF"),
    ColumnDef::variable(
        "VIDEO_POINT",
        Complex32,
        1,
        "Zero frequency point for lag transform",
    ),
    ColumnDef::variable("WEIGHT_SPECTRUM", Float32, 2, "Weight for each data point"),
    ColumnDef::variable(
        "CORRECTED_WEIGHT_SPECTRUM",
        Float32,
        2,
        "Weight for each corrected data point",
    ),
];

/// Enum-backed selector for optional MS main-table columns.
///
/// This replaces stringly typed column selection in
/// [`MeasurementSetBuilder`](crate::builder::MeasurementSetBuilder) so callers
/// get compile-time validation and deterministic output ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum OptionalMainColumn {
    /// ID of third antenna in triple correlations.
    Antenna3,
    /// Reference antenna flag for this baseline.
    BaselineRef,
    /// Corrected complex visibility data.
    CorrectedData,
    /// Raw complex visibility data.
    Data,
    /// Feed index for the third antenna.
    Feed3,
    /// Single-dish float visibility data.
    FloatData,
    /// Imaging weight column.
    ImagingWeight,
    /// Lag-domain visibility data.
    LagData,
    /// Model visibility data.
    ModelData,
    /// ID for this phase.
    PhaseId,
    /// Pulsar bin number.
    PulsarBin,
    /// Pulsar gate ID.
    PulsarGateId,
    /// Per-channel sigma estimates.
    SigmaSpectrum,
    /// Extra precision term for TIME.
    TimeExtraPrec,
    /// Secondary UVW coordinates.
    Uvw2,
    /// Zero frequency point for lag transform.
    VideoPoint,
    /// Per-channel weights.
    WeightSpectrum,
    /// Per-channel corrected weights.
    CorrectedWeightSpectrum,
}

impl OptionalMainColumn {
    /// All optional main-table columns in canonical MS schema order.
    pub const ALL: &[Self] = &[
        Self::Antenna3,
        Self::BaselineRef,
        Self::CorrectedData,
        Self::Data,
        Self::Feed3,
        Self::FloatData,
        Self::ImagingWeight,
        Self::LagData,
        Self::ModelData,
        Self::PhaseId,
        Self::PulsarBin,
        Self::PulsarGateId,
        Self::SigmaSpectrum,
        Self::TimeExtraPrec,
        Self::Uvw2,
        Self::VideoPoint,
        Self::WeightSpectrum,
        Self::CorrectedWeightSpectrum,
    ];

    /// The on-disk column name.
    pub const fn name(self) -> &'static str {
        self.column_def().name
    }

    /// The schema definition for this optional column.
    pub const fn column_def(self) -> &'static ColumnDef {
        match self {
            Self::Antenna3 => &OPTIONAL_COLUMNS[0],
            Self::BaselineRef => &OPTIONAL_COLUMNS[1],
            Self::CorrectedData => &OPTIONAL_COLUMNS[2],
            Self::Data => &OPTIONAL_COLUMNS[3],
            Self::Feed3 => &OPTIONAL_COLUMNS[4],
            Self::FloatData => &OPTIONAL_COLUMNS[5],
            Self::ImagingWeight => &OPTIONAL_COLUMNS[6],
            Self::LagData => &OPTIONAL_COLUMNS[7],
            Self::ModelData => &OPTIONAL_COLUMNS[8],
            Self::PhaseId => &OPTIONAL_COLUMNS[9],
            Self::PulsarBin => &OPTIONAL_COLUMNS[10],
            Self::PulsarGateId => &OPTIONAL_COLUMNS[11],
            Self::SigmaSpectrum => &OPTIONAL_COLUMNS[12],
            Self::TimeExtraPrec => &OPTIONAL_COLUMNS[13],
            Self::Uvw2 => &OPTIONAL_COLUMNS[14],
            Self::VideoPoint => &OPTIONAL_COLUMNS[15],
            Self::WeightSpectrum => &OPTIONAL_COLUMNS[16],
            Self::CorrectedWeightSpectrum => &OPTIONAL_COLUMNS[17],
        }
    }
}

/// Enum-backed selector for the complex visibility data columns.
///
/// These columns all share the same typed accessor family and differ only by
/// which optional main-table column is selected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum VisibilityDataColumn {
    /// Corrected complex visibility data.
    CorrectedData,
    /// Raw complex visibility data.
    Data,
    /// Model visibility data.
    ModelData,
}

impl VisibilityDataColumn {
    /// All complex visibility data columns in canonical schema order.
    pub const ALL: &[Self] = &[Self::CorrectedData, Self::Data, Self::ModelData];

    /// The on-disk column name.
    pub const fn name(self) -> &'static str {
        self.optional_column().name()
    }

    /// The corresponding optional main-table column selector.
    pub const fn optional_column(self) -> OptionalMainColumn {
        match self {
            Self::CorrectedData => OptionalMainColumn::CorrectedData,
            Self::Data => OptionalMainColumn::Data,
            Self::ModelData => OptionalMainColumn::ModelData,
        }
    }
}

/// The model visibility a new `MODEL_DATA` holds before any model is
/// written, for a product of correlation type `code` (casacore's Stokes
/// enum).
///
/// CASA initializes a `MODEL_DATA` column it adds to a unit point source at
/// the phase centre: 1 in every product except the cross hands `RL`, `LR`,
/// `XY` and `YX`, which hold 0 (in CASA's `msvis`, not casacore:
/// `VisSetUtil::initScrCols`, which `VisSetUtil::addScrCols` calls for
/// tclean, and `VisSet::initCalSet`, which applies the same rule). Every
/// other code, Stokes and mixed products
/// and codes casa-rs does not name included, holds 1 as in CASA. Every
/// casa-rs writer that adds `MODEL_DATA` fills it with this; a model
/// prediction written later replaces it.
#[must_use]
pub fn initial_model_visibility(code: i32) -> casa_core::Complex32 {
    use casa_core::Correlation;
    match Correlation::from_casacore_code(code) {
        Some(Correlation::RL | Correlation::LR | Correlation::XY | Correlation::YX) => {
            casa_core::Complex32::new(0.0, 0.0)
        }
        _ => casa_core::Complex32::new(1.0, 0.0),
    }
}

impl From<VisibilityDataColumn> for OptionalMainColumn {
    fn from(value: VisibilityDataColumn) -> Self {
        value.optional_column()
    }
}

const fn subtable_keyword(id: SubtableId, comment: &'static str) -> KeywordDef {
    KeywordDef {
        name: id.name(),
        value_type: KeywordValueType::Table,
        required: id.is_required(),
        comment,
    }
}

/// Required keywords of the MS main table.
///
/// Includes the 12 required subtable references plus MS_VERSION.
/// Cf. C++ `MSMainEnums::PredefinedKeywords`.
pub const REQUIRED_KEYWORDS: &[KeywordDef] = &[
    KeywordDef {
        name: "MS_VERSION",
        value_type: KeywordValueType::Float,
        required: true,
        comment: "MS version number",
    },
    subtable_keyword(SubtableId::Antenna, "Antenna subtable"),
    subtable_keyword(SubtableId::DataDescription, "Data description subtable"),
    subtable_keyword(SubtableId::Feed, "Feed subtable"),
    subtable_keyword(SubtableId::Field, "Field subtable"),
    subtable_keyword(SubtableId::FlagCmd, "Flag command subtable"),
    subtable_keyword(SubtableId::History, "History subtable"),
    subtable_keyword(SubtableId::Observation, "Observation subtable"),
    subtable_keyword(SubtableId::Pointing, "Pointing subtable"),
    subtable_keyword(SubtableId::Polarization, "Polarization subtable"),
    subtable_keyword(SubtableId::Processor, "Processor subtable"),
    subtable_keyword(SubtableId::SpectralWindow, "Spectral window subtable"),
    subtable_keyword(SubtableId::State, "State subtable"),
];

/// Optional keywords of the MS main table.
pub const OPTIONAL_KEYWORDS: &[KeywordDef] = &[
    subtable_keyword(SubtableId::Doppler, "Doppler subtable"),
    subtable_keyword(SubtableId::FreqOffset, "Frequency offset subtable"),
    subtable_keyword(SubtableId::Source, "Source subtable"),
    subtable_keyword(SubtableId::SysCal, "System calibration subtable"),
    subtable_keyword(SubtableId::Weather, "Weather subtable"),
    KeywordDef {
        name: "SORT_COLUMNS",
        value_type: KeywordValueType::String,
        required: false,
        comment: "Columns on which the MS is sorted",
    },
    KeywordDef {
        name: "SORT_ORDER",
        value_type: KeywordValueType::String,
        required: false,
        comment: "Sort order of the MS",
    },
    KeywordDef {
        name: "SORTED_TABLES",
        value_type: KeywordValueType::Table,
        required: false,
        comment: "Sorted table references",
    },
    KeywordDef {
        name: "CAL_TABLES",
        value_type: KeywordValueType::Table,
        required: false,
        comment: "Calibration table references",
    },
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_def::build_table_schema;

    #[test]
    fn main_schema_builds_with_and_without_optional_columns() {
        assert_eq!(REQUIRED_COLUMNS.len(), 21);
        build_table_schema(REQUIRED_COLUMNS).expect("required columns");
        build_table_schema(&[REQUIRED_COLUMNS, OPTIONAL_COLUMNS].concat())
            .expect("distinct required and optional columns");
    }

    /// CASA's initial model (`VisSetUtil::initScrCols`): 0 in exactly the
    /// cross hands RL, LR, XY and YX, 1 in every other code, unknown ones
    /// included.
    #[test]
    fn initial_model_is_casas_unit_point_source() {
        use casa_core::{Complex32, Correlation};
        for correlation in Correlation::ALL {
            let zero = matches!(
                correlation,
                Correlation::RL | Correlation::LR | Correlation::XY | Correlation::YX
            );
            assert_eq!(
                initial_model_visibility(correlation.casacore_code()),
                Complex32::new(if zero { 0.0 } else { 1.0 }, 0.0),
                "{correlation:?}"
            );
        }
        assert_eq!(initial_model_visibility(0), Complex32::new(1.0, 0.0));
        assert_eq!(initial_model_visibility(99), Complex32::new(1.0, 0.0));
    }

    #[test]
    fn optional_selectors_follow_the_ms_schema_order() {
        use OptionalMainColumn::*;
        let expected = [
            (Antenna3, "ANTENNA3"),
            (BaselineRef, "BASELINE_REF"),
            (CorrectedData, "CORRECTED_DATA"),
            (Data, "DATA"),
            (Feed3, "FEED3"),
            (FloatData, "FLOAT_DATA"),
            (ImagingWeight, "IMAGING_WEIGHT"),
            (LagData, "LAG_DATA"),
            (ModelData, "MODEL_DATA"),
            (PhaseId, "PHASE_ID"),
            (PulsarBin, "PULSAR_BIN"),
            (PulsarGateId, "PULSAR_GATE_ID"),
            (SigmaSpectrum, "SIGMA_SPECTRUM"),
            (TimeExtraPrec, "TIME_EXTRA_PREC"),
            (Uvw2, "UVW2"),
            (VideoPoint, "VIDEO_POINT"),
            (WeightSpectrum, "WEIGHT_SPECTRUM"),
            (CorrectedWeightSpectrum, "CORRECTED_WEIGHT_SPECTRUM"),
        ];
        assert_eq!(OPTIONAL_COLUMNS.len(), expected.len());
        assert_eq!(OptionalMainColumn::ALL, expected.map(|(column, _)| column));
        for ((column, name), definition) in expected.into_iter().zip(OPTIONAL_COLUMNS) {
            assert_eq!(column.name(), name);
            assert_eq!(definition.name, name);
        }
    }

    #[test]
    fn visibility_data_columns_map_to_optional_columns() {
        use VisibilityDataColumn::*;
        for (column, optional, name) in [
            (Data, OptionalMainColumn::Data, "DATA"),
            (
                CorrectedData,
                OptionalMainColumn::CorrectedData,
                "CORRECTED_DATA",
            ),
            (ModelData, OptionalMainColumn::ModelData, "MODEL_DATA"),
        ] {
            assert_eq!(column.optional_column(), optional);
            assert_eq!(column.name(), name);
        }
    }

    #[test]
    fn required_keywords_include_ms_version() {
        assert!(REQUIRED_KEYWORDS.iter().any(|k| k.name == "MS_VERSION"));
    }

    #[test]
    fn required_keywords_include_all_required_subtables() {
        for id in super::SubtableId::ALL_REQUIRED {
            assert!(
                REQUIRED_KEYWORDS.iter().any(|k| k.name == id.name()),
                "missing keyword for subtable {}",
                id.name()
            );
        }
    }
}
