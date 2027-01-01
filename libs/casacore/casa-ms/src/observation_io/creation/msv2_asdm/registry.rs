// SPDX-License-Identifier: LGPL-3.0-or-later
//! Authoritative inventory of upstream CASA / ALMA ASDM tables, tag types,
//! integer identifier domains, cross-table references, and schema variants.
//!
//! Covers all 71 verbatim `ASDM_*` tables produced by CASA `importasdm(asis=...)`
//! (`Name2Table.cc` / `ASDMTables.cc`) plus the 3 legacy-only tables and
//! column-name/type variants produced by CASA `table.fromASDM`
//! (`asdmCasaSaxHandler.cc`).

use casa_core::PrimitiveType;
use casa_observation::ObservationError;
use casa_tables::{ColumnType, TableSchema};

use crate::observation_io::update::request_error;

/// An ASDM local identifier domain whose values are scoped to one ASDM input
/// namespace and must be consistently remapped across tables during a merge.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum Domain {
    // --- 26 Tag-keyed upstream ASDM tables (TagType.cc) ---
    AlmaRadiometer,
    Annotation,
    Antenna,
    CalData,
    CalReduction,
    ConfigDescription,
    CorrelatorMode,
    DataDescription,
    DelayModelFixedParameters,
    DelayModelVariableParameters,
    ExecBlock,
    Field,
    Flag,
    Holography,
    Observation,
    Polarization,
    PostProcessing,
    Processor,
    Pulsar,
    SBSummary,
    Scale,
    SpectralWindow,
    SquareLawDetector,
    State,
    Station,
    SwitchCycle,
    // --- 2 Legacy-only Tag-keyed tables (asdmCasaSaxHandler.cc) ---
    AlmaCorrelatorMode,
    Beam,
    // --- 7 Integer-ID-keyed upstream ASDM tables ---
    Doppler,
    Ephemeris,
    Feed,
    FocusModel,
    PointingModel,
    Receiver,
    Source,
    // --- 1 Legacy-only Integer-ID-keyed table (asdmCasaSaxHandler.cc) ---
    SourceParameter,
}

impl Domain {
    /// Conventional MSv2 subtable name defining this identifier domain.
    pub(super) const fn table_name(self) -> &'static str {
        match self {
            Self::AlmaRadiometer => "ASDM_ALMARADIOMETER",
            Self::Annotation => "ASDM_ANNOTATION",
            Self::Antenna => "ASDM_ANTENNA",
            Self::CalData => "ASDM_CALDATA",
            Self::CalReduction => "ASDM_CALREDUCTION",
            Self::ConfigDescription => "ASDM_CONFIGDESCRIPTION",
            Self::CorrelatorMode => "ASDM_CORRELATORMODE",
            Self::DataDescription => "ASDM_DATADESCRIPTION",
            Self::DelayModelFixedParameters => "ASDM_DELAYMODELFIXEDPARAMETERS",
            Self::DelayModelVariableParameters => "ASDM_DELAYMODELVARIABLEPARAMETERS",
            Self::ExecBlock => "ASDM_EXECBLOCK",
            Self::Field => "ASDM_FIELD",
            Self::Flag => "ASDM_FLAG",
            Self::Holography => "ASDM_HOLOGRAPHY",
            Self::Observation => "ASDM_OBSERVATION",
            Self::Polarization => "ASDM_POLARIZATION",
            Self::PostProcessing => "ASDM_POSTPROCESSING",
            Self::Processor => "ASDM_PROCESSOR",
            Self::Pulsar => "ASDM_PULSAR",
            Self::SBSummary => "ASDM_SBSUMMARY",
            Self::Scale => "ASDM_SCALE",
            Self::SpectralWindow => "ASDM_SPECTRALWINDOW",
            Self::SquareLawDetector => "ASDM_SQUARELAWDETECTOR",
            Self::State => "ASDM_STATE",
            Self::Station => "ASDM_STATION",
            Self::SwitchCycle => "ASDM_SWITCHCYCLE",
            Self::AlmaCorrelatorMode => "ASDM_ALMACORRELATORMODE",
            Self::Beam => "ASDM_BEAM",
            Self::Doppler => "ASDM_DOPPLER",
            Self::Ephemeris => "ASDM_EPHEMERIS",
            Self::Feed => "ASDM_FEED",
            Self::FocusModel => "ASDM_FOCUSMODEL",
            Self::PointingModel => "ASDM_POINTINGMODEL",
            Self::Receiver => "ASDM_RECEIVER",
            Self::Source => "ASDM_SOURCE",
            Self::SourceParameter => "ASDM_SOURCEPARAMETER",
        }
    }

    /// Upstream ASDM `TagType` prefix string used in `<TagType>_<uint>`.
    pub(super) const fn tag_prefix(self) -> &'static str {
        match self {
            Self::AlmaRadiometer => "AlmaRadiometer",
            Self::Annotation => "Annotation",
            Self::Antenna => "Antenna",
            Self::CalData => "CalData",
            Self::CalReduction => "CalReduction",
            Self::ConfigDescription => "ConfigDescription",
            Self::CorrelatorMode => "CorrelatorMode",
            Self::DataDescription => "DataDescription",
            Self::DelayModelFixedParameters => "DelayModelFixedParameters",
            Self::DelayModelVariableParameters => "DelayModelVariableParameters",
            Self::ExecBlock => "ExecBlock",
            Self::Field => "Field",
            Self::Flag => "Flag",
            Self::Holography => "Holography",
            Self::Observation => "Observation",
            Self::Polarization => "Polarization",
            Self::PostProcessing => "PostProcessing",
            Self::Processor => "Processor",
            Self::Pulsar => "Pulsar",
            Self::SBSummary => "SBSummary",
            Self::Scale => "Scale",
            Self::SpectralWindow => "SpectralWindow",
            Self::SquareLawDetector => "SquareLawDetector",
            Self::State => "State",
            Self::Station => "Station",
            Self::SwitchCycle => "SwitchCycle",
            Self::AlmaCorrelatorMode => "AlmaCorrelatorMode",
            Self::Beam => "Beam",
            Self::Doppler => "Doppler",
            Self::Ephemeris => "Ephemeris",
            Self::Feed => "Feed",
            Self::FocusModel => "FocusModel",
            Self::PointingModel => "PointingModel",
            Self::Receiver => "Receiver",
            Self::Source => "Source",
            Self::SourceParameter => "SourceParameter",
        }
    }

    /// Whether this domain uses `Tag` strings (vs integer IDs in modern ASDM).
    pub(super) const fn is_tag_domain(self) -> bool {
        !matches!(
            self,
            Self::Doppler
                | Self::Ephemeris
                | Self::Feed
                | Self::FocusModel
                | Self::PointingModel
                | Self::Receiver
                | Self::Source
                | Self::SourceParameter
        )
    }

    /// Format a resolved local numeric identifier for provenance reporting.
    pub(super) fn format_id(self, id: u32) -> String {
        if self.is_tag_domain() {
            format!("{}_{id}", self.tag_prefix())
        } else {
            id.to_string()
        }
    }
}

/// Static topological layers of strongly connected components (SCCs) across
/// all 36 ASDM identifier domains.
///
/// Every cross-domain foreign key points strictly to an earlier layer or stays
/// within the same SCC. The only multi-domain cycle in upstream ASDM is
/// `{SpectralWindow, Doppler, Source, SourceParameter}` (`SpectralWindow.dopplerId`
/// -> `Doppler.sourceId` -> `Source.spectralWindowId`, plus legacy `Source <->
/// SourceParameter`).
pub(super) const SCC_LAYERS: &[&[Domain]] = &[
    // Layer 0: root domains with no outgoing foreign keys
    &[Domain::Station],
    &[Domain::Polarization],
    &[Domain::Holography],
    &[Domain::Pulsar],
    &[Domain::CorrelatorMode],
    &[Domain::AlmaCorrelatorMode],
    &[Domain::SquareLawDetector],
    &[Domain::SBSummary],
    &[Domain::Scale],
    &[Domain::SwitchCycle],
    &[Domain::State],
    &[Domain::Observation],
    &[Domain::CalReduction],
    &[Domain::Ephemeris],
    &[Domain::Beam],
    // Layer 1: self-referential root
    &[Domain::CalData],
    // Layer 2: depends on Station (+ self-ref)
    &[Domain::Antenna],
    // Layer 3: SpectralWindow <-> Doppler <-> Source <-> SourceParameter SCC
    &[
        Domain::SpectralWindow,
        Domain::Doppler,
        Domain::Source,
        Domain::SourceParameter,
    ],
    // Layer 4: depend on Layers 0..3
    &[Domain::AlmaRadiometer],
    &[Domain::Annotation],
    &[Domain::DataDescription],
    &[Domain::ExecBlock],
    &[Domain::Field],
    &[Domain::Flag],
    &[Domain::FocusModel],
    &[Domain::PointingModel],
    &[Domain::Receiver],
    // Layer 5: depend on Layer 4
    &[Domain::Processor],
    &[Domain::DelayModelFixedParameters],
    &[Domain::PostProcessing],
    &[Domain::Feed],
    // Layer 6: depend on Layer 5
    &[Domain::DelayModelVariableParameters],
    &[Domain::ConfigDescription],
];

/// Whether a column stores Tag strings, Int32 IDs, or either (for legacy variants).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ValueKind {
    Tag,
    Int,
    IntOrTag,
}

/// Cardinality accepted for a column (scalar, array, or either for legacy variants).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ShapeKind {
    Scalar,
    Array,
    ScalarOrArray,
}

/// Role of a recognized identifier column within an ASDM table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ColumnRole {
    /// Defines this table's primary entity identifier.
    PrimaryKey(Domain),
    /// References one (or more, for polymorphic tags) target entity domains.
    ForeignKey {
        targets: &'static [Domain],
        /// Optional column: empty/`"null_0"` tag strings, undefined/empty arrays,
        /// negative ints, and unwritten default `0` ints (when `0` is undefined
        /// in the input's target table) represent absent references.
        optional: bool,
    },
}

/// Specification of one identifier column (including legacy column-name aliases).
#[derive(Clone, Copy, Debug)]
pub(super) struct ColumnSpec {
    pub(super) names: &'static [&'static str],
    pub(super) value: ValueKind,
    pub(super) shape: ShapeKind,
    pub(super) role: ColumnRole,
}

/// Specification of one supported `ASDM_*` table.
#[derive(Clone, Copy, Debug)]
pub(super) struct TableRule {
    pub(super) name: &'static str,
    /// Entity domain defined by this table, if any.
    pub(super) defines: Option<Domain>,
    /// True for Tag-keyed tables where each PK uniquely identifies a single row.
    /// False for multi-row integer-ID tables (`Receiver`, `Source`, `Feed`, etc.).
    pub(super) single_row_per_id: bool,
    /// Identifier (PK and FK) columns declared for this table across schema variants.
    pub(super) id_columns: &'static [ColumnSpec],
    /// Non-remapped columns whose names end with `Id`/`ID`/`Oid` in upstream schemas
    /// (plain strings or external UIDs rather than local ASDM tags).
    pub(super) plain_id_columns: &'static [&'static str],
    /// Strict composite primary key columns (each entry may list aliases separated by `|`).
    /// Empty for append/log tables (`ASDM_HISTORY`, `ASDM_FLAGCMD`, `ASDM_SEEING`) and
    /// for single-row Tag-keyed tables (whose PK is enforced by `single_row_per_id`).
    pub(super) composite_key: &'static [&'static str],
}

/// Resolved binding of a [`ColumnSpec`] to an actual column present in a [`TableSchema`].
#[derive(Clone, Debug)]
pub(super) struct BoundColumn {
    pub(super) name: String,
    pub(super) is_array: bool,
    pub(super) is_string: bool,
    pub(super) role: ColumnRole,
}

impl TableRule {
    /// Validate `schema` against this rule and return all bound identifier columns.
    pub(super) fn bind_schema(
        &self,
        schema: &TableSchema,
    ) -> Result<Vec<BoundColumn>, ObservationError> {
        let mut bound = Vec::new();
        let mut pk_found = false;
        for spec in self.id_columns {
            let mut matched = None;
            for &alias in spec.names {
                if let Some(col) = schema.column(alias) {
                    if matched.is_some() {
                        return Err(request_error(format!(
                            "{} has conflicting identifier column aliases for {alias} (#2765)",
                            self.name
                        )));
                    }
                    matched = Some((alias, col));
                }
            }
            let Some((col_name, col)) = matched else {
                continue;
            };
            let is_array = match col.column_type() {
                ColumnType::Scalar => false,
                ColumnType::Array(_) => true,
                ColumnType::Record => {
                    return Err(request_error(format!(
                        "{}.{col_name} has unsupported Record column type (#2765)",
                        self.name
                    )));
                }
            };
            let shape_ok = match spec.shape {
                ShapeKind::Scalar => !is_array,
                ShapeKind::Array => is_array,
                ShapeKind::ScalarOrArray => true,
            };
            if !shape_ok {
                return Err(request_error(format!(
                    "{}.{col_name} has unexpected scalar/array shape for ASDM identifier (#2765)",
                    self.name
                )));
            }
            let is_string = match (spec.value, col.data_type()) {
                (ValueKind::Tag | ValueKind::IntOrTag, Some(PrimitiveType::String)) => true,
                (ValueKind::Int | ValueKind::IntOrTag, Some(PrimitiveType::Int32)) => false,
                (_, ty) => {
                    return Err(request_error(format!(
                        "{}.{col_name} has unexpected type {ty:?} for ASDM identifier (#2765)",
                        self.name
                    )));
                }
            };
            if matches!(spec.role, ColumnRole::PrimaryKey(_)) {
                pk_found = true;
            }
            bound.push(BoundColumn {
                name: col_name.to_owned(),
                is_array,
                is_string,
                role: spec.role,
            });
        }
        if self.defines.is_some() && !pk_found {
            return Err(request_error(format!(
                "{} is missing its primary identifier column (#2765)",
                self.name
            )));
        }
        // Reject unrecognized local-ID-like columns so unknown schema extensions
        // can never slip through un-remapped.
        for col in schema.columns() {
            let name = col.name();
            if bound.iter().any(|b| b.name == name) || self.plain_id_columns.contains(&name) {
                continue;
            }
            if is_unrecognized_id_column(name) {
                return Err(request_error(format!(
                    "unsupported identifier column {}.{name} (#2765)",
                    self.name
                )));
            }
        }
        Ok(bound)
    }

    /// Resolve `composite_key` entries to concrete column names present in `schema`.
    /// Returns `None` if this table has no strict composite key or if any key
    /// column is absent from a legacy/partial schema variant.
    pub(super) fn resolve_composite_key(&self, schema: &TableSchema) -> Option<Vec<String>> {
        if self.composite_key.is_empty() {
            return None;
        }
        let mut cols = Vec::with_capacity(self.composite_key.len());
        for &entry in self.composite_key {
            let found = entry
                .split('|')
                .find(|alias| schema.contains_column(alias))?;
            cols.push(found.to_owned());
        }
        Some(cols)
    }
}

fn is_unrecognized_id_column(name: &str) -> bool {
    // Externally scoped ALMA EntityRef UIDs (`*UID`) are globally unique archive
    // identifiers, not local per-ASDM tags.
    if name.ends_with("UID") {
        return false;
    }
    name.ends_with("Id") || name.ends_with("ID") || name.ends_with("_ID")
}

/// Parsed ASDM string tag (`<TagType>_<u32>` or plain `<u32>` for legacy string IDs).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ParsedTag {
    pub(super) domain: Domain,
    pub(super) id: u32,
    /// True when parsed from a bare integer string (e.g. legacy `Ephemeris.ephemerisId = "0"`).
    pub(super) bare_numeric: bool,
}

impl ParsedTag {
    pub(super) fn format_with_id(self, new_id: u32) -> String {
        if self.bare_numeric {
            new_id.to_string()
        } else {
            format!("{}_{new_id}", self.domain.tag_prefix())
        }
    }
}

/// Parse an ASDM tag string for a column targeting `allowed` domains.
///
/// Returns `Ok(None)` only for optional empty (`""`) or `"null_0"` strings.
pub(super) fn parse_tag(
    raw: &str,
    allowed: &[Domain],
    optional: bool,
    allow_bare_numeric: bool,
    context: &str,
) -> Result<Option<ParsedTag>, ObservationError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "null_0" {
        if optional {
            return Ok(None);
        }
        return Err(request_error(format!(
            "missing required ASDM tag in {context} (#2765)"
        )));
    }
    if let Some((prefix, num)) = trimmed.rsplit_once('_') {
        if is_ascii_digits(num)
            && let Ok(id) = num.parse::<u32>()
        {
            if let Some(&domain) = allowed.iter().find(|d| d.tag_prefix() == prefix) {
                return Ok(Some(ParsedTag {
                    domain,
                    id,
                    bare_numeric: false,
                }));
            }
            return Err(request_error(format!(
                "invalid ASDM tag type {trimmed:?} in {context} (#2765)"
            )));
        }
    } else if allow_bare_numeric
        && allowed.len() == 1
        && is_ascii_digits(trimmed)
        && let Ok(id) = trimmed.parse::<u32>()
    {
        return Ok(Some(ParsedTag {
            domain: allowed[0],
            id,
            bare_numeric: true,
        }));
    }
    Err(request_error(format!(
        "malformed ASDM tag {raw:?} in {context} (#2765)"
    )))
}

fn is_ascii_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

/// Look up the [`TableRule`] for a conventional `ASDM_*` table name.
pub(super) fn lookup_table(name: &str) -> Option<&'static TableRule> {
    TABLES.iter().find(|rule| rule.name == name)
}

// --- Declarative specification of all 74 upstream ASDM tables ---

const fn pk_tag(names: &'static [&'static str], domain: Domain) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::Tag,
        shape: ShapeKind::Scalar,
        role: ColumnRole::PrimaryKey(domain),
    }
}

const fn pk_int(names: &'static [&'static str], domain: Domain) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::Int,
        shape: ShapeKind::Scalar,
        role: ColumnRole::PrimaryKey(domain),
    }
}

const fn pk_int_or_tag(names: &'static [&'static str], domain: Domain) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::IntOrTag,
        shape: ShapeKind::Scalar,
        role: ColumnRole::PrimaryKey(domain),
    }
}

const fn fk_tag(names: &'static [&'static str], targets: &'static [Domain]) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::Tag,
        shape: ShapeKind::Scalar,
        role: ColumnRole::ForeignKey {
            targets,
            optional: false,
        },
    }
}

const fn fk_tag_opt(names: &'static [&'static str], targets: &'static [Domain]) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::Tag,
        shape: ShapeKind::Scalar,
        role: ColumnRole::ForeignKey {
            targets,
            optional: true,
        },
    }
}

const fn fk_tags(names: &'static [&'static str], targets: &'static [Domain]) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::Tag,
        shape: ShapeKind::Array,
        role: ColumnRole::ForeignKey {
            targets,
            optional: false,
        },
    }
}

const fn fk_tags_opt(names: &'static [&'static str], targets: &'static [Domain]) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::Tag,
        shape: ShapeKind::Array,
        role: ColumnRole::ForeignKey {
            targets,
            optional: true,
        },
    }
}

const fn fk_int(names: &'static [&'static str], targets: &'static [Domain]) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::Int,
        shape: ShapeKind::Scalar,
        role: ColumnRole::ForeignKey {
            targets,
            optional: false,
        },
    }
}

const fn fk_int_opt(names: &'static [&'static str], targets: &'static [Domain]) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::Int,
        shape: ShapeKind::Scalar,
        role: ColumnRole::ForeignKey {
            targets,
            optional: true,
        },
    }
}

const fn fk_ints(names: &'static [&'static str], targets: &'static [Domain]) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::Int,
        shape: ShapeKind::Array,
        role: ColumnRole::ForeignKey {
            targets,
            optional: false,
        },
    }
}

const fn fk_ints_opt(names: &'static [&'static str], targets: &'static [Domain]) -> ColumnSpec {
    ColumnSpec {
        names,
        value: ValueKind::Int,
        shape: ShapeKind::Array,
        role: ColumnRole::ForeignKey {
            targets,
            optional: true,
        },
    }
}

const CAL_FKS: &[ColumnSpec] = &[
    fk_tag(&["calDataId"], &[Domain::CalData]),
    fk_tag(&["calReductionId"], &[Domain::CalReduction]),
];

const ANT_SPW_FEED_FKS: &[ColumnSpec] = &[
    fk_tag(&["antennaId"], &[Domain::Antenna]),
    fk_tag(&["spectralWindowId"], &[Domain::SpectralWindow]),
    fk_int(&["feedId"], &[Domain::Feed]),
];

const fn cal_table(name: &'static str, composite_key: &'static [&'static str]) -> TableRule {
    TableRule {
        name,
        defines: None,
        single_row_per_id: false,
        id_columns: CAL_FKS,
        plain_id_columns: &[],
        composite_key,
    }
}

macro_rules! simple_tag_table {
    ($name:expr, $pk_col:expr, $domain:expr $(,)?) => {
        TableRule {
            name: $name,
            defines: Some($domain),
            single_row_per_id: true,
            id_columns: &[pk_tag(&[$pk_col], $domain)],
            plain_id_columns: &[],
            composite_key: &[],
        }
    };
}

/// Complete static table of all 74 supported upstream ASDM tables.
pub(super) const TABLES: &[TableRule] = &[
    // --- 28 Tag-keyed entity tables ---
    simple_tag_table!(
        "ASDM_ALMACORRELATORMODE",
        "AlmaCorrelatorModeId",
        Domain::AlmaCorrelatorMode,
    ),
    TableRule {
        name: "ASDM_ALMARADIOMETER",
        defines: Some(Domain::AlmaRadiometer),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["almaRadiometerId", "modeId"], Domain::AlmaRadiometer),
            fk_tags_opt(&["spectralWindowId"], &[Domain::SpectralWindow]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_ANNOTATION",
        defines: Some(Domain::Annotation),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["annotationId"], Domain::Annotation),
            fk_tags_opt(&["antennaId"], &[Domain::Antenna]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_ANTENNA",
        defines: Some(Domain::Antenna),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["antennaId"], Domain::Antenna),
            fk_tag(&["stationId"], &[Domain::Station]),
            fk_tag_opt(&["assocAntennaId"], &[Domain::Antenna]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    simple_tag_table!("ASDM_BEAM", "beamId", Domain::Beam),
    TableRule {
        name: "ASDM_CALDATA",
        defines: Some(Domain::CalData),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["calDataId"], Domain::CalData),
            fk_tag_opt(&["assocCalDataId"], &[Domain::CalData]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    simple_tag_table!("ASDM_CALREDUCTION", "calReductionId", Domain::CalReduction),
    TableRule {
        name: "ASDM_CONFIGDESCRIPTION",
        defines: Some(Domain::ConfigDescription),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["configDescriptionId"], Domain::ConfigDescription),
            fk_tags(&["antennaId"], &[Domain::Antenna]),
            fk_tags(&["dataDescriptionId"], &[Domain::DataDescription]),
            fk_tags(&["switchCycleId"], &[Domain::SwitchCycle]),
            fk_tag(&["processorId"], &[Domain::Processor]),
            fk_ints(&["feedId"], &[Domain::Feed]),
            fk_tags_opt(&["assocConfigDescriptionId"], &[Domain::ConfigDescription]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    simple_tag_table!(
        "ASDM_CORRELATORMODE",
        "correlatorModeId",
        Domain::CorrelatorMode,
    ),
    TableRule {
        name: "ASDM_DATADESCRIPTION",
        defines: Some(Domain::DataDescription),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["dataDescriptionId"], Domain::DataDescription),
            fk_tag(
                &["polOrHoloId"],
                &[Domain::Polarization, Domain::Holography],
            ),
            fk_tag(&["spectralWindowId"], &[Domain::SpectralWindow]),
            fk_tag_opt(&["pulsarId"], &[Domain::Pulsar]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_DELAYMODELFIXEDPARAMETERS",
        defines: Some(Domain::DelayModelFixedParameters),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(
                &["delayModelFixedParametersId"],
                Domain::DelayModelFixedParameters,
            ),
            fk_tag(&["execBlockId"], &[Domain::ExecBlock]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_DELAYMODELVARIABLEPARAMETERS",
        defines: Some(Domain::DelayModelVariableParameters),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(
                &["delayModelVariableParametersId"],
                Domain::DelayModelVariableParameters,
            ),
            fk_tag(
                &["delayModelFixedParametersId"],
                &[Domain::DelayModelFixedParameters],
            ),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_EXECBLOCK",
        defines: Some(Domain::ExecBlock),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["execBlockId"], Domain::ExecBlock),
            fk_tags(&["antennaId"], &[Domain::Antenna]),
            fk_tag(&["sBSummaryId"], &[Domain::SBSummary]),
            fk_tag_opt(&["scaleId"], &[Domain::Scale]),
        ],
        plain_id_columns: &["projectId"],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_FIELD",
        defines: Some(Domain::Field),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["fieldId"], Domain::Field),
            ColumnSpec {
                names: &["assocFieldId"],
                value: ValueKind::Tag,
                shape: ShapeKind::ScalarOrArray,
                role: ColumnRole::ForeignKey {
                    targets: &[Domain::Field],
                    optional: true,
                },
            },
            ColumnSpec {
                names: &["ephemerisId"],
                value: ValueKind::IntOrTag,
                shape: ShapeKind::Scalar,
                role: ColumnRole::ForeignKey {
                    targets: &[Domain::Ephemeris],
                    optional: true,
                },
            },
            fk_int_opt(&["sourceId"], &[Domain::Source]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_FLAG",
        defines: Some(Domain::Flag),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["flagId"], Domain::Flag),
            fk_tags(&["antennaId"], &[Domain::Antenna]),
            fk_tags_opt(&["pairedAntennaId"], &[Domain::Antenna]),
            fk_tags_opt(&["spectralWindowId"], &[Domain::SpectralWindow]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    simple_tag_table!("ASDM_HOLOGRAPHY", "holographyId", Domain::Holography),
    simple_tag_table!("ASDM_OBSERVATION", "observationId", Domain::Observation),
    simple_tag_table!("ASDM_POLARIZATION", "polarizationId", Domain::Polarization),
    TableRule {
        name: "ASDM_POSTPROCESSING",
        defines: Some(Domain::PostProcessing),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["postProcessingId"], Domain::PostProcessing),
            fk_tags_opt(&["execBlockId"], &[Domain::ExecBlock]),
            fk_tags_opt(&["spectralWindowId"], &[Domain::SpectralWindow]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_PROCESSOR",
        defines: Some(Domain::Processor),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["processorId"], Domain::Processor),
            fk_tag(
                &["modeId"],
                &[
                    Domain::CorrelatorMode,
                    Domain::AlmaRadiometer,
                    Domain::SquareLawDetector,
                ],
            ),
            fk_tag(
                &["almaCorrelatorModeId"],
                &[Domain::AlmaCorrelatorMode, Domain::CorrelatorMode],
            ),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    simple_tag_table!("ASDM_PULSAR", "pulsarId", Domain::Pulsar),
    TableRule {
        name: "ASDM_SBSUMMARY",
        defines: Some(Domain::SBSummary),
        single_row_per_id: true,
        id_columns: &[pk_tag(&["sBSummaryId", "sbId"], Domain::SBSummary)],
        plain_id_columns: &["projectId", "obsUnitSetId"],
        composite_key: &[],
    },
    simple_tag_table!("ASDM_SCALE", "scaleId", Domain::Scale),
    TableRule {
        name: "ASDM_SPECTRALWINDOW",
        defines: Some(Domain::SpectralWindow),
        single_row_per_id: true,
        id_columns: &[
            pk_tag(&["spectralWindowId"], Domain::SpectralWindow),
            fk_tags_opt(&["assocSpectralWindowId"], &[Domain::SpectralWindow]),
            fk_tag_opt(&["imageSpectralWindowId"], &[Domain::SpectralWindow]),
            fk_int_opt(&["dopplerId"], &[Domain::Doppler]),
        ],
        plain_id_columns: &[],
        composite_key: &[],
    },
    simple_tag_table!(
        "ASDM_SQUARELAWDETECTOR",
        "squareLawDetectorId",
        Domain::SquareLawDetector,
    ),
    simple_tag_table!("ASDM_STATE", "stateId", Domain::State),
    simple_tag_table!("ASDM_STATION", "stationId", Domain::Station),
    simple_tag_table!("ASDM_SWITCHCYCLE", "switchCycleId", Domain::SwitchCycle),
    // --- 8 Multi-row Integer/String ID entity tables ---
    TableRule {
        name: "ASDM_DOPPLER",
        defines: Some(Domain::Doppler),
        single_row_per_id: false,
        id_columns: &[
            pk_int(&["dopplerId"], Domain::Doppler),
            fk_int(&["sourceId"], &[Domain::Source]),
        ],
        plain_id_columns: &[],
        composite_key: &["dopplerId", "sourceId"],
    },
    TableRule {
        name: "ASDM_EPHEMERIS",
        defines: Some(Domain::Ephemeris),
        single_row_per_id: false,
        id_columns: &[pk_int_or_tag(&["ephemerisId"], Domain::Ephemeris)],
        plain_id_columns: &[],
        composite_key: &["timeInterval", "ephemerisId"],
    },
    TableRule {
        name: "ASDM_FEED",
        defines: Some(Domain::Feed),
        single_row_per_id: false,
        id_columns: &[
            pk_int(&["feedId"], Domain::Feed),
            fk_tag(&["antennaId"], &[Domain::Antenna]),
            fk_tag(&["spectralWindowId"], &[Domain::SpectralWindow]),
            fk_ints(&["receiverId"], &[Domain::Receiver]),
            fk_tags_opt(&["beamId"], &[Domain::Beam]),
        ],
        plain_id_columns: &[],
        composite_key: &["antennaId", "spectralWindowId", "timeInterval", "feedId"],
    },
    TableRule {
        name: "ASDM_FOCUSMODEL",
        defines: Some(Domain::FocusModel),
        single_row_per_id: false,
        id_columns: &[
            pk_int_or_tag(&["focusModelId"], Domain::FocusModel),
            fk_tag(&["antennaId"], &[Domain::Antenna]),
            fk_int_opt(&["assocFocusModelId"], &[Domain::FocusModel]),
        ],
        plain_id_columns: &[],
        composite_key: &["antennaId", "focusModelId"],
    },
    TableRule {
        name: "ASDM_POINTINGMODEL",
        defines: Some(Domain::PointingModel),
        single_row_per_id: false,
        id_columns: &[
            pk_int(&["pointingModelId"], Domain::PointingModel),
            fk_tag(&["antennaId"], &[Domain::Antenna]),
            fk_int_opt(&["assocPointingModelId"], &[Domain::PointingModel]),
        ],
        plain_id_columns: &[],
        composite_key: &["antennaId", "pointingModelId"],
    },
    TableRule {
        name: "ASDM_RECEIVER",
        defines: Some(Domain::Receiver),
        single_row_per_id: false,
        id_columns: &[
            pk_int(&["receiverId"], Domain::Receiver),
            fk_tag(&["spectralWindowId"], &[Domain::SpectralWindow]),
        ],
        plain_id_columns: &[],
        composite_key: &["receiverId", "spectralWindowId", "timeInterval"],
    },
    TableRule {
        name: "ASDM_SOURCE",
        defines: Some(Domain::Source),
        single_row_per_id: false,
        id_columns: &[
            pk_int(&["sourceId"], Domain::Source),
            fk_tag(&["spectralWindowId"], &[Domain::SpectralWindow]),
            fk_int_opt(&["sourceParameterId"], &[Domain::SourceParameter]),
        ],
        plain_id_columns: &[],
        composite_key: &["sourceId", "timeInterval", "spectralWindowId"],
    },
    TableRule {
        name: "ASDM_SOURCEPARAMETER",
        defines: Some(Domain::SourceParameter),
        single_row_per_id: false,
        id_columns: &[
            pk_int(&["sourceParameterId"], Domain::SourceParameter),
            fk_int(&["sourceId"], &[Domain::Source]),
            fk_ints_opt(&["depSourceParameterId"], &[Domain::SourceParameter]),
        ],
        plain_id_columns: &[],
        composite_key: &["sourceParameterId"],
    },
    // --- 19 CalData + CalReduction calibration leaf tables ---
    cal_table(
        "ASDM_CALAMPLI",
        &[
            "antennaName",
            "atmPhaseCorrection",
            "receiverBand",
            "basebandName",
            "calDataId",
            "calReductionId",
        ],
    ),
    TableRule {
        name: "ASDM_CALANTENNASOLUTIONS",
        defines: None,
        single_row_per_id: false,
        id_columns: &[
            fk_tag(&["calDataId"], &[Domain::CalData]),
            fk_tag(&["calReductionId"], &[Domain::CalReduction]),
            fk_tag(&["spectralWindowId"], &[Domain::SpectralWindow]),
        ],
        plain_id_columns: &[],
        composite_key: &[
            "antennaName",
            "atmPhaseCorrection",
            "receiverBand",
            "basebandName",
            "calDataId",
            "calReductionId",
            "spectralWindowId",
        ],
    },
    cal_table(
        "ASDM_CALAPPPHASE",
        &["basebandName", "scanNumber", "calDataId", "calReductionId"],
    ),
    cal_table(
        "ASDM_CALATMOSPHERE",
        &[
            "antennaName",
            "receiverBand",
            "basebandName",
            "calDataId",
            "calReductionId",
        ],
    ),
    cal_table(
        "ASDM_CALBANDPASS",
        &[
            "basebandName",
            "sideband",
            "atmPhaseCorrection",
            "typeCurve",
            "receiverBand",
            "calDataId",
            "calReductionId",
        ],
    ),
    cal_table(
        "ASDM_CALCURVE",
        &[
            "atmPhaseCorrection",
            "typeCurve",
            "receiverBand",
            "calDataId",
            "calReductionId",
        ],
    ),
    cal_table(
        "ASDM_CALDELAY",
        &[
            "antennaName",
            "atmPhaseCorrection",
            "basebandName",
            "receiverBand",
            "calDataId",
            "calReductionId",
        ],
    ),
    cal_table(
        "ASDM_CALFLUX",
        &["sourceName", "calDataId", "calReductionId"],
    ),
    cal_table(
        "ASDM_CALFOCUS",
        &["antennaName", "receiverBand", "calDataId", "calReductionId"],
    ),
    cal_table(
        "ASDM_CALFOCUSMODEL",
        &[
            "antennaName",
            "receiverBand",
            "polarizationType",
            "calDataId",
            "calReductionId",
        ],
    ),
    cal_table("ASDM_CALGAIN", &["calDataId", "calReductionId"]),
    cal_table(
        "ASDM_CALHOLOGRAPHY",
        &["antennaName", "calDataId", "calReductionId"],
    ),
    cal_table(
        "ASDM_CALPHASE",
        &[
            "basebandName",
            "receiverBand",
            "atmPhaseCorrection",
            "calDataId",
            "calReductionId",
        ],
    ),
    cal_table(
        "ASDM_CALPOINTING",
        &["antennaName", "receiverBand", "calDataId", "calReductionId"],
    ),
    cal_table(
        "ASDM_CALPOINTINGMODEL",
        &["antennaName", "receiverBand", "calDataId", "calReductionId"],
    ),
    cal_table(
        "ASDM_CALPOSITION",
        &[
            "antennaName",
            "atmPhaseCorrection",
            "calDataId",
            "calReductionId",
        ],
    ),
    cal_table(
        "ASDM_CALPRIMARYBEAM",
        &["antennaName", "receiverBand", "calDataId", "calReductionId"],
    ),
    cal_table(
        "ASDM_CALSEEING",
        &["atmPhaseCorrection", "calDataId", "calReductionId"],
    ),
    cal_table(
        "ASDM_CALWVR",
        &["antennaName", "calDataId", "calReductionId"],
    ),
    // --- 19 Observation / Measurement / Event leaf tables ---
    TableRule {
        name: "ASDM_CALDEVICE",
        defines: None,
        single_row_per_id: false,
        id_columns: ANT_SPW_FEED_FKS,
        plain_id_columns: &[],
        composite_key: &["antennaId", "spectralWindowId", "timeInterval", "feedId"],
    },
    TableRule {
        name: "ASDM_DELAYMODEL",
        defines: None,
        single_row_per_id: false,
        id_columns: &[
            fk_tag(&["antennaId"], &[Domain::Antenna]),
            fk_tag(&["spectralWindowId"], &[Domain::SpectralWindow]),
            fk_tag(&["fieldId"], &[Domain::Field]),
        ],
        plain_id_columns: &[],
        composite_key: &["antennaId", "spectralWindowId", "timeInterval"],
    },
    TableRule {
        name: "ASDM_FLAGCMD",
        defines: None,
        single_row_per_id: false,
        id_columns: &[],
        plain_id_columns: &[],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_FOCUS",
        defines: None,
        single_row_per_id: false,
        id_columns: &[
            fk_tag(&["antennaId"], &[Domain::Antenna]),
            fk_int(&["focusModelId"], &[Domain::FocusModel]),
        ],
        plain_id_columns: &[],
        composite_key: &["antennaId", "timeInterval"],
    },
    TableRule {
        name: "ASDM_FREQOFFSET",
        defines: None,
        single_row_per_id: false,
        id_columns: ANT_SPW_FEED_FKS,
        plain_id_columns: &[],
        composite_key: &["antennaId", "spectralWindowId", "timeInterval", "feedId"],
    },
    TableRule {
        name: "ASDM_GAINTRACKING",
        defines: None,
        single_row_per_id: false,
        id_columns: ANT_SPW_FEED_FKS,
        plain_id_columns: &[],
        composite_key: &["antennaId", "spectralWindowId", "timeInterval", "feedId"],
    },
    TableRule {
        name: "ASDM_HISTORY",
        defines: None,
        single_row_per_id: false,
        id_columns: &[fk_tag(
            &["execBlockId", "ExecBlockId"],
            &[Domain::ExecBlock],
        )],
        plain_id_columns: &["objectId"],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_MAIN",
        defines: None,
        single_row_per_id: false,
        id_columns: &[
            fk_tag(
                &["configDescriptionId", "configDesciptionId"],
                &[Domain::ConfigDescription],
            ),
            fk_tag(&["fieldId"], &[Domain::Field]),
            fk_tag(&["execBlockId"], &[Domain::ExecBlock]),
            fk_tags(&["stateId"], &[Domain::State]),
        ],
        plain_id_columns: &["dataOid"],
        composite_key: &["time", "configDescriptionId|configDesciptionId", "fieldId"],
    },
    TableRule {
        name: "ASDM_MODULATION",
        defines: None,
        single_row_per_id: false,
        id_columns: &[
            fk_tag(&["antennaId"], &[Domain::Antenna]),
            fk_int(&["receiverId"], &[Domain::Receiver]),
            fk_tag(&["spectralWindowId"], &[Domain::SpectralWindow]),
        ],
        plain_id_columns: &[],
        composite_key: &[
            "antennaId",
            "receiverId",
            "spectralWindowId",
            "timeInterval",
        ],
    },
    TableRule {
        name: "ASDM_POINTING",
        defines: None,
        single_row_per_id: false,
        id_columns: &[
            fk_tag(&["antennaId"], &[Domain::Antenna]),
            fk_int(&["pointingModelId"], &[Domain::PointingModel]),
        ],
        plain_id_columns: &[],
        composite_key: &["antennaId", "timeInterval"],
    },
    TableRule {
        name: "ASDM_SCAN",
        defines: None,
        single_row_per_id: false,
        id_columns: &[fk_tag(&["execBlockId"], &[Domain::ExecBlock])],
        plain_id_columns: &[],
        composite_key: &["execBlockId", "scanNumber"],
    },
    TableRule {
        name: "ASDM_SEEING",
        defines: None,
        single_row_per_id: false,
        id_columns: &[],
        plain_id_columns: &[],
        composite_key: &[],
    },
    TableRule {
        name: "ASDM_SUBSCAN",
        defines: None,
        single_row_per_id: false,
        id_columns: &[fk_tag(&["execBlockId"], &[Domain::ExecBlock])],
        plain_id_columns: &[],
        composite_key: &["execBlockId", "scanNumber", "subscanNumber"],
    },
    TableRule {
        name: "ASDM_SYSCAL",
        defines: None,
        single_row_per_id: false,
        id_columns: ANT_SPW_FEED_FKS,
        plain_id_columns: &[],
        composite_key: &["antennaId", "spectralWindowId", "timeInterval", "feedId"],
    },
    TableRule {
        name: "ASDM_SYSPOWER",
        defines: None,
        single_row_per_id: false,
        id_columns: ANT_SPW_FEED_FKS,
        plain_id_columns: &[],
        composite_key: &["antennaId", "spectralWindowId", "feedId", "timeInterval"],
    },
    TableRule {
        name: "ASDM_TOTALPOWER",
        defines: None,
        single_row_per_id: false,
        id_columns: &[
            fk_tag(&["configDescriptionId"], &[Domain::ConfigDescription]),
            fk_tag(&["fieldId"], &[Domain::Field]),
            fk_tag(&["execBlockId"], &[Domain::ExecBlock]),
            fk_tags(&["stateId"], &[Domain::State]),
        ],
        plain_id_columns: &[],
        composite_key: &["time", "configDescriptionId", "fieldId"],
    },
    TableRule {
        name: "ASDM_VLAWVR",
        defines: None,
        single_row_per_id: false,
        id_columns: &[fk_tag(&["antennaId"], &[Domain::Antenna])],
        plain_id_columns: &["wvrId"],
        composite_key: &["antennaId", "timeInterval"],
    },
    TableRule {
        name: "ASDM_WVMCAL",
        defines: None,
        single_row_per_id: false,
        id_columns: &[
            fk_tag(&["antennaId"], &[Domain::Antenna]),
            fk_tag(&["spectralWindowId"], &[Domain::SpectralWindow]),
            fk_tags(&["inputAntennaId"], &[Domain::Antenna]),
        ],
        plain_id_columns: &[],
        composite_key: &["antennaId", "spectralWindowId", "timeInterval"],
    },
    TableRule {
        name: "ASDM_WEATHER",
        defines: None,
        single_row_per_id: false,
        id_columns: &[fk_tag(&["stationId"], &[Domain::Station])],
        plain_id_columns: &[],
        composite_key: &["stationId", "timeInterval"],
    },
];

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{ColumnRole, Domain, ParsedTag, SCC_LAYERS, TABLES, parse_tag};

    #[test]
    fn parse_tag_rejects_signed_prefixes_and_accepts_valid_forms() {
        for bad in ["Antenna_+0", "Antenna_+1", "Antenna_-1", "Antenna_"] {
            assert!(
                parse_tag(bad, &[Domain::Antenna], false, false, "test").is_err(),
                "expected {bad:?} to be rejected"
            );
        }
        for bad in ["+0", "+12", "-1", "Ephemeris_+0"] {
            assert!(
                parse_tag(bad, &[Domain::Ephemeris], false, true, "test").is_err(),
                "expected bare/tagged {bad:?} to be rejected"
            );
        }
        assert_eq!(
            parse_tag("  Antenna_42  ", &[Domain::Antenna], false, false, "test").unwrap(),
            Some(ParsedTag {
                domain: Domain::Antenna,
                id: 42,
                bare_numeric: false,
            })
        );
        assert_eq!(
            parse_tag("0", &[Domain::Ephemeris], false, true, "test").unwrap(),
            Some(ParsedTag {
                domain: Domain::Ephemeris,
                id: 0,
                bare_numeric: true,
            })
        );
        assert_eq!(
            parse_tag("", &[Domain::Antenna], true, false, "test").unwrap(),
            None
        );
        assert_eq!(
            parse_tag("null_0", &[Domain::Antenna], true, false, "test").unwrap(),
            None
        );
    }

    #[test]
    fn scc_layers_cover_all_defined_domains_in_topological_order() {
        let mut layer_of = BTreeMap::new();
        for (layer_idx, scc) in SCC_LAYERS.iter().enumerate() {
            for &domain in *scc {
                assert!(
                    layer_of.insert(domain, layer_idx).is_none(),
                    "duplicate domain {domain:?} in SCC_LAYERS"
                );
            }
        }
        assert_eq!(layer_of.len(), 36);
        assert_eq!(TABLES.len(), 74);
        for rule in TABLES {
            let Some(src) = rule.defines else {
                continue;
            };
            let src_layer = layer_of[&src];
            for col in rule.id_columns {
                if let ColumnRole::ForeignKey { targets, .. } = col.role {
                    for &dst in targets {
                        assert!(
                            layer_of[&dst] <= src_layer,
                            "{} ({src:?} L{src_layer}) references {dst:?} in later layer L{}",
                            rule.name,
                            layer_of[&dst]
                        );
                    }
                }
            }
        }
    }
}
