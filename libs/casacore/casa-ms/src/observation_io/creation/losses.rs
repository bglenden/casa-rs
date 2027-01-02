// SPDX-License-Identifier: LGPL-3.0-or-later
//! What a source holds that a conversion cannot carry, found before
//! anything is written.
//!
//! The inventory is of whole tables and columns: an MSv2's `SIGMA`,
//! `FLAG_ROW` flags, `FLAG_CATEGORY` cells, `ARRAY_ID`s other than 0,
//! `FEED` receptors that vary in time (of which the catalogue keeps the
//! last row, as casacore's `MSIter` does), MAIN columns outside the
//! boundary's roles and subtables the catalogue does not carry (system
//! calibration, weather, flag commands, history, Doppler, frequency
//! offsets, and any further subtable a keyword names), and into an MSv4,
//! which holds less of them than the catalogue, its `SOURCE` rows,
//! `PROCESSOR_ID`s other than 0, a `PROCESSOR` of more than one row and
//! `STATE` rows that say more than their intents; an MSv4's sub-datasets
//! and main-dataset variables the writer does not write; and in either the
//! data groups not selected; and, into an MSv4, antennas no partition's
//! baselines name. What an MSv2 destination's subtables write as MSv2's
//! default is found by writing them (`super::msv2_tables::rehearse`).
//! What pointing carries is
//! decided by [`super::pointing_plan`]. Columns of the subtables the
//! catalogue does carry (an antenna's offset, a field's delay direction, a
//! spectral window's resolution) are not inventoried, but an ephemeris
//! table's are (`ephemeris_tables`), since the catalogue carries only the
//! body's directions, distances, velocities and optional disk centres. Fields whose direction is a
//! polynomial in time are refused: the catalogue would hold a constant term
//! as the phase centre.

use std::borrow::Cow;
use std::path::Path;

use casa_core::Value;
use casa_observation::{Catalogue, FieldEphemeris, ObservationError};
use casa_tables::{RequiredScalarColumnDestination, RequiredScalarColumnValuesMut};
use serde::Deserialize;

use super::{Loss, LossKind};
#[cfg(feature = "msv4")]
use crate::observation_io::flag_versions::is_flag_snapshot_group;
use crate::observation_io::update::{request_error, storage};
use crate::schema::SubtableId;

/// The active data groups to convert by default, with `base` first.
/// Omitted snapshots are included in the regular data-group loss inventory.
pub(super) fn default_groups<'a>(
    catalogues: impl IntoIterator<Item = &'a Catalogue>,
) -> Vec<String> {
    let mut groups = vec!["base".to_string()];
    for group in catalogues.into_iter().flat_map(|catalogue| {
        catalogue
            .partitions
            .iter()
            .flat_map(|entry| &entry.data_groups)
    }) {
        #[cfg(feature = "msv4")]
        if is_flag_snapshot_group(&group.name, &group.flags) {
            continue;
        }
        if !groups.contains(&group.name) {
            groups.push(group.name.clone());
        }
    }
    groups
}

/// The data groups to convert into an MSv4: `requested`, each present in
/// every partition, or the source's active groups with `base` first.
#[cfg(feature = "msv4")]
pub fn selected_groups(
    catalogue: &Catalogue,
    requested: Option<&[String]>,
) -> Result<Vec<String>, ObservationError> {
    let groups: Vec<String> = match requested {
        Some(requested) => requested.to_vec(),
        None => default_groups([catalogue]),
    };
    if groups.is_empty() {
        return Err(request_error(
            "a conversion selects at least one data group",
        ));
    }
    if let Some(group) = groups
        .iter()
        .enumerate()
        .find_map(|(index, group)| groups[..index].contains(group).then_some(group))
    {
        return Err(request_error(format!(
            "data group {group} is selected twice"
        )));
    }
    for entry in &catalogue.partitions {
        for name in &groups {
            let (_, group) = entry.data_group(name).ok_or_else(|| {
                request_error(format!(
                    "partition {} has no data group {name}",
                    entry.spectral_window
                ))
            })?;
            if is_flag_snapshot_group(name, &group.flags) {
                return Err(request_error(format!(
                    "flag snapshot {name} cannot be written as a visibility data group"
                )));
            }
        }
    }
    Ok(groups)
}

/// The store a conversion creates, which decides what it must refuse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Store {
    /// An MSv2, which writes every catalogue field.
    Msv2,
    /// An MSv4, which writes the fields its datasets name.
    Msv4,
}

fn catalogue_losses(
    catalogue: &Catalogue,
    groups: &[String],
    destination: Store,
    losses: &mut Vec<Loss>,
) {
    if destination == Store::Msv4
        && catalogue
            .sources
            .iter()
            .flat_map(|source| &source.records)
            .any(|record| record.model.is_some())
    {
        losses.push(Loss::Column("SOURCE SOURCE_MODEL".into()));
    }
    for entry in &catalogue.partitions {
        for group in &entry.data_groups {
            let loss = Loss::DataGroup(group.name.clone());
            if !groups.contains(&group.name) && !losses.contains(&loss) {
                losses.push(loss);
            }
        }
    }
}

/// Everything `source` holds that converting `groups` into `destination`
/// would not carry.
pub fn inventory(
    source: &Path,
    catalogue: &Catalogue,
    groups: &[String],
    destination: Store,
) -> Result<Vec<Loss>, ObservationError> {
    let mut losses = Vec::new();
    catalogue_losses(catalogue, groups, destination, &mut losses);
    if crate::observation_io::is_msv4_store(source) {
        msv4(source, &mut losses)?;
        // An MSv4 holds no sigma: an MSv2 destination states one.
        if destination == Store::Msv2 {
            losses.push(Loss::SigmaDerived);
        } else if catalogue
            .sources
            .iter()
            .any(|source| !source.records.is_empty())
        {
            // The MSv4 writer keeps source names, but omits source
            // directions and lines, just as for an MSv2 SOURCE table.
            losses.push(Loss::Table(SubtableId::Source.name().to_string()));
        }
    } else {
        let ms = crate::MeasurementSet::open_retained_read(source).map_err(storage)?;
        msv2_on(source, &ms, catalogue, destination, None, &mut losses)?;
    }
    losses.sort();
    losses.dedup();
    Ok(losses)
}

/// Inventory losses for an already-open [`crate::observation_io::Msv2Observation`],
/// reusing its table handle and opening-index `ARRAY_ID` summary.
///
/// # Errors
///
/// Any storage or unsupported-field error encountered while inspecting the MS.
pub fn inventory_msv2(
    source: &Path,
    observation: &crate::observation_io::Msv2Observation,
    groups: &[String],
    destination: Store,
) -> Result<Vec<Loss>, ObservationError> {
    let catalogue = observation.catalogue();
    let mut losses = Vec::new();
    catalogue_losses(catalogue, groups, destination, &mut losses);
    let positive_array_id = positive_array_id(observation);
    msv2_on(
        source,
        observation.measurement_set(),
        catalogue,
        destination,
        positive_array_id,
        &mut losses,
    )?;
    losses.sort();
    losses.dedup();
    Ok(losses)
}

fn positive_array_id(observation: &crate::observation_io::Msv2Observation) -> Option<bool> {
    let ids = observation.catalogue().partition_ids();
    if ids.is_empty() {
        return (observation.measurement_set().main_table().row_count() == 0).then_some(false);
    }
    if ids
        .iter()
        .any(|&id| observation.array_id(id).is_some_and(|array| array > 0))
    {
        Some(true)
    } else if ids.iter().all(|&id| observation.array_id(id).is_some()) {
        Some(false)
    } else {
        None
    }
}

/// Transient scan buffer bound for [`inventory_msv2`] when targeting an MSv2.
pub(super) fn msv2_scan_bytes(observation: &crate::observation_io::Msv2Observation) -> usize {
    msv2_scan_bytes_for(observation, Store::Msv2)
}

/// Transient scan buffer bound for [`inventory_msv2`] targeting `destination`.
#[must_use]
pub fn msv2_scan_bytes_for(
    observation: &crate::observation_io::Msv2Observation,
    destination: Store,
) -> usize {
    let rows = observation
        .measurement_set()
        .main_table()
        .row_count()
        .min(ROW_CHUNK);
    let key_bytes = match (destination, positive_array_id(observation).is_none()) {
        (Store::Msv2, true) => rows.saturating_mul(size_of::<usize>() + size_of::<i32>()),
        (Store::Msv2, false) => 0,
        (Store::Msv4, true) => {
            rows.saturating_mul(size_of::<usize>() + size_of::<bool>() + 2 * size_of::<i32>())
        }
        (Store::Msv4, false) => {
            rows.saturating_mul(size_of::<usize>() + size_of::<bool>() + size_of::<i32>())
        }
    };
    let has_categories = observation
        .measurement_set()
        .main_table()
        .schema()
        .is_some_and(|schema| schema.contains_column("FLAG_CATEGORY"));
    let categories = if has_categories {
        category_scan_bytes(observation.catalogue())
    } else {
        0
    };
    key_bytes.max(categories)
}

/// Transient metadata-read bound for [`inventory`] on an MSv4 processing set
/// (at most one child `zarr.json` document held in memory at a time).
#[must_use]
pub fn msv4_scan_bytes(source: &Path) -> usize {
    let mut max_doc = 0usize;
    if let Ok(datasets) = std::fs::read_dir(source) {
        for dataset in datasets.flatten() {
            let dataset = dataset.path();
            if !dataset.join("zarr.json").is_file() {
                continue;
            }
            if let Ok(children) = std::fs::read_dir(&dataset) {
                for child in children.flatten() {
                    let meta = child.path().join("zarr.json");
                    if let Ok(info) = std::fs::metadata(meta) {
                        max_doc = max_doc.max(usize::try_from(info.len()).unwrap_or(usize::MAX));
                    }
                }
            }
        }
    }
    max_doc.saturating_mul(2).saturating_add(4 << 10)
}

fn category_scan_bytes(catalogue: &Catalogue) -> usize {
    let cell = catalogue
        .partitions
        .iter()
        .map(|entry| {
            entry
                .frequencies_hz
                .len()
                .saturating_mul(entry.correlations.len())
        })
        .max()
        .unwrap_or(0);
    let cells = CATEGORY_CHUNK.saturating_mul(
        cell.saturating_mul(3)
            .saturating_add(size_of::<Option<casa_core::ArrayValue>>()),
    );
    let shapes = CATEGORY_SHAPE_CHUNK.saturating_mul(
        size_of::<usize>()
            .saturating_add(size_of::<Option<Vec<usize>>>())
            .saturating_add(3 * size_of::<usize>()),
    );
    cells.max(shapes)
}

/// The antennas of `catalogue` that no partition's baselines name, as a
/// loss when there are any: an MSv4 dataset holds only its baselines'
/// antennas.
#[cfg(feature = "msv4")]
pub fn unused_antennas(catalogue: &Catalogue) -> Option<Loss> {
    let mut named = vec![false; catalogue.antennas.len()];
    for baseline in catalogue
        .partitions
        .iter()
        .flat_map(|entry| &entry.baselines)
    {
        for antenna in [baseline.antenna1, baseline.antenna2] {
            if let Some(named) = named.get_mut(antenna.0 as usize) {
                *named = true;
            }
        }
    }
    let unused = named.iter().filter(|named| !**named).count();
    (unused > 0).then_some(Loss::UnusedAntennas(unused))
}

/// That the last samples of `ephemeris` are extrapolated rather than the
/// source's ([`FieldEphemeris::extrapolated`]), as a loss when they are: the
/// destination holds them as samples like any other.
pub(super) fn extrapolated(ephemeris: &FieldEphemeris) -> Option<Loss> {
    let count = ephemeris.extrapolated();
    (count > 0).then(|| {
        Loss::Column(format!(
            "the ephemeris of {}: that its last {} extrapolated, not the source's (continuing \
             the line through the two before to reach the last time's TDB)",
            ephemeris.name(),
            if count == 1 {
                "sample is".to_string()
            } else {
                format!("{count} samples are")
            }
        ))
    })
}

/// Refuse the first of `losses` whose kind is not in `accept`.
pub fn refuse_unaccepted(losses: &[Loss], accept: &[LossKind]) -> Result<(), ObservationError> {
    let refused: Vec<&Loss> = losses
        .iter()
        .filter(|loss| !accept.contains(&loss.kind()))
        .collect();
    if refused.is_empty() {
        return Ok(());
    }
    let mut kinds: Vec<LossKind> = refused.iter().map(|loss| loss.kind()).collect();
    kinds.sort_unstable();
    kinds.dedup();
    let described: Vec<String> = refused.iter().map(ToString::to_string).collect();
    let named: Vec<&str> = kinds.iter().map(|kind| kind.name()).collect();
    Err(request_error(format!(
        "the conversion would lose information: {}; accept {} to convert anyway",
        described.join("; "),
        named.join(", ")
    )))
}

/// MAIN columns the conversion carries: the keys the partitions and grid
/// are made of, the time auxiliaries and the data groups' roles.
/// `ARRAY_ID` and `PROCESSOR_ID` are carried only as 0, and reported
/// otherwise ([`main_keys`]).
const CARRIED_COLUMNS: &[&str] = &[
    "ANTENNA1",
    "ANTENNA2",
    "ARRAY_ID",
    "DATA_DESC_ID",
    "EXPOSURE",
    "FEED1",
    "FEED2",
    "FIELD_ID",
    "FLAG",
    "FLAG_ROW",
    "INTERVAL",
    "OBSERVATION_ID",
    "PROCESSOR_ID",
    "SCAN_NUMBER",
    "STATE_ID",
    "TIME",
    "TIME_CENTROID",
    "UVW",
    "WEIGHT",
    "DATA",
    "CORRECTED_DATA",
    "MODEL_DATA",
    "WEIGHT_SPECTRUM",
];

/// Subtables whose content the catalogue does not carry.
const UNCARRIED_SUBTABLES: &[SubtableId] = &[
    SubtableId::SysCal,
    SubtableId::Weather,
    SubtableId::FlagCmd,
    SubtableId::History,
    SubtableId::Doppler,
    SubtableId::FreqOffset,
];

/// Rows of `FLAG_ROW` read at a time.
const ROW_CHUNK: usize = 1 << 18;

fn msv2_on(
    source: &Path,
    ms: &crate::MeasurementSet,
    catalogue: &Catalogue,
    destination: Store,
    positive_array_id: Option<bool>,
    losses: &mut Vec<Loss>,
) -> Result<(), ObservationError> {
    refuse_polynomial_fields(ms, catalogue, destination)?;
    ephemeris_tables(source, ms, catalogue, destination, losses)?;
    let main = ms.main_table();
    let columns: Vec<String> = main
        .schema()
        .map(|schema| {
            schema
                .columns()
                .iter()
                .map(|column| column.name().to_string())
                .collect()
        })
        .unwrap_or_default();
    if columns.iter().any(|name| name == "FLOAT_DATA") && !columns.iter().any(|name| name == "DATA")
    {
        return Err(ObservationError::Unsupported {
            what: "converting single-dish data (FLOAT_DATA without DATA)",
        });
    }
    for column in &columns {
        match column.as_str() {
            "SIGMA" | "SIGMA_SPECTRUM" if destination == Store::Msv2 => {}
            "SIGMA" | "SIGMA_SPECTRUM" => losses.push(Loss::Sigma),
            "FLAG_CATEGORY" => {
                if flag_categories_held(main)? {
                    losses.push(Loss::FlagCategories);
                }
            }
            name if !CARRIED_COLUMNS.contains(&name) => losses.push(Loss::Column(name.to_string())),
            _ => {}
        }
    }
    if destination == Store::Msv2 && !columns.iter().any(|name| name == "SIGMA") {
        losses.push(Loss::SigmaDerived);
    }
    if destination == Store::Msv4 && columns.iter().any(|name| name == "WEIGHT_SPECTRUM") {
        losses.push(Loss::Column(
            "WEIGHT (the row summary beside WEIGHT_SPECTRUM)".to_string(),
        ));
    }
    main_keys(main, destination, positive_array_id, losses)?;
    let reads = crate::observation_io::msv2::catalogue::feed_reads(&catalogue.partitions);
    if crate::observation_io::msv2::catalogue::read_feeds(ms)?
        .varying(&reads)
        .is_some()
    {
        losses.push(Loss::Column(
            "FEED receptors' time dependence (the last row of each antenna, feed and window \
             is kept)"
                .to_string(),
        ));
    }
    subtables(ms, destination, losses)?;
    if destination == Store::Msv2 {
        super::preservation::inventory(ms, losses)?;
    }
    Ok(())
}

/// The fields `destination` writes: every `FIELD` row into an MSv2, and
/// into an MSv4 those `catalogue`'s partitions name (an MSv2 catalogue's
/// fields are its `FIELD` rows).
fn written_fields(catalogue: &Catalogue, destination: Store, rows: usize) -> Vec<bool> {
    let mut named = vec![destination == Store::Msv2; rows];
    for field in catalogue.partitions.iter().flat_map(|entry| &entry.fields) {
        if let Some(named) = named.get_mut(field.0 as usize) {
            *named = true;
        }
    }
    named
}

/// Refuse fields whose directions are polynomials in time (`NUM_POLY` above
/// 0) among those `destination` writes, as XRADIO's converter refuses the
/// fields it converts: the catalogue holds one constant direction.
fn refuse_polynomial_fields(
    ms: &crate::MeasurementSet,
    catalogue: &Catalogue,
    destination: Store,
) -> Result<(), ObservationError> {
    let fields = ms.field().map_err(storage)?;
    let named = written_fields(catalogue, destination, fields.row_count());
    for row in (0..fields.row_count()).filter(|row| named[*row]) {
        let num_poly = fields.num_poly(row).map_err(storage)?;
        if num_poly < 0 {
            return Err(request_error(format!(
                "FIELD row {row} has negative NUM_POLY ({num_poly})"
            )));
        }
        if num_poly > 0 {
            return Err(ObservationError::Unsupported {
                what: "converting fields whose direction is a polynomial in time (FIELD NUM_POLY)",
            });
        }
    }
    Ok(())
}

/// What the ephemeris tables of the fields `destination` writes hold that
/// the catalogue does not carry: columns other than `MJD`, `RA`, `DEC`,
/// `Rho`, `RadVel` and a complete `DiskLong`/`DiskLat` pair, and keywords other than those an MSv2 destination
/// writes. Into an MSv4, also the tables' `NAME` (an MSv4 ephemeris is
/// named by its source) and the fields' `TIME`, at which an image without a
/// phase centre is centred on the body (#987).
fn ephemeris_tables(
    source: &Path,
    ms: &crate::MeasurementSet,
    catalogue: &Catalogue,
    destination: Store,
    losses: &mut Vec<Loss>,
) -> Result<(), ObservationError> {
    let ids = crate::ephemeris::field_ephemeris_ids(ms).map_err(storage)?;
    let named = written_fields(catalogue, destination, ids.len());
    let mut followed: Vec<i32> = ids
        .iter()
        .zip(&named)
        .filter_map(|(id, named)| id.filter(|_| *named))
        .collect();
    followed.sort_unstable();
    followed.dedup();
    if !followed.is_empty() && destination == Store::Msv4 {
        losses.push(Loss::Column(
            "FIELD TIME of fields that follow an ephemeris (when an image without a phase \
             centre is centred on the body)"
                .to_string(),
        ));
    }
    for id in followed {
        let path = crate::ephemeris::find_field_ephemeris(source, id).map_err(storage)?;
        let table =
            casa_tables::Table::open(casa_tables::TableOptions::new(&path)).map_err(storage)?;
        let name = path
            .strip_prefix(source)
            .unwrap_or(&path)
            .display()
            .to_string();
        let has_disk = crate::ephemeris::has_disk_columns(&table);
        let columns: Vec<String> = table
            .schema()
            .map(|schema| {
                schema
                    .columns()
                    .iter()
                    .map(|column| column.name().to_string())
                    .filter(|column| {
                        !["MJD", "RA", "DEC", "Rho", "RadVel"].contains(&column.as_str())
                            && !(has_disk && matches!(column.as_str(), "DiskLong" | "DiskLat"))
                    })
                    .collect()
            })
            .unwrap_or_default();
        if !columns.is_empty() {
            losses.push(Loss::Column(format!("{name} {}", columns.join(", "))));
        }
        let mut keywords: Vec<String> = table
            .keywords()
            .fields()
            .iter()
            .map(|field| field.name.clone())
            .filter(|keyword| {
                !super::msv2_ephemeris::KEYWORDS.contains(&keyword.as_str())
                    || (destination == Store::Msv4 && keyword == "NAME")
            })
            .collect();
        keywords.sort();
        if !keywords.is_empty() {
            losses.push(Loss::Column(format!(
                "{name} keywords {}",
                keywords.join(", ")
            )));
        }
    }
    Ok(())
}

/// MAIN's keys the destination does not hold: a set `FLAG_ROW`, an
/// `ARRAY_ID` above the 0 an MSv2 destination writes, and into an MSv4,
/// which has neither, a `PROCESSOR_ID` above 0 (an MSv2 destination writes
/// each partition's), read in row chunks. A negative id names nothing:
/// casacore's UVFITS filler writes `PROCESSOR_ID` -1 in every row.
fn main_keys(
    main: &casa_tables::Table,
    destination: Store,
    positive_array_id: Option<bool>,
    losses: &mut Vec<Loss>,
) -> Result<(), ObservationError> {
    let rows = main.row_count();
    let mut array = positive_array_id.unwrap_or(false);
    if destination == Store::Msv2 {
        if positive_array_id.is_none() {
            let mut arrays = Vec::new();
            let mut chunk = Vec::new();
            for start in (0..rows).step_by(ROW_CHUNK) {
                chunk.clear();
                chunk.extend(start..rows.min(start.saturating_add(ROW_CHUNK)));
                arrays.clear();
                let mut destinations = [RequiredScalarColumnDestination::new(
                    "ARRAY_ID",
                    RequiredScalarColumnValuesMut::Int32(&mut arrays),
                )];
                main.required_scalar_columns_for_rows_into(&chunk, &mut destinations)
                    .map_err(storage)?;
                if arrays.iter().any(|id| *id > 0) {
                    array = true;
                    break;
                }
            }
        }
        if array {
            losses.push(Loss::Column("ARRAY_ID".to_string()));
        }
        return Ok(());
    }
    let (mut flags, mut arrays, mut processors) = (Vec::new(), Vec::new(), Vec::new());
    let (mut flagged, mut processor) = (false, false);
    for start in (0..rows).step_by(ROW_CHUNK) {
        let chunk: Vec<usize> = (start..rows.min(start.saturating_add(ROW_CHUNK))).collect();
        flags.clear();
        processors.clear();
        if positive_array_id.is_none() {
            arrays.clear();
            let mut destinations = [
                RequiredScalarColumnDestination::new(
                    "FLAG_ROW",
                    RequiredScalarColumnValuesMut::Bool(&mut flags),
                ),
                RequiredScalarColumnDestination::new(
                    "ARRAY_ID",
                    RequiredScalarColumnValuesMut::Int32(&mut arrays),
                ),
                RequiredScalarColumnDestination::new(
                    "PROCESSOR_ID",
                    RequiredScalarColumnValuesMut::Int32(&mut processors),
                ),
            ];
            main.required_scalar_columns_for_rows_into(&chunk, &mut destinations)
                .map_err(storage)?;
            array |= arrays.iter().any(|id| *id > 0);
        } else {
            let mut destinations = [
                RequiredScalarColumnDestination::new(
                    "FLAG_ROW",
                    RequiredScalarColumnValuesMut::Bool(&mut flags),
                ),
                RequiredScalarColumnDestination::new(
                    "PROCESSOR_ID",
                    RequiredScalarColumnValuesMut::Int32(&mut processors),
                ),
            ];
            main.required_scalar_columns_for_rows_into(&chunk, &mut destinations)
                .map_err(storage)?;
        }
        flagged |= flags.iter().any(|flag| *flag);
        processor |= processors.iter().any(|id| *id > 0);
        if flagged && (positive_array_id.is_some() || array) && processor {
            break;
        }
    }
    if flagged {
        losses.push(Loss::RowFlags);
    }
    if array {
        losses.push(Loss::Column("ARRAY_ID".to_string()));
    }
    if processor {
        losses.push(Loss::Column("PROCESSOR_ID".to_string()));
    }
    Ok(())
}

/// Subtables, and subtable content, the destination does not hold: the
/// uncarried subtables with rows, any further table a keyword names, and
/// into an MSv4 (an MSv2 destination writes them from the catalogue)
/// `SOURCE` rows, a `PROCESSOR` of more than one row or of another type
/// than a correlator, and `STATE` rows that say more than their `OBS_MODE`.
/// Name the subtable information an MSv4 writer will leave out of a
/// producer's in-memory metadata. No MAIN payload is required.
#[cfg(feature = "msv4")]
pub fn msv4_subtable_losses(
    metadata: &crate::MeasurementSet,
) -> Result<Vec<Loss>, ObservationError> {
    let mut losses = Vec::new();
    subtables(metadata, Store::Msv4, &mut losses)?;
    Ok(losses)
}

fn subtables(
    ms: &crate::MeasurementSet,
    destination: Store,
    losses: &mut Vec<Loss>,
) -> Result<(), ObservationError> {
    for id in UNCARRIED_SUBTABLES {
        if ms.subtable(*id).is_some_and(|table| table.row_count() > 0) {
            losses.push(Loss::Table(id.name().to_string()));
        }
    }
    let main = ms.main_table();
    let standard: Vec<&str> = SubtableId::ALL_REQUIRED
        .iter()
        .chain(UNCARRIED_SUBTABLES)
        .chain(&[SubtableId::Pointing, SubtableId::Source])
        .map(SubtableId::name)
        .collect();
    for field in main.keywords().fields() {
        if matches!(field.value, Value::TableRef(_)) && !standard.contains(&field.name.as_str()) {
            losses.push(Loss::Table(field.name.clone()));
        }
    }
    if destination == Store::Msv2 {
        return Ok(());
    }
    if ms
        .subtable(SubtableId::Source)
        .is_some_and(|table| table.row_count() > 0)
    {
        losses.push(Loss::Table(SubtableId::Source.name().to_string()));
    }
    let processors = ms.processor().map_err(storage)?;
    let correlator = |row| {
        processors
            .string(row, "TYPE")
            .map(|kind| kind == "CORRELATOR")
            .map_err(storage)
    };
    if processors.row_count() > 1 || (processors.row_count() == 1 && !correlator(0)?) {
        losses.push(Loss::Table("PROCESSOR".to_string()));
    }
    let state = ms.state().map_err(storage)?;
    for row in 0..state.row_count() {
        let plain = state.i32(row, "SUB_SCAN").map_err(storage)? == 0
            && state.f64(row, "CAL").map_err(storage)? == 0.0
            && state.f64(row, "LOAD").map_err(storage)? == 0.0
            && state.bool(row, "SIG").map_err(storage)?
            && !state.bool(row, "REF").map_err(storage)?;
        if !plain {
            losses.push(Loss::Column(
                "STATE SUB_SCAN, CAL, LOAD, SIG and REF".to_string(),
            ));
            break;
        }
    }
    Ok(())
}

/// Rows of `FLAG_CATEGORY` read at once: an undefined or empty cell costs
/// nothing to read, and a held one ends the search, so this bounds the
/// cells read with the first held one (256 cells of three categories of
/// 32,768 channels and 4 correlations are about 100 MB).
const CATEGORY_CHUNK: usize = 256;

/// Rows of `FLAG_CATEGORY` whose metadata shapes are probed at once.
const CATEGORY_SHAPE_CHUNK: usize = 4096;

/// Whether MAIN's `FLAG_CATEGORY` holds categories: a defined cell with
/// elements in any row. The first and last rows are read first, since
/// writers usually fill the column whole or leave it undefined throughout.
fn flag_categories_held(main: &casa_tables::Table) -> Result<bool, ObservationError> {
    let rows = main.row_count();
    if rows == 0 {
        return Ok(false);
    }
    let edges: &[usize] = if rows == 1 { &[0] } else { &[0, rows - 1] };
    let column = main.column_accessor("FLAG_CATEGORY").map_err(storage)?;
    if let Ok(edge_shapes) = column.array_shapes_uncached(edges) {
        if edge_shapes
            .iter()
            .flatten()
            .any(|shape| !shape.is_empty() && !shape.contains(&0))
        {
            return Ok(true);
        }
        let mut chunk = Vec::with_capacity(CATEGORY_SHAPE_CHUNK.min(rows));
        let mut shape_fallback = None;
        for start in (1..rows.saturating_sub(1)).step_by(CATEGORY_SHAPE_CHUNK) {
            chunk.clear();
            chunk.extend(start..(rows - 1).min(start.saturating_add(CATEGORY_SHAPE_CHUNK)));
            match column.array_shapes_uncached(&chunk) {
                Ok(shapes) => {
                    if shapes
                        .iter()
                        .flatten()
                        .any(|shape| !shape.is_empty() && !shape.contains(&0))
                    {
                        return Ok(true);
                    }
                }
                Err(_) => {
                    shape_fallback = Some(start);
                    break;
                }
            }
        }
        let Some(fallback_start) = shape_fallback else {
            return Ok(false);
        };
        let held = |chunk: &[usize]| {
            column
                .array_cells_owned_uncached(chunk)
                .map(|cells| cells.iter().flatten().any(|cell| !cell.is_empty()))
                .map_err(storage)
        };
        for start in (fallback_start..rows.saturating_sub(1)).step_by(CATEGORY_CHUNK) {
            let chunk: Vec<usize> =
                (start..(rows - 1).min(start.saturating_add(CATEGORY_CHUNK))).collect();
            if held(&chunk)? {
                return Ok(true);
            }
        }
        return Ok(false);
    }
    // Uncached: the inventory then reads FLAG_ROW from the lazy table.
    let held = |chunk: &[usize]| {
        column
            .array_cells_owned_uncached(chunk)
            .map(|cells| cells.iter().flatten().any(|cell| !cell.is_empty()))
            .map_err(storage)
    };
    if held(edges)? {
        return Ok(true);
    }
    for start in (1..rows.saturating_sub(1)).step_by(CATEGORY_CHUNK) {
        let chunk: Vec<usize> =
            (start..(rows - 1).min(start.saturating_add(CATEGORY_CHUNK))).collect();
        if held(&chunk)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The main dataset's variables the writer writes, coordinates included.
const CARRIED_VARIABLES: &[&str] = &[
    "time",
    "baseline_id",
    "baseline_antenna1_name",
    "baseline_antenna2_name",
    "frequency",
    "polarization",
    "uvw_label",
    "field_name",
    "scan_name",
    "FLAG",
    "WEIGHT",
    "UVW",
    "TIME_CENTROID",
    "EFFECTIVE_INTEGRATION_TIME",
];

#[derive(Deserialize)]
struct ZarrChildHeader<'a> {
    #[serde(borrow)]
    node_type: Option<Cow<'a, str>>,
    #[serde(borrow)]
    attributes: Option<ZarrChildAttributes<'a>>,
}

#[derive(Deserialize)]
struct ZarrChildAttributes<'a> {
    #[serde(borrow, rename = "type")]
    kind: Option<Cow<'a, str>>,
}

fn msv4(source: &Path, losses: &mut Vec<Loss>) -> Result<(), ObservationError> {
    let datasets = std::fs::read_dir(source).map_err(storage)?;
    for dataset in datasets {
        let dataset = dataset.map_err(storage)?.path();
        if !dataset.join("zarr.json").is_file() {
            continue;
        }
        for child in std::fs::read_dir(&dataset).map_err(storage)? {
            let child = child.map_err(storage)?.path();
            let Some(name) = child
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
            else {
                continue;
            };
            let meta_path = child.join("zarr.json");
            if !meta_path.is_file() {
                continue;
            }
            let bytes = std::fs::read(&meta_path).map_err(storage)?;
            let header: ZarrChildHeader<'_> = serde_json::from_slice(&bytes).map_err(|error| {
                request_error(format!(
                    "invalid Zarr metadata at {}: {error}",
                    meta_path.display()
                ))
            })?;
            match header.node_type.as_deref() {
                Some("group") => {
                    if name == "pointing_xds" {
                        pointing_variables(&child, losses)?;
                    } else if name.starts_with("field_and_source_") {
                        let moving = header
                            .attributes
                            .as_ref()
                            .and_then(|attrs| attrs.kind.as_deref())
                            == Some("field_and_source_ephemeris");
                        ephemeris_variables(&child, moving, losses)?;
                    } else if name != "antenna_xds" {
                        losses.push(Loss::Table(name));
                    }
                }
                Some("array") => {
                    if !CARRIED_VARIABLES.contains(&name.as_str())
                        && !name.starts_with("VISIBILITY")
                    {
                        losses.push(Loss::Column(name));
                    }
                }
                other => {
                    return Err(request_error(format!(
                        "unsupported Zarr node_type {other:?} at {}",
                        meta_path.display()
                    )));
                }
            }
        }
    }
    Ok(())
}

/// The optional variables of XRADIO's `field_and_source_ephemeris`
/// (from the table's `NP_ang`, `NP_dist`, `Sl_lon`,
/// `Sl_lat`, `r`, `rdot` and `phang`), which the catalogue does not carry.
const EPHEMERIS_EXTRAS: [&str; 6] = [
    "NORTH_POLE_POSITION_ANGLE",
    "NORTH_POLE_ANGULAR_DISTANCE",
    "SUB_SOLAR_DIRECTION",
    "SUB_SOLAR_DISTANCE",
    "HELIOCENTRIC_RADIAL_VELOCITY",
    "OBSERVER_PHASE_ANGLE",
];

/// A field dataset's ephemeris variables a conversion does not carry
/// ([`EPHEMERIS_EXTRAS`]), as one column loss; and an ephemeris in XRADIO's
/// interpolated layout (no `time_ephemeris`), whose samples start at the
/// dataset's first time, so that an MSv2 written from them cannot be
/// evaluated there (`MeasComet::fillMeas` puts a time on a table's first
/// row at row −1 for some roundings). Their end, the last time, the
/// reader extends ([`extrapolated`]).
fn ephemeris_variables(
    path: &Path,
    moving: bool,
    losses: &mut Vec<Loss>,
) -> Result<(), ObservationError> {
    let name = |path: &Path| {
        path.file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default()
    };
    let label = format!(
        "{}/{}",
        path.parent().map(name).unwrap_or_default(),
        name(path)
    );
    if moving && !path.join("time_ephemeris").join("zarr.json").is_file() {
        losses.push(Loss::Column(format!(
            "{label} ephemeris samples (interpolated by XRADIO onto the visibility times; the \
             table's own samples are not in the store, nor any before the first time, so \
             casacore's MeasComet cannot evaluate the first time)"
        )));
    }
    let mut lost = Vec::new();
    for child in std::fs::read_dir(path).map_err(storage)? {
        let child = child
            .map_err(storage)?
            .file_name()
            .to_string_lossy()
            .into_owned();
        if EPHEMERIS_EXTRAS.contains(&child.as_str()) {
            lost.push(child);
        }
    }
    if !lost.is_empty() {
        lost.sort();
        losses.push(Loss::Column(format!("{label} {}", lost.join(", "))));
    }
    Ok(())
}

/// A `pointing_xds`'s variables a conversion does not carry, as table
/// losses: it carries `POINTING_BEAM` and its coordinates.
fn pointing_variables(path: &Path, losses: &mut Vec<Loss>) -> Result<(), ObservationError> {
    const CARRIED: [&str; 6] = [
        "POINTING_BEAM",
        "time_pointing",
        "time",
        "antenna_name",
        "local_sky_dir_label",
        "n_polynomial",
    ];
    for child in std::fs::read_dir(path).map_err(storage)? {
        let name = child
            .map_err(storage)?
            .file_name()
            .to_string_lossy()
            .into_owned();
        if name != "zarr.json" && !CARRIED.contains(&name.as_str()) {
            losses.push(Loss::Table(format!("pointing_xds {name}")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_loss_kind_parses_back_from_its_name() {
        for kind in LossKind::ALL {
            assert_eq!(kind.name().parse::<LossKind>(), Ok(kind));
            assert_eq!(kind.to_string(), kind.name());
            assert_eq!(
                kind.name().to_ascii_uppercase().parse::<LossKind>(),
                Ok(kind)
            );
        }
        let error = "row-flags".parse::<LossKind>().unwrap_err();
        assert!(error.contains("rowflags"), "{error}");
    }

    #[test]
    fn a_refusal_names_every_unaccepted_loss_and_the_kinds_to_accept() {
        let losses = [
            Loss::Sigma,
            Loss::Table("HISTORY".to_string()),
            Loss::Table("WEATHER".to_string()),
            Loss::RowFlags,
        ];
        assert!(refuse_unaccepted(&losses, &LossKind::ALL).is_ok());
        let error = refuse_unaccepted(&losses, &[LossKind::Sigma])
            .unwrap_err()
            .to_string();
        assert!(!error.contains("SIGMA"), "{error}");
        for described in ["HISTORY", "WEATHER", "FLAG_ROW"] {
            assert!(error.contains(described), "{error}");
        }
        assert!(
            error.contains("accept rowflags, tables to convert anyway"),
            "{error}"
        );
    }

    #[test]
    fn msv4_inventory_parses_zarr_json_headers_and_rejects_malformed_metadata() {
        let root = tempfile::tempdir().expect("tempdir");
        let ps = root.path().join("sample.ps.zarr");
        let ds = ps.join("sample_0");
        std::fs::create_dir_all(&ds).expect("mkdir ds");
        std::fs::write(ps.join("zarr.json"), r#"{"node_type":"group"}"#).expect("root");
        std::fs::write(ds.join("zarr.json"), r#"{"node_type":"group"}"#).expect("ds");

        // Pretty-printed group with whitespace around ':' must still classify as a group.
        let weather = ds.join("weather_xds");
        std::fs::create_dir(&weather).expect("mkdir weather");
        std::fs::write(
            weather.join("zarr.json"),
            "{\n  \"node_type\" :\n    \"group\"\n}\n",
        )
        .expect("weather meta");

        // Interpolated ephemeris group without time_ephemeris must report ephemeris sample loss.
        let ephem = ds.join("field_and_source_base_xds");
        std::fs::create_dir(&ephem).expect("mkdir ephem");
        std::fs::write(
            ephem.join("zarr.json"),
            "{\n  \"node_type\" : \"group\",\n  \"attributes\": {\"type\": \"field_and_source_ephemeris\"}\n}",
        )
        .expect("ephem meta");

        // Array whose attribute text mentions `"node_type":"group"` must remain a Column loss.
        let extra = ds.join("EXTRA_VAR");
        std::fs::create_dir(&extra).expect("mkdir extra");
        std::fs::write(
            extra.join("zarr.json"),
            r#"{"node_type":"array","attributes":{"note":"\"node_type\":\"group\""}}"#,
        )
        .expect("extra meta");

        let mut found = Vec::new();
        msv4(&ps, &mut found).expect("msv4 inventory");
        assert!(
            found.contains(&Loss::Table("weather_xds".to_string())),
            "{found:?}"
        );
        assert!(
            found.contains(&Loss::Column("EXTRA_VAR".to_string())),
            "{found:?}"
        );
        assert!(
            found.iter().any(|loss| matches!(
                loss,
                Loss::Column(desc) if desc.contains("ephemeris samples")
            )),
            "{found:?}"
        );

        // Corrupt zarr.json must propagate an error instead of silently misclassifying.
        std::fs::write(weather.join("zarr.json"), "{not valid json").expect("corrupt");
        let err = msv4(&ps, &mut Vec::new()).expect_err("corrupt zarr.json must fail");
        assert!(
            matches!(err, ObservationError::InvalidRequest { .. }),
            "{err:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn inventory_msv2_reuses_array_id_summary_and_scans_only_when_mixed() {
        use crate::MeasurementSet;
        use crate::observation_io::Msv2Observation;
        use casa_core::{ScalarValue, Value};

        let make = |dir: &Path, arrays: &[i32]| {
            let path = dir.join("input.ms");
            let mut request = casa_simulation::synthetic::ObservationRequest::vla_ppdisk(
                dir.join("unused.fits"),
                &path,
                casa_simulation::synthetic::tutorial_vla_a_antennas(),
            );
            request.duration_seconds = 10.0;
            request.integration_seconds = 10.0;
            request.predict_model = false;
            request.spectral_windows[0].channel_count = 2;
            request.spectral_windows[0].channel_width_hz = 1.0e6;
            casa_simulation::synthetic::generate_unflagged(&request).expect("generate ms");
            let mut ms = MeasurementSet::open(&path).expect("open");
            let rows = ms.main_table().row_count();
            for (row, &array) in (0..rows).zip(arrays.iter().cycle()) {
                ms.main_table_mut()
                    .row_accessor_mut()
                    .set_cell(row, "ARRAY_ID", Value::Scalar(ScalarValue::Int32(array)))
                    .expect("set array id");
            }
            ms.save().expect("save");
            path
        };

        let root = tempfile::tempdir().expect("tempdir");
        for (name, arrays, expected_summary, expect_loss) in [
            ("all-zero", &[0][..], Some(false), false),
            ("all-two", &[2][..], Some(true), true),
            ("mixed-nonpos", &[-1, 0][..], None, false),
            ("mixed-pos", &[0, 1][..], None, true),
        ] {
            let dir = root.path().join(name);
            std::fs::create_dir_all(&dir).expect("mkdir");
            let path = make(&dir, arrays);
            let obs = Msv2Observation::open(&path).expect("open obs");
            assert_eq!(positive_array_id(&obs), expected_summary, "{name}");
            let found = inventory_msv2(&path, &obs, &["base".to_string()], Store::Msv2)
                .expect("inventory_msv2");
            assert_eq!(
                found.contains(&Loss::Column("ARRAY_ID".to_string())),
                expect_loss,
                "{name}: {found:?}"
            );
            assert!(
                !found.contains(&Loss::RowFlags),
                "Store::Msv2 must not report FLAG_ROW loss"
            );
            assert!(
                !found.contains(&Loss::Column("PROCESSOR_ID".to_string())),
                "Store::Msv2 must not report PROCESSOR_ID loss"
            );
        }
    }
}
