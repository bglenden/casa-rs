// SPDX-License-Identifier: LGPL-3.0-or-later
//! Select the row-preserving merge and retain the physical input tables.

use std::path::Path;

use casa_core::{ScalarValue, Value};
use casa_ms::{
    SubtableId, held_subtable_reader,
    observation_io::creation::{CreationInput, Msv2InputMapping},
};
use casa_observation::ObservationError;
use casa_tables::{Table, TablePartNames, add_directory};

use super::{ConcatRequest, columns, invalid, storage};

/// A grid has only one field at each time. Overlapping measurements with
/// different FIELD catalogs need their actual rows and SOURCE ordering.
pub(in crate::concat) fn required(
    request: &ConcatRequest,
    inputs: &[CreationInput],
    ranges: &std::collections::BTreeMap<std::path::PathBuf, casa_ms::MeasurementSetTimeRange>,
) -> Result<bool, ObservationError> {
    if super::super::has_forced_ephem_fields(&request.forcesingleephemfield) {
        return Ok(true);
    }
    let mut previous = Vec::new();
    let mut scratch = None;
    for input in inputs {
        let path = &input.path;
        let main = held_subtable_reader(path).map_err(storage)?;
        let columns = columns::scratch(&main);
        if scratch.replace(columns).is_some_and(|old| old != columns) {
            return Ok(true);
        }
        let fields = held_subtable_reader(&path.join("FIELD")).map_err(storage)?;
        if fields
            .schema()
            .is_some_and(|s| s.contains_column("EPHEMERIS_ID"))
            && fields
                .column_accessor("EPHEMERIS_ID")
                .and_then(|c| c.scalar_cells_owned())
                .map_err(storage)?
                .iter()
                .any(|id| matches!(id, Some(ScalarValue::Int32(id)) if *id >= 0))
        {
            return Ok(true);
        }
        if request.copypointing && path.join("POINTING").join("table.dat").is_file() {
            let pointing = held_subtable_reader(&path.join("POINTING")).map_err(storage)?;
            if pointing.row_count() > 0
                && pointing.schema().is_some_and(|schema| {
                    schema.columns().iter().any(|c| {
                        !casa_ms::schema::pointing::REQUIRED_COLUMNS
                            .iter()
                            .any(|known| known.name == c.name())
                    })
                })
            {
                return Ok(true);
            }
        }
        let range = ranges
            .get(path)
            .ok_or_else(|| invalid("missing time range for physical concat input"))?;
        let names = fields
            .column_accessor("NAME")
            .and_then(|c| c.scalar_cells_owned())
            .map_err(storage)?;
        for (begin, end, other) in &previous {
            if range.min_seconds <= *end && range.max_seconds >= *begin && names != *other {
                return Ok(true);
            }
        }
        previous.push((range.min_seconds, range.max_seconds, names));
    }
    Ok(false)
}

pub(super) struct Source<'a> {
    pub(super) input: &'a CreationInput,
    pub(super) main: Table,
    // Hold every physical child while taking a copy and reading the ancillary rows.
    _children: Vec<Table>,
}

impl<'a> Source<'a> {
    pub(super) fn path(&self) -> &'a Path {
        &self.input.path
    }

    pub(super) fn open(input: &'a CreationInput) -> Result<Self, ObservationError> {
        let path = &input.path;
        let main = held_subtable_reader(path).map_err(storage)?;
        if !matches!(
            Table::immediate_part_names(path, path).map_err(storage)?,
            TablePartNames::Plain(_)
        ) {
            return Err(invalid(
                "physical concat requires plain MSv2 tables (#2782)",
            ));
        }
        let mut children = Vec::new();
        hold_children(path, &mut children)?;
        for field in main.keywords().fields() {
            if field.name == "SORTED_TABLE" {
                continue;
            }
            if let Some(link) = field.value.as_table_ref() {
                if Path::new(&field.name).file_name() != Some(field.name.as_ref()) {
                    return Err(invalid("invalid subtable keyword name (#2782)"));
                }
                let child = add_directory(link, path);
                if child != path.join(&field.name) || !child.join("table.dat").is_file() {
                    return Err(invalid(format!(
                        "non-local or missing {} table (#2782)",
                        field.name
                    )));
                }
                if !supported(&field.name)
                    && held_subtable_reader(&child).map_err(storage)?.row_count() != 0
                {
                    return Err(invalid(format!(
                        "physical concat cannot merge {} (#2782)",
                        field.name
                    )));
                }
            }
        }
        for id in SubtableId::ALL_REQUIRED {
            if !matches!(main.keywords().get(id.name()), Some(Value::TableRef(_))) {
                return Err(invalid(format!(
                    "missing MSv2 {} table link (#2782)",
                    id.name()
                )));
            }
        }
        Ok(Self {
            input,
            main,
            _children: children,
        })
    }

    pub(super) fn identity(&self) -> Result<Msv2InputMapping<'_>, ObservationError> {
        let ids = |name| -> Result<_, ObservationError> {
            let rows = held_subtable_reader(&self.path().join(name))
                .map_err(storage)?
                .row_count();
            Ok((0..i32::try_from(rows).map_err(storage)?).collect())
        };
        Ok(Msv2InputMapping::new(
            self.path(),
            &self.main,
            ids("ANTENNA")?,
            ids("SPECTRAL_WINDOW")?,
            ids("OBSERVATION")?,
        ))
    }
}

pub(super) fn supported(name: &str) -> bool {
    casa_ms::observation_io::creation::is_asdm_managed_table(name)
        || matches!(
            name,
            "ANTENNA"
                | "DATA_DESCRIPTION"
                | "FEED"
                | "FIELD"
                | "FLAG_CMD"
                | "HISTORY"
                | "OBSERVATION"
                | "POINTING"
                | "POLARIZATION"
                | "PROCESSOR"
                | "SPECTRAL_WINDOW"
                | "STATE"
                | "SOURCE"
                | "WEATHER"
                | "SYSCAL"
                | "GAIN_CURVE"
                | "PHASE_CAL"
                | "EARTH_ORIENTATION"
                | "CALDEVICE"
                | "SYSPOWER"
        )
}

fn hold_children(path: &Path, children: &mut Vec<Table>) -> Result<(), ObservationError> {
    for entry in path.read_dir().map_err(storage)? {
        let entry = entry.map_err(storage)?;
        let kind = entry.file_type().map_err(storage)?;
        let child = entry.path();
        if kind.is_symlink() {
            return Err(invalid(format!(
                "symbolic link in physical MSv2 input: {} (#2782)",
                child.display()
            )));
        }
        if kind.is_dir() {
            if child.join("table.dat").is_file() && entry.file_name() != "SORTED_TABLE" {
                if !matches!(
                    Table::immediate_part_names(&child, &child).map_err(storage)?,
                    TablePartNames::Plain(_)
                ) {
                    return Err(invalid(format!(
                        "non-physical child {} (#2782)",
                        child.display()
                    )));
                }
                children.push(held_subtable_reader(&child).map_err(storage)?);
            }
            hold_children(&child, children)?;
        }
    }
    Ok(())
}
