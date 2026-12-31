// SPDX-License-Identifier: LGPL-3.0-or-later
//! Adding an optional subtable to a MeasurementSet already made, as C++
//! code adds one (`MSSource::requiredTableDesc`, then the MS keyword that
//! names it).

use casa_core::Value;
use casa_tables::Table;

use super::{MeasurementSet, apply_column_metadata};
use crate::error::{MsError, MsResult};
use crate::schema::{self, SubtableId};

impl MeasurementSet {
    /// Add optional subtable `id`, empty, with its required columns in
    /// casacore's order and their measure and unit keywords, named by
    /// MAIN's keyword as [`MeasurementSet::create`] names a subtable. It is
    /// written with the MeasurementSet on the next [`MeasurementSet::save`];
    /// optional columns are the caller's to add.
    ///
    /// # Errors
    ///
    /// [`MsError::InvalidInput`] when `id` is a required subtable or the
    /// MeasurementSet has it already.
    pub fn add_optional_subtable(&mut self, id: SubtableId) -> MsResult<&mut Table> {
        if id.is_required() || self.subtables.contains_key(&id) {
            return Err(MsError::InvalidInput(format!(
                "{} is required or present already; only an absent optional subtable is added",
                id.name()
            )));
        }
        let mut table = Table::with_schema(schema::required_subtable_schema(id)?);
        apply_column_metadata(&mut table, schema::required_columns(id));
        self.main
            .keywords_mut()
            .upsert(id.name(), Value::table_ref(id.name().to_string()));
        if let Some(path) = &self.path {
            self.subtable_paths.insert(id, path.join(id.name()));
        }
        Ok(self.subtables.entry(id).or_insert(table))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::MeasurementSetBuilder;

    #[test]
    fn add_optional_subtable_replaces_stale_keyword_without_duplicates() {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        ms.main_table_mut()
            .keywords_mut()
            .upsert("SOURCE", Value::table_ref("/nonexistent/stale/SOURCE"));

        ms.add_optional_subtable(SubtableId::Source).unwrap();

        let source_fields: Vec<_> = ms
            .main_table()
            .keywords()
            .fields()
            .iter()
            .filter(|field| field.name == "SOURCE")
            .collect();
        assert_eq!(source_fields.len(), 1);
        assert_eq!(source_fields[0].value, Value::table_ref("SOURCE"));
    }
}
