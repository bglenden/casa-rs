// SPDX-License-Identifier: LGPL-3.0-or-later
use super::*;

impl Table {
    /// Reconstruct persisted bindings before a full save. Keeping the
    /// original column keywords also preserves the TaQL indexing style.
    pub(super) fn bindings_for_save(
        &self,
    ) -> Result<std::borrow::Cow<'_, [VirtualColumnBinding]>, TableError> {
        use std::borrow::Cow;
        if self.virtual_columns.is_empty()
            || self.virtual_columns.len() == self.virtual_bindings.len()
        {
            return Ok(Cow::Borrowed(&self.virtual_bindings));
        }
        let mapped = self.mapped_columns()?;
        let mut bindings = self.virtual_bindings.clone();
        for name in self
            .dm_info
            .iter()
            .filter(|manager| manager.dm_type == "VirtualTaQLColumn")
            .flat_map(|manager| &manager.columns)
        {
            if bindings.iter().any(|binding| {
                matches!(binding, VirtualColumnBinding::TaQLColumn { col_name, .. } if col_name == name)
            }) {
                continue;
            }
            let expression = self
                .column_keywords(name)
                .and_then(crate::storage::virtual_taql_column::expression)
                .ok_or_else(|| {
                    TableError::Storage(format!("VirtualTaQLColumn '{name}' lacks its expression"))
                })?;
            bindings.push(VirtualColumnBinding::TaQLColumn {
                col_name: name.clone(),
                expression: expression.to_owned(),
            });
        }
        if bindings.len() == self.virtual_bindings.len() && mapped.is_empty() {
            return Ok(Cow::Borrowed(&self.virtual_bindings));
        }
        for (name, backing) in mapped {
            if !bindings.iter().any(|binding| {
                matches!(binding, VirtualColumnBinding::MappedVisibility { virtual_col, .. } if virtual_col == name)
            }) {
                bindings.push(VirtualColumnBinding::MappedVisibility {
                    virtual_col: name.to_string(),
                    stored_col: backing.to_string(),
                });
            }
        }
        if bindings.len() != self.virtual_columns.len() {
            return Err(TableError::Storage(
                "a full save cannot preserve all virtual bindings of this table".into(),
            ));
        }
        Ok(Cow::Owned(bindings))
    }

    /// Read the physical backing of a persisted CASA CompressComplex column.
    #[doc(hidden)]
    pub fn complex_compression(
        &self,
        column: &str,
    ) -> Result<Option<crate::ComplexCompression>, TableError> {
        let manager = self.data_manager_info().iter().find(|manager| {
            matches!(
                manager.dm_type.as_str(),
                "CompressComplex" | "CompressComplexSD"
            ) && manager.columns.iter().any(|name| name == column)
        });
        let Some(manager) = manager else {
            return Ok(None);
        };
        let keywords = self.column_keywords(column).ok_or_else(|| {
            TableError::Storage(format!(
                "compressed column {column:?} has no storage keywords"
            ))
        })?;
        crate::ComplexCompression::read(keywords, column, &manager.dm_type)
            .map(Some)
            .map_err(TableError::from)
    }
}

impl Table {
    // -------------------------------------------------------------------
    // Virtual column API
    // -------------------------------------------------------------------

    /// Returns `true` if the named column is a virtual column.
    ///
    /// Virtual columns are materialized from other data (e.g. forwarded
    /// from another table, or computed as `stored * scale + offset`). They
    /// behave like regular columns in memory, but their on-disk representation
    /// is through a virtual engine rather than a storage manager.
    ///
    /// # C++ equivalent
    ///
    /// `TableColumn::isVirtual()`.
    pub fn is_virtual_column(&self, name: &str) -> bool {
        self.virtual_columns.contains(name)
    }

    /// Bind a column as a `ForwardColumnEngine` column.
    ///
    /// The column `column` will read its values from the same-named column
    /// in the table at `ref_table`. On save, the column is backed by a
    /// `ForwardColumnEngine` DM entry; on reload, values are copied from
    /// the referenced table.
    ///
    /// The column must already exist in the schema. The referenced table
    /// must exist on disk at save time.
    ///
    /// # C++ equivalent
    ///
    /// `ForwardColumnEngine::addColumn(...)`.
    pub fn bind_forward_column(
        &mut self,
        column: &str,
        ref_table: &Path,
    ) -> Result<(), TableError> {
        if let Some(schema) = self.inner.schema()
            && !schema.columns().iter().any(|c| c.name() == column)
        {
            return Err(TableError::SchemaColumnUnknown {
                column: column.to_string(),
            });
        }
        self.inner.note_change();
        self.virtual_columns.insert(column.to_string());
        self.virtual_bindings.push(VirtualColumnBinding::Forward {
            col_name: column.to_string(),
            ref_table: ref_table.to_path_buf(),
        });
        Ok(())
    }

    /// Bind a column as a `ScaledArrayEngine` column.
    ///
    /// The column `virtual_col` computes `stored_col * scale + offset`.
    /// Both columns must exist in the schema. The stored column holds
    /// integer or float data; the virtual column exposes Float64 values.
    ///
    /// # C++ equivalent
    ///
    /// `ScaledArrayEngine<Double,Int>(virtualCol, storedCol, scale, offset)`.
    pub fn bind_scaled_array_column(
        &mut self,
        virtual_col: &str,
        stored_col: &str,
        scale: f64,
        offset: f64,
    ) -> Result<(), TableError> {
        if let Some(schema) = self.inner.schema() {
            if !schema.columns().iter().any(|c| c.name() == virtual_col) {
                return Err(TableError::SchemaColumnUnknown {
                    column: virtual_col.to_string(),
                });
            }
            if !schema.columns().iter().any(|c| c.name() == stored_col) {
                return Err(TableError::SchemaColumnUnknown {
                    column: stored_col.to_string(),
                });
            }
        }
        self.inner.note_change();
        self.virtual_columns.insert(virtual_col.to_string());
        self.virtual_bindings
            .push(VirtualColumnBinding::ScaledArray {
                virtual_col: virtual_col.to_string(),
                stored_col: stored_col.to_string(),
                scale,
                offset,
            });
        Ok(())
    }

    /// Bind a column as a `ScaledComplexData` column.
    ///
    /// The stored column holds integer data with a prepended dimension of 2
    /// for real/imaginary parts. The virtual column exposes Complex32 or
    /// Complex64 values computed as:
    /// - `re_virtual = re_stored * scale.re + offset.re`
    /// - `im_virtual = im_stored * scale.im + offset.im`
    ///
    /// Both columns must exist in the schema.
    ///
    /// # C++ equivalent
    ///
    /// `ScaledComplexData<Complex,Short>(virtualCol, storedCol, scale, offset)`.
    pub fn bind_scaled_complex_column(
        &mut self,
        virtual_col: &str,
        stored_col: &str,
        scale: Complex64,
        offset: Complex64,
    ) -> Result<(), TableError> {
        if let Some(schema) = self.inner.schema() {
            if !schema.columns().iter().any(|c| c.name() == virtual_col) {
                return Err(TableError::SchemaColumnUnknown {
                    column: virtual_col.to_string(),
                });
            }
            if !schema.columns().iter().any(|c| c.name() == stored_col) {
                return Err(TableError::SchemaColumnUnknown {
                    column: stored_col.to_string(),
                });
            }
        }
        self.inner.note_change();
        self.virtual_columns.insert(virtual_col.to_string());
        self.virtual_bindings
            .push(VirtualColumnBinding::ScaledComplexData {
                virtual_col: virtual_col.to_string(),
                stored_col: stored_col.to_string(),
                scale,
                offset,
            });
        Ok(())
    }

    /// Bind a column as a `BitFlagsEngine` column.
    ///
    /// The column `virtual_col` produces `(stored_col & read_mask) != 0`.
    /// Both columns must exist in the schema. The stored column holds
    /// integer data; the virtual column exposes Bool values.
    ///
    /// # C++ equivalent
    ///
    /// `BitFlagsEngine<uChar>(virtualCol, storedCol)`.
    pub fn bind_bitflags_column(
        &mut self,
        virtual_col: &str,
        stored_col: &str,
        read_mask: u32,
        write_mask: u32,
    ) -> Result<(), TableError> {
        if let Some(schema) = self.inner.schema() {
            if !schema.columns().iter().any(|c| c.name() == virtual_col) {
                return Err(TableError::SchemaColumnUnknown {
                    column: virtual_col.to_string(),
                });
            }
            if !schema.columns().iter().any(|c| c.name() == stored_col) {
                return Err(TableError::SchemaColumnUnknown {
                    column: stored_col.to_string(),
                });
            }
        }
        self.inner.note_change();
        self.virtual_columns.insert(virtual_col.to_string());
        self.virtual_bindings.push(VirtualColumnBinding::BitFlags {
            virtual_col: virtual_col.to_string(),
            stored_col: stored_col.to_string(),
            read_mask,
            write_mask,
        });
        Ok(())
    }

    /// Bind a column as a `CompressFloat` column.
    ///
    /// The column `virtual_col` decompresses stored Int16 data from
    /// `stored_col` using FITS-style linear scaling:
    /// `virtual[i] = (stored == -32768) ? NaN : stored * scale + offset`.
    ///
    /// # C++ equivalent
    ///
    /// `CompressFloat(virtualCol, storedCol, scale, offset)`.
    pub fn bind_compress_float_column(
        &mut self,
        virtual_col: &str,
        stored_col: &str,
        scale: f32,
        offset: f32,
    ) -> Result<(), TableError> {
        if let Some(schema) = self.inner.schema() {
            if !schema.columns().iter().any(|c| c.name() == virtual_col) {
                return Err(TableError::SchemaColumnUnknown {
                    column: virtual_col.to_string(),
                });
            }
            if !schema.columns().iter().any(|c| c.name() == stored_col) {
                return Err(TableError::SchemaColumnUnknown {
                    column: stored_col.to_string(),
                });
            }
        }
        self.inner.note_change();
        self.virtual_columns.insert(virtual_col.to_string());
        self.virtual_bindings
            .push(VirtualColumnBinding::CompressFloat {
                virtual_col: virtual_col.to_string(),
                stored_col: stored_col.to_string(),
                scale,
                offset,
            });
        Ok(())
    }

    /// Bind a column as a `CompressComplex` or `CompressComplexSD` column.
    ///
    /// The column `virtual_col` decompresses stored Int32 data from
    /// `stored_col` into complex values.
    ///
    /// # C++ equivalent
    ///
    /// `CompressComplex` / `CompressComplexSD`.
    pub fn bind_compress_complex_column(
        &mut self,
        virtual_col: &str,
        stored_col: &str,
        scale: f32,
        offset: f32,
        single_dish: bool,
    ) -> Result<(), TableError> {
        if let Some(schema) = self.inner.schema() {
            if !schema.columns().iter().any(|c| c.name() == virtual_col) {
                return Err(TableError::SchemaColumnUnknown {
                    column: virtual_col.to_string(),
                });
            }
            if !schema.columns().iter().any(|c| c.name() == stored_col) {
                return Err(TableError::SchemaColumnUnknown {
                    column: stored_col.to_string(),
                });
            }
        }
        self.inner.note_change();
        self.virtual_columns.insert(virtual_col.to_string());
        self.virtual_bindings
            .push(VirtualColumnBinding::CompressComplex {
                virtual_col: virtual_col.to_string(),
                stored_col: stored_col.to_string(),
                scale,
                offset,
                single_dish,
            });
        Ok(())
    }

    /// Bind a column as a `ForwardColumnIndexedRowEngine` column.
    ///
    /// Like `ForwardColumnEngine` but remaps rows via an index column.
    /// For row `r`, reads `idx = row_map_col[r]`, then reads the
    /// forwarded column at row `idx` in the referenced table.
    ///
    /// # C++ equivalent
    ///
    /// `ForwardColumnIndexedRowEngine`.
    pub fn bind_forward_column_indexed(
        &mut self,
        column: &str,
        ref_table: &Path,
        row_column: &str,
    ) -> Result<(), TableError> {
        if let Some(schema) = self.inner.schema()
            && !schema.columns().iter().any(|c| c.name() == column)
        {
            return Err(TableError::SchemaColumnUnknown {
                column: column.to_string(),
            });
        }
        self.inner.note_change();
        self.virtual_columns.insert(column.to_string());
        self.virtual_bindings
            .push(VirtualColumnBinding::ForwardIndexedRow {
                col_name: column.to_string(),
                ref_table: ref_table.to_path_buf(),
                row_column: row_column.to_string(),
            });
        Ok(())
    }

    /// Bind a virtual column computed from a TaQL expression.
    ///
    /// The expression is evaluated per-row against stored columns during
    /// materialization. The column must already exist in the schema. An array
    /// expression must match the declared element type, rank, and any fixed shape.
    /// Masked array results cannot be stored in an ordinary table cell.
    ///
    /// # C++ equivalent
    ///
    /// `VirtualTaQLColumn` in `casacore/tables/DataMan/VirtualTaQLColumn.h`.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::SchemaColumnUnknown`] if the column is not in
    /// the schema.
    pub fn bind_taql_column(&mut self, column: &str, expression: &str) -> Result<(), TableError> {
        if let Some(schema) = self.inner.schema()
            && !schema.columns().iter().any(|c| c.name() == column)
        {
            return Err(TableError::SchemaColumnUnknown {
                column: column.to_string(),
            });
        }
        self.inner.note_change();
        self.virtual_columns.insert(column.to_string());
        self.virtual_bindings
            .push(VirtualColumnBinding::TaQLColumn {
                col_name: column.to_string(),
                expression: expression.to_string(),
            });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnSchema, TableSchema};
    use casa_core::{Complex64, PrimitiveType};
    use std::path::PathBuf;

    fn table_with_schema(columns: Vec<ColumnSchema>) -> Table {
        Table::with_schema(TableSchema::new(columns).unwrap())
    }

    fn binding_schema() -> Table {
        table_with_schema(vec![
            ColumnSchema::scalar("forward_col", PrimitiveType::Float64),
            ColumnSchema::scalar("stored_int", PrimitiveType::Int32),
            ColumnSchema::scalar("scaled_col", PrimitiveType::Float64),
            ColumnSchema::scalar("stored_complex_raw", PrimitiveType::Int32),
            ColumnSchema::scalar("scaled_complex", PrimitiveType::Complex64),
            ColumnSchema::scalar("stored_flags", PrimitiveType::UInt32),
            ColumnSchema::scalar("bitflags", PrimitiveType::Bool),
            ColumnSchema::scalar("stored_short", PrimitiveType::Int16),
            ColumnSchema::scalar("compressed_float", PrimitiveType::Float64),
            ColumnSchema::scalar("stored_complex_int", PrimitiveType::Int32),
            ColumnSchema::scalar("compressed_complex", PrimitiveType::Complex64),
            ColumnSchema::scalar("row_forward", PrimitiveType::Float64),
            ColumnSchema::scalar("row_map", PrimitiveType::Int32),
            ColumnSchema::scalar("taql_col", PrimitiveType::Float64),
        ])
    }

    #[test]
    fn bind_methods_record_virtual_columns_and_bindings() {
        let mut table = binding_schema();
        let expected_ref_table = PathBuf::from("ref");
        table
            .bind_forward_column("forward_col", &expected_ref_table)
            .unwrap();
        table
            .bind_scaled_array_column("scaled_col", "stored_int", 2.0, 1.0)
            .unwrap();
        table
            .bind_scaled_complex_column(
                "scaled_complex",
                "stored_complex_raw",
                Complex64::new(2.0, -1.0),
                Complex64::new(1.0, 0.5),
            )
            .unwrap();
        table
            .bind_bitflags_column("bitflags", "stored_flags", 0b0011, 0b0101)
            .unwrap();
        table
            .bind_compress_float_column("compressed_float", "stored_short", 0.5, 1.0)
            .unwrap();
        table
            .bind_compress_complex_column(
                "compressed_complex",
                "stored_complex_int",
                0.25,
                0.75,
                true,
            )
            .unwrap();
        table
            .bind_forward_column_indexed("row_forward", &expected_ref_table, "row_map")
            .unwrap();
        table
            .bind_taql_column("taql_col", "stored_int * 2")
            .unwrap();

        for name in [
            "forward_col",
            "scaled_col",
            "scaled_complex",
            "bitflags",
            "compressed_float",
            "compressed_complex",
            "row_forward",
            "taql_col",
        ] {
            assert!(table.is_virtual_column(name), "{name} should be virtual");
        }
        assert!(!table.is_virtual_column("stored_int"));
        assert_eq!(table.virtual_bindings.len(), 8);
        assert!(matches!(
            &table.virtual_bindings[0],
            VirtualColumnBinding::Forward { col_name, ref_table }
                if col_name == "forward_col" && ref_table == &expected_ref_table
        ));
        assert!(matches!(
            &table.virtual_bindings[1],
            VirtualColumnBinding::ScaledArray {
                virtual_col,
                stored_col,
                scale,
                offset,
            } if virtual_col == "scaled_col"
                && stored_col == "stored_int"
                && (*scale - 2.0).abs() < f64::EPSILON
                && (*offset - 1.0).abs() < f64::EPSILON
        ));
    }

    #[test]
    fn bind_methods_reject_missing_virtual_columns() {
        let mut table = table_with_schema(vec![ColumnSchema::scalar(
            "present",
            PrimitiveType::Float64,
        )]);
        let ref_table = PathBuf::from("ref");

        assert!(matches!(
            table.bind_forward_column("forward_col", &ref_table),
            Err(TableError::SchemaColumnUnknown { column }) if column == "forward_col"
        ));
        assert!(matches!(
            table.bind_scaled_array_column("scaled_col", "present", 2.0, 1.0),
            Err(TableError::SchemaColumnUnknown { column }) if column == "scaled_col"
        ));
        assert!(matches!(
            table.bind_scaled_complex_column(
                "scaled_complex",
                "present",
                Complex64::new(1.0, 1.0),
                Complex64::new(0.0, 0.0),
            ),
            Err(TableError::SchemaColumnUnknown { column }) if column == "scaled_complex"
        ));
        assert!(matches!(
            table.bind_bitflags_column("bitflags", "present", 1, 1),
            Err(TableError::SchemaColumnUnknown { column }) if column == "bitflags"
        ));
        assert!(matches!(
            table.bind_compress_float_column("compressed_float", "present", 1.0, 0.0),
            Err(TableError::SchemaColumnUnknown { column }) if column == "compressed_float"
        ));
        assert!(matches!(
            table.bind_compress_complex_column(
                "compressed_complex",
                "present",
                1.0,
                0.0,
                false,
            ),
            Err(TableError::SchemaColumnUnknown { column }) if column == "compressed_complex"
        ));
        assert!(matches!(
            table.bind_forward_column_indexed("row_forward", &ref_table, "row_map"),
            Err(TableError::SchemaColumnUnknown { column }) if column == "row_forward"
        ));
        assert!(matches!(
            table.bind_taql_column("taql_col", "present * 2"),
            Err(TableError::SchemaColumnUnknown { column }) if column == "taql_col"
        ));
    }

    #[test]
    fn bind_methods_reject_missing_stored_columns() {
        let mut table = table_with_schema(vec![
            ColumnSchema::scalar("forward_col", PrimitiveType::Float64),
            ColumnSchema::scalar("scaled_col", PrimitiveType::Float64),
            ColumnSchema::scalar("scaled_complex", PrimitiveType::Complex64),
            ColumnSchema::scalar("bitflags", PrimitiveType::Bool),
            ColumnSchema::scalar("compressed_float", PrimitiveType::Float64),
            ColumnSchema::scalar("compressed_complex", PrimitiveType::Complex64),
        ]);

        assert!(matches!(
            table.bind_scaled_array_column("scaled_col", "stored_int", 2.0, 1.0),
            Err(TableError::SchemaColumnUnknown { column }) if column == "stored_int"
        ));
        assert!(matches!(
            table.bind_scaled_complex_column(
                "scaled_complex",
                "stored_complex_raw",
                Complex64::new(1.0, 1.0),
                Complex64::new(0.0, 0.0),
            ),
            Err(TableError::SchemaColumnUnknown { column }) if column == "stored_complex_raw"
        ));
        assert!(matches!(
            table.bind_bitflags_column("bitflags", "stored_flags", 1, 1),
            Err(TableError::SchemaColumnUnknown { column }) if column == "stored_flags"
        ));
        assert!(matches!(
            table.bind_compress_float_column("compressed_float", "stored_short", 1.0, 0.0),
            Err(TableError::SchemaColumnUnknown { column }) if column == "stored_short"
        ));
        assert!(matches!(
            table.bind_compress_complex_column(
                "compressed_complex",
                "stored_complex_int",
                1.0,
                0.0,
                false,
            ),
            Err(TableError::SchemaColumnUnknown { column }) if column == "stored_complex_int"
        ));
    }
}
