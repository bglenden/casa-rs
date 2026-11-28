// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed access to existing MeasurementSet rows without assembling a grid.

use std::collections::HashMap;
use std::ops::Range;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use casa_core::Complex32;
use casa_tables::{
    RequiredScalarColumnDestination, SelectedArray1DCellsMut, SelectedArray2DCellsMut, Table,
    TableError, TableOptions, TableWriteLock,
};

use crate::{
    MeasurementSet, MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetWriteError, MeasurementSetWritePlan, MeasurementSetWriteSession,
    MeasurementSetWriteTelemetry, MsError,
};

/// A batch of existing acquisition rows under the mutation's MAIN lock.
/// The write session retains the inverse mapping to physical MAIN rows.
pub struct Msv2PackedRows<'a> {
    ms: &'a MeasurementSet,
    rows: &'a [usize],
}

impl Msv2PackedRows<'_> {
    /// Row positions within the native archive order. Older algorithms use
    /// these to select raw ranges and to seed their per-acquisition noise.
    #[must_use]
    pub fn acquisition_ordinals(&self) -> Range<usize> {
        let first = self.rows[0];
        first..first + self.rows.len()
    }

    /// Read scalar headers in the batch's acquisition order.
    ///
    /// # Errors
    /// A column is unavailable or its type does not match the destination.
    pub fn read_scalars(
        &self,
        dest: &mut [RequiredScalarColumnDestination<'_>],
    ) -> Result<(), TableError> {
        self.ms
            .main_table()
            .required_scalar_columns_for_rows_into(self.rows, dest)
    }

    /// Read packed UVW triples in the batch's acquisition order.
    ///
    /// # Errors
    /// MAIN's UVW column cannot be read as a Float64 vector.
    pub fn read_uvw(&self, values: &mut Vec<f64>) -> Result<(), TableError> {
        self.ms
            .main_table()
            .column_accessor("UVW")?
            .fill_array_cells_1d_typed_uncached(
                self.rows,
                SelectedArray1DCellsMut::Float64(values),
            )?;
        Ok(())
    }

    /// Read packed flags in `[row][channel][correlation]` order.
    ///
    /// # Errors
    /// MAIN's FLAG column cannot be read with the requested bounds.
    pub fn read_flags(&self, channels: usize, values: &mut Vec<bool>) -> Result<(), TableError> {
        self.read_cells(
            "FLAG",
            channels,
            SelectedArray2DCellsMut::RowChannelBool(values),
        )
    }

    /// Read packed visibility values in `[row][channel][correlation]` order.
    ///
    /// # Errors
    /// The visibility column cannot be read with the requested bounds.
    pub fn read_visibilities(
        &self,
        column: &str,
        channels: usize,
        values: &mut Vec<Complex32>,
    ) -> Result<(), TableError> {
        self.read_cells(
            column,
            channels,
            SelectedArray2DCellsMut::RowChannelComplex32(values),
        )
    }

    fn read_cells(
        &self,
        column: &str,
        channels: usize,
        values: SelectedArray2DCellsMut<'_>,
    ) -> Result<(), TableError> {
        self.ms
            .main_table()
            .column_accessor(column)?
            .fill_array_cells_2d_channel_range_typed_uncached(self.rows, 0, channels, values)?;
        Ok(())
    }
}

/// Identity of MAIN when the caller read its scan and layout metadata.
#[derive(Debug)]
pub struct Msv2PackedGeneration {
    #[cfg(unix)]
    directory: std::fs::File,
    counter: Option<u32>,
}

impl Msv2PackedGeneration {
    /// Capture the source directory and published casacore write generation.
    ///
    /// # Errors
    /// The directory or synchronization state cannot be read.
    pub fn capture(path: &Path) -> Result<Self, Msv2PackedError> {
        Ok(Self {
            #[cfg(unix)]
            directory: casa_tables::publication::open_directory_identity(path)?,
            counter: TableWriteLock::read_modify_counter(path)?,
        })
    }

    fn verify(&self, path: &Path, lock: &TableWriteLock) -> Result<(), Msv2PackedError> {
        #[cfg(unix)]
        {
            let captured = self.directory.metadata()?;
            let current = std::fs::metadata(path)?;
            if (captured.dev(), captured.ino()) != (current.dev(), current.ino()) {
                return Err(Msv2PackedError::Changed);
            }
        }
        #[cfg(not(unix))]
        let _ = path;
        if self.counter != lock.modify_counter()? {
            return Err(Msv2PackedError::Changed);
        }
        Ok(())
    }
}

/// A packed MAIN patch could not bind its original storage generation.
#[derive(Debug, thiserror::Error)]
pub enum Msv2PackedError {
    /// Opening or reading the directory identity failed.
    #[error("MAIN directory identity: {0}")]
    Identity(#[from] std::io::Error),
    /// Taking the lock or opening MAIN failed.
    #[error("MAIN table: {0}")]
    Main(#[from] TableError),
    /// Constructing the update handle on the locked MAIN failed.
    #[error("open MAIN for update: {0}")]
    MeasurementSet(#[from] MsError),
    /// The lock and the scan metadata refer to different generations.
    #[error("MAIN changed since the stored scans were read")]
    Changed,
    /// The old scan layout refers to a different number of acquisitions.
    #[error("MAIN has {observed} rows, where openfromms read {expected}")]
    RowCount {
        /// Number of rows under the lock.
        observed: usize,
        /// Number of rows originally read by the caller.
        expected: usize,
    },
}

/// A held MAIN generation for packed read-modify-write operations.
/// Batches and their writes share the same locked MeasurementSet.
pub struct Msv2PackedPatch {
    ms: MeasurementSet,
    lock: TableWriteLock,
}

impl Msv2PackedPatch {
    /// Bytes for the MAIN descriptor and storage managers opened by a patch.
    #[must_use]
    pub fn opening_bytes(path: &Path) -> usize {
        super::held::table_opening_bytes(path)
    }

    /// Open an existing MeasurementSet's MAIN under its write lock.
    ///
    /// # Errors
    /// MAIN cannot be held or opened, has changed generation, or has a
    /// different row count.
    pub fn open(
        path: &Path,
        rows: usize,
        generation: Option<&Msv2PackedGeneration>,
    ) -> Result<Self, Msv2PackedError> {
        let lock = TableWriteLock::acquire(path, 1)?;
        if let Some(generation) = generation {
            generation.verify(path, &lock)?;
        }
        let main = Table::open(TableOptions::new(path))?;
        if main.row_count() != rows {
            return Err(Msv2PackedError::RowCount {
                observed: main.row_count(),
                expected: rows,
            });
        }
        // Update access consumes only MAIN. Keep the existing subtable links
        // in the descriptor without opening any of their tables again.
        let ms = MeasurementSet::with_open_main(main, path.to_path_buf(), &HashMap::new())?;
        Ok(Self { ms, lock })
    }

    /// Read and replace the same native rows under the retained MAIN lock.
    /// Each batch uses the exact row set validated by the selected mutation
    /// plan. The caller returns only replacement columns in batch order.
    ///
    /// # Errors
    /// A batch cannot be read, processed or written, or the plan contains
    /// nonconsecutive rows. Earlier successful batches remain published.
    pub fn apply<E>(
        &mut self,
        plan: MeasurementSetWritePlan,
        error: impl Fn(MeasurementSetWriteError) -> E,
        mut process: impl FnMut(Msv2PackedRows<'_>) -> Result<Vec<MeasurementSetMutationColumnBatch>, E>,
    ) -> Result<MeasurementSetWriteTelemetry, E> {
        if plan
            .selected_rows()
            .windows(2)
            .any(|pair| pair[1] != pair[0] + 1)
        {
            return Err(error(MeasurementSetWriteError::InvalidPlan(
                "packed mutation needs consecutive acquisition rows".to_string(),
            )));
        }
        let (_, telemetry) = MeasurementSetWriteSession::mutate_selected_rows(
            &mut self.ms,
            plan,
            Some(&mut self.lock),
            &error,
            |writer, ms| {
                loop {
                    let rows = writer.next_mutation_rows().map_err(&error)?;
                    if rows.is_empty() {
                        return Ok(());
                    }
                    let columns = process(Msv2PackedRows { ms, rows })?;
                    let batch = MeasurementSetMutationBatch {
                        row_indices: rows.to_vec(),
                        columns,
                    };
                    writer.write_mutation_batch(ms, batch).map_err(&error)?;
                }
            },
        )?;
        Ok(telemetry)
    }

    /// Release MAIN's lock after the last packed mutation.
    ///
    /// # Errors
    /// Publication of the lock's synchronization state fails.
    pub fn finish(self) -> Result<(), TableError> {
        self.lock.release()
    }
}
