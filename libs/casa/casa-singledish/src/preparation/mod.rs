// SPDX-License-Identifier: LGPL-3.0-or-later
//! Native single-dish spectral preparation shared by the task and tool.

pub mod atmosphere;
pub mod baseline;
pub mod fix_scan;
pub mod import;
pub mod line_fit;
pub mod polarization_average;
mod smoothing;
pub mod time_average;

use std::path::{Path, PathBuf};

use casa_ms::MsSelection;
use casa_mstransform::{
    MsTransformReport, MsTransformRequest, TransformDataColumn, TransformTaskHistory,
    convolve_spectra,
};

use smoothing::Smoothing;

/// Single-dish tool state. The path and selection are resolved by the operation.
#[derive(Default)]
pub struct SingleDishSession {
    name: Option<PathBuf>,
    selection: MsSelection,
    reindex: Option<bool>,
    line_averaging: line_fit::LineAveraging,
}

/// Parameters of a selected single-dish convolution.
pub struct SingleDishSmoothing<'a> {
    /// CASA kernel name.
    pub kernel: &'a str,
    /// Width in channels. The Gaussian width is its FWHM.
    pub width: f32,
    /// CASA input data column name.
    pub datacolumn: &'a str,
    /// Destination MeasurementSet.
    pub output: &'a Path,
    /// Allow replacement of a previously published MeasurementSet.
    pub overwrite: bool,
    /// Task provenance. Direct tool calls do not add a task HISTORY entry.
    pub history: Option<TransformTaskHistory>,
}

impl SingleDishSession {
    /// Check that an MSv4 input has total-power baselines before accepting
    /// it for single-dish smoothing. MSv2 keeps its deferred selection.
    pub fn validate_input(path: &Path) -> Result<(), String> {
        if !casa_ms::observation_io::is_msv4_store(path) {
            return Ok(());
        }
        #[cfg(unix)]
        {
            let source = casa_ms::observation_io::open(path, &Default::default())
                .map_err(|error| format!("MSv4 single-dish input: {error}"))?;
            let partitions = &source.catalogue().partitions;
            if !partitions.is_empty()
                && partitions.iter().all(|part| {
                    !part.baselines.is_empty()
                        && part.baselines.iter().all(|baseline| baseline.is_auto())
                })
            {
                return Ok(());
            }
        }
        Err("MSv4 single-dish processing requires a total-power autocorrelation store. Use MSv2 for mixed baselines (#2600)".into())
    }

    /// Resolve spectral selections against the same namespace as the input store.
    pub fn spectral_metadata(path: &Path) -> Result<casa_ms::MeasurementSet, String> {
        #[cfg(unix)]
        if casa_ms::observation_io::is_msv4_store(path) {
            return casa_ms::observation_io::calibration_subtables(path)
                .map_err(|error| error.to_string());
        }
        casa_ms::MeasurementSet::open(path).map_err(|error| error.to_string())
    }

    fn msv2_input(&self) -> Result<&Path, String> {
        let path = self.name()?;
        if casa_ms::observation_io::is_msv4_store(path) {
            return Err(
                "This single-dish operation requires MSv2. MSv4 supports smoothing and unaveraged fits (#2600)".into(),
            );
        }
        Ok(path)
    }

    /// Set the path for future operations and discard any previous selection.
    pub fn open(&mut self, name: impl Into<PathBuf>) -> bool {
        *self = Self {
            name: Some(name.into()),
            ..Self::default()
        };
        true
    }

    /// Detach the current MeasurementSet, if any.
    pub fn close(&mut self) -> bool {
        *self = Self::default();
        true
    }

    /// Return the path as supplied to `open`.
    pub fn name(&self) -> Result<&Path, &'static str> {
        self.name
            .as_deref()
            .ok_or("No MeasurementSet has been assigned, please run open.")
    }

    /// Replace the previous selection. Selectors are evaluated during processing.
    pub fn set_selection(
        &mut self,
        selection: MsSelection,
        reindex: bool,
    ) -> Result<bool, &'static str> {
        self.name()?;
        self.selection = MsSelection {
            selectdata: true,
            ..selection
        };
        self.reindex = Some(reindex);
        Ok(true)
    }

    /// Apply a convolution to the current selection and publish its MeasurementSet.
    pub fn smooth(&self, operation: SingleDishSmoothing<'_>) -> Result<MsTransformReport, String> {
        let input = self.name()?;
        let data_column = data_column(operation.datacolumn)?;
        let mut smoothing = Smoothing::new(operation.kernel, operation.width)?;
        let mut options = self.line_averaging.operation_options()?;
        options.history = operation.history;
        convolve_spectra(
            &MsTransformRequest {
                input_ms: input.to_path_buf(),
                output_ms: operation.output.to_path_buf(),
                spw: self.selection.spw.clone().unwrap_or_default(),
                width: 1,
                data_column,
                selection: self.selection.clone(),
                keep_flags: true,
            },
            &options,
            self.reindex.unwrap_or(true),
            operation.overwrite,
            &mut smoothing,
        )
        .map_err(|error| error.to_string())
    }
}

/// Map a CASA data column string to `TransformDataColumn`.
pub fn data_column(name: &str) -> Result<TransformDataColumn, String> {
    match name.to_ascii_lowercase().as_str() {
        "data" => Ok(TransformDataColumn::Data),
        "float_data" => Ok(TransformDataColumn::FloatData),
        "corrected" => Ok(TransformDataColumn::CorrectedData),
        _ => Err("Invalid data column name".into()),
    }
}
