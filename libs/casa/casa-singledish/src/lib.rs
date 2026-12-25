// SPDX-License-Identifier: LGPL-3.0-or-later
#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

pub mod preparation;
mod single_dish_import;

pub use casa_numerics::baseline::MadLineFinder;
pub use preparation::atmosphere::SingleDishAtmosphere;
pub use preparation::baseline::{
    SingleDishBaseline, SingleDishBaselineBasis, SingleDishBaselineDiagnostics,
    SingleDishBaselineMode, SingleDishSinusoid,
};
pub use preparation::fix_scan::{
    FixScanMode, FixScanPressedOut, FixScanReport, FixScanSize, SingleDishFixScan, fix_scan,
};
pub use preparation::import::{import_asap, import_nro};
pub use preparation::line_fit::SingleDishLineFit;
pub use preparation::polarization_average::{SingleDishPolAverage, polarization_average};
pub use preparation::time_average::{SingleDishTimeAverage, time_average};
pub use preparation::{SingleDishSession, SingleDishSmoothing};
