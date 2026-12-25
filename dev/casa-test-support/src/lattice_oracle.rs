// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed facade for the casacore lattice oracle.

use crate::CppLatticeStatisticsBenchResult;
#[cfg(has_casacore_cpp)]
use crate::lattice_oracle_impl::*;
use crate::oracle_runtime::{OracleError, oracle_operation};

/// Stable Rust-facing domain facade.
pub struct LatticeOracle;

#[cfg_attr(not(has_casacore_cpp), allow(unused_variables))]
impl LatticeOracle {
    pub fn lattice_statistics_forced_io_bench(
        path: &std::path::Path,
        shape: &[i32],
        tile_shape: &[i32],
        cache_tiles: u64,
    ) -> Result<CppLatticeStatisticsBenchResult, OracleError> {
        oracle_operation!("lattice.lattice_statistics_forced_io_bench", cpp {
            cpp_lattice_statistics_forced_io_bench(path, shape, tile_shape, cache_tiles)
        })
    }

    pub fn lattice_statistics_forced_io_repeated_basic(
        path: &std::path::Path,
        shape: &[i32],
        tile_shape: &[i32],
        cache_tiles: u64,
        iterations: u32,
    ) -> Result<(u64, f64), OracleError> {
        oracle_operation!("lattice.lattice_statistics_forced_io_repeated_basic", cpp {
            cpp_lattice_statistics_forced_io_repeated_basic(
                path,
                shape,
                tile_shape,
                cache_tiles,
                iterations,
            )
        })
    }
}
