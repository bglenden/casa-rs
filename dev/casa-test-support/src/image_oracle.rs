// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed facade for the casacore image oracle.

#[cfg(has_casacore_cpp)]
use crate::image_oracle_impl::*;
use crate::oracle_runtime::{OracleError, oracle_operation};
use crate::{
    Complex32, Complex64, CppImageExprBinaryOp, CppImageExprCompareOp, CppImageExprUnaryOp,
    CppMaskLogicalOp, CppRegionStatistics, CppUnsupportedRegionKind,
};

/// Stable Rust-facing domain facade.
pub struct ImageOracle;

#[cfg_attr(not(has_casacore_cpp), allow(unused_variables))]
impl ImageOracle {
    pub fn create_image(
        path: &std::path::Path,
        shape: &[i32],
        data: &[f32],
        units: &str,
    ) -> Result<(), OracleError> {
        oracle_operation!("image.create_image", cpp {
            cpp_create_image(path, shape, data, units)
        })
    }

    pub fn create_image_tiled(
        path: &std::path::Path,
        shape: &[i32],
        tile_shape: &[i32],
        data: &[f32],
        units: &str,
    ) -> Result<(), OracleError> {
        oracle_operation!("image.create_image_tiled", cpp {
            cpp_create_image_tiled(path, shape, tile_shape, data, units)
        })
    }

    pub fn read_image_data(
        path: &std::path::Path,
        max_size: usize,
    ) -> Result<Vec<f32>, OracleError> {
        oracle_operation!("image.read_image_data", cpp {
            cpp_read_image_data(path, max_size)
        })
    }

    pub fn create_image_f64(
        path: &std::path::Path,
        shape: &[i32],
        data: &[f64],
        units: &str,
    ) -> Result<(), OracleError> {
        oracle_operation!("image.create_image_f64", cpp {
            cpp_create_image_f64(path, shape, data, units)
        })
    }

    pub fn read_image_data_f64(
        path: &std::path::Path,
        max_size: usize,
    ) -> Result<Vec<f64>, OracleError> {
        oracle_operation!("image.read_image_data_f64", cpp {
            cpp_read_image_data_f64(path, max_size)
        })
    }

    pub fn create_image_complex32(
        path: &std::path::Path,
        shape: &[i32],
        data: &[Complex32],
        units: &str,
    ) -> Result<(), OracleError> {
        oracle_operation!("image.create_image_complex32", cpp {
            cpp_create_image_complex32(path, shape, data, units)
        })
    }

    pub fn read_image_data_complex32(
        path: &std::path::Path,
        max_size: usize,
    ) -> Result<Vec<Complex32>, OracleError> {
        oracle_operation!("image.read_image_data_complex32", cpp {
            cpp_read_image_data_complex32(path, max_size)
        })
    }

    pub fn create_image_complex64(
        path: &std::path::Path,
        shape: &[i32],
        data: &[Complex64],
        units: &str,
    ) -> Result<(), OracleError> {
        oracle_operation!("image.create_image_complex64", cpp {
            cpp_create_image_complex64(path, shape, data, units)
        })
    }

    pub fn read_image_data_complex64(
        path: &std::path::Path,
        max_size: usize,
    ) -> Result<Vec<Complex64>, OracleError> {
        oracle_operation!("image.read_image_data_complex64", cpp {
            cpp_read_image_data_complex64(path, max_size)
        })
    }

    pub fn read_image_shape(path: &std::path::Path) -> Result<Vec<i32>, OracleError> {
        oracle_operation!("image.read_image_shape", cpp {
            cpp_read_image_shape(path)
        })
    }

    pub fn read_image_units(path: &std::path::Path) -> Result<String, OracleError> {
        oracle_operation!("image.read_image_units", cpp {
            cpp_read_image_units(path)
        })
    }

    pub fn create_temp_image_materialized(
        path: &std::path::Path,
        shape: &[i32],
        data: &[f32],
        units: &str,
        object_name: &str,
        image_type: &str,
    ) -> Result<(), OracleError> {
        oracle_operation!("image.create_temp_image_materialized", cpp {
            cpp_create_temp_image_materialized(path, shape, data, units, object_name, image_type)
        })
    }

    pub fn read_image_coordinate_count(path: &std::path::Path) -> Result<i32, OracleError> {
        oracle_operation!("image.read_image_coordinate_count", cpp {
            cpp_read_image_coordinate_count(path)
        })
    }

    pub fn read_image_default_mask_name(path: &std::path::Path) -> Result<String, OracleError> {
        oracle_operation!("image.read_image_default_mask_name", cpp {
            cpp_read_image_default_mask_name(path)
        })
    }

    pub fn read_image_default_mask(
        path: &std::path::Path,
        max_size: usize,
    ) -> Result<Vec<bool>, OracleError> {
        oracle_operation!("image.read_image_default_mask", cpp {
            cpp_read_image_default_mask(path, max_size)
        })
    }

    pub fn write_polygon_region(
        path: &std::path::Path,
        region_name: &str,
        x: &[f64],
        y: &[f64],
    ) -> Result<(), OracleError> {
        oracle_operation!("image.write_polygon_region", cpp {
            cpp_write_polygon_region(path, region_name, x, y)
        })
    }

    pub fn write_union_region(
        path: &std::path::Path,
        region_name: &str,
        x1: &[f64],
        y1: &[f64],
        x2: &[f64],
        y2: &[f64],
    ) -> Result<(), OracleError> {
        oracle_operation!("image.write_union_region", cpp {
            cpp_write_union_region(path, region_name, x1, y1, x2, y2)
        })
    }

    pub fn write_box_region(
        path: &std::path::Path,
        region_name: &str,
        x0: f64,
        y0: f64,
        x1: f64,
        y1: f64,
    ) -> Result<(), OracleError> {
        oracle_operation!("image.write_box_region", cpp {
            cpp_write_box_region(path, region_name, x0, y0, x1, y1)
        })
    }

    pub fn read_region_class(
        path: &std::path::Path,
        region_name: &str,
    ) -> Result<String, OracleError> {
        oracle_operation!("image.read_region_class", cpp {
            cpp_read_region_class(path, region_name)
        })
    }

    pub fn read_region_names(path: &std::path::Path) -> Result<Vec<String>, OracleError> {
        oracle_operation!("image.read_region_names", cpp {
            cpp_read_region_names(path)
        })
    }

    pub fn write_unsupported_region(
        path: &std::path::Path,
        region_name: &str,
        kind: CppUnsupportedRegionKind,
    ) -> Result<(), OracleError> {
        oracle_operation!("image.write_unsupported_region", cpp {
            cpp_write_unsupported_region(path, region_name, kind)
        })
    }

    pub fn read_region_statistics(
        path: &std::path::Path,
        region_name: &str,
    ) -> Result<CppRegionStatistics, OracleError> {
        oracle_operation!("image.read_region_statistics", cpp {
            cpp_read_region_statistics(path, region_name)
        })
    }

    pub fn write_default_mask(
        path: &std::path::Path,
        mask_name: &str,
        data: &[bool],
    ) -> Result<(), OracleError> {
        oracle_operation!("image.write_default_mask", cpp {
            cpp_write_default_mask(path, mask_name, data)
        })
    }

    pub fn read_image_info_object_name(path: &std::path::Path) -> Result<String, OracleError> {
        oracle_operation!("image.read_image_info_object_name", cpp {
            cpp_read_image_info_object_name(path)
        })
    }

    pub fn read_image_info_type(path: &std::path::Path) -> Result<String, OracleError> {
        oracle_operation!("image.read_image_info_type", cpp {
            cpp_read_image_info_type(path)
        })
    }

    pub fn read_image_slice(
        path: &std::path::Path,
        start: &[i32],
        length: &[i32],
    ) -> Result<Vec<f32>, OracleError> {
        oracle_operation!("image.read_image_slice", cpp {
            cpp_read_image_slice(path, start, length)
        })
    }

    pub fn eval_image_expr_unary(
        path: &std::path::Path,
        op: CppImageExprUnaryOp,
        max_size: usize,
    ) -> Result<Vec<f32>, OracleError> {
        oracle_operation!("image.eval_image_expr_unary", cpp {
            cpp_eval_image_expr_unary(path, op, max_size)
        })
    }

    pub fn eval_image_expr_binary(
        lhs_path: &std::path::Path,
        rhs_path: &std::path::Path,
        op: CppImageExprBinaryOp,
        max_size: usize,
    ) -> Result<Vec<f32>, OracleError> {
        oracle_operation!("image.eval_image_expr_binary", cpp {
            cpp_eval_image_expr_binary(lhs_path, rhs_path, op, max_size)
        })
    }

    pub fn eval_image_expr_scalar(
        path: &std::path::Path,
        scalar: f32,
        op: CppImageExprBinaryOp,
        max_size: usize,
    ) -> Result<Vec<f32>, OracleError> {
        oracle_operation!("image.eval_image_expr_scalar", cpp {
            cpp_eval_image_expr_scalar(path, scalar, op, max_size)
        })
    }

    pub fn eval_image_mask_range(
        path: &std::path::Path,
        lower_cmp: CppImageExprCompareOp,
        lower: f32,
        logical_op: CppMaskLogicalOp,
        upper_cmp: CppImageExprCompareOp,
        upper: f32,
        max_size: usize,
    ) -> Result<Vec<bool>, OracleError> {
        oracle_operation!("image.eval_image_mask_range", cpp {
            cpp_eval_image_mask_range(
                path, lower_cmp, lower, logical_op, upper_cmp, upper, max_size,
            )
        })
    }

    pub fn eval_image_expr_closeout_slice(
        path: &std::path::Path,
        start: &[i32],
        length: &[i32],
    ) -> Result<Vec<f32>, OracleError> {
        oracle_operation!("image.eval_image_expr_closeout_slice", cpp {
            cpp_eval_image_expr_closeout_slice(path, start, length)
        })
    }

    pub fn eval_lel_expr(expr: &str, max_size: usize) -> Result<(Vec<f32>, Vec<i32>), OracleError> {
        oracle_operation!("image.eval_lel_expr", cpp {
            cpp_eval_lel_expr(expr, max_size)
        })
    }

    pub fn profile_lel_scalar_expr(expr: &str, passes: usize) -> Result<[f64; 3], OracleError> {
        oracle_operation!("image.profile_lel_scalar_expr", cpp {
            cpp_profile_lel_scalar_expr(expr, passes)
        })
    }

    pub fn eval_lel_expr_mask(
        expr: &str,
        max_size: usize,
    ) -> Result<(Vec<bool>, Vec<i32>), OracleError> {
        oracle_operation!("image.eval_lel_expr_mask", cpp {
            cpp_eval_lel_expr_mask(expr, max_size)
        })
    }

    pub fn save_lel_expr_file(expr: &str, save_path: &std::path::Path) -> Result<(), OracleError> {
        oracle_operation!("image.save_lel_expr_file", cpp {
            cpp_save_lel_expr_file(expr, save_path)
        })
    }

    pub fn open_lel_expr_file(
        path: &std::path::Path,
        max_size: usize,
    ) -> Result<(Vec<f32>, Vec<i32>), OracleError> {
        oracle_operation!("image.open_lel_expr_file", cpp {
            cpp_open_lel_expr_file(path, max_size)
        })
    }

    pub fn bench_image_plane_by_plane(
        path: &std::path::Path,
        shape: &[i32],
        tile: &[i32],
        max_cache_mib: i32,
    ) -> Result<(f64, f64, f64), OracleError> {
        oracle_operation!("image.bench_image_plane_by_plane", cpp {
            cpp_bench_image_plane_by_plane(path, shape, tile, max_cache_mib)
        })
    }

    pub fn bench_image_spectrum_by_spectrum(
        path: &std::path::Path,
        shape: &[i32],
        tile: &[i32],
        max_cache_mib: i32,
    ) -> Result<(f64, f64, f64), OracleError> {
        oracle_operation!("image.bench_image_spectrum_by_spectrum", cpp {
            cpp_bench_image_spectrum_by_spectrum(path, shape, tile, max_cache_mib)
        })
    }

    pub fn bench_image_plane_by_plane_complex(
        path: &std::path::Path,
        shape: &[i32],
        tile: &[i32],
        max_cache_mib: i32,
    ) -> Result<(f64, f64, f64), OracleError> {
        oracle_operation!("image.bench_image_plane_by_plane_complex", cpp {
            cpp_bench_image_plane_by_plane_complex(path, shape, tile, max_cache_mib)
        })
    }
}

/// A C++ casacore image held open between reads, as a viewer holding an
/// image open does.
///
/// The image is opened with `TableLock::UserLocking`. Each
/// [`read`](Self::read) takes a read lock, reads every pixel and the default
/// mask, and releases the lock without closing the image. A writer that
/// replaces the image's directory under it is tested against this reader:
/// what it reads after the replacement shows whether it still sees one whole
/// image. Run it in another process than the writer, as `fcntl` locks belong
/// to a process.
pub struct HeldCppImageReader {
    #[cfg(has_casacore_cpp)]
    handle: Option<CppHeldImageReaderHandle>,
}

/// What a [`HeldCppImageReader`] read.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HeldImageRead {
    /// The sum of every pixel.
    pub sum: f64,
    /// The pixel count.
    pub values: u64,
    /// The pixels the default mask leaves valid; every pixel without one.
    pub valid: u64,
}

#[cfg_attr(not(has_casacore_cpp), allow(unused_variables))]
impl HeldCppImageReader {
    /// Open the `PagedImage<Float>` at `path` without taking a lock.
    pub fn open(path: &std::path::Path) -> Result<Self, OracleError> {
        oracle_operation!("image.held_reader_open", cpp {
            cpp_held_image_reader_open(path)
                .map(|handle| Self {
                    handle: Some(handle),
                })
        })
    }

    /// Take a read lock, read the pixels and default mask, and release the
    /// lock, keeping the image open.
    pub fn read(&mut self) -> Result<HeldImageRead, OracleError> {
        oracle_operation!("image.held_reader_read", cpp {
            let handle = self.handle.as_mut().expect("an open reader");
            cpp_held_image_reader_read(handle)
                .map(|(sum, values, valid)| HeldImageRead { sum, values, valid })
        })
    }
    /// Take a read lock, read only pixels without opening the default mask, and
    /// release the lock, keeping the image open.
    pub fn read_pixels_only(&mut self) -> Result<(f64, u64), OracleError> {
        oracle_operation!("image.held_reader_read_pixels_only", cpp {
            let handle = self.handle.as_mut().expect("an open reader");
            cpp_held_image_reader_read_pixels_only(handle)
        })
    }
}

impl Drop for HeldCppImageReader {
    fn drop(&mut self) {
        #[cfg(has_casacore_cpp)]
        if let Some(handle) = self.handle.take() {
            let _guard = crate::oracle_runtime::CasacoreOracleRuntime::lock_operation(
                "image.held_reader_close",
            );
            cpp_held_image_reader_close(handle);
        }
    }
}
