// SPDX-License-Identifier: LGPL-3.0-or-later
//! Private raw declarations for the casacore C++ oracle shims.
#![allow(dead_code)]

/// Path-only table fixtures all have the same ABI. Keep each symbol next
/// to its fixture ID, including cases where byte orders share a verifier.
#[cfg(has_casacore_cpp)]
macro_rules! table_entry {
    (-) => {
        None
    };
    ($name:ident) => {{
        unsafe extern "C" {
            fn $name(path: *const std::ffi::c_char, out_error: *mut *mut std::ffi::c_char) -> i32;
        }
        Some($name)
    }};
}
#[cfg(has_casacore_cpp)]
pub(crate) use table_entry;

unsafe extern "C" {
    pub(crate) fn cpp_table_free_error(ptr: *mut std::ffi::c_char);
    pub(crate) fn cpp_table_delete(
        path: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_table_lock_read_relock(
        path: *const std::ffi::c_char,
        out_rows: *mut u64,
        out_columns: *mut u32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_table_keyword_table_name(
        path: *const std::ffi::c_char,
        column: *const std::ffi::c_char,
        keyword: *const std::ffi::c_char,
        buf: *mut std::ffi::c_char,
        bufsize: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_table_keyword_double_array(
        path: *const std::ffi::c_char,
        keyword: *const std::ffi::c_char,
        shape: *mut i64,
        max_ndim: i32,
        out_ndim: *mut i32,
        values: *mut f64,
        max_values: i64,
        out_count: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_table_column_manager_name(
        path: *const std::ffi::c_char,
        column: *const std::ffi::c_char,
        buf: *mut std::ffi::c_char,
        bufsize: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_table_held_reader_open(
        path: *const std::ffi::c_char,
        rows_to_keep: *const u64,
        out_reader: *mut *mut std::ffi::c_void,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_table_held_reader_read_int(
        reader: *mut std::ffi::c_void,
        keyword: *const std::ffi::c_char,
        out_value: *mut i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_table_held_reader_close(reader: *mut std::ffi::c_void);
    pub(crate) fn cpp_image_held_reader_open(
        path: *const std::ffi::c_char,
        out_reader: *mut *mut std::ffi::c_void,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_image_held_reader_read(
        reader: *mut std::ffi::c_void,
        out_sum: *mut f64,
        out_values: *mut i64,
        out_valid: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_image_held_reader_read_pixels_only(
        reader: *mut std::ffi::c_void,
        out_sum: *mut f64,
        out_values: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_image_held_reader_close(reader: *mut std::ffi::c_void);
    #[link_name = "cpp_columns_index_time_lookups"]
    pub(crate) fn ffi_columns_index_time_lookups(
        path: *const std::ffi::c_char,
        key_value: i32,
        nqueries: u64,
        out_elapsed_ns: *mut u64,
        out_match_count: *mut u64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    // --- Stream 1 interop additions ---

    pub(crate) fn cpp_table_write_ssm_long_strings_by_column(
        path: *const std::ffi::c_char,
        big_endian: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_table_update_ssm_long_strings(
        path: *const std::ffi::c_char,
        repeat: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_table_append_ssm_index_rows(
        path: *const std::ffi::c_char,
        count: u32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_table_ssm_statistics(
        path: *const std::ffi::c_char,
        out_statistics: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    pub(crate) fn cpp_vararray_bench_write_read(
        path: *const std::ffi::c_char,
        nrows: u64,
        out_write_ns: *mut u64,
        out_read_ns: *mut u64,
        out_total_elems: *mut u64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    #[link_name = "cpp_set_algebra_bench"]
    pub(crate) fn ffi_set_algebra_bench(
        path: *const std::ffi::c_char,
        nrows: u64,
        split_a: u64,
        split_b: u64,
        out_union_ns: *mut u64,
        out_intersection_ns: *mut u64,
        out_difference_ns: *mut u64,
        out_union_rows: *mut u64,
        out_intersection_rows: *mut u64,
        out_difference_rows: *mut u64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    #[link_name = "cpp_copy_rows_bench"]
    pub(crate) fn ffi_copy_rows_bench(
        dir: *const std::ffi::c_char,
        nrows: u64,
        out_ns: *mut u64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    #[link_name = "cpp_cell_slice_bench"]
    pub(crate) fn ffi_cell_slice_bench(
        path: *const std::ffi::c_char,
        nrows: u64,
        dim0: i64,
        dim1: i64,
        slice_start0: i64,
        slice_start1: i64,
        slice_end0: i64,
        slice_end1: i64,
        out_write_ns: *mut u64,
        out_slice_ns: *mut u64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    #[link_name = "cpp_bulk_scalar_io_bench"]
    pub(crate) fn ffi_bulk_scalar_io_bench(
        path: *const std::ffi::c_char,
        nrows: u64,
        out_write_ns: *mut u64,
        out_read_ns: *mut u64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    #[link_name = "cpp_deep_copy_bench"]
    pub(crate) fn ffi_deep_copy_bench(
        dir: *const std::ffi::c_char,
        nrows: u64,
        out_write_ns: *mut u64,
        out_copy_ns: *mut u64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    pub(crate) fn casacore_cpp_aipsio_encode(
        primitive: u8,
        is_array: u8,
        byte_order: u8,
        payload_ptr: *const u8,
        payload_len: usize,
        offsets_ptr: *const u32,
        offsets_len: usize,
        out_wire_ptr: *mut *mut u8,
        out_wire_len: *mut usize,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    pub(crate) fn casacore_cpp_aipsio_decode(
        primitive: u8,
        is_array: u8,
        byte_order: u8,
        wire_ptr: *const u8,
        wire_len: usize,
        out_payload_ptr: *mut *mut u8,
        out_payload_len: *mut usize,
        out_offsets_ptr: *mut *mut u32,
        out_offsets_len: *mut usize,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    pub(crate) fn casacore_cpp_aipsio_free_bytes(ptr: *mut u8);
    pub(crate) fn casacore_cpp_aipsio_free_offsets(ptr: *mut u32);
    pub(crate) fn casacore_cpp_aipsio_free_error(ptr: *mut std::ffi::c_char);

    // ── TaQL interop shim ──
    pub(crate) fn cpp_taql_write_simple_fixture(
        path: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_taql_write_array_fixture(
        path: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_taql_write_varshape_fixture(
        path: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_taql_query(
        table_path: *const std::ffi::c_char,
        query: *const std::ffi::c_char,
        out_result: *mut *mut std::ffi::c_char,
        out_nrow: *mut u64,
        out_ncol: *mut u64,
        out_elapsed_ns: *mut u64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_taql_free_result(ptr: *mut std::ffi::c_char);

    // PagedImage shim
    pub(crate) fn cpp_create_pagedimage_float(
        path: *const std::ffi::c_char,
        shape: *const i32,
        ndim: i32,
        data: *const f32,
        ndata: i64,
        units: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_create_pagedimage_float_tiled(
        path: *const std::ffi::c_char,
        shape: *const i32,
        tile: *const i32,
        ndim: i32,
        data: *const f32,
        ndata: i64,
        units: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_create_tempimage_float_materialized(
        path: *const std::ffi::c_char,
        shape: *const i32,
        ndim: i32,
        data: *const f32,
        ndata: i64,
        units: *const std::ffi::c_char,
        object_name: *const std::ffi::c_char,
        image_type: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_float(
        path: *const std::ffi::c_char,
        data_out: *mut f32,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_create_pagedimage_double(
        path: *const std::ffi::c_char,
        shape: *const i32,
        ndim: i32,
        data: *const f64,
        ndata: i64,
        units: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_double(
        path: *const std::ffi::c_char,
        data_out: *mut f64,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_create_pagedimage_complex32(
        path: *const std::ffi::c_char,
        shape: *const i32,
        ndim: i32,
        data: *const f32,
        ncomplex: i64,
        units: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_complex32(
        path: *const std::ffi::c_char,
        data_out: *mut f32,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_create_pagedimage_complex64(
        path: *const std::ffi::c_char,
        shape: *const i32,
        ndim: i32,
        data: *const f64,
        ncomplex: i64,
        units: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_complex64(
        path: *const std::ffi::c_char,
        data_out: *mut f64,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_shape(
        path: *const std::ffi::c_char,
        shape_out: *mut i32,
        max_ndim: i32,
        ndim_out: *mut i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_units(
        path: *const std::ffi::c_char,
        buf: *mut std::ffi::c_char,
        bufsize: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_coordinate_count(
        path: *const std::ffi::c_char,
        count_out: *mut i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_default_mask_name(
        path: *const std::ffi::c_char,
        buf: *mut std::ffi::c_char,
        bufsize: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_default_mask(
        path: *const std::ffi::c_char,
        data_out: *mut u8,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    #[link_name = "cpp_write_polygon_region"]
    pub(crate) fn ffi_cpp_write_polygon_region(
        path: *const std::ffi::c_char,
        region_name: *const std::ffi::c_char,
        x: *const f64,
        y: *const f64,
        nvertices: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    #[link_name = "cpp_write_union_region"]
    pub(crate) fn ffi_cpp_write_union_region(
        path: *const std::ffi::c_char,
        region_name: *const std::ffi::c_char,
        x1: *const f64,
        y1: *const f64,
        nvertices1: i32,
        x2: *const f64,
        y2: *const f64,
        nvertices2: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    #[link_name = "cpp_write_box_region"]
    pub(crate) fn ffi_cpp_write_box_region(
        path: *const std::ffi::c_char,
        region_name: *const std::ffi::c_char,
        x0: f64,
        y0: f64,
        x1: f64,
        y1: f64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    #[link_name = "cpp_read_region_class"]
    pub(crate) fn ffi_cpp_read_region_class(
        path: *const std::ffi::c_char,
        region_name: *const std::ffi::c_char,
        buf: *mut std::ffi::c_char,
        bufsize: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    #[link_name = "cpp_read_region_names"]
    pub(crate) fn ffi_cpp_read_region_names(
        path: *const std::ffi::c_char,
        buf: *mut std::ffi::c_char,
        bufsize: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    #[link_name = "cpp_write_unsupported_region"]
    pub(crate) fn ffi_cpp_write_unsupported_region(
        path: *const std::ffi::c_char,
        region_name: *const std::ffi::c_char,
        kind: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    #[link_name = "cpp_read_region_statistics"]
    pub(crate) fn ffi_cpp_read_region_statistics(
        path: *const std::ffi::c_char,
        region_name: *const std::ffi::c_char,
        stats_out: *mut f64,
        nstats: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    #[link_name = "cpp_write_default_mask"]
    pub(crate) fn ffi_cpp_write_default_mask(
        path: *const std::ffi::c_char,
        mask_name: *const std::ffi::c_char,
        data: *const u8,
        ndata: i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_imageinfo_object_name(
        path: *const std::ffi::c_char,
        buf: *mut std::ffi::c_char,
        bufsize: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_imageinfo_type(
        path: *const std::ffi::c_char,
        buf: *mut std::ffi::c_char,
        bufsize: i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_read_pagedimage_slice(
        path: *const std::ffi::c_char,
        start: *const i32,
        length: *const i32,
        ndim: i32,
        data_out: *mut f32,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_eval_pagedimage_float_unary_expr(
        path: *const std::ffi::c_char,
        op: i32,
        data_out: *mut f32,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_eval_pagedimage_float_binary_expr(
        lhs_path: *const std::ffi::c_char,
        rhs_path: *const std::ffi::c_char,
        op: i32,
        data_out: *mut f32,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_eval_pagedimage_float_scalar_expr(
        path: *const std::ffi::c_char,
        scalar: f32,
        op: i32,
        data_out: *mut f32,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_eval_pagedimage_float_range_mask_expr(
        path: *const std::ffi::c_char,
        lower_cmp: i32,
        lower: f32,
        logical_op: i32,
        upper_cmp: i32,
        upper: f32,
        data_out: *mut u8,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_eval_pagedimage_float_closeout_expr_slice(
        path: *const std::ffi::c_char,
        start: *const i32,
        length: *const i32,
        ndim: i32,
        data_out: *mut f32,
        max_size: i64,
        nread_out: *mut i64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_eval_lel_expr_float(
        expr: *const std::ffi::c_char,
        data_out: *mut f32,
        max_size: i64,
        nread_out: *mut i64,
        shape_out: *mut i32,
        max_ndim: i32,
        ndim_out: *mut i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_profile_lel_scalar_expr_float(
        expr: *const std::ffi::c_char,
        passes: i32,
        timings_out: *mut f64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_eval_lel_expr_bool(
        expr: *const std::ffi::c_char,
        data_out: *mut u8,
        max_size: i64,
        nread_out: *mut i64,
        shape_out: *mut i32,
        max_ndim: i32,
        ndim_out: *mut i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_save_lel_expr(
        expr: *const std::ffi::c_char,
        save_path: *const std::ffi::c_char,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
    pub(crate) fn cpp_open_lel_expr_float(
        path: *const std::ffi::c_char,
        data_out: *mut f32,
        max_size: i64,
        nread_out: *mut i64,
        shape_out: *mut i32,
        max_ndim: i32,
        ndim_out: *mut i32,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    pub(crate) fn cpp_bench_plane_by_plane(
        path: *const std::ffi::c_char,
        shape: *const i32,
        tile: *const i32,
        ndim: i32,
        max_cache_mib: i32,
        timings_out: *mut f64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    pub(crate) fn cpp_bench_spectrum_by_spectrum(
        path: *const std::ffi::c_char,
        shape: *const i32,
        tile: *const i32,
        ndim: i32,
        max_cache_mib: i32,
        timings_out: *mut f64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;

    pub(crate) fn cpp_bench_plane_by_plane_complex(
        path: *const std::ffi::c_char,
        shape: *const i32,
        tile: *const i32,
        ndim: i32,
        max_cache_mib: i32,
        timings_out: *mut f64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
}
