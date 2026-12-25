// SPDX-License-Identifier: LGPL-3.0-or-later
#![cfg(feature = "cpp-interop-tests")]

use casa_test_support::{AipsIoCrossError, primitive_cross_check_values, run_aipsio_cross_matrix};

#[test]
fn primitive_aipsio_rust_cpp_cross_matrix() {
    match run_aipsio_cross_matrix(&primitive_cross_check_values()) {
        Ok(()) => {}
        Err(error @ AipsIoCrossError::CppUnavailable) => {
            eprintln!("skipping C++ AipsIO cross-matrix test: {error}");
        }
        Err(error) => panic!("cross-matrix failed: {error}"),
    }
}
