// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_fft::{Fft2, FftScalar};
use num_complex::Complex;

#[test]
fn complex_fft_maps_an_origin_impulse_to_a_constant_spectrum() {
    fn check<T: FftScalar + PartialEq + std::fmt::Debug>(impulse: Complex<T>, scaled: Complex<T>) {
        let mut fft = Fft2::<T>::with_threads([3, 4], 2)
            .unwrap()
            .with_estimated_plan();
        let mut plane = [Complex::default(); 12];
        plane[0] = impulse;
        fft.transform(&mut plane, false).unwrap();
        assert_eq!(plane, [impulse; 12]);
        fft.transform(&mut plane, true).unwrap();
        let mut expected = [Complex::default(); 12];
        expected[0] = scaled;
        assert_eq!(plane, expected);
    }

    check::<f32>(Complex::new(2.0, -1.0), Complex::new(24.0, -12.0));
    check::<f64>(Complex::new(2.0, -1.0), Complex::new(24.0, -12.0));
}

#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
mod plan_memory;
