// SPDX-License-Identifier: LGPL-3.0-or-later
//! SimplePBConvFunc: one common telescope beam, fine FFT sampling,
//! last-frequency scaling and integral normalization over the cropped plane.
use super::{
    MosaicPb, MosaicRules, MosaicWindow,
    cells::FrequencyCells,
    frequency_cell_bytes,
    screen::{PairLattices, trim_ring_support},
};
use crate::convolution::{DenseCell, ImageCorrection, MuellerRouting};
use crate::dense::{OversampledPlane, dense_cell, dense_cell_bytes};
use crate::error::OperatorError;
use crate::fft::PlaneFft;
use crate::geometry::{CellLocation, next_larger_even_composite};
use crate::{GridGeometry, PolarizationRouting};
use casa_numerics::PrimaryBeam;
use num_complex::Complex32;

struct Layout {
    side: usize,
    crop: usize,
    sampling: u16,
    increments_deg: [f64; 2],
    windows: Vec<FrequencyCells>,
    cells: usize,
}

impl Layout {
    fn new(
        geometry: &GridGeometry,
        windows: &[MosaicWindow],
        rules: MosaicRules,
    ) -> Result<Self, OperatorError> {
        let image = geometry.image();
        let [nx, ny] = image.shape;
        let largest = nx.max(ny);
        let sampling = MosaicPb::simple_oversampling(image.shape);
        // CompositeNumber::nextLargerEven is strictly larger, including
        // when the requested size is already an even composite.
        let side = next_larger_even_composite(largest / 2 * 2 * 2 * usize::from(sampling) + 1);
        let crop = side / 8 / 2 * 2;
        let increments_deg = std::array::from_fn(|axis| {
            (image.increment_rad[axis] * 2. * f64::from(sampling) * image.shape[axis] as f64
                / side as f64)
                .to_degrees()
        });
        let mut cells = 0;
        let windows = windows
            .iter()
            .map(|window| {
                let window = FrequencyCells::new(rules, window, cells)?;
                cells += window.frequencies_hz.len();
                Ok(window)
            })
            .collect::<Result<Vec<_>, OperatorError>>()?;
        if windows.is_empty() || crop < 2 {
            return Err(invalid(
                "a simple mosaic needs windows and a usable image extent",
            ));
        }
        Ok(Self {
            side,
            crop,
            sampling,
            increments_deg,
            windows,
            cells,
        })
    }
}

/// First-stage common-beam convolution planes, admitted before allocation.
pub struct SimpleMosaicScreens {
    layout: Layout,
    planes: Vec<Vec<PairLattices>>,
    support: Vec<usize>,
    imaging_support: Vec<usize>,
    grid: [usize; 2],
    mueller: MuellerRouting,
}

impl MosaicPb {
    /// Fourier oversampling used by legacy SimplePBConvFunc on this image.
    pub fn simple_oversampling([nx, ny]: [usize; 2]) -> u16 {
        let largest = nx.max(ny);
        if largest < 50 {
            100
        } else {
            5000_usize.div_ceil(largest) as u16
        }
    }

    /// Peak bytes to construct SimplePBConvFunc's common-beam screens.
    /// Includes the Float FFT plane and planning, retained cropped planes,
    /// frequency scaling scratch, the voltage table and routing.
    pub fn simple_screens_bytes(
        geometry: &GridGeometry,
        windows: &[MosaicWindow],
    ) -> Result<u64, OperatorError> {
        Self::simple_bytes(geometry, windows, MosaicRules::Simulator)
    }

    /// Screen admission for the imager's common-beam frequency cells.
    pub fn simple_imaging_bytes(
        geometry: &GridGeometry,
        windows: &[MosaicWindow],
    ) -> Result<u64, OperatorError> {
        Self::simple_bytes(geometry, windows, MosaicRules::Tclean)
    }

    fn simple_bytes(
        geometry: &GridGeometry,
        windows: &[MosaicWindow],
        rules: MosaicRules,
    ) -> Result<u64, OperatorError> {
        let layout = Layout::new(geometry, windows, rules)?;
        let pixels = layout.side * layout.side;
        let max_ring_len = layout.crop / usize::from(layout.sampling) + 1;
        Ok((pixels * size_of::<Complex32>()
            + (layout.cells + 2) * 2 * layout.crop * layout.crop * size_of::<Complex32>()
            + layout.windows.len() * (size_of::<Vec<PairLattices>>() + 2 * size_of::<usize>())
            + layout.cells * size_of::<PairLattices>()
            + 2 * max_ring_len * size_of::<f64>()) as u64
            + casa_fft::planning_bytes::<f32>(pixels)
            + casa_numerics::BeamPattern::BYTES
            + frequency_cell_bytes(&layout.windows)
            + MuellerRouting::MAXIMUM_BYTES)
    }

    /// Construct the simulator's SimplePBConvFunc planes, for telescopes
    /// whose default common beam supplies every antenna's response.
    pub fn simple_screens(
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        beam: PrimaryBeam,
        windows: &[MosaicWindow],
    ) -> Result<SimpleMosaicScreens, OperatorError> {
        Self::simple_pattern_screens(geometry, polarization, &beam.pattern(), windows)
    }

    /// Construct common-beam planes from an already tabulated voltage curve.
    pub fn simple_pattern_screens(
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        pattern: &casa_numerics::BeamPattern,
        windows: &[MosaicWindow],
    ) -> Result<SimpleMosaicScreens, OperatorError> {
        Self::simple_shifted_pattern_screens(geometry, polarization, pattern, windows, [0.; 2])
    }

    /// Construct the common-beam screens with the beam displaced from the
    /// Fourier screen centre along the image's two axes, in degrees.
    pub fn simple_shifted_pattern_screens(
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        pattern: &casa_numerics::BeamPattern,
        windows: &[MosaicWindow],
        offset_deg: [f64; 2],
    ) -> Result<SimpleMosaicScreens, OperatorError> {
        Self::simple_radial(
            geometry,
            polarization,
            pattern,
            windows,
            offset_deg,
            MosaicRules::Simulator,
        )
    }

    /// TransformMachines2 common-beam screens with imaging frequency selection.
    pub fn simple_imaging_screens(
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        beam: PrimaryBeam,
        windows: &[MosaicWindow],
    ) -> Result<SimpleMosaicScreens, OperatorError> {
        Self::simple_radial(
            geometry,
            polarization,
            &beam.pattern(),
            windows,
            [0.; 2],
            MosaicRules::Tclean,
        )
    }

    fn simple_radial(
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        pattern: &casa_numerics::BeamPattern,
        windows: &[MosaicWindow],
        offset_deg: [f64; 2],
        rules: MosaicRules,
    ) -> Result<SimpleMosaicScreens, OperatorError> {
        Self::simple_planes(
            geometry,
            polarization,
            Layout::new(geometry, windows, rules)?,
            |plane, side, increments, last, _window, weight| {
                let at = pattern.at_frequency(last);
                let centre = side / 2;
                for y in 0..side {
                    let ry =
                        ((y as f64 - centre as f64) * increments[1] - offset_deg[1]).powi(2) as f32;
                    for x in 0..side {
                        let rx = ((x as f64 - centre as f64) * increments[0] - offset_deg[0])
                            .powi(2) as f32;
                        let radius = (f64::from((rx + ry).sqrt()) * 60. * last / 1e9) as f32;
                        let power = at.power(f64::from(radius));
                        plane[y * side + x] =
                            Complex32::new(if weight { power * power } else { power }, 0.);
                    }
                }
                Ok(())
            },
        )
    }

    /// Construct common-beam planes from sampled two-dimensional responses.
    ///
    /// `fill` receives the centred square plane, its side, angular increments
    /// in degrees, frequency in Hz, spectral-window ID, and whether it is
    /// the noise-weight plane.
    /// It writes the power response, or its noise covariance for a weight
    /// plane. Frequency scaling, support and integral normalization follow
    /// the same SimplePBConvFunc path as radial telescope patterns.
    ///
    /// # Errors
    /// Invalid image/window geometry, a sampling failure, or FFT failure.
    pub fn simple_sampled_screens(
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        windows: &[MosaicWindow],
        fill: impl FnMut(&mut [Complex32], usize, [f64; 2], f64, u32, bool) -> Result<(), OperatorError>,
    ) -> Result<SimpleMosaicScreens, OperatorError> {
        Self::simple_planes(
            geometry,
            polarization,
            Layout::new(geometry, windows, MosaicRules::Simulator)?,
            fill,
        )
    }

    fn simple_planes(
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        layout: Layout,
        mut fill: impl FnMut(
            &mut [Complex32],
            usize,
            [f64; 2],
            f64,
            u32,
            bool,
        ) -> Result<(), OperatorError>,
    ) -> Result<SimpleMosaicScreens, OperatorError> {
        let mut fft = PlaneFft::<f32>::new([layout.side; 2], false)?;
        let mut plane = vec![Complex32::default(); layout.side * layout.side];
        let mut planes = Vec::with_capacity(layout.windows.len());
        let mut support = Vec::with_capacity(layout.windows.len());
        let mut imaging_support = Vec::with_capacity(layout.windows.len());
        for window in &layout.windows {
            let last = *window.frequencies_hz.last().expect("a nonempty beam axis");
            let mut transform = |weight: bool| {
                fill(
                    &mut plane,
                    layout.side,
                    layout.increments_deg,
                    last,
                    window.spectral_window,
                    weight,
                )?;
                fft.transform(&mut plane, false)?;
                Ok::<_, OperatorError>(crop(&plane, layout.side, layout.crop))
            };
            let imaging = transform(false)?;
            let weight = transform(true)?;
            let lattices: Vec<_> = window
                .frequencies_hz
                .iter()
                .map(|frequency| PairLattices {
                    imaging: scale_frequency(&imaging, layout.crop, frequency / last),
                    weight: scale_frequency(&weight, layout.crop, frequency / last),
                })
                .collect();
            let weight_half = find_support(
                &lattices.last().expect("a beam cell").weight,
                layout.crop,
                usize::from(layout.sampling),
            )?;
            support.push(weight_half);
            imaging_support.push(simple_imaging_support(
                &lattices.last().expect("a beam cell").imaging,
                layout.crop,
                layout.sampling,
                weight_half,
            ));
            planes.push(lattices);
        }
        Ok(SimpleMosaicScreens {
            layout,
            planes,
            support,
            imaging_support,
            grid: geometry.grid_shape(),
            mueller: MuellerRouting::scalar_for(polarization),
        })
    }
}

impl SimpleMosaicScreens {
    /// Bytes allocated beside these planes while producing the retained cells.
    /// Weight cells hold the full `support`; imaging cells hold their trimmed
    /// support, saving
    /// `cells * fine_rows² * ((2w+1)² - (2i+1)²) * 8` bytes.
    #[must_use]
    pub fn kernel_bytes(&self) -> u64 {
        let sampling = self.layout.sampling;
        let half = *self.support.iter().max().expect("a window") as u16;
        let imaging_half = *self.imaging_support.iter().max().expect("a window") as u16;
        let cells = self.layout.cells as u64
            * (dense_cell_bytes(1, sampling, [imaging_half; 2])
                + dense_cell_bytes(1, sampling, [half; 2]));
        let crop = self
            .layout
            .crop
            .min(2 * (usize::from(half) + 2) * usize::from(sampling));
        cells
            + (2 * self.layout.cells * size_of::<DenseCell>()
                + 2 * crop * crop * size_of::<Complex32>()) as u64
            + ImageCorrection::bytes(self.grid)
    }

    /// Crop, normalize by the full fine-plane integral and pack dense cells
    /// (imaging at its trimmed half-support, weight at the full support).
    pub fn finish(self) -> Result<MosaicPb, OperatorError> {
        let sampling = self.layout.sampling;
        let half = u16::try_from(*self.support.iter().max().expect("a window"))
            .map_err(|_| invalid("simple mosaic support exceeds u16"))?;
        let imaging_half = u16::try_from(*self.imaging_support.iter().max().expect("a window"))
            .map_err(|_| invalid("simple mosaic imaging support exceeds u16"))?;
        let side = self
            .layout
            .crop
            .min(2 * (usize::from(half) + 2) * usize::from(sampling));
        let mut imaging = Vec::with_capacity(self.layout.cells);
        let mut weight = Vec::with_capacity(self.layout.cells);
        for window in self.planes {
            for pair in window {
                let mut first = crop(&pair.imaging, self.layout.crop, side);
                let mut second = crop(&pair.weight, self.layout.crop, side);
                let integral = first.iter().map(|v| f64::from(v.re)).sum::<f64>()
                    / f64::from(sampling).powi(2);
                if !integral.is_finite() || integral <= 0. {
                    return Err(invalid(
                        "simple mosaic convolution integral is not positive",
                    ));
                }
                let factor = (1. / integral) as f32;
                first
                    .iter_mut()
                    .chain(&mut second)
                    .for_each(|v| *v *= factor);
                let cell = |values: &[Complex32], support: u16| {
                    dense_cell(
                        &[OversampledPlane {
                            values,
                            side,
                            centre: [side / 2; 2],
                            sampling,
                        }],
                        [support; 2],
                    )
                };
                imaging.push(cell(&first, imaging_half));
                weight.push(cell(&second, half));
            }
        }
        Ok(MosaicPb {
            bounded_pointings: false,
            dishes: 1,
            windows: self.layout.windows,
            cells_per_plane: self.layout.cells,
            imaging,
            weight,
            conjugate: Vec::new(),
            max_half_support: half,
            conv_size: self.layout.side,
            mueller: self.mueller,
            correction: ImageCorrection::mosaic_sinc(self.grid, sampling),
        })
    }
}

fn crop(values: &[Complex32], old: usize, new: usize) -> Vec<Complex32> {
    let start = (old - new) / 2;
    (start..start + new)
        .flat_map(|y| {
            values[y * old + start..y * old + start + new]
                .iter()
                .copied()
        })
        .collect()
}

fn scale_frequency(values: &[Complex32], side: usize, ratio: f64) -> Vec<Complex32> {
    let centre = side / 2;
    let mut result = vec![Complex32::default(); values.len()];
    for y in 0..side {
        let sy = (y as f64 - centre as f64) * 2. / ratio + centre as f64;
        let low = sy.floor();
        if low < 0. || sy.ceil() >= side as f64 {
            continue;
        }
        let iy = if sy > low + 0.5 { sy.ceil() } else { low } as usize;
        for x in 0..side {
            let sx = ((x as f64 - centre as f64) * 2. / ratio).trunc() + centre as f64;
            if sx >= 0. && sx < side as f64 {
                result[y * side + x] = values[iy * side + sx as usize];
            }
        }
    }
    result
}

/// Trim a `SimplePBConvFunc` window's imaging half-support across every
/// fine-offset tile of its oversampled plane using the same `1e-6` full-sky
/// Parseval L2 and L1 criterion as `HetArrayConvFunc`.
fn simple_imaging_support(
    plane: &[Complex32],
    crop_side: usize,
    sampling: u16,
    weight_half: usize,
) -> usize {
    let step = usize::from(sampling);
    let fine_margin = usize::from(CellLocation::fine_centre(sampling));
    let max_h = crop_side
        .min(2 * (weight_half + 2) * step)
        .checked_div(2)
        .map_or(0, |mid| mid.saturating_sub(fine_margin) / step)
        .min(weight_half);
    if max_h <= 1 {
        return weight_half;
    }
    let centre = (crop_side / 2) as isize;
    let rows = CellLocation::fine_rows(sampling);
    let half_off = i64::from(CellLocation::fine_centre(sampling));
    let mut ring_l2 = vec![0.0_f64; max_h + 1];
    let mut ring_l1 = vec![0.0_f64; max_h + 1];
    let mut kept = 1_usize;
    for oy in 0..rows {
        let off_y = (oy as i64 - half_off) as isize;
        for ox in 0..rows {
            let off_x = (ox as i64 - half_off) as isize;
            ring_l2.fill(0.0);
            ring_l1.fill(0.0);
            let mut ref_sum = 0.0_f64;
            for ky in -(max_h as isize)..=max_h as isize {
                let sy = (centre + ky * step as isize + off_y) as usize;
                let ay = ky.unsigned_abs();
                let row = sy * crop_side;
                for kx in -(max_h as isize)..=max_h as isize {
                    let sx = (centre + kx * step as isize + off_x) as usize;
                    let r = ay.max(kx.unsigned_abs());
                    let value = plane[row + sx];
                    let re = f64::from(value.re);
                    let im = f64::from(value.im);
                    let n2 = re * re + im * im;
                    ring_l2[r] += n2;
                    ring_l1[r] += n2.sqrt();
                    ref_sum += re;
                }
            }
            kept = kept.max(trim_ring_support(&ring_l2, &ring_l1, ref_sum, false));
            if kept == max_h {
                return max_h;
            }
        }
    }
    kept
}

fn find_support(
    values: &[Complex32],
    side: usize,
    sampling: usize,
) -> Result<usize, OperatorError> {
    let maximum = values.iter().map(|v| v.norm()).fold(0_f32, f32::max);
    let minimum = values
        .iter()
        .map(|v| v.norm())
        .fold(f32::INFINITY, f32::min);
    let centre = side / 2;
    let mut trial = (1..centre.saturating_sub(1))
        .rev()
        .find(|t| values[(centre - t) * side + centre - t].norm() > 1e-3 * maximum)
        .map(|t| (2. * f64::from((t * t) as f32)).sqrt() as usize);
    if trial.is_none() && maximum - minimum <= 1e-3 * maximum {
        return Err(invalid("simple mosaic convolution has zero support"));
    }
    if trial.is_none_or(|value| value < 5 * sampling) {
        trial = Some(if side > 10 * sampling {
            5 * sampling
        } else {
            centre
                .checked_sub(4 * sampling)
                .ok_or(invalid("simple mosaic screen is too small"))?
        });
    }
    Ok((0.5 + trial.expect("support found") as f64 / sampling as f64) as usize + 1)
}

fn invalid(reason: &'static str) -> OperatorError {
    OperatorError::ConvolutionFunction { reason }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simple_imaging_support_trims_only_within_beam_tolerance() {
        let sampling = 10_u16;
        let step = usize::from(sampling);
        let weight_half = 8_usize;
        let crop_side = 2 * (weight_half + 2) * step;
        let centre = crop_side / 2;
        let make_plane = |sigma: f64| {
            let mut plane = vec![Complex32::default(); crop_side * crop_side];
            for y in 0..crop_side {
                let dy = (y as f64 - centre as f64) / step as f64;
                for x in 0..crop_side {
                    let dx = (x as f64 - centre as f64) / step as f64;
                    plane[y * crop_side + x] = Complex32::new(
                        (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp() as f32,
                        0.0,
                    );
                }
            }
            plane
        };
        let narrow = simple_imaging_support(&make_plane(1.0), crop_side, sampling, weight_half);
        assert!(narrow >= 1 && narrow < weight_half, "narrow={narrow}");
        let wide = simple_imaging_support(&make_plane(2.0), crop_side, sampling, weight_half);
        assert_eq!(wide, weight_half, "outer ring > 1e-6 must not trim");
    }
}
