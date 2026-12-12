// SPDX-License-Identifier: LGPL-3.0-or-later

//! Stateful `ImagePolTool` (`imagepol` / `po`) engine.

use std::path::Path;
use std::sync::Mutex;

use casa_images::ImageError;

use super::cache::{PolCache, PolSource};
use super::frm::{FourierRmOptions, run_fourier_rm};
use super::rm::{RotationMeasureOptions, run_rotation_measure};
use super::sigma::{
    compute_depolratio, compute_sigma_depolratio, compute_sigma_frac_pol,
    compute_sigma_linpolposang, resolve_sigma, sigma_default, sigma_linpolint, sigma_stokes,
};
use super::stokes::{
    PolComponent, check_beams_equal_across_stokes, compute_frac_pol, compute_linpolint,
    compute_linpolposang, compute_totpolint, finalize_f32_product, generate_test_image,
    make_complex_image, stokes_axis_and_types, write_complex_linpol,
};
use crate::analysis::{imhead, imhead_summary_log};
use crate::tool::ImageHandle;

/// Stateful CASA `imagepol` (`po`) polarization analysis tool engine.
#[derive(Default)]
pub struct ImagePolTool {
    handle: Option<ImageHandle>,
    cache: Mutex<PolCache>,
}

impl ImagePolTool {
    /// Construct an unattached `ImagePolTool`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Open a polarization image from `path` (`po.open`).
    pub fn open_path(&mut self, path: &Path) -> Result<(), ImageError> {
        let handle = ImageHandle::open(path).map_err(|e| ImageError::Io(e.to_string()))?;
        self.open_handle(handle)
    }

    /// Attach an already-open [`ImageHandle`] to this `ImagePolTool`.
    pub fn open_handle(&mut self, handle: ImageHandle) -> Result<(), ImageError> {
        stokes_axis_and_types(handle.coordinates())?;
        self.cache.get_mut().unwrap().clear();
        self.handle = Some(handle);
        Ok(())
    }

    /// Close the attached image (`po.close`).
    pub fn close(&mut self) {
        self.cache.get_mut().unwrap().clear();
        self.handle = None;
    }

    /// Close and release resources (`po.done`).
    pub fn done(&mut self) {
        self.close();
    }

    /// Return `true` if an image is currently open.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.handle.is_some()
    }

    /// Summarize the attached polarization image (`po.summary`).
    pub fn summary(&self) -> Result<Vec<String>, ImageError> {
        let h = self.require_open()?;
        if let Some(path) = h.path() {
            let summary = imhead(path)?;
            return imhead_summary_log(path, &summary, true);
        }
        Ok(vec![format!(
            "ImagePol shape: {:?}, units: {:?}",
            h.shape(),
            h.units()
        )])
    }

    /// Create a synthetic IQUV test image (`po.imagepoltestimage`) and attach it.
    #[allow(clippy::too_many_arguments)]
    pub fn imagepol_test_image(
        &mut self,
        outfile: &Path,
        rm: &[f64],
        pa0_deg: f64,
        sigma: f64,
        nx: usize,
        ny: usize,
        nf: usize,
        f0_hz: f64,
        bw_hz: f64,
    ) -> Result<(), ImageError> {
        let handle = generate_test_image(outfile, rm, pa0_deg, sigma, nx, ny, nf, f0_hz, bw_hz)?;
        self.cache.get_mut().unwrap().clear();
        self.handle = Some(handle);
        Ok(())
    }

    /// Extract Stokes plane `"I"`, `"Q"`, `"U"`, or `"V"` (`po.stokes`).
    pub fn stokes(&self, which: &str, outfile: Option<&Path>) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        let comp = PolComponent::parse(which)?;
        let (plane, coords, units, info) = source.get_plane(comp, None, None, false)?;
        finalize_f32_product(
            plane.data.clone(),
            plane.mask.clone(),
            coords,
            &units,
            &info,
            outfile,
        )
    }

    /// Extract Stokes `I` (`po.stokesi`).
    pub fn stokes_i(&self, outfile: Option<&Path>) -> Result<ImageHandle, ImageError> {
        self.stokes("I", outfile)
    }

    /// Extract Stokes `Q` (`po.stokesq`).
    pub fn stokes_q(&self, outfile: Option<&Path>) -> Result<ImageHandle, ImageError> {
        self.stokes("Q", outfile)
    }

    /// Extract Stokes `U` (`po.stokesu`).
    pub fn stokes_u(&self, outfile: Option<&Path>) -> Result<ImageHandle, ImageError> {
        self.stokes("U", outfile)
    }

    /// Extract Stokes `V` (`po.stokesv`).
    pub fn stokes_v(&self, outfile: Option<&Path>) -> Result<ImageHandle, ImageError> {
        self.stokes("V", outfile)
    }

    /// Linearly polarized intensity (`po.linpolint`).
    #[allow(clippy::too_many_arguments)]
    pub fn lin_pol_int(
        &self,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: Option<&Path>,
        region: Option<&str>,
        mask: Option<&str>,
        stretch: bool,
    ) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        let sig = if debias {
            resolve_sigma(&source, clip, sigma)?
        } else {
            0.0
        };
        compute_linpolint(&source, debias, sig, region, mask, stretch, outfile)
    }

    /// Total polarized intensity (`po.totpolint`).
    #[allow(clippy::too_many_arguments)]
    pub fn tot_pol_int(
        &self,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: Option<&Path>,
        region: Option<&str>,
        mask: Option<&str>,
        stretch: bool,
    ) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        let sig = if debias {
            resolve_sigma(&source, clip, sigma)?
        } else {
            0.0
        };
        compute_totpolint(&source, debias, sig, region, mask, stretch, outfile)
    }

    /// Linear polarization position angle in degrees (`po.linpolposang`).
    pub fn lin_pol_pos_ang(
        &self,
        outfile: Option<&Path>,
        region: Option<&str>,
        mask: Option<&str>,
        stretch: bool,
    ) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        compute_linpolposang(&source, region, mask, stretch, outfile)
    }

    /// Fractional linear polarization (`po.fraclinpol`).
    pub fn frac_lin_pol(
        &self,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: Option<&Path>,
    ) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        let sig = if debias {
            resolve_sigma(&source, clip, sigma)?
        } else {
            0.0
        };
        compute_frac_pol(&source, false, debias, sig, outfile)
    }

    /// Fractional total polarization (`po.fractotpol`).
    pub fn frac_tot_pol(
        &self,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: Option<&Path>,
    ) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        let sig = if debias {
            resolve_sigma(&source, clip, sigma)?
        } else {
            0.0
        };
        compute_frac_pol(&source, true, debias, sig, outfile)
    }

    /// Unified polarized quantity selector (`po.pol`).
    pub fn pol(
        &self,
        which: &str,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: Option<&Path>,
    ) -> Result<ImageHandle, ImageError> {
        let lower = which.trim().to_ascii_lowercase();
        if lower.starts_with("lpi") {
            self.lin_pol_int(debias, clip, sigma, outfile, None, None, false)
        } else if lower.starts_with("tpi") {
            self.tot_pol_int(debias, clip, sigma, outfile, None, None, false)
        } else if lower.starts_with("lppa") {
            self.lin_pol_pos_ang(outfile, None, None, false)
        } else if lower.starts_with("flp") {
            self.frac_lin_pol(debias, clip, sigma, outfile)
        } else if lower.starts_with("ftp") {
            self.frac_tot_pol(debias, clip, sigma, outfile)
        } else {
            Err(ImageError::InvalidMetadata(format!(
                "unsupported po.pol type {which:?}"
            )))
        }
    }

    /// Depolarization ratio relative to `infile` (`po.depolratio`).
    pub fn depol_ratio(
        &self,
        infile: &Path,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: Option<&Path>,
    ) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        compute_depolratio(&source, infile, debias, clip, sigma, outfile)
    }

    /// Complex linear polarization `Q + i U` (`po.complexlinpol`).
    pub fn complex_lin_pol(&self, outfile: &Path) -> Result<(), ImageError> {
        let source = self.source()?;
        write_complex_linpol(&source, false, outfile)
    }

    /// Complex fractional linear polarization `(Q + i U) / I` (`po.complexfraclinpol`).
    pub fn complex_frac_lin_pol(&self, outfile: &Path) -> Result<(), ImageError> {
        let source = self.source()?;
        write_complex_linpol(&source, true, outfile)
    }

    /// Form a complex image from `(real, imag)` or `(amp, phase)` (`po.makecomplex`).
    pub fn make_complex(
        outfile: &Path,
        real: Option<&Path>,
        imag: Option<&Path>,
        amp: Option<&Path>,
        phase: Option<&Path>,
    ) -> Result<(), ImageError> {
        make_complex_image(outfile, real, imag, amp, phase)
    }

    /// Best thermal noise estimate from V, Q/U, or I (`po.sigma`).
    pub fn sigma(&self, clip: f64) -> Result<f64, ImageError> {
        let source = self.source()?;
        sigma_default(&source, clip)
    }

    /// Noise in the specified Stokes plane (`po.sigmastokes`).
    pub fn sigma_stokes(&self, which: &str, clip: f64) -> Result<f64, ImageError> {
        let source = self.source()?;
        let comp = PolComponent::parse(which)?;
        sigma_stokes(&source, comp, clip)
    }

    /// Noise in Stokes `I` (`po.sigmastokesi`).
    pub fn sigma_stokes_i(&self, clip: f64) -> Result<f64, ImageError> {
        self.sigma_stokes("I", clip)
    }

    /// Noise in Stokes `Q` (`po.sigmastokesq`).
    pub fn sigma_stokes_q(&self, clip: f64) -> Result<f64, ImageError> {
        self.sigma_stokes("Q", clip)
    }

    /// Noise in Stokes `U` (`po.sigmastokesu`).
    pub fn sigma_stokes_u(&self, clip: f64) -> Result<f64, ImageError> {
        self.sigma_stokes("U", clip)
    }

    /// Noise in Stokes `V` (`po.sigmastokesv`).
    pub fn sigma_stokes_v(&self, clip: f64) -> Result<f64, ImageError> {
        self.sigma_stokes("V", clip)
    }

    /// Noise in linear polarization intensity (`po.sigmalinpolint`).
    pub fn sigma_lin_pol_int(&self, clip: f64, sigma: f64) -> Result<f64, ImageError> {
        let source = self.source()?;
        sigma_linpolint(&source, clip, sigma)
    }

    /// Noise in total polarization intensity (`po.sigmatotpolint`).
    pub fn sigma_tot_pol_int(&self, clip: f64, sigma: f64) -> Result<f64, ImageError> {
        let source = self.source()?;
        let (_, _, types) = stokes_axis_and_types(source.handle.coordinates())?;
        let mut indices = Vec::new();
        for t in [
            casa_coordinates::StokesType::Q,
            casa_coordinates::StokesType::U,
            casa_coordinates::StokesType::V,
        ] {
            if let Some(pos) = types.iter().position(|&x| x == t) {
                indices.push(pos);
            }
        }
        check_beams_equal_across_stokes(&source.info()?, &indices)?;
        resolve_sigma(&source, clip, sigma)
    }

    /// Error image for linear polarization position angle in degrees (`po.sigmalinpolposang`).
    pub fn sigma_lin_pol_pos_ang(
        &self,
        clip: f64,
        sigma: f64,
        outfile: Option<&Path>,
    ) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        compute_sigma_linpolposang(&source, clip, sigma, outfile)
    }

    /// Error image for fractional linear polarization (`po.sigmafraclinpol`).
    pub fn sigma_frac_lin_pol(
        &self,
        clip: f64,
        sigma: f64,
        outfile: Option<&Path>,
    ) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        compute_sigma_frac_pol(&source, false, clip, sigma, outfile)
    }

    /// Error image for fractional total polarization (`po.sigmafractotpol`).
    pub fn sigma_frac_tot_pol(
        &self,
        clip: f64,
        sigma: f64,
        outfile: Option<&Path>,
    ) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        compute_sigma_frac_pol(&source, true, clip, sigma, outfile)
    }

    /// Error image for depolarization ratio (`po.sigmadepolratio`).
    pub fn sigma_depol_ratio(
        &self,
        infile: &Path,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: Option<&Path>,
    ) -> Result<ImageHandle, ImageError> {
        let source = self.source()?;
        compute_sigma_depolratio(&source, infile, debias, clip, sigma, outfile)
    }

    /// Solve Rotation Measure across frequency channels (`po.rotationmeasure`).
    pub fn rotation_measure(&self, opts: &RotationMeasureOptions) -> Result<(), ImageError> {
        let source = self.source()?;
        run_rotation_measure(&source, opts)
    }

    /// Fourier Rotation Measure synthesis along spectral axis (`po.fourierrotationmeasure`).
    pub fn fourier_rotation_measure(&self, opts: &FourierRmOptions) -> Result<(), ImageError> {
        let source = self.source()?;
        run_fourier_rm(&source, opts)
    }

    fn require_open(&self) -> Result<&ImageHandle, ImageError> {
        self.handle.as_ref().ok_or_else(|| {
            ImageError::InvalidMetadata("ImagePol tool has no attached image".into())
        })
    }

    fn source(&self) -> Result<PolSource<'_>, ImageError> {
        let h = self.require_open()?;
        Ok(PolSource::with_cache(h, &self.cache))
    }
}
