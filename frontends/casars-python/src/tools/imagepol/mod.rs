// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's `imagepol` tool (`po`) over [`ImagePolTool`].

pub(crate) mod surface;

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use casa_imageanalysis::tool::attachment::AttachedImage;
use casa_imageanalysis::tool::serialization::{image_from_record_with_history, image_to_record};
use casa_imageanalysis::tool::{ImageHandle, no_external_open};
use casa_imageanalysis::{FourierRmOptions, ImagePolTool, RotationMeasureOptions};
use pyo3::exceptions::{PyRuntimeError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyString};
use tempfile::TempDir;

use crate::convert::DoubleList;
use crate::tools::image::PyImageTool;
use crate::tools::{LogLine, emit, table};

#[derive(Default)]
struct ImagePolState {
    tool: ImagePolTool,
    temp_dir: Option<TempDir>,
}

/// CASA's `imagepol` tool.
#[pyclass(name = "imagepol", module = "casars.tools", frozen)]
#[derive(Default)]
pub(crate) struct PyImagePol {
    inner: Mutex<ImagePolState>,
}

impl PyImagePol {
    fn lock(&self) -> std::sync::MutexGuard<'_, ImagePolState> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn raised(err: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

fn opt_path(s: &str) -> Option<&Path> {
    let t = s.trim();
    (!t.is_empty()).then(|| Path::new(t))
}

fn opt_path_buf(s: &str) -> Option<PathBuf> {
    let t = s.trim();
    (!t.is_empty()).then(|| PathBuf::from(t))
}

fn opt_str(s: &str) -> Option<&str> {
    let t = s.trim();
    (!t.is_empty()).then_some(t)
}

fn wrap_handle(py: Python<'_>, handle: ImageHandle) -> PyResult<Py<PyImageTool>> {
    Py::new(py, PyImageTool::attached(AttachedImage::temporary(handle)))
}

#[pymethods]
impl PyImagePol {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn close(&self, py: Python<'_>) -> bool {
        py.detach(|| {
            let mut st = self.lock();
            st.tool.close();
            st.temp_dir = None;
            true
        })
    }

    #[pyo3(signature = (outfile), text_signature = "($self, outfile)")]
    fn complexfraclinpol(&self, py: Python<'_>, outfile: &str) -> PyResult<bool> {
        py.detach(|| {
            self.lock()
                .tool
                .complex_frac_lin_pol(Path::new(outfile))
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (outfile), text_signature = "($self, outfile)")]
    fn complexlinpol(&self, py: Python<'_>, outfile: &str) -> PyResult<bool> {
        py.detach(|| {
            self.lock()
                .tool
                .complex_lin_pol(Path::new(outfile))
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (infile, debias=false, clip=10.0, sigma=-1.0, outfile=""), text_signature = "($self, infile, debias=False, clip=10.0, sigma=-1.0, outfile='')")]
    fn depolratio(
        &self,
        py: Python<'_>,
        infile: &str,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: &str,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .depol_ratio(Path::new(infile), debias, clip, sigma, opt_path(outfile))
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn done(&self, py: Python<'_>) -> bool {
        py.detach(|| {
            let mut st = self.lock();
            st.tool.done();
            st.temp_dir = None;
            true
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (complex="", amp="", pa="", real="", imag="", zerolag0=false), text_signature = "($self, complex='', amp='', pa='', real='', imag='', zerolag0=False)")]
    fn fourierrotationmeasure(
        &self,
        py: Python<'_>,
        complex: &str,
        amp: &str,
        pa: &str,
        real: &str,
        imag: &str,
        zerolag0: bool,
    ) -> PyResult<bool> {
        let opts = FourierRmOptions {
            complex: opt_path_buf(complex),
            amp: opt_path_buf(amp),
            pa: opt_path_buf(pa),
            real: opt_path_buf(real),
            imag: opt_path_buf(imag),
            zerolag0,
        };
        py.detach(|| {
            self.lock()
                .tool
                .fourier_rotation_measure(&opts)
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (debias=false, clip=10.0, sigma=-1.0, outfile=""), text_signature = "($self, debias=False, clip=10.0, sigma=-1.0, outfile='')")]
    fn fraclinpol(
        &self,
        py: Python<'_>,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: &str,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .frac_lin_pol(debias, clip, sigma, opt_path(outfile))
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (debias=false, clip=10.0, sigma=-1.0, outfile=""), text_signature = "($self, debias=False, clip=10.0, sigma=-1.0, outfile='')")]
    fn fractotpol(
        &self,
        py: Python<'_>,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: &str,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .frac_tot_pol(debias, clip, sigma, opt_path(outfile))
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (outfile="imagepol.iquv", rm=DoubleList::of(&[0.0]), pa0=0.0, sigma=0.01, nx=32, ny=32, nf=32, f0=1400000000.0, bw=128000000.0), text_signature = "($self, outfile='imagepol.iquv', rm=[0.0], pa0=0.0, sigma=0.01, nx=32, ny=32, nf=32, f0=1400000000.0, bw=128000000.0)")]
    fn imagepoltestimage(
        &self,
        py: Python<'_>,
        outfile: &str,
        rm: DoubleList,
        pa0: f64,
        sigma: f64,
        nx: i64,
        ny: i64,
        nf: i64,
        f0: f64,
        bw: f64,
    ) -> PyResult<bool> {
        let nx_u = usize::try_from(nx).map_err(|_| raised("nx must be positive"))?;
        let ny_u = usize::try_from(ny).map_err(|_| raised("ny must be positive"))?;
        let nf_u = usize::try_from(nf).map_err(|_| raised("nf must be positive"))?;
        py.detach(|| {
            let mut st = self.lock();
            st.temp_dir = None;
            st.tool
                .imagepol_test_image(
                    Path::new(outfile),
                    &rm.0,
                    pa0,
                    sigma,
                    nx_u,
                    ny_u,
                    nf_u,
                    f0,
                    bw,
                )
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (debias=false, clip=10.0, sigma=-1.0, outfile="", region="", mask="", stretch=false), text_signature = "($self, debias=False, clip=10.0, sigma=-1.0, outfile='', region='', mask='', stretch=False)")]
    fn linpolint(
        &self,
        py: Python<'_>,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: &str,
        region: &str,
        mask: &str,
        stretch: bool,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .lin_pol_int(
                    debias,
                    clip,
                    sigma,
                    opt_path(outfile),
                    opt_str(region),
                    opt_str(mask),
                    stretch,
                )
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (outfile="", region="", mask="", stretch=false), text_signature = "($self, outfile='', region='', mask='', stretch=False)")]
    fn linpolposang(
        &self,
        py: Python<'_>,
        outfile: &str,
        region: &str,
        mask: &str,
        stretch: bool,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .lin_pol_pos_ang(opt_path(outfile), opt_str(region), opt_str(mask), stretch)
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (complex, real="", imag="", amp="", phase=""), text_signature = "($self, complex, real='', imag='', amp='', phase='')")]
    fn makecomplex(
        &self,
        py: Python<'_>,
        complex: &str,
        real: &str,
        imag: &str,
        amp: &str,
        phase: &str,
    ) -> PyResult<bool> {
        py.detach(|| {
            ImagePolTool::make_complex(
                Path::new(complex),
                opt_path(real),
                opt_path(imag),
                opt_path(amp),
                opt_path(phase),
            )
            .map(|()| true)
            .map_err(raised)
        })
    }

    #[pyo3(signature = (image=None), text_signature = "($self, image={})")]
    fn open(&self, py: Python<'_>, image: Option<&Bound<'_, PyAny>>) -> PyResult<bool> {
        let Some(arg) = image else {
            return Err(raised("open requires an image path, record, or image tool"));
        };
        if let Ok(path) = arg.cast::<PyString>() {
            let p = path.to_str()?.to_owned();
            return py.detach(|| {
                let mut st = self.lock();
                st.temp_dir = None;
                st.tool
                    .open_path(Path::new(&p))
                    .map(|()| true)
                    .map_err(raised)
            });
        }
        if let Ok(ia) = arg.cast::<PyImageTool>() {
            let native_path = ia
                .get()
                .state()
                .image
                .as_ref()
                .and_then(|att| att.native_path().map(Path::to_path_buf));
            if let Some(path) = native_path {
                return py.detach(|| {
                    let mut st = self.lock();
                    st.temp_dir = None;
                    st.tool.open_path(&path).map(|()| true).map_err(raised)
                });
            }
            let rec = {
                let state = ia.get().state();
                let att = state
                    .image
                    .as_ref()
                    .ok_or_else(|| raised("image tool has no attached image"))?;
                image_to_record(att).map_err(raised)?
            };
            return py.detach(|| {
                let dir = TempDir::new().map_err(raised)?;
                let tmp_path = dir.path().join("po_open.im");
                let tmp_str = tmp_path.to_string_lossy().into_owned();
                let att =
                    image_from_record_with_history(&rec, &tmp_str, true, false, &no_external_open)
                        .map_err(raised)?;
                drop(att);
                let mut st = self.lock();
                st.tool.open_path(&tmp_path).map_err(raised)?;
                st.temp_dir = Some(dir);
                Ok(true)
            });
        }
        if let Ok(dict) = arg.cast::<PyDict>() {
            if dict.is_empty() {
                return Err(raised("image record is empty"));
            }
            let rec = table::casa_record(py, Some(dict))?;
            return py.detach(|| {
                let dir = TempDir::new().map_err(raised)?;
                let tmp_path = dir.path().join("po_open.im");
                let tmp_str = tmp_path.to_string_lossy().into_owned();
                let att =
                    image_from_record_with_history(&rec, &tmp_str, true, false, &no_external_open)
                        .map_err(raised)?;
                drop(att);
                let mut st = self.lock();
                st.tool.open_path(&tmp_path).map_err(raised)?;
                st.temp_dir = Some(dir);
                Ok(true)
            });
        }
        Err(PyTypeError::new_err(
            "image must be a filename, record, or image tool",
        ))
    }

    #[pyo3(signature = (which, debias=false, clip=10.0, sigma=-1.0, outfile=""), text_signature = "($self, which, debias=False, clip=10.0, sigma=-1.0, outfile='')")]
    fn pol(
        &self,
        py: Python<'_>,
        which: &str,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: &str,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .pol(which, debias, clip, sigma, opt_path(outfile))
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (rm="", rmerr="", pa0="", pa0err="", nturns="", chisq="", sigma=-1.0, rmfg=0.0, rmmax=0.0, maxpaerr=1e30, plotter="", nx=5, ny=5), text_signature = "($self, rm='', rmerr='', pa0='', pa0err='', nturns='', chisq='', sigma=-1.0, rmfg=0.0, rmmax=0.0, maxpaerr=1e+30, plotter='', nx=5, ny=5)")]
    fn rotationmeasure(
        &self,
        py: Python<'_>,
        rm: &str,
        rmerr: &str,
        pa0: &str,
        pa0err: &str,
        nturns: &str,
        chisq: &str,
        sigma: f64,
        rmfg: f64,
        rmmax: f64,
        maxpaerr: f64,
        #[allow(unused_variables)] plotter: &str,
        #[allow(unused_variables)] nx: i64,
        #[allow(unused_variables)] ny: i64,
    ) -> PyResult<bool> {
        let opts = RotationMeasureOptions {
            rm: opt_path_buf(rm),
            rmerr: opt_path_buf(rmerr),
            pa0: opt_path_buf(pa0),
            pa0err: opt_path_buf(pa0err),
            nturns: opt_path_buf(nturns),
            chisq: opt_path_buf(chisq),
            sigma,
            rmfg,
            rmmax,
            maxpaerr,
        };
        py.detach(|| {
            self.lock()
                .tool
                .rotation_measure(&opts)
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (clip=10.0), text_signature = "($self, clip=10.0)")]
    fn sigma(&self, py: Python<'_>, clip: f64) -> PyResult<f64> {
        py.detach(|| self.lock().tool.sigma(clip).map_err(raised))
    }

    #[pyo3(signature = (infile, debias=false, clip=10.0, sigma=-1.0, outfile=""), text_signature = "($self, infile, debias=False, clip=10.0, sigma=-1.0, outfile='')")]
    fn sigmadepolratio(
        &self,
        py: Python<'_>,
        infile: &str,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: &str,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .sigma_depol_ratio(Path::new(infile), debias, clip, sigma, opt_path(outfile))
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (clip=10.0, sigma=-1.0, outfile=""), text_signature = "($self, clip=10.0, sigma=-1.0, outfile='')")]
    fn sigmafraclinpol(
        &self,
        py: Python<'_>,
        clip: f64,
        sigma: f64,
        outfile: &str,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .sigma_frac_lin_pol(clip, sigma, opt_path(outfile))
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (clip=10.0, sigma=-1.0, outfile=""), text_signature = "($self, clip=10.0, sigma=-1.0, outfile='')")]
    fn sigmafractotpol(
        &self,
        py: Python<'_>,
        clip: f64,
        sigma: f64,
        outfile: &str,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .sigma_frac_tot_pol(clip, sigma, opt_path(outfile))
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (clip=10.0, sigma=-1.0, outfile=""), text_signature = "($self, clip=10.0, sigma=-1.0, outfile='')")]
    fn sigmalinpolint(
        &self,
        py: Python<'_>,
        clip: f64,
        sigma: f64,
        #[allow(unused_variables)] outfile: &str,
    ) -> PyResult<f64> {
        py.detach(|| {
            self.lock()
                .tool
                .sigma_lin_pol_int(clip, sigma)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (clip=10.0, sigma=-1.0, outfile=""), text_signature = "($self, clip=10.0, sigma=-1.0, outfile='')")]
    fn sigmalinpolposang(
        &self,
        py: Python<'_>,
        clip: f64,
        sigma: f64,
        outfile: &str,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .sigma_lin_pol_pos_ang(clip, sigma, opt_path(outfile))
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (which, clip=10.0), text_signature = "($self, which, clip=10.0)")]
    fn sigmastokes(&self, py: Python<'_>, which: &str, clip: f64) -> PyResult<f64> {
        py.detach(|| self.lock().tool.sigma_stokes(which, clip).map_err(raised))
    }

    #[pyo3(signature = (clip=10.0), text_signature = "($self, clip=10.0)")]
    fn sigmastokesi(&self, py: Python<'_>, clip: f64) -> PyResult<f64> {
        py.detach(|| self.lock().tool.sigma_stokes_i(clip).map_err(raised))
    }

    #[pyo3(signature = (clip=10.0), text_signature = "($self, clip=10.0)")]
    fn sigmastokesq(&self, py: Python<'_>, clip: f64) -> PyResult<f64> {
        py.detach(|| self.lock().tool.sigma_stokes_q(clip).map_err(raised))
    }

    #[pyo3(signature = (clip=10.0), text_signature = "($self, clip=10.0)")]
    fn sigmastokesu(&self, py: Python<'_>, clip: f64) -> PyResult<f64> {
        py.detach(|| self.lock().tool.sigma_stokes_u(clip).map_err(raised))
    }

    #[pyo3(signature = (clip=10.0), text_signature = "($self, clip=10.0)")]
    fn sigmastokesv(&self, py: Python<'_>, clip: f64) -> PyResult<f64> {
        py.detach(|| self.lock().tool.sigma_stokes_v(clip).map_err(raised))
    }

    #[pyo3(signature = (clip=10.0, sigma=-1.0), text_signature = "($self, clip=10.0, sigma=-1.0)")]
    fn sigmatotpolint(&self, py: Python<'_>, clip: f64, sigma: f64) -> PyResult<f64> {
        py.detach(|| {
            self.lock()
                .tool
                .sigma_tot_pol_int(clip, sigma)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (which, outfile=""), text_signature = "($self, which, outfile='')")]
    fn stokes(&self, py: Python<'_>, which: &str, outfile: &str) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .stokes(which, opt_path(outfile))
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (outfile=""), text_signature = "($self, outfile='')")]
    fn stokesi(&self, py: Python<'_>, outfile: &str) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| self.lock().tool.stokes_i(opt_path(outfile)).map_err(raised))?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (outfile=""), text_signature = "($self, outfile='')")]
    fn stokesq(&self, py: Python<'_>, outfile: &str) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| self.lock().tool.stokes_q(opt_path(outfile)).map_err(raised))?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (outfile=""), text_signature = "($self, outfile='')")]
    fn stokesu(&self, py: Python<'_>, outfile: &str) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| self.lock().tool.stokes_u(opt_path(outfile)).map_err(raised))?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (outfile=""), text_signature = "($self, outfile='')")]
    fn stokesv(&self, py: Python<'_>, outfile: &str) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| self.lock().tool.stokes_v(opt_path(outfile)).map_err(raised))?;
        wrap_handle(py, handle)
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn summary(&self, py: Python<'_>) -> PyResult<()> {
        let lines = py.detach(|| self.lock().tool.summary().map_err(raised))?;
        let log_lines: Vec<LogLine> = lines.into_iter().map(LogLine::info).collect();
        emit(py, "casars.tools.imagepol", &log_lines)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (debias=false, clip=10.0, sigma=-1.0, outfile="", region="", mask="", stretch=false), text_signature = "($self, debias=False, clip=10.0, sigma=-1.0, outfile='', region='', mask='', stretch=False)")]
    fn totpolint(
        &self,
        py: Python<'_>,
        debias: bool,
        clip: f64,
        sigma: f64,
        outfile: &str,
        region: &str,
        mask: &str,
        stretch: bool,
    ) -> PyResult<Py<PyImageTool>> {
        let handle = py.detach(|| {
            self.lock()
                .tool
                .tot_pol_int(
                    debias,
                    clip,
                    sigma,
                    opt_path(outfile),
                    opt_str(region),
                    opt_str(mask),
                    stretch,
                )
                .map_err(raised)
        })?;
        wrap_handle(py, handle)
    }
}
