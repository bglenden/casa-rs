// SPDX-License-Identifier: LGPL-3.0-or-later
//! Native memory estimation for `synthesisimager.estimatememory`.
//!
//! Computes peak RAM in KiB from the same compiled imaging plan and
//! [`SetupDemand`](crate::imaging::setup) admission model used for native
//! execution, without creating output directories or reading visibility arrays.
//!
//! Counting law:
//! - `pass_stage = measures + source + facet_weights + kernels + cube_cache
//!     + max(weights_pass, weights_retained + measuring, kept + first_pass)`
//! - `product_stage = measures + cube_cache + normal + model + products_floor`
//! - `peak_bytes = max(pass_stage, product_stage)`
//! - `estimatememory() = ceil(peak_bytes / 1024)` (KiB).

use super::{ActiveField, Imager};
use crate::detect_host;
use serde_json::json;

/// Planned peak RAM and component accounting for a modular imaging setup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryEstimate {
    /// Measures runtime tables held resident across the run.
    pub measures_bytes: u64,
    /// Opened observation metadata, geometry plans, and visibility batch buffers.
    pub source_bytes: u64,
    /// Facet weight tables retained across waves.
    pub facet_weights_bytes: u64,
    /// Convolution-function kernels (retained plus per-worker pending).
    pub kernels_bytes: u64,
    /// Imaging-weight density pass peak bytes (`0` for natural/radial).
    pub weights_pass_bytes: u64,
    /// Retained imaging-weight density grid bytes (`0` for natural/radial).
    pub weights_retained_bytes: u64,
    /// Paged cube state cache bytes (`0` for continuum).
    pub cube_cache_bytes: u64,
    /// Major-cycle pass wave bytes (padded complex grids, FFT scratch, chunks,
    /// facet stitching, and resident continuum model).
    pub pass_bytes: u64,
    /// Product publication stage total bytes (excluding measures baseline).
    pub products_bytes: u64,
    /// Peak planned RAM across sequential phases, in bytes.
    pub peak_bytes: u64,
    /// Worker count selected by the native resource planner.
    pub workers: usize,
}

impl MemoryEstimate {
    /// Peak planned memory rounded up to KiB, matching CASA's kilobyte return
    /// units for `synthesisimager.estimatememory`.
    #[must_use]
    pub fn kib(&self) -> i64 {
        i64::try_from(self.peak_bytes.div_ceil(1024)).unwrap_or(i64::MAX)
    }
}

/// Estimate peak memory for the currently configured imager from its compiled
/// native execution plan without modifying files on disk.
pub(crate) fn estimate_memory(imager: &Imager) -> Result<MemoryEstimate, String> {
    if imager.selection.is_none() {
        return Err("cannot estimate memory without setup".into());
    }
    let field = match imager.field.as_ref() {
        Some(ActiveField::Interferometer(field)) => field.as_ref(),
        Some(ActiveField::SingleDish(_)) => {
            return Err("estimatememory is not supported for single-dish gridders (#2792)".into());
        }
        None => return Err("cannot estimate memory before defineimage".into()),
    };
    let mut options = field.options.clone();
    // When channel chunking is configured on a cube, size the cube state and
    // per-chunk products for one chunk of `ceil(nchan / chanchunks)` planes.
    if field.chanchunks > 1 && field.shape[3] > 1 {
        let chunk_nchan = field.shape[3].div_ceil(field.chanchunks);
        options.insert("nchan".into(), json!(chunk_nchan));
    }
    options.insert("calcpsf".into(), json!(true));
    options.insert("calcres".into(), json!(true));
    options.insert("pbcor".into(), json!(false));
    options.insert("restoration".into(), json!(false));
    options.insert("savemodel".into(), json!("none"));
    let mut req = field.request_from(options)?;
    req.saved_density = field.density.clone();
    let ctx = crate::RunContext {
        host: detect_host().map_err(|e| e.to_string())?,
        policy: req.resource_policy(),
        cancel: crate::Cancel::new(),
        summary: None,
    };
    crate::estimate_memory(&req, &ctx).map_err(|e| e.to_string())
}
