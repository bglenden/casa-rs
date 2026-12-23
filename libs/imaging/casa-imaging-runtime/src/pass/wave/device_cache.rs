// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reusable GPU device kernels and backends retained across major cycles of
//! one imaging run to eliminate repeated kernel uploads and ring buffer
//! allocation/unmapping churn (#802).

use casa_imaging_operator::{ConvolutionFunctionSet, DeviceDriver, DeviceGridBackend};

use crate::pass::PassError;

/// Reusable device kernels and backends checked out at the start of a
/// major-cycle wave and returned when the wave finishes.
pub struct DevicePassCache<D: DeviceDriver> {
    kernels: Vec<D::Kernels>,
    /// One persistent owner backend per image domain (for single-owner device
    /// continuum and cube domains).
    owners: Vec<Option<D::Backend>>,
    /// One persistent predictor backend per image domain (for `BlockPrediction`
    /// passes on the device, such as linearly interpolated cubes).
    predictors: Vec<Option<D::Backend>>,
    /// Upper-bound byte charge for the live backends and kernels currently
    /// held in this cache, matching `WaveDemand` owner/predictor scratch.
    admitted_bytes: u64,
}

impl<D: DeviceDriver> Default for DevicePassCache<D> {
    fn default() -> Self {
        Self {
            kernels: Vec::new(),
            owners: Vec::new(),
            predictors: Vec::new(),
            admitted_bytes: 0,
        }
    }
}

impl<D: DeviceDriver> DevicePassCache<D> {
    /// An empty cache ready to populate on the first device major-cycle wave.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Upper-bound device/host bytes currently held by this cache.
    #[must_use]
    pub const fn admitted_bytes(&self) -> u64 {
        self.admitted_bytes
    }

    /// Whether the cache currently retains any live device resources.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.kernels.is_empty()
            && self.owners.iter().all(Option::is_none)
            && self.predictors.iter().all(Option::is_none)
    }

    /// Return the cached shared kernels for `cfs`, creating them through
    /// `driver` on the first call.
    pub(super) fn kernels_for(
        &mut self,
        driver: &D,
        cfs: &[&dyn ConvolutionFunctionSet],
    ) -> Result<Vec<D::Kernels>, PassError> {
        if self.kernels.len() == cfs.len() {
            return Ok(self.kernels.clone());
        }
        let created = cfs
            .iter()
            .map(|cf| driver.create_kernels(*cf))
            .collect::<Result<Vec<_>, _>>()?;
        self.kernels = created.clone();
        Ok(created)
    }

    /// Check out a cached owner backend for `domain_index`, resetting its
    /// fold-tracking state so it starts the wave cleanly.
    pub(super) fn take_owner(
        &mut self,
        domain_index: usize,
    ) -> Result<Option<D::Backend>, PassError> {
        let Some(slot) = self.owners.get_mut(domain_index) else {
            return Ok(None);
        };
        let Some(mut backend) = slot.take() else {
            return Ok(None);
        };
        backend.reset_accumulators(&mut [])?;
        Ok(Some(backend))
    }

    /// Return a single-owner backend for `domain_index` to the cache after its
    /// wave finishes.
    pub(super) fn put_owner(
        &mut self,
        domain_index: usize,
        mut backend: D::Backend,
    ) -> Result<(), PassError> {
        backend.reset_accumulators(&mut [])?;
        if self.owners.len() <= domain_index {
            self.owners.resize_with(domain_index + 1, || None);
        }
        self.owners[domain_index] = Some(backend);
        Ok(())
    }

    /// Check out a cached predictor backend for `domain_index`.
    pub(in crate::pass) fn take_predictor(
        &mut self,
        domain_index: usize,
    ) -> Result<Option<D::Backend>, PassError> {
        let Some(slot) = self.predictors.get_mut(domain_index) else {
            return Ok(None);
        };
        let Some(mut backend) = slot.take() else {
            return Ok(None);
        };
        backend.reset_accumulators(&mut [])?;
        Ok(Some(backend))
    }

    /// Return a predictor backend for `domain_index` to the cache.
    pub(in crate::pass) fn put_predictor(
        &mut self,
        domain_index: usize,
        mut backend: D::Backend,
    ) -> Result<(), PassError> {
        backend.reset_accumulators(&mut [])?;
        if self.predictors.len() <= domain_index {
            self.predictors.resize_with(domain_index + 1, || None);
        }
        self.predictors[domain_index] = Some(backend);
        Ok(())
    }

    /// Update the cache's ADR-0016 upper-bound byte charge for the kernels,
    /// owner backends, and predictor backends currently retained.
    pub(super) fn update_admitted_bytes(
        &mut self,
        driver: &D,
        cfs: &[&dyn ConvolutionFunctionSet],
        npol: usize,
        predicted_samples: usize,
    ) {
        let kernel_bytes: u64 = if self.kernels.is_empty() {
            0
        } else {
            cfs.iter().map(|cf| driver.kernel_bytes(*cf)).sum()
        };
        let owner_count = self.owners.iter().filter(|slot| slot.is_some()).count() as u64;
        let predictor_count = self.predictors.iter().filter(|slot| slot.is_some()).count() as u64;
        let ring = driver.ring_bytes(npol);
        let batch = driver.batch_bytes(npol, predicted_samples);
        self.admitted_bytes = kernel_bytes + owner_count * ring + predictor_count * (ring + batch);
    }
}
