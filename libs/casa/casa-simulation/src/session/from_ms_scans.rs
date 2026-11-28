// SPDX-License-Identifier: LGPL-3.0-or-later
//! Count stored integration groups before allocating their retained state.
use super::{SimulatorError, SimulatorResult};
use casa_imaging_runtime::{Demand, admit};
use casa_ms::MeasurementSet;
use casa_ms::observation_io::{INTEGRATION_SCAN_BYTES, visit_msv2_integrations};

pub(super) fn count(
    ms: &MeasurementSet,
    resources: &super::super::SessionResources,
) -> SimulatorResult<usize> {
    let _memory = admit(
        resources.host(),
        resources.policy(),
        &Demand {
            phase: "counting stored simulation integrations",
            memory: INTEGRATION_SCAN_BYTES as u64,
        },
    )
    .map_err(SimulatorError::admission)?;
    let error = |value: casa_tables::TableError| {
        SimulatorError::raised(format!("read simulation integrations: {value}"))
    };
    let mut count = 0;
    visit_msv2_integrations(ms, |_| count += 1).map_err(error)?;
    Ok(count)
}

impl super::Simulator {
    /// Admit the transient reallocation before extending stored integration state.
    pub(in crate::session) fn reserve_stored_scans(
        &mut self,
        additional: usize,
    ) -> SimulatorResult<()> {
        if self.scan_memory.is_none() || additional <= self.scans.capacity() - self.scans.len() {
            return Ok(());
        }
        let wanted = self
            .scans
            .len()
            .checked_add(additional)
            .ok_or_else(|| SimulatorError::raised("simulation scan count overflow"))?;
        let resources = &self.options.resources;
        let mut memory = admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: "extending stored simulation integrations",
                memory: (wanted as u64)
                    .saturating_mul(size_of::<super::Scan>() as u64)
                    .saturating_add(256),
            },
        )
        .map_err(SimulatorError::admission)?;
        let previous = self.scans.capacity();
        self.scans
            .try_reserve_exact(additional)
            .map_err(|error| SimulatorError::raised(error.to_string()))?;
        memory.retain(((self.scans.capacity() - previous) * size_of::<super::Scan>()) as u64);
        self.scan_memory
            .as_mut()
            .expect("stored scan state")
            .join(memory);
        Ok(())
    }
}
