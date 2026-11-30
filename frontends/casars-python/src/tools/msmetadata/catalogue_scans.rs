// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::{BTreeMap, BTreeSet};

use casa_ms::observation_io::Msv4CatalogueSource;
use pyo3::PyResult;

use super::{msv4_error, runtime_error, unsupported_msv4};

pub(super) struct StoredScan<'a> {
    pub(super) observation: u32,
    pub(super) id: u32,
    pub(super) number: Option<i32>,
    pub(super) intents: &'a [String],
}

impl StoredScan<'_> {
    pub(super) fn check_number(&self, identities: &mut BTreeMap<(u32, i32), u32>) -> PyResult<i32> {
        let number = self
            .number
            .ok_or_else(|| unsupported_msv4("a nonnumeric scan name"))?;
        if identities
            .insert((self.observation, number), self.id)
            .is_some_and(|known| known != self.id)
        {
            return Err(unsupported_msv4(
                "distinct names for the same scan number in one observation",
            ));
        }
        Ok(number)
    }
}

pub(super) fn stored_scans(
    source: &Msv4CatalogueSource,
    observation: i64,
    array: i64,
) -> PyResult<impl Iterator<Item = StoredScan<'_>>> {
    scans_in_partitions(source, observation, array, |_| true)
}

pub(super) fn stored_acquisition_scans(
    source: &Msv4CatalogueSource,
    observation: i64,
    array: i64,
) -> PyResult<impl Iterator<Item = StoredScan<'_>>> {
    scans_in_partitions(source, observation, array, move |id| {
        source.partition_has_samples(id)
    })
}

fn scans_in_partitions<'a>(
    source: &'a Msv4CatalogueSource,
    observation: i64,
    array: i64,
    includes: impl Fn(usize) -> bool + Clone + 'a,
) -> PyResult<impl Iterator<Item = StoredScan<'a>>> {
    let catalogue = source.catalogue().map_err(msv4_error)?;
    if observation >= catalogue.observations.len() as i64 {
        return Err(runtime_error(format!(
            "Observation ID {observation} out of range, must be less than {}",
            catalogue.observations.len()
        )));
    }
    if array >= 0 {
        return Err(unsupported_msv4("array IDs for scan queries"));
    }
    let partitions = catalogue
        .partitions
        .iter()
        .enumerate()
        .filter(move |(id, partition)| {
            (observation < 0 || observation == i64::from(partition.observation.0)) && includes(*id)
        })
        .map(|(_, partition)| partition);
    if partitions
        .clone()
        .any(|partition| partition.scans.is_empty())
    {
        return Err(unsupported_msv4(
            "a partition without scan_name for scan queries",
        ));
    }
    // Identically named scans in different sessions can have different intents.
    // Each partition carries its own declaration; the global scan entry unions them.
    Ok(partitions.flat_map(move |partition| {
        partition.scans.iter().map(move |scan| StoredScan {
            observation: partition.observation.0,
            id: scan.0,
            number: catalogue.scans[scan.0 as usize].number,
            intents: &partition.intents,
        })
    }))
}

pub(super) fn numbered_scans<'a>(
    scans: impl Iterator<Item = StoredScan<'a>>,
) -> PyResult<BTreeSet<i32>> {
    let mut identities = BTreeMap::new();
    scans
        .map(|scan| scan.check_number(&mut identities))
        .collect()
}
