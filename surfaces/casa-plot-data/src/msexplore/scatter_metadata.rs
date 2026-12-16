// SPDX-License-Identifier: LGPL-3.0-or-later
//! Resolve selected description rows lazily and group time-average origins.
use super::*;
use std::collections::{BTreeMap, hash_map::Entry};

/// Skip unselected descriptions, including invalid rows outside the selection.
#[derive(Default)]
pub(super) struct Descriptions {
    windows: HashMap<usize, i32>,
    correlations: HashMap<usize, Vec<i32>>,
}

impl Descriptions {
    pub(super) fn window(
        &mut self,
        table: &MsDataDescription<'_>,
        id: usize,
    ) -> Result<i32, String> {
        Ok(match self.windows.entry(id) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => {
                *entry.insert(table.spectral_window_id(id).map_err(|e| e.to_string())?)
            }
        })
    }

    pub(super) fn correlations(
        &mut self,
        table: &MsDataDescription<'_>,
        polarization: &MsPolarization<'_>,
        id: usize,
    ) -> Result<&[i32], String> {
        Ok(match self.correlations.entry(id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let pol = table.polarization_id(id).map_err(|e| e.to_string())?;
                entry.insert(if pol >= 0 && (pol as usize) < polarization.row_count() {
                    polarization
                        .corr_type(pol as usize)
                        .map_err(|e| e.to_string())?
                } else {
                    Vec::new()
                })
            }
        })
    }
}

#[derive(Default)]
pub(super) struct Scopes {
    pub(super) origins: BTreeMap<TimeAverageScopeKey, f64>,
    pub(super) bounds: BTreeMap<SharedTimeAverageScopeKey, (f64, f64)>,
}

pub(super) struct TimeRows<'a> {
    pub(super) flag_rows: &'a [bool],
    pub(super) data_desc_ids: &'a [i32],
    pub(super) field_ids: &'a [i32],
    pub(super) scan_numbers: &'a [i32],
    pub(super) antenna1: &'a [i32],
    pub(super) antenna2: &'a [i32],
    pub(super) times: &'a [f64],
    pub(super) include_flagged: bool,
    pub(super) shared: bool,
}
impl TimeRows<'_> {
    pub(super) fn scopes(
        &self,
        spec: &MsPlotSpec,
        data_description: &MsDataDescription<'_>,
        descriptions: &mut Descriptions,
        enabled: bool,
    ) -> Result<Scopes, String> {
        let mut result = Scopes::default();
        if enabled {
            for (row_slot, &row_time_value) in self.times.iter().enumerate() {
                let flag_row_value = self.flag_rows[row_slot];
                if flag_row_value && !self.include_flagged {
                    continue;
                }
                let ddid = self.data_desc_ids[row_slot];
                if ddid < 0 || (ddid as usize) >= data_description.row_count() {
                    continue;
                }
                let ddid = ddid as usize;
                let spw_id = descriptions.window(data_description, ddid)?;
                let field_id_value = self.field_ids[row_slot];
                let scan_number_value = self.scan_numbers[row_slot];
                let antenna1_value = self.antenna1[row_slot];
                let antenna2_value = self.antenna2[row_slot];

                if self.shared {
                    let shared_scope = build_shared_time_average_scope_key(
                        field_id_value,
                        scan_number_value,
                        spw_id,
                        spec,
                    );
                    result
                        .bounds
                        .entry(shared_scope)
                        .and_modify(|(min_time, max_time)| {
                            *min_time = min_time.min(row_time_value);
                            *max_time = max_time.max(row_time_value);
                        })
                        .or_insert((row_time_value, row_time_value));
                }
                for baseline_token in
                    averaging_baseline_tokens(antenna1_value, antenna2_value, spec)
                        .into_iter()
                        .flatten()
                {
                    let scope = build_time_average_scope_key(
                        field_id_value,
                        scan_number_value,
                        spw_id,
                        baseline_token,
                        spec,
                    );
                    result
                        .origins
                        .entry(scope)
                        .and_modify(|origin| {
                            if row_time_value < *origin {
                                *origin = row_time_value;
                            }
                        })
                        .or_insert(row_time_value);
                }
            }
        }

        Ok(result)
    }
}
