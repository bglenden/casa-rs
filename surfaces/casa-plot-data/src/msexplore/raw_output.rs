// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[derive(Default)]
pub(super) struct RawPanels {
    panel_order: Vec<String>,
    panels: BTreeMap<String, ScatterPanelAccumulator>,
}

impl RawPanels {
    pub(super) fn panel(
        &mut self,
        key: &str,
        label: String,
        iteration_rank: i32,
    ) -> &mut ScatterPanelAccumulator {
        self.panels.entry(key.to_owned()).or_insert_with(|| {
            self.panel_order.push(key.to_owned());
            ScatterPanelAccumulator {
                label,
                iteration_rank,
                ..Default::default()
            }
        })
    }

    pub(super) fn count_row(&mut self, keys: std::collections::BTreeSet<String>) {
        for key in keys {
            if let Some(panel) = self.panels.get_mut(&key) {
                panel.contributing_rows += 1;
            }
        }
    }

    pub(super) fn pack(
        self,
        data_column: MsDataColumn,
        paged_iteration: bool,
        sort_by_x: bool,
        order_series: bool,
    ) -> Vec<MsScatterPanelPayload> {
        let Self {
            mut panel_order,
            mut panels,
        } = self;
        if paged_iteration {
            panel_order.sort_by_key(|key| panels[key].iteration_rank);
        }
        panel_order
            .into_iter()
            .filter_map(|panel_key| {
                let panel = panels.remove(&panel_key)?;
                let mut series = panel.series.into_values().collect::<Vec<_>>();
                if sort_by_x {
                    for entry in &mut series {
                        entry
                            .points
                            .sort_by(|left, right| left.0.total_cmp(&right.0));
                    }
                } else {
                    series.sort_by_key(|entry| entry.y_index);
                    if order_series {
                        series.iter_mut().for_each(plotms_ordinates::order_series);
                    }
                }
                Some(MsScatterPanelPayload {
                    key: panel_key,
                    summary: format!(
                        "{}. Rows={} Points={} Data column={}",
                        panel.label,
                        panel.contributing_rows,
                        panel.contributing_points,
                        data_column
                    ),
                    label: panel.label,
                    series,
                })
            })
            .collect::<Vec<_>>()
    }
}
