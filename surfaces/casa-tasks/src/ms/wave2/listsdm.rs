// SPDX-License-Identifier: LGPL-3.0-or-later
//! `listsdm` - CASA SDM scan and observation listing task.

use casa_contracts::{CasaEntry, CasaKey, CasaValue};
use casa_ms::asdm_import::{SdmScanEntry, list_sdm};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{MsWave2TaskResult, map_ms_err, ms_wave2_front_end, ms_wave2_success};

/// The front end of the `listsdm` binary.
pub fn listsdm_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("listsdm", &["listsdm"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let sdm = task.input_path("sdm")?;
    let scan_xml = sdm.join("Scan.xml");
    if !scan_xml.is_file() {
        return Err(TaskFailure::execution(format!(
            "No such file or directory: {}",
            scan_xml.display()
        ))
        .at("sdm"));
    }
    let listing = list_sdm(&sdm).map_err(|err| map_ms_err(err).at("sdm"))?;
    let value = scans_to_casa(&listing.scans);
    let success = ms_wave2_success(
        value,
        MsWave2TaskResult::Listsdm,
        serde_json::json!({
            "sdm": sdm.display().to_string(),
            "scans": listing.scans.len(),
        }),
    )?;
    if listing.log_lines.is_empty() {
        Ok(success)
    } else {
        Ok(success.with_output_line(listing.log_lines.join("\n")))
    }
}

fn scans_to_casa(scans: &std::collections::BTreeMap<i32, SdmScanEntry>) -> CasaValue {
    let entries = scans
        .iter()
        .map(|(&scan_num, entry)| CasaEntry {
            key: CasaKey::Int(i64::from(scan_num)),
            value: CasaValue::dict([
                ("start", CasaValue::string(entry.start.clone())),
                ("end", CasaValue::string(entry.end.clone())),
                ("timerange", CasaValue::string(entry.timerange.clone())),
                ("source", CasaValue::string(entry.source.clone())),
                ("intent", CasaValue::string(entry.intent.clone())),
                (
                    "nsubs",
                    CasaValue::Int {
                        value: i64::from(entry.nsubs),
                    },
                ),
                (
                    "field",
                    CasaValue::Int {
                        value: i64::from(entry.field),
                    },
                ),
                (
                    "spws",
                    CasaValue::List {
                        items: entry
                            .spws
                            .iter()
                            .map(|row| CasaValue::List {
                                items: row
                                    .iter()
                                    .map(|&v| CasaValue::Int {
                                        value: i64::from(v),
                                    })
                                    .collect(),
                            })
                            .collect(),
                    },
                ),
                (
                    "nchan",
                    CasaValue::List {
                        items: entry
                            .nchan
                            .iter()
                            .map(|row| CasaValue::List {
                                items: row
                                    .iter()
                                    .map(|&v| CasaValue::Int {
                                        value: i64::from(v),
                                    })
                                    .collect(),
                            })
                            .collect(),
                    },
                ),
                (
                    "reffreq",
                    CasaValue::List {
                        items: entry
                            .reffreq
                            .iter()
                            .map(|row| CasaValue::List {
                                items: row.iter().map(|&v| CasaValue::float(v)).collect(),
                            })
                            .collect(),
                    },
                ),
                (
                    "chanwidth",
                    CasaValue::List {
                        items: entry
                            .chanwidth
                            .iter()
                            .map(|row| CasaValue::List {
                                items: row.iter().map(|&v| CasaValue::float(v)).collect(),
                            })
                            .collect(),
                    },
                ),
                (
                    "baseband",
                    CasaValue::List {
                        items: entry
                            .baseband
                            .iter()
                            .map(|row| CasaValue::List {
                                items: row.iter().cloned().map(CasaValue::string).collect(),
                            })
                            .collect(),
                    },
                ),
            ]),
        })
        .collect();
    CasaValue::Dict { entries }
}
