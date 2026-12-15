// SPDX-License-Identifier: LGPL-3.0-or-later
//! Keep shared imaging masks compact until the receiver needs them.

use super::{Serialize, TaskFailure, TaskReplyWith, TaskSuccess, Value};

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub(super) enum Report {
    Json(Value),
    #[cfg(feature = "imaging")]
    Imaging(Box<crate::imaging::ImagerRunTaskResult>),
}

impl Report {
    // Only the in-process API requires a materialized Value. The CLI drops
    // the report and --json-run serializes the typed report directly.
    pub(super) fn into_json(self) -> Result<Value, TaskFailure> {
        match self {
            Self::Json(value) => Ok(value),
            #[cfg(feature = "imaging")]
            Self::Imaging(result) => super::to_json(&result),
        }
    }
}

pub(super) fn task_reply<R>(
    surface: &str,
    outcome: Result<TaskSuccess, TaskFailure>,
    project: impl FnOnce(Report) -> Result<R, TaskFailure>,
) -> (TaskReplyWith<R>, Vec<String>) {
    let surface = surface.to_owned();
    match outcome.and_then(|success| {
        Ok((
            success.value,
            project(success.result)?,
            success.output_lines,
        ))
    }) {
        Ok((value, result, lines)) => (
            TaskReplyWith::Succeeded {
                surface,
                value,
                result,
            },
            lines,
        ),
        Err(failure) => (
            TaskReplyWith::Failed {
                surface,
                kind: failure.kind,
                message: failure.message,
                parameter: failure.parameter,
            },
            Vec::new(),
        ),
    }
}

#[cfg(all(test, feature = "imaging"))]
mod tests {
    use super::*;
    use crate::imaging::ImagerRunTaskResult;
    use casa_contracts::{CasaValue, TaskReply};

    #[test]
    fn compact_imaging_report_shares_masks_and_preserves_the_wire_reply() {
        let mut result: ImagerRunTaskResult = serde_json::from_value(serde_json::json!({
            "request": {}, "artifacts": [],
            "run": {
                "gridded_samples": 1, "major_cycles": 3, "minor_iterations": 2,
                "actual_minor_iterations": 2, "elapsed_ns": 5,
                "minor_cycles": [{
                    "cycle": 1, "iterations_entering": 0, "iterations": 1,
                    "total_iterations": 1, "actual_iterations_entering": 0,
                    "actual_iterations": 1, "total_actual_iterations": 1,
                    "total_flux": 1.0, "initial_peak_flux": 1.0, "final_peak_flux": 0.5,
                    "effective_threshold": 0.1, "global_threshold": 0.0,
                    "stop_reason": "iteration_bound", "clark_refreshes": 0,
                    "associated_replay_ordinal": 1, "components": [], "mask_support": []
                }]
            }
        }))
        .unwrap();
        let mask: std::sync::Arc<[bool]> = vec![true; 4096].into();
        let cycles = &mut result.run.minor_cycles;
        cycles[0].mask_support = mask.clone();
        cycles.push(cycles[0].clone());
        cycles[1].cycle = 2;
        let expected = TaskReply::Succeeded {
            surface: "tclean".into(),
            value: CasaValue::None,
            result: super::super::to_json(&result).unwrap(),
        };
        let success = TaskSuccess::imaging(CasaValue::None, result).unwrap();
        let (reply, _) = task_reply("tclean", Ok(success), Ok);
        // Two references in the report, no per-pixel Value vectors.
        assert_eq!(std::sync::Arc::strong_count(&mask), 3);
        assert_eq!(
            serde_json::to_vec(&reply).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
        drop(reply);
        assert_eq!(std::sync::Arc::strong_count(&mask), 1);
    }
}
