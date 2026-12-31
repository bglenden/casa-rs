// SPDX-License-Identifier: LGPL-3.0-or-later
//! `vishead` - CASA MeasurementSet header inspection and editing task.

use casa_contracts::{CasaEntry, CasaKey, CasaValue, ParameterValue};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::{
    ListObsOptions, ListObsSummary, MeasurementSet, VisHeadEntry, VisHeadPutValue, VisHeadValue,
    vishead_get_path, vishead_list_path, vishead_put,
};
use ndarray::{ArrayD, IxDyn};

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::contract::{MsWave2TaskResult, casacore_to_casa_checked, map_ms_err, ms_wave2_success};

pub(super) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let mode = task
        .text("mode")?
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    match mode.as_str() {
        "" | "list" => {
            let listitems = task.texts("listitems")?;
            let listed = vishead_list_path(&vis, &listitems).map_err(map_ms_err)?;
            for warning in &listed.warnings {
                tracing::warn!("{warning}");
            }
            for line in &listed.info_lines {
                tracing::info!("{line}");
            }
            let keywords = listed.entries.len();
            let mut entries = Vec::with_capacity(keywords);
            for (key, entry) in listed.entries {
                entries.push(CasaEntry {
                    key: CasaKey::String(key),
                    value: entry_to_casa(entry)?,
                });
            }
            let value = CasaValue::Dict { entries };
            let success = ms_wave2_success(
                value,
                MsWave2TaskResult::Vishead,
                serde_json::json!({ "mode": "list", "keywords": keywords }),
            )?;
            if listed.info_lines.is_empty() {
                Ok(success)
            } else {
                Ok(success.with_output_line(listed.info_lines.join("\n")))
            }
        }
        "summary" => {
            let ms = MeasurementSet::open(&vis).map_err(|err| map_ms_err(err).at("vis"))?;
            let (summary, _) = ListObsSummary::from_casa_task(&ms, &ListObsOptions::default())
                .map_err(|err| TaskFailure::execution(err.to_string()))?;
            let text = summary.render_tool_text();
            let success = ms_wave2_success(
                CasaValue::None,
                MsWave2TaskResult::Vishead,
                serde_json::json!({ "mode": "summary" }),
            )?;
            Ok(success.with_output_line(text))
        }
        "get" => {
            let hdkey = task.required_text("hdkey")?;
            let hdindex = parse_hdindex(task.text("hdindex")?.as_deref())?;
            let entry = vishead_get_path(&vis, &hdkey, hdindex).map_err(map_ms_err)?;
            tracing::info!("{hdkey}: {}", entry.display);
            let value = entry_to_casa(entry)?;
            ms_wave2_success(
                value,
                MsWave2TaskResult::Vishead,
                serde_json::json!({ "mode": "get", "hdkey": hdkey }),
            )
        }
        "put" => {
            let hdkey = task.required_text("hdkey")?;
            let hdindex = parse_hdindex(task.text("hdindex")?.as_deref())?;
            let hdvalue = task
                .value("hdvalue")
                .ok_or_else(|| TaskFailure::validation("missing hdvalue").at("hdvalue"))?;
            let put_val = parameter_to_put_value(hdvalue)?;
            vishead_put(&vis, &hdkey, hdindex, &put_val).map_err(map_ms_err)?;
            tracing::info!("{hdkey} set to {hdvalue:?}");
            ms_wave2_success(
                CasaValue::None,
                MsWave2TaskResult::Vishead,
                serde_json::json!({ "mode": "put", "hdkey": hdkey }),
            )
        }
        other => Err(TaskFailure::validation(format!("unallowed value {other}")).at("mode")),
    }
}

fn parse_hdindex(raw: Option<&str>) -> Result<Option<usize>, TaskFailure> {
    let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let parsed: isize = text
        .parse()
        .map_err(|_| TaskFailure::execution(format!("Illegal index {text}")).at("hdindex"))?;
    usize::try_from(parsed)
        .map_err(|_| TaskFailure::execution(format!("Illegal index {text}")).at("hdindex"))
        .map(Some)
}

fn parameter_to_scalar(val: &ParameterValue) -> Result<ScalarValue, TaskFailure> {
    match val {
        ParameterValue::String(s) => Ok(ScalarValue::String(s.clone())),
        ParameterValue::Integer(i) => Ok(ScalarValue::Int64(*i)),
        ParameterValue::Float(f) => Ok(ScalarValue::Float64(*f)),
        ParameterValue::Bool(b) => Ok(ScalarValue::Bool(*b)),
        ParameterValue::ScalarArray(inner) | ParameterValue::NumpyScalar { value: inner, .. } => {
            parameter_to_scalar(inner)
        }
        other => Err(TaskFailure::validation(format!(
            "unsupported hdvalue {other:?} for vishead put"
        ))
        .at("hdvalue")),
    }
}

fn parameter_to_put_value(val: &ParameterValue) -> Result<VisHeadPutValue, TaskFailure> {
    match val {
        ParameterValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(parameter_to_scalar(item)?);
            }
            Ok(VisHeadPutValue::ScalarColumn(out))
        }
        ParameterValue::ScalarArray(inner) | ParameterValue::NumpyScalar { value: inner, .. } => {
            parameter_to_put_value(inner)
        }
        other => Ok(VisHeadPutValue::Scalar(parameter_to_scalar(other)?)),
    }
}

fn entry_to_casa(entry: VisHeadEntry) -> Result<CasaValue, TaskFailure> {
    let val_casa = match entry.value {
        VisHeadValue::Cell(val) => casacore_to_casa_checked(&val)?,
        VisHeadValue::ScalarColumn(scalars) => scalar_column_to_casa(&scalars)?,
        VisHeadValue::VarRows(rows) => {
            let mut entries = Vec::with_capacity(rows.len());
            for (k, cell) in rows {
                let value = match cell {
                    Some(arr) => {
                        let mut value = casacore_to_casa_checked(&Value::Array(arr))?;
                        append_singleton_axis(&mut value);
                        value
                    }
                    None => CasaValue::Bool { value: false },
                };
                entries.push(CasaEntry {
                    key: CasaKey::String(k),
                    value,
                });
            }
            CasaValue::Dict { entries }
        }
        VisHeadValue::ArrayColumn(arrays) => {
            let mut items = Vec::with_capacity(arrays.len());
            for arr in arrays {
                items.push(casacore_to_casa_checked(&Value::Array(arr))?);
            }
            CasaValue::List { items }
        }
    };
    let kw_casa = casacore_to_casa_checked(&Value::Record(entry.column_keywords))?;
    Ok(CasaValue::List {
        items: vec![val_casa, kw_casa],
    })
}

fn append_singleton_axis(value: &mut CasaValue) {
    match value {
        CasaValue::BoolArray { shape, .. }
        | CasaValue::IntArray { shape, .. }
        | CasaValue::UInt64Array { shape, .. }
        | CasaValue::FloatArray { shape, .. }
        | CasaValue::ComplexArray { shape, .. }
        | CasaValue::StrArray { shape, .. } => shape.push(1),
        _ => unreachable!("casacore array converts to a CasaValue array"),
    }
}

fn scalar_column_to_casa(scalars: &[ScalarValue]) -> Result<CasaValue, TaskFailure> {
    let len = scalars.len();
    let arr = match scalars.first() {
        Some(ScalarValue::String(_)) => {
            let items: Vec<String> = scalars
                .iter()
                .map(|s| match s {
                    ScalarValue::String(text) => text.clone(),
                    other => format!("{other:?}"),
                })
                .collect();
            ArrayValue::from_string_vec(items)
        }
        Some(ScalarValue::Bool(_)) => {
            let items: Vec<bool> = scalars
                .iter()
                .map(|s| matches!(s, ScalarValue::Bool(true)))
                .collect();
            ArrayValue::Bool(ArrayD::from_shape_vec(IxDyn(&[len]), items).unwrap())
        }
        Some(ScalarValue::Int32(_) | ScalarValue::Int64(_) | ScalarValue::Int16(_)) => {
            let items: Vec<i64> = scalars
                .iter()
                .map(|s| match s {
                    ScalarValue::Int32(v) => i64::from(*v),
                    ScalarValue::Int64(v) => *v,
                    ScalarValue::Int16(v) => i64::from(*v),
                    _ => 0,
                })
                .collect();
            ArrayValue::Int64(ArrayD::from_shape_vec(IxDyn(&[len]), items).unwrap())
        }
        _ => {
            let items: Vec<f64> = scalars
                .iter()
                .map(|s| match s {
                    ScalarValue::Float64(v) => *v,
                    ScalarValue::Float32(v) => f64::from(*v),
                    _ => 0.0,
                })
                .collect();
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[len]), items).unwrap())
        }
    };
    casacore_to_casa_checked(&Value::Array(arr))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::process::Command;

    use casa_contracts::TaskReply;
    use casa_core::RecordValue;
    use casa_ms::measurement_set_table_options;
    use casa_tables::{TableOptions, TableWriteLock};

    use super::*;
    use crate::{NativeTaskOptions, run_task_in_process};

    fn unpack_fixture(root: &Path, rel_archive: &str, flags: &str, name: &str) -> PathBuf {
        let archive = Path::new(env!("CARGO_MANIFEST_DIR")).join(rel_archive);
        let status = Command::new("tar")
            .arg(flags)
            .arg(&archive)
            .arg("-C")
            .arg(root)
            .status()
            .expect("run tar");
        assert!(status.success(), "tar failed for {}", archive.display());
        root.join(name)
    }

    fn run_vishead(vis: &Path, params: &[(&str, ParameterValue)]) -> (TaskReply, Vec<String>) {
        let mut values = BTreeMap::new();
        values.insert(
            "vis".to_string(),
            ParameterValue::String(vis.to_string_lossy().into_owned()),
        );
        for (key, value) in params {
            values.insert((*key).to_string(), value.clone());
        }
        run_task_in_process(
            "vishead",
            values,
            &BTreeMap::new(),
            &BTreeMap::new(),
            vis.parent().unwrap(),
            &NativeTaskOptions::default(),
        )
    }

    fn expect_succeeded(reply: TaskReply) -> CasaValue {
        match reply {
            TaskReply::Succeeded { value, .. } => value,
            other => panic!("expected TaskReply::Succeeded, got {other:?}"),
        }
    }

    fn dict_entry<'a>(dict: &'a CasaValue, key: &str) -> &'a CasaValue {
        let CasaValue::Dict { entries } = dict else {
            panic!("expected CasaValue::Dict, got {dict:?}");
        };
        &entries
            .iter()
            .find(|entry| entry.key == CasaKey::String(key.to_string()))
            .unwrap_or_else(|| panic!("missing key {key}"))
            .value
    }

    fn first_tuple_item(value: &CasaValue) -> &CasaValue {
        let CasaValue::List { items } = value else {
            panic!("expected (value, colkeywords) list, got {value:?}");
        };
        assert_eq!(items.len(), 2);
        &items[0]
    }

    fn entry_for(value: VisHeadValue) -> VisHeadEntry {
        VisHeadEntry {
            keyword: "test".into(),
            value,
            column_keywords: RecordValue::default(),
            display: String::new(),
        }
    }

    #[test]
    fn var_rows_append_row_axis_preserve_order_and_separate_undefined() {
        // Non-trivial [2, 2] cell preserves Fortran order when appending trailing row axis.
        let mat = ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![1.0_f64, 2.0, 3.0, 4.0]).unwrap();
        let converted = entry_to_casa(entry_for(VisHeadValue::VarRows(vec![
            ("r1".into(), Some(ArrayValue::Float64(mat))),
            ("r2".into(), Some(ArrayValue::from_string_vec(vec![]))),
            ("r3".into(), None),
        ])))
        .unwrap();
        let dict = first_tuple_item(&converted);
        let CasaValue::FloatArray { shape, data, .. } = dict_entry(dict, "r1") else {
            panic!("expected FloatArray for r1");
        };
        assert_eq!(shape, &[2, 2, 1]);
        let vals: Vec<f64> = data.iter().map(|v| v.0).collect();
        assert_eq!(vals, vec![1.0, 3.0, 2.0, 4.0]);

        let CasaValue::StrArray { shape, data } = dict_entry(dict, "r2") else {
            panic!("expected StrArray for r2");
        };
        assert_eq!(shape, &[0, 1]);
        assert!(data.is_empty());

        assert_eq!(dict_entry(dict, "r3"), &CasaValue::Bool { value: false });

        let empty_dict = entry_to_casa(entry_for(VisHeadValue::VarRows(vec![]))).unwrap();
        assert_eq!(
            first_tuple_item(&empty_dict),
            &CasaValue::Dict { entries: vec![] }
        );

        let ptc_cell = ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![1.0_f64, 2.0]).unwrap();
        let cell_out = entry_to_casa(entry_for(VisHeadValue::Cell(Value::Array(
            ArrayValue::Float64(ptc_cell),
        ))))
        .unwrap();
        let CasaValue::FloatArray { shape, .. } = first_tuple_item(&cell_out) else {
            panic!("expected FloatArray cell");
        };
        assert_eq!(shape, &[2, 1]);
    }

    #[test]
    fn vishead_task_trial_shapes() {
        let tmp = tempfile::tempdir().unwrap();
        let trial = unpack_fixture(
            tmp.path(),
            "../../libs/casacore/casa-ms/tests/fixtures/ms_trial/ms_trial.ms.tgz",
            "-xzf",
            "ms_trial.ms",
        );

        let ptcs = expect_succeeded(
            run_vishead(
                &trial,
                &[
                    ("mode", ParameterValue::String("get".into())),
                    ("hdkey", ParameterValue::String("ptcs".into())),
                ],
            )
            .0,
        );
        let CasaValue::FloatArray { shape, .. } = dict_entry(first_tuple_item(&ptcs), "r1") else {
            panic!("expected FloatArray for trial ptcs r1");
        };
        assert_eq!(shape, &[2, 1, 1]);

        let ptcs0 = expect_succeeded(
            run_vishead(
                &trial,
                &[
                    ("mode", ParameterValue::String("get".into())),
                    ("hdkey", ParameterValue::String("ptcs".into())),
                    ("hdindex", ParameterValue::String("0".into())),
                ],
            )
            .0,
        );
        let CasaValue::FloatArray { shape, .. } = first_tuple_item(&ptcs0) else {
            panic!("expected FloatArray for trial ptcs[0]");
        };
        assert_eq!(shape, &[2, 1]);

        let sched = expect_succeeded(
            run_vishead(
                &trial,
                &[
                    ("mode", ParameterValue::String("get".into())),
                    ("hdkey", ParameterValue::String("schedule".into())),
                ],
            )
            .0,
        );
        let CasaValue::StrArray { shape, data } = dict_entry(first_tuple_item(&sched), "r1") else {
            panic!("expected StrArray for trial schedule r1");
        };
        assert_eq!(shape, &[1, 1]);
        assert_eq!(data, &["synthetic".to_string()]);
    }

    #[test]
    fn vishead_task_multifield_undefined_and_empty() {
        let tmp = tempfile::tempdir().unwrap();
        let multi = unpack_fixture(
            tmp.path(),
            "../../libs/casacore/casa-ms/tests/fixtures/mssel_test_small_multifield_spw.ms.tgz",
            "-xzf",
            "mssel_test_small_multifield_spw.ms",
        );
        let (reply, lines) = run_vishead(
            &multi,
            &[
                ("mode", ParameterValue::String("list".into())),
                (
                    "listitems",
                    ParameterValue::Array(vec![
                        ParameterValue::String("ptcs".into()),
                        ParameterValue::String("schedule".into()),
                    ]),
                ),
            ],
        );
        let listed = expect_succeeded(reply);
        let ptcs_dict = first_tuple_item(dict_entry(&listed, "ptcs"));
        let CasaValue::Dict { entries } = ptcs_dict else {
            panic!("expected dict for multifield ptcs");
        };
        assert_eq!(entries.len(), 9);
        let sched_dict = first_tuple_item(dict_entry(&listed, "schedule"));
        assert_eq!(
            dict_entry(sched_dict, "r1"),
            &CasaValue::Bool { value: false }
        );
        for row in 2..=5 {
            let CasaValue::StrArray { shape, data } = dict_entry(sched_dict, &format!("r{row}"))
            else {
                panic!("expected StrArray for r{row}");
            };
            assert_eq!(shape, &[0, 1]);
            assert!(data.is_empty());
        }
        assert!(lines.iter().any(|l| l.contains("schedule: False")));
        assert!(!matches!(
            run_vishead(
                &multi,
                &[
                    ("mode", ParameterValue::String("get".into())),
                    ("hdkey", ParameterValue::String("schedule".into())),
                    ("hdindex", ParameterValue::String("0".into())),
                ],
            )
            .0,
            TaskReply::Succeeded { .. }
        ));
    }

    #[test]
    fn vishead_task_baseline2_schedule_undefined_then_defined_empty() {
        let tmp = tempfile::tempdir().unwrap();
        let ms_path = unpack_fixture(
            tmp.path(),
            "../../frontends/casars-python/python/tests/data/casa_blcal.tar.xz",
            "-xJf",
            "baseline-2.ms",
        );
        let undef = expect_succeeded(
            run_vishead(
                &ms_path,
                &[
                    ("mode", ParameterValue::String("get".into())),
                    ("hdkey", ParameterValue::String("schedule".into())),
                ],
            )
            .0,
        );
        assert_eq!(
            dict_entry(first_tuple_item(&undef), "r1"),
            &CasaValue::Bool { value: false }
        );

        let obs_path = ms_path.join("OBSERVATION");
        let mut lock = TableWriteLock::acquire_to_reread(&obs_path, 0).unwrap();
        let mut obs = lock.open_table(TableOptions::new(&obs_path)).unwrap();
        obs.cell_accessor_mut(0, "SCHEDULE")
            .unwrap()
            .set(Value::Array(ArrayValue::from_string_vec(vec![])))
            .unwrap();
        lock.record_write();
        obs.prepare_write()
            .using_write_lock(Some(&lock))
            .save(measurement_set_table_options(&obs_path))
            .unwrap();
        lock.release().unwrap();

        let empty = expect_succeeded(
            run_vishead(
                &ms_path,
                &[
                    ("mode", ParameterValue::String("get".into())),
                    ("hdkey", ParameterValue::String("schedule".into())),
                ],
            )
            .0,
        );
        let CasaValue::StrArray { shape, data } = dict_entry(first_tuple_item(&empty), "r1") else {
            panic!("expected StrArray for defined-empty schedule r1");
        };
        assert_eq!(shape, &[0, 1]);
        assert!(data.is_empty());

        let empty0 = expect_succeeded(
            run_vishead(
                &ms_path,
                &[
                    ("mode", ParameterValue::String("get".into())),
                    ("hdkey", ParameterValue::String("schedule".into())),
                    ("hdindex", ParameterValue::String("0".into())),
                ],
            )
            .0,
        );
        let CasaValue::StrArray { shape, data } = first_tuple_item(&empty0) else {
            panic!("expected StrArray for defined-empty schedule[0]");
        };
        assert_eq!(shape, &[0]);
        assert!(data.is_empty());
    }
}
