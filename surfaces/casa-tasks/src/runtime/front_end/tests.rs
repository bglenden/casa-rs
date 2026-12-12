// SPDX-License-Identifier: LGPL-3.0-or-later

use std::cell::RefCell;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use casa_contracts::{
    ProviderCliMachineActions, ProviderCliProjection, ProviderProjectionMetadata,
    ProviderProtocolDescriptor, ProviderSurfaceKind, TaskOperationDescriptor, TaskProviderContract,
    TaskProviderSchemas, TaskReply, TaskSemanticContract, builtin_surface_bundle,
    merged_components,
};
use serde_json::json;

use super::*;
use crate::runtime::{ManagedProfileKind, ManagedStateStore};

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct Request {
    imagename: Vec<String>,
}

/// A provider contract hosting `imstat` (the default) and `imhead`.
fn contract() -> TaskProviderContract {
    contract_hosting(&["imstat", "imhead"])
}

#[test]
fn deferred_schema_matches_eager_discovery_and_validation() {
    let eager = TaskFrontEnd::new("imexplore", contract(), &["imstat", "imhead"], |_| {
        TaskSuccess::new(CasaValue::None, &())
    })
    .unwrap();
    let deferred = TaskFrontEnd::new_with_deferred_schema(
        "imexplore",
        contract(),
        &["imstat", "imhead"],
        |_| TaskSuccess::new(CasaValue::None, &()),
    )
    .unwrap();
    for action in ["--help", "--json-schema", "--protocol-info", "--show"] {
        assert_eq!(
            deferred.dispatch(&args(&[action])),
            eager.dispatch(&args(&[action]))
        );
    }
    // A reused front end returns the same cached schema on later requests.
    assert_eq!(
        deferred.dispatch(&args(&["--json-schema"])),
        eager.dispatch(&args(&["--json-schema"]))
    );

    // Invalid user input still goes through the same parameter validation.
    let workspace = tempfile::tempdir().unwrap();
    let request = workspace.path().join("invalid.json");
    std::fs::write(
        &request,
        json!({"surface": "imhead", "values": {"imagename": 123}}).to_string(),
    )
    .unwrap();
    let args = args(&["--json-run", request.to_str().unwrap()]);
    let refused = deferred.dispatch(&args);
    assert_ne!(refused.code, 0);
    assert_eq!(refused, eager.dispatch(&args));

    let mut invalid = contract();
    invalid.protocol.protocol_version = 0;
    let eager_error = TaskFrontEnd::new("imexplore", invalid.clone(), &["imhead"], |_| {
        TaskSuccess::new(CasaValue::None, &())
    })
    .err();
    let deferred_error =
        TaskFrontEnd::new_with_deferred_schema("imexplore", invalid, &["imhead"], |_| {
            TaskSuccess::new(CasaValue::None, &())
        })
        .err();
    assert!(eager_error.is_some());
    assert_eq!(deferred_error, eager_error);
}

#[test]
fn compiled_contract_matches_eager_discovery_and_user_validation() {
    let eager = TaskFrontEnd::new("imexplore", contract(), &["imstat", "imhead"], |_| {
        TaskSuccess::new(CasaValue::None, &())
    })
    .unwrap();
    let mut source = contract();
    source.validate().unwrap();
    let hosted = ["imstat", "imhead"]
        .into_iter()
        .map(|id| {
            source
                .parameter_surfaces
                .iter()
                .find(|bundle| bundle.surface.id() == id)
                .unwrap()
                .clone()
        })
        .collect();
    let protocol = source.protocol.clone();
    source
        .semantic
        .front_end
        .get_or_insert_with(Default::default);
    let document = Box::leak(
        serde_json::to_string(&serde_json::to_value(&source).unwrap())
            .unwrap()
            .into_boxed_str(),
    );
    let compiled =
        TaskFrontEnd::new_with_compiled_contract("imexplore", protocol, hosted, document, |_| {
            TaskSuccess::new(CasaValue::None, &())
        })
        .unwrap();
    for action in ["--help", "--json-schema", "--protocol-info", "--show"] {
        assert_eq!(
            compiled.dispatch(&args(&[action])),
            eager.dispatch(&args(&[action]))
        );
    }
    let workspace = tempfile::tempdir().unwrap();
    let request = workspace.path().join("invalid.json");
    std::fs::write(
        &request,
        json!({"surface": "imhead", "values": {"imagename": 123}}).to_string(),
    )
    .unwrap();
    let args = args(&["--json-run", request.to_str().unwrap()]);
    let refused = compiled.dispatch(&args);
    assert_ne!(refused.code, 0);
    assert_eq!(refused, eager.dispatch(&args));
}

/// A provider contract carrying the builtin `surfaces`.
fn contract_hosting(surfaces: &[&str]) -> TaskProviderContract {
    let request_schema = schemars::schema_for!(Request);
    let result_schema = schemars::schema_for!(Request);
    TaskProviderContract {
        protocol: ProviderProtocolDescriptor::new("test", 1, ProviderSurfaceKind::Task, "1"),
        semantic: TaskSemanticContract {
            request_schema: request_schema.clone(),
            result_schema: result_schema.clone(),
            operations: vec![TaskOperationDescriptor {
                name: "run".into(),
                request_kind: "run".into(),
                result_kind: None,
            }],
            front_end: None,
        },
        components: merged_components([&request_schema, &result_schema]),
        annotations: json!({}),
        projections: ProviderProjectionMetadata {
            cli: Some(ProviderCliProjection {
                machine_actions: ProviderCliMachineActions {
                    json_schema: Some("--json-schema".into()),
                    protocol_info: Some("--protocol-info".into()),
                    json_run: Some("--json-run <SOURCE>".into()),
                },
            }),
            python: None,
        },
        parameter_surfaces: surfaces
            .iter()
            .map(|id| builtin_surface_bundle(id).unwrap())
            .collect(),
        domain_schemas: TaskProviderSchemas {
            request_schema,
            result_schema,
        },
    }
}

/// Every call the fake task received, as `surface:image`.
type Calls = RefCell<Vec<String>>;

/// A front end whose task fails for `fail.image`, refuses `refuse.image` and
/// returns the image name otherwise.
fn front_end(
    calls: &Calls,
) -> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> + '_> {
    TaskFrontEnd::new("imexplore", contract(), &["imstat", "imhead"], move |run| {
        let image = run.plain_values()["imagename"][0]
            .as_str()
            .unwrap()
            .to_string();
        calls
            .borrow_mut()
            .push(format!("{}:{image}", run.surface()));
        match image.as_str() {
            "fail.image" => Err(TaskFailure::execution("the image is unreadable")),
            "refuse.image" => Err(TaskFailure::validation("no such image").at("imagename")),
            _ => TaskSuccess::new(
                CasaValue::dict([("image", CasaValue::string(image))]),
                &json!({"kind": "statistics"}),
            ),
        }
    })
    .unwrap()
}

fn args(values: &[&str]) -> Vec<OsString> {
    values.iter().map(OsString::from).collect()
}

fn in_workspace(workspace: &Path, values: &[&str]) -> Vec<OsString> {
    let mut all = args(values);
    all.extend(args(&["--workspace", workspace.to_str().unwrap()]));
    all
}

fn managed(workspace: &Path, surface: &str, kind: ManagedProfileKind) -> Option<String> {
    let store = ManagedStateStore::for_workspace(workspace);
    std::fs::read_to_string(store.profile_path(surface, kind).unwrap()).ok()
}

fn last_files(workspace: &Path) -> (Option<String>, Option<String>) {
    (
        managed(workspace, "imstat", ManagedProfileKind::Last),
        managed(workspace, "imstat", ManagedProfileKind::LastSuccessful),
    )
}

#[test]
fn a_command_line_records_last_and_promotes_it_only_after_success() {
    let calls = Calls::default();
    let front_end = front_end(&calls);
    let workspace = tempfile::tempdir().unwrap();

    let ok = front_end.dispatch(&in_workspace(workspace.path(), &["first.image"]));
    assert_eq!(ok.code, 0, "{ok:?}");
    assert_eq!(ok.stdout, "{\n  \"image\": \"first.image\"\n}\n");
    let (last, successful) = last_files(workspace.path());
    assert!(last.unwrap().contains("first.image"));
    assert!(successful.unwrap().contains("first.image"));

    let failed = front_end.dispatch(&in_workspace(workspace.path(), &["fail.image"]));
    assert_eq!(failed.code, 1);
    assert_eq!(failed.stderr, ["Error: the image is unreadable"]);
    let (last, successful) = last_files(workspace.path());
    assert!(last.unwrap().contains("fail.image"));
    assert!(successful.unwrap().contains("first.image"));

    let refused = front_end.dispatch(&in_workspace(workspace.path(), &["refuse.image"]));
    assert_eq!(refused.code, 2);
    // Astra's #962 F5: a command line names the parameter at fault, as the
    // reply's `parameter` does, when the message does not.
    assert_eq!(
        refused.stderr,
        ["Error: parameter \"imagename\": no such image"]
    );
    assert!(
        last_files(workspace.path())
            .1
            .unwrap()
            .contains("first.image")
    );
}

#[test]
fn no_save_last_leaves_existing_last_files_untouched() {
    let calls = Calls::default();
    let front_end = front_end(&calls);
    let workspace = tempfile::tempdir().unwrap();
    front_end.dispatch(&in_workspace(workspace.path(), &["first.image"]));
    let before = last_files(workspace.path());

    for image in ["second.image", "fail.image"] {
        let output =
            front_end.dispatch(&in_workspace(workspace.path(), &[image, "--no-save-last"]));
        assert_ne!(output.code, 2, "{output:?}");
        assert_eq!(last_files(workspace.path()), before, "{image}");
    }
    assert_eq!(calls.borrow().len(), 3);
}

#[test]
fn json_run_writes_one_typed_reply_and_no_last() {
    let calls = Calls::default();
    let front_end = front_end(&calls);
    let workspace = tempfile::tempdir().unwrap();
    front_end.dispatch(&in_workspace(workspace.path(), &["first.image"]));
    let before = last_files(workspace.path());

    let request = |values: serde_json::Value| {
        let path = workspace.path().join("request.json");
        std::fs::write(&path, values.to_string()).unwrap();
        front_end.dispatch(&args(&["--json-run", path.to_str().unwrap()]))
    };
    let reply = |output: &FrontEndOutput| {
        assert!(output.stderr.is_empty(), "{output:?}");
        serde_json::from_str::<TaskReply>(&output.stdout).unwrap()
    };

    let ok = request(json!({"surface": "imhead", "values": {"imagename": ["x.image"]}}));
    assert_eq!(ok.code, 0);
    assert_eq!(
        reply(&ok),
        TaskReply::Succeeded {
            surface: "imhead".into(),
            value: CasaValue::dict([("image", CasaValue::string("x.image"))]),
            result: json!({"kind": "statistics"}),
        }
    );
    let failed = request(json!({"surface": "imstat", "values": {"imagename": ["fail.image"]}}));
    assert_eq!(failed.code, 1);
    assert!(matches!(
        reply(&failed),
        TaskReply::Failed {
            kind: TaskFailureKind::Execution,
            ..
        }
    ));
    let refused = request(json!({"surface": "imstat", "values": {"imagename": ["refuse.image"]}}));
    assert_eq!(refused.code, 2);
    assert!(matches!(
        reply(&refused),
        TaskReply::Failed { kind: TaskFailureKind::Validation, parameter: Some(ref name), .. }
            if name == "imagename"
    ));
    assert_eq!(last_files(workspace.path()), before);
    assert_eq!(
        classify_task_exit(
            TaskExit {
                code: Some(ok.code),
                signal: None
            },
            &ok.stdout
        ),
        TaskOutcome::Succeeded {
            surface: "imhead".into(),
            value: CasaValue::dict([("image", CasaValue::string("x.image"))]),
            result: json!({"kind": "statistics"}),
        }
    );
}

#[test]
fn task_output_lines_are_visible_for_cli_and_json_without_changing_the_reply() {
    let task = TaskFrontEnd::new(
        "imexplore",
        contract_hosting(&["imhead"]),
        &["imhead"],
        |_| {
            Ok(TaskSuccess::new(CasaValue::None, &())
                .unwrap()
                .with_output_line("INFO ::origin history"))
        },
    )
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let cli = task.dispatch(&in_workspace(
        workspace.path(),
        &["example.im", "--no-save-last"],
    ));
    assert_eq!(cli.code, 0);
    assert_eq!(cli.stderr, ["INFO ::origin history"]);
    let request = workspace.path().join("request.json");
    std::fs::write(
        &request,
        json!({"surface": "imhead", "values": {"imagename": "example.im"}}).to_string(),
    )
    .unwrap();
    let output = task.dispatch(&args(&["--json-run", request.to_str().unwrap()]));
    assert_eq!(output.stderr, ["INFO ::origin history"]);
    let reply: TaskReply = serde_json::from_str(&output.stdout).unwrap();
    assert!(matches!(
        reply,
        TaskReply::Succeeded {
            value: CasaValue::None,
            ..
        }
    ));
}

#[test]
fn json_run_refuses_what_it_cannot_resolve_before_the_task_runs() {
    let calls = Calls::default();
    let front_end = front_end(&calls);
    let workspace = tempfile::tempdir().unwrap();
    let path = workspace.path().join("request.json");
    for (request, fault) in [
        ("not json".to_string(), None),
        (json!({"surface": "split", "values": {}}).to_string(), None),
        (
            json!({"surface": "imstat", "values": {"imagename": ["x.image"], "widht": 2}})
                .to_string(),
            Some("widht"),
        ),
        // A value of the wrong type is named, though the session would
        // have refused it unnamed.
        (
            json!({"surface": "imstat", "values": {"imagename": ["x.image"], "box": 5}})
                .to_string(),
            Some("box"),
        ),
        (
            json!({"surface": "imstat", "values": {"imagename": 7}}).to_string(),
            Some("imagename"),
        ),
        (
            json!({"surface": "imstat", "values": {"imagename": null}}).to_string(),
            Some("imagename"),
        ),
        (
            json!({"surface": "imstat", "values": {}}).to_string(),
            Some("imagename"),
        ),
    ] {
        std::fs::write(&path, &request).unwrap();
        let output = front_end.dispatch(&args(&["--json-run", path.to_str().unwrap()]));
        assert_eq!(output.code, 2, "{request}: {output:?}");
        let TaskReply::Failed {
            kind, parameter, ..
        } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("{request}: expected a refusal");
        };
        assert_eq!(kind, TaskFailureKind::Validation, "{request}");
        if let Some(fault) = fault {
            assert_eq!(parameter.as_deref(), Some(fault), "{request}");
        }
    }
    let wrong = front_end.dispatch(&args(&["--json-run", path.to_str().unwrap(), "x.image"]));
    assert_eq!(wrong.code, 2);
    assert!(calls.borrow().is_empty());
}

#[test]
fn json_run_reports_casas_direct_scalar_type_refusals() {
    let surfaces = ["simobserve", "tclean", "split", "flagdata"];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |_| {
        panic!("a rejected value must not reach the task")
    })
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let path = workspace.path().join("request.json");
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../frontends/casars-python/python/tests/data/casa_task_scalar_refusals.json"
    ))
    .unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let mut values = case["args"].clone();
        if values["vis"] == "$EXISTING" {
            values["vis"] = json!(workspace.path().to_str().unwrap());
        }
        let request = json!({"surface": case["task"], "values": values});
        std::fs::write(&path, request.to_string()).unwrap();
        let output = front_end.dispatch(&args(&["--json-run", path.to_str().unwrap()]));
        let TaskReply::Failed { kind, message, .. } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("{request}: expected a refusal");
        };
        assert_eq!(kind, TaskFailureKind::Validation);
        assert_eq!(message, case["message"].as_str().unwrap(), "{request}");
    }
}

#[test]
fn json_run_reports_casas_direct_vector_type_refusals() {
    let surfaces = ["applycal", "flagdata", "fluxscale", "immoments", "imregrid"];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |_| {
        panic!("a rejected value must not reach the task")
    })
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let path = workspace.path().join("request.json");
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../frontends/casars-python/python/tests/data/casa_task_vector_refusals.json"
    ))
    .unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let mut values = case["args"].clone();
        for name in ["vis", "imagename"] {
            if values[name] == "$EXISTING" {
                values[name] = json!(workspace.path().to_str().unwrap());
            }
        }
        let request = json!({"surface": case["task"], "values": values});
        std::fs::write(&path, request.to_string()).unwrap();
        let output = front_end.dispatch(&args(&["--json-run", path.to_str().unwrap()]));
        let TaskReply::Failed { kind, message, .. } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("{request}: expected a refusal");
        };
        assert_eq!(kind, TaskFailureKind::Validation);
        assert_eq!(message, case["message"].as_str().unwrap(), "{request}");
    }
}

#[test]
fn json_run_reports_missing_tclean_visibility_before_other_parameter_errors() {
    let surfaces = ["tclean"];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |_| {
        panic!("invalid parameters must not reach tclean")
    })
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let request_path = workspace.path().join("request.json");
    let missing = workspace.path().join("missing.ms");
    let missing = missing.to_str().unwrap();
    let existing = workspace.path().to_str().unwrap();
    let second_ms = workspace.path().join("second.ms");
    std::fs::create_dir(&second_ms).unwrap();
    let comma_existing = format!("{existing},{}", second_ms.to_str().unwrap());
    let empty = "all elements of the vis vector parameter must be a path that exists \
                 (at least one element of \"['']\" does not exist)";
    let uppercase_bare = "all elements of the vis vector parameter must be a path that exists \
                          (at least one element of \"['Missing.ms']\" does not exist)";
    let scalar = format!(
        "all elements of the vis vector parameter must be a path that exists \
         (at least one element of \"['{missing}']\" does not exist)"
    );
    let vector = format!(
        "the vis parameter must be a path that exists ('['{existing}', '{missing}']' does not exist)"
    );
    for (values, parameter, expected) in [
        (
            json!({"vis": 17, "mask": 17}),
            "vis",
            Some("the vis parameter must be a path that exists ('17' does not exist)"),
        ),
        (
            json!({"vis": [17], "mask": 17}),
            "vis",
            Some("the vis parameter must be a path that exists ('[17]' does not exist)"),
        ),
        (json!({"vis": "", "mask": 17}), "vis", Some(empty)),
        (json!({"vis": "", "imsize": []}), "vis", Some(empty)),
        (json!({"vis": "", "nterms": "abc"}), "vis", Some(empty)),
        (
            json!({"vis": "", "deconvolver": "unknown"}),
            "vis",
            Some(empty),
        ),
        (json!({"mask": 17}), "vis", Some(empty)),
        (
            json!({"vis": "Missing.ms", "mask": 17}),
            "vis",
            Some(uppercase_bare),
        ),
        (json!({"vis": missing, "mask": 17}), "vis", Some(&scalar)),
        (
            json!({"vis": [existing, missing], "mask": 17}),
            "vis",
            Some(&vector),
        ),
        (json!({"vis": existing, "mask": 17}), "mask", None),
        (json!({"vis": comma_existing, "mask": 17}), "mask", None),
        (json!({"vis": [existing], "mask": 17}), "mask", None),
        (json!({"vis": missing, "unknown": true}), "unknown", None),
        (
            json!({"vis": "https://example.com/a.ms"}),
            "vis",
            Some(
                "parameter \"vis\": URL values are forbidden in profiles: \"https://example.com/a.ms\"",
            ),
        ),
        (
            json!({"vis": "$HOME/a.ms"}),
            "vis",
            Some(
                "parameter \"vis\": environment or executable expansion is forbidden in profiles: \"$HOME/a.ms\"",
            ),
        ),
    ] {
        let request = json!({"surface": "tclean", "values": values});
        std::fs::write(&request_path, request.to_string()).unwrap();
        let output = front_end.dispatch(&args(&["--json-run", request_path.to_str().unwrap()]));
        assert_eq!(output.code, EXIT_VALIDATION_FAILED, "{request}");
        let TaskReply::Failed {
            kind,
            message,
            parameter: named,
            ..
        } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("{request}: expected a refusal");
        };
        assert_eq!(kind, TaskFailureKind::Validation);
        assert_eq!(named.as_deref(), Some(parameter), "{request}");
        if let Some(expected) = expected {
            assert_eq!(message, expected, "{request}");
        }
    }
}

#[test]
fn json_run_reports_unambiguous_casa_missing_paths() {
    let surfaces = [
        "imstat",
        "imhead",
        "immoments",
        "imsubimage",
        "split",
        "exportfits",
    ];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |run| {
        let parameter = if run.surface() == "split" {
            "vis"
        } else {
            "imagename"
        };
        run.input_path(parameter)?;
        panic!("a missing input must not reach the task")
    })
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let directory = workspace.path().to_str().unwrap();
    let path = workspace.path().join("request.json");
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../frontends/casars-python/python/tests/data/casa_task_required_paths.json"
    ))
    .unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let mut values = case["args"].clone();
        for value in values.as_object_mut().unwrap().values_mut() {
            *value = match value.as_str() {
                Some("$MISSING") => json!(format!("{directory}/missing")),
                Some("$QUOTE") => json!(format!("{directory}/a'quote")),
                Some("$OUTPUT") => json!(format!("{directory}/output")),
                _ => value.clone(),
            };
        }
        let request = json!({"surface": case["task"], "values": values});
        std::fs::write(&path, request.to_string()).unwrap();
        let output = front_end.dispatch(&args(&["--json-run", path.to_str().unwrap()]));
        let TaskReply::Failed { kind, message, .. } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("{request}: expected a refusal");
        };
        assert_eq!(kind, TaskFailureKind::Validation);
        assert_eq!(
            message,
            case["message"].as_str().unwrap().replace("$TMP", directory),
            "{request}"
        );
    }
}

#[test]
fn ambiguous_path_forms_keep_the_native_diagnostic() {
    let surfaces = ["imstat"];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |run| {
        run.input_path("imagename")?;
        panic!("a missing input must not reach the task")
    })
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let path = workspace.path().join("request.json");
    for value in [
        json!("bare-missing"),
        json!([workspace.path().join("missing")]),
    ] {
        let request = json!({"surface": "imstat", "values": {"imagename": value}});
        std::fs::write(&path, request.to_string()).unwrap();
        let output = front_end.dispatch(&args(&["--json-run", path.to_str().unwrap()]));
        let TaskReply::Failed { message, .. } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("{request}: expected a refusal");
        };
        assert!(
            !message.contains("the imagename parameter must be a path that exists"),
            "{request}: {message}"
        );
    }
}

#[test]
fn scalar_native_paths_do_not_claim_the_original_spelling() {
    let surfaces = ["importfits"];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |run| {
        run.input_path("fitsimage")?;
        panic!("a missing input must not reach the task")
    })
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let missing = workspace.path().join("missing.fits");
    let path = workspace.path().join("request.json");
    for input in [
        missing.display().to_string(),
        format!(" {}", missing.display()),
        format!("{}/link/../missing.fits", workspace.path().display()),
    ] {
        let request = json!({"surface": "importfits", "values": {"fitsimage": input}});
        std::fs::write(&path, request.to_string()).unwrap();
        let output = front_end.dispatch(&args(&["--json-run", path.to_str().unwrap()]));
        let TaskReply::Failed { message, .. } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("{request}: expected a refusal");
        };
        assert!(
            !message.contains("the fitsimage parameter must be a path that exists"),
            "{request}: {message}"
        );
    }
}

#[test]
fn the_first_word_selects_a_hosted_surface() {
    let calls = Calls::default();
    let front_end = front_end(&calls);
    let workspace = tempfile::tempdir().unwrap();
    for (line, call) in [
        (vec!["x.image"], "imstat:x.image"),
        (vec!["imstat", "x.image"], "imstat:x.image"),
        (vec!["imhead", "x.image"], "imhead:x.image"),
    ] {
        let mut line = line;
        line.push("--no-save-last");
        let output = front_end.dispatch(&in_workspace(workspace.path(), &line));
        assert_eq!(output.code, 0, "{output:?}");
        assert_eq!(calls.borrow().last().unwrap(), call);
    }
}

#[test]
fn rejected_arguments_never_reach_the_task_or_last() {
    let calls = Calls::default();
    let front_end = front_end(&calls);
    let workspace = tempfile::tempdir().unwrap();
    let corrupt = workspace.path().join("corrupt.toml");
    std::fs::write(&corrupt, "[casars\nsurface = ").unwrap();
    let missing = workspace.path().join("missing.toml");
    let cases: [(&[&str], &str); 6] = [
        (&["x.image", "--confirm-overwrite"], "--confirm-overwrite"),
        (&["x.image", "--defaults", "--last"], "mutually exclusive"),
        (&["--last"], "no managed Last profile"),
        (&["--params", missing.to_str().unwrap()], "missing.toml"),
        (&["--params", corrupt.to_str().unwrap()], ""),
        (&[], "imagename"),
    ];
    for (line, message) in cases {
        let output = front_end.dispatch(&in_workspace(workspace.path(), line));
        assert_eq!(output.code, 2, "{line:?}: {output:?}");
        assert!(
            output.stderr.join("\n").contains(message),
            "{line:?}: {output:?}"
        );
    }
    assert!(calls.borrow().is_empty());
    assert_eq!(last_files(workspace.path()), (None, None));

    // A corrupt Last is reported, never replaced by Defaults or rewritten.
    let store = ManagedStateStore::for_workspace(workspace.path());
    let last = store
        .profile_path("imstat", ManagedProfileKind::Last)
        .unwrap();
    std::fs::create_dir_all(last.parent().unwrap()).unwrap();
    std::fs::write(&last, "not a profile").unwrap();
    let output = front_end.dispatch(&in_workspace(workspace.path(), &["--last", "x.image"]));
    assert_eq!(output.code, 2, "{output:?}");
    assert_eq!(std::fs::read_to_string(&last).unwrap(), "not a profile");
    assert!(calls.borrow().is_empty());
}

#[test]
fn non_executing_views_run_nothing_and_write_no_last() {
    let calls = Calls::default();
    let front_end = front_end(&calls);
    let workspace = tempfile::tempdir().unwrap();
    let saved = workspace.path().join("saved.toml");

    let show = front_end.dispatch(&in_workspace(
        workspace.path(),
        &[
            "--show",
            "x.image",
            "--save-params",
            saved.to_str().unwrap(),
        ],
    ));
    assert_eq!(show.code, 0, "{show:?}");
    assert!(show.stdout.contains("imagename"), "{}", show.stdout);
    assert!(show.stdout.contains("Override"), "{}", show.stdout);
    assert!(std::fs::read_to_string(&saved).unwrap().contains("x.image"));

    let validate = front_end.dispatch(&args(&["--validate", saved.to_str().unwrap()]));
    assert_eq!(validate.code, 0, "{validate:?}");
    assert!(validate.stdout.starts_with("valid task imstat profile"));
    let other = front_end.dispatch(&args(&["imhead", "--validate", saved.to_str().unwrap()]));
    assert_eq!(other.code, 2);

    let template = front_end.dispatch(&args(&["imhead", "--template"]));
    assert!(
        template.stdout.contains("surface = \"imhead\""),
        "{}",
        template.stdout
    );
    let surface = front_end.dispatch(&args(&["--describe"]));
    assert!(
        surface.stdout.starts_with("task imstat"),
        "{}",
        surface.stdout
    );
    let parameter = front_end.dispatch(&args(&["--describe", "imagename"]));
    assert!(
        parameter.stdout.contains("CASA name: imagename"),
        "{}",
        parameter.stdout
    );
    let combined = front_end.dispatch(&args(&["--show", "--template"]));
    assert_eq!(combined.code, 2);
    let extra = front_end.dispatch(&args(&["--template", "x.image"]));
    assert_eq!(extra.code, 2);

    assert!(calls.borrow().is_empty());
    assert_eq!(last_files(workspace.path()), (None, None));
}

#[test]
fn help_and_machine_actions_describe_the_hosted_surfaces() {
    let calls = Calls::default();
    let front_end = front_end(&calls);
    let help = front_end.dispatch(&args(&["imhead", "--help"]));
    assert_eq!(help.code, 0);
    assert!(
        help.stdout.contains("SURFACE is one of imstat, imhead"),
        "{}",
        help.stdout
    );
    assert!(
        help.stdout.contains("Parameters of imhead:"),
        "{}",
        help.stdout
    );
    assert!(help.stdout.contains("--last-successful"), "{}", help.stdout);

    let schema: serde_json::Value =
        serde_json::from_str(&front_end.dispatch(&args(&["--json-schema"])).stdout).unwrap();
    assert!(schema["semantic"]["front_end"]["reply_schema"].is_object());
    assert!(schema["semantic"]["front_end"]["run_request_schema"].is_object());
    let protocol: serde_json::Value =
        serde_json::from_str(&front_end.dispatch(&args(&["--protocol-info"])).stdout).unwrap();
    assert_eq!(protocol["protocol_name"], "test");
    assert!(calls.borrow().is_empty());
}

#[test]
fn typed_reads_follow_the_surface_and_name_the_parameter_at_fault() {
    let mut session =
        crate::runtime::ParameterSession::defaults(builtin_surface_bundle("immath").unwrap())
            .unwrap();
    for (name, value) in [
        (
            "imagename",
            casa_contracts::ParameterValue::Array(vec![
                casa_contracts::ParameterValue::String("a.image".into()),
                casa_contracts::ParameterValue::String("b.image".into()),
            ]),
        ),
        (
            "expr",
            casa_contracts::ParameterValue::String("IM0+IM1".into()),
        ),
        (
            "outfile",
            casa_contracts::ParameterValue::String("sum.image".into()),
        ),
    ] {
        session.set(name, value).unwrap();
    }
    let task = TaskInvocation::new(&session, Path::new("."));
    assert_eq!(task.paths("imagename").unwrap().len(), 2);
    let many = task.path("imagename").unwrap_err();
    assert_eq!(many.parameter.as_deref(), Some("imagename"));
    assert_eq!(task.path("outfile").unwrap(), Path::new("sum.image"));
    assert_eq!(task.required_text("expr").unwrap(), "IM0+IM1");
    assert!(!task.flag("overwrite").unwrap());
    let wrong = task.integer("overwrite").unwrap_err();
    assert_eq!(wrong.kind, TaskFailureKind::Validation);
    assert!(task.value("no_such_parameter").is_none());

    // An adapter's explicit absence ("none") reads as no value.
    let imstat =
        crate::runtime::ParameterSession::defaults(builtin_surface_bundle("imstat").unwrap())
            .unwrap();
    let task = TaskInvocation::new(&imstat, Path::new("."));
    assert_eq!(task.text("box").unwrap(), None);
    assert!(task.required_text("box").is_err());

    // Astra's #962 P2: an optional number (flagdata's thresholds) was read
    // as text, refusing every explicit value.
    let mut flagdata =
        crate::runtime::ParameterSession::defaults(builtin_surface_bundle("flagdata").unwrap())
            .unwrap();
    {
        let task = TaskInvocation::new(&flagdata, Path::new("."));
        assert_eq!(task.optional_number("timedev").unwrap(), None);
    }
    flagdata
        .set("timedev", casa_contracts::ParameterValue::Float(1.5))
        .unwrap();
    flagdata
        .set(
            "freqdev",
            casa_contracts::ParameterValue::String("none".into()),
        )
        .unwrap();
    let task = TaskInvocation::new(&flagdata, Path::new("."));
    assert_eq!(task.optional_number("timedev").unwrap(), Some(1.5));
    assert_eq!(task.optional_number("freqdev").unwrap(), None);
    let wrong = task.optional_number("mode").unwrap_err();
    assert_eq!(wrong.parameter.as_deref(), Some("mode"));
}

thread_local! {
    static ENTERED: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) };
}

/// Records the workspace a run enters.
fn record_entry(workspace: PathBuf) -> std::io::Result<()> {
    ENTERED.with_borrow_mut(|entered| entered.push(workspace));
    Ok(())
}

fn refuse_entry(_: PathBuf) -> std::io::Result<()> {
    Err(std::io::Error::other("permission denied"))
}

#[test]
fn a_command_line_run_enters_its_absolute_workspace_before_the_task() {
    // Astra's #956 P1: a binary started directly resolved a run's relative
    // paths against the process directory, not its --workspace.
    let calls = Calls::default();
    let front_end = front_end(&calls);
    let workspace = tempfile::tempdir().unwrap();
    let entered = || ENTERED.with_borrow_mut(std::mem::take);

    let ran = front_end.dispatch_entering(
        &in_workspace(workspace.path(), &["x.image"]),
        Some(record_entry),
    );
    assert_eq!(ran.code, 0, "{ran:?}");
    assert_eq!(entered(), [std::path::absolute(workspace.path()).unwrap()]);
    assert!(last_files(workspace.path()).1.is_some());

    // Nothing but a command-line run enters a workspace.
    let request = workspace.path().join("request.json");
    std::fs::write(
        &request,
        r#"{"surface":"imstat","values":{"imagename":"x.image"}}"#,
    )
    .unwrap();
    for line in [
        args(&["--json-run", request.to_str().unwrap()]),
        in_workspace(workspace.path(), &["--show", "x.image"]),
        args(&["--template"]),
    ] {
        let output = front_end.dispatch_entering(&line, Some(record_entry));
        assert_eq!(output.code, 0, "{line:?}: {output:?}");
    }
    assert!(entered().is_empty());

    // A workspace it cannot enter refuses the run before the task or Last;
    // the default workspace, the current directory, is named absolute.
    let before = last_files(workspace.path());
    for (line, named) in [
        (
            in_workspace(workspace.path(), &["other.image"]),
            workspace.path().to_path_buf(),
        ),
        (args(&["other.image"]), std::env::current_dir().unwrap()),
    ] {
        let refused = front_end.dispatch_entering(&line, Some(refuse_entry));
        assert_eq!(refused.code, 2, "{line:?}");
        assert_eq!(
            refused.stderr,
            [format!(
                "Error: cannot enter workspace {}: permission denied",
                named.display()
            )]
        );
    }
    assert_eq!(last_files(workspace.path()), before);
    assert_eq!(*calls.borrow(), ["imstat:x.image", "imstat:x.image"]);
}

/// A front end hosting imregrid, recording each run's template.
fn imregrid_front_end(
    templates: &Calls,
) -> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> + '_> {
    TaskFrontEnd::new(
        "imregrid",
        contract_hosting(&["imregrid"]),
        &["imregrid"],
        move |run| {
            let template = run.plain_values()["template"].as_str().unwrap().to_string();
            templates.borrow_mut().push(template);
            TaskSuccess::new(CasaValue::None, &())
        },
    )
    .unwrap()
}

#[test]
fn imregrids_template_reaches_its_parameter_through_full_dispatch() {
    // Astra's #947 F1 probe: dispatch took --template for the profile.
    let templates = Calls::default();
    let front_end = imregrid_front_end(&templates);
    let workspace = tempfile::tempdir().unwrap();
    for spelling in [
        &["--template", "target.image"][..],
        &["--template=target.image"][..],
    ] {
        let mut line = args(&["--imagename", "input.image"]);
        line.extend(args(spelling));
        line.extend(args(&["--outfile", "out.image", "--no-save-last"]));
        line.extend(args(&["--workspace", workspace.path().to_str().unwrap()]));
        let ran = front_end.dispatch(&line);
        assert_eq!(ran.code, 0, "{spelling:?}: {ran:?}");
    }
    assert_eq!(*templates.borrow(), ["target.image", "target.image"]);

    let shown = front_end.dispatch(&args(&["--show", "--template", "target.image"]));
    assert_eq!(shown.code, 0, "{shown:?}");
    assert!(shown.stdout.contains("target.image"), "{}", shown.stdout);
    let profile = front_end.dispatch(&args(&["--profile-template"]));
    assert_eq!(profile.code, 0, "{profile:?}");
    assert!(profile.stdout.contains("surface = \"imregrid\""));
    let help = front_end.dispatch(&args(&["--help"]));
    assert!(help.stdout.contains("imregrid --profile-template |"));
    assert!(!help.stdout.contains("--template |"), "{}", help.stdout);
    assert_eq!(templates.borrow().len(), 2);
}

/// Every spelling the front end owns, with a value where it takes one.
const FRONT_END_SPELLINGS: &[&str] = &[
    "--help",
    "-h",
    "--json-schema",
    "--protocol-info",
    "--json-run",
    "--template",
    "--profile-template",
    "--describe",
    "--validate",
    "--show",
    "--defaults",
    "--last",
    "--last-successful",
    "--params",
    "--workspace",
    "--save-params",
    "--no-save-last",
    "--unset",
];

#[test]
fn every_front_end_spelling_does_its_action_through_full_dispatch_on_every_surface() {
    // Only imregrid declares one of the front end's spellings; a surface that
    // starts to must make the same visible choice here.
    let collisions = [("imregrid", "--template")];
    let catalog = casa_contracts::builtin_surface_catalog().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let directory = workspace.path().to_str().unwrap();
    let missing = workspace.path().join("missing.toml");
    let missing = missing.to_str().unwrap();
    let saved = workspace.path().join("saved.toml");
    let saved = saved.to_str().unwrap();
    for surface in &catalog.surfaces {
        let id = surface.id();
        let ran = std::cell::Cell::new(false);
        let front_end = TaskFrontEnd::new(
            id,
            contract_hosting(&[id]),
            &[id],
            |_: &TaskInvocation<'_>| {
                ran.set(true);
                TaskSuccess::new(CasaValue::None, &())
            },
        )
        .unwrap();
        let bundle = builtin_surface_bundle(id).unwrap();
        let first = &bundle.surface.bindings()[0].name;
        for spelling in FRONT_END_SPELLINGS {
            let declared = crate::runtime::cli::surface_declares_flag(&bundle, spelling);
            assert_eq!(
                declared,
                collisions.contains(&(id, *spelling)),
                "{id} declares {spelling}: record the choice in this test"
            );
            if declared {
                let shown = front_end.dispatch(&args(&["--show", spelling, "chosen.value"]));
                assert_eq!(shown.code, 0, "{id} {spelling}: {shown:?}");
                assert!(shown.stdout.contains("chosen.value"), "{id} {spelling}");
                continue;
            }
            let (line, code, expect): (Vec<&str>, i32, &str) = match *spelling {
                "--help" | "-h" => (vec![spelling], 0, "Usage:"),
                "--json-schema" => (vec![spelling], 0, "\"front_end\""),
                "--protocol-info" => (vec![spelling], 0, "\"protocol_name\""),
                "--json-run" => (vec![spelling, missing], 2, "failed to read JSON request"),
                "--template" | "--profile-template" => (vec![spelling], 0, "[casars]"),
                "--describe" => (vec![spelling], 0, "task "),
                "--validate" => (vec![spelling, missing], 2, ""),
                "--show" => (vec![spelling], 0, "source Defaults"),
                "--defaults" | "--no-save-last" => (vec!["--show", spelling], 0, "source Defaults"),
                "--last" | "--last-successful" => {
                    (vec!["--show", spelling, "--workspace", directory], 2, "")
                }
                "--params" => (vec!["--show", spelling, missing], 2, ""),
                "--workspace" => (vec!["--show", spelling, directory], 0, "source Defaults"),
                "--unset" => (vec!["--show", spelling, first], 0, "source Defaults"),
                "--save-params" => {
                    // A surface with a required parameter has no sparse
                    // profile until it is set.
                    let output = front_end.dispatch(&args(&["--show", spelling, saved]));
                    let text = output.stdout + &output.stderr.join("\n");
                    let expect = if output.code == 0 {
                        "saved "
                    } else {
                        "required parameter"
                    };
                    assert!(text.contains(expect), "{id} {spelling}: {text}");
                    continue;
                }
                other => panic!("no expectation for {other}"),
            };
            let output = front_end.dispatch(&args(&line));
            assert_eq!(output.code, code, "{id} {line:?}: {output:?}");
            let text = output.stdout + &output.stderr.join("\n");
            assert!(text.contains(expect), "{id} {line:?}: {text}");
        }
        assert!(!ran.get(), "{id}: a front-end spelling ran the task");
    }
}

#[test]
fn a_front_end_hosts_only_surfaces_its_contract_carries() {
    let error = TaskFrontEnd::new("x", contract(), &["split"], |_: &TaskInvocation<'_>| {
        TaskSuccess::new(CasaValue::None, &())
    })
    .err()
    .unwrap();
    assert!(error.contains("split"), "{error}");
}

#[test]
fn command_line_reports_missing_tclean_visibility_before_other_parameter_errors() {
    let surfaces = ["tclean"];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |_| {
        panic!("invalid parameters must not reach tclean")
    })
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    std::fs::create_dir(workspace.path().join("input.ms")).unwrap();
    let run = |flags: &[&str]| {
        let mut argv = args(&["--workspace", workspace.path().to_str().unwrap()]);
        argv.extend(args(flags));
        let output = front_end.dispatch(&argv);
        assert_eq!(output.code, EXIT_VALIDATION_FAILED, "{flags:?}");
        output.stderr.join("\n")
    };
    for flags in [
        &["--nterms", "abc"][..],
        &["--nterms", "abc", "--vis="],
        &["--vis", "", "--deconvolver", "unknown"],
    ] {
        assert_eq!(
            run(flags),
            r#"Error: all elements of the vis vector parameter must be a path that exists (at least one element of "['']" does not exist)"#
        );
    }
    for flags in [
        ["--nterms=abc", "--vis=./missing.ms"],
        ["--vis=./missing.ms", "--nterms=abc"],
    ] {
        assert_eq!(
            run(&flags),
            r#"Error: all elements of the vis vector parameter must be a path that exists (at least one element of "['./missing.ms']" does not exist)"#
        );
    }
    for flags in [
        &["--vis=input.ms", "--nterms=abc"][..],
        &["--last", "--nterms=abc"],
    ] {
        let error = run(flags);
        assert!(error.contains("nterms"), "{error}");
    }
    assert_eq!(
        run(&["--vis=['./input.ms', './missing.ms']", "--nterms=abc"]),
        "Error: the vis parameter must be a path that exists ('['./input.ms', './missing.ms']' does not exist)"
    );
    assert_eq!(
        run(&["--vis=['input.ms', '/missing.ms']", "--nterms=abc"]),
        r#"Error: all elements of the vis vector parameter must be a path that exists (at least one element of "['input.ms', '/missing.ms']" does not exist)"#
    );
    assert!(run(&["--vis=missing.ms", "--unknown"]).contains("unknown"));
}

#[test]
fn null_parameters_combine_with_normalized_task_overrides() {
    let null = |s: &str| NullParameter::Value(s.into());
    let bundle = builtin_surface_bundle("tclean").unwrap();
    let values = BTreeMap::from([("mask".to_string(), ParameterValue::Integer(17))]);
    assert_eq!(
        casa_null_parameter_refusal(&bundle, &values, &[null("vis")]).as_deref(),
        Some(
            "{'mask': ['must be of cStr type', 'must be of cStrVec type'], 'vis': ['null value not allowed', 'null value not allowed', 'null value not allowed']}"
        )
    );
    for nulls in [vec![], vec![null("unknown")], vec![null("mask")]] {
        assert_eq!(casa_null_parameter_refusal(&bundle, &values, &nulls), None);
    }
    assert_eq!(
        casa_null_parameter_refusal(
            &bundle,
            &BTreeMap::new(),
            &[null("threshold"), null("nterms")]
        )
        .as_deref(),
        Some("{'nterms': ['null value not allowed'], 'threshold': ['null value not allowed']}")
    );
}

#[test]
fn json_run_combines_casa_choices_bounds_and_types_with_variants() {
    let surfaces = ["tclean"];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |_| {
        panic!("invalid parameters must not reach tclean")
    })
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let path = workspace.path().join("request.json");
    for (mut values, expected) in [
        (
            json!({"mask":[null],"nterms":[null]}),
            "{'mask': ['must be of cStr type', 'must be of cStrVec type'], 'nterms': ['must be of cInt type']}",
        ),
        (
            json!({"vis":null,"mask":17}),
            "{'mask': ['must be of cStr type', 'must be of cStrVec type'], 'vis': ['null value not allowed', 'null value not allowed', 'null value not allowed']}",
        ),
        (
            json!({"mask":null,"nterms":"x"}),
            "{'mask': ['null value not allowed', 'null value not allowed', 'null value not allowed'], 'nterms': ['must be of cInt type']}",
        ),
        (
            json!({"threshold":null,"nterms":null}),
            "{'nterms': ['null value not allowed'], 'threshold': ['null value not allowed']}",
        ),
        (
            json!({"mask":17, "deconvolver":"unknown", "nterms":"x"}),
            "{'deconvolver': ['unallowed value unknown'], 'mask': ['must be of cStr type', 'must be of cStrVec type'], 'nterms': ['must be of cInt type']}",
        ),
        (
            json!({"mask":17,"robust":5}),
            "{'mask': ['must be of cStr type', 'must be of cStrVec type'], 'robust': ['max value is 2.0']}",
        ),
        (
            json!({"threshold":"bad", "mask":17, "nterms":"x"}),
            "{'mask': ['must be of cStr type', 'must be of cStrVec type'], 'nterms': ['must be of cInt type']}",
        ),
        (
            json!({"threshold":"bad", "weighting":17}),
            "{'weighting': ['must be of cStr type']}",
        ),
        (
            json!({"imsize":[], "weighting":17}),
            "{'weighting': ['must be of cStr type']}",
        ),
        (
            json!({"threshold":"bad", "weighting":17, "wprojplanes":"bad"}),
            "{'weighting': ['must be of cStr type'], 'wprojplanes': ['must be of cInt type']}",
        ),
    ] {
        if values.get("vis").is_none() {
            values["vis"] = json!(workspace.path());
        }
        let request = json!({"surface":"tclean","values":values});
        std::fs::write(&path, request.to_string()).unwrap();
        let output = front_end.dispatch(&args(&["--json-run", path.to_str().unwrap()]));
        let TaskReply::Failed {
            message, parameter, ..
        } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("expected refusal")
        };
        assert_eq!(message, expected, "{request}");
        assert_eq!(parameter.as_deref(), expected.split('\'').nth(1));
    }
}

#[test]
fn json_run_typed_variant_preserves_combined_refusals_and_duplicate_guard() {
    let surfaces = ["imhead"];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |_| {
        panic!("invalid parameters must not reach imhead")
    })
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let path = workspace.path().join("request.json");
    let mut request = json!({
        "surface":"imhead",
        "values":{"imagename": workspace.path(), "hdkey":17, "verbose":"bad"},
        "typed_values":{"hdvalue":ParameterValue::Integer(1)}
    });
    for expected in [
        "{'hdkey': ['must be of cStr type'], 'verbose': ['must be of cBool type']}",
        "parameter \"hdvalue\" occurs in both value maps",
    ] {
        std::fs::write(&path, request.to_string()).unwrap();
        let output = front_end.dispatch(&args(&["--json-run", path.to_str().unwrap()]));
        let TaskReply::Failed { message, .. } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("expected validation error")
        };
        assert_eq!(message, expected);
        request["values"]["hdvalue"] = json!(1);
    }
}

#[test]
fn required_pair_uses_sorted_error_keys_and_respects_the_workspace() {
    let surfaces = ["feather"];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |_| {
        panic!("missing paths must not reach feather")
    })
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let request = dir.path().join("request.json");
    let high = dir.path().join("z");
    let low = dir.path().join("a");
    for (name, path) in [("lowres", &high), ("lowres", &low)] {
        let values = json!({"highres": high, "lowres": low, "sdfactor":"bad"});
        std::fs::write(
            &request,
            json!({"surface":"feather","values":values}).to_string(),
        )
        .unwrap();
        let output = front_end.dispatch(&args(&["--json-run", request.to_str().unwrap()]));
        let TaskReply::Failed {
            message, parameter, ..
        } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("expected path refusal")
        };
        assert_eq!(parameter.as_deref(), Some(name));
        assert_eq!(
            message,
            format!(
                "the {name} parameter must be a path that exists ('{}' does not exist)",
                path.display()
            )
        );
        std::fs::write(&high, "").unwrap();
    }
    let run = |extra: &str| {
        front_end
            .dispatch(&args(&[
                "--workspace",
                dir.path().to_str().unwrap(),
                extra,
                "--highres=./z",
                "--lowres=./a",
            ]))
            .stderr
            .join("\n")
    };
    for flag in ["--sdfactor=bad", "--sdfactor=1"] {
        assert_eq!(
            run(flag),
            "Error: the lowres parameter must be a path that exists ('./a' does not exist)"
        );
    }
    assert!(run("--unknown").contains("unknown"));
    std::fs::write(&low, "").unwrap();
    assert!(run("--sdfactor=bad").contains("sdfactor"));
}

#[test]
fn required_vectors_report_casa_paths_in_json_and_workspace_cli() {
    let workspace = tempfile::tempdir().unwrap();
    let path = workspace.path().join("request.json");
    let expected = r#"all elements of the vector parameter must be a path that exists (at least one element of "['./missing']" does not exist)"#;
    for (task, name) in [
        ("concat", "vis"),
        ("tsdimaging", "infiles"),
        ("importvla", "archivefiles"),
    ] {
        let surfaces = [task];
        let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |_| {
            panic!("invalid input ran a task")
        })
        .unwrap();
        for value in [json!(["./missing"]), json!("./missing"), json!(17)] {
            let request = json!({"surface":task,"values":{(name):value}});
            std::fs::write(&path, request.to_string()).unwrap();
            let output = front_end.dispatch(&args(&["--json-run", path.to_str().unwrap()]));
            let TaskReply::Failed {
                message, parameter, ..
            } = serde_json::from_str(&output.stdout).unwrap()
            else {
                panic!("expected refusal")
            };
            assert_eq!(parameter.as_deref(), Some(name));
            assert_eq!(
                message,
                if value == 17 {
                    expected.replace("['./missing']", "17")
                } else {
                    expected.into()
                },
                "{request}"
            );
        }
        let repeated = |middle: &[&str]| {
            let mut argv = args(&[
                "--workspace",
                workspace.path().to_str().unwrap(),
                &format!("--{name}=['./missing']"),
            ]);
            argv.extend(args(middle));
            argv.extend(args(&[&format!("--{name}=['./request.json']")]));
            front_end.dispatch(&argv).stderr.join("\n")
        };
        assert_eq!(
            repeated(&[]),
            format!(
                "Error: {}",
                expected.replace("['./missing']", "['./missing', './request.json']")
            ),
            "{task}"
        );
        assert_eq!(
            repeated(&["--unset", name, &format!("--{name}=['./other']")]),
            format!(
                "Error: {}",
                expected.replace("['./missing']", "['./other', './request.json']")
            ),
            "{task}"
        );
        let output = front_end.dispatch(&args(&[
            "--workspace",
            workspace.path().to_str().unwrap(),
            &format!("--{name}=['./missing']"),
        ]));
        assert_eq!(
            output.stderr.join("\n"),
            format!("Error: {expected}"),
            "{task}"
        );
    }
}

#[test]
fn required_input_precedes_unrelated_value_errors() {
    let surfaces = ["imstat", "split"];
    let front_end = TaskFrontEnd::new("test", contract_hosting(&surfaces), &surfaces, |_| {
        panic!("invalid input ran a task")
    })
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let request = dir.path().join("request.json");
    let missing = dir.path().join("missing");
    for (task, name, value) in [
        (
            "imstat",
            "imagename",
            json!({"imagename":missing, "axes":"bad"}),
        ),
        ("split", "vis", json!({"vis":missing, "keepflags":17})),
    ] {
        std::fs::write(&request, json!({"surface":task,"values":value}).to_string()).unwrap();
        let output = front_end.dispatch(&args(&["--json-run", request.to_str().unwrap()]));
        let TaskReply::Failed {
            parameter, message, ..
        } = serde_json::from_str(&output.stdout).unwrap()
        else {
            panic!("expected refusal")
        };
        assert_eq!(parameter.as_deref(), Some(name), "{task} {message}");
        assert_eq!(
            message,
            format!(
                "the {name} parameter must be a path that exists ('{}' does not exist)",
                missing.display()
            )
        );
    }
    let run = || {
        front_end
            .dispatch(&args(&[
                "--workspace",
                dir.path().to_str().unwrap(),
                "--axes=bad",
                "--imagename=./missing",
            ]))
            .stderr
            .join("\n")
    };
    assert_eq!(
        run(),
        "Error: the imagename parameter must be a path that exists ('./missing' does not exist)"
    );
    std::fs::write(missing, "").unwrap();
    assert!(run().contains("axes"));
}

#[test]
fn catalog_help_includes_selection_and_output_examples() {
    for (task, examples) in [
        (
            "immoments",
            &[
                "5~12",
                "[0.002, 100.0]",
                "result.image",
                "target.crtf",
                "\"cube.image\" > 0.002",
            ][..],
        ),
        ("flagdata", &["0:5~12", "09:00:00~09:30:00"][..]),
    ] {
        let bundle = builtin_surface_bundle(task).unwrap();
        let text = help::render_help(task, std::slice::from_ref(&bundle), &bundle);
        for example in examples {
            assert!(
                text.contains(&format!("Example value: {example}")),
                "{task}: {example}"
            );
        }
    }
}
