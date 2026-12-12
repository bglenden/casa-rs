// SPDX-License-Identifier: LGPL-3.0-or-later
//! Both frozen profiles must reach the same task callback via CLI and JSON.

use super::*;
use crate::runtime::project_provider_invocation;

#[test]
fn frozen_vlass_profiles_reach_the_same_request_through_cli_and_provider() {
    // Resolve relative paths in the same isolated workspace for both transports.
    let directory = tempfile::tempdir().unwrap();
    let workspace = directory.path();
    for label in ["single-field", "all-fields"] {
        let profile = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "../../resources/test-profiles/vlass-{label}-awproject.toml"
        ));
        let source = std::fs::read_to_string(&profile).unwrap();
        let toml: toml::Value = toml::from_str(&source).unwrap();
        for vis in toml["parameters"]["vis"].as_array().unwrap() {
            std::fs::create_dir_all(vis.as_str().unwrap()).unwrap();
        }
        let calls = RefCell::new(Vec::new());
        let front_end = TaskFrontEnd::new(
            "casars-imager",
            contract_hosting(&["tclean"]),
            &["tclean"],
            |run: &TaskInvocation<'_>| {
                let invocation = project_provider_invocation(run.session()).unwrap();
                calls.borrow_mut().push((
                    run.plain_values(),
                    run.session().render_sparse().unwrap(),
                    invocation.stdin.unwrap(),
                ));
                TaskSuccess::new(CasaValue::None, &())
            },
        )
        .unwrap();
        let cli = front_end.dispatch(&in_workspace(
            workspace,
            &["--params", profile.to_str().unwrap(), "--no-save-last"],
        ));
        assert_eq!(cli.code, 0, "{label}: {cli:?}");
        let request = workspace.join("request.json");
        std::fs::write(&request, &calls.borrow()[0].2).unwrap();
        let json = front_end.run_json(
            &front_end.surfaces[0],
            request.to_str().unwrap(),
            false,
            workspace.to_owned(),
        );
        assert_eq!(json.code, 0, "{label}: {json:?}");
        let received = calls.into_inner();
        assert_eq!(received.len(), 2);
        assert_eq!(received[0].1, source, "{label}");
        assert_eq!(received[0], received[1], "{label}");
    }
}
