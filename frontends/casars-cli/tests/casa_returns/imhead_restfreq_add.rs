// SPDX-License-Identifier: LGPL-3.0-or-later
//! Rest frequency additions compared with CASA.
use super::*;

#[test]
fn rest_frequency_additions_match_casa() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/imhead_crpix");
    let oracle = edit_oracle(&fixture, "restfreq_add_expected.json");
    let workspace = tempfile::tempdir().unwrap();
    for (index, case) in oracle["cases"].as_array().unwrap().iter().enumerate() {
        let path = workspace.path().join(format!("rest-{index}.im"));
        copy_tree(
            &fixture.join(format!("{}.im", case["image"].as_str().unwrap())),
            &path,
        );
        let _ = check_recorded_edit(&path, "add", case["key"].as_str().unwrap(), case, index);
        let value = returned(
            workspace.path(),
            "imhead",
            json!({"imagename": path, "mode": "get", "hdkey": "restfreq"}),
        );
        assert_eq!(
            value.to_plain_json(),
            case["get"],
            "{index}: rest frequency"
        );
    }
}
