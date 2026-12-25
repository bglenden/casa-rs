// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA promotion of mixed numeric and string custom arrays.
use super::*;

#[test]
fn mixed_custom_arrays_match_casa() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/imhead_crpix");
    let oracle = edit_oracle(&fixture, "custom_mixed_expected.json");
    let workspace = tempfile::tempdir().unwrap();
    for (index, case) in oracle["cases"].as_array().unwrap().iter().enumerate() {
        let path = workspace.path().join(format!("mixed-{index}.im"));
        copy_tree(&fixture.join("normal.im"), &path);
        let _ = check_recorded_edit(&path, "put", "custom", case, index);
        let image = casa_images::PagedImage::<f32>::open(&path).unwrap();
        let info = image.misc_info();
        let stored = casa_contracts::casacore_value_to_casa(info.get("custom").unwrap()).unwrap();
        assert_eq!(stored.to_plain_json(), case["stored"], "{index}: stored");
        if let Some(shape) = case.get("shape") {
            assert!(
                matches!(&stored, CasaValue::StrArray { shape: actual, .. } if json!(actual) == *shape),
                "{index}: type and shape {stored:?}"
            );
        }
        drop(image);
        if let Some(expected) = case.get("get") {
            let value = returned(
                workspace.path(),
                "imhead",
                json!({"imagename":path,"mode":"get","hdkey":"custom"}),
            );
            assert_eq!(value.to_plain_json(), *expected, "{index}: record get");
        }
    }
}
