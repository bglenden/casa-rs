// SPDX-License-Identifier: LGPL-3.0-or-later
//! Flag-version values shared by MSv2 and MSv4 task adapters.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[cfg(feature = "msv4")]
pub(in crate::observation_io) const FLAG_VERSION_GROUP_PREFIX: &str = "flagversion_";
#[cfg(feature = "msv4")]
pub(in crate::observation_io) const FLAG_VERSION_ARRAY_PREFIX: &str = "FLAG_VERSION_";

#[cfg(feature = "msv4")]
pub(in crate::observation_io) fn owned_flag_version_array(variable: &str) -> bool {
    variable
        .strip_prefix(FLAG_VERSION_ARRAY_PREFIX)
        .is_some_and(|id| id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_digit()))
}

#[cfg(feature = "msv4")]
pub(in crate::observation_io) fn is_flag_snapshot_group(name: &str, flag: &str) -> bool {
    name.strip_prefix(FLAG_VERSION_GROUP_PREFIX)
        .is_some_and(|suffix| !suffix.is_empty())
        && owned_flag_version_array(flag)
}

#[cfg(feature = "msv4")]
pub(in crate::observation_io) fn snapshot_group_for_array<'a>(
    groups: &'a serde_json::Map<String, serde_json::Value>,
    flag: &str,
) -> Option<&'a str> {
    if !owned_flag_version_array(flag) {
        return None;
    }
    groups.iter().find_map(|(name, group)| {
        (is_flag_snapshot_group(name, flag)
            && group.get("flag").and_then(serde_json::Value::as_str) == Some(flag))
        .then_some(name.as_str())
    })
}

/// How stored and current flags combine.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FlagMerge {
    /// Replace destination flags.
    #[default]
    Replace,
    /// Logical OR of source and destination flags.
    Or,
    /// Logical AND of source and destination flags.
    And,
}

/// One public flag version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FlagVersionEntry {
    /// Version name.
    pub name: String,
    /// Version comment.
    pub comment: String,
}

impl FlagVersionEntry {
    /// CASA's backup name for the generation an explicit save replaces.
    #[must_use]
    pub fn retirement_name(&self) -> String {
        let seconds = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs());
        format!("{}.old.{seconds}", self.name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retirement_name_appends_old_timestamp_suffix() {
        let entry = FlagVersionEntry {
            name: "before_cal".to_owned(),
            comment: "initial".to_owned(),
        };
        let retired = entry.retirement_name();
        let suffix = retired
            .strip_prefix("before_cal.old.")
            .expect("retirement prefix");
        assert!(!suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()));
    }

    #[cfg(feature = "msv4")]
    #[test]
    fn snapshot_group_classification_rejects_empty_suffix_and_non_owned_arrays() {
        let owned = format!("{FLAG_VERSION_ARRAY_PREFIX}{:032}", 42u128);
        assert!(owned_flag_version_array(&owned));
        assert!(!owned_flag_version_array("FLAG"));
        assert!(!owned_flag_version_array("FLAG_VERSION_42"));
        assert!(!owned_flag_version_array(&format!(
            "{FLAG_VERSION_ARRAY_PREFIX}+{:031}",
            1u128
        )));

        assert!(is_flag_snapshot_group("flagversion_v1", &owned));
        assert!(!is_flag_snapshot_group("flagversion_", &owned));
        assert!(!is_flag_snapshot_group("flagversion_v1", "FLAG"));

        let mut groups = serde_json::Map::new();
        groups.insert(
            "flagversion_".to_owned(),
            serde_json::json!({ "flag": owned }),
        );
        assert_eq!(snapshot_group_for_array(&groups, &owned), None);
        groups.insert(
            "flagversion_v1".to_owned(),
            serde_json::json!({ "flag": owned }),
        );
        assert_eq!(
            snapshot_group_for_array(&groups, &owned),
            Some("flagversion_v1")
        );
        assert_eq!(snapshot_group_for_array(&groups, "FLAG"), None);
    }
}
