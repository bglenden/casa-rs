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
    name.starts_with(FLAG_VERSION_GROUP_PREFIX) && owned_flag_version_array(flag)
}

#[cfg(feature = "msv4")]
pub(in crate::observation_io) fn snapshot_group_for_array<'a>(
    groups: &'a serde_json::Map<String, serde_json::Value>,
    flag: &str,
) -> Option<&'a str> {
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
