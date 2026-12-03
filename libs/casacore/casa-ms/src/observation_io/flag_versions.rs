// SPDX-License-Identifier: LGPL-3.0-or-later
//! Flag-version values shared by MSv2 and MSv4 task adapters.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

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
