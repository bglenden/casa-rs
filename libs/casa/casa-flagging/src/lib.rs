// SPDX-License-Identifier: LGPL-3.0-or-later
#![warn(missing_docs)]
#![doc = include_str!("../README.md")]

mod flagging;
#[cfg(unix)]
pub mod observation;
pub mod shadowing;
pub use flagging::*;
