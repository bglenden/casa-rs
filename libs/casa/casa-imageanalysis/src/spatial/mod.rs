// SPDX-License-Identifier: LGPL-3.0-or-later
//! High-level spatial and continuum image analysis task engines (`imfit`, `imcollapse`,
//! `imsmooth`, `imrebin`, `imdev`, `imcontsub`, `imval`).

pub(crate) mod common;
pub mod imcollapse;
pub mod imcontsub;
pub mod imdev;
pub mod imfit;
pub mod imrebin;
pub mod imsmooth;
pub mod imval;

pub use common::TaskRegion;
pub use imcollapse::{ImcollapseAxes, ImcollapseRequest, imcollapse};
pub use imcontsub::{ImcontsubRequest, imcontsub};
pub use imdev::{ImdevAnchor, ImdevLength, ImdevRequest, imdev};
pub use imfit::{ImfitQuantity, ImfitRequest, imfit};
pub use imrebin::{ImrebinRequest, imrebin};
pub use imsmooth::{ImsmoothRequest, imsmooth};
pub use imval::{ImvalData, ImvalOutcome, ImvalRequest, imval};
