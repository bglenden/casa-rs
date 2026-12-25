// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for the FEED subtable.
//!
//! Cf. C++ `MSFeedColumns`.

crate::subtables::define_generic_subtable!(MsFeed, MsFeedMut, Feed);
