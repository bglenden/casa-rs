// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for the HISTORY subtable.
//!
//! Cf. C++ `MSHistoryColumns`.

crate::subtables::define_generic_subtable!(MsHistory, MsHistoryMut, History);
