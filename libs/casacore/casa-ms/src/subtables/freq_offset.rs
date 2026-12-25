// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for the FREQ_OFFSET subtable.
//!
//! Cf. C++ `MSFreqOffsetColumns`.

crate::subtables::define_generic_subtable!(MsFreqOffset, MsFreqOffsetMut, FreqOffset);
