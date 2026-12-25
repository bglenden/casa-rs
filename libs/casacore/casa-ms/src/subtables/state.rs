// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for the STATE subtable.
//!
//! Cf. C++ `MSStateColumns`.

crate::subtables::define_generic_subtable!(MsState, MsStateMut, State);
