// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for the SOURCE subtable.
//!
//! Cf. C++ `MSSourceColumns`.

crate::subtables::define_generic_subtable!(MsSource, MsSourceMut, Source);
