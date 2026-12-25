// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for the DOPPLER subtable.
//!
//! Cf. C++ `MSDopplerColumns`.

crate::subtables::define_generic_subtable!(MsDoppler, MsDopplerMut, Doppler);
