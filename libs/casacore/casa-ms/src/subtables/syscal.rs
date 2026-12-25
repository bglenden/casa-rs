// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for the SYSCAL subtable.
//!
//! Cf. C++ `MSSysCalColumns`.

crate::subtables::define_generic_subtable!(MsSysCal, MsSysCalMut, SysCal);
