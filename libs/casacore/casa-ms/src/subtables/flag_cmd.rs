// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for the FLAG_CMD subtable.
//!
//! Cf. C++ `MSFlagCmdColumns`.

crate::subtables::define_generic_subtable!(MsFlagCmd, MsFlagCmdMut, FlagCmd);
