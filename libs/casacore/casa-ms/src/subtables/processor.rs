// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for the PROCESSOR subtable.
//!
//! Cf. C++ `MSProcessorColumns`.

crate::subtables::define_generic_subtable!(MsProcessor, MsProcessorMut, Processor);
