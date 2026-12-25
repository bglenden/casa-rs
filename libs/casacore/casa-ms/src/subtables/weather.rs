// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for the WEATHER subtable.
//!
//! Cf. C++ `MSWeatherColumns`.

crate::subtables::define_generic_subtable!(MsWeather, MsWeatherMut, Weather);
