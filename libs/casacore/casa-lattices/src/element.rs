// SPDX-License-Identifier: LGPL-3.0-or-later
//! Marker trait for types that can be stored in a lattice.

use casa_core::PrimitiveType;
use num_complex::{Complex32, Complex64};

mod private {
    use num_complex::{Complex32, Complex64};

    pub trait Sealed {}

    impl Sealed for bool {}
    impl Sealed for u8 {}
    impl Sealed for i16 {}
    impl Sealed for u16 {}
    impl Sealed for i32 {}
    impl Sealed for u32 {}
    impl Sealed for i64 {}
    impl Sealed for f32 {}
    impl Sealed for f64 {}
    impl Sealed for Complex32 {}
    impl Sealed for Complex64 {}
    impl Sealed for String {}
}

/// Marker trait for types that can be stored as elements of a `Lattice`.
///
/// This corresponds to the template constraint on C++ `Lattice<T>`: only
/// the 12 casacore-native types (bool, u8, i16, u16, i32, u32, i64, f32,
/// f64, Complex, DComplex, String) are valid lattice elements.
///
/// Implementers supply the [`PrimitiveType`] tag and implement [`Default`]
/// to initialize storage with zero, `false`, or an empty string.
///
/// This trait is sealed and cannot be implemented outside `casa-lattices`.
///
/// # Examples
///
/// ```rust
/// use casa_lattices::LatticeElement;
/// use casa_core::PrimitiveType;
///
/// assert_eq!(f64::PRIMITIVE_TYPE, PrimitiveType::Float64);
/// assert_eq!(f64::default(), 0.0);
/// ```
///
/// ```compile_fail
/// use casa_core::PrimitiveType;
/// use casa_lattices::LatticeElement;
///
/// #[derive(Clone, Default, Debug)]
/// struct CustomElement;
///
/// impl LatticeElement for CustomElement {
///     const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::Float64;
/// }
/// ```
pub trait LatticeElement:
    private::Sealed + Clone + Default + std::fmt::Debug + Send + Sync + 'static
{
    /// The [`PrimitiveType`] tag for this element type.
    const PRIMITIVE_TYPE: PrimitiveType;
}

impl LatticeElement for bool {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::Bool;
}

impl LatticeElement for u8 {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::UInt8;
}

impl LatticeElement for i16 {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::Int16;
}

impl LatticeElement for u16 {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::UInt16;
}

impl LatticeElement for i32 {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::Int32;
}

impl LatticeElement for u32 {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::UInt32;
}

impl LatticeElement for i64 {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::Int64;
}

impl LatticeElement for f32 {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::Float32;
}

impl LatticeElement for f64 {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::Float64;
}

impl LatticeElement for Complex32 {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::Complex32;
}

impl LatticeElement for Complex64 {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::Complex64;
}

impl LatticeElement for String {
    const PRIMITIVE_TYPE: PrimitiveType = PrimitiveType::String;
}
