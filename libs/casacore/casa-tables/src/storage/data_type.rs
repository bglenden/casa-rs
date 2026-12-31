// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::PrimitiveType;

/// Casacore DataType enum values (from casacore/casa/Utilities/DataType.h).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub(crate) enum CasacoreDataType {
    TpBool = 0,
    TpChar = 1,
    TpUChar = 2,
    TpShort = 3,
    TpUShort = 4,
    TpInt = 5,
    TpUInt = 6,
    TpFloat = 7,
    TpDouble = 8,
    TpComplex = 9,
    TpDComplex = 10,
    TpString = 11,
    TpTable = 12,
    TpArrayBool = 13,
    TpArrayChar = 14,
    TpArrayUChar = 15,
    TpArrayShort = 16,
    TpArrayUShort = 17,
    TpArrayInt = 18,
    TpArrayUInt = 19,
    TpArrayFloat = 20,
    TpArrayDouble = 21,
    TpArrayComplex = 22,
    TpArrayDComplex = 23,
    TpArrayString = 24,
    TpRecord = 25,
    TpOther = 26,
    TpQuantity = 27,
    TpArrayQuantity = 28,
    TpInt64 = 29,
    TpArrayInt64 = 30,
}

impl CasacoreDataType {
    pub(crate) fn from_i32(value: i32) -> Option<Self> {
        match value {
            0 => Some(Self::TpBool),
            1 => Some(Self::TpChar),
            2 => Some(Self::TpUChar),
            3 => Some(Self::TpShort),
            4 => Some(Self::TpUShort),
            5 => Some(Self::TpInt),
            6 => Some(Self::TpUInt),
            7 => Some(Self::TpFloat),
            8 => Some(Self::TpDouble),
            9 => Some(Self::TpComplex),
            10 => Some(Self::TpDComplex),
            11 => Some(Self::TpString),
            12 => Some(Self::TpTable),
            13 => Some(Self::TpArrayBool),
            14 => Some(Self::TpArrayChar),
            15 => Some(Self::TpArrayUChar),
            16 => Some(Self::TpArrayShort),
            17 => Some(Self::TpArrayUShort),
            18 => Some(Self::TpArrayInt),
            19 => Some(Self::TpArrayUInt),
            20 => Some(Self::TpArrayFloat),
            21 => Some(Self::TpArrayDouble),
            22 => Some(Self::TpArrayComplex),
            23 => Some(Self::TpArrayDComplex),
            24 => Some(Self::TpArrayString),
            25 => Some(Self::TpRecord),
            26 => Some(Self::TpOther),
            27 => Some(Self::TpQuantity),
            28 => Some(Self::TpArrayQuantity),
            29 => Some(Self::TpInt64),
            30 => Some(Self::TpArrayInt64),
            _ => None,
        }
    }

    pub(crate) fn to_primitive_type(self) -> Option<PrimitiveType> {
        match self {
            Self::TpBool | Self::TpArrayBool => Some(PrimitiveType::Bool),
            Self::TpUChar | Self::TpArrayUChar => Some(PrimitiveType::UInt8),
            Self::TpShort | Self::TpArrayShort => Some(PrimitiveType::Int16),
            Self::TpUShort | Self::TpArrayUShort => Some(PrimitiveType::UInt16),
            Self::TpInt | Self::TpArrayInt => Some(PrimitiveType::Int32),
            Self::TpUInt | Self::TpArrayUInt => Some(PrimitiveType::UInt32),
            Self::TpFloat | Self::TpArrayFloat => Some(PrimitiveType::Float32),
            Self::TpDouble | Self::TpArrayDouble => Some(PrimitiveType::Float64),
            Self::TpComplex | Self::TpArrayComplex => Some(PrimitiveType::Complex32),
            Self::TpDComplex | Self::TpArrayDComplex => Some(PrimitiveType::Complex64),
            Self::TpString | Self::TpArrayString => Some(PrimitiveType::String),
            Self::TpInt64 | Self::TpArrayInt64 => Some(PrimitiveType::Int64),
            _ => None,
        }
    }

    pub(crate) fn is_scalar(self) -> bool {
        matches!(
            self,
            Self::TpBool
                | Self::TpChar
                | Self::TpUChar
                | Self::TpShort
                | Self::TpUShort
                | Self::TpInt
                | Self::TpUInt
                | Self::TpFloat
                | Self::TpDouble
                | Self::TpComplex
                | Self::TpDComplex
                | Self::TpString
                | Self::TpInt64
        )
    }

    pub(crate) fn from_primitive_type(pt: PrimitiveType, is_array: bool) -> Self {
        if is_array {
            match pt {
                PrimitiveType::Bool => Self::TpArrayBool,
                PrimitiveType::UInt8 => Self::TpArrayUChar,
                PrimitiveType::Int16 => Self::TpArrayShort,
                PrimitiveType::UInt16 => Self::TpArrayUShort,
                PrimitiveType::Int32 => Self::TpArrayInt,
                PrimitiveType::UInt32 => Self::TpArrayUInt,
                PrimitiveType::Float32 => Self::TpArrayFloat,
                PrimitiveType::Float64 => Self::TpArrayDouble,
                PrimitiveType::Complex32 => Self::TpArrayComplex,
                PrimitiveType::Complex64 => Self::TpArrayDComplex,
                PrimitiveType::String => Self::TpArrayString,
                PrimitiveType::Int64 => Self::TpArrayInt64,
            }
        } else {
            match pt {
                PrimitiveType::Bool => Self::TpBool,
                PrimitiveType::UInt8 => Self::TpUChar,
                PrimitiveType::Int16 => Self::TpShort,
                PrimitiveType::UInt16 => Self::TpUShort,
                PrimitiveType::Int32 => Self::TpInt,
                PrimitiveType::UInt32 => Self::TpUInt,
                PrimitiveType::Float32 => Self::TpFloat,
                PrimitiveType::Float64 => Self::TpDouble,
                PrimitiveType::Complex32 => Self::TpComplex,
                PrimitiveType::Complex64 => Self::TpDComplex,
                PrimitiveType::String => Self::TpString,
                PrimitiveType::Int64 => Self::TpInt64,
            }
        }
    }
}

/// Return the casacore className for a scalar column descriptor.
///
/// C++ casacore format: `"ScalarColumnDesc<" + getTypeStr(T)` where getTypeStr
/// returns an 8-char padded type name (e.g. `"Bool    "`, `"float   "`).
/// No closing `>`. See `casacore/casa/Utilities/ValType.h`.
pub(crate) fn scalar_column_class_name(pt: PrimitiveType) -> &'static str {
    match pt {
        PrimitiveType::Bool => "ScalarColumnDesc<Bool    ",
        PrimitiveType::UInt8 => "ScalarColumnDesc<uChar   ",
        PrimitiveType::Int16 => "ScalarColumnDesc<Short   ",
        PrimitiveType::UInt16 => "ScalarColumnDesc<uShort  ",
        PrimitiveType::Int32 => "ScalarColumnDesc<Int     ",
        PrimitiveType::UInt32 => "ScalarColumnDesc<uInt    ",
        PrimitiveType::Float32 => "ScalarColumnDesc<float   ",
        PrimitiveType::Float64 => "ScalarColumnDesc<double  ",
        PrimitiveType::Complex32 => "ScalarColumnDesc<Complex ",
        PrimitiveType::Complex64 => "ScalarColumnDesc<DComplex",
        PrimitiveType::String => "ScalarColumnDesc<String  ",
        PrimitiveType::Int64 => "ScalarColumnDesc<Int64   ",
    }
}

/// Return the casacore className for an array column descriptor.
///
/// Same padding convention as scalar, but prefix is `"ArrayColumnDesc<"`.
pub(crate) fn array_column_class_name(pt: PrimitiveType) -> &'static str {
    match pt {
        PrimitiveType::Bool => "ArrayColumnDesc<Bool    ",
        PrimitiveType::UInt8 => "ArrayColumnDesc<uChar   ",
        PrimitiveType::Int16 => "ArrayColumnDesc<Short   ",
        PrimitiveType::UInt16 => "ArrayColumnDesc<uShort  ",
        PrimitiveType::Int32 => "ArrayColumnDesc<Int     ",
        PrimitiveType::UInt32 => "ArrayColumnDesc<uInt    ",
        PrimitiveType::Float32 => "ArrayColumnDesc<float   ",
        PrimitiveType::Float64 => "ArrayColumnDesc<double  ",
        PrimitiveType::Complex32 => "ArrayColumnDesc<Complex ",
        PrimitiveType::Complex64 => "ArrayColumnDesc<DComplex",
        PrimitiveType::String => "ArrayColumnDesc<String  ",
        PrimitiveType::Int64 => "ArrayColumnDesc<Int64   ",
    }
}

/// Result of parsing a casacore column descriptor class name.
///
/// Distinguishes between typed columns (scalar/array with a [`PrimitiveType`])
/// and record columns (`ScalarRecordColumnDesc` / `TpRecord`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColumnClassInfo {
    /// A scalar or array column with a known element type.
    Typed {
        primitive_type: PrimitiveType,
        is_array: bool,
    },
    /// A record column (`ScalarRecordColumnDesc`).
    Record,
}

/// The C++ class name written for record column descriptors.
///
/// Corresponds to C++ `ScalarRecordColumnDesc`.
pub(crate) const RECORD_COLUMN_CLASS_NAME: &str = "ScalarRecordColumnDesc";

/// Parse a casacore className string into a [`ColumnClassInfo`].
///
/// Handles `ScalarColumnDesc<T>`, `ArrayColumnDesc<T>` (both the C++ on-disk
/// format with 8-char padded type names and the legacy Rust format with closing
/// `>`), and `ScalarRecordColumnDesc`.
pub(crate) fn parse_column_class_name(class_name: &str) -> Option<ColumnClassInfo> {
    if class_name == RECORD_COLUMN_CLASS_NAME {
        return Some(ColumnClassInfo::Record);
    }
    let (inner, is_array) = if let Some(inner) = class_name.strip_prefix("ScalarColumnDesc<") {
        (inner, false)
    } else {
        (class_name.strip_prefix("ArrayColumnDesc<")?, true)
    };
    // Strip optional closing '>' (legacy Rust format) then trim spaces.
    let inner = inner.strip_suffix('>').unwrap_or(inner).trim();
    casacore_type_name_to_primitive(inner).map(|primitive_type| ColumnClassInfo::Typed {
        primitive_type,
        is_array,
    })
}

/// Map a casacore type name to PrimitiveType.
///
/// Accepts both C++ canonical names (`"float"`, `"double"`) and capitalized
/// forms (`"Float"`, `"Double"`) for robustness.
fn casacore_type_name_to_primitive(name: &str) -> Option<PrimitiveType> {
    match name {
        "Bool" => Some(PrimitiveType::Bool),
        "uChar" => Some(PrimitiveType::UInt8),
        "Short" => Some(PrimitiveType::Int16),
        "uShort" => Some(PrimitiveType::UInt16),
        "Int" => Some(PrimitiveType::Int32),
        "uInt" => Some(PrimitiveType::UInt32),
        "float" | "Float" => Some(PrimitiveType::Float32),
        "double" | "Double" => Some(PrimitiveType::Float64),
        "Complex" => Some(PrimitiveType::Complex32),
        "DComplex" => Some(PrimitiveType::Complex64),
        "String" => Some(PrimitiveType::String),
        "Int64" => Some(PrimitiveType::Int64),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_PRIMITIVES: [PrimitiveType; 12] = [
        PrimitiveType::Bool,
        PrimitiveType::UInt8,
        PrimitiveType::Int16,
        PrimitiveType::UInt16,
        PrimitiveType::Int32,
        PrimitiveType::UInt32,
        PrimitiveType::Float32,
        PrimitiveType::Float64,
        PrimitiveType::Complex32,
        PrimitiveType::Complex64,
        PrimitiveType::String,
        PrimitiveType::Int64,
    ];

    #[test]
    fn from_i32_covers_exact_casacore_discriminants() {
        assert!(CasacoreDataType::from_i32(-1).is_none());
        assert!(CasacoreDataType::from_i32(31).is_none());
        for code in 0..=30 {
            let dt = CasacoreDataType::from_i32(code).expect("valid casacore DataType");
            assert_eq!(dt as i32, code);
        }
    }

    #[test]
    fn primitive_type_and_scalar_classification_invariants() {
        for pt in ALL_PRIMITIVES {
            let scalar = CasacoreDataType::from_primitive_type(pt, false);
            let array = CasacoreDataType::from_primitive_type(pt, true);
            assert!(scalar.is_scalar());
            assert!(!array.is_scalar());
            assert_eq!(scalar.to_primitive_type(), Some(pt));
            assert_eq!(array.to_primitive_type(), Some(pt));
        }
        assert!(CasacoreDataType::TpChar.is_scalar());
        assert_eq!(CasacoreDataType::TpChar.to_primitive_type(), None);
        assert!(!CasacoreDataType::TpTable.is_scalar());
        assert!(!CasacoreDataType::TpRecord.is_scalar());
        assert!(!CasacoreDataType::TpOther.is_scalar());
        assert!(!CasacoreDataType::TpQuantity.is_scalar());
    }

    #[test]
    fn column_class_names_use_eight_char_casacore_padding_and_round_trip() {
        for pt in ALL_PRIMITIVES {
            let scalar = scalar_column_class_name(pt);
            let array = array_column_class_name(pt);
            assert_eq!(scalar.strip_prefix("ScalarColumnDesc<").unwrap().len(), 8);
            assert_eq!(array.strip_prefix("ArrayColumnDesc<").unwrap().len(), 8);
            assert_eq!(
                parse_column_class_name(scalar),
                Some(ColumnClassInfo::Typed {
                    primitive_type: pt,
                    is_array: false,
                })
            );
            assert_eq!(
                parse_column_class_name(array),
                Some(ColumnClassInfo::Typed {
                    primitive_type: pt,
                    is_array: true,
                })
            );
        }
        assert_eq!(
            parse_column_class_name(RECORD_COLUMN_CLASS_NAME),
            Some(ColumnClassInfo::Record)
        );
        assert_eq!(
            parse_column_class_name("ScalarColumnDesc<Float>"),
            Some(ColumnClassInfo::Typed {
                primitive_type: PrimitiveType::Float32,
                is_array: false,
            })
        );
        assert_eq!(
            parse_column_class_name("ArrayColumnDesc<Double>"),
            Some(ColumnClassInfo::Typed {
                primitive_type: PrimitiveType::Float64,
                is_array: true,
            })
        );
        assert_eq!(parse_column_class_name("ScalarColumnDesc<Unknown>"), None);
        assert_eq!(parse_column_class_name("OtherDesc<Int>"), None);
    }
}
