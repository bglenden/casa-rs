// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared column-keyword metadata helpers for MeasurementSet compatibility.

use casa_core::{RecordField, RecordValue, ScalarValue, Value};

use crate::column_def::ColumnDef;

/// Whether `def` is one of casacore's Muvw columns, `UVW` and `UVW2`
/// (`MeasurementSet.cc`'s `colMapDef` measure "uvw"), which `MeasureType`
/// does not model. Like a position, a uvw has three components in metres.
fn is_uvw(def: &ColumnDef) -> bool {
    matches!(def.name, "UVW" | "UVW2")
}

pub(crate) fn quantum_units_for(def: &ColumnDef) -> Option<Vec<String>> {
    if def.unit.is_empty() {
        return None;
    }
    let count = if is_uvw(def)
        || matches!(
            def.measure_type,
            Some(casa_measures::table_measures::MeasureType::Position)
        ) {
        3
    } else if matches!(
        def.measure_type,
        Some(casa_measures::table_measures::MeasureType::Direction)
    ) {
        2
    } else {
        1
    };
    Some(vec![def.unit.to_string(); count])
}

pub(crate) fn measure_type_name_for(def: &ColumnDef) -> Option<String> {
    if is_uvw(def) {
        Some("uvw".to_string())
    } else {
        def.measure_type
            .map(|measure_type| measure_type.as_str().to_string())
    }
}

pub(crate) fn measinfo_for(def: &ColumnDef) -> Option<RecordValue> {
    let measure_type = measure_type_name_for(def)?;

    let mut fields = vec![RecordField::new(
        "type",
        Value::Scalar(ScalarValue::String(measure_type)),
    )];
    if !def.measure_ref.is_empty() {
        fields.push(RecordField::new(
            "Ref",
            Value::Scalar(ScalarValue::String(def.measure_ref.to_string())),
        ));
    }
    Some(RecordValue::new(fields))
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::PrimitiveType;
    use casa_measures::table_measures::MeasureType;

    #[test]
    fn quantum_units_and_measinfo_match_casacore_arities() {
        let uvw = ColumnDef::fixed("UVW", PrimitiveType::Float64, &[3], "")
            .with_unit("m")
            .with_measure(None, "ITRF");
        assert_eq!(
            quantum_units_for(&uvw),
            Some(vec!["m".into(), "m".into(), "m".into()])
        );
        let uvw_info = measinfo_for(&uvw).expect("uvw measinfo");
        assert_eq!(
            uvw_info.get("type"),
            Some(&Value::Scalar(ScalarValue::String("uvw".into())))
        );
        assert_eq!(
            uvw_info.get("Ref"),
            Some(&Value::Scalar(ScalarValue::String("ITRF".into())))
        );

        let dir = ColumnDef::variable("PHASE_DIR", PrimitiveType::Float64, 2, "")
            .with_unit("rad")
            .with_measure(Some(MeasureType::Direction), "J2000");
        assert_eq!(
            quantum_units_for(&dir),
            Some(vec!["rad".into(), "rad".into()])
        );
        assert_eq!(measure_type_name_for(&dir).as_deref(), Some("direction"));

        let pos = ColumnDef::fixed("POSITION", PrimitiveType::Float64, &[3], "")
            .with_unit("m")
            .with_measure(Some(MeasureType::Position), "ITRF");
        assert_eq!(
            quantum_units_for(&pos),
            Some(vec!["m".into(), "m".into(), "m".into()])
        );

        let freq = ColumnDef::variable("CHAN_FREQ", PrimitiveType::Float64, 1, "")
            .with_unit("Hz")
            .with_measure(Some(MeasureType::Frequency), "");
        assert_eq!(quantum_units_for(&freq), Some(vec!["Hz".into()]));
        let freq_info = measinfo_for(&freq).expect("frequency measinfo");
        assert_eq!(
            freq_info.get("type"),
            Some(&Value::Scalar(ScalarValue::String("frequency".into())))
        );
        assert!(freq_info.get("Ref").is_none());

        let plain = ColumnDef::scalar("SCAN_NUMBER", PrimitiveType::Int32, "");
        assert_eq!(quantum_units_for(&plain), None);
        assert_eq!(measinfo_for(&plain), None);
    }
}
