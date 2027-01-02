// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's flux-density and fitted-spectrum text listing.

use std::fmt::Write;
use std::path::Path;

use super::{FluxScaleError, FluxScaleReport, FluxScaleRequest};

fn failure(path: &Path, reason: impl ToString) -> FluxScaleError {
    FluxScaleError::PrepareOutput {
        path: path.display().to_string(),
        reason: reason.to_string(),
    }
}

pub(super) fn validate(request: &FluxScaleRequest) -> Result<(), FluxScaleError> {
    let Some(path) = &request.options.listfile else {
        return Ok(());
    };
    let mut linked = super::linked_subtable_paths(&request.input_table);
    if let Some(vis) = &request.options.measurement_set
        && !casa_ms::observation_io::is_msv4_store(vis)
    {
        linked.extend(super::linked_subtable_paths(vis));
    }
    let mut products = vec![
        request.input_table.as_path(),
        request.output_table.as_path(),
    ];
    products.extend(request.options.measurement_set.as_deref());
    products.extend(linked.iter().map(std::path::PathBuf::as_path));
    validate_products(path, products)
}

pub(super) fn validate_products<'a>(
    path: &Path,
    products: impl IntoIterator<Item = &'a Path>,
) -> Result<(), FluxScaleError> {
    for product in products {
        if crate::paths::overlap(path, product).map_err(|error| failure(path, error))? {
            return Err(failure(path, "listfile overlaps a scientific product"));
        }
    }
    Ok(())
}

pub(super) fn write(
    path: &Path,
    request: &FluxScaleRequest,
    report: &FluxScaleReport,
) -> Result<(), FluxScaleError> {
    let mut text = String::new();
    for field in report.fields.values() {
        for (index, &spw) in report.spw_ids.iter().enumerate() {
            let result = &field.spw_results[&spw];
            let reference = super::stats::mapped_reference_spw(spw, &request.refspwmap);
            let mapped = if reference == spw {
                String::new()
            } else {
                format!(" (ref SpW={reference})")
            };
            let _ = write!(text, "# Flux density for {} in SpW={spw}", field.field_name,);
            if result.fluxd[0] >= 0. {
                let _ = write!(text, " (freq={} Hz)", number(report.frequencies_hz[index]));
            }
            let _ = write!(text, "{mapped} is: ");
            if result.fluxd[0] < 0. {
                text.push_str("INSUFFICIENT DATA\n");
            } else {
                let _ = writeln!(
                    text,
                    "{} +/- {} (SNR = {}, N = {})",
                    number(result.fluxd[0]),
                    number(result.fluxd_err[0]),
                    number(result.fluxd[0] / result.fluxd_err[0]),
                    result.num_sol[0]
                );
            }
        }
        let valid_windows = field
            .spw_results
            .values()
            .filter(|result| result.fluxd[0] > 0.)
            .count();
        if valid_windows > 1 {
            let order = super::fit::effective_order(request.options.fitorder, valid_windows);
            let _ = write!(
                text,
                "# Fitted spectrum for {} with fitorder={order}: Flux density = {} +/- {} (freq={} GHz) spidx:",
                field.field_name,
                number(field.fit_fluxd),
                number(field.fit_fluxd_err),
                number(field.fit_ref_frequency_hz / 1e9)
            );
            for index in 1..=order {
                let name = if index == 1 { " (spectral index) " } else { "" };
                let _ = write!(
                    text,
                    " a_{index}{name}={} +/- {}",
                    number(field.spidx[index]),
                    number(field.spidx_err[index])
                );
            }
            if field.covar_mat.len() > 1 {
                text.push_str(" covariance matrix for the fit:");
                for (i, row) in field.covar_mat.iter().enumerate() {
                    for (j, value) in row.iter().enumerate() {
                        let _ = write!(text, " covar({i},{j})={}", number(*value));
                    }
                }
            }
            text.push('\n');
        }
    }
    std::fs::write(path, text).map_err(|error| failure(path, error))
}

fn number(value: f64) -> String {
    format!("{value:.5e}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, Value};
    use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};

    #[test]
    fn validate_refuses_listfile_inside_linked_external_subtable() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.gcal");
        let external_field = dir.path().join("external_FIELD");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("NAME", PrimitiveType::String)]).unwrap();
        Table::with_schema_memory(schema.clone())
            .save(TableOptions::new(&external_field))
            .unwrap();
        let mut main = Table::with_schema_memory(schema);
        main.keywords_mut().upsert(
            "FIELD",
            Value::table_ref(external_field.display().to_string()),
        );
        main.save(TableOptions::new(&input)).unwrap();

        let request = FluxScaleRequest {
            options: super::super::FluxScaleOptions {
                listfile: Some(external_field.join("table.dat")),
                ..Default::default()
            },
            input_table: input,
            output_table: dir.path().join("out.gcal"),
            reference_fields: vec!["FLUX".into()],
            transfer_fields: Vec::new(),
            refspwmap: Vec::new(),
            gainthreshold: None,
            incremental: false,
            append: false,
        };
        let err = validate(&request).unwrap_err();
        assert!(matches!(err, FluxScaleError::PrepareOutput { .. }));
    }
}
