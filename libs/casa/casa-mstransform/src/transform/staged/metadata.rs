// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) struct MetadataInput<'a> {
    pub(super) channel_bins: &'a BTreeMap<i32, Vec<Vec<usize>>>,
    pub(super) ddid_to_spw: &'a BTreeMap<i32, i32>,
    pub(super) spw_selection: &'a SpwSelection,
    pub(super) retained_combination:
        Option<(SpwSelection, BTreeMap<i32, TransformChannelSelection>)>,
    pub(super) combined_grid: Option<&'a combine::Grid>,
    pub(super) correlations: Option<&'a CorrelationSelection>,
    pub(super) polarization: Option<&'a PolarizationProjection>,
    pub(super) field: Option<&'a str>,
    pub(super) antenna_ids: Option<&'a [i32]>,
    pub(super) time_selection: Option<&'a TimeSelection>,
    pub(super) split_rows: Option<&'a [usize]>,
    pub(super) grammar: RowGrammar,
    pub(super) reindex: bool,
    pub(super) copies_per_row: usize,
    pub(super) has_legacy_grid: bool,
}

pub(super) struct MetadataMaps {
    pub(super) compact_metadata: CompactSpectralMetadata,
    pub(super) ddi_offset: i32,
    pub(super) field_id_map: Option<BTreeMap<i32, i32>>,
    pub(super) row_id_maps: selection_metadata::RowIdMaps,
}

// Update references only after the spectral, field and antenna IDs are final.
pub(super) fn rewrite_metadata(
    input: &MeasurementSet,
    request: &MsTransformRequest,
    output_main: &mut Table,
    ddi_start: usize,
    metadata: MetadataInput<'_>,
) -> Result<MetadataMaps, MsTransformError> {
    let MetadataInput {
        channel_bins,
        ddid_to_spw,
        spw_selection,
        retained_combination,
        combined_grid,
        correlations,
        polarization,
        field,
        antenna_ids,
        time_selection,
        split_rows,
        grammar,
        reindex,
        copies_per_row,
        has_legacy_grid,
    } = metadata;
    let reindex_spectra = reindex || combined_grid.is_some() || copies_per_row > 1;
    let ddi_offset = if reindex_spectra {
        i32::try_from(ddi_start).map_err(|_| {
            MsTransformError::Spectrum("ddistart exceeds the data-description index limit.".into())
        })?
    } else {
        0
    };
    let mut compact_metadata = if reindex_spectra {
        let retained_spws;
        let (metadata_spws, metadata_bins) = if let Some((all_spws, channels)) =
            retained_combination
            && combined_grid.is_some()
        {
            retained_spws = all_spws;
            (
                &retained_spws,
                Some(
                    channels
                        .into_iter()
                        .map(|(id, channels)| (id, vec![channels.channels]))
                        .collect::<BTreeMap<_, _>>(),
                ),
            )
        } else {
            (spw_selection, None)
        };
        compact_spectral_subtables(
            input,
            &request.output_ms,
            metadata_bins.as_ref().unwrap_or(channel_bins),
            ddid_to_spw,
            metadata_spws,
            correlations,
            grammar,
        )?
    } else {
        preserve_spectral_ids(input, request, channel_bins, ddid_to_spw)?
    };
    if let Some(correlations) = correlations {
        correlations.write_polarizations(input, request)?;
    }
    if let Some(grid) = combined_grid {
        combine::write_metadata(request, grid, &mut compact_metadata)?;
    }
    if let Some(projection) = polarization {
        projection.write_metadata(request, &compact_metadata.ddid_map)?;
    }
    let (field_id_map, row_id_maps) = if reindex {
        let field_id_map = selection_metadata::reindex_fields_and_sources(
            input,
            request,
            field,
            &compact_metadata.spw_map,
        )?;
        let antenna_id_map = selection_metadata::reindex_antenna_subtables(
            input,
            request,
            antenna_ids,
            &compact_metadata.spw_map,
            time_selection,
        )?;
        let row_id_maps = selection_metadata::reindex_selected_row_ids(
            input,
            request,
            antenna_id_map,
            grammar == RowGrammar::Transform,
            split_rows,
        )?;
        (field_id_map, row_id_maps)
    } else {
        (None, selection_metadata::RowIdMaps::default())
    };
    if combined_grid.is_some() {
        combine::remap_subtable_references(request)?;
    }
    if grammar == RowGrammar::Transform && (!has_legacy_grid || combined_grid.is_some()) {
        selection_metadata::remove_virtual_model_links(input, output_main, &request.output_ms)?;
    }
    Ok(MetadataMaps {
        compact_metadata,
        ddi_offset,
        field_id_map,
        row_id_maps,
    })
}
