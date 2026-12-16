// SPDX-License-Identifier: LGPL-3.0-or-later
//! Native-channel image coordinates and CASA's rest-frequency default.
use super::{TotalPowerError, failure};
use casa_observation::PartitionId;

pub(super) fn rest_frequency(
    catalogue: &casa_observation::Catalogue,
    partition: PartitionId,
    override_hz: Option<f64>,
    explicit_window: bool,
) -> Result<f64, TotalPowerError> {
    let entry = catalogue.partition(partition);
    let source = entry
        .fields
        .first()
        .and_then(|field| catalogue.fields[field.0 as usize].source)
        .and_then(|source| catalogue.sources.get(source.0 as usize));
    let line = source.and_then(|source| {
        // CASA filters SOURCE by an explicit spw selector. An intent-derived
        // grid window does not change the default line-frequency query.
        source
            .records
            .iter()
            .filter(|record| {
                !explicit_window
                    || matches!(record.window, casa_observation::SourceWindow::All)
                    || record.window == casa_observation::SourceWindow::Window(entry.window)
            })
            .find_map(|record| {
                record
                    .rest_frequencies
                    .as_ref()
                    .and_then(|lines| lines.first())
                    .map(|line| line.hz())
            })
    });
    let frequency = override_hz.or(line).unwrap_or_else(|| {
        entry.frequencies_hz.iter().sum::<f64>() / entry.frequencies_hz.len() as f64
    });
    if !frequency.is_finite() || frequency <= 0. {
        return Err(failure("rest frequency must be finite and positive"));
    }
    Ok(frequency)
}

/// A single input channel has no neighbouring spectra to interpolate.
/// CASA's default cube frame is LSRK. Transform its whole passband at
/// the first selected epoch and the reference direction, as in
/// SynthesisParamsImage::getImFreq. The line's rest frequency is invariant.
pub(super) fn set_single_channel_frame(
    coordinates: &mut casa_coordinates::CoordinateSystem,
    catalogue: &casa_observation::Catalogue,
    partition: PartitionId,
    direction: &casa_coordinates::DirectionCoordinate,
    epoch: Option<&casa_core::measures::epoch::MEpoch>,
    measures: &std::sync::Arc<dyn casa_core::measures::MeasuresProvider>,
) -> Result<(), TotalPowerError> {
    use casa_coordinates::{Coordinate, CoordinateModel, SpectralCoordinate};
    use casa_core::measures::{
        PreparedFrequencyConversion, direction::MDirection, frame::MeasFrame,
        frequency::FrequencyRef, position::MPosition,
    };
    let entry = catalogue.partition(partition);
    if entry.frequency_frame != FrequencyRef::TOPO || entry.frequencies_hz.len() != 1 {
        return Ok(());
    }
    let Some(epoch) = epoch else { return Ok(()) };
    let center = direction.reference_value();
    let obs = catalogue.observation(entry.observation);
    let position = MPosition::casa_array_reference(
        Some(&obs.telescope),
        catalogue.antennas.first().map(|ant| &ant.position),
        measures.as_ref(),
    );
    let frame = MeasFrame::new()
        .with_measures(measures.clone())
        .with_position(position)
        .with_epoch(epoch.clone())
        .with_direction(MDirection::from_angles(
            center[0],
            center[1],
            direction.direction_ref(),
        ));
    let conversion = PreparedFrequencyConversion::new(
        entry.frequency_frame,
        FrequencyRef::LSRK,
        Some(&frame),
        Some(&frame),
    )
    .map_err(failure)?;
    let CoordinateModel::Spectral(axis) = coordinates.coordinate(2) else {
        return Err(failure("missing spectral axis"));
    };
    let converted = SpectralCoordinate::new(
        FrequencyRef::LSRK,
        conversion.convert_hz(entry.frequencies_hz[0]),
        entry.channel_widths_hz[0] * conversion.convert_hz(1.),
        0.,
        axis.rest_frequency(),
    );
    coordinates.replace_coordinate(2, converted);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{
        Coordinate, CoordinateModel, CoordinateSystem, DirectionCoordinate, Projection,
        ProjectionType, SpectralCoordinate, StokesCoordinate, StokesType,
    };
    use casa_core::measures::{
        direction::DirectionRef,
        epoch::{EpochRef, MEpoch},
        frequency::FrequencyRef,
    };

    #[test]
    fn one_topocentric_channel_uses_the_lsrk_passband_and_preserves_rest() {
        // CASA 6.7.6.14: split map.ms to spw=0:0, set MEAS_FREQ_REF=5,
        // then tsdimaging with the fixture's fixed phase center.
        let scratch = tempfile::tempdir().unwrap();
        let inputs = include_bytes!("../../tests/data/tsdimaging_task_inputs.tar.gz");
        tar::Archive::new(flate2::read::GzDecoder::new(&inputs[..]))
            .unpack(scratch.path())
            .unwrap();
        let ms = casa_ms::observation_io::open(scratch.path().join("map.ms"), &Default::default())
            .unwrap();
        let mut cat = ms.catalogue().as_ref().clone();
        let id = cat.partition_ids()[0];
        let entry = &mut cat.partitions[id.0 as usize];
        entry.frequency_frame = FrequencyRef::TOPO;
        entry.frequencies_hz.truncate(1);
        entry.channel_widths_hz.truncate(1);
        let center = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [270f64.to_radians(), (-23f64).to_radians()],
            [-1e-5, 1e-5],
            [14., 14.],
        );
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(center.clone());
        coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::TOPO,
            230e9,
            10e6,
            0.,
            230e9,
        ));
        let epoch = MEpoch::from_mjd_seconds(4_907_370_972.654_439, EpochRef::UTC);
        let measures = casa_ms::open_measures_runtime().unwrap();
        set_single_channel_frame(&mut coords, &cat, id, &center, Some(&epoch), &measures).unwrap();
        let CoordinateModel::Spectral(axis) = coords.coordinate(2) else {
            panic!("missing axis")
        };
        assert_eq!(axis.frequency_ref(), FrequencyRef::LSRK);
        assert!((axis.reference_value()[0] - 229_979_235_929.116_64).abs() < 1.);
        assert!((axis.increment()[0] - 9_999_097.214_294_434).abs() < 1e-3);
        assert_eq!(axis.rest_frequency(), 230e9);
    }
}
