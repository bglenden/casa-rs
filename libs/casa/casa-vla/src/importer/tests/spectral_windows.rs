// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[test]
fn new_spectral_windows_use_the_most_recently_added_source_row() {
    let tempdir = tempfile::tempdir().unwrap();
    let ms_path = tempdir.path().join("doppler-update.ms");
    let mut writer = test_writer(&ms_path, 3);

    for (name, time, frequency, direction) in [
        ("0836+710", 5_097_600_000.0, 1.4e9, [1.0, 0.5]),
        ("N2146", 5_097_600_100.0, 1.4e9, [1.5, 0.25]),
        ("0836+710", 5_097_600_200.0, 1.5e9, [1.0, 0.5]),
    ] {
        let mut record = test_record(name, time, test_descriptor(frequency));
        record.source_direction = direction;
        writer.push_record(record).unwrap();
    }
    writer.finish().unwrap();

    let reopened = MeasurementSet::open(&ms_path).unwrap();
    let doppler = reopened.doppler().unwrap();
    assert_eq!(doppler.table().row_count(), 2);
    let row = doppler.table().row_accessor().row(1).unwrap();
    let Value::Scalar(ScalarValue::Int32(source_id)) = row.get("SOURCE_ID").unwrap() else {
        panic!("expected SOURCE_ID scalar");
    };
    assert_eq!(*source_id, 1);
}

fn doppler_descriptor() -> SpectralDescriptor {
    SpectralDescriptor {
        edge_frequency_hz: 23_691_189_479.547_69 - 127.0 / 2.0 * 24_414.062_5,
        observed_frequency_hz: 23_691_189_479.547_69,
        channel_width_hz: 24_414.062_5,
        num_chan: 127,
        if_conv_chain: 0,
        rest_frequency_hz: 23_694_044_992.921_69,
        rest_frame: FrequencyFrame::Lsrk,
        doppler_definition: DopplerDefinition::Radio,
        doppler_velocity_mps: 5_700.0,
        doppler_tracking: true,
    }
}

#[test]
fn doppler_tracked_spectral_windows_use_rest_frame_metadata() {
    let descriptor = doppler_descriptor();
    let ref_freq = spectral_reference_frequency(&descriptor);
    assert_eq!(ref_freq.refer(), FrequencyRef::LSRK);
    assert_eq!(
        spectral_window_name(&descriptor, ref_freq.hz(), ref_freq.refer()),
        "127*24.4 kHz channels @ 23.7 GHz (LSRK)"
    );
}

#[test]
fn doppler_tracked_descriptor_matching_uses_rest_frame_frequency() {
    let left = doppler_descriptor();
    let mut right = left.clone();
    right.observed_frequency_hz += 250_000.0;

    assert!(same_spectral_descriptor(&left, &right, 150_000.0));
    right.rest_frequency_hz += 250_000.0;
    assert!(!same_spectral_descriptor(&left, &right, 150_000.0));
}
