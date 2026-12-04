// SPDX-License-Identifier: LGPL-3.0-or-later
#![cfg(all(feature = "cpp-interop-tests", has_casacore_cpp))]

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::epoch::{EpochRef, MEpoch};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::measures::position::PositionRef;
use casa_core::measures::{MPosition, MeasFrame};
use casa_test_support::casatestdata_path;
use casa_test_support::measures_interop::MeasuresOracle;
use casa_vla::{CdaId, DirectionEpoch, VlaDiskReader};

fn xp1_path() -> Option<std::path::PathBuf> {
    [
        "unittest/importvla/AS758_C030425.xp1",
        "other/AS758_C030425.xp1",
    ]
    .into_iter()
    .find_map(|relative| casatestdata_path(relative).filter(|path| path.exists()))
}

#[test]
fn xp1_first_lsrk_channel_matches_cpp_conversion() {
    let Some(path) = xp1_path() else {
        eprintln!("skipping: xp1 archive not available");
        return;
    };

    let mut reader = VlaDiskReader::open(path).expect("open xp1");
    while let Some(record) = reader.next_record().expect("read logical record") {
        let rca = record.rca();
        let sda = record.sda().expect("decode SDA");
        for cda_id in [CdaId::Cda0, CdaId::Cda1, CdaId::Cda2, CdaId::Cda3] {
            if rca
                .cda_offset_bytes(cda_id.index())
                .expect("decode CDA offset")
                == 0
            {
                continue;
            }
            if sda
                .n_polarizations(cda_id)
                .expect("decode polarization count")
                == 0
            {
                continue;
            }
            if !sda
                .doppler_tracking(cda_id)
                .expect("decode doppler tracking")
            {
                continue;
            }

            let topo_hz = sda.edge_frequency_hz(cda_id).expect("edge frequency")
                + 0.5 * sda.channel_width_hz(cda_id).expect("channel width");
            let direction = sda
                .source_direction_radians()
                .expect("source direction radians");
            let direction = MDirection::from_angles(
                direction[0],
                direction[1],
                match sda.direction_epoch().expect("direction epoch") {
                    DirectionEpoch::J2000 => DirectionRef::J2000,
                    DirectionEpoch::B1950Vla => DirectionRef::B1950,
                    DirectionEpoch::Apparent => DirectionRef::APP,
                    DirectionEpoch::Unknown(_) => DirectionRef::J2000,
                },
            );
            let measures = std::sync::Arc::new(
                casa_measures::MeasuresRuntime::open_discovered(Default::default())
                    .expect("test measures runtime"),
            );
            let observatory = MPosition::from_observatory_name("VLA", measures.as_ref())
                .expect("read observatory catalog")
                .expect("resolve VLA observatory");
            let frame = MeasFrame::new()
                .with_measures(measures.clone())
                .with_epoch(MEpoch::from_mjd(
                    (f64::from(rca.obs_day().expect("obs day")) * 86_400.0
                        + sda.observation_time_seconds().expect("observation time"))
                        / 86_400.0,
                    EpochRef::UTC,
                ))
                .with_position(observatory.clone())
                .with_direction(direction.clone());

            let rust_hz = MFrequency::new(topo_hz, FrequencyRef::TOPO)
                .convert_to(FrequencyRef::LSRK, &frame)
                .expect("Rust TOPO to LSRK")
                .hz();
            let observatory_wgs84 = observatory
                .convert_to(PositionRef::WGS84)
                .expect("observatory WGS84");
            let cpp_hz = MeasuresOracle::frequency_convert(
                topo_hz,
                "TOPO",
                "LSRK",
                direction.longitude_rad(),
                direction.latitude_rad(),
                direction.refer().as_str(),
                frame.epoch().expect("frame epoch").value().as_mjd(),
                observatory_wgs84.longitude_rad(),
                observatory_wgs84.latitude_rad(),
                observatory_wgs84.values()[2],
            )
            .expect("C++ TOPO to LSRK");

            assert!(
                (rust_hz - cpp_hz).abs() < 1.0,
                "topo={topo_hz} rust={rust_hz} cpp={cpp_hz} diff={}",
                rust_hz - cpp_hz
            );
            return;
        }
    }

    panic!("did not find doppler-tracked CDA in xp1 archive");
}
