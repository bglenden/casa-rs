// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use casa_coordinates::SpectralCoordinate;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MjdHighPrec};
use casa_core::quanta::Quantity;
use casa_imaging_runtime::pass::Cancel;
use casa_imaging_runtime::{HostResources, ResourcePolicy};
use casa_imaging_singledish::{GridFunction, GridShape, KernelTable};
use casa_ms::CubeInterpolation;
use casa_observation::{AntennaEntry, Catalogue, FieldEntry, ObservationEntry};

fn test_catalogue_and_engine(measures: &Arc<dyn MeasuresProvider>) -> (MsCalEngine, MPosition) {
    let alma = MPosition::new_itrf(2_225_142.18, -5_440_307.37, -2_481_029.85);
    let mk_field = |name: &str, ra: f64, dec: f64| FieldEntry {
        name: name.to_string(),
        phase_centre: MDirection::from_angles(ra, dec, DirectionRef::J2000),
        reference_epoch: None,
        source_name: None,
        source: None,
        code: None,
        delay_centre: None,
        reference_centre: None,
        flagged: None,
        ephemeris: None,
    };
    let catalogue = Catalogue {
        antennas: vec![AntennaEntry {
            name: "PM01".to_string(),
            station: "J501".to_string(),
            position: alma.clone(),
            mount: "ALT-AZ".to_string(),
            dish_diameter: Quantity::new(12.0, "m").expect("dish"),
            flagged: None,
        }],
        fields: vec![mk_field("sun", 1.2, -0.35), mk_field("cal", 3.1, 0.45)],
        scans: Vec::new(),
        observations: vec![ObservationEntry {
            telescope: "ALMA".to_string(),
            ..Default::default()
        }],
        partitions: Vec::new(),
        windows: Vec::new(),
        sources: Vec::new(),
        states: Vec::new(),
        processors: Vec::new(),
    };
    let engine = MsCalEngine::from_catalogue(&catalogue, Arc::clone(measures)).expect("engine");
    (engine, alma)
}

fn test_run_context() -> RunContext {
    RunContext {
        host: HostResources {
            threads: 2,
            performance_cores: 2,
            available_memory: 8 << 30,
            metal: false,
        },
        policy: ResourcePolicy::Explicit {
            workers: 2,
            memory: 4 << 30,
        },
        cancel: Cancel::new(),
        summary: None,
    }
}

fn single_channel_axis(centre_hz: f64, width_hz: f64) -> ResolvedSpectralAxis {
    ResolvedSpectralAxis {
        gridding_centres_hz: vec![centre_hz],
        gridding_increment_hz: width_hz,
        gridding_widths_hz: vec![width_hz],
        tabular: false,
        interpolation: CubeInterpolation::Linear,
        specmode: CubeSpecMode::Cube,
        is_identity_native: false,
        native_channel_range: None,
        coordinate: SpectralCoordinate::new(
            FrequencyRef::LSRK,
            centre_hz,
            width_hz,
            0.0,
            centre_hz,
        ),
    }
}

#[test]
fn single_channel_doppler_fast_path_is_bit_exact_with_full_resampling() {
    let measures = casa_ms::open_measures_runtime().expect("measures");
    let (engine, obs_pos) = test_catalogue_and_engine(&measures);
    let ctx = test_run_context();

    // Simulate Band 6 1-channel continuum (230 GHz, 2 GHz width, TOPO -> LSRK)
    // over 120 timestamps spanning 600s (2 samples per timestamp = 240 rows).
    let n_times = 120usize;
    let per_time = 2usize;
    let samples = n_times * per_time;
    let origin = MjdHighPrec::new(57_374.0, 0.5);
    let offsets: Vec<f64> = (0..n_times).map(|t| t as f64 * 5.0).collect();
    let time = EpochView::new(EpochRef::UTC, origin, ArrayView1::from(&offsets));
    let fields_vec = vec![FieldId(0); n_times];
    let fields = ArrayView1::from(&fields_vec);
    let freq_hz = 230.0e9_f64;
    let s0 = row_doppler_scale(
        FrequencyRef::TOPO,
        CubeSpecMode::Cube,
        &time.get(0),
        FieldId(0),
        &engine,
        &obs_pos,
        &measures,
    )
    .expect("scale");
    let axis = single_channel_axis(freq_hz * s0, 2.0e9);

    assert!(
        is_single_channel_identity_batch(
            time,
            fields,
            FrequencyRef::TOPO,
            freq_hz,
            &axis,
            &engine,
            &obs_pos,
            &measures,
        )
        .expect("fast check")
    );

    let pixels: Vec<Option<[f64; 2]>> = (0..samples)
        .map(|i| {
            if i % 19 == 0 {
                None
            } else {
                Some([
                    2.0 + (i % 11) as f64 * 0.5,
                    2.0 + ((i / 11) % 11) as f64 * 0.5,
                ])
            }
        })
        .collect();
    let row_flags: Vec<bool> = (0..samples).map(|i| i % 23 == 0).collect();
    let weights: Vec<f32> = (0..samples)
        .map(|i| match i % 17 {
            0 => 0.0,
            1 => -1.5,
            2 => f32::NAN,
            _ => 0.5 + (i % 7) as f32 * 0.25,
        })
        .collect();

    let cases: &[(usize, FlagMerge, &[Option<usize>], usize)] = &[
        (1, FlagMerge::AnyCorrelation, &[Some(0)], 1),
        (2, FlagMerge::AnyCorrelation, &[Some(0), Some(0)], 1),
        (2, FlagMerge::PerCorrelation, &[Some(0), Some(0)], 1),
        (2, FlagMerge::PerCorrelation, &[Some(0), Some(1)], 2),
    ];
    for &(corrs, flag_merge, corr_map, planes) in cases {
        let mut values = Vec::with_capacity(samples * corrs);
        let mut flags = Vec::with_capacity(samples * corrs);
        for i in 0..samples {
            for p in 0..corrs {
                let v = if i % 13 == 0 && p == 0 {
                    -0.0_f32
                } else {
                    ((i as f32 * 0.37) - 12.5) * if p == 0 { 1.0 } else { -0.75 }
                };
                values.push(v);
                flags.push((i * 3 + p * 5) % 11 == 0);
            }
        }
        let shape = GridShape {
            nx: 12,
            ny: 12,
            planes,
            channels: 1,
        };
        let kernel = GridFunction::Box { support: 1 };
        let mut grid_fast = TotalPowerGrid::new(
            shape,
            KernelTable::new(kernel).expect("k"),
            flag_merge,
            Reservation::none(),
        )
        .expect("fast grid");
        let mut grid_full = TotalPowerGrid::new(
            shape,
            KernelTable::new(kernel).expect("k"),
            flag_merge,
            Reservation::none(),
        )
        .expect("full grid");

        let mut fast_ctx = StreamContext::new(1, shape.ny, &ctx).expect("fast ctx");
        fast_ctx.values_buf.clone_from(&values);
        fast_ctx.flags_buf.clone_from(&flags);
        fast_ctx.weights_buf.clone_from(&weights);
        fast_ctx.row_flags_buf.clone_from(&row_flags);
        fast_ctx
            .grid_native_buffers(
                (samples, 1, corrs),
                &pixels,
                &[Some(0)],
                corr_map,
                &mut grid_fast,
            )
            .expect("grid fast");
        assert!(
            fast_ctx.out_values_buf.is_empty(),
            "fast path must not allocate resampling output buffers"
        );

        let mut full_ctx = StreamContext::new(1, shape.ny, &ctx).expect("full ctx");
        full_ctx.values_buf = values;
        full_ctx.flags_buf = flags;
        full_ctx.weights_buf = weights.clone();
        full_ctx.row_flags_buf = row_flags.clone();
        full_ctx
            .resample_and_grid_batch_full(
                time,
                fields,
                per_time,
                (samples, 1, corrs),
                FrequencyRef::TOPO,
                &[freq_hz],
                &pixels,
                &axis,
                flag_merge,
                corr_map,
                &[Some(0)],
                &engine,
                &obs_pos,
                &measures,
                &mut grid_full,
                &ctx,
            )
            .expect("grid full");

        let fast_out = grid_fast.finish().value;
        let full_out = grid_full.finish().value;
        let to_bits =
            |arr: &ndarray::ArrayD<f32>| -> Vec<u32> { arr.iter().map(|v| v.to_bits()).collect() };
        assert_eq!(
            to_bits(&fast_out.image),
            to_bits(&full_out.image),
            "image mismatch for corrs={corrs} merge={flag_merge:?}"
        );
        assert_eq!(
            to_bits(&fast_out.weight),
            to_bits(&full_out.weight),
            "weight mismatch for corrs={corrs} merge={flag_merge:?}"
        );
    }
}

#[test]
fn single_channel_fast_path_declines_mixed_fields_narrow_edges_and_long_spans() {
    let measures = casa_ms::open_measures_runtime().expect("measures");
    let (engine, obs_pos) = test_catalogue_and_engine(&measures);
    let origin = MjdHighPrec::new(57_374.0, 0.5);
    let offsets = [0.0_f64, 300.0, 600.0];
    let time = EpochView::new(EpochRef::UTC, origin, ArrayView1::from(&offsets));
    let freq_hz = 230.0e9_f64;
    let s0 = row_doppler_scale(
        FrequencyRef::TOPO,
        CubeSpecMode::Cube,
        &time.get(0),
        FieldId(0),
        &engine,
        &obs_pos,
        &measures,
    )
    .expect("scale");
    let wide_axis = single_channel_axis(freq_hz * s0, 2.0e9);

    // Mixed fields within a batch must fall back.
    let mixed = [FieldId(0), FieldId(0), FieldId(1)];
    assert!(
        !is_single_channel_identity_batch(
            time,
            ArrayView1::from(&mixed),
            FrequencyRef::TOPO,
            freq_hz,
            &wide_axis,
            &engine,
            &obs_pos,
            &measures,
        )
        .expect("mixed")
    );

    // Frequency near the channel edge (within Doppler margin) must fall back.
    let same = [FieldId(0); 3];
    let narrow_axis = single_channel_axis(freq_hz * s0 + 0.9999e9, 2.0e9);
    assert!(
        !is_single_channel_identity_batch(
            time,
            ArrayView1::from(&same),
            FrequencyRef::TOPO,
            freq_hz,
            &narrow_axis,
            &engine,
            &obs_pos,
            &measures,
        )
        .expect("edge")
    );

    // Multi-day span must fall back.
    let long_offsets = [0.0_f64, 50_000.0, 100_000.0];
    let long_time = EpochView::new(EpochRef::UTC, origin, ArrayView1::from(&long_offsets));
    assert!(
        !is_single_channel_identity_batch(
            long_time,
            ArrayView1::from(&same),
            FrequencyRef::TOPO,
            freq_hz,
            &wide_axis,
            &engine,
            &obs_pos,
            &measures,
        )
        .expect("long")
    );
}
