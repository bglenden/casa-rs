// SPDX-License-Identifier: LGPL-3.0-or-later

#[test]
fn the_first_visibility_follows_array_description_then_field_order() {
    use super::FirstVisibility;
    let keys = [(2, 0, 0), (1, 4, 1), (1, 2, 9), (1, 2, 7), (1, 3, 0)];
    for reversed in [false, true] {
        let mut first = None;
        for index in 0..keys.len() {
            let (array, description, field_id) = keys[if reversed {
                keys.len() - 1 - index
            } else {
                index
            }];
            FirstVisibility::observe(
                &mut first,
                FirstVisibility {
                    array,
                    description,
                    field_id,
                    spw_id: description as usize,
                },
            );
        }
        assert_eq!(
            first,
            Some(FirstVisibility {
                array: 1,
                description: 2,
                field_id: 7,
                spw_id: 2,
            })
        );
    }
}

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_imaging_model::{IdSelection, IntentSelection};
use casa_ms::MeasurementSet;

use super::*;

const T0: f64 = 5_000_000_000.0;

/// A mixed ALMA catalogue adds one retained antenna entry for each
/// antenna. Its survey reservation covers the bitmap capacity.
#[test]
fn a_survey_charges_the_selected_pb_antenna_bitmap() {
    let root = tempfile::tempdir().expect("temporary fixture");
    let archive = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../libs/casacore/casa-ms/tests/fixtures/ms_trial/ms_trial.ms.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(
        std::fs::File::open(archive).unwrap(),
    ))
    .unpack(root.path())
    .unwrap();
    let observation = Msv2Observation::open(root.path().join("ms_trial.ms")).unwrap();
    let catalogue = observation.catalogue();
    let id = catalogue.partition_ids()[0];
    let window = catalogue.partition(id).window.0 as usize;
    let host = HostResources::detect().unwrap();
    let policy = ResourcePolicy::Explicit {
        workers: 1,
        memory: 1 << 30,
    };
    let run = |track_pb_antennas| {
        survey(
            SurveyPlan {
                observation: &observation,
                msv2: Some(&observation),
                candidates: Candidates {
                    data_group: "base".into(),
                    partitions: vec![Candidate {
                        id,
                        spectral_window: window,
                        wavelength_m: None,
                    }],
                },
                row_selection: RowSelection::new(
                    IdSelection::All,
                    UvSelection::All,
                    IntentSelection::All,
                ),
                image_row_epoch: false,
                w_range: false,
                track_pb_antennas,
                track_aw_pa_epochs: false,
                first_cross: false,
            },
            super::super::selection::spectral_windows(catalogue, [window]),
            (&host, &policy),
        )
        .unwrap()
    };
    let ordinary = run(false);
    let tracked = run(true);
    let uvw_staging = observation
        .estimate(&AccessRequest {
            partitions: vec![id],
            data_group: "base".into(),
            roles: Roles {
                values: false,
                flags: false,
                weights: false,
                uvw: true,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: false,
            },
            weights: WeightRequest::Stored,
            channels: 0..1,
            times: TimeSelection::All,
            fields: casa_observation::FieldSelection::All,
            correlations: CorrelationRequest {
                deliver: Deliver::All,
                flags_from: FlagsFrom::Delivered,
            },
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        })
        .unwrap()
        .partitions[0]
        .io_staging_bytes;
    assert_eq!(ordinary.value.pb_antennas.capacity(), 0);
    assert_eq!(tracked.value.pb_antennas.len(), catalogue.antennas.len());
    assert!(tracked.value.pb_antennas.iter().any(|selected| *selected));
    let extra = tracked.reservation.memory() - ordinary.reservation.memory();
    let held = tracked.value.pb_antennas.capacity() * size_of::<bool>();
    assert_eq!(
        extra,
        (held + uvw_staging) as u64,
        "the survey charges its retained bitmap and UVW decode staging"
    );
}

/// A stored row's NaN coordinates are invalid input, not evidence of
/// missing acquisition. Grid padding still passes the same survey.
#[test]
fn a_nonfinite_stored_uvw_is_refused_but_grid_padding_is_skipped() {
    for (poison, signed_zero) in [
        (Some(true), false),
        (Some(false), false),
        (Some(true), true),
        (None, false),
    ] {
        let root = tempfile::tempdir().expect("temporary fixture");
        let archive = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../libs/casacore/casa-ms/tests/fixtures/ms_trial/ms_trial.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(archive).unwrap(),
        ))
        .unpack(root.path())
        .unwrap();
        let path = root.path().join("ms_trial.ms");
        let mut ms = MeasurementSet::open(&path).unwrap();
        if signed_zero {
            let remove: Vec<_> = (1..ms.row_count()).collect();
            ms.main_table_mut().remove_rows(&remove).unwrap();
            ms.main_table_mut()
                .cell_accessor_mut(0, "TIME")
                .unwrap()
                .set(Value::Scalar(ScalarValue::Float64(-0.0)))
                .unwrap();
        }
        if let Some(all) = poison {
            for row in 0..if all { ms.row_count() } else { 1 } {
                ms.main_table_mut()
                    .cell_accessor_mut(row, "UVW")
                    .unwrap()
                    .set(Value::Array(ArrayValue::Float64(
                        ndarray::arr1(&[f64::NAN; 3]).into_dyn(),
                    )))
                    .unwrap();
            }
        } else {
            ms.main_table_mut().remove_rows(&[7]).unwrap();
        }
        let rows = ms.row_count() as u64;
        ms.save().unwrap();
        drop(ms);
        let observation = Msv2Observation::open(&path).unwrap();
        assert_eq!(observation.catalogue().partitions.len(), 1);
        let id = observation.catalogue().partition_ids()[0];
        let entry = observation.catalogue().partition(id);
        let candidate = Candidate {
            id,
            spectral_window: entry.window.0 as usize,
            wavelength_m: None,
        };
        let plan = SurveyPlan {
            observation: &observation,
            msv2: Some(&observation),
            candidates: Candidates {
                data_group: "base".into(),
                partitions: vec![],
            },
            row_selection: RowSelection::new(
                IdSelection::All,
                UvSelection::All,
                IntentSelection::All,
            ),
            image_row_epoch: false,
            w_range: true,
            track_pb_antennas: false,
            track_aw_pa_epochs: false,
            first_cross: false,
        };
        let mut facts = Facts {
            weights: Vec::new(),
            fields: BTreeSet::new(),
            first_visibility: None,
            earliest_field_id: None,
            observation_ids: BTreeSet::new(),
            pb_antennas: Vec::new(),
            image_first_row: None,
            time_bounds_mjd_seconds: [f64::INFINITY, f64::NEG_INFINITY],
            w: WRange::EMPTY,
            epochs: [(candidate.spectral_window, Vec::new())].into(),
        };
        let request = plan.request(&candidate, entry, false, 1 << 20);
        let result = survey_partition(
            &plan,
            &candidate,
            &request,
            &mut BatchBuffers::default(),
            &mut facts,
            None,
        );
        if poison.is_some() {
            assert!(
                matches!(result, Err(PrepareError::NonFiniteUvw { .. })),
                "{poison:?}"
            );
        } else {
            assert_eq!(result.unwrap(), rows);
            assert!(!facts.epochs[&candidate.spectral_window].is_empty());
        }
    }
}

/// Native AW's reference time and imported AW's valid rotation epochs
/// on `ms_trial.ms` cut to two rows an hour apart. Each row specifies
/// (`FLAG_ROW`, every `FLAG` set, autocorrelation).
fn aw_cross_times(rows: [(bool, bool, bool); 2]) -> (Option<f64>, Vec<f64>) {
    let root = tempfile::tempdir().expect("a temporary directory");
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../libs/casacore/casa-ms/tests/fixtures/ms_trial/ms_trial.ms.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(
        std::fs::File::open(fixture).expect("the fixture"),
    ))
    .unpack(root.path())
    .expect("unpacked");
    let path = root.path().join("ms_trial.ms");
    let mut ms = MeasurementSet::open(&path).expect("an editable MeasurementSet");
    let remove: Vec<usize> = (2..ms.main_table().row_count()).collect();
    ms.main_table_mut()
        .remove_rows(&remove)
        .expect("rows removed");
    for column in [
        "DATA_DESC_ID",
        "FIELD_ID",
        "OBSERVATION_ID",
        "ARRAY_ID",
        "STATE_ID",
        "PROCESSOR_ID",
        "FEED1",
        "FEED2",
        "SCAN_NUMBER",
        "INTERVAL",
    ] {
        let value = ms
            .main_table()
            .column_accessor(column)
            .expect("a key column")
            .get(0)
            .expect("row 0")
            .expect("a value")
            .clone();
        ms.main_table_mut()
            .cell_accessor_mut(1, column)
            .expect("row 1")
            .set(value)
            .expect("set");
    }
    for (row, (row_flag, all_flagged, auto)) in rows.into_iter().enumerate() {
        let Value::Array(ArrayValue::Bool(mut flags)) = ms
            .main_table()
            .column_accessor("FLAG")
            .expect("FLAG")
            .get(row)
            .expect("a row")
            .expect("a cell")
            .clone()
        else {
            panic!("FLAG is a Bool array");
        };
        flags.fill(all_flagged);
        for (column, value) in [
            ("FLAG", Value::Array(ArrayValue::Bool(flags))),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(row_flag))),
            ("ANTENNA1", Value::Scalar(ScalarValue::Int32(0))),
            (
                "ANTENNA2",
                Value::Scalar(ScalarValue::Int32(i32::from(!auto))),
            ),
            (
                "TIME",
                Value::Scalar(ScalarValue::Float64(T0 + row as f64 * 3600.0)),
            ),
        ] {
            ms.main_table_mut()
                .cell_accessor_mut(row, column)
                .expect("a cell")
                .set(value)
                .expect("set");
        }
    }
    ms.save().expect("saved");
    drop(ms);
    let observation = Msv2Observation::open(&path).expect("the cut MeasurementSet opens");
    let id = observation.catalogue().partition_ids()[0];
    let entry = observation.catalogue().partition(id);
    let candidate = Candidate {
        id,
        spectral_window: entry.window.0 as usize,
        wavelength_m: None,
    };
    let plan = SurveyPlan {
        observation: &observation,
        msv2: Some(&observation),
        candidates: Candidates {
            data_group: "base".into(),
            partitions: vec![],
        },
        row_selection: RowSelection::new(IdSelection::All, UvSelection::All, IntentSelection::All),
        image_row_epoch: false,
        w_range: false,
        track_pb_antennas: false,
        track_aw_pa_epochs: true,
        first_cross: true,
    };
    let request = plan.request(&candidate, entry, false, 1 << 20);
    let mut buffers = BatchBuffers::default();
    let first = first_cross_sample(&plan, &candidate, &request, &mut buffers, None)
        .expect("the pass reads")
        .map(|sample| sample.time_mjd_seconds);
    let mut facts = Facts {
        weights: Vec::new(),
        fields: BTreeSet::new(),
        first_visibility: None,
        earliest_field_id: None,
        observation_ids: BTreeSet::new(),
        pb_antennas: Vec::new(),
        image_first_row: None,
        time_bounds_mjd_seconds: [f64::INFINITY, f64::NEG_INFINITY],
        w: WRange::EMPTY,
        epochs: [(candidate.spectral_window, Vec::new())].into(),
    };
    survey_partition(&plan, &candidate, &request, &mut buffers, &mut facts, None)
        .expect("the survey reads");
    let times = facts.epochs[&candidate.spectral_window]
        .iter()
        .filter(|epoch| epoch.has_unflagged_cross)
        .map(|epoch| epoch.time_mjd_seconds)
        .collect();
    (first, times)
}

/// The samples `observation`'s survey selects, with no selection.
fn surveyed(
    observation: &dyn Observation,
    msv2: Option<&Msv2Observation>,
    expect_weights: bool,
) -> u64 {
    let plan = SurveyPlan {
        observation,
        msv2,
        candidates: Candidates {
            data_group: "base".into(),
            partitions: vec![],
        },
        row_selection: RowSelection::new(IdSelection::All, UvSelection::All, IntentSelection::All),
        image_row_epoch: false,
        w_range: false,
        track_pb_antennas: false,
        track_aw_pa_epochs: false,
        first_cross: false,
    };
    let catalogue = observation.catalogue();
    let mut total = 0;
    for id in catalogue.partition_ids() {
        let entry = catalogue.partition(id);
        let candidate = Candidate {
            id,
            spectral_window: entry.window.0 as usize,
            wavelength_m: None,
        };
        let mut facts = Facts {
            weights: Vec::new(),
            fields: BTreeSet::new(),
            first_visibility: None,
            earliest_field_id: None,
            observation_ids: BTreeSet::new(),
            pb_antennas: Vec::new(),
            image_first_row: None,
            time_bounds_mjd_seconds: [f64::INFINITY, f64::NEG_INFINITY],
            w: WRange::EMPTY,
            epochs: [(candidate.spectral_window, Vec::new())].into(),
        };
        let request = plan.request(&candidate, entry, false, 2048);
        let mut buffers = BatchBuffers::with_envelope(request.batch_bytes);
        let (traversal, check) = padding::bind(observation, &request, &mut buffers, None).unwrap();
        assert_eq!(check, expect_weights);
        assert_eq!(
            traversal.estimate.partitions[0].weights.is_some(),
            expect_weights
        );
        assert!(buffers.capacity_bytes() <= request.batch_bytes);
        drop(traversal);
        total += survey_partition(&plan, &candidate, &request, &mut buffers, &mut facts, None)
            .expect("the survey reads");
        assert!(buffers.capacity_bytes() <= request.batch_bytes);
        assert_eq!(facts.epochs[&candidate.spectral_window].len(), 12);
    }
    total
}

/// An MSv4 holds its own padding, whose NaN weights the survey counts
/// past: the MSv4 conversion of `ms_trial.ms` less one row selects the
/// rows the MeasurementSet holds (Astra's review of #1013).
#[test]
fn an_msv4_survey_counts_its_acquisitions_not_its_padding() {
    check_grid(true, false, 2);
}

/// A single finite weight outside the first physical block still counts.
/// Check both the shortcut and its fallback on the same time/baseline grid.
#[test]
fn an_msv4_survey_only_skips_later_weight_blocks_on_a_proven_dense_grid() {
    check_grid(false, false, 2);
    check_grid(false, true, 2);
}

/// Full-width MSv4 weight chunks (natural channel width == full spectrum)
/// probe one channel first on dense grids and fall back to all channels when
/// padding or a late finite weight requires the full spectrum (#2790).
#[test]
fn a_full_width_msv4_survey_probes_one_channel_and_falls_back_when_needed() {
    check_grid(false, false, 0);
    check_grid(true, false, 0);
    check_grid(false, true, 0);
}

fn check_grid(remove_row: bool, late_weight: bool, chunk_channels: u64) {
    use casa_ms::observation_io::Msv4Observation;
    use casa_mstransform::convert::{ConversionOptions, LossKind, PaddingRows, to_msv4};
    let root = tempfile::tempdir().expect("a temporary directory");
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../libs/casacore/casa-ms/tests/fixtures/ms_trial/ms_trial.ms.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(
        std::fs::File::open(fixture).expect("the fixture"),
    ))
    .unpack(root.path())
    .expect("unpacked");
    let path = root.path().join("ms_trial.ms");
    let mut ms = MeasurementSet::open(&path).expect("an editable MeasurementSet");
    if remove_row {
        ms.main_table_mut()
            .remove_rows(&[7])
            .expect("a row removed");
    }
    if late_weight {
        let spectrum = |weight| {
            Value::Array(ArrayValue::Float32(
                ndarray::Array2::from_elem((4, 8), weight).into_dyn(),
            ))
        };
        ms.main_table_mut()
            .add_column(
                casa_tables::ColumnSchema::array_variable(
                    "WEIGHT_SPECTRUM",
                    casa_core::PrimitiveType::Float32,
                    Some(2),
                ),
                Some(spectrum(1.0)),
            )
            .expect("spectral weights");
        let mut weights = ndarray::Array2::from_elem((4, 8), f32::NAN);
        weights[[3, 7]] = 0.0;
        let last = ms.row_count() - 1;
        ms.main_table_mut()
            .cell_accessor_mut(last, "WEIGHT_SPECTRUM")
            .unwrap()
            .set(Value::Array(ArrayValue::Float32(weights.into_dyn())))
            .unwrap();
    }
    let rows = ms.main_table().row_count() as u64;
    ms.save().expect("saved");
    drop(ms);
    let v4 = root.path().join("sparse.ps.zarr");
    to_msv4(
        &path,
        &v4,
        &ConversionOptions {
            data_groups: None,
            accept: vec![LossKind::Sigma, LossKind::Tables, LossKind::Columns],
            batch_bytes: 1 << 20,
            workers: 1,
            chunks: [5, 0, chunk_channels, 0],
            codec: casa_ms::observation_io::Msv4Codec::BloscLz4,
            padding: PaddingRows::Flagged,
            creator: "survey law".into(),
            creation_date: "2026-10-30T00:00:00+00:00".into(),
        },
    )
    .expect("converted");
    let original = Msv2Observation::open(&path).expect("the MeasurementSet opens");
    assert_eq!(surveyed(&original, Some(&original), false), rows);
    let converted = Msv4Observation::open(&v4).expect("the processing set opens");
    assert_eq!(
        surveyed(&converted, None, remove_row || late_weight),
        rows,
        "an acquisition the MSv4 holds as padding is not a selected sample"
    );
}

/// The samples and epoch times `observation`'s survey selects under
/// `row_selection`, over every partition.
fn surveyed_under(observation: &Msv2Observation, row_selection: RowSelection) -> (u64, Vec<f64>) {
    let plan = SurveyPlan {
        observation,
        msv2: Some(observation),
        candidates: Candidates {
            data_group: "base".into(),
            partitions: vec![],
        },
        row_selection,
        image_row_epoch: false,
        w_range: false,
        track_pb_antennas: false,
        track_aw_pa_epochs: false,
        first_cross: false,
    };
    let catalogue = observation.catalogue();
    let (mut total, mut times) = (0, Vec::new());
    for id in catalogue.partition_ids() {
        let entry = catalogue.partition(id);
        let candidate = Candidate {
            id,
            spectral_window: entry.window.0 as usize,
            wavelength_m: None,
        };
        let mut facts = Facts {
            weights: Vec::new(),
            fields: BTreeSet::new(),
            first_visibility: None,
            earliest_field_id: None,
            observation_ids: BTreeSet::new(),
            pb_antennas: Vec::new(),
            image_first_row: None,
            time_bounds_mjd_seconds: [f64::INFINITY, f64::NEG_INFINITY],
            w: WRange::EMPTY,
            epochs: [(candidate.spectral_window, Vec::new())].into(),
        };
        let request = plan.request(&candidate, entry, false, 1 << 20);
        total += survey_partition(
            &plan,
            &candidate,
            &request,
            &mut BatchBuffers::default(),
            &mut facts,
            None,
        )
        .expect("the survey reads");
        times.extend(
            facts
                .epochs
                .into_values()
                .flatten()
                .map(|epoch| epoch.time_mjd_seconds),
        );
    }
    (total, times)
}

/// A scan selection counts only the selected scan's samples, and every
/// epoch the survey keeps lies within that scan: the counts are CASA
/// 6.7.6.14's rows for `scan='1'` and `scan='3'` on `mssel_test_small.ms`
/// (`tclean-selection-casa-20261031.json`), out of 1,058.
#[test]
fn a_scan_selection_surveys_only_its_scans_times() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../libs/casacore/casa-ms/tests/fixtures/mssel_test_small.ms.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(
        std::fs::File::open(fixture).expect("the fixture"),
    ))
    .unpack(root.path())
    .expect("unpacked");
    let path = root.path().join("mssel_test_small.ms");
    let ms = MeasurementSet::open(&path).expect("the MeasurementSet");
    let main = ms.main_table();
    let scan_times = |scan: i32| {
        let times = (0..main.row_count())
            .filter(|row| {
                matches!(
                    main.cell_accessor(*row, "SCAN_NUMBER").unwrap().scalar().unwrap(),
                    casa_core::ScalarValue::Int32(number) if *number == scan
                )
            })
            .map(
                |row| match main.cell_accessor(row, "TIME").unwrap().scalar().unwrap() {
                    casa_core::ScalarValue::Float64(time) => *time,
                    other => panic!("TIME is {other:?}"),
                },
            )
            .collect::<Vec<_>>();
        let lower = times.iter().copied().fold(f64::INFINITY, f64::min);
        let upper = times.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        [lower, upper]
    };
    let observation = Msv2Observation::open(&path).expect("the MeasurementSet opens");
    let all = RowSelection::new(IdSelection::All, UvSelection::All, IntentSelection::All);
    assert_eq!(surveyed_under(&observation, all.clone()).0, 1_058);
    for (scan, rows) in [(1, 322), (3, 736)] {
        let selection = all
            .clone()
            .with_scan_observation(IdSelection::Only(vec![scan]), IdSelection::All);
        let (samples, times) = surveyed_under(&observation, selection);
        assert_eq!(samples, rows, "scan {scan}");
        let [lower, upper] = scan_times(scan as i32);
        assert!(!times.is_empty());
        assert!(
            times.iter().all(|time| (lower..=upper).contains(time)),
            "scan {scan}: an epoch outside {lower}..={upper}"
        );
    }
}

#[test]
fn a_row_not_row_flagged_counts_however_its_cells_are_flagged() {
    assert_eq!(
        aw_cross_times([(false, true, false), (false, false, false)]).0,
        Some(T0)
    );
    assert_eq!(
        aw_cross_times([(false, true, false), (false, true, false)]).0,
        Some(T0)
    );
}

#[test]
fn a_row_flagged_row_does_not_count_however_its_cells_are_flagged() {
    assert_eq!(
        aw_cross_times([(true, false, false), (false, false, false)]).0,
        Some(T0 + 3600.0)
    );
    assert_eq!(
        aw_cross_times([(true, false, false), (true, false, false)]).0,
        None
    );
}

#[test]
fn rotation_epochs_exclude_flagged_and_auto_only_visibility_buffers() {
    let both_cross = aw_cross_times([(true, false, false), (false, true, false)]);
    assert_eq!(both_cross.1, [T0 + 3600.0]);
    let earlier_auto = aw_cross_times([(false, false, true), (false, true, false)]);
    assert_eq!(earlier_auto.1, [T0 + 3600.0]);
}

#[test]
fn survey_batch_plan_aligns_msv4_chunks_and_scales_lanes_within_budget() {
    let chunk = 14_376_960_usize;
    let staging = chunk * 2 + 4096;
    let v2 = plan_survey_batching(
        SurveyBatchDemand {
            min_batch_bytes: SURVEY_BATCH_BYTES,
            fixed_bytes: 16_384,
            max_chunk_bytes: SURVEY_BATCH_BYTES,
            max_total_bytes: 4 << 20,
            max_io_staging: 8 << 20,
            max_decode_lane: 0,
        },
        4,
        4 << 30,
    );
    assert_eq!(
        v2,
        SurveyBatchPlan {
            batch_bytes: SURVEY_BATCH_BYTES,
            io_staging_bytes: 0,
            decode_lanes: 1,
            extra_decode_staging: 0,
        }
    );

    let v4_demand = SurveyBatchDemand {
        min_batch_bytes: 1_437_696,
        fixed_bytes: 0,
        max_chunk_bytes: chunk,
        max_total_bytes: 512 << 20,
        max_io_staging: staging,
        max_decode_lane: staging,
    };
    assert_eq!(
        plan_survey_batching(v4_demand, 4, 4 << 30),
        SurveyBatchPlan {
            batch_bytes: chunk * 4,
            io_staging_bytes: staging,
            decode_lanes: 4,
            extra_decode_staging: staging * 3,
        }
    );
    assert_eq!(
        plan_survey_batching(v4_demand, 1, 4 << 30),
        SurveyBatchPlan {
            batch_bytes: chunk,
            io_staging_bytes: staging,
            decode_lanes: 1,
            extra_decode_staging: 0,
        }
    );
    assert_eq!(
        plan_survey_batching(v4_demand, 4, 40_000_000),
        SurveyBatchPlan {
            batch_bytes: 1_437_696,
            io_staging_bytes: staging,
            decode_lanes: 1,
            extra_decode_staging: 0,
        }
    );
}
