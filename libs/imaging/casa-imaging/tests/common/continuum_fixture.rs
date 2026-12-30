// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn tiny_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "input.ms",
        MeasurementSetFixtureOptions::new(false, false, 1, 1, 2, 1, false),
    )
}

pub(super) fn multi_row_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "multi-row-input.ms",
        MeasurementSetFixtureOptions::new(false, false, 1, 1, 2, 8, false),
    )
}

pub(super) fn flagged_polarized_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "polarized-input.ms",
        MeasurementSetFixtureOptions::new(true, true, 2, 1, 2, 1, false)
            .with_vla_observation_metadata(),
    )
}

pub(super) fn out_of_band_evla_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "out-of-band-evla-input.ms",
        MeasurementSetFixtureOptions::new(true, false, 1, 1, 2, 1, false)
            .with_vla_observation_metadata()
            .with_first_frequency_hz(55.0e9),
    )
}

pub(super) fn four_spw_vla_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "four-spw-vla-aw-input.ms",
        MeasurementSetFixtureOptions::new(true, false, 8, 4, 4, 24, false)
            .with_vla_observation_metadata(),
    )
}

pub(super) fn full_stokes_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "full-stokes-input.ms",
        MeasurementSetFixtureOptions::new(true, false, 2, 1, 27, 702, false),
    )
}

pub(super) fn full_polarization_linear_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "full-polarization-linear-input.ms",
        MeasurementSetFixtureOptions::new(true, false, 2, 1, 27, 702, false)
            .with_linear_correlations(),
    )
}

pub(super) fn unequal_linear_parallel_hand_measurement_set(
    root: &Path,
    name: &str,
    parallel_hand_weights: [f32; 2],
) -> PathBuf {
    measurement_set_fixture(
        root,
        name,
        MeasurementSetFixtureOptions::new(true, false, 1, 1, 2, 1, false)
            .with_linear_correlations()
            .with_parallel_hand_weights(parallel_hand_weights),
    )
}

pub(super) fn spectral_line_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "line-input.ms",
        MeasurementSetFixtureOptions::new(true, true, 4, 1, 2, 1, false),
    )
}

pub(super) fn line_model_measurement_set(root: &Path, channels: usize) -> PathBuf {
    measurement_set_fixture(
        root,
        "line-model-input.ms",
        MeasurementSetFixtureOptions::new(true, false, channels, 1, 2, 1, false),
    )
}

pub(super) fn spectral_line_many_row_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "many-line-input.ms",
        MeasurementSetFixtureOptions::new(true, true, 4, 1, 2, 8192, false),
    )
}

pub(super) fn vla_spectral_line_measurement_set(root: &Path) -> PathBuf {
    let mut options = MeasurementSetFixtureOptions::new(true, true, 4, 1, 2, 1, false)
        .with_vla_observation_metadata();
    options.native_evla_cf = true;
    measurement_set_fixture(root, "vla-line-input.ms", options)
}

pub(super) fn spectral_spacing_measurement_set(
    root: &Path,
    name: &str,
    channels: usize,
    width: f64,
    epochs: [f64; 2],
) -> PathBuf {
    let path = measurement_set_fixture(
        root,
        name,
        MeasurementSetFixtureOptions::new(false, false, channels, 1, 2, epochs.len(), false)
            .with_vla_observation_metadata(),
    );
    let mut ms = MeasurementSet::open(&path).unwrap();
    let mut spw = ms.spectral_window_mut().unwrap();
    let frequencies = (0..channels).map(|i| 1.0e9 + i as f64 * width).collect();
    spw.set_array(
        0,
        "CHAN_FREQ",
        ArrayValue::Float64(ArrayD::from_shape_vec(vec![channels], frequencies).unwrap()),
    )
    .unwrap();
    spw.set_f64(0, "REF_FREQUENCY", 1.0e9).unwrap();
    spw.set_f64(0, "TOTAL_BANDWIDTH", width * channels as f64)
        .unwrap();
    for column in ["CHAN_WIDTH", "EFFECTIVE_BW", "RESOLUTION"] {
        spw.set_array(
            0,
            column,
            ArrayValue::Float64(ArrayD::from_elem(vec![channels], width)),
        )
        .unwrap();
    }
    let mut rows = ms.main_table_mut().row_accessor_mut();
    for (row, epoch) in epochs.into_iter().enumerate() {
        rows.set_cell(row, "TIME", float(epoch)).unwrap();
        rows.set_cell(row, "TIME_CENTROID", float(epoch)).unwrap();
        rows.set_cell(
            row,
            "DATA",
            Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                vec![1, channels],
                Complex32::new(1.0, 0.0),
            ))),
        )
        .unwrap();
    }
    ms.save().unwrap();
    path
}

pub(super) fn thirty_two_channel_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "thirty-two-channel-input.ms",
        MeasurementSetFixtureOptions::new(false, false, 32, 1, 2, 1, false),
    )
}

pub(super) fn thirty_two_channel_multi_row_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "thirty-two-channel-multi-row-input.ms",
        MeasurementSetFixtureOptions::new(false, false, 32, 1, 2, 8, false).with_two_fields(),
    )
}

pub(super) fn thirty_two_channel_mosaic_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "thirty-two-channel-mosaic-input.ms",
        MeasurementSetFixtureOptions::new(false, false, 32, 1, 2, 8, false)
            .with_two_fields()
            .with_vla_observation_metadata(),
    )
}

/// 16,384 rows of 32 channels: a source whose preferred blocks outgrow a
/// small memory ceiling.
pub(super) fn thirty_two_channel_many_row_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "thirty-two-channel-many-row-input.ms",
        MeasurementSetFixtureOptions::new(false, false, 32, 1, 2, 16_384, false),
    )
}

pub(super) fn four_channel_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "four-channel-input.ms",
        MeasurementSetFixtureOptions::new(false, false, 4, 1, 2, 1, false),
    )
}

pub(super) fn undefined_weight_spectrum_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "undefined-weight-spectrum.ms",
        MeasurementSetFixtureOptions::new(false, false, 1, 1, 2, 1, true),
    )
}

pub(super) fn alma_primary_beam_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "alma-primary-beam-input.ms",
        MeasurementSetFixtureOptions::new(false, false, 2, 2, 2, 8, false)
            .with_alma_observation_metadata(),
    )
}

#[derive(Clone, Copy)]
pub(super) struct MeasurementSetFixtureOptions {
    polarized: bool,
    flag_cross_hand: bool,
    channel_count: usize,
    spectral_window_count: usize,
    antenna_count: usize,
    main_row_count: usize,
    undefined_weight_spectrum: bool,
    linear_correlations: bool,
    parallel_hand_weights: Option<[f32; 2]>,
    telescope_name: Option<&'static str>,
    dish_diameter_m: f64,
    field_count: usize,
    native_evla_cf: bool,
    first_frequency_hz: Option<f64>,
}

impl MeasurementSetFixtureOptions {
    const fn new(
        polarized: bool,
        flag_cross_hand: bool,
        channel_count: usize,
        spectral_window_count: usize,
        antenna_count: usize,
        main_row_count: usize,
        undefined_weight_spectrum: bool,
    ) -> Self {
        Self {
            polarized,
            flag_cross_hand,
            channel_count,
            spectral_window_count,
            antenna_count,
            main_row_count,
            undefined_weight_spectrum,
            linear_correlations: false,
            parallel_hand_weights: None,
            telescope_name: None,
            dish_diameter_m: 25.0,
            field_count: 1,
            native_evla_cf: false,
            first_frequency_hz: None,
        }
    }

    const fn with_linear_correlations(mut self) -> Self {
        self.linear_correlations = true;
        self
    }

    const fn with_parallel_hand_weights(mut self, weights: [f32; 2]) -> Self {
        self.parallel_hand_weights = Some(weights);
        self
    }

    const fn with_alma_observation_metadata(mut self) -> Self {
        self.telescope_name = Some("ALMA");
        self.dish_diameter_m = 12.0;
        self
    }

    const fn with_vla_observation_metadata(mut self) -> Self {
        self.telescope_name = Some("EVLA");
        self.dish_diameter_m = 25.0;
        self
    }

    const fn with_two_fields(mut self) -> Self {
        self.field_count = 2;
        self
    }

    const fn with_first_frequency_hz(mut self, first_frequency_hz: f64) -> Self {
        self.first_frequency_hz = Some(first_frequency_hz);
        self
    }
}

pub(super) fn measurement_set_fixture(
    root: &Path,
    name: &str,
    options: MeasurementSetFixtureOptions,
) -> PathBuf {
    let output = root.join(name);
    let mut builder = MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data);
    if options.undefined_weight_spectrum {
        builder = builder.with_main_column(OptionalMainColumn::WeightSpectrum);
    }
    if options.polarized {
        builder = builder.with_main_column(OptionalMainColumn::ModelData);
    }
    if options.channel_count == 4 {
        builder = builder.with_main_column(OptionalMainColumn::CorrectedData);
    }
    let mut measurement_set =
        MeasurementSet::create_memory(builder).expect("create in-memory application fixture");
    populate_fixture(&mut measurement_set, options);
    measurement_set
        .save_as(&output)
        .expect("persist fixture with production tiled bindings");

    let persisted = MeasurementSet::open(&output).expect("inspect persisted fixture");
    for column in ["DATA", "FLAG", "WEIGHT"] {
        assert!(
            persisted
                .main_table()
                .data_manager_info()
                .iter()
                .any(|manager| manager.dm_type == "TiledShapeStMan"
                    && manager.columns.iter().any(|name| name == column)),
            "{column} must use TiledShapeStMan"
        );
    }
    output
}

pub(super) fn populate_fixture(
    measurement_set: &mut MeasurementSet,
    options: MeasurementSetFixtureOptions,
) {
    populate_observatory(measurement_set, options);
    let correlation_count = populate_fields_and_polarization(measurement_set, options);
    populate_spectral_windows_and_feeds(measurement_set, options);
    populate_visibilities(measurement_set, options, correlation_count);
}

fn populate_observatory(
    measurement_set: &mut MeasurementSet,
    options: MeasurementSetFixtureOptions,
) {
    let MeasurementSetFixtureOptions {
        antenna_count,
        dish_diameter_m,
        telescope_name,
        ..
    } = options;
    {
        let mut antennas = measurement_set.antenna_mut().expect("ANTENNA");
        for antenna in 0..antenna_count {
            let arm = (antenna % 3) as f64 * std::f64::consts::TAU / 3.0;
            let radius = 35.0 * (antenna / 3 + 1) as f64;
            antennas
                .add_antenna(
                    &format!("VLA{:02}", antenna + 1),
                    &format!("N{:02}", antenna + 1),
                    "GROUND-BASED",
                    "ALT-AZ",
                    [
                        -1_601_185.4 + radius * arm.cos(),
                        -5_041_977.5 + radius * arm.sin(),
                        3_554_875.9,
                    ],
                    [0.0; 3],
                    dish_diameter_m,
                )
                .expect("add fixture antenna");
        }
    }

    if let Some(telescope_name) = telescope_name {
        measurement_set
            .subtable_mut(SubtableId::Observation)
            .expect("OBSERVATION")
            .add_row(required_row(
                schema::observation::REQUIRED_COLUMNS,
                &[
                    ("TELESCOPE_NAME", string(telescope_name)),
                    (
                        "TIME_RANGE",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(
                                vec![2],
                                vec![59_000.0 * 86_400.0, 59_000.0 * 86_400.0 + 10.0],
                            )
                            .expect("observation time-range shape"),
                        )),
                    ),
                    ("OBSERVER", string("casa-rs-test")),
                    ("PROJECT", string("synthetic-aca-mvc")),
                    ("RELEASE_DATE", float(59_000.0 * 86_400.0)),
                ],
            ))
            .expect("add OBSERVATION row");
    }
}

fn populate_fields_and_polarization(
    measurement_set: &mut MeasurementSet,
    options: MeasurementSetFixtureOptions,
) -> usize {
    let MeasurementSetFixtureOptions {
        polarized,
        linear_correlations,
        field_count,
        ..
    } = options;
    let correlation_codes = if !polarized {
        vec![1]
    } else if linear_correlations {
        vec![9, 10, 11, 12]
    } else {
        vec![5, 6, 7, 8]
    };
    let correlation_count = correlation_codes.len();
    let correlation_products = if polarized {
        vec![0, 0, 0, 1, 1, 0, 1, 1]
    } else {
        vec![0, 0]
    };
    for field_id in 0..field_count {
        let direction = ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![2, 1], vec![1.0 + field_id as f64 * 1.0e-4, 0.5])
                .expect("direction shape"),
        );
        measurement_set
            .subtable_mut(SubtableId::Field)
            .expect("FIELD")
            .add_row(required_row(
                schema::field::REQUIRED_COLUMNS,
                &[
                    ("NAME", string(&format!("APPLICATION_FIELD_{field_id}"))),
                    ("CODE", string("TARGET")),
                    ("NUM_POLY", int(0)),
                    ("DELAY_DIR", Value::Array(direction.clone())),
                    ("PHASE_DIR", Value::Array(direction.clone())),
                    ("REFERENCE_DIR", Value::Array(direction)),
                    ("SOURCE_ID", int(-1)),
                    ("TIME", float(59_000.0 * 86_400.0)),
                    ("FLAG_ROW", boolean(false)),
                ],
            ))
            .expect("add FIELD row");
    }

    measurement_set
        .subtable_mut(SubtableId::Polarization)
        .expect("POLARIZATION")
        .add_row(required_row(
            schema::polarization::REQUIRED_COLUMNS,
            &[
                ("NUM_CORR", int(correlation_count as i32)),
                (
                    "CORR_TYPE",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(vec![correlation_count], correlation_codes)
                            .expect("correlation shape"),
                    )),
                ),
                (
                    "CORR_PRODUCT",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(vec![2, correlation_count], correlation_products)
                            .expect("receptor-pair shape"),
                    )),
                ),
                ("FLAG_ROW", boolean(false)),
            ],
        ))
        .expect("add POLARIZATION row");

    correlation_count
}

fn populate_spectral_windows_and_feeds(
    measurement_set: &mut MeasurementSet,
    options: MeasurementSetFixtureOptions,
) {
    let MeasurementSetFixtureOptions {
        spectral_window_count,
        channel_count,
        antenna_count,
        ..
    } = options;
    for spw in 0..spectral_window_count {
        let base_frequency_hz = options
            .first_frequency_hz
            .unwrap_or(if options.native_evla_cf {
                3.0e9
            } else {
                44.0e9
            });
        let first_frequency_hz = base_frequency_hz + spw as f64 * 100.0e6;
        let frequency = Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(
                vec![channel_count],
                (0..channel_count)
                    .map(|channel| first_frequency_hz + channel as f64 * 1.0e6)
                    .collect(),
            )
            .expect("frequency shape"),
        ));
        let width = Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![channel_count], vec![1.0e6; channel_count])
                .expect("width shape"),
        ));
        measurement_set
            .subtable_mut(SubtableId::SpectralWindow)
            .expect("SPECTRAL_WINDOW")
            .add_row(required_row(
                schema::spectral_window::REQUIRED_COLUMNS,
                &[
                    ("NUM_CHAN", int(channel_count as i32)),
                    ("NAME", string(&format!("CONTINUUM_{spw}"))),
                    ("REF_FREQUENCY", float(first_frequency_hz)),
                    ("TOTAL_BANDWIDTH", float(channel_count as f64 * 1.0e6)),
                    ("CHAN_FREQ", frequency),
                    ("CHAN_WIDTH", width.clone()),
                    ("EFFECTIVE_BW", width.clone()),
                    ("RESOLUTION", width),
                    ("MEAS_FREQ_REF", int(5)),
                    ("NET_SIDEBAND", int(1)),
                    ("FREQ_GROUP", int(0)),
                    ("FREQ_GROUP_NAME", string("")),
                    ("IF_CONV_CHAIN", int(0)),
                    ("FLAG_ROW", boolean(false)),
                ],
            ))
            .expect("add SPECTRAL_WINDOW row");
        measurement_set
            .subtable_mut(SubtableId::DataDescription)
            .expect("DATA_DESCRIPTION")
            .add_row(required_row(
                schema::data_description::REQUIRED_COLUMNS,
                &[
                    ("SPECTRAL_WINDOW_ID", int(spw as i32)),
                    ("POLARIZATION_ID", int(0)),
                    ("FLAG_ROW", boolean(false)),
                ],
            ))
            .expect("add DATA_DESCRIPTION row");
    }

    if options.native_evla_cf {
        for antenna in 0..antenna_count {
            measurement_set
                .subtable_mut(SubtableId::Feed)
                .expect("FEED")
                .add_row(required_row(
                    schema::feed::REQUIRED_COLUMNS,
                    &[
                        ("ANTENNA_ID", int(antenna as i32)),
                        ("FEED_ID", int(0)),
                        ("SPECTRAL_WINDOW_ID", int(-1)),
                        ("NUM_RECEPTORS", int(2)),
                        ("TIME", float(0.0)),
                        ("INTERVAL", float(0.0)),
                        (
                            "RECEPTOR_ANGLE",
                            Value::Array(ArrayValue::Float64(
                                ArrayD::from_shape_vec(vec![2], vec![0.0, 0.0]).unwrap(),
                            )),
                        ),
                    ],
                ))
                .unwrap();
        }
    }
}

fn populate_visibilities(
    measurement_set: &mut MeasurementSet,
    options: MeasurementSetFixtureOptions,
    correlation_count: usize,
) {
    let MeasurementSetFixtureOptions {
        polarized,
        flag_cross_hand,
        channel_count,
        spectral_window_count,
        antenna_count,
        main_row_count,
        parallel_hand_weights,
        field_count,
        ..
    } = options;
    let visibilities = (0..correlation_count * channel_count)
        .map(|index| Complex32::new((index % 6 + 1) as f32, 0.0))
        .collect::<Vec<_>>();
    let flags = (0..correlation_count * channel_count)
        .map(|index| flag_cross_hand && index % 4 == 3)
        .collect::<Vec<_>>();
    let mut weights = vec![1.0; correlation_count];
    if let Some([first, last]) = parallel_hand_weights {
        weights[0] = first;
        weights[correlation_count - 1] = last;
    }
    let mut overrides = vec![
        ("ANTENNA1", int(0)),
        ("ANTENNA2", int(1)),
        ("FIELD_ID", int(0)),
        ("DATA_DESC_ID", int(0)),
        ("TIME", float(59_000.0 * 86_400.0)),
        ("TIME_CENTROID", float(59_000.0 * 86_400.0)),
        ("EXPOSURE", float(10.0)),
        ("INTERVAL", float(10.0)),
        ("SCAN_NUMBER", int(1)),
        (
            "UVW",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(vec![3], vec![30.0, 40.0, 0.0]).expect("UVW shape"),
            )),
        ),
        (
            "DATA",
            Value::Array(ArrayValue::Complex32(
                ArrayD::from_shape_vec(vec![correlation_count, channel_count], visibilities)
                    .expect("DATA shape"),
            )),
        ),
        (
            "FLAG",
            Value::Array(ArrayValue::Bool(
                ArrayD::from_shape_vec(vec![correlation_count, channel_count], flags)
                    .expect("FLAG shape"),
            )),
        ),
        (
            "WEIGHT",
            Value::Array(ArrayValue::Float32(
                ArrayD::from_shape_vec(vec![correlation_count], weights.clone())
                    .expect("WEIGHT shape"),
            )),
        ),
        (
            "SIGMA",
            Value::Array(ArrayValue::Float32(
                ArrayD::from_shape_vec(vec![correlation_count], weights).expect("SIGMA shape"),
            )),
        ),
        ("FLAG_ROW", boolean(false)),
    ];
    if polarized {
        overrides.push((
            "MODEL_DATA",
            Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                vec![correlation_count, channel_count],
                Complex32::new(9.0, 9.0),
            ))),
        ));
    }
    if channel_count == 4 {
        overrides.push((
            "CORRECTED_DATA",
            Value::Array(ArrayValue::Complex32(
                ArrayD::from_shape_vec(
                    vec![correlation_count, channel_count],
                    (0..correlation_count * channel_count)
                        .map(|index| Complex32::new(20.0 + index as f32, -3.0))
                        .collect(),
                )
                .expect("CORRECTED_DATA shape"),
            )),
        ));
    }
    let baselines = (0..antenna_count)
        .flat_map(|first| ((first + 1)..antenna_count).map(move |second| (first, second)))
        .collect::<Vec<_>>();
    for row in 0..main_row_count {
        let (antenna1, antenna2) = baselines[row % baselines.len()];
        let integration = row / baselines.len();
        let mut row_overrides = overrides.clone();
        replace_override(&mut row_overrides, "ANTENNA1", int(antenna1 as i32));
        replace_override(&mut row_overrides, "ANTENNA2", int(antenna2 as i32));
        replace_override(
            &mut row_overrides,
            "DATA_DESC_ID",
            int((row % spectral_window_count) as i32),
        );
        replace_override(
            &mut row_overrides,
            "FIELD_ID",
            int((row % field_count) as i32),
        );
        replace_override(
            &mut row_overrides,
            "TIME",
            float(59_000.0 * 86_400.0 + 10.0 * integration as f64),
        );
        replace_override(
            &mut row_overrides,
            "TIME_CENTROID",
            float(59_000.0 * 86_400.0 + 10.0 * integration as f64),
        );
        replace_override(
            &mut row_overrides,
            "UVW",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(
                    vec![3],
                    vec![
                        30.0 * (antenna2 - antenna1) as f64,
                        20.0 * (antenna1 + antenna2 + 1) as f64,
                        2.0 * integration as f64,
                    ],
                )
                .expect("UVW shape"),
            )),
        );
        add_main_row(measurement_set, &row_overrides);
    }
}

pub(super) fn replace_override(overrides: &mut [(&str, Value)], name: &str, value: Value) {
    overrides
        .iter_mut()
        .find(|(candidate, _)| *candidate == name)
        .expect("fixture override")
        .1 = value;
}

pub(super) fn add_main_row(measurement_set: &mut MeasurementSet, overrides: &[(&str, Value)]) {
    let schema = measurement_set
        .main_table()
        .schema()
        .expect("MAIN schema")
        .clone();
    let definitions = schema::main_table::REQUIRED_COLUMNS
        .iter()
        .chain(schema::main_table::OPTIONAL_COLUMNS.iter())
        .collect::<Vec<_>>();
    // A WEIGHT_SPECTRUM cell no override sets stays undefined, as in a
    // MeasurementSet whose spectral weights were never written; a default
    // would be a defined all-zero spectrum.
    let fields = schema
        .columns()
        .iter()
        .filter_map(|column| {
            if let Some((_, value)) = overrides.iter().find(|(name, _)| *name == column.name()) {
                return Some(RecordField::new(column.name(), value.clone()));
            }
            if column.name() == "WEIGHT_SPECTRUM" {
                return None;
            }
            let definition = definitions
                .iter()
                .find(|definition| definition.name == column.name())
                .expect("standard MAIN column");
            Some(RecordField::new(column.name(), default_value(definition)))
        })
        .collect();
    measurement_set
        .main_table_mut()
        .add_row(RecordValue::new(fields))
        .expect("add MAIN row");
}

pub(super) fn required_row(definitions: &[ColumnDef], overrides: &[(&str, Value)]) -> RecordValue {
    RecordValue::new(
        definitions
            .iter()
            .map(|definition| {
                overrides
                    .iter()
                    .find(|(name, _)| *name == definition.name)
                    .map(|(_, value)| RecordField::new(definition.name, value.clone()))
                    .unwrap_or_else(|| RecordField::new(definition.name, default_value(definition)))
            })
            .collect(),
    )
}

pub(super) fn default_value(definition: &ColumnDef) -> Value {
    match definition.column_kind {
        ColumnKind::Scalar => match definition.data_type {
            PrimitiveType::Int32 => int(0),
            PrimitiveType::Float64 => float(0.0),
            PrimitiveType::Bool => boolean(false),
            PrimitiveType::String => string(""),
            other => panic!("unsupported fixture scalar type {other:?}"),
        },
        ColumnKind::FixedArray { shape } => Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(shape.to_vec(), vec![0.0; shape.iter().product()])
                .expect("fixed-array default shape"),
        )),
        ColumnKind::VariableArray { ndim } => {
            let shape = vec![1; ndim];
            match definition.data_type {
                PrimitiveType::Bool => Value::Array(ArrayValue::Bool(
                    ArrayD::from_shape_vec(shape, vec![false]).expect("bool default shape"),
                )),
                PrimitiveType::Float32 => Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(shape, vec![0.0]).expect("f32 default shape"),
                )),
                PrimitiveType::Float64 => Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(shape, vec![0.0]).expect("f64 default shape"),
                )),
                PrimitiveType::Int32 => Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(shape, vec![0]).expect("i32 default shape"),
                )),
                PrimitiveType::String => Value::Array(ArrayValue::String(
                    ArrayD::from_shape_vec(shape, vec![String::new()])
                        .expect("string default shape"),
                )),
                PrimitiveType::Complex32 => Value::Array(ArrayValue::Complex32(
                    ArrayD::from_shape_vec(shape, vec![Complex32::new(0.0, 0.0)])
                        .expect("complex default shape"),
                )),
                other => panic!("unsupported fixture array type {other:?}"),
            }
        }
    }
}

pub(super) fn int(value: i32) -> Value {
    Value::Scalar(ScalarValue::Int32(value))
}

pub(super) fn float(value: f64) -> Value {
    Value::Scalar(ScalarValue::Float64(value))
}

pub(super) fn boolean(value: bool) -> Value {
    Value::Scalar(ScalarValue::Bool(value))
}

pub(super) fn string(value: &str) -> Value {
    Value::Scalar(ScalarValue::String(value.to_string()))
}

/// A request imaging `measurement_set` to `image_name`, resolved through
/// the catalog from the fixture's controls and `overrides` (a `null`
/// override restores the catalog's default). The fixture's controls: a
/// 16 × 16 image of 1 arcsec cells over field 0, data description 0 and
/// channel 0 of `DATA`, cleaned by one Högbom iteration of gain 1 in one
/// major cycle, with a PSF cutoff and primary-beam limit of 0.2.
pub(super) fn request(
    measurement_set: &Path,
    image_name: &Path,
    overrides: serde_json::Value,
) -> ImagingRequest {
    let mut values = serde_json::json!({
        "vis": measurement_set,
        "imagename": image_name,
        "imsize": 16,
        "cell": "1arcsec",
        "field": "0",
        "ddid": "0",
        "channel_start": 0,
        "channel_count": 1,
        "datacolumn": "DATA",
        "niter": 1,
        "cycleniter": 1,
        "nmajor": 1,
        "gain": 1.0,
        "psfcutoff": 0.2,
        "pblimit": 0.2,
    });
    let fields = values.as_object_mut().expect("controls");
    for (name, value) in overrides.as_object().expect("overrides object") {
        if value.is_null() {
            fields.remove(name);
        } else {
            fields.insert(name.clone(), value.clone());
        }
    }
    imaging::request(values)
}

/// The detected host, its balanced share, and no summary.
pub(super) fn context() -> RunContext {
    context_with(ResourcePolicy::Balanced)
}

/// The detected host under `policy`, and no summary.
pub(super) fn context_with(policy: ResourcePolicy) -> RunContext {
    imaging::context(policy)
}

/// What a run admits before compile reads anything and keeps for the run:
/// the process-wide caches and the Measures catalogs. A ceiling meant for a
/// run's own phases adds it.
pub(super) fn compile_resident() -> u64 {
    casa_imaging_runtime::process_cache_bytes() + casa_ms::MEASURES_RUNTIME_BYTES as u64
}

/// Run `request` in [`context`].
pub(super) fn execute(
    request: &ImagingRequest,
) -> Result<ImagingOutcome, ApplicationDispatchError> {
    casa_imaging::execute(request, context())
}

/// Twelve integrations of fifteen baselines each, with an initially
/// undefined spectral-weight column and linear correlations.
pub(super) fn selected_weights_measurement_set(root: &Path) -> PathBuf {
    measurement_set_fixture(
        root,
        "selected-weights.ms",
        MeasurementSetFixtureOptions::new(true, false, 16, 1, 6, 180, true)
            .with_linear_correlations(),
    )
}
