// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read at most two weight columns per mixed batch. Keep each source's
//! rows in their original order. Read spectra into the front of the
//! admitted target and expand backwards without another spectral buffer.

use super::super::Msv2WeightSelection;
use super::{IoCounters, ObservationError, ReadJob, invalid, slab_ranges};

pub(super) struct Split<'a> {
    selection: &'a Msv2WeightSelection,
    start: usize,
    present: &'a [usize],
    rows: &'a mut Vec<usize>,
    spectra: usize,
    scalar: &'a mut Vec<f32>,
    stored: usize,
    width: usize,
    total: usize,
}

impl<'a> Split<'a> {
    pub(super) fn new(
        (selection, start): (&'a Msv2WeightSelection, usize),
        rows: &[usize],
        present: &'a [usize],
        stored: usize,
        channels: usize,
        ordered: &'a mut Vec<usize>,
        scalar: &'a mut Vec<f32>,
    ) -> Result<Self, ObservationError> {
        if rows.len() != present.len() {
            return Err(invalid("mixed weight rows and present indices disagree"));
        }
        if stored == 0 {
            return Err(invalid("mixed weight batch has zero stored correlations"));
        }
        let width = stored
            .checked_mul(channels)
            .ok_or_else(|| invalid("mixed weight cell width overflow"))?;
        let total = present
            .len()
            .checked_mul(width)
            .ok_or_else(|| invalid("mixed weight batch size overflow"))?;
        ordered.clear();
        ordered.reserve(rows.len());
        let matching = |spectral| {
            rows.iter()
                .zip(present)
                .filter(move |&(_, &sample)| selection.spectral(start, sample) == spectral)
                .map(|(&row, _)| row)
        };
        ordered.extend(matching(true));
        let spectra = ordered.len();
        ordered.extend(matching(false));
        let scalar_elems = (rows.len() - spectra)
            .checked_mul(stored)
            .ok_or_else(|| invalid("mixed scalar weight buffer size overflow"))?;
        scalar.clear();
        scalar.reserve(scalar_elems);
        Ok(Self {
            selection,
            start,
            present,
            rows: ordered,
            spectra,
            scalar,
            stored,
            width,
            total,
        })
    }

    pub(super) fn enqueue_jobs<'b>(
        &'b mut self,
        target: &'b mut Vec<f32>,
        tile_rows: usize,
        lanes: usize,
        counters: &mut IoCounters,
        jobs: &mut Vec<ReadJob<'b>>,
    ) -> Result<(), ObservationError> {
        let (spectral, scalar) = self.rows.split_at(self.spectra);
        target.resize(self.total, 0.0);
        counters.read_calls += usize::from(!spectral.is_empty() && !scalar.is_empty());
        if !spectral.is_empty() {
            let spectral_elems = self
                .spectra
                .checked_mul(self.width)
                .ok_or_else(|| invalid("mixed spectral weight slab size overflow"))?;
            let ranges = slab_ranges(
                spectral.len(),
                tile_rows,
                self.width.saturating_mul(size_of::<f32>()),
                lanes,
            );
            let mut rest = &mut target[..spectral_elems];
            for range in ranges {
                let slice_len = range
                    .len()
                    .checked_mul(self.width)
                    .ok_or_else(|| invalid("mixed spectral weight slice size overflow"))?;
                let (head, tail) = rest.split_at_mut(slice_len);
                rest = tail;
                jobs.push(ReadJob::Slab2D {
                    column: "WEIGHT_SPECTRUM",
                    rows: &spectral[range],
                    dst: super::RowChannelSliceMut::Float32(head),
                });
            }
        }
        if !scalar.is_empty() {
            self.scalar.clear();
            jobs.push(ReadJob::Vec1D {
                column: "WEIGHT",
                rows: scalar,
                axis0: self.stored,
                dst: super::SelectedArray1DCellsMut::Float32(self.scalar),
            });
        }
        Ok(())
    }

    pub(super) fn expand(
        &self,
        target: &mut [f32],
        counters: &mut IoCounters,
    ) -> Result<(), ObservationError> {
        let mut remaining = self.spectra;
        let expected_scalar = (self.rows.len() - remaining)
            .checked_mul(self.stored)
            .ok_or_else(|| invalid("mixed scalar weight size overflow"))?;
        if self.scalar.len() != expected_scalar {
            return Err(invalid("WEIGHT does not match the stored correlations"));
        }
        if target.len() != self.total {
            return Err(invalid(
                "WEIGHT_SPECTRUM target length disagrees with mixed batch",
            ));
        }
        if self.width == 0 {
            return Ok(());
        }
        for (index, &sample) in self.present.iter().enumerate().rev() {
            if remaining == index + 1 {
                break;
            }
            let dst = index * self.width;
            if self.selection.spectral(self.start, sample) {
                remaining -= 1;
                let src = remaining * self.width;
                target.copy_within(src..src + self.width, dst);
            } else {
                let src = (index - remaining) * self.stored;
                let hand = &self.scalar[src..src + self.stored];
                for channel in target[dst..dst + self.width].chunks_exact_mut(self.stored) {
                    channel.copy_from_slice(hand);
                }
            }
            counters.copied_elements += self.width;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::path::Path;
    use std::sync::Mutex;

    use casa_core::{ArrayValue, Value};
    use casa_observation::{
        AccessRequest, BatchBuffers, CorrelationRequest, Deliver, FieldSelection, FlagsFrom,
        Grouping, ObservationError, PartitionId, ReadEvent, ReadExecutor, Roles, SigmaFallback,
        TimeSelection, VisibilityCursor, WeightRequest, inverse_sigma_squared,
    };
    use casa_tables::{Table, TableOptions};
    use ndarray::{ArrayD, IxDyn};

    use super::Split;
    use crate::observation_io::msv2::Msv2Observation;
    use crate::observation_io::msv2::cursor::{Msv2Cursor, slab_ranges};

    struct TestExec(usize);

    impl ReadExecutor for TestExec {
        fn concurrency(&self) -> usize {
            self.0
        }

        fn run_indexed(
            &self,
            count: usize,
            operation: &(dyn Fn(usize) -> Result<(), ObservationError> + Sync),
        ) -> Result<(), ObservationError> {
            let errors: Vec<Mutex<Option<ObservationError>>> =
                (0..count).map(|_| Mutex::new(None)).collect();
            std::thread::scope(|scope| {
                for (idx, slot) in errors.iter().enumerate() {
                    scope.spawn(move || {
                        if let Err(err) = operation(idx) {
                            *slot.lock().expect("lock") = Some(err);
                        }
                    });
                }
            });
            for slot in errors {
                if let Some(err) = slot.into_inner().expect("lock") {
                    return Err(err);
                }
            }
            Ok(())
        }
    }

    #[test]
    fn slab_ranges_handles_extreme_tile_rows_without_overflow() {
        assert_eq!(slab_ranges(10_000, usize::MAX, 64, 4), vec![0..10_000]);
        assert_eq!(
            slab_ranges(10_000, usize::MAX / 2 + 1, 64, 4),
            vec![0..10_000]
        );
        assert_eq!(slab_ranges(10_000, 1, usize::MAX, 4).len(), 4);
    }

    #[cfg(unix)]
    #[test]
    fn split_rejects_mismatched_lengths_zero_stored_and_overflow() {
        let root = tempfile::tempdir().expect("tempdir");
        let path = unpack_trial_ms(root.path());
        {
            let mut main = Table::open(TableOptions::new(&path)).expect("open MAIN");
            main.add_column(
                casa_tables::ColumnSchema::array_variable(
                    "WEIGHT_SPECTRUM",
                    casa_core::PrimitiveType::Float32,
                    Some(2),
                ),
                None,
            )
            .expect("add WEIGHT_SPECTRUM");
            main.save(TableOptions::new(&path)).expect("save");
        }
        let obs = Msv2Observation::open_for_selection(&path, &Default::default(), &mut |_| Ok(()))
            .expect("open");
        let sel = obs
            .weight_selection(PartitionId(0), false)
            .expect("selection");
        let mut rows_buf = Vec::new();
        let mut scalar_buf = Vec::new();
        assert!(
            Split::new(
                (&sel, 0),
                &[0, 1],
                &[0],
                4,
                8,
                &mut rows_buf,
                &mut scalar_buf
            )
            .is_err()
        );
        assert!(Split::new((&sel, 0), &[0], &[0], 0, 8, &mut rows_buf, &mut scalar_buf).is_err());
        assert!(
            Split::new(
                (&sel, 0),
                &[0],
                &[0],
                usize::MAX,
                2,
                &mut rows_buf,
                &mut scalar_buf,
            )
            .is_err()
        );
    }

    #[cfg(unix)]
    fn unpack_trial_ms(root: &Path) -> std::path::PathBuf {
        let archive =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ms_trial/ms_trial.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            File::open(archive).expect("archive"),
        ))
        .unpack(root)
        .expect("unpack");
        root.join("ms_trial.ms")
    }

    #[cfg(unix)]
    #[test]
    fn read_calls_match_between_sequential_and_parallel_without_scalar_roles() {
        let root = tempfile::tempdir().expect("tempdir");
        let path = unpack_trial_ms(root.path());
        let obs = Msv2Observation::open(&path).expect("open");
        let nchan = obs.catalogue().partitions[0].frequencies_hz.len();
        // Values + UVW only: `has_scalar_role(roles)` is false, while `active_roles == 2`.
        let request = AccessRequest {
            partitions: vec![PartitionId(0)],
            data_group: "base".to_string(),
            roles: Roles {
                values: true,
                flags: false,
                weights: false,
                uvw: true,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: false,
            },
            weights: WeightRequest::Stored,
            channels: 0..nchan,
            times: TimeSelection::All,
            fields: FieldSelection::All,
            correlations: CorrelationRequest {
                deliver: Deliver::All,
                flags_from: FlagsFrom::Delivered,
            },
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        };
        let drain = |exec: Option<&dyn ReadExecutor>| {
            let mut trav = obs.bind_read(&request).expect("bind");
            let mut buf = BatchBuffers::default();
            let mut vis = Vec::new();
            while let Some(ev) = trav.next_with(&mut buf, exec).expect("next") {
                if let ReadEvent::Batch(b) = ev {
                    vis.extend(
                        b.group
                            .values
                            .expect("values")
                            .iter()
                            .map(|c| (c.re.to_bits(), c.im.to_bits())),
                    );
                }
            }
            (vis, trav.counters())
        };
        let (seq_vis, seq_io) = drain(None);
        let (par_vis, par_io) = drain(Some(&TestExec(4)));
        assert_eq!(seq_vis, par_vis);
        assert_eq!(seq_io.read_calls, par_io.read_calls);
        // Only 2 columns (DATA and UVW), never a phantom scalar read_call.
        assert_eq!(seq_io.read_calls, 2);
    }

    #[cfg(unix)]
    #[test]
    fn packed_flags_fallback_releases_scratch_buffer_capacity() {
        let root = tempfile::tempdir().expect("tempdir");
        let path = unpack_trial_ms(root.path());
        // Rewrite FLAG in StandardStMan so packed_flags declines and falls back.
        let obs = Msv2Observation::open(&path).expect("open");
        let nchan = obs.catalogue().partitions[0].frequencies_hz.len();
        let request = AccessRequest {
            partitions: vec![PartitionId(0)],
            data_group: "base".to_string(),
            roles: Roles {
                values: false,
                flags: true,
                weights: false,
                uvw: false,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: false,
            },
            weights: WeightRequest::Stored,
            channels: 0..nchan,
            times: TimeSelection::All,
            fields: FieldSelection::All,
            correlations: CorrelationRequest {
                deliver: Deliver::All,
                flags_from: FlagsFrom::Delivered,
            },
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        };
        let (estimate, resolved) = obs
            .estimate_partition(&request, PartitionId(0))
            .expect("estimate");
        let mut cursor = Msv2Cursor::bind(&obs, &request, estimate, resolved).expect("bind");
        let mut buf = BatchBuffers::default();
        cursor.fill_with(&mut buf, None).expect("fill");
        if !cursor.packed_flags_ok {
            assert_eq!(
                cursor.scratch.packed_flags.capacity(),
                0,
                "abandoned packed_flags scratch must be freed after fallback"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn subset_inverse_sigma_squared_handles_edge_sigmas_and_preserves_nan_padding() {
        let root = tempfile::tempdir().expect("tempdir");
        let path = unpack_trial_ms(root.path());
        {
            let mut main = Table::open(TableOptions::new(&path)).expect("open MAIN");
            // Populate SIGMA with NaN, +0.0, -0.0, negative, +inf, subnormal, and normal values.
            let edge = [f32::NAN, 0.0, -2.0, f32::MIN_POSITIVE / 2.0];
            let edge2 = [-0.0, f32::INFINITY, 2.0, 0.5];
            for row in 0..main.row_count() {
                let vals = if row % 2 == 0 { edge } else { edge2 };
                main.cell_accessor_mut(row, "SIGMA")
                    .and_then(|mut c| {
                        c.set(Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(IxDyn(&[4]), vals.to_vec()).unwrap(),
                        )))
                    })
                    .expect("set SIGMA");
            }
            main.remove_rows(&[0]).expect("remove row 0 for padding");
            main.save(TableOptions::new(&path)).expect("save");
        }
        let obs = Msv2Observation::open(&path).expect("open");
        let entry = &obs.catalogue().partitions[0];
        let keep_corrs = vec![entry.correlations[0], entry.correlations[3]];
        let request = AccessRequest {
            partitions: vec![PartitionId(0)],
            data_group: "base".to_string(),
            roles: Roles {
                values: false,
                flags: false,
                weights: true,
                uvw: false,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: false,
            },
            weights: WeightRequest::InverseSigmaSquared {
                fallback: SigmaFallback::Refuse,
            },
            channels: 0..1,
            times: TimeSelection::All,
            fields: FieldSelection::All,
            correlations: CorrelationRequest {
                deliver: Deliver::These(keep_corrs),
                flags_from: FlagsFrom::Delivered,
            },
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        };
        let mut trav = obs.bind_read(&request).expect("bind");
        let mut buf = BatchBuffers::default();
        let mut saw_nan_pad = false;
        let mut saw_inf_subnormal = false;
        let mut saw_zero = false;
        let mut saw_four = false;
        while let Some(ev) = trav.next(&mut buf).expect("next") {
            if let ReadEvent::Batch(b) = ev {
                for &w in b.group.weights.expect("weights").iter() {
                    if w.is_nan() {
                        saw_nan_pad = true;
                    } else if w.is_infinite() && w.is_sign_positive() {
                        assert_eq!(
                            w.to_bits(),
                            inverse_sigma_squared(f32::MIN_POSITIVE / 2.0).to_bits()
                        );
                        saw_inf_subnormal = true;
                    } else if w == 0.0 {
                        saw_zero = true;
                    } else if (w - 4.0).abs() < 1e-6 {
                        saw_four = true;
                    }
                }
            }
        }
        assert!(saw_nan_pad, "padding must stay NaN");
        assert!(
            saw_inf_subnormal,
            "subnormal sigma must yield +inf matching inverse_sigma_squared"
        );
        assert!(saw_zero, "NaN/-0/0/neg/+inf sigma must yield 0.0");
        assert!(saw_four, "sigma=0.5 must yield 4.0");
    }

    #[cfg(unix)]
    #[test]
    fn corrupt_column_correlation_count_returns_invalid_store_instead_of_corrupting() {
        let root = tempfile::tempdir().expect("tempdir");
        let path = unpack_trial_ms(root.path());
        {
            let mut main = Table::open(TableOptions::new(&path)).expect("open MAIN");
            // Corrupt WEIGHT to length 2 while POLARIZATION has 4 correlations, and remove row 0
            // so `spread` would silently resize/shift if shape checks were missing.
            for row in 0..main.row_count() {
                main.cell_accessor_mut(row, "WEIGHT")
                    .and_then(|mut c| {
                        c.set(Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(IxDyn(&[2]), vec![1.0, 2.0]).unwrap(),
                        )))
                    })
                    .expect("set corrupt WEIGHT");
            }
            main.remove_rows(&[0]).expect("remove row 0");
            main.save(TableOptions::new(&path)).expect("save");
        }
        let obs = Msv2Observation::open(&path).expect("open");
        let entry = &obs.catalogue().partitions[0];
        for deliver in [Deliver::All, Deliver::These(vec![entry.correlations[0]])] {
            let request = AccessRequest {
                partitions: vec![PartitionId(0)],
                data_group: "base".to_string(),
                roles: Roles {
                    values: false,
                    flags: false,
                    weights: true,
                    uvw: false,
                    time_centroid: false,
                    interval: false,
                    exposure: false,
                    scan: false,
                },
                weights: WeightRequest::Stored,
                channels: 0..1,
                times: TimeSelection::All,
                fields: FieldSelection::All,
                correlations: CorrelationRequest {
                    deliver,
                    flags_from: FlagsFrom::Delivered,
                },
                grouping: Grouping::None,
                batch_bytes: usize::MAX,
            };
            let mut trav = obs.bind_read(&request).expect("bind");
            let mut buf = BatchBuffers::default();
            let err = trav
                .next(&mut buf)
                .expect_err("must reject mismatched WEIGHT");
            assert!(
                matches!(err, ObservationError::InvalidStore { .. }),
                "expected InvalidStore, got {err:?}"
            );
        }
    }
}
