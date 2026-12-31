// SPDX-License-Identifier: LGPL-3.0-or-later

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use casa_lattices::LatticeError;

fn make_coords() -> CoordinateSystem {
    CoordinateSystem::new()
}

type PixelReader = Box<dyn Fn(&[usize], &[usize]) -> Result<ArrayD<f32>, ImageError>>;
type MaskReader = Box<dyn Fn(&[usize], &[usize]) -> Result<Option<ArrayD<bool>>, ImageError>>;

struct ScriptedSource {
    shape: Vec<usize>,
    cursor: Vec<usize>,
    read_pixels: PixelReader,
    read_mask: MaskReader,
}

impl Lattice<f32> for ScriptedSource {
    fn shape(&self) -> &[usize] {
        &self.shape
    }

    fn nice_cursor_shape(&self) -> Vec<usize> {
        self.cursor.clone()
    }

    fn get_at(&self, _position: &[usize]) -> Result<f32, LatticeError> {
        Err(LatticeError::InvalidTraversal("unused".into()))
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        _stride: &[usize],
    ) -> Result<ArrayD<f32>, LatticeError> {
        (self.read_pixels)(start, shape).map_err(|error| LatticeError::Table(error.to_string()))
    }
}

impl ImageInterface<f32> for ScriptedSource {
    fn as_any(&self) -> Option<&dyn Any> {
        None
    }

    fn coordinates(&self) -> &CoordinateSystem {
        static COORDS: std::sync::OnceLock<CoordinateSystem> = std::sync::OnceLock::new();
        COORDS.get_or_init(CoordinateSystem::new)
    }

    fn units(&self) -> &str {
        ""
    }

    fn misc_info(&self) -> RecordValue {
        RecordValue::default()
    }

    fn image_info(&self) -> Result<ImageInfo, ImageError> {
        Ok(ImageInfo::default())
    }

    fn name(&self) -> Option<&Path> {
        None
    }

    fn get_mask_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        _stride: &[usize],
    ) -> Result<Option<ArrayD<bool>>, ImageError> {
        (self.read_mask)(start, shape)
    }
}

fn create_tiled_shape_image(path: &Path, shape: &[usize], initial: &ArrayD<f32>) {
    let mut table = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::array_fixed(
            MAP_COLUMN,
            PrimitiveType::Float32,
            shape.to_vec(),
        )])
        .unwrap(),
    );
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            MAP_COLUMN,
            Value::Array(ArrayValue::Float32(initial.clone())),
        )]))
        .unwrap();
    table
        .save(
            TableOptions::new(path)
                .with_data_manager(DataManagerKind::TiledShapeStMan)
                .with_tile_shape(vec![2, 2, 1]),
        )
        .unwrap();
}

#[test]
fn paged_image_put_slice_view_rejects_rank_and_overflow_on_both_layouts() {
    let dir = tempfile::tempdir().unwrap();
    let shape = vec![4, 4];
    let sentinel = ArrayD::from_shape_fn(IxDyn(&shape), |p| (10 + p[0] + 4 * p[1]) as f32);
    for is_tiled_cell in [true, false] {
        let name = if is_tiled_cell {
            "tiled_cell.image"
        } else {
            "tiled_shape.image"
        };
        let path = dir.path().join(name);
        if is_tiled_cell {
            let mut created = PagedImage::<f32>::create_with_tile_shape(
                shape.clone(),
                vec![2, 2],
                make_coords(),
                &path,
            )
            .unwrap();
            created.put_slice(&sentinel, &[0, 0]).unwrap();
            created.save().unwrap();
        } else {
            create_tiled_shape_image(&path, &shape, &sentinel);
        }

        let mut image = PagedImage::<f32>::open(&path).unwrap();
        assert_eq!(image.tiled_io.is_some(), is_tiled_cell);
        for bad in [
            ArrayD::from_elem(IxDyn(&[2]), 99.0f32),
            ArrayD::from_elem(IxDyn(&[1, 1, 1]), 99.0f32),
        ] {
            let err = image.put_slice_view(bad.view(), &[0, 0]).unwrap_err();
            assert!(
                matches!(err, ImageError::Lattice(_)),
                "{name}: unexpected {err:?}"
            );
            let direct = paged_image_put_slice_view(&mut image, bad.view(), &[0, 0]).unwrap_err();
            assert!(
                matches!(direct, LatticeError::NdimMismatch { .. }),
                "{name}: unexpected {direct:?}"
            );
        }
        let patch = ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![91.0, 92.0]).unwrap();
        for start in [[usize::MAX, 0], [3, 0]] {
            let err = image.put_slice_view(patch.view(), &start).unwrap_err();
            assert!(
                matches!(err, ImageError::Lattice(_)),
                "{name} start={start:?}: unexpected {err:?}"
            );
            let direct = paged_image_put_slice_view(&mut image, patch.view(), &start).unwrap_err();
            assert!(
                matches!(direct, LatticeError::ShapeMismatch { .. }),
                "{name} start={start:?}: unexpected {direct:?}"
            );
        }
        image.save().unwrap();
        drop(image);

        let mut reopened = PagedImage::<f32>::open(&path).unwrap();
        assert_eq!(reopened.get().unwrap(), sentinel, "{name}");

        reopened.put_slice_view(patch.view(), &[1, 1]).unwrap();
        reopened.save().unwrap();
        drop(reopened);

        let mut expected = sentinel.clone();
        expected[[1, 1]] = 91.0;
        expected[[2, 1]] = 92.0;
        assert_eq!(
            PagedImage::<f32>::open(&path).unwrap().get().unwrap(),
            expected
        );
    }
}

#[test]
fn with_mask_slice_writer_rejects_rank_and_overflow_preserving_prior_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mask_writer.image");
    let shape = vec![4, 4];
    let mut image =
        PagedImage::<f32>::create_with_tile_shape(shape.clone(), vec![2, 2], make_coords(), &path)
            .unwrap();
    let mut expected = ArrayD::from_elem(IxDyn(&shape), false);
    expected[[0, 0]] = true;
    image.put_mask("mask0", &expected).unwrap();
    image.set_default_mask("mask0").unwrap();
    image.save().unwrap();
    drop(image);

    let mut image = PagedImage::<f32>::open(&path).unwrap();
    let first = ArrayD::from_elem(IxDyn(&[2, 1]), true);
    let retry = ArrayD::from_elem(IxDyn(&[1, 2]), true);
    image
        .with_mask_slice_writer("mask0", |put| {
            put(&first, &[1, 0])?;
            for bad in [
                ArrayD::from_elem(IxDyn(&[2]), true),
                ArrayD::from_elem(IxDyn(&[1, 1, 1]), true),
            ] {
                assert!(matches!(
                    put(&bad, &[0, 0]),
                    Err(ImageError::ShapeMismatch { .. })
                ));
            }
            for start in [[usize::MAX, 0], [3, 0]] {
                assert!(matches!(
                    put(&first, &start),
                    Err(ImageError::ShapeMismatch { .. })
                ));
            }
            assert!(matches!(
                put(&first, &[0]),
                Err(ImageError::ShapeMismatch { .. })
            ));
            put(&retry, &[2, 2])
        })
        .unwrap();
    image.save().unwrap();
    drop(image);

    expected[[1, 0]] = true;
    expected[[2, 0]] = true;
    expected[[2, 2]] = true;
    expected[[2, 3]] = true;
    let mut reopened = PagedImage::<f32>::open(&path).unwrap();
    assert_eq!(reopened.get_mask().unwrap(), Some(expected.clone()));

    let err = reopened
        .with_mask_slice_writer("mask0", |put| {
            put(&ArrayD::from_elem(IxDyn(&[1, 1]), true), &[0, 3])?;
            put(&ArrayD::from_elem(IxDyn(&[2]), true), &[0, 0])
        })
        .unwrap_err();
    assert!(matches!(err, ImageError::ShapeMismatch { .. }));
    reopened.save().unwrap();
    drop(reopened);

    expected[[0, 3]] = true;
    assert_eq!(
        PagedImage::<f32>::open(&path).unwrap().get_mask().unwrap(),
        Some(expected)
    );
}

#[test]
fn copy_transposed_rejects_mismatched_first_tile_before_mutation_and_retries() {
    let dir = tempfile::tempdir().unwrap();
    let shape = vec![4, 4];
    let sentinel = ArrayD::from_elem(IxDyn(&shape), -1.0f32);
    let cases = [
        ("mask_2x1_vs_1x2", vec![2, 1], Some(vec![1, 2])),
        ("mask_rank1", vec![2, 1], Some(vec![2])),
        ("mask_rank3", vec![2, 1], Some(vec![2, 1, 1])),
        ("pixel_1x2_vs_cursor", vec![1, 2], Some(vec![1, 2])),
        ("unmasked_pixel_rank1", vec![2], None),
    ];
    for is_tiled_cell in [true, false] {
        for (label, pix_shape, mask_shape) in &cases {
            let path = dir.path().join(format!("{is_tiled_cell}_{label}.image"));
            if is_tiled_cell {
                let mut out = PagedImage::<f32>::create_with_tile_shape(
                    shape.clone(),
                    vec![2, 2],
                    make_coords(),
                    &path,
                )
                .unwrap();
                out.put_slice(&sentinel, &[0, 0]).unwrap();
                out.save().unwrap();
            } else {
                create_tiled_shape_image(&path, &shape, &sentinel);
            }
            let mut out = PagedImage::<f32>::open(&path).unwrap();
            assert_eq!(out.tiled_io.is_some(), is_tiled_cell);
            let pix_shape = pix_shape.clone();
            let mask_shape = mask_shape.clone();
            let bad = ScriptedSource {
                shape: shape.clone(),
                cursor: vec![2, 1],
                read_pixels: Box::new(move |_, _| Ok(ArrayD::from_elem(IxDyn(&pix_shape), 7.0))),
                read_mask: Box::new(move |_, _| {
                    Ok(mask_shape
                        .as_ref()
                        .map(|s| ArrayD::from_elem(IxDyn(s), false)))
                }),
            };
            let err = copy_transposed_image(&bad, &mut out, &[0, 1], &[false, false]).unwrap_err();
            assert!(
                matches!(err, ImageError::ShapeMismatch { .. }),
                "{is_tiled_cell} {label}: {err:?}"
            );
            assert_eq!(out.default_mask_name(), None);
            assert!(!path.join("mask0").exists());
            out.save().unwrap();
            drop(out);

            let mut reopened = PagedImage::<f32>::open(&path).unwrap();
            assert_eq!(reopened.get().unwrap(), sentinel);
            assert_eq!(reopened.default_mask_name(), None);

            let good = ScriptedSource {
                shape: shape.clone(),
                cursor: vec![2, 1],
                read_pixels: Box::new(|start, count| {
                    Ok(ArrayD::from_shape_fn(IxDyn(count), |i| {
                        (start[0] + i[0] + 10 * (start[1] + i[1])) as f32
                    }))
                }),
                read_mask: Box::new(|start, count| {
                    Ok(Some(ArrayD::from_shape_fn(IxDyn(count), |i| {
                        (start[0] + i[0] + start[1] + i[1]) % 2 == 0
                    })))
                }),
            };
            copy_transposed_image(&good, &mut reopened, &[0, 1], &[false, false]).unwrap();
            reopened.save().unwrap();
            drop(reopened);

            let final_img = PagedImage::<f32>::open(&path).unwrap();
            assert_eq!(
                final_img.get().unwrap(),
                ArrayD::from_shape_fn(IxDyn(&shape), |p| (p[0] + 10 * p[1]) as f32)
            );
            assert_eq!(
                final_img.get_mask().unwrap(),
                Some(ArrayD::from_shape_fn(IxDyn(&shape), |p| {
                    (p[0] + p[1]) % 2 == 0
                }))
            );
        }
    }
}

#[test]
fn copy_transposed_rejects_mismatched_second_tile_with_open_mask_writer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("open_mask_writer.image");
    let shape = vec![4, 4];
    let sentinel = ArrayD::from_elem(IxDyn(&shape), -1.0f32);
    let mut out =
        PagedImage::<f32>::create_with_tile_shape(shape.clone(), vec![2, 2], make_coords(), &path)
            .unwrap();
    out.put_slice(&sentinel, &[0, 0]).unwrap();
    out.save().unwrap();

    let calls = AtomicUsize::new(0);
    let source = ScriptedSource {
        shape: shape.clone(),
        cursor: vec![2, 1],
        read_pixels: Box::new(|_, count| {
            Ok(ArrayD::from_shape_vec(IxDyn(count), vec![5.0, 6.0]).unwrap())
        }),
        read_mask: Box::new(move |_, _| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Ok(Some(
                    ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![true, false]).unwrap(),
                ))
            } else {
                // Wrong shape while destination paged_mask writer is already open.
                Ok(Some(
                    ArrayD::from_shape_vec(IxDyn(&[1, 2]), vec![false, true]).unwrap(),
                ))
            }
        }),
    };
    let err = copy_transposed_image(&source, &mut out, &[0, 1], &[false, false]).unwrap_err();
    assert!(matches!(err, ImageError::ShapeMismatch { .. }), "{err:?}");
    assert_eq!(out.default_mask_name(), None);
    out.save().unwrap();
    drop(out);

    let reopened = PagedImage::<f32>::open(&path).unwrap();
    let mut expected_pixels = sentinel;
    expected_pixels[[0, 0]] = 5.0;
    expected_pixels[[1, 0]] = 6.0;
    assert_eq!(reopened.get().unwrap(), expected_pixels);
    assert_eq!(reopened.default_mask_name(), None);
    let mask = PagedArray::<bool>::open(path.join("mask0")).unwrap();
    let mut expected_mask = ArrayD::from_elem(IxDyn(&shape), true);
    expected_mask[[1, 0]] = false;
    assert_eq!(mask.get().unwrap(), expected_mask);
}
