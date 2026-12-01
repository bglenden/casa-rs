// SPDX-License-Identifier: LGPL-3.0-or-later

//! The CASA image writer refuses to replace an image while C++ casacore
//! holds it or any subtable open in another process (#703).
//!
//! casacore opens some storage, such as a pixel mask (`mask0`), lazily by path
//! on its first read. Exchanging directories while a reader holds the image
//! would mix old pixels with a new mask or fail when the new image has no
//! mask. Preflight replacement locks therefore refuse a run with
//! [`ProductsError::ImageInUse`] (or [`std::io::ErrorKind::ResourceBusy`])
//! while a reader holds the old image open, so a relocked reader always reads
//! the coherent old image and mask; once the reader closes, replacement
//! succeeds and a fresh reader sees the new image whole.
//! The held reader runs in a child process of this test binary, as `fcntl`
//! locks belong to a process.

#![cfg(feature = "cpp-interop-tests")]

#[path = "../../../libs/imaging/casa-imaging-products/tests/common/mod.rs"]
mod common;

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use casa_coordinates::CoordinateSystem;
use casa_images::PagedImage;
use casa_imaging_model::{ModelCell, ModelDeltaTerm, ModelValue, ProductKind, RestoringBeamPolicy};
use casa_imaging_products::{
    CasaImageWriter, ContinuumProductControls, ContinuumProductInputs, PlannedContinuumGeneration,
    ProductsError, produce_continuum_members, publish_staged_image,
};
use casa_test_support::{HeldCppImageReader, ImageOracle, casacore_oracle_available};
use common::continuum::{SHAPE, continuum_problem_with_policy};
use common::full_window;
use common::synthetic_pass::{Scene, two_cycle_round};
use ndarray::{ArrayD, IxDyn};

/// The held reader child's image, passed from the parent test.
const HELD_IMAGE: &str = "CASA_RS_HELD_IMAGE";

/// Stage and attempt to publish `.psf`, `.residual` and `.sumwt` under `base`.
fn try_publish_run(base: &Path, cleaned: f64) -> Result<(), ProductsError> {
    try_publish_run_counting(base, cleaned, &mut |_| ())
}

fn try_publish_run_counting(
    base: &Path,
    cleaned: f64,
    on_publish: &mut impl FnMut(&Path),
) -> Result<(), ProductsError> {
    let products = [
        ProductKind::Psf,
        ProductKind::Residual,
        ProductKind::SumWeights,
    ];
    let problem = continuum_problem_with_policy(130, &products, RestoringBeamPolicy::None);
    let centre = [SHAPE[0] / 2, SHAPE[1] / 2];
    let scene = Scene::new(&problem);
    let planes = scene.planes();
    let scene = scene.with_point(0, centre, &vec![1.0; planes]);
    let join = two_cycle_round(
        &problem,
        &scene,
        vec![ModelDeltaTerm::new(
            ModelCell::new(0, 0, 0, centre),
            ModelValue::new(cleaned).expect("finite model value"),
        )],
    );
    let inputs = ContinuumProductInputs::from_major_cycle(&problem, &join);
    let planned = PlannedContinuumGeneration::new(&inputs, &ContinuumProductControls::default())
        .expect("planned products");
    let writer = CasaImageWriter::new(base.to_path_buf(), CoordinateSystem::new());
    produce_continuum_members(&planned, &inputs, full_window(&planned), &(), &writer)
        .expect("generated products");
    writer.publish(on_publish)
}

fn measure_residual_sum(base: &Path) -> f64 {
    let residual = casa_images::PagedImage::<f32>::open(residual_path(base)).expect("residual");
    let shape = residual.shape().to_vec();
    residual
        .get_slice(&vec![0; shape.len()], &shape)
        .expect("residual pixels")
        .iter()
        .map(|value| f64::from(*value))
        .sum()
}

/// Publish one run's `.psf`, `.residual` and `.sumwt` under `base`, and return
/// the residual's pixel sum as casa-rs computed it.
fn publish_run(base: &Path, cleaned: f64) -> f64 {
    try_publish_run(base, cleaned).expect("published products");
    measure_residual_sum(base)
}

fn product_path(base: &Path, suffix: &str) -> PathBuf {
    let mut path = base.as_os_str().to_owned();
    path.push(suffix);
    PathBuf::from(path)
}

fn residual_path(base: &Path) -> PathBuf {
    product_path(base, ".residual")
}

/// A child process of this test binary holding an image open in C++
/// casacore and reading it on request.
struct HeldReaderProcess {
    child: Child,
    commands: ChildStdin,
    replies: BufReader<ChildStdout>,
}

impl HeldReaderProcess {
    fn open(image: &Path) -> Self {
        let mut child = Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--ignored",
                "--exact",
                "held_image_reader_child",
                "--nocapture",
            ])
            .env(HELD_IMAGE, image)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("held reader child");
        let commands = child.stdin.take().expect("child stdin");
        let mut replies = BufReader::new(child.stdout.take().expect("child stdout"));
        let ready = Self::reply_from(&mut replies);
        assert_eq!(ready, "ready", "the held reader opened the image");
        Self {
            child,
            commands,
            replies,
        }
    }

    fn reply_from(replies: &mut BufReader<ChildStdout>) -> String {
        let mut line = String::new();
        loop {
            line.clear();
            assert!(
                replies.read_line(&mut line).expect("child reply") > 0,
                "the held reader exited"
            );
            let reply = line.trim();
            // libtest prints its own lines around the test's output.
            if reply == "ready"
                || reply.starts_with("read ")
                || reply.starts_with("pixels ")
                || reply.starts_with("error ")
            {
                return reply.to_string();
            }
        }
    }

    /// Read ONLY pixels without touching the default mask (keeping `mask0`
    /// lazily unopened).
    fn read_pixels(&mut self) -> (f64, u64) {
        writeln!(self.commands, "read_pixels").expect("command the held reader");
        self.commands.flush().expect("flush the command");
        let reply = Self::reply_from(&mut self.replies);
        let fields = reply
            .strip_prefix("pixels ")
            .unwrap_or_else(|| panic!("held reader pixels failed: {reply}"))
            .split(' ')
            .collect::<Vec<_>>();
        (
            fields[0].parse().expect("sum"),
            fields[1].parse().expect("values"),
        )
    }

    /// The held image's pixel sum, pixel count and valid count.
    fn read(&mut self) -> (f64, u64, u64) {
        writeln!(self.commands, "read").expect("command the held reader");
        self.commands.flush().expect("flush the command");
        let reply = Self::reply_from(&mut self.replies);
        let fields = reply
            .strip_prefix("read ")
            .unwrap_or_else(|| panic!("held reader failed: {reply}"))
            .split(' ')
            .collect::<Vec<_>>();
        (
            fields[0].parse().expect("sum"),
            fields[1].parse().expect("values"),
            fields[2].parse().expect("valid"),
        )
    }
}

impl Drop for HeldReaderProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The held reader child: opens `CASA_RS_HELD_IMAGE`, prints `ready`, and
/// answers `read` (`read <sum> <values> <valid>`) or `read_pixels`
/// (`pixels <sum> <values>`).
#[test]
#[ignore = "a child process of the held-reader interop tests"]
fn held_image_reader_child() {
    let image = std::env::var_os(HELD_IMAGE).expect("the parent names the image");
    let mut reader = HeldCppImageReader::open(Path::new(&image)).expect("open the held image");
    println!("ready");
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("command");
        match line.trim() {
            "read" => match reader.read() {
                Ok(read) => println!("read {} {} {}", read.sum, read.values, read.valid),
                Err(error) => println!("error {error}"),
            },
            "read_pixels" => match reader.read_pixels_only() {
                Ok((sum, values)) => println!("pixels {sum} {values}"),
                Err(error) => println!("error {error}"),
            },
            other => panic!("unknown command: {other}"),
        }
        std::io::stdout().flush().expect("flush the reply");
    }
}

fn assert_no_staging(directory: &Path) {
    let staging = std::fs::read_dir(directory)
        .expect("output directory")
        .filter_map(|entry| {
            let name = entry.expect("entry").file_name();
            name.to_string_lossy()
                .contains("casa-rs-stage")
                .then_some(name)
        })
        .collect::<Vec<_>>();
    assert!(
        staging.is_empty(),
        "publishing leaves no staging: {staging:?}"
    );
}

#[test]
fn a_held_reader_keeps_the_old_image_whole_across_a_replacement() {
    assert!(
        casacore_oracle_available(),
        "imaging replacement interop requires the C++ casacore SDK (pkg-config casacore)"
    );
    let directory = tempfile::tempdir().expect("output directory");
    let base = directory.path().join("image");
    let psf = product_path(&base, ".psf");
    let residual = residual_path(&base);
    let cells = (SHAPE[0] * SHAPE[1]) as u64;

    let file_identity = |path: &Path| -> (u64, u64) {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(path).expect("metadata");
        (meta.dev(), meta.ino())
    };

    let old = publish_run(&base, 0.25);
    let psf_dir_before = file_identity(&psf);
    let psf_table_before = file_identity(&psf.join("table.dat"));
    let mut held = HeldReaderProcess::open(&residual);
    let (sum, values, valid) = held.read();
    assert_eq!((values, valid), (cells, cells));
    assert!(
        (sum - old).abs() <= 1.0e-5 * old.abs().max(1.0),
        "{sum} != {old}"
    );

    // While a reader holds `.residual`, publishing run 2 is refused upfront and
    // earlier members (`.psf`) remain unswapped.
    let mut published_count = 0usize;
    let refused = try_publish_run_counting(&base, 0.75, &mut |_| published_count += 1)
        .expect_err("held reader must block replacement");
    assert_eq!(published_count, 0, "no member must be published on refusal");
    assert!(
        matches!(
            refused,
            ProductsError::ImageInUse { ref path, ref table, .. }
                if path == &residual && table == &residual
        ),
        "expected typed ImageInUse refusal for residual, got: {refused}"
    );
    assert_no_staging(directory.path());
    assert_eq!(
        (file_identity(&psf), file_identity(&psf.join("table.dat"))),
        (psf_dir_before, psf_table_before),
        "preflight lock prevents replacing earlier members when a later member is held"
    );

    let (sum, values, valid) = held.read();
    assert_eq!(
        (values, valid),
        (cells, cells),
        "the held image stays whole"
    );
    assert!(
        (sum - old).abs() <= 1.0e-5 * old.abs().max(1.0),
        "the held reader keeps the old residual: {sum} != {old}"
    );

    // After closing the held reader, the re-run replaces all members atomically.
    drop(held);
    let new = publish_run(&base, 0.75);
    assert!(
        (new - old).abs() > 1.0e-3 * old.abs().max(1.0),
        "the two runs' residuals differ"
    );

    let fresh = ImageOracle::read_image_data(&residual, cells as usize)
        .expect("C++ casacore opens the replaced image")
        .iter()
        .map(|value| f64::from(*value))
        .sum::<f64>();
    assert!(
        (fresh - new).abs() <= 1.0e-5 * new.abs().max(1.0),
        "a fresh reader reads the new residual: {fresh} != {new}"
    );
    assert_no_staging(directory.path());
}

fn write_test_product_image(path: &Path, value: f32, valid_rows: Option<usize>) {
    let shape = vec![8, 8, 1, 1];
    let mut image =
        PagedImage::<f32>::create(shape.clone(), CoordinateSystem::new(), path).expect("create");
    image
        .put_slice(&ArrayD::from_elem(IxDyn(&shape), value), &[0, 0, 0, 0])
        .expect("put_slice");
    if let Some(kept_rows) = valid_rows {
        let mask = ArrayD::from_shape_fn(IxDyn(&shape), |idx| idx[0] < kept_rows);
        image
            .put_mask_slice("mask0", &mask, &[0, 0, 0, 0])
            .expect("put mask0");
        image.set_default_mask("mask0").expect("set default mask");
    }
    image.save().expect("save");
}

fn verify_lazy_mask_replacement(new_valid_rows: Option<usize>) {
    assert!(
        casacore_oracle_available(),
        "imaging replacement interop requires the C++ casacore SDK (pkg-config casacore)"
    );
    let directory = tempfile::tempdir().expect("output directory");
    let target = directory.path().join("product.pb");
    let cells = 64u64;
    let old_valid_rows = 2usize;
    let old_valid = (old_valid_rows * 8) as u64;
    let old_val = 2.0f32;
    let new_val = 5.0f32;

    write_test_product_image(&target, old_val, Some(old_valid_rows));
    let mut held = HeldReaderProcess::open(&target);
    // Read pixels ONLY so C++ casacore leaves `mask0` lazily unopened.
    let (sum_px, values_px) = held.read_pixels();
    assert_eq!(values_px, cells);
    assert!((sum_px - f64::from(old_val) * cells as f64).abs() < 1.0e-6);

    // Stage the generation-2 replacement inside the parent and attempt to swap.
    let stage_dir = tempfile::tempdir_in(directory.path()).expect("stage tempdir");
    let staged = stage_dir.path().join("product.pb");
    write_test_product_image(&staged, new_val, new_valid_rows);
    let refused = publish_staged_image(&staged, &target)
        .expect_err("held reader with unopened mask must block replacement");
    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::ResourceBusy,
        "{refused}"
    );

    // Relock and read both pixels and `mask0` for the first time: the reader
    // must keep the old pixels AND old mask (never the new mask or missing-file error).
    let (sum, values, valid) = held.read();
    assert_eq!((values, valid), (cells, old_valid));
    assert!((sum - f64::from(old_val) * cells as f64).abs() < 1.0e-6);

    // Once the held reader closes, publishing succeeds and fresh readers see gen 2.
    drop(held);
    publish_staged_image(&staged, &target).expect("replacement succeeds after reader closes");
    drop(stage_dir);

    let mut fresh = HeldCppImageReader::open(&target).expect("fresh C++ open");
    let expected_valid = new_valid_rows.map_or(cells, |rows| (rows * 8) as u64);
    let read = fresh.read().expect("fresh C++ read");
    assert_eq!((read.values, read.valid), (cells, expected_valid));
    assert!((read.sum - f64::from(new_val) * cells as f64).abs() < 1.0e-6);
}

#[test]
fn a_held_reader_with_unopened_mask_stays_coherent_across_masked_replacement() {
    verify_lazy_mask_replacement(Some(6));
}

#[test]
fn a_held_reader_with_unopened_mask_stays_coherent_across_unmasked_replacement() {
    verify_lazy_mask_replacement(None);
}
