// SPDX-License-Identifier: LGPL-3.0-or-later
//! Counting-allocator law and timing benchmark for reading component lists
//! across single-manager `StandardStMan`, multi-manager `StandardStMan` +
//! `TiledCellStMan` (`Optional_Parameters`), and large variable tabular spectra.

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use casa_components::{
    ComponentList, ComponentShape, Ellipse, EllipseErrors, Flux, ShapeKind, SkyComponent,
    SpectralIndex, SpectralKind, SpectralModel, TabularSpectrum,
};
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};

#[global_allocator]
static HEAP: CountingAlloc = CountingAlloc;

struct CountingAlloc;

static LIVE: AtomicU64 = AtomicU64::new(0);
static PEAK: AtomicU64 = AtomicU64::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let live =
                LIVE.fetch_add(layout.size() as u64, Ordering::Relaxed) + layout.size() as u64;
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            let live =
                LIVE.fetch_add(layout.size() as u64, Ordering::Relaxed) + layout.size() as u64;
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size() as u64, Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(ptr, layout, new_size) };
        if !moved.is_null() {
            let new_u64 = new_size as u64;
            if moved != ptr {
                PEAK.fetch_max(LIVE.load(Ordering::Relaxed) + new_u64, Ordering::Relaxed);
            }
            let old_u64 = layout.size() as u64;
            if new_u64 >= old_u64 {
                let delta = new_u64 - old_u64;
                let live = LIVE.fetch_add(delta, Ordering::Relaxed) + delta;
                PEAK.fetch_max(live, Ordering::Relaxed);
            } else {
                LIVE.fetch_sub(old_u64 - new_u64, Ordering::Relaxed);
            }
        }
        moved
    }
}

const LAW_VAR: &str = "CASA_RS_COMPONENTS_READ_MEMORY_LAW";
const SETTLE: &str = "a_counting_law_process_settles";
static SETTLED: AtomicBool = AtomicBool::new(false);

#[test]
#[ignore = "alone runs it before a law, in the law's process"]
fn a_counting_law_process_settles() {
    std::thread::sleep(Duration::from_millis(10));
    SETTLED.store(true, Ordering::Relaxed);
}

fn alone(name: &str) -> bool {
    assert_eq!(std::thread::current().name(), Some(name));
    if std::env::var_os(LAW_VAR).is_some_and(|law| law == name) {
        assert!(SETTLED.load(Ordering::Relaxed));
        return true;
    }
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            SETTLE,
            name,
            "--exact",
            "--include-ignored",
            "--test-threads=1",
            "--nocapture",
        ])
        .env(LAW_VAR, name)
        .output()
        .expect("law process runs");
    eprint!("{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8_lossy(&output.stdout);
    print!("{stdout}");
    assert!(
        output.status.success(),
        "{name} alone: {}\n{stdout}",
        output.status
    );
    false
}

fn dir_bytes(path: &Path) -> u64 {
    std::fs::read_dir(path)
        .expect("read dir")
        .filter_map(|entry| entry.ok()?.metadata().ok())
        .filter(std::fs::Metadata::is_file)
        .map(|metadata| metadata.len())
        .sum()
}

fn build_mixed_list(count: usize, include_limb_darkened: bool) -> ComponentList {
    let mut list = ComponentList::new();
    let axes = Ellipse::new(6.0e-6, 3.0e-6, 0.5).expect("axes");
    for index in 0..count {
        let ra = 1.0 + (index % 32) as f64 * 1.0e-5;
        let dec = -0.52 + (index / 32) as f64 * 1.0e-5;
        let direction = MDirection::from_angles(ra, dec, DirectionRef::J2000);
        let mut limb_exponent = None;
        let shape = if include_limb_darkened && index % 3 == 2 {
            limb_exponent = Some(0.4 + (index % 5) as f64 * 0.1);
            ComponentShape::new(
                direction,
                ShapeKind::LimbDarkenedDisk {
                    axes,
                    errors: EllipseErrors::default(),
                },
            )
            .expect("limb disk")
        } else if index % 2 == 0 {
            ComponentShape::point(direction)
        } else {
            ComponentShape::new(
                direction,
                ShapeKind::Gaussian {
                    axes,
                    errors: EllipseErrors::default(),
                },
            )
            .expect("gaussian")
        };
        let spectrum = SpectralModel::new(
            MFrequency::new(1.4e9, FrequencyRef::LSRK),
            SpectralKind::SpectralIndex(SpectralIndex::new(-0.7)),
        );
        let mut component =
            SkyComponent::new(Flux::stokes_jy(0.01, 0.0, 0.0, 0.0), shape, spectrum);
        if let Some(exp) = limb_exponent {
            component.set_optional_parameters(vec![exp]);
        }
        list.push(component);
    }
    list
}

fn warm_up_reader() {
    let root = tempfile::tempdir().expect("warmup tempdir");
    let path = root.path().join("warm.cl");
    let list = build_mixed_list(1, false);
    list.write_table(&path).expect("write warmup");
    let _ = ComponentList::read_table_bytes(&path).expect("warmup charge");
    let _ = ComponentList::read_table(&path).expect("warmup read");
}

fn measure_read(label: &str, path: &Path, expected: &ComponentList) -> (u64, u64) {
    let on_disk = dir_bytes(path);
    let charged = ComponentList::read_table_bytes(path).expect("read_table_bytes");
    let baseline = LIVE.load(Ordering::Relaxed);
    PEAK.store(baseline, Ordering::Relaxed);
    let started = Instant::now();
    let read_list = ComponentList::read_table(path).expect("read_table");
    let elapsed_ms = started.elapsed().as_secs_f64() * 1e3;
    let peak = PEAK.load(Ordering::Relaxed).saturating_sub(baseline);
    let formed = read_list.bytes();
    println!(
        "{label}: rows={} on_disk={}B charged={}B peak={}B formed={}B elapsed={elapsed_ms:.2}ms",
        expected.len(),
        on_disk,
        charged,
        peak,
        formed
    );
    assert_eq!(read_list.len(), expected.len(), "{label}: row count");
    for (row, (got, want)) in read_list.iter().zip(expected.iter()).enumerate() {
        assert_eq!(got.flux(), want.flux(), "{label} row {row}: flux");
        assert_eq!(
            got.shape().kind(),
            want.shape().kind(),
            "{label} row {row}: shape kind"
        );
        assert_eq!(
            got.shape().direction_error(),
            want.shape().direction_error(),
            "{label} row {row}: direction_error"
        );
        for (a, b) in got
            .shape()
            .reference_direction()
            .cosines()
            .into_iter()
            .zip(want.shape().reference_direction().cosines())
        {
            assert!(
                (a - b).abs() < 1.0e-15,
                "{label} row {row}: direction {a} != {b}"
            );
        }
        assert_eq!(
            got.spectrum(),
            want.spectrum(),
            "{label} row {row}: spectrum"
        );
        assert_eq!(got.label(), want.label(), "{label} row {row}: label");
        assert_eq!(
            got.optional_parameters(),
            want.optional_parameters(),
            "{label} row {row}: optional_parameters"
        );
    }
    assert!(peak <= charged, "{label}: peak {peak} > charged {charged}");
    assert!(
        formed <= charged,
        "{label}: formed {formed} > charged {charged}"
    );
    (peak, charged)
}

#[test]
fn standard_stman_component_list_read_memory_law() {
    if !alone("standard_stman_component_list_read_memory_law") {
        return;
    }
    warm_up_reader();
    let root = tempfile::tempdir().expect("tempdir");
    let mut peak_8192 = 0;
    let mut charged_8192 = 0;
    for count in [128, 256, 1_024, 8_192] {
        let path = root.path().join(format!("ssm_{count}.cl"));
        let expected = build_mixed_list(count, false);
        expected.write_table(&path).expect("write ssm list");
        let (peak, charged) = measure_read(&format!("ssm_{count}"), &path, &expected);
        if count == 8_192 {
            peak_8192 = peak;
            charged_8192 = charged;
        }
    }
    assert!(peak_8192 < 12 * 1024 * 1024, "8192 SSM peak {peak_8192}");
    assert!(
        charged_8192 < 32 * 1024 * 1024,
        "8192 SSM charge {charged_8192}"
    );
}

#[test]
fn tiled_cell_optional_parameters_read_memory_law() {
    if !alone("tiled_cell_optional_parameters_read_memory_law") {
        return;
    }
    warm_up_reader();
    let root = tempfile::tempdir().expect("tempdir");
    let path = root.path().join("tiled_8192.cl");
    let expected = build_mixed_list(8_192, true);
    expected.write_table(&path).expect("write tiled list");
    let (fresh_peak, fresh_charged) = measure_read("tiled_8192_fresh", &path, &expected);
    assert!(
        fresh_peak < 16 * 1024 * 1024,
        "fresh tiled peak {fresh_peak}"
    );
    assert!(
        fresh_charged < 36 * 1024 * 1024,
        "fresh tiled charge {fresh_charged}"
    );
    std::thread::sleep(Duration::from_millis(1_050));
    let (aged_peak, aged_charged) = measure_read("tiled_8192_aged", &path, &expected);
    assert!(aged_peak < 16 * 1024 * 1024, "aged tiled peak {aged_peak}");
    assert!(
        aged_charged < 36 * 1024 * 1024,
        "aged tiled charge {aged_charged}"
    );
}

#[test]
fn tabular_spectrum_component_list_read_memory_law() {
    if !alone("tabular_spectrum_component_list_read_memory_law") {
        return;
    }
    warm_up_reader();
    let root = tempfile::tempdir().expect("tempdir");
    let path = root.path().join("tabular_512.cl");
    let freqs: Vec<f64> = (0..512).map(|k| 1.0e9 + k as f64 * 1.0e6).collect();
    let flux = vec![[1.0, 0.1, -0.05, 0.02]; 512];
    let mut expected = ComponentList::new();
    for index in 0..512 {
        let direction =
            MDirection::from_angles(1.0 + index as f64 * 1e-4, -0.5, DirectionRef::J2000);
        let spectrum = SpectralModel::new(
            MFrequency::new(1.4e9, FrequencyRef::LSRK),
            SpectralKind::Tabular(
                TabularSpectrum::new(FrequencyRef::LSRK, freqs.clone(), flux.clone())
                    .expect("tabular"),
            ),
        );
        expected.push(SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            ComponentShape::point(direction),
            spectrum,
        ));
    }
    expected.write_table(&path).expect("write tabular list");
    let (peak, charged) = measure_read("tabular_512x512", &path, &expected);
    assert!(peak <= charged, "tabular peak {peak} > charged {charged}");
}
