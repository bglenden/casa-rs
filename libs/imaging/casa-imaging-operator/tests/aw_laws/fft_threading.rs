// SPDX-License-Identifier: LGPL-3.0-or-later
//! #708: intra-cell FFT threading (`fft_threads > 1`) produces cells with the
//! same crop sizes and supports as single-threaded FFT generation, agreeing
//! within floating-point rounding (`<= 1e-6` NRMS) on both imaging and weight
//! images, across full generation and missing-cell fills.

use super::*;

fn nrms_complex(lhs: &[Complex32], rhs: &[Complex32]) -> f64 {
    assert_eq!(lhs.len(), rhs.len());
    nrms_iter(lhs.iter().copied(), rhs.iter().copied())
}

fn nrms_iter(lhs: impl Iterator<Item = Complex32>, rhs: impl Iterator<Item = Complex32>) -> f64 {
    let (mut diff, mut norm) = (0.0_f64, 0.0_f64);
    for (a, b) in lhs.zip(rhs) {
        let dr = f64::from(a.re) - f64::from(b.re);
        let di = f64::from(a.im) - f64::from(b.im);
        diff += dr * dr + di * di;
        norm += f64::from(b.re) * f64::from(b.re) + f64::from(b.im) * f64::from(b.im);
    }
    assert!(norm > 0.0, "reference cell must be nonzero");
    (diff / norm).sqrt()
}

fn cell_images(root: &std::path::Path) -> Vec<String> {
    let mut names = std::fs::read_dir(root)
        .expect("list cache")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| {
            (name.starts_with("CFS_") || name.starts_with("WTCFS_")) && name.ends_with(".im")
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

fn assert_caches_match_within_rounding(
    reference: &std::path::Path,
    candidate: &std::path::Path,
    input: &NativeAwRequestInput,
    label: &str,
) {
    assert!(
        AwCatalog::native_cache_state(candidate, input)
            .expect("candidate state")
            .reusable(),
        "{label}: candidate cache must be reusable"
    );
    let expected_cells = cell_images(reference);
    let candidate_cells = cell_images(candidate);
    assert_eq!(
        candidate_cells, expected_cells,
        "{label}: cell file inventory"
    );
    for name in &expected_cells {
        let ref_img = casa_images::PagedImage::<Complex32>::open(reference.join(name))
            .expect("open reference cell");
        let cand_img = casa_images::PagedImage::<Complex32>::open(candidate.join(name))
            .expect("open candidate cell");
        assert_eq!(
            cand_img.shape(),
            ref_img.shape(),
            "{label} {name}: crop shape"
        );
        let ref_misc = ref_img.misc_info();
        let cand_misc = cand_img.misc_info();
        for field in ["Xsupport", "Ysupport", "Sampling", "MuellerElement"] {
            assert_eq!(
                cand_misc.get(field),
                ref_misc.get(field),
                "{label} {name}: miscinfo {field}"
            );
        }
        let ref_pixels = ref_img.get().expect("reference pixels");
        let cand_pixels = cand_img.get().expect("candidate pixels");
        assert_eq!(cand_pixels.shape(), ref_pixels.shape());
        let err = nrms_iter(cand_pixels.iter().copied(), ref_pixels.iter().copied());
        assert!(err <= 1e-6, "{label} {name}: NRMS {err} exceeds 1e-6");
    }
}

/// #708: generating cells with `fft_threads > 1` (single-worker multi-FFT and
/// mixed worker × FFT-thread splits, as well as partial fills) matches
/// single-threaded generation with identical crop/support sizes and
/// `<= 1e-6` NRMS on every imaging and weight cell.
#[test]
fn threaded_fft_generation_matches_single_threaded_cells() {
    for working_size in [IMAGE, 256] {
        let mut input = request(true);
        let working = CELL_RAD * OVERSAMPLING as f64 * IMAGE as f64 / working_size as f64;
        input.grid.size = working_size;
        input.grid.sky_increment_rad = [-working, working];

        let serial = tempfile::tempdir().expect("serial cache");
        AwCatalog::generate_native_with_fft_threads(serial.path(), &input, false, 1, 1)
            .expect("serial generate");

        for (workers, fft_threads) in [(1, 2), (1, 4), (2, 2)] {
            let threaded = tempfile::tempdir().expect("threaded cache");
            AwCatalog::generate_native_with_fft_threads(
                threaded.path(),
                &input,
                false,
                workers,
                fft_threads,
            )
            .expect("threaded generate");
            assert_caches_match_within_rounding(
                serial.path(),
                threaded.path(),
                &input,
                &format!("size={working_size} workers={workers} fft_threads={fft_threads}"),
            );
        }

        // Partial fill with `workers = 1, fft_threads = 4` matches serial too.
        let filled = tempfile::tempdir().expect("filled cache");
        AwCatalog::generate_native_with_fft_threads(filled.path(), &input, false, 1, 1)
            .expect("seed cache");
        for prefix in ["CFS_", "WTCFS_"] {
            std::fs::remove_dir_all(filled.path().join(format!("{prefix}0_0_CF_0_1_0.im")))
                .expect("remove one cell");
        }
        AwCatalog::generate_native_with_fft_threads(filled.path(), &input, true, 1, 4)
            .expect("threaded fill");
        assert_caches_match_within_rounding(
            serial.path(),
            filled.path(),
            &input,
            &format!("size={working_size} fill workers=1 fft_threads=4"),
        );

        // Open both catalogs through the production loader and confirm dense
        // taps and supports agree on every group.
        let serial_cat = open(serial.path());
        let filled_cat = open(filled.path());
        assert_eq!(filled_cat.groups(), serial_cat.groups());
        for (group, ((cand_img, cand_wt), (ref_img, ref_wt))) in all_taps(&filled_cat)
            .iter()
            .zip(all_taps(&serial_cat).iter())
            .enumerate()
        {
            let key = CfKey::new(group as u16, group as u16);
            assert_eq!(
                filled_cat.gridding_half_support(key),
                serial_cat.gridding_half_support(key),
                "size={working_size} group={group} gridding support"
            );
            assert!(
                nrms_complex(cand_img, ref_img) <= 1e-6,
                "size={working_size} group={group} loaded imaging taps"
            );
            assert!(
                nrms_complex(cand_wt, ref_wt) <= 1e-6,
                "size={working_size} group={group} loaded weight taps"
            );
        }
    }
}
