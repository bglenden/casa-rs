// SPDX-License-Identifier: LGPL-3.0-or-later
//! T0 laws of the minor cycle: every solver recovers a known model, and the
//! driver charges and stops as CASA does.

use std::cell::Cell;

use casa_imaging_deconvolution::{
    Candidate, Clark, CycleControls, Delta, Error, Hogbom, MinorCycleView, Multiscale, Next,
    PlaneShape, PlaneStatistics, PlaneStop, PsfSummary, Solver, StepEnd, Support, Taylor,
    run_plane, run_plane_prepared,
};

/// An odd, non-square plane.
const SHAPE: PlaneShape = PlaneShape { nx: 65, ny: 54 };

/// A PSF that vanishes well inside half the plane, so linear, boxed and
/// circular convolutions agree: a Gaussian main lobe and a negative ring,
/// scaled to peak `scale` at the plane centre.
fn psf(width: f64, scale: f64) -> Vec<f64> {
    let [cx, cy] = SHAPE.centre();
    let profile = |r2: f64| {
        let lobe = (-r2 / (2.0 * width * width)).exp();
        let ring = -0.15 * (-(r2.sqrt() - 3.0 * width).powi(2) / (2.0 * width * width)).exp();
        (lobe + ring) * f64::from(u8::from(r2 < 400.0))
    };
    (0..SHAPE.len())
        .map(|index| {
            let [x, y] = SHAPE.pixel(index);
            let r2 = (x as f64 - cx as f64).powi(2) + (y as f64 - cy as f64).powi(2);
            scale * profile(r2) / profile(0.0)
        })
        .collect()
}

/// `Σ model ⊛ psf`, the PSF anchored at the plane centre.
fn convolve(psf: &[f64], model: &[(usize, f64)]) -> Vec<f64> {
    let [cx, cy] = SHAPE.centre();
    let mut out = vec![0.0; SHAPE.len()];
    for &(at, flux) in model {
        let [ax, ay] = SHAPE.pixel(at);
        for (index, value) in out.iter_mut().enumerate() {
            let [x, y] = SHAPE.pixel(index);
            let px = cx as isize + x as isize - ax as isize;
            let py = cy as isize + y as isize - ay as isize;
            if (0..SHAPE.nx as isize).contains(&px) && (0..SHAPE.ny as isize).contains(&py) {
                *value += flux * psf[SHAPE.index(px as usize, py as usize)];
            }
        }
    }
    out
}

fn cycle(iterations: usize, threshold: f64) -> CycleControls {
    CycleControls {
        iterations,
        threshold,
        threshold_reached: true,
        gain: 0.1,
        nsigma: 0.0,
    }
}

fn statistics(residual: &[f64], support: &Support) -> PlaneStatistics {
    PlaneStatistics::measure(residual, support, &Support::full(SHAPE), 0.0, false)
}

struct Plane {
    residual: Vec<Vec<f64>>,
    psf: Vec<Vec<f64>>,
    summary: PsfSummary,
    support: Support,
}

impl Plane {
    fn new(residual: Vec<Vec<f64>>, psf: Vec<Vec<f64>>) -> Self {
        let summary = PsfSummary::new(&psf[0], SHAPE).expect("PSF summary");
        Self {
            residual,
            psf,
            summary,
            support: Support::full(SHAPE),
        }
    }

    fn view(&self) -> MinorCycleView<'_> {
        MinorCycleView {
            shape: SHAPE,
            residual: &self.residual,
            psf: &self.psf,
            summary: &self.summary,
            support: &self.support,
        }
    }

    fn run<S: Solver>(
        &self,
        solver: &S,
        cycle: &CycleControls,
    ) -> Result<casa_imaging_deconvolution::PlaneOutcome, Error> {
        self.run_traced(solver, cycle, 8)
    }

    fn run_traced<S: Solver>(
        &self,
        solver: &S,
        cycle: &CycleControls,
        trace: usize,
    ) -> Result<casa_imaging_deconvolution::PlaneOutcome, Error> {
        run_plane(
            solver,
            &self.view(),
            cycle,
            &statistics(&self.residual[0], &self.support),
            trace,
        )
    }
}

/// Flux of `delta` term `term` within `radius` pixels of `at`.
fn flux_near(delta: &Delta, term: usize, at: usize, radius: usize) -> f64 {
    let [ax, ay] = SHAPE.pixel(at);
    delta
        .term(term)
        .filter(|(index, _)| {
            let [x, y] = SHAPE.pixel(*index);
            x.abs_diff(ax) <= radius && y.abs_diff(ay) <= radius
        })
        .map(|(_, flux)| flux)
        .sum()
}

fn two_points() -> [(usize, f64); 2] {
    [(SHAPE.index(20, 31), 1.0), (SHAPE.index(44, 17), -0.45)]
}

/// Högbom, Clark and point-scale multiscale clean two point components to
/// the cycle threshold: the plane stops on the threshold, its residual is
/// below it, and each component's flux is recovered to the threshold.
#[test]
fn point_solvers_recover_two_components_to_the_cycle_threshold() {
    let point = psf(2.0, 1.0);
    let model = two_points();
    let plane = Plane::new(vec![convolve(&point, &model)], vec![point]);
    let threshold = 0.01;
    let cycle = cycle(5000, threshold);
    let outcomes = [
        ("hogbom", plane.run(&Hogbom::new(false), &cycle).unwrap()),
        ("clark", plane.run(&Clark::default(), &cycle).unwrap()),
        (
            "multiscale",
            plane.run(&Multiscale::new(vec![0.0], 0.0), &cycle).unwrap(),
        ),
    ];
    for (name, outcome) in outcomes {
        assert_eq!(outcome.stop, PlaneStop::CycleThreshold, "{name}");
        assert!(outcome.peak <= threshold, "{name}: peak {}", outcome.peak);
        for (at, flux) in model {
            let recovered = flux_near(&outcome.delta, 0, at, 0);
            assert!(
                (recovered - flux).abs() < 2.0 * threshold,
                "{name}: {recovered} for {flux}"
            );
        }
        assert!(
            outcome.iterations > 20 && outcome.iterations < 5000,
            "{name}"
        );
    }
}

/// Multiscale puts an extended component on its scale and a point on the
/// point scale, recovering both fluxes.
#[test]
fn multiscale_recovers_a_point_and_an_extended_component() {
    let point = psf(1.5, 1.0);
    // A 4-pixel scale function as the extended source.
    let mut source = Vec::new();
    let [ex, ey] = [40_usize, 30_usize];
    for dx in -4_isize..=4 {
        for dy in -4_isize..=4 {
            let r2 = (dx * dx + dy * dy) as f64 / 16.0;
            if r2 < 1.0 {
                let weight = (1.0 - r2) * casa_imaging_deconvolution::spheroidal(r2.sqrt());
                source.push((
                    SHAPE.index((ex as isize + dx) as usize, (ey as isize + dy) as usize),
                    weight,
                ));
            }
        }
    }
    let total = source.iter().map(|(_, weight)| weight).sum::<f64>();
    let mut model = source
        .into_iter()
        .map(|(at, weight)| (at, 2.0 * weight / total))
        .collect::<Vec<_>>();
    model.push((SHAPE.index(15, 15), 0.8));
    let plane = Plane::new(vec![convolve(&point, &model)], vec![point]);
    let outcome = plane
        .run(&Multiscale::new(vec![0.0, 4.0], 0.6), &cycle(5000, 0.005))
        .unwrap();
    assert_eq!(outcome.stop, PlaneStop::CycleThreshold);
    let extended = flux_near(&outcome.delta, 0, SHAPE.index(ex, ey), 8);
    let compact = flux_near(&outcome.delta, 0, SHAPE.index(15, 15), 2);
    assert!((extended - 2.0).abs() < 0.1, "extended {extended}");
    assert!((compact - 0.8).abs() < 0.05, "point {compact}");
}

/// Two Taylor terms with distinct spectral behaviour, from PSF moments that
/// are not proportional to one another, are recovered term by term; every
/// component records each term's flux, and the absolute flux sums them all.
#[test]
fn taylor_recovers_two_components_with_their_spectra() {
    let lobe = |scale| psf(2.0, scale);
    let psfs = vec![lobe(1.0), lobe(0.1), lobe(0.05)];
    let model = [
        (SHAPE.index(20, 31), [1.0, -0.7]),
        (SHAPE.index(44, 17), [0.5, 0.3]),
    ];
    let residual = (0..2)
        .map(|term| {
            let mut plane = vec![0.0; SHAPE.len()];
            for k in 0..2 {
                let component = model
                    .iter()
                    .map(|(at, fluxes)| (*at, fluxes[k]))
                    .collect::<Vec<_>>();
                for (value, add) in plane.iter_mut().zip(convolve(&psfs[term + k], &component)) {
                    *value += add;
                }
            }
            plane
        })
        .collect::<Vec<_>>();
    let plane = Plane::new(residual, psfs);
    let outcome = plane
        .run_traced(
            &Taylor::new(2, vec![0.0], 0.0),
            &cycle(5000, 0.002),
            usize::MAX,
        )
        .unwrap();
    assert_eq!(outcome.stop, PlaneStop::CycleThreshold);
    for (at, fluxes) in model {
        for (term, flux) in fluxes.into_iter().enumerate() {
            let recovered = flux_near(&outcome.delta, term, at, 0);
            assert!(
                (recovered - flux).abs() < 0.02 * flux.abs().max(0.1) + 0.01,
                "term {term}: {recovered} for {flux}"
            );
        }
    }
    // One record per term per component, in term order; their sum per term
    // is the term's model update, and their magnitudes the absolute flux.
    assert_eq!(outcome.trace.len(), 2 * outcome.components);
    for [first, second] in outcome.trace.as_chunks::<2>().0 {
        assert_eq!((first.term, second.term), (0, 1));
        assert_eq!(first.index, second.index);
    }
    for term in 0..2 {
        let traced = outcome
            .trace
            .iter()
            .filter(|record| record.term == term)
            .map(|record| record.flux)
            .sum::<f64>();
        let delta = outcome.delta.term(term).map(|(_, flux)| flux).sum::<f64>();
        assert!(
            (traced - delta).abs() < 1e-12,
            "term {term}: {traced} vs {delta}"
        );
    }
    let traced = outcome
        .trace
        .iter()
        .map(|record| record.flux.abs())
        .sum::<f64>();
    assert!((outcome.absolute_flux - traced).abs() < 1e-12 * traced);
    // The model flux is the first term's signed update (CASA's modelFlux).
    let first_term = outcome.delta.term(0).map(|(_, flux)| flux).sum::<f64>();
    assert!(
        (outcome.model_flux - first_term).abs() < 1e-12,
        "{} vs {first_term}",
        outcome.model_flux
    );
}

/// One Taylor term on the point scale (CASA's `mtmfs` with `nterms=1`) is
/// Högbom: its one-by-one Hessian is the PSF's unit peak, so each step
/// takes the residual's peak at full strength and subtracts the gain-scaled
/// PSF there, and the PSF vanishes inside the cleaner's patch. The two place
/// the same components in the same order, to rounding, and stop alike.
#[test]
fn one_taylor_term_on_the_point_scale_is_hogbom() {
    let point = psf(2.0, 1.0);
    let plane = Plane::new(vec![convolve(&point, &two_points())], vec![point]);
    let cycle = cycle(5000, 0.01);
    let hogbom = plane
        .run_traced(&Hogbom::new(false), &cycle, usize::MAX)
        .unwrap();
    let taylor = plane
        .run_traced(&Taylor::new(1, vec![0.0], 0.0), &cycle, usize::MAX)
        .unwrap();
    assert_eq!(hogbom.stop, PlaneStop::CycleThreshold);
    assert_eq!(
        (taylor.stop, taylor.iterations, taylor.components),
        (hogbom.stop, hogbom.iterations, hogbom.components)
    );
    assert!((taylor.peak - hogbom.peak).abs() < 1e-12, "stop peak");
    assert_eq!(taylor.trace.len(), hogbom.trace.len());
    for (one_term, point) in taylor.trace.iter().zip(&hogbom.trace) {
        assert_eq!((one_term.index, one_term.term), (point.index, point.term));
        assert!(
            (one_term.flux - point.flux).abs() < 1e-12,
            "{one_term:?} vs {point:?}"
        );
    }
    assert!((taylor.model_flux - hogbom.model_flux).abs() < 1e-12);
}

/// #449: the scale solvers' transforms on several FFTW threads clean as on
/// one, apart from rounding. Multiscale and two-term CLEAN place as many
/// components, each update entry at the same cell with the same flux to a
/// part in 10⁹ of the largest of any term.
#[test]
fn scale_transforms_on_several_threads_clean_as_on_one() {
    let point = psf(1.5, 1.0);
    let model = [(SHAPE.index(15, 15), 0.8), (SHAPE.index(40, 30), 1.2)];
    let single = Plane::new(vec![convolve(&point, &model)], vec![point]);
    let lobe = |scale| psf(2.0, scale);
    let moments = vec![lobe(1.0), lobe(0.1), lobe(0.05)];
    let spectral = (0..2)
        .map(|term| convolve(&moments[term], &model))
        .collect::<Vec<_>>();
    let taylor = Plane::new(spectral, moments);
    let agree = |label: &str,
                 one: &casa_imaging_deconvolution::PlaneOutcome,
                 many: &casa_imaging_deconvolution::PlaneOutcome| {
        assert!(one.components > 1, "{label} cleans");
        assert_eq!(one.components, many.components, "{label}");
        assert_eq!(one.iterations, many.iterations, "{label}");
        let largest = (0..one.delta.term_count())
            .flat_map(|term| one.delta.term(term))
            .map(|(_, flux)| flux.abs())
            .fold(0.0, f64::max);
        for term in 0..one.delta.term_count() {
            let (a, b) = (
                one.delta.term(term).collect::<Vec<_>>(),
                many.delta.term(term).collect::<Vec<_>>(),
            );
            assert_eq!(a.len(), b.len(), "{label} term {term}");
            for ((at, x), (bt, y)) in a.iter().zip(&b) {
                assert_eq!(at, bt, "{label} term {term}");
                assert!((x - y).abs() <= 1e-9 * largest, "{label}: {x} vs {y}");
            }
        }
    };
    let scales = vec![0.0, 4.0];
    for threads in [2, 4] {
        let multiscale = |threads| {
            single
                .run(
                    &Multiscale::new(scales.clone(), 0.6).with_fft_threads(threads),
                    &cycle(500, 0.01),
                )
                .unwrap()
        };
        agree("multiscale", &multiscale(1), &multiscale(threads));
        let terms = |threads| {
            taylor
                .run(
                    &Taylor::new(2, scales.clone(), 0.0).with_fft_threads(threads),
                    &cycle(500, 0.01),
                )
                .unwrap()
        };
        agree("taylor", &terms(1), &terms(threads));
    }
}

/// #780 review: the scale solvers' threaded transforms own their plans
/// outside FFTW's process cache, and their working charge carries them:
/// `plan_pair_bytes(threads)` more than on one thread, whose plans are the
/// cache's.
#[test]
fn threaded_scale_transforms_charge_their_own_plans() {
    let shape = PlaneShape::new(256, 256);
    for threads in [2, 4, 10] {
        let extra = casa_fft::plan_pair_bytes(threads) as u64;
        let multiscale = |threads| {
            Multiscale::new(vec![0.0, 4.0], 0.6)
                .with_fft_threads(threads)
                .working_bytes(shape, 1)
        };
        assert_eq!(multiscale(threads) - multiscale(1), extra, "multiscale");
        let taylor = |threads| {
            Taylor::new(2, vec![0.0, 4.0], 0.0)
                .with_fft_threads(threads)
                .working_bytes(shape, 2)
        };
        assert_eq!(taylor(threads) - taylor(1), extra, "taylor");
    }
}

/// CASA's Högbom step reports the peak magnitude (`SDAlgorithmBase`'s
/// `findMaxAbsMask`), so a negative source leaves a positive peak.
#[test]
fn hogbom_reports_the_peak_magnitude_of_a_negative_source() {
    let point = psf(2.0, 1.0);
    let at = SHAPE.index(20, 31);
    let plane = Plane::new(vec![convolve(&point, &[(at, -1.0)])], vec![point]);
    let outcome = plane.run(&Hogbom::new(false), &cycle(1, 0.0)).unwrap();
    assert_eq!(outcome.trace[0].flux, -0.1);
    assert!((outcome.peak - 0.9).abs() < 1e-12, "{}", outcome.peak);
    // The model's flux falls by the component's, where its absolute flux
    // grows (Astra's #1015 F2).
    assert_eq!((outcome.model_flux, outcome.absolute_flux), (-0.1, 0.1));
}

/// A solver whose steps clean their whole budget with zero flux and report
/// scripted peaks, to test the driver's order alone.
struct Scripted {
    peaks: Vec<f64>,
    step: Cell<usize>,
}

impl Scripted {
    fn new(peaks: &[f64]) -> Self {
        Self {
            peaks: peaks.to_vec(),
            step: Cell::new(0),
        }
    }
}

impl Solver for Scripted {
    type Prepared = ();
    type State = ();

    fn prepare(&self, _: &MinorCycleView<'_>) -> Result<(), Error> {
        Ok(())
    }

    fn prepared_matches(&self, _: &(), _: &MinorCycleView<'_>) -> bool {
        true
    }

    fn prepared_bytes(&self, _: PlaneShape, _: usize) -> u64 {
        0
    }

    fn initialize(
        &self,
        _: &mut (),
        _: &MinorCycleView<'_>,
        _: &[Vec<f64>],
        _: f64,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn next(
        &self,
        _: &mut (),
        _: &mut (),
        _: &MinorCycleView<'_>,
        _: &mut [Vec<f64>],
    ) -> Result<Next, Error> {
        Ok(Next::Clean(Candidate::Pixel {
            index: 0,
            scale: 0,
            strength: 0.0,
        }))
    }

    fn accept(
        &self,
        _: &mut (),
        _: &mut (),
        _: &MinorCycleView<'_>,
        _: &mut [Vec<f64>],
        _: Candidate,
        _: f64,
        _: &mut Delta,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn finalize(
        &self,
        _: &mut (),
        _: (),
        _: &MinorCycleView<'_>,
        _: &mut [Vec<f64>],
        _: &Delta,
    ) -> Result<StepEnd, Error> {
        let step = self.step.get();
        self.step.set(step + 1);
        Ok(StepEnd {
            peak: self.peaks[step],
            refreshes: 0,
        })
    }

    fn working_bytes(&self, _: PlaneShape, _: usize) -> u64 {
        0
    }

    fn working_bytes_prepared(&self, _: PlaneShape, _: usize) -> u64 {
        0
    }

    fn component_cells(&self, _: PlaneShape) -> usize {
        1
    }
}

/// `SDAlgorithmBase::deconvolve` notes the peak a step starts from
/// (`setPeakResidual`), then tests the step's own peak against the minimum
/// of the earlier ones (`checkStop`). `PlaneControl` keeps CASA's signed
/// minimum; the CASA solvers all report magnitudes, so a negative scripted
/// peak is what tells the two orders apart: −0.6 after 0.5 has grown by 20%
/// and stops the plane (code 4).
#[test]
fn a_step_peak_is_tested_against_the_minimum_before_it() {
    let point = psf(2.0, 1.0);
    let residual = convolve(&point, &[(SHAPE.index(20, 31), 0.5)]);
    let plane = Plane::new(vec![residual], vec![point]);
    let cycle = cycle(6000, 0.0);
    let outcome = plane
        .run(&Scripted::new(&[-0.6, 0.3, 0.2]), &cycle)
        .unwrap();
    assert_eq!(
        (outcome.stop, outcome.iterations),
        (PlaneStop::Diverged, 2000)
    );
    // Falling peaks run every 2000-iteration step.
    let outcome = plane
        .run(&Scripted::new(&[0.45, 0.4, 0.35]), &cycle)
        .unwrap();
    assert_eq!(
        (outcome.stop, outcome.iterations),
        (PlaneStop::Iterations, 6000)
    );
}

/// Exactly equal peaks go to casacore's first: x-fastest for Högbom's
/// `hclean` search, list order (x-major, GETBIMF) for Clark. The two point
/// components here are mirror images, so their peaks are equal exactly.
#[test]
fn exact_ties_go_to_casacores_first_pixel() {
    let point = psf(2.0, 1.0);
    let [cx, cy] = SHAPE.centre();
    let early = SHAPE.index(cx + 6, cy - 4);
    let late = SHAPE.index(cx - 6, cy + 4);
    let plane = Plane::new(
        vec![convolve(&point, &[(early, 0.8), (late, 0.8)])],
        vec![point.clone()],
    );
    assert_eq!(plane.residual[0][early], plane.residual[0][late]);
    let cycle = cycle(1, 0.0);
    let first = |outcome: casa_imaging_deconvolution::PlaneOutcome| outcome.trace[0].index;
    assert_eq!(
        first(plane.run(&Hogbom::new(false), &cycle).unwrap()),
        early
    );
    assert_eq!(first(plane.run(&Clark::default(), &cycle).unwrap()), late);
}

/// CASA's Högbom loop does one component more than the cycle's budget and
/// charges the budget; the plane stops on `cycleniter` (code 1).
#[test]
fn inclusive_hogbom_cleans_one_extra_component_and_charges_the_budget() {
    let point = psf(2.0, 1.0);
    let plane = Plane::new(vec![convolve(&point, &two_points())], vec![point]);
    for (inclusive, components) in [(false, 7), (true, 8)] {
        let outcome = plane.run(&Hogbom::new(inclusive), &cycle(7, 0.0)).unwrap();
        assert_eq!(outcome.components, components);
        assert_eq!(outcome.iterations, 7);
        assert_eq!(outcome.stop, PlaneStop::Iterations);
    }
}

/// `MatrixCleaner` charges the iteration that found its threshold stop; the
/// plane then stops on the cycle threshold.
#[test]
fn multiscale_charges_its_threshold_stop() {
    let point = psf(2.0, 1.0);
    let plane = Plane::new(vec![convolve(&point, &two_points())], vec![point]);
    let outcome = plane
        .run(&Multiscale::new(vec![0.0], 0.0), &cycle(1000, 0.2))
        .unwrap();
    assert_eq!(outcome.iterations, outcome.components + 1);
    assert_eq!(outcome.stop, PlaneStop::CycleThreshold);
}

/// From 5000 iterations a cycle runs in 2000-iteration steps; a plane can
/// overshoot `cycleniter` by up to one step (`SDAlgorithmBase`).
#[test]
fn large_cycles_run_in_two_thousand_iteration_steps() {
    let point = psf(2.0, 1.0);
    let plane = Plane::new(vec![convolve(&point, &two_points())], vec![point]);
    let outcome = plane.run(&Hogbom::new(false), &cycle(5001, 0.0)).unwrap();
    assert_eq!(outcome.iterations, 6000);
    assert_eq!(outcome.stop, PlaneStop::Iterations);
}

/// A plane with no cleanable pixel is skipped (code 0); a plane already at
/// the cycle threshold stops before a step (code 2).
#[test]
fn empty_and_converged_planes_do_no_step() {
    let point = psf(2.0, 1.0);
    let mut plane = Plane::new(vec![convolve(&point, &two_points())], vec![point]);
    let outcome = plane.run(&Hogbom::new(false), &cycle(100, 2.0)).unwrap();
    assert_eq!(
        (outcome.stop, outcome.iterations),
        (PlaneStop::CycleThreshold, 0)
    );
    plane.support = Support::new(SHAPE, vec![false; SHAPE.len()]);
    let outcome = plane.run(&Hogbom::new(false), &cycle(100, 0.01)).unwrap();
    assert_eq!((outcome.stop, outcome.iterations), (PlaneStop::ZeroMask, 0));
    assert!(outcome.delta.is_empty());
}

/// Components never leave the support.
#[test]
fn components_stay_on_the_support() {
    let point = psf(2.0, 1.0);
    let mut plane = Plane::new(vec![convolve(&point, &two_points())], vec![point]);
    let inside = |index: usize| {
        let [x, y] = SHAPE.pixel(index);
        x < 32 && y > 10
    };
    plane.support = Support::new(SHAPE, (0..SHAPE.len()).map(inside).collect());
    for solver in [0, 1, 2] {
        let outcome = match solver {
            0 => plane.run(&Hogbom::new(false), &cycle(500, 0.01)),
            1 => plane.run(&Clark::default(), &cycle(500, 0.01)),
            _ => plane.run(&Multiscale::new(vec![0.0, 2.0], 0.6), &cycle(500, 0.01)),
        }
        .unwrap();
        assert!(outcome.components > 0);
        // Point components sit on the support; a scale's footprint may
        // spill past it, but its centre may not.
        assert!(
            outcome
                .trace
                .iter()
                .all(|component| inside(component.index))
        );
        let model = two_points();
        assert!((flux_near(&outcome.delta, 0, model[0].0, 2) - 1.0).abs() < 0.05);
    }
}

/// A non-finite residual past the first pixel stops the solve with a typed
/// error rather than a non-finite model.
#[test]
fn a_nonfinite_residual_is_refused() {
    let point = psf(2.0, 1.0);
    let mut residual = convolve(&point, &two_points());
    residual[SHAPE.index(10, 40)] = f64::NAN;
    let plane = Plane::new(vec![residual], vec![point]);
    let cycle = cycle(100, 0.01);
    assert_eq!(
        plane.run(&Hogbom::new(false), &cycle),
        Err(Error::NonFinite)
    );
    assert_eq!(
        plane.run(&Clark::default(), &cycle).map(|_| ()),
        Err(Error::NonFinite)
    );
    assert_eq!(
        plane
            .run(&Multiscale::new(vec![0.0, 3.0], 0.0), &cycle)
            .map(|_| ()),
        Err(Error::NonFinite)
    );
}

/// Reusing `Solver::Prepared` across minor cycles (and across steps within a
/// multi-step cycle) produces identical results to fresh solves for Clark,
/// Multiscale, and Taylor, and rebuilds cleanly when configuration changes.
#[test]
fn prepared_reuse_matches_fresh_solves_and_rebuilds_on_mismatch() {
    let point = psf(2.0, 1.0);
    let residual = convolve(&point, &two_points());
    let plane = Plane::new(vec![residual.clone()], vec![point.clone()]);
    let taylor_psf = [point.clone(), psf(2.0, 0.2), psf(2.0, 0.08)];
    let taylor_residual = [
        residual.clone(),
        residual.iter().map(|v| v * 0.2).collect::<Vec<_>>(),
    ];
    let taylor_summary = PsfSummary::new(&taylor_psf[0], SHAPE).expect("Taylor PSF summary");
    let taylor_support = Support::full(SHAPE);

    fn check_cycles<S: Solver>(
        solver: &S,
        shape: PlaneShape,
        initial_residual: Vec<Vec<f64>>,
        psf: &[Vec<f64>],
        summary: &PsfSummary,
        support: &Support,
        cycles: &[CycleControls],
    ) {
        let mut prepared = None;
        let mut cached_residual = initial_residual.clone();
        let mut fresh_residual = initial_residual;
        for cycle in cycles {
            let cached_view = MinorCycleView {
                shape,
                residual: &cached_residual,
                psf,
                summary,
                support,
            };
            let stats_cached = statistics(&cached_residual[0], support);
            let cached_outcome = run_plane_prepared(
                solver,
                &mut prepared,
                &cached_view,
                cycle,
                &stats_cached,
                64,
            )
            .unwrap();
            assert!(
                solver
                    .prepared_matches(prepared.as_ref().expect("prepared retained"), &cached_view)
            );

            let fresh_view = MinorCycleView {
                shape,
                residual: &fresh_residual,
                psf,
                summary,
                support,
            };
            let stats_fresh = statistics(&fresh_residual[0], support);
            let fresh_outcome = run_plane(solver, &fresh_view, cycle, &stats_fresh, 64).unwrap();
            assert_eq!(cached_outcome, fresh_outcome);

            if !cached_outcome.end_residual.is_empty() {
                cached_residual = cached_outcome.end_residual;
                fresh_residual = fresh_outcome.end_residual;
            }
        }
    }

    let two_cycles = [cycle(30, 0.2), cycle(40, 0.05)];
    check_cycles(
        &Clark::new(),
        SHAPE,
        plane.residual.clone(),
        &plane.psf,
        &plane.summary,
        &plane.support,
        &two_cycles,
    );
    for threads in [1, 4] {
        check_cycles(
            &Multiscale::new(vec![0.0, 4.0], 0.6).with_fft_threads(threads),
            SHAPE,
            plane.residual.clone(),
            &plane.psf,
            &plane.summary,
            &plane.support,
            &two_cycles,
        );
        check_cycles(
            &Taylor::new(2, vec![0.0, 4.0], 0.6).with_fft_threads(threads),
            SHAPE,
            taylor_residual.to_vec(),
            &taylor_psf,
            &taylor_summary,
            &taylor_support,
            &two_cycles,
        );
    }

    // Mismatch rebuild: prepare with 1 thread and [0.0, 4.0], then run with 4
    // threads and [0.0, 2.0].
    let initial = Multiscale::new(vec![0.0, 4.0], 0.6);
    let view = plane.view();
    let mut prepared = Some(initial.prepare(&view).unwrap());
    let changed = Multiscale::new(vec![0.0, 2.0], 0.6).with_fft_threads(4);
    assert!(!changed.prepared_matches(prepared.as_ref().unwrap(), &view));
    let stats = statistics(&plane.residual[0], &plane.support);
    let rebuilt =
        run_plane_prepared(&changed, &mut prepared, &view, &cycle(30, 0.05), &stats, 64).unwrap();
    let fresh = run_plane(&changed, &view, &cycle(30, 0.05), &stats, 64).unwrap();
    assert_eq!(rebuilt, fresh);
    assert!(changed.prepared_matches(prepared.as_ref().unwrap(), &view));
}

#[test]
fn concurrent_scale_and_term_convolutions_agree_with_serial_clean() {
    let point = psf(2.0, 1.0);
    let residual = convolve(&point, &two_points());
    let plane = Plane::new(vec![residual.clone()], vec![point.clone()]);
    let view = plane.view();
    let stats = statistics(&plane.residual[0], &plane.support);
    let taylor_psf = [point, psf(2.0, 0.2), psf(2.0, 0.08)];
    let taylor_residual = [
        residual.clone(),
        residual.iter().map(|v| v * -0.25).collect(),
    ];
    let taylor_summary = PsfSummary::new(&taylor_psf[0], SHAPE).unwrap();
    let taylor_view = MinorCycleView {
        shape: SHAPE,
        residual: &taylor_residual,
        psf: &taylor_psf,
        summary: &taylor_summary,
        support: &plane.support,
    };
    let taylor_stats = statistics(&taylor_residual[0], &plane.support);
    let scales = vec![0.0, 4.0, 8.0];
    let controls = cycle(250, 0.01);

    let assert_outcomes_close =
        |label: &str,
         serial: &casa_imaging_deconvolution::PlaneOutcome,
         parallel: &casa_imaging_deconvolution::PlaneOutcome| {
            assert_eq!(parallel.iterations, serial.iterations, "{label}");
            assert_eq!(parallel.components, serial.components, "{label}");
            assert_eq!(parallel.stop, serial.stop, "{label}");
            assert!(
                (parallel.peak - serial.peak).abs() <= 1e-10,
                "{label}: peak {} vs {}",
                parallel.peak,
                serial.peak
            );
            for term in 0..serial.delta.term_count() {
                let a = serial.delta.dense(term, SHAPE.len());
                let b = parallel.delta.dense(term, SHAPE.len());
                let max_diff = a
                    .iter()
                    .zip(&b)
                    .map(|(x, y)| (x - y).abs())
                    .fold(0.0_f64, f64::max);
                assert!(max_diff <= 1e-9, "{label} term {term}: max_diff {max_diff}");
            }
        };

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(4)
        .build()
        .unwrap();
    pool.install(|| {
        let ms_serial = Multiscale::new(scales.clone(), 0.6).with_convolution_lanes(1);
        let ms_parallel = Multiscale::new(scales.clone(), 0.6).with_convolution_lanes(4);
        assert_outcomes_close(
            "multiscale cold",
            &run_plane(&ms_serial, &view, &controls, &stats, 64).unwrap(),
            &run_plane(&ms_parallel, &view, &controls, &stats, 64).unwrap(),
        );
        let mut p_serial = None;
        let mut p_parallel = None;
        let _ =
            run_plane_prepared(&ms_serial, &mut p_serial, &view, &controls, &stats, 64).unwrap();
        let _ = run_plane_prepared(&ms_parallel, &mut p_parallel, &view, &controls, &stats, 64)
            .unwrap();
        assert_outcomes_close(
            "multiscale warm",
            &run_plane_prepared(&ms_serial, &mut p_serial, &view, &controls, &stats, 64).unwrap(),
            &run_plane_prepared(&ms_parallel, &mut p_parallel, &view, &controls, &stats, 64)
                .unwrap(),
        );

        let mt_serial = Taylor::new(2, scales.clone(), 0.6).with_convolution_lanes(1);
        let mt_parallel = Taylor::new(2, scales.clone(), 0.6).with_convolution_lanes(4);
        assert_outcomes_close(
            "taylor cold",
            &run_plane(&mt_serial, &taylor_view, &controls, &taylor_stats, 64).unwrap(),
            &run_plane(&mt_parallel, &taylor_view, &controls, &taylor_stats, 64).unwrap(),
        );
        let mut pt_serial = None;
        let mut pt_parallel = None;
        let _ = run_plane_prepared(
            &mt_serial,
            &mut pt_serial,
            &taylor_view,
            &controls,
            &taylor_stats,
            64,
        )
        .unwrap();
        let _ = run_plane_prepared(
            &mt_parallel,
            &mut pt_parallel,
            &taylor_view,
            &controls,
            &taylor_stats,
            64,
        )
        .unwrap();
        assert_outcomes_close(
            "taylor warm",
            &run_plane_prepared(
                &mt_serial,
                &mut pt_serial,
                &taylor_view,
                &controls,
                &taylor_stats,
                64,
            )
            .unwrap(),
            &run_plane_prepared(
                &mt_parallel,
                &mut pt_parallel,
                &taylor_view,
                &controls,
                &taylor_stats,
                64,
            )
            .unwrap(),
        );
    });
}

/// #171: `Taylor::finalize` refreshes the full plane by circular FFT after
/// every `takeOneStep` (updating far-field sidelobes outside `beam_patch` and
/// reporting `max(|residual[0] * mask|)`), and carries each step's exact
/// residual into the next without CASA's multi-step `vecInitialModel_p`
/// double-subtraction defect.
#[test]
fn taylor_finalize_refreshes_far_field_sidelobes_across_steps() {
    let shape = PlaneShape::new(128, 128);
    let centre = shape.centre();
    let far_offset = 50_usize; // > beam_patch(0.0, 128) / 2 = 40
    let make_psf = |scale: f64, far_lobe: f64| {
        let mut plane = vec![0.0; shape.len()];
        for x in 0..shape.nx {
            for y in 0..shape.ny {
                let dx = x as f64 - centre[0] as f64;
                let dy = y as f64 - centre[1] as f64;
                plane[shape.index(x, y)] = scale * (-(dx * dx + dy * dy) / 4.0).exp();
            }
        }
        plane[shape.index(centre[0] + far_offset, centre[1])] += far_lobe;
        plane
    };
    let psfs = vec![
        make_psf(1.0, 0.35),
        make_psf(0.15, 0.05),
        make_psf(0.08, 0.02),
    ];
    let summary = PsfSummary::new(&psfs[0], shape).unwrap();
    let support = Support::full(shape);

    // Single-step far-field sidelobe check: dirty residual has no pre-existing
    // power at `[centre[0] + far_offset, centre[1]]`, so only a full-plane FFT
    // refresh creates the `-0.35 * delta[0] - 0.05 * delta[1]` sidelobe there.
    let mut single_res = vec![vec![0.0; shape.len()]; 2];
    single_res[0][shape.index(centre[0], centre[1])] = 1.0;
    single_res[1][shape.index(centre[0], centre[1])] = -0.2;
    let single_view = MinorCycleView {
        shape,
        residual: &single_res,
        psf: &psfs,
        summary: &summary,
        support: &support,
    };
    let single_stats = PlaneStatistics::measure(&single_res[0], &support, &support, 0.0, false);
    let solver = Taylor::new(2, vec![0.0], 0.0);
    let one = run_plane(&solver, &single_view, &cycle(1, 0.0), &single_stats, 16).unwrap();
    assert_eq!(one.refreshes, 1);
    let far_idx = shape.index(centre[0] + far_offset, centre[1]);
    let expected_far = -(0.35 * one.delta.dense(0, shape.len())[shape.index(centre[0], centre[1])]
        + 0.05 * one.delta.dense(1, shape.len())[shape.index(centre[0], centre[1])]);
    assert!(
        (one.end_residual[0][far_idx] - expected_far).abs() < 1e-11,
        "far-field sidelobe not refreshed: got {}, expected {expected_far}",
        one.end_residual[0][far_idx]
    );
    assert!(
        (one.peak - casa_imaging_deconvolution::peak_magnitude(&one.end_residual[0], &support))
            .abs()
            < 1e-12,
        "finalize peak must match masked refreshed residual[0]"
    );

    // Multi-step (`iterations = 5000` => `step_iterations = 2000`) invariant:
    // clean two distant sources with tiny gain so at least two 2,000-iter steps
    // run in one minor cycle, and verify `end_residual` matches a single exact
    // full-plane subtraction of the cumulative `outcome.delta` (no stale
    // far-field sidelobes and no double-subtraction of step 1).
    let mut multi_res = vec![vec![0.0; shape.len()]; 2];
    let src_a = shape.index(30, 30);
    let src_b = shape.index(90, 90);
    let true_a = [1.0, -0.4];
    let true_b = [0.8, 0.25];
    for t in 0..2 {
        for q in 0..2 {
            let psf_q = &psfs[t + q];
            for &(src, amp) in &[(src_a, true_a[q]), (src_b, true_b[q])] {
                let [sx, sy] = shape.pixel(src);
                for x in 0..shape.nx {
                    for y in 0..shape.ny {
                        let px = (centre[0] + x + shape.nx - sx) % shape.nx;
                        let py = (centre[1] + y + shape.ny - sy) % shape.ny;
                        multi_res[t][shape.index(x, y)] += amp * psf_q[shape.index(px, py)];
                    }
                }
            }
        }
    }
    let multi_view = MinorCycleView {
        shape,
        residual: &multi_res,
        psf: &psfs,
        summary: &summary,
        support: &support,
    };
    let multi_stats = PlaneStatistics::measure(&multi_res[0], &support, &support, 0.0, false);
    let multi_controls = CycleControls {
        iterations: 5000,
        threshold: 0.0,
        threshold_reached: false,
        gain: 0.0002,
        nsigma: 0.0,
    };
    let multi = run_plane(&solver, &multi_view, &multi_controls, &multi_stats, 0).unwrap();
    assert_eq!(multi.iterations, 6000); // three 2000-iteration steps
    assert_eq!(multi.refreshes, 3);
    let d0 = multi.delta.dense(0, shape.len());
    let d1 = multi.delta.dense(1, shape.len());
    let res_refs = multi_res.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let psf_refs = psfs.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let del_refs = [d0.as_slice(), d1.as_slice()];
    let expected = casa_imaging_deconvolution::refresh_taylor_residuals(
        shape, 2, centre, &res_refs, &psf_refs, &del_refs, 1,
    )
    .unwrap();
    for (term, (got_plane, expected_plane)) in multi.end_residual.iter().zip(&expected).enumerate()
    {
        let max_err = got_plane
            .iter()
            .zip(expected_plane)
            .map(|(a, b)| (a - b).abs())
            .fold(0.0_f64, f64::max);
        assert!(
            max_err < 1e-11,
            "multi-step term {term} residual drifted by {max_err}"
        );
    }
}
