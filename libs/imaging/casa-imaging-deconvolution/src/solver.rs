// SPDX-License-Identifier: LGPL-3.0-or-later
//! The solver interface the minor-cycle driver runs.

use std::collections::BTreeMap;

use crate::Error;
use crate::plane::{PlaneShape, Support};
use crate::psf::PsfSummary;

/// What one minor cycle of one plane works on.
///
/// Planes are x-major ([`PlaneShape`]). The residual is in CASA's
/// normalised units (Jy/beam) and the PSF is normalised so that term 0
/// peaks at 1 at [`PsfSummary::peak`]; a Taylor view holds `N_t` residual
/// terms and `2·N_t − 1` PSF terms, every other view one of each.
#[derive(Clone, Copy, Debug)]
pub struct MinorCycleView<'a> {
    /// The plane shape.
    pub shape: PlaneShape,
    /// The residual terms.
    pub residual: &'a [Vec<f64>],
    /// The PSF terms.
    pub psf: &'a [Vec<f64>],
    /// What is known about PSF term 0.
    pub summary: &'a PsfSummary,
    /// Where components may be placed.
    pub support: &'a Support,
}

/// One component a solver proposes.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub enum Candidate {
    /// A pixel component at storage index `index` on scale `scale` (0 is a
    /// point), with term-0 strength `strength` before the loop gain.
    Pixel {
        /// Storage index of the component centre.
        index: usize,
        /// Scale ordinal.
        scale: usize,
        /// Term-0 strength before the loop gain.
        strength: f64,
    },
}

/// The outcome of asking a solver for its next component.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Next {
    /// Clean this component.
    Clean(Candidate),
    /// The step ends by the solver's own rule: its threshold, its
    /// divergence rule (multiscale's 50%) or no more work (Clark's ten
    /// refreshes, no supported pixel). The plane controller judges the
    /// plane from the step's peak and charge, as CASA's does.
    Stop,
}

/// A plane solver: Högbom, Clark, multiscale or multi-term.
///
/// A solver prepares PSF-dependent products once per PSF with [`Self::prepare`]
/// and reuses them across steps and minor cycles whose PSF matches
/// ([`Self::prepared_matches`]). The driver runs one step as `initialize`,
/// then `next`/`accept` until the budget is spent or `next` stops, then
/// `finalize`. Each step starts from the residual the previous step left.
pub trait Solver {
    /// PSF-dependent products built once per PSF and reusable across steps and
    /// minor cycles of the same PSF.
    type Prepared;

    /// Working state of one step.
    type State;

    /// Iterations the solver may do beyond the step budget without charging
    /// them: one for CASA's inclusive Högbom loop, otherwise none.
    fn extra_iterations(&self) -> usize {
        0
    }

    /// Whether a solver still runs when its component support is empty but
    /// its enclosing polarization group has a nonempty mask.
    fn runs_with_empty_support(&self) -> bool {
        false
    }

    /// Whether a stop by the solver's own rule charges one iteration, as
    /// CASA's `MatrixCleaner` counts the iteration that found it.
    fn charges_stop(&self) -> bool {
        false
    }

    /// Build the PSF-dependent products for `view`'s PSF.
    ///
    /// # Errors
    ///
    /// When the PSF cannot support the solver.
    fn prepare(&self, view: &MinorCycleView<'_>) -> Result<Self::Prepared, Error>;

    /// Whether `prepared` serves `view`'s PSF and this solver's configuration.
    fn prepared_matches(&self, prepared: &Self::Prepared, view: &MinorCycleView<'_>) -> bool;

    /// Heap bytes retained by [`Self::Prepared`] for planes of `shape` with
    /// `terms` residual terms.
    fn prepared_bytes(&self, shape: PlaneShape, terms: usize) -> u64;

    /// Prepare one step from `residual`, cleaning down to `threshold`.
    ///
    /// # Errors
    ///
    /// When the PSF or the residual cannot support the solver.
    fn initialize(
        &self,
        prepared: &mut Self::Prepared,
        view: &MinorCycleView<'_>,
        residual: &[Vec<f64>],
        threshold: f64,
    ) -> Result<Self::State, Error>;

    /// The next component, tested against the step threshold.
    ///
    /// # Errors
    ///
    /// When the arithmetic leaves the finite numbers.
    fn next(
        &self,
        prepared: &mut Self::Prepared,
        state: &mut Self::State,
        view: &MinorCycleView<'_>,
        residual: &mut [Vec<f64>],
    ) -> Result<Next, Error>;

    /// The flux `candidate` adds to each model term at loop gain `gain`,
    /// term 0 first, pushed onto `fluxes` before [`Solver::accept`] applies
    /// it: the single term `gain × strength` unless the solver has more.
    fn component_fluxes(
        &self,
        _state: &Self::State,
        candidate: Candidate,
        gain: f64,
        fluxes: &mut Vec<f64>,
    ) {
        let Candidate::Pixel { strength, .. } = candidate;
        fluxes.push(gain * strength);
    }

    /// Signed model flux to report for a component.
    fn reported_flux(&self, fluxes: &[f64]) -> f64 {
        fluxes.first().copied().unwrap_or(0.0)
    }

    /// Clean `candidate` with loop gain `gain`, adding the model update to
    /// `delta`.
    ///
    /// # Errors
    ///
    /// When the arithmetic leaves the finite numbers.
    #[allow(clippy::too_many_arguments)]
    fn accept(
        &self,
        prepared: &mut Self::Prepared,
        state: &mut Self::State,
        view: &MinorCycleView<'_>,
        residual: &mut [Vec<f64>],
        candidate: Candidate,
        gain: f64,
        delta: &mut Delta,
    ) -> Result<(), Error>;

    /// End the step: bring `residual` up to date with the step's `delta`
    /// where the solver defers that, and report the peak residual CASA
    /// reports for the step.
    ///
    /// # Errors
    ///
    /// When the arithmetic leaves the finite numbers.
    fn finalize(
        &self,
        prepared: &mut Self::Prepared,
        state: Self::State,
        view: &MinorCycleView<'_>,
        residual: &mut [Vec<f64>],
        delta: &Delta,
    ) -> Result<StepEnd, Error>;

    /// Heap bytes one step's working state holds at most, transients
    /// included, when preparing fresh PSF products for planes of `shape` with
    /// `terms` residual terms; the view and the driver's residual copy are the
    /// driver's ([`crate::solve_bytes`]). The minor cycle admits this before
    /// it runs.
    fn working_bytes(&self, shape: PlaneShape, terms: usize) -> u64;

    /// Heap bytes one step holds at most beyond an already-built
    /// [`Self::Prepared`], transients included, for planes of `shape` with
    /// `terms` residual terms ([`crate::solve_bytes_prepared`]).
    fn working_bytes_prepared(&self, shape: PlaneShape, terms: usize) -> u64 {
        self.working_bytes(shape, terms)
            .saturating_sub(self.prepared_bytes(shape, terms))
    }

    /// Pixels one accepted component adds flux to at most, per term, on
    /// planes of `shape`: one for a point component, a scale's support for
    /// an extended one. It bounds the entries of a [`Delta`].
    fn component_cells(&self, shape: PlaneShape) -> usize;

    /// Chebyshev dilation radius (and whether mask support can wrap across
    /// image edges) mapping a clean mask to all pixels updates on `shape`
    /// may touch.
    fn dilation_radius(&self, _shape: PlaneShape) -> (usize, bool) {
        (0, false)
    }
}

/// How a step ended.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StepEnd {
    /// The peak residual magnitude CASA reports for the step.
    pub peak: f64,
    /// Exact whole-plane residual refreshes the step made (Clark's cycles,
    /// multiscale's terminal convolution).
    pub refreshes: usize,
}

/// Per-term storage inside [`Delta`], promoting from sparse map to a dense
/// plane once occupied pixels reach [`delta_dense_threshold`].
#[derive(Clone, Debug)]
enum TermDelta {
    Sparse(BTreeMap<usize, f64>),
    Dense(Vec<f64>),
}

/// Heap bytes of one [`TermDelta`] container descriptor.
pub(crate) const DELTA_TERM_HEADER_BYTES: u64 = size_of::<TermDelta>() as u64;

/// Distinct pixel count at which a term promotes from sparse `BTreeMap` entries
/// (`48` bytes each) to a dense `Vec<f64>` (`8` bytes per pixel), or `0` on
/// tiny planes where dense storage is always at least as small.
pub(crate) const fn delta_dense_threshold(plane_len: usize) -> usize {
    if plane_len < 36 { 0 } else { plane_len / 6 }
}

/// The model update of a minor cycle: flux per storage index, per Taylor
/// term. Each term starts sparse and promotes in place to a dense plane once
/// its fill reaches one-sixth of the plane.
#[derive(Clone, Debug, Default)]
pub struct Delta {
    plane_len: Option<usize>,
    terms: Vec<TermDelta>,
}

impl PartialEq for Delta {
    fn eq(&self, other: &Self) -> bool {
        self.term_count() == other.term_count()
            && (0..self.term_count()).all(|term| self.term(term).eq(other.term(term)))
    }
}

/// Iterator over non-zero `(index, flux)` pairs of one [`Delta`] term in
/// ascending storage order.
enum TermIter<'a> {
    Sparse(std::collections::btree_map::Iter<'a, usize, f64>),
    Dense(std::iter::Enumerate<std::slice::Iter<'a, f64>>),
}

impl Iterator for TermIter<'_> {
    type Item = (usize, f64);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Sparse(iter) => iter
                .find(|&(_, &flux)| flux != 0.0)
                .map(|(&index, &flux)| (index, flux)),
            Self::Dense(iter) => iter
                .find(|&(_, &flux)| flux != 0.0)
                .map(|(index, &flux)| (index, flux)),
        }
    }
}

impl Delta {
    /// An empty update of `terms` terms without automatic dense promotion.
    #[must_use]
    pub fn new(terms: usize) -> Self {
        Self {
            plane_len: None,
            terms: vec![TermDelta::Sparse(BTreeMap::new()); terms],
        }
    }

    /// An empty update of `terms` terms on planes of `plane_len` pixels,
    /// promoting each term to a dense `Vec<f64>` once fill exceeds 1/6.
    #[must_use]
    pub fn for_plane(terms: usize, plane_len: usize) -> Self {
        Self {
            plane_len: Some(plane_len),
            terms: vec![TermDelta::Sparse(BTreeMap::new()); terms],
        }
    }

    /// Add `flux` at storage index `index` of term `term`.
    pub fn add(&mut self, term: usize, index: usize, flux: f64) {
        if flux == 0.0 {
            return;
        }
        let plane_len = self.plane_len;
        match &mut self.terms[term] {
            TermDelta::Dense(values) => values[index] += flux,
            TermDelta::Sparse(map) => {
                if let Some(entry) = map.get_mut(&index) {
                    *entry += flux;
                } else if let Some(len) = plane_len
                    && index < len
                    && map.len() >= delta_dense_threshold(len)
                {
                    let mut dense = vec![0.0; len];
                    for (&at, &existing) in &*map {
                        dense[at] = existing;
                    }
                    dense[index] += flux;
                    self.terms[term] = TermDelta::Dense(dense);
                } else {
                    map.insert(index, flux);
                }
            }
        }
    }

    /// Add every flux of `other`.
    pub fn merge(&mut self, other: &Self) {
        for (term, other_term) in other.terms.iter().enumerate() {
            match other_term {
                TermDelta::Sparse(other_map) => {
                    for (&index, &flux) in other_map {
                        self.add(term, index, flux);
                    }
                }
                TermDelta::Dense(other_dense) => match &mut self.terms[term] {
                    TermDelta::Dense(self_dense) if self_dense.len() == other_dense.len() => {
                        for (dst, &src) in self_dense.iter_mut().zip(other_dense) {
                            *dst += src;
                        }
                    }
                    TermDelta::Sparse(self_map)
                        if self.plane_len.is_none()
                            || self.plane_len == Some(other_dense.len()) =>
                    {
                        let mut dense = other_dense.clone();
                        for (&index, &flux) in &*self_map {
                            dense[index] += flux;
                        }
                        self.terms[term] = TermDelta::Dense(dense);
                    }
                    _ => {
                        for (index, &flux) in other_dense.iter().enumerate() {
                            self.add(term, index, flux);
                        }
                    }
                },
            }
        }
    }

    /// Number of terms.
    #[must_use]
    pub fn term_count(&self) -> usize {
        self.terms.len()
    }

    /// Count of non-zero fluxes in `term`.
    #[must_use]
    pub fn non_zero_count(&self, term: usize) -> usize {
        match &self.terms[term] {
            TermDelta::Sparse(map) => map.values().filter(|&&flux| flux != 0.0).count(),
            TermDelta::Dense(values) => values.iter().filter(|&&flux| flux != 0.0).count(),
        }
    }

    /// Borrow `term`'s dense backing slice if it has already promoted to a
    /// dense plane of `len` pixels.
    #[must_use]
    pub fn as_dense(&self, term: usize, len: usize) -> Option<&[f64]> {
        match &self.terms[term] {
            TermDelta::Dense(values) if values.len() == len => Some(values),
            _ => None,
        }
    }

    /// Take `term`'s dense backing vector if promoted, leaving an empty term.
    pub fn take_dense(&mut self, term: usize) -> Option<Vec<f64>> {
        let TermDelta::Dense(_) = &self.terms[term] else {
            return None;
        };
        let TermDelta::Dense(values) =
            std::mem::replace(&mut self.terms[term], TermDelta::Sparse(BTreeMap::new()))
        else {
            unreachable!();
        };
        Some(values)
    }

    /// The non-zero fluxes of term `term` in storage order.
    pub fn term(&self, term: usize) -> impl Iterator<Item = (usize, f64)> + '_ {
        match &self.terms[term] {
            TermDelta::Sparse(map) => TermIter::Sparse(map.iter()),
            TermDelta::Dense(values) => TermIter::Dense(values.iter().enumerate()),
        }
    }

    /// Whether the update changes nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.terms.iter().all(|term| match term {
            TermDelta::Sparse(map) => map.values().all(|flux| *flux == 0.0),
            TermDelta::Dense(values) => values.iter().all(|flux| *flux == 0.0),
        })
    }

    /// Term `term` as a dense plane of `len` pixels.
    #[must_use]
    pub fn dense(&self, term: usize, len: usize) -> Vec<f64> {
        if let Some(values) = self.as_dense(term, len) {
            return values.to_vec();
        }
        let mut plane = vec![0.0; len];
        for (index, flux) in self.term(term) {
            plane[index] = flux;
        }
        plane
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_promotes_at_threshold_and_merges_sparse_and_dense() {
        let len = 48; // threshold = 8
        let mut left = Delta::for_plane(1, len);
        for i in 0..8 {
            left.add(0, i * 2, 1.5);
        }
        assert!(left.as_dense(0, len).is_none());
        left.add(0, 17, 2.0);
        assert!(left.as_dense(0, len).is_some());
        assert_eq!(left.non_zero_count(0), 9);

        let mut sparse = Delta::for_plane(1, len);
        sparse.add(0, 2, -1.5);
        sparse.add(0, 19, 4.0);
        assert!(sparse.as_dense(0, len).is_none());

        // Sparse <- Dense and Dense <- Sparse produce identical updates.
        let mut s_into_d = left.clone();
        s_into_d.merge(&sparse);
        let mut d_into_s = sparse.clone();
        d_into_s.merge(&left);
        let mut reference = Delta::new(1);
        for i in 0..8 {
            reference.add(0, i * 2, 1.5);
        }
        reference.add(0, 17, 2.0);
        reference.add(0, 2, -1.5);
        reference.add(0, 19, 4.0);
        assert_eq!(s_into_d, reference);
        assert_eq!(d_into_s, reference);
        assert_eq!(s_into_d.non_zero_count(0), 9);

        let mut d_into_d = left.clone();
        d_into_d.merge(&left);
        assert_eq!(
            d_into_d.dense(0, len),
            left.dense(0, len)
                .into_iter()
                .map(|v| v * 2.0)
                .collect::<Vec<_>>()
        );

        let taken = d_into_s.take_dense(0).expect("promoted");
        assert_eq!(taken.len(), len);
        assert!(d_into_s.is_empty());
    }
}
