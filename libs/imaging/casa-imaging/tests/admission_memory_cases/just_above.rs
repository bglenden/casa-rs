// SPDX-License-Identifier: LGPL-3.0-or-later

//! Threshold probe finding the smallest admission ceiling where a cube runs
//! cleanly, bisecting when a step jumps past the wave window into `Residency::All`.

use super::*;

/// Run `request` on four workers just above what it needs, recording
/// breaches under `label`: the ceiling rises from 1 MiB by what each
/// refusal reports missing, and a third more, until the run completes, so
/// a cube runs in waves. A refused attempt keeps the law as a completed
/// one does. Each solved plane's terms are admitted as it finishes, and
/// such a refusal misses only the plane's terms, so the ceiling grows by
/// an eighth at least. If the coarse step jumps directly from refusal to
/// `Residency::All` (`planes_per_wave == None`), bisect `(last_refused, hi]`
/// down to 1 MiB so host allocator RSS differences (e.g. Linux glibc vs macOS)
/// cannot skip the waved regime. The completed run's planes per wave.
pub(super) fn just_above(
    breaches: &mut Vec<String>,
    label: &str,
    request: &ImagingRequest,
) -> Option<u32> {
    let mut memory = 1 << 20;
    let mut last_refused = None;
    let mut refusals = 0;
    let mut hi = loop {
        let tag = format!("{label} at {memory} bytes");
        eprintln!("{tag}");
        let measured = measure(request, 4, memory);
        breaches.extend(admission_breach(&tag, &measured));
        match &measured.outcome {
            Ok(outcome) => {
                if outcome.planes_per_wave.is_some() || last_refused.is_none() {
                    return outcome.planes_per_wave;
                }
                break memory;
            }
            Err(ApplicationDispatchError::Admission(Admission {
                required,
                available,
                ..
            })) => {
                last_refused = Some(memory);
                let gap = required - available;
                memory += (gap + gap.div_ceil(3)).max(memory / 8);
                refusals += 1;
                assert!(refusals < 48, "the ceiling converges");
            }
            Err(error) => panic!("only admission refuses a small ceiling: {error}"),
        }
    };
    let mut lo = last_refused.expect("checked above");
    let mut step = 0usize;
    while hi - lo > (1 << 20) {
        let mid = lo + (hi - lo) / 2;
        step += 1;
        let mut probe = request.clone();
        let mut name = request.imagename.as_os_str().to_os_string();
        name.push(format!("-b{step}"));
        probe.imagename = name.into();
        let tag = format!("{label} bisect at {mid} bytes");
        eprintln!("{tag}");
        let measured = measure(&probe, 4, mid);
        breaches.extend(admission_breach(&tag, &measured));
        match &measured.outcome {
            Ok(outcome) => {
                if outcome.planes_per_wave.is_some() {
                    return outcome.planes_per_wave;
                }
                hi = mid;
            }
            Err(ApplicationDispatchError::Admission(_)) => lo = mid,
            Err(error) => panic!("only admission refuses a small ceiling: {error}"),
        }
    }
    None
}
