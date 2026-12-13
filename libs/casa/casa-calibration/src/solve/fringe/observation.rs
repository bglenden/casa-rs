// SPDX-License-Identifier: LGPL-3.0-or-later
//! Feed independent MSv4 scan groups to the same fringe search and global fit.

use super::*;
use crate::solve::grouping::{all_antenna_ids, resolve_refants};
use crate::solve::observation_gain::{admit_msv2, read_groups, unrepresented_layout};
use crate::solve::observation_selection::GainObservationSelection;
use crate::solve::writer::{GainTableSpectrum, write_gain_table};
use crate::solve::{GainSolveCombine, GainSolveInterval, RefAntSelector, SelectedData};
use casa_observation::ObservationError;
use std::path::Path;

pub(crate) fn solve_msv4(
    path: &Path,
    request: &GainSolveRequest,
    controls: FringeControls,
    mode: CalibrationOutputMode,
    control: SolveControl<'_>,
) -> Result<GainSolveReport, GainSolveError> {
    crate::solve::validate_solve_interval(request.solve_interval)?;
    if request.combine != GainSolveCombine::default()
        || request.parang
        || !request.prior_calibration_tables.is_empty()
        || !matches!(
            request.solve_interval,
            GainSolveInterval::Infinite | GainSolveInterval::Seconds(_)
        )
        || matches!(request.refant, RefAntSelector::Unspecified)
    {
        return Err(ObservationError::Unsupported {
            what: "MSv4 fringefit requires refant, independent windows and scans, seconds or inf, no priors or parang. Use MSv2 for other modes (#2599)",
        }.into());
    }
    casa_ms::observation_io::with_calibration_observation(path, admit_msv2, |input| {
        control.check()?;
        let ms = input.subtables;
        let selection = GainObservationSelection::resolve_msv4_field_scan_spw(
            &input,
            &request.selection,
            "MSv4 fringefit supports field, scan and whole spectral windows (#2599)",
        )?;
        let cat = input.observation.catalogue();
        let budget = input
            .available_bytes
            .saturating_sub(selection.retained_bytes());
        if let Some(what) = unrepresented_layout(cat, input.partitions, budget, &selection)? {
            return Err(ObservationError::Unsupported { what }.into());
        }
        let mut windows = BTreeMap::new();
        for (part, stored) in cat.partitions.iter().zip(input.partitions) {
            if !selection.holds_partition(part, stored) {
                continue;
            }
            if part.data_group("model").is_some() {
                return Err(ObservationError::Unsupported {
                    what: "MSv4 fringefit with a stored model requires MSv2 (#2599)",
                }
                .into());
            }
            let channels = (0..part.frequencies_hz.len()).collect::<Vec<_>>();
            windows.insert(
                stored.data_description as i32,
                window(
                    stored.window as i32,
                    &part.frequencies_hz,
                    &channels,
                    part.correlations.len() == 1,
                )?,
            );
        }
        let antennas = all_antenna_ids(ms)?;
        let references = resolve_refants(ms, &request.refant)?;
        let refant_id = *references
            .first()
            .ok_or_else(|| error("No valid reference antenna supplied"))?;
        let mut solved = SolvedGains {
            rows: Vec::new(),
            refant_id,
            attempted_spw_ids: BTreeSet::new(),
            channel_selections: BTreeMap::new(),
            selected_data: SelectedData::default(),
            solve_stats: Default::default(),
        };
        let fit = GroupFit {
            controls,
            solve_mode: GainSolveMode::AmplitudePhase,
            active_phase: true,
            control,
        };
        let selected = read_groups(
            &input,
            budget,
            group_options(request, None, false),
            false,
            &selection,
            control,
            |group| -> Result<(), GainSolveError> {
                control.check()?;
                let rows = solve_group(
                    &group,
                    &windows,
                    &antennas,
                    references.iter().copied(),
                    None,
                    request.min_snr,
                    fit,
                )?;
                if !rows.is_empty() {
                    solved.attempted_spw_ids.insert(group.spw_id);
                    solved.rows.extend(rows);
                }
                Ok(())
            },
        )?;
        solved.selected_data = selected.finish(ms)?;
        reference::connect_intervals(
            ms,
            &mut solved.rows,
            antennas.len(),
            references.into_iter(),
            matches!(
                request.refant,
                RefAntSelector::Expression { strict: true, .. }
            ),
            control,
        )?;
        write_gain_table(
            ms,
            path.display().to_string(),
            request,
            &solved,
            (mode, control),
            "Fringe Jones",
            GainTableSpectrum::Collapsed,
        )
    })?
}
