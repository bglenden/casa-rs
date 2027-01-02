// SPDX-License-Identifier: LGPL-3.0-or-later
//! A new MeasurementSet v2 planned from observations, then written:
//! subtables from the merged catalogue, and one MAIN row per acquisition
//! (input after input: MSv2 inputs with padding omitted stream in exact
//! physical MAIN row order `0..N` matching CASA `concat(timesort=False)`,
//! while MSv4 inputs and flagged-padding writes iterate output partitions in
//! time and baseline order).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use casa_core::measures::EpochRef;
use casa_core::measures::direction::DirectionRef;
use casa_observation::{Catalogue, ObservationError, Roles, VisibilityUnits};
use casa_tables::table_quantum::TableQuantumDesc;

use super::combine::{self, Combined};
use super::inputs::Input;
use super::memory::{
    Ledger, MemoryCharges, catalogue_bytes, combined_bytes, history_bytes, merge_bound,
    subtables_bytes, written_bound,
};
use super::msv2_pointing::{self, Pointed};
use super::msv2_rows::{MainRows, Occupancy, RowStates, StateIds};
use super::pointing_plan::{self, PointingPlan};
use super::replace::{Replacement, Stage};
use super::{
    CreationInput, CreationOptions, CreationReport, Destination, HistoryRow, Loss, PaddingRows,
    direct_msv2, lockstep, losses, msv2_ephemeris, msv2_tables, occupancy, writing,
};
use crate::MeasurementSet;
use crate::OptionalMainColumn;
use crate::observation_io::update::{request_error, storage};
use crate::write_session::MeasurementSetWritePlan;

/// A new MeasurementSet v2 planned from observations, checked before
/// anything is written ([`CreationPlan::new`]) and then written
/// ([`CreationPlan::write`]).
///
/// The inputs' catalogues are merged as CASA's `concat` merges
/// MeasurementSets' subtables (`casa_observation::merge`), their scans
/// offset as it offsets them, and their partitions combined by the key the
/// MSv2 reader partitions rows by; a combined partition's inputs must not
/// acquire one time and baseline twice. The selected data groups
/// ([`CreationOptions::data_groups`], by default each input's active groups) become
/// `DATA` (`base`), `CORRECTED_DATA` (`corrected`) and `MODEL_DATA`
/// (`model`), sharing the first group's flags, weights and UVW; an input
/// without `corrected` is written from its `base`, and one without `model`
/// with CASA's initial model. Every grid cell of one input becomes one
/// row; padding becomes a row whose every `FLAG` is set, with NaN data,
/// weights and `UVW`, the grid's interval, no exposure and `FLAG_ROW` false
/// (its flags already exclude it). With
/// [`PaddingRows::Omitted`], which partitions combined from several inputs
/// need, padding becomes no row. `WEIGHT` is the input's times its
/// [`CreationInput::weight_scale`]. An MSv2's stored `SIGMA` is divided by
/// the scale's square root, and its weight and sigma spectra are preserved
/// with the same respective scaling. When the input supplies no sigma
/// (MSv4), it is derived from weights and declared as
/// [`Loss::SigmaDerived`]. MSv2 row flags and element flags remain separate.
/// Names
/// are the inputs': an
/// MSv4 converted from an MSv2 holds XRADIO's suffixed names
/// (`NAME_FIELDID`, `NAME_STATION`, ...), so a round trip renames.
///
/// A MeasurementSet's row count is fixed before its rows are written. With
/// padding omitted it is the acquisitions, which only the weights record,
/// so the plan reads them to count; otherwise it is the grids' cells.
pub struct CreationPlan {
    intervals: BTreeMap<String, super::AveragedIntervals>,
    inputs: Vec<Input>,
    pointing: Vec<PointingPlan>,
    combined: Combined,
    /// Each data column, and the units it declares.
    columns: Vec<(OptionalMainColumn, Option<String>)>,
    losses: Vec<Loss>,
    occupancy: Occupancy,
    output: Catalogue,
    /// MAIN's write plan, within the memory admitted.
    main: MeasurementSetWritePlan,
    charges: MemoryCharges,
    /// What writing takes from the options: the `HISTORY` rows, the
    /// padding policy and the batch budget.
    history: Vec<HistoryRow>,
    padding: PaddingRows,
    batch_bytes: usize,
    direct_buffer_bytes: usize,
    /// The date the ephemeris tables written state.
    creation_date: String,
    publication: Publication,
}

/// How the planned MeasurementSet is published.
enum Publication {
    /// Renamed from its staging directory to a new path.
    New(PathBuf),
    /// Exchanged with the MeasurementSet it replaces, whose lock the plan
    /// holds.
    Replace(Box<Replacement>),
}

impl CreationPlan {
    /// Open `inputs` and plan the MeasurementSet created from them at
    /// `destination`, in input order, reading what the plan must know before
    /// writing: each input's losses, its pointing, its grids and, with
    /// padding omitted, its acquisitions. A [`Destination::Replace`]
    /// destination is locked first. What making the plan holds, and what
    /// writing it will hold, are admitted against
    /// [`CreationOptions::memory_bytes`] before they are allocated
    /// ([`Self::charges`]).
    ///
    /// # Errors
    ///
    /// Nothing is written by a plan. Memory beyond
    /// [`CreationOptions::memory_bytes`], or a batch of
    /// [`CreationOptions::batch_bytes`] that cannot hold one integration of
    /// every selected group ([`ObservationError::OverBudget`]). An existing
    /// path for a
    /// [`Destination::New`], or for a [`Destination::Replace`] no
    /// MeasurementSet, one another process holds for writing, or a
    /// filesystem that cannot exchange directories. A weight scale that is
    /// not finite and positive, no input, or padding flagged where
    /// partitions combine ([`ObservationError::InvalidRequest`]); a loss not
    /// accepted
    /// ([`ObservationError::InvalidRequest`]); fields whose direction is a
    /// polynomial in time, fields that follow an ephemeris in a combination
    /// of several inputs, or an ephemeris whose samples are not evenly
    /// spaced or whose radial velocities are not geocentric; a data group
    /// without an MSv2 column, or selected twice; times in another scale
    /// than UTC; feeds other than 0; a window without channels; fields in
    /// another frame than J2000; a scan without a casacore number; feeds
    /// whose receptors differ; a correlation product the feeds cannot name
    /// (a Stokes product, or a receptor they lack); one column's groups in
    /// different units; what the merge and the combination refuse; a time
    /// and baseline two inputs both acquire, or two fields or scans at one
    /// time, or two intervals, of a combined partition; inputs with nothing
    /// to write. Weights that vary over channels (an MSv2 `WEIGHT` holds one
    /// per correlation), refused here when padding is omitted and otherwise
    /// when writing reaches them. Any error opening or reading an input.
    pub fn new(
        inputs: &[CreationInput],
        options: &CreationOptions,
        destination: Destination,
    ) -> Result<Self, ObservationError> {
        Self::with_intervals(inputs, options, destination, BTreeMap::new())
    }

    /// Plan an MSv2 export from a temporary MSv4 processing set, carrying
    /// the original per-acquisition intervals of mixed datasets by name.
    ///
    /// # Errors
    /// As for [`Self::new`]. Overrides require one input with padding
    /// omitted and must identify datasets in that input.
    pub fn from_transform_stage(
        stage: &Path,
        options: &CreationOptions,
        output: &Path,
        intervals: BTreeMap<String, super::AveragedIntervals>,
    ) -> Result<Self, ObservationError> {
        Self::with_intervals(
            &[CreationInput::new(stage)],
            options,
            Destination::New(output.to_owned()),
            intervals,
        )
    }

    fn with_intervals(
        inputs: &[CreationInput],
        options: &CreationOptions,
        destination: Destination,
        intervals: BTreeMap<String, super::AveragedIntervals>,
    ) -> Result<Self, ObservationError> {
        let publication = prepare_publication(inputs, options, destination)?;
        let mut ledger = Ledger::new(options.memory_bytes);
        // The plan keeps a copy of the HISTORY rows to write.
        ledger.admit("the HISTORY rows", history_bytes(&options.history))?;
        let inputs = inputs
            .iter()
            .map(|input| Input::open(input, &mut ledger))
            .collect::<Result<Vec<_>, _>>()?;
        admit_intervals(&inputs, options.padding, &intervals, &mut ledger)?;
        let groups = selected_groups(&inputs, options.data_groups.as_deref())?;
        let names = groups
            .iter()
            .map(|group| column(group))
            .collect::<Result<Vec<_>, _>>()?;
        let (mut found, pointing) = scan_inputs(&inputs, &groups, options, &mut ledger)?;
        if pointing
            .first()
            .is_some_and(PointingPlan::empty_optional_schema)
            && pointing.iter().any(|plan| plan.gathered().0 > 0)
        {
            return Err(request_error(
                "appending POINTING rows to a table with optional columns is outside #939",
            ));
        }
        // One POINTING holds one frame: the inputs' must agree.
        let mut frames = pointing.iter().filter_map(PointingPlan::frame);
        if let Some(first) = frames.next()
            && frames.any(|frame| frame != first)
        {
            return Err(ObservationError::Unsupported {
                what: "writing MSv2 pointing of inputs in different frames",
            });
        }
        super::msv2_ancillary::plan(&inputs, &mut found, &mut ledger)?;
        found.sort();
        found.dedup();
        losses::refuse_unaccepted(&found, &options.accept)?;
        for input in &inputs {
            refuse_unwritable(input.observation().catalogue(), true)?;
        }
        // A conversion writes the ephemerides its fields follow (#942);
        // combining them, as concat merges ephemeris tables, is not done.
        if inputs.len() > 1
            && inputs.iter().any(|input| {
                let catalogue = input.observation().catalogue();
                catalogue
                    .fields
                    .iter()
                    .any(|field| field.ephemeris.is_some())
            })
        {
            return Err(ObservationError::Unsupported {
                what: "combining fields that follow an ephemeris from several inputs",
            });
        }
        let catalogues_bytes = inputs.iter().fold(0usize, |total, input| {
            total.saturating_add(catalogue_bytes(input.observation().catalogue()))
        });
        let merging =
            merge_bound(catalogues_bytes).saturating_add(combine::observation_order_bytes(&inputs));
        ledger.admit("merging the catalogues", merging)?;
        let combined = combine::combine(&inputs, &groups, &options.tolerance)?;
        ledger.trim("the merged catalogue", merging, combined_bytes(&combined))?;
        if options.padding == PaddingRows::Flagged
            && combined
                .contributors
                .iter()
                .any(|contributors| contributors.len() > 1)
        {
            return Err(request_error(
                "partitions combined from several inputs are written with padding omitted \
                 (PaddingRows::Omitted): a padded row of one input could fall on an \
                 acquisition of another",
            ));
        }
        refuse_unwritable(&combined.catalogue, true)?;
        found.extend(combined.losses.iter().cloned());
        found.extend(msv2_ephemeris::filled_rows(&combined.catalogue));
        found.extend(
            msv2_ephemeris::followed(&combined.catalogue)
                .0
                .into_iter()
                .filter_map(|ephemeris| losses::extrapolated(ephemeris)),
        );
        let grids = occupancy::grids(&inputs, &combined, options.padding, &mut ledger, &intervals)?;
        // What writing the subtables defaults or leaves out, found by writing
        // them in memory, and where they put each partition; the catalogue
        // read back from them stays.
        let promised = written_bound(&combined);
        ledger.admit("the written catalogue", promised)?;
        let rehearsing = subtables_bytes(&combined.catalogue);
        let msv2_tables::Rehearsal {
            layout,
            losses: rehearsed,
            read_back,
        } = ledger.during("the subtables rehearsed", rehearsing, |_| {
            msv2_tables::rehearse(&combined.catalogue, &grids.spans, &combined.intents)
        })?;
        found.extend(rehearsed);
        found.sort();
        found.dedup();
        losses::refuse_unaccepted(&found, &options.accept)?;
        if names.len() != combined.units.len() {
            return Err(request_error(
                "selected data columns do not match combined visibility units",
            ));
        }
        let mut columns: Vec<(OptionalMainColumn, Option<String>)> = names
            .into_iter()
            .zip(&combined.units)
            .map(|(name, units)| (name, unit(units)))
            .collect();
        for column in [
            OptionalMainColumn::WeightSpectrum,
            OptionalMainColumn::SigmaSpectrum,
        ] {
            if inputs.iter().filter_map(Input::msv2).any(|input| {
                input
                    .measurement_set()
                    .main_table()
                    .schema()
                    .is_some_and(|schema| schema.contains_column(column.name()))
            }) {
                columns.push((column, None));
            }
        }
        let output = written(&combined, &layout, read_back)?;
        ledger.trim("the written catalogue", promised, catalogue_bytes(&output))?;
        let occupancy = grids.occupancy(
            &inputs,
            &combined,
            (options.padding, options.batch_bytes),
            &mut ledger,
        )?;
        let total_rows = occupancy
            .rows
            .iter()
            .try_fold(0usize, |total, &rows| total.checked_add(rows))
            .ok_or_else(|| request_error("planned MSv2 row count overflows usize"))?;
        if total_rows == 0 {
            return Err(request_error(
                "the inputs hold nothing to write as an MSv2 row",
            ));
        }
        let data_columns: Vec<&'static str> =
            columns.iter().map(|(column, _)| column.name()).collect();
        let writing = writing::admit(
            &mut ledger,
            (&inputs, &combined, &pointing),
            (&data_columns, &occupancy, &options.history, options.padding),
            options.batch_bytes,
        )?;
        Ok(Self {
            intervals,
            inputs,
            pointing,
            combined,
            columns,
            losses: found,
            occupancy,
            output,
            main: writing.plan,
            charges: writing.charges,
            history: options.history.clone(),
            padding: options.padding,
            batch_bytes: options.batch_bytes,
            direct_buffer_bytes: writing.direct_buffer_bytes,
            creation_date: options.creation_date.clone(),
            publication,
        })
    }

    /// The memory the plan admitted against
    /// [`CreationOptions::memory_bytes`]: what it keeps, the most making it
    /// held, and what writing it will hold.
    #[must_use]
    pub fn charges(&self) -> MemoryCharges {
        self.charges
    }

    /// Every loss the MeasurementSet takes, all accepted, found before
    /// anything is written.
    #[must_use]
    pub fn losses(&self) -> &[Loss] {
        &self.losses
    }

    /// What reopening the MeasurementSet written gives, entity by entity:
    /// the merged antennas, fields, sources, states, processors and
    /// observing sessions, the windows a partition uses, the output's scans,
    /// and its partitions in the MSv2 reader's order with the states and
    /// feeds their rows are written with and their UVW frame as MAIN labels
    /// it. Each entity is read back from the subtables the plan wrote in
    /// memory, so a member written as MSv2's default ([`Loss::Defaulted`])
    /// reads as that default, and an MSv4 input's intents as the `STATE`
    /// rows written for them.
    #[must_use]
    pub fn output(&self) -> &Catalogue {
        &self.output
    }

    /// Entities the merge appended because a predicate lacked what it
    /// needs, each said once.
    #[must_use]
    pub fn notices(&self) -> &[String] {
        &self.combined.notices
    }

    /// Write the planned MeasurementSet, by one thread, in a staging
    /// directory beside its destination, then publish it: renamed into a
    /// new path, or exchanged with the MeasurementSet it replaces, which is
    /// then deleted. No input is written, except a replaced one, whose
    /// directory then holds the new MeasurementSet.
    ///
    /// # Errors
    ///
    /// A destination that appeared or changed since the plan was made.
    /// Weights that vary over channels, when padding was not omitted. Then
    /// any error reading an input or writing the MeasurementSet, which then
    /// is not published: the stage is removed, and a replaced
    /// MeasurementSet is as it was.
    pub fn write(self) -> Result<CreationReport, ObservationError> {
        let stage = match &self.publication {
            Publication::New(path) => Stage::reserve(path, "casa-rs-creating")?,
            Publication::Replace(replacing) => {
                Stage::reserve(replacing.path(), "casa-rs-replacing")?
            }
        };
        let created = self.create(stage.path());
        let Self {
            inputs,
            publication,
            losses,
            ..
        } = self;
        // The inputs' read handles go first: a replaced MeasurementSet's
        // directory is exchanged and deleted.
        drop(inputs);
        let report = match created {
            Ok(report) => report,
            Err(error) => {
                // The stage, which the plan reserved, is the only output.
                stage.remove();
                return Err(error);
            }
        };
        match publication {
            Publication::New(path) => match stage.publish_new(&path) {
                Ok(()) => {
                    stage.release();
                    Ok(CreationReport { losses, ..report })
                }
                Err(error) => {
                    stage.remove();
                    Err(error)
                }
            },
            Publication::Replace(replacing) => {
                replacing
                    .publish_stage(stage)
                    .map(|leftover| CreationReport {
                        losses,
                        leftover,
                        ..report
                    })
            }
        }
    }

    /// Create the MeasurementSet at `staging`: its subtables, then MAIN's
    /// rows from a lockstep read of every input partition.
    fn create(&self, staging: &Path) -> Result<CreationReport, ObservationError> {
        if self.inputs.len() != self.pointing.len() || self.inputs.len() != self.combined.rows.len()
        {
            return Err(request_error(
                "creation plan inputs, pointing plans, and row maps are out of sync",
            ));
        }
        let catalogue = &self.combined.catalogue;
        let optional: Vec<OptionalMainColumn> =
            self.columns.iter().map(|(column, _)| *column).collect();
        let builder = msv2_tables::builder(catalogue, &optional);
        let mut ms = MeasurementSet::create(staging, builder).map_err(storage)?;
        for (column, unit) in &self.columns {
            if let Some(unit) = unit {
                TableQuantumDesc::with_unit(column.name(), unit)
                    .write(ms.main_table_mut())
                    .map_err(storage)?;
            }
        }
        let (layout, _) = msv2_tables::populate(
            &mut ms,
            catalogue,
            &self.occupancy.spans,
            &self.combined.intents,
        )?;
        super::msv2_feed::preserve(&mut ms, &self.inputs, &self.combined, &layout)?;
        super::msv2_ancillary::write(&mut ms, staging, &self.inputs, &self.combined, &layout)?;
        msv2_ephemeris::mark_fields(&mut ms, catalogue)?;
        let pointed: Vec<Pointed<'_>> = self
            .inputs
            .iter()
            .zip(&self.pointing)
            .zip(&self.combined.rows)
            .map(|((input, plan), map)| Pointed {
                observation: input.observation(),
                msv2: input.msv2(),
                plan,
                antennas: &map.antennas,
            })
            .collect();
        let generated_pointing = msv2_pointing::write(&mut ms, &pointed)?;
        // CASA starts from the first input's SOURCE, including its virtual
        // model pointers. The retained records are carried by SourceRecord.
        if let Some(source) = self
            .inputs
            .first()
            .and_then(Input::msv2)
            .and_then(|input| input.measurement_set().subtable(crate::SubtableId::Source))
            && let Some(output) = ms.subtable_mut(crate::SubtableId::Source)
        {
            for field in source.keywords().fields().iter().filter(|field| {
                field.name.starts_with("definedmodel_field_") || field.name.starts_with("model_")
            }) {
                output
                    .keywords_mut()
                    .upsert(field.name.clone(), field.value.clone());
            }
        }
        super::msv2_identity::history(&mut ms, &self.history)?;
        let (spectra, data): (Vec<_>, Vec<_>) = optional
            .iter()
            .map(|column| column.name())
            .partition(|name| name.ends_with("_SPECTRUM"));
        let writer = super::Msv2MainWriter::start(staging, self.main.clone())?;
        let mut main = MainRows::start(
            writer,
            catalogue,
            (data, spectra),
            &self.occupancy,
            layout,
            self.padding,
        )?;
        let mut report = CreationReport::default();
        let mut row_states = RowStates::default();
        let mut stored = super::stored_weights::StoredWeights::default();
        for (input, map) in self.inputs.iter().zip(&self.combined.rows) {
            if let Some(msv2) = input.msv2()
                && self.padding == PaddingRows::Omitted
            {
                let read = direct_msv2::stream_input(
                    msv2,
                    map,
                    &mut main,
                    (self.batch_bytes, self.direct_buffer_bytes),
                )?;
                add_report_counts(
                    &mut report,
                    msv2.catalogue().partitions.len(),
                    read.batches,
                    read.samples,
                )?;
                continue;
            }
            let observation = input.observation();
            let mut ids = observation.catalogue().partition_ids();
            if map.partitions.len() < ids.len() {
                return Err(request_error(
                    "input row map has fewer placements than partitions",
                ));
            }
            ids.sort_by_key(|id| map.partitions[id.0 as usize].output);
            for id in ids {
                let placement = map.partitions.get(id.0 as usize).ok_or_else(|| {
                    request_error(format!("missing placement for partition {}", id.0))
                })?;
                let first_group = placement.groups.first().ok_or_else(|| {
                    request_error(format!("partition {} selects no data group", id.0))
                })?;
                let per_row = match (&placement.state, input.msv2()) {
                    (StateIds::PerRow(_), Some(msv2)) => Some(msv2),
                    _ => None,
                };
                let mut timing = input
                    .dataset(id)
                    .and_then(|name| self.intervals.get(name))
                    .map(super::AveragedIntervals::reader)
                    .transpose()?;
                row_states.restart();
                let read = lockstep::read(
                    observation,
                    id,
                    &placement.groups,
                    Roles::ALL,
                    (self.batch_bytes, None),
                    |batches| {
                        let states = per_row
                            .map(|msv2| row_states.of(msv2, id, &batches[0]))
                            .transpose()?;
                        let original = if let Some(source) = input.msv2() {
                            let weight_column = observation
                                .catalogue()
                                .partition(id)
                                .data_group(first_group)
                                .map_or("WEIGHT", |(_, group)| group.weights.as_str());
                            stored.read(source, &batches[0], weight_column)?;
                            Some(&stored)
                        } else {
                            None
                        };
                        main.push(map, batches, states, original, timing.as_mut())
                    },
                )?;
                if let Some(reader) = timing {
                    reader.finish()?;
                }
                add_report_counts(&mut report, 1, read.batches, read.samples)?;
            }
        }
        let finished = main.finish(&mut ms, generated_pointing.subtables());
        generated_pointing.check()?;
        report.rows = finished?;
        drop(generated_pointing);
        msv2_ephemeris::write_tables(staging, catalogue, &self.creation_date)?;
        Ok(report)
    }
}

fn prepare_publication(
    inputs: &[CreationInput],
    options: &CreationOptions,
    destination: Destination,
) -> Result<Publication, ObservationError> {
    if inputs.is_empty() {
        return Err(request_error("a MeasurementSet is created from an input"));
    }
    for entry in &options.history {
        if !entry.time_s.is_finite() {
            return Err(request_error("HISTORY TIME is not finite"));
        }
    }
    match destination {
        Destination::New(path) => {
            let path = super::replace::clean_destination(&path)?;
            if path.symlink_metadata().is_ok() {
                return Err(request_error(format!(
                    "{} already exists; a new MeasurementSet is created at a free path",
                    path.display()
                )));
            }
            Ok(Publication::New(path))
        }
        Destination::Replace(path) => {
            let path = super::replace::clean_destination(&path)?;
            let is_link = path
                .symlink_metadata()
                .is_ok_and(|meta| meta.file_type().is_symlink());
            // A plan writes an MSv2, so it replaces only an MSv2 (symlinks
            // are rejected as links by Replacement::hold).
            if !is_link && crate::observation_io::is_msv4_store(&path) {
                return Err(request_error(format!(
                    "{} is an MSv4, which a MeasurementSet v2 cannot replace",
                    path.display()
                )));
            }
            Ok(Publication::Replace(Box::new(Replacement::hold(&path)?)))
        }
    }
}

fn admit_intervals(
    inputs: &[Input],
    padding: PaddingRows,
    intervals: &BTreeMap<String, super::AveragedIntervals>,
    ledger: &mut Ledger,
) -> Result<(), ObservationError> {
    if intervals.is_empty() {
        return Ok(());
    }
    let datasets: BTreeSet<&str> = inputs
        .first()
        .map(|input| {
            input
                .observation()
                .catalogue()
                .partition_ids()
                .into_iter()
                .filter_map(|id| input.dataset(id))
                .collect()
        })
        .unwrap_or_default();
    if inputs.len() != 1
        || padding != PaddingRows::Omitted
        || !intervals
            .keys()
            .all(|name| datasets.contains(name.as_str()))
    {
        return Err(request_error(
            "averaged intervals require matching staged datasets and padding omitted",
        ));
    }
    let retained = interval_storage_bytes(intervals);
    ledger.admit(
        "averaged intervals",
        retained.saturating_add(super::averaged::BUFFER),
    )
}

fn add_report_counts(
    report: &mut CreationReport,
    partitions: usize,
    batches: usize,
    samples: usize,
) -> Result<(), ObservationError> {
    report.partitions = report
        .partitions
        .checked_add(partitions)
        .ok_or_else(|| request_error("creation report partition count overflows usize"))?;
    report.batches = report
        .batches
        .checked_add(batches)
        .ok_or_else(|| request_error("creation report batch count overflows usize"))?;
    report.samples = report
        .samples
        .checked_add(samples)
        .ok_or_else(|| request_error("creation report sample count overflows usize"))?;
    Ok(())
}

fn interval_storage_bytes(intervals: &BTreeMap<String, super::AveragedIntervals>) -> usize {
    intervals.iter().fold(0usize, |total, (name, timing)| {
        // Include room for partially occupied tree nodes.
        total.saturating_add(
            name.capacity()
                .saturating_add(timing.path.as_os_str().len())
                .saturating_add(size_of::<(String, super::AveragedIntervals)>().saturating_mul(3)),
        )
    })
}

fn scan_inputs(
    inputs: &[Input],
    groups: &[String],
    options: &CreationOptions,
    ledger: &mut Ledger,
) -> Result<(Vec<Loss>, Vec<PointingPlan>), ObservationError> {
    let mut found = Vec::new();
    let mut pointing = Vec::with_capacity(inputs.len());
    for (index, input) in inputs.iter().enumerate() {
        let (path, observation) = (&input.path, input.observation());
        let catalogue = observation.catalogue();
        if let Some(msv2) = input.msv2() {
            let scans = losses::msv2_scan_bytes(msv2);
            found.extend(ledger.during("an input's loss scans", scans, |_| {
                losses::inventory_msv2(path, msv2, groups, losses::Store::Msv2)
            })?);
        } else {
            let scans = losses::msv4_scan_bytes(path);
            found.extend(ledger.during("an input's loss scans", scans, |_| {
                losses::inventory(path, catalogue, groups, losses::Store::Msv2)
            })?);
        }
        let (plan, lost) = if let Some(msv2) = input.msv2()
            && (options.copy_pointing || index == 0)
        {
            (
                PointingPlan::preserve_msv2(msv2, index == 0, options.copy_pointing)?,
                Vec::new(),
            )
        } else if options.copy_pointing {
            let scan = pointing_plan::planning_bytes(path, observation, options.batch_bytes)?;
            ledger.during("an input's pointing scan", scan, |_| {
                pointing_plan::plan(path, observation, losses::Store::Msv2, options.batch_bytes)
            })?
        } else {
            (PointingPlan::default(), Vec::new())
        };
        found.extend(lost);
        pointing.push(plan);
    }
    Ok((found, pointing))
}

/// The data groups to write: `requested`, or each input's active groups,
/// `base` first.
fn selected_groups(
    inputs: &[Input],
    requested: Option<&[String]>,
) -> Result<Vec<String>, ObservationError> {
    let groups: Vec<String> = match requested {
        Some(requested) => requested.to_vec(),
        None => losses::default_groups(
            inputs
                .iter()
                .map(|input| input.observation().catalogue().as_ref()),
        ),
    };
    if groups.first().map(String::as_str) != Some("base") {
        return Err(request_error(
            "a MeasurementSet is written with the base data group first",
        ));
    }
    if let Some(group) = groups
        .iter()
        .enumerate()
        .find_map(|(index, group)| groups[..index].contains(group).then_some(group))
    {
        return Err(request_error(format!(
            "data group {group} is selected twice"
        )));
    }
    Ok(groups)
}

/// The MSv2 column of a data group, as XRADIO's converter names them.
fn column(group: &str) -> Result<OptionalMainColumn, ObservationError> {
    match group {
        "base" => Ok(OptionalMainColumn::Data),
        "corrected" => Ok(OptionalMainColumn::CorrectedData),
        "model" => Ok(OptionalMainColumn::ModelData),
        other => Err(request_error(format!(
            "data group {other} has no MSv2 column: base (DATA), corrected \
             (CORRECTED_DATA) and model (MODEL_DATA) have"
        ))),
    }
}

/// The `QuantumUnits` a column of `units` declares: none for undeclared
/// units, as CASA's `DATA` declares none.
fn unit(units: &VisibilityUnits) -> Option<String> {
    match units {
        VisibilityUnits::Undeclared => None,
        VisibilityUnits::Jansky => Some("Jy".to_string()),
        VisibilityUnits::Declared(unit) => Some(unit.clone()),
    }
}

/// Refuse what the MSv2 written cannot say: another time scale than UTC
/// (`TIME` is written with the MeasurementSet's default reference), a feed
/// other than the one `FEED` row per antenna the writer writes, a window
/// without channels, a field in another frame than J2000, what its
/// subtables cannot say ([`msv2_tables::refuse_unwritable`]) and an
/// ephemeris its table cannot hold ([`msv2_ephemeris::refuse_unwritable`]).
fn refuse_unwritable(catalogue: &Catalogue, preserve_scans: bool) -> Result<(), ObservationError> {
    if catalogue
        .fields
        .iter()
        .any(|field| field.phase_centre.refer() != DirectionRef::J2000)
    {
        return Err(ObservationError::Unsupported {
            what: "writing MSv2 fields in another frame than J2000",
        });
    }
    for entry in &catalogue.partitions {
        if entry.frequencies_hz.is_empty() {
            return Err(ObservationError::Unsupported {
                what: "writing an MSv2 spectral window without channels",
            });
        }
        if entry.time_scale != EpochRef::UTC {
            return Err(ObservationError::Unsupported {
                what: "writing MSv2 times in another scale than UTC",
            });
        }
        if entry.feeds.is_some_and(|feeds| feeds != [0, 0]) {
            return Err(ObservationError::Unsupported {
                what: "writing MSv2 rows of feeds other than 0",
            });
        }
    }
    msv2_tables::refuse_unwritable(catalogue, preserve_scans)?;
    msv2_ephemeris::refuse_unwritable(catalogue)
}

/// What reopening the written MeasurementSet gives of `combined`, whose
/// subtables `layout` places and read back as `subtables` with MAIN's
/// `uvw_frame`: every entity as the adapter reads it from the subtables
/// written (the members written as MSv2's defaults, and the states written
/// for intents, included); each partition naming the `SPECTRAL_WINDOW` row
/// and the states and feeds its rows are written with, its data groups' UVW
/// in the frame MAIN's keywords give, in the order the MSv2 reader keys
/// them (data description, `OBS_MODE`, observation).
fn written(
    combined: &Combined,
    layout: &msv2_tables::Layout,
    (subtables, uvw_frame): (Catalogue, casa_observation::UvwFrame),
) -> Result<Catalogue, ObservationError> {
    let mut catalogue = Catalogue {
        scans: combined.catalogue.scans.clone(),
        partitions: combined.catalogue.partitions.clone(),
        ..subtables
    };
    if catalogue.fields.len() != combined.catalogue.fields.len() {
        return Err(request_error(
            "rehearsed FIELD count does not match merged catalogue",
        ));
    }
    let count = catalogue.partitions.len();
    if layout.spectral_window.len() != count
        || layout.data_description.len() != count
        || layout.intent_states.len() != count
        || combined.contributors.len() != count
        || combined.modes.len() != count
    {
        return Err(request_error(
            "rehearsed partition layout does not match combined partitions",
        ));
    }
    // The ephemerides fields follow are written as tables of their own
    // beside the subtables rehearsed (`msv2_ephemeris`).
    for (field, merged) in catalogue.fields.iter_mut().zip(&combined.catalogue.fields) {
        field.ephemeris.clone_from(&merged.ephemeris);
    }
    for (output, entry) in catalogue.partitions.iter_mut().enumerate() {
        let window_row = u32::try_from(layout.spectral_window[output]).map_err(|_| {
            request_error(format!(
                "invalid written SPECTRAL_WINDOW row {} for partition {output}",
                layout.spectral_window[output]
            ))
        })?;
        entry.window = casa_observation::WindowId(window_row);
        // Every row is written with feeds 0, which `refuse_unwritable` has
        // checked an MSv2 input states.
        entry.feeds = Some([0, 0]);
        for group in &mut entry.data_groups {
            group.uvw_frame = uvw_frame;
        }
        let mut states: Vec<casa_observation::StateId> = Vec::new();
        for &(input, id) in &combined.contributors[output] {
            let placement = combined
                .rows
                .get(input)
                .and_then(|row| row.partitions.get(id.0 as usize))
                .ok_or_else(|| {
                    request_error(format!(
                        "contributor ({input}, {}) missing from combined row maps",
                        id.0
                    ))
                })?;
            match &placement.state {
                StateIds::One(state) => {
                    if let Ok(state) = u32::try_from(*state) {
                        states.push(casa_observation::StateId(state));
                    }
                }
                StateIds::Intents => {
                    if let Some(state) = layout.intent_states[output]
                        && let Ok(state) = u32::try_from(state)
                    {
                        states.push(casa_observation::StateId(state));
                    }
                }
                StateIds::PerRow(row_states) => {
                    for &state in row_states {
                        if let Ok(state) = u32::try_from(state) {
                            states.push(casa_observation::StateId(state));
                        }
                    }
                }
            }
        }
        states.sort_unstable();
        states.dedup();
        entry.states = states;
    }
    let mut order: Vec<usize> = (0..count).collect();
    order.sort_by(|a, b| {
        (
            layout.data_description[*a],
            &combined.modes[*a],
            catalogue.partitions[*a].observation,
        )
            .cmp(&(
                layout.data_description[*b],
                &combined.modes[*b],
                catalogue.partitions[*b].observation,
            ))
    });
    let mut slots: Vec<Option<_>> = std::mem::take(&mut catalogue.partitions)
        .into_iter()
        .map(Some)
        .collect();
    catalogue.partitions = order
        .into_iter()
        .map(|index| {
            slots[index]
                .take()
                .ok_or_else(|| request_error("duplicate partition index during output ordering"))
        })
        .collect::<Result<_, _>>()?;
    Ok(catalogue)
}

/// An in-memory MeasurementSet holding no rows and the subtables an MSv2
/// converted from `observation` would hold, and the `SPECTRAL_WINDOW` and
/// `DATA_DESCRIPTION` rows of each partition: the namespace a calibration
/// table solved on an MSv4 store persists. Antennas, fields and sessions
/// keep their catalogue order.
///
/// # Errors
///
/// As [`CreationPlan::new`] for what an MSv2's subtables cannot say.
#[cfg(feature = "msv4")]
pub(crate) fn catalogue_subtables(
    observation: &dyn casa_observation::Observation,
) -> Result<(MeasurementSet, Vec<(i32, i32)>), ObservationError> {
    build_catalogue_subtables(observation, true)
}

/// A prescribed caltable has no scan identity. Its direction columns need
/// physical directions; the persisted table carries no moving-field link.
#[cfg(feature = "msv4")]
pub(in crate::observation_io) fn prescribed_calibration_subtables(
    observation: &dyn casa_observation::Observation,
) -> Result<MeasurementSet, ObservationError> {
    if observation
        .catalogue()
        .fields
        .iter()
        .any(|field| field.ephemeris.is_some())
    {
        return Err(ObservationError::Unsupported {
            what: "a moving FIELD in an MSv4 calibration prescription",
        });
    }
    build_catalogue_subtables(observation, false).map(|(ms, _)| ms)
}

#[cfg(feature = "msv4")]
fn catalogue_spans(
    observation: &dyn casa_observation::Observation,
    catalogue: &Catalogue,
) -> Result<super::msv2_rows::Spans, ObservationError> {
    if catalogue.partitions.is_empty() {
        return Ok(super::msv2_rows::Spans {
            time_range: [0.0, 0.0],
            observation_ranges: vec![[0.0, 0.0]; catalogue.observations.len()],
            field_first: vec![None; catalogue.fields.len()],
        });
    }
    let common = std::iter::once("base")
        .chain(
            catalogue.partitions[0]
                .data_groups
                .iter()
                .map(|group| group.name.as_str()),
        )
        .find(|name| {
            catalogue
                .partitions
                .iter()
                .all(|entry| entry.data_group(name).is_some())
        });
    if let Some(group) = common {
        return occupancy::spans(observation, group);
    }
    const SECONDS_PER_DAY: f64 = 86_400.0;
    const EMPTY: [f64; 2] = [f64::INFINITY, f64::NEG_INFINITY];
    let mut range = EMPTY;
    let mut sessions = vec![EMPTY; catalogue.observations.len()];
    let mut field_first: Vec<Option<f64>> = vec![None; catalogue.fields.len()];
    for id in catalogue.partition_ids() {
        let entry = catalogue.partition(id);
        let Some(group) = entry.data_groups.first() else {
            continue;
        };
        let grid = observation.grid(id, &group.name)?;
        if grid.times_s.is_empty() {
            continue;
        }
        let origin = grid.time_origin;
        let origin_s = (origin.day() + origin.frac()) * SECONDS_PER_DAY;
        let mut min_t = f64::INFINITY;
        let mut max_t = f64::NEG_INFINITY;
        for (t, &offset) in grid.times_s.iter().enumerate() {
            let time = origin_s + offset;
            if !time.is_finite() {
                return Err(request_error(format!(
                    "partition {} has a non-finite grid timestamp",
                    entry.spectral_window
                )));
            }
            min_t = min_t.min(time);
            max_t = max_t.max(time);
            if let Some(field) = grid.field_per_time.get(t)
                && let Some(first) = field_first.get_mut(field.0 as usize)
            {
                *first = Some(first.map_or(time, |known| known.min(time)));
            }
        }
        range = [range[0].min(min_t), range[1].max(max_t)];
        let half = if grid.interval_s.is_finite() {
            grid.interval_s / 2.0
        } else {
            0.0
        };
        if let Some(known) = sessions.get_mut(entry.observation.0 as usize) {
            *known = [known[0].min(min_t - half), known[1].max(max_t + half)];
        }
    }
    let spanned = |span: [f64; 2]| if span[0] > span[1] { [0.0, 0.0] } else { span };
    Ok(super::msv2_rows::Spans {
        time_range: spanned(range),
        observation_ranges: sessions.into_iter().map(spanned).collect(),
        field_first,
    })
}

#[cfg(feature = "msv4")]
fn build_catalogue_subtables(
    observation: &dyn casa_observation::Observation,
    preserve_scans: bool,
) -> Result<(MeasurementSet, Vec<(i32, i32)>), ObservationError> {
    let catalogue = observation.catalogue();
    refuse_unwritable(catalogue, preserve_scans)?;
    let spans = catalogue_spans(observation, catalogue)?;
    let mut ms =
        MeasurementSet::create_memory(msv2_tables::builder(catalogue, &[])).map_err(storage)?;
    let intents = super::msv2_identity::intent_partitions(catalogue);
    let (layout, _) = msv2_tables::populate(&mut ms, catalogue, &spans, &intents)?;
    Ok((
        ms,
        layout
            .spectral_window
            .into_iter()
            .zip(layout.data_description)
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use casa_observation::{MergeTolerance, ObservationError};

    use super::{
        CreationInput, CreationOptions, CreationPlan, Destination, HistoryRow, PaddingRows,
    };

    fn test_options(history: Vec<HistoryRow>) -> CreationOptions {
        CreationOptions {
            copy_pointing: false,
            data_groups: None,
            accept: Vec::new(),
            batch_bytes: 1 << 20,
            memory_bytes: 1 << 24,
            padding: PaddingRows::Omitted,
            tolerance: MergeTolerance::default(),
            history,
            creation_date: "2027-01-01T00:00:00".to_string(),
        }
    }

    #[test]
    fn new_rejects_dangling_symlink_with_trailing_slash_dot_paths_and_non_finite_history() {
        let root = tempfile::tempdir().expect("tempdir");
        let missing_input = [CreationInput::new(root.path().join("missing.ms"))];

        // Dangling symlink passed with a trailing slash must still be caught as existing.
        let dangling = root.path().join("dangling.ms");
        std::os::unix::fs::symlink(root.path().join("nowhere"), &dangling).expect("symlink");
        let dangling_slash = PathBuf::from(format!("{}/", dangling.display()));
        let err = CreationPlan::new(
            &missing_input,
            &test_options(Vec::new()),
            Destination::New(dangling_slash),
        )
        .err()
        .expect("dangling symlink with trailing slash must fail upfront");
        assert!(
            err.to_string().contains("already exists"),
            "unexpected error: {err}"
        );

        // Trailing `.` destination must fail upfront before opening any input.
        let err = CreationPlan::new(
            &missing_input,
            &test_options(Vec::new()),
            Destination::New(root.path().join("out.ms/.")),
        )
        .err()
        .expect("dot destination must fail upfront");
        assert!(matches!(err, ObservationError::InvalidRequest { .. }));

        // Non-finite HISTORY TIME must fail upfront during planning.
        let bad_history = vec![HistoryRow {
            time_s: f64::NAN,
            observation: -1,
            message: "msg".into(),
            priority: "NORMAL".into(),
            origin: "test".into(),
            application: "casa-rs".into(),
            parameters: Vec::new(),
            command: Vec::new(),
        }];
        let err = CreationPlan::new(
            &missing_input,
            &test_options(bad_history),
            Destination::New(root.path().join("fresh.ms")),
        )
        .err()
        .expect("non-finite history time must fail upfront");
        assert!(
            err.to_string().contains("HISTORY TIME"),
            "unexpected error: {err}"
        );
    }
}
