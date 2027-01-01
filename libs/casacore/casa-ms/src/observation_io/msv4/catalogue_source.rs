// SPDX-License-Identifier: LGPL-3.0-or-later
//! Held read-only access to an MSv4 catalogue for metadata tools.

use std::collections::BTreeSet;
#[cfg(unix)]
use std::fs::{File, metadata};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};

use casa_observation::{Catalogue, ObservationError};

use super::Msv4Observation;
#[cfg(unix)]
use super::{metadata::storage, opening::directory_generation};
#[cfg(unix)]
use crate::observation_io::{
    creation::default_memory_bytes,
    heap,
    summary::{
        count_acquired_rows, field_window_membership, fields_at_times, read_acquired_times,
        scans_at_times,
    },
};

/// A restriction on acquired base-group integration centres.
#[derive(Clone, Copy)]
pub enum Msv4TimeSelection<'a> {
    /// All acquisitions.
    All,
    /// Fields in the retained catalogue, in ascending order.
    Fields(&'a [usize]),
    /// Spectral windows in the retained catalogue, in ascending order.
    Windows(&'a [usize]),
    /// The inclusive range of integration centres in seconds from MJD zero.
    InRange(&'a RangeInclusive<f64>),
    /// An exact intent label stored on the partition.
    Intent(&'a str),
    /// Numeric scan names, optionally restricted to one observing session.
    Scans {
        /// A session in the retained catalogue. None includes all sessions.
        observation: Option<usize>,
        /// The requested scan numbers. An empty set includes all scans.
        numbers: &'a BTreeSet<i64>,
    },
}

#[cfg(unix)]
struct CatalogueDirectory {
    physical: PathBuf,
    handle: File,
    generation: (u64, u64, i64, i64),
}

#[cfg(unix)]
impl CatalogueDirectory {
    fn capture(path: &Path) -> Result<Self, ObservationError> {
        let handle = casa_tables::publication::open_directory_identity(path).map_err(storage)?;
        let generation = directory_generation(&handle.metadata().map_err(storage)?);
        let physical = path.canonicalize().map_err(storage)?;
        verify_generation(&physical, generation)?;
        Ok(Self {
            physical,
            handle,
            generation,
        })
    }

    fn open(
        &self,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Msv4Observation, ObservationError> {
        let observation = Msv4Observation::open_catalogue(&self.physical, &self.handle, grant);
        verify_generation(&self.physical, self.generation)?;
        observation
    }
}

/// The catalogue read at attachment time from one MSv4 processing set.
/// Queries verify the directory identity without opening visibility chunks.
pub struct Msv4CatalogueSource {
    path: PathBuf,
    #[cfg(unix)]
    directory: CatalogueDirectory,
    observation: Box<Msv4Observation>,
    telescopes: Result<Vec<String>, &'static str>,
    #[cfg(unix)]
    retained_bytes: usize,
}

impl Msv4CatalogueSource {
    /// Open and admit the catalogue at the caller's lexical path, including
    /// the declared overall telescope of each session when available.
    /// # Errors
    /// The directory changed, cannot be read as MSv4, or exceeds the grant.
    /// Builds without held directory support refuse this attachment.
    #[cfg(unix)]
    pub fn open(path: PathBuf) -> Result<Self, ObservationError> {
        let directory = CatalogueDirectory::capture(&path)?;
        Self::open_captured(path, directory)
    }

    #[cfg(unix)]
    pub(in crate::observation_io) fn open_matching(
        path: PathBuf,
        expected: (u64, u64, i64, i64),
    ) -> Result<Self, ObservationError> {
        let directory = CatalogueDirectory::capture(&path)?;
        if directory.generation != expected {
            return Err(changed_catalogue_directory());
        }
        Self::open_captured(path, directory)
    }

    #[cfg(unix)]
    fn open_captured(
        path: PathBuf,
        directory: CatalogueDirectory,
    ) -> Result<Self, ObservationError> {
        let budget = default_memory_bytes()?;
        let generation = directory.generation;
        let mut grant = |required| {
            if required > budget {
                Err(ObservationError::OverBudget {
                    what: "the MSv4 catalogue attachment",
                    required,
                    budget,
                })
            } else {
                Ok(())
            }
        };
        let observation = directory.open(&mut grant);
        verify_generation(&path, generation)?;
        let observation = observation?;
        let retained = observation
            .held_bytes()
            .saturating_add(size_of::<Self>() + size_of::<Msv4Observation>())
            .saturating_add(path.capacity())
            .saturating_add(directory.physical.capacity());
        grant(retained)?;
        let telescopes =
            observation.declared_telescopes(&mut |bytes| grant(retained.saturating_add(bytes)));
        verify_generation(&directory.physical, generation)?;
        verify_generation(&path, generation)?;
        let telescopes = match telescopes {
            Ok(names) => Ok(names),
            Err(ObservationError::Unsupported { what }) => Err(what),
            Err(error) => return Err(error),
        };
        let retained_bytes = retained.saturating_add(telescopes.as_ref().map_or(0, heap::strings));
        grant(retained_bytes)?;
        Ok(Self {
            path,
            directory,
            observation: Box::new(observation),
            telescopes,
            retained_bytes,
        })
    }

    /// MSv4 catalogue attachments require held directory support.
    /// # Errors
    /// This build cannot bind the MSv4 directory identity.
    #[cfg(not(unix))]
    pub fn open(_path: PathBuf) -> Result<Self, ObservationError> {
        Err(ObservationError::Unsupported {
            what: "an MSv4 catalogue attachment in this build",
        })
    }

    /// The caller's lexical path, including a supplied alias.
    #[must_use]
    pub fn name(&self) -> &Path {
        &self.path
    }

    /// The retained catalogue in store order.
    /// # Errors
    /// The attachment path no longer names the captured directory.
    pub fn catalogue(&self) -> Result<&Catalogue, ObservationError> {
        self.verify()?;
        Ok(self.observation.catalogue())
    }

    /// Count the acquired base-group rows, optionally restricting to cross
    /// correlations. When flagged cells are excluded, each row contributes
    /// the unflagged fraction of its stored correlation and channel cells.
    /// An all-nonfinite weight row denotes absent padding.
    ///
    /// # Errors
    /// The directory changed, a required array could not be read, or the
    /// retained catalogue and read workspace exceed the observation budget.
    #[cfg(unix)]
    pub fn row_count(
        &self,
        include_autocorrelations: bool,
        include_flagged: bool,
    ) -> Result<f64, ObservationError> {
        self.with_bound_reader(|observation, budget| {
            count_acquired_rows(
                observation,
                budget,
                include_autocorrelations,
                include_flagged,
            )
        })
    }

    /// Row counts require a held MSv4 directory.
    /// # Errors
    /// This build cannot bind the MSv4 directory identity.
    #[cfg(not(unix))]
    pub fn row_count(&self, _: bool, _: bool) -> Result<f64, ObservationError> {
        Err(ObservationError::Unsupported {
            what: "an MSv4 row count in this build",
        })
    }

    /// Read one (catalogue window, MJD seconds) pair per selected integration
    /// in each partition with at least one finite base-group weight.
    /// The result is in partition and time order and can repeat across
    /// partitions. Visibility and stored flags are not read.
    ///
    /// # Errors
    /// The directory changed, a required array could not be read, or the
    /// retained observation, result and read workspace exceed the grant.
    #[cfg(unix)]
    pub fn acquired_times(
        &self,
        selection: Msv4TimeSelection<'_>,
    ) -> Result<Vec<(usize, f64)>, ObservationError> {
        self.with_bound_reader(|observation, budget| {
            read_acquired_times(observation, budget, selection)
        })
    }

    /// Acquired times require a held MSv4 directory.
    /// # Errors
    /// This build cannot bind the MSv4 directory identity.
    #[cfg(not(unix))]
    pub fn acquired_times(
        &self,
        _: Msv4TimeSelection<'_>,
    ) -> Result<Vec<(usize, f64)>, ObservationError> {
        Err(ObservationError::Unsupported {
            what: "MSv4 acquired times in this build",
        })
    }

    /// Sorted catalogue fields with an acquired time inside the inclusive
    /// range in seconds from MJD zero.
    /// # Errors
    /// The attached store changed, a required payload cannot be read, or
    /// the read and its result cannot be admitted to the observation budget.
    #[cfg(unix)]
    pub fn fields_at_times(
        &self,
        range: &RangeInclusive<f64>,
    ) -> Result<Vec<i32>, ObservationError> {
        self.with_bound_reader(|observation, budget| fields_at_times(observation, budget, range))
    }

    /// Field time queries require a held MSv4 directory.
    /// # Errors
    /// This build cannot bind the MSv4 directory identity.
    #[cfg(not(unix))]
    pub fn fields_at_times(&self, _: &RangeInclusive<f64>) -> Result<Vec<i32>, ObservationError> {
        Err(ObservationError::Unsupported {
            what: "MSv4 fields at times in this build",
        })
    }

    /// Sorted (field, spectral window) IDs sharing an acquired integration.
    /// Reserve space for expanded field names when the caller returns them.
    /// # Errors
    /// The attached store changed, a required payload cannot be read, or
    /// the read and its result exceed the observation budget.
    #[cfg(unix)]
    pub fn field_window_membership(
        &self,
        selection: Msv4TimeSelection<'_>,
        field_names: bool,
    ) -> Result<Vec<(i32, i32)>, ObservationError> {
        self.with_bound_reader(|observation, budget| {
            field_window_membership(observation, budget, selection, field_names)
        })
    }

    /// Field/window membership requires a held MSv4 directory.
    /// # Errors
    /// This build cannot bind the MSv4 directory identity.
    #[cfg(not(unix))]
    pub fn field_window_membership(
        &self,
        _: Msv4TimeSelection<'_>,
        _: bool,
    ) -> Result<Vec<(i32, i32)>, ObservationError> {
        Err(ObservationError::Unsupported {
            what: "MSv4 field/window membership in this build",
        })
    }

    /// Sorted numeric scans whose acquired time span intersects the
    /// inclusive range. Scan bounds are tracked by observing session.
    /// # Errors
    /// The attached store changed, a required payload or numeric scan
    /// cannot be read, or the read and result exceed the observation budget.
    #[cfg(unix)]
    pub fn scans_at_times(
        &self,
        range: &RangeInclusive<f64>,
        observation: Option<usize>,
    ) -> Result<Vec<i32>, ObservationError> {
        self.with_bound_reader(|source, budget| scans_at_times(source, budget, range, observation))
    }

    /// Scan time queries require a held MSv4 directory.
    /// # Errors
    /// This build cannot bind the MSv4 directory identity.
    #[cfg(not(unix))]
    pub fn scans_at_times(
        &self,
        _: &RangeInclusive<f64>,
        _: Option<usize>,
    ) -> Result<Vec<i32>, ObservationError> {
        Err(ObservationError::Unsupported {
            what: "MSv4 scans at times in this build",
        })
    }

    #[cfg(unix)]
    fn with_bound_reader<T>(
        &self,
        read: impl FnOnce(&Msv4Observation, usize) -> Result<T, ObservationError>,
    ) -> Result<T, ObservationError> {
        self.verify()?;
        let result = read(&self.observation, self.read_budget()?);
        self.verify()?;
        result
    }

    #[cfg(unix)]
    fn read_budget(&self) -> Result<usize, ObservationError> {
        Ok(default_memory_bytes()?.saturating_sub(self.retained_bytes))
    }

    /// Each session's declared overall telescope, in catalogue order.
    /// # Errors
    /// A declaration is absent or inconsistent, or the directory changed.
    pub fn observatory_names(&self) -> Result<&[String], ObservationError> {
        self.verify()?;
        self.telescopes
            .as_deref()
            .map_err(|&what| ObservationError::Unsupported { what })
    }

    #[cfg(unix)]
    fn verify(&self) -> Result<(), ObservationError> {
        verify_generation(&self.directory.physical, self.directory.generation)?;
        verify_generation(&self.path, self.directory.generation)
    }

    #[cfg(not(unix))]
    fn verify(&self) -> Result<(), ObservationError> {
        Err(ObservationError::Unsupported {
            what: "an MSv4 catalogue attachment in this build",
        })
    }
}

#[cfg(unix)]
fn verify_generation(
    path: &Path,
    generation: (u64, u64, i64, i64),
) -> Result<(), ObservationError> {
    if !metadata(path).is_ok_and(|now| directory_generation(&now) == generation) {
        return Err(changed_catalogue_directory());
    }
    Ok(())
}

#[cfg(unix)]
fn changed_catalogue_directory() -> ObservationError {
    ObservationError::InvalidStore {
        reason: "the MSv4 catalogue directory changed after attachment".into(),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::sync::Arc;

    use zarrs::array::{Array, ArraySubset};
    use zarrs_filesystem::FilesystemStore;

    use super::*;

    const TRIAL: &[u8] = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");

    fn unpack(root: &Path) -> PathBuf {
        fs::create_dir(root).expect("trial directory");
        tar::Archive::new(flate2::read::GzDecoder::new(TRIAL))
            .unpack(root)
            .expect("unpack trial");
        root.join("ms_trial.ps.zarr")
    }

    #[test]
    fn catalogue_reads_from_the_held_store_during_an_ancestor_swap() {
        let scratch = tempfile::tempdir().expect("scratch");
        let ancestor = scratch.path().join("a");
        let replacement = scratch.path().join("b");
        let parked = scratch.path().join("parked");
        let a = unpack(&ancestor);
        let b = unpack(&replacement);
        let attributes = b.join("ms_trial_0/antenna_xds/zarr.json");
        let mut metadata: serde_json::Value =
            serde_json::from_slice(&fs::read(&attributes).expect("antenna metadata"))
                .expect("antenna JSON");
        metadata["attributes"]["overall_telescope_name"] = "ACA".into();
        fs::write(&attributes, metadata.to_string()).expect("different overall telescope");
        let captured = CatalogueDirectory::capture(&a).expect("capture A");
        let read_during_swap = |observation: &Msv4Observation| {
            let mut grants = 0;
            let declared = observation.declared_telescopes(&mut |_| {
                grants += 1;
                if grants == 2 {
                    fs::rename(&ancestor, &parked).expect("park A's ancestor");
                    fs::rename(&replacement, &ancestor).expect("substitute B's ancestor");
                } else if grants == 3 {
                    fs::rename(&ancestor, &replacement).expect("remove B's ancestor");
                    fs::rename(&parked, &ancestor).expect("restore A's ancestor");
                }
                Ok(())
            });
            assert_eq!(grants, 3);
            verify_generation(&a, captured.generation).expect("the restored path still names A");
            declared.expect("read declared telescope")
        };
        // The path-backed reader sees B during the same interleaving even
        // though both the before and after identity checks succeed.
        let by_path = Msv4Observation::open_summary_base(&a, &captured.handle, &mut |_| Ok(()))
            .expect("open A by path");
        assert_eq!(read_during_swap(&by_path), ["ACA"]);
        let held = captured.open(&mut |_| Ok(())).expect("open held A");
        assert_eq!(read_during_swap(&held), ["VLA"]);
    }

    #[test]
    fn window_field_name_grant_counts_only_acquired_names() {
        let scratch = tempfile::tempdir().expect("scratch");
        let mut attached =
            Msv4CatalogueSource::open(unpack(&scratch.path().join("trial"))).expect("attach");
        let observation = &mut attached.observation;
        let mut unused = observation.catalogue().fields[0].clone();
        unused.name = "F".repeat(128 << 10);
        observation.catalogue_mut().fields.push(unused.clone());
        let selected = Msv4TimeSelection::Windows(&[0]);
        let budget = 128 << 10;
        assert_eq!(
            field_window_membership(observation, budget, selected, true).unwrap(),
            vec![(0, 0)]
        );
        observation.catalogue_mut().fields[0].name = unused.name;
        assert!(matches!(
            field_window_membership(observation, budget, selected, true),
            Err(ObservationError::OverBudget { .. })
        ));
        assert_eq!(
            field_window_membership(observation, budget, selected, false).unwrap(),
            vec![(0, 0)]
        );
    }

    #[test]
    fn disjoint_scan_time_query_needs_no_weight_workspace() {
        let scratch = tempfile::tempdir().expect("scratch");
        let attached =
            Msv4CatalogueSource::open(unpack(&scratch.path().join("trial"))).expect("attach");
        // The catalogue has already been charged. This grant fits the
        // scan map but cannot decode WEIGHT for even one integration.
        let budget = 1024;
        let observation = &attached.observation;
        assert_eq!(
            scans_at_times(observation, budget, &(0.0..=1.0), None)
                .expect("trial lies outside the query"),
            Vec::<i32>::new()
        );
        let all = 0.0..=f64::MAX;
        assert!(matches!(
            scans_at_times(observation, budget, &all, None),
            Err(ObservationError::OverBudget { .. })
        ));
        assert_eq!(
            scans_at_times(observation, usize::MAX, &all, None).unwrap(),
            vec![1]
        );
    }

    #[test]
    fn time_queries_reject_ambiguous_scan_names_in_the_held_catalogue() {
        use casa_observation::ScanId;

        let scratch = tempfile::tempdir().expect("scratch");
        let mut attached =
            Msv4CatalogueSource::open(unpack(&scratch.path().join("trial"))).expect("attach");
        let observation = &mut attached.observation;
        let catalogue = observation.catalogue_mut();
        let mut alias = catalogue.scans[0].clone();
        assert_eq!(alias.number, Some(1));
        alias.name = "01".into();
        let alias_id = ScanId(catalogue.scans.len() as u32);
        catalogue.scans.push(alias);
        catalogue.partitions[0].scans.push(alias_id);
        observation.datasets[0].scans.as_mut().unwrap()[1] = alias_id;

        let result = attached.scans_at_times(&(0.0..=f64::MAX), None);
        assert!(matches!(
            result,
            Err(ObservationError::Unsupported {
                what: "distinct names for the same scan number in one observation",
            })
        ));
    }

    #[test]
    fn captured_catalogue_path_does_not_follow_retargeted_attachment_alias() {
        let scratch = tempfile::tempdir().expect("scratch");
        let a = unpack(&scratch.path().join("a"));
        let b = unpack(&scratch.path().join("b"));
        let attributes = b.join("ms_trial_0/zarr.json");
        let mut dataset: serde_json::Value =
            serde_json::from_slice(&fs::read(&attributes).expect("dataset metadata"))
                .expect("dataset JSON");
        dataset["attributes"]["observation_info"]["project_UID"] = "other project".into();
        fs::write(&attributes, dataset.to_string()).expect("different project");
        let attributes = b.join("ms_trial_0/antenna_xds/zarr.json");
        let mut antennas: serde_json::Value =
            serde_json::from_slice(&fs::read(&attributes).expect("antenna metadata"))
                .expect("antenna JSON");
        antennas["attributes"]["overall_telescope_name"] = "ACA".into();
        fs::write(&attributes, antennas.to_string()).expect("different overall telescope");
        let store = Arc::new(FilesystemStore::new(&b).expect("replacement store"));
        let first = super::super::metadata::typed_strings(
            &store,
            "/ms_trial_0/baseline_antenna1_name",
            &["baseline_id"],
            None,
        )
        .expect("first antenna names");
        let second_name = "/ms_trial_0/baseline_antenna2_name";
        let mut second =
            super::super::metadata::typed_strings(&store, second_name, &["baseline_id"], None)
                .expect("second antenna names");
        second[0].clone_from(&first[0]);
        let labels = second
            .iter()
            .map(|name| name.chars().collect::<Vec<_>>())
            .collect::<Vec<_>>();
        let array = Array::open(store, second_name).expect("second antenna array");
        array
            .store_array_subset(
                &ArraySubset::new_with_shape(array.shape().to_vec()),
                &labels,
            )
            .expect("one autocorrelation baseline in B");

        let alias = scratch.path().join("store-alias");
        symlink(&a, &alias).expect("alias to A");
        let captured = CatalogueDirectory::capture(&alias).expect("bind A");
        let attached = Msv4CatalogueSource::open(alias.clone()).expect("attach A");
        fs::remove_file(&alias).expect("drop original alias");
        symlink(&b, &alias).expect("alias to B");
        assert!(verify_generation(&alias, captured.generation).is_err());
        let through_b = Msv4CatalogueSource::open(alias.clone()).expect("read B");
        assert_eq!(
            through_b.catalogue().unwrap().observations[0].project,
            "other project"
        );
        assert_eq!(through_b.observatory_names().unwrap(), ["ACA"]);
        assert_eq!(
            through_b.row_count(false, true).expect("cross rows of B"),
            108.0
        );

        let through_capture = captured.open(&mut |_| Ok(())).expect("read held A");
        assert_eq!(
            through_capture.catalogue().observations[0].project,
            "casa-rs-ms-trial"
        );
        assert_eq!(
            through_capture
                .declared_telescopes(&mut |_| Ok(()))
                .unwrap(),
            ["VLA"]
        );
        // Interleave the retargeting after row_count's initial alias check.
        // The held reader must still use A's baseline identities and weights.
        let held_rows = count_acquired_rows(
            &attached.observation,
            attached.read_budget().unwrap(),
            false,
            true,
        )
        .expect("cross rows from A while the alias names B");
        fs::remove_file(&alias).expect("drop replacement alias");
        symlink(&a, &alias).expect("restore alias to A");
        verify_generation(&alias, captured.generation).expect("restored alias matches A");
        assert_eq!(held_rows, 120.0);
        assert_eq!(
            attached
                .row_count(false, true)
                .expect("cross rows from restored A"),
            120.0
        );
    }

    #[test]
    fn cross_row_count_skips_total_power_before_decode_admission() {
        use casa_observation::{AntennaId, OrderedBaseline};

        let scratch = tempfile::tempdir().expect("scratch");
        let trial = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial_lines.ps.zarr.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(&trial[..]))
            .unpack(scratch.path())
            .expect("unpack two windows");
        let mut source = Msv4CatalogueSource::open(scratch.path().join("ms_trial_lines.ps.zarr"))
            .expect("attach");
        let observation = &mut source.observation;
        // Model three total-power antennas in both windows, preserving
        // the shape of the trial's held payloads.
        for part in &mut observation.catalogue_mut().partitions {
            for (index, pair) in part.baselines.iter_mut().enumerate() {
                let antenna = AntennaId(index as u32);
                *pair = OrderedBaseline {
                    antenna1: antenna,
                    antenna2: antenna,
                };
            }
        }
        for flagged in [true, false] {
            assert_eq!(
                count_acquired_rows(observation, 0, false, flagged).unwrap(),
                0.0
            );
            assert!(matches!(
                count_acquired_rows(observation, 0, true, flagged),
                Err(ObservationError::OverBudget { .. })
            ));
        }
        assert_eq!(source.row_count(true, true).unwrap(), 42.0);
    }

    #[test]
    fn catalogue_and_observatory_names_reject_modified_physical_directory() {
        let scratch = tempfile::tempdir().expect("scratch");
        let store = unpack(&scratch.path().join("trial"));
        let attached = Msv4CatalogueSource::open(store.clone()).expect("attach");
        assert!(attached.catalogue().is_ok());
        assert!(attached.observatory_names().is_ok());

        // Creating an entry inside the physical root updates its ctime/generation.
        fs::write(store.join(".touch"), b"").expect("bump ctime");
        assert!(matches!(
            attached.catalogue(),
            Err(ObservationError::InvalidStore { .. })
        ));
        assert!(matches!(
            attached.observatory_names(),
            Err(ObservationError::InvalidStore { .. })
        ));
    }
}
