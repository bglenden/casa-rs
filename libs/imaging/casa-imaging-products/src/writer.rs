// SPDX-License-Identifier: LGPL-3.0-or-later

//! The CASA image writer.
//!
//! Each member is written to a private staging directory beside its target.
//! Publishing then replaces each target on its own: the staged image is
//! renamed into place, or exchanged with an existing image in one call
//! (`renamex_np` with `RENAME_SWAP` on macOS, `renameat2` with
//! `RENAME_EXCHANGE` on Linux), and both directories are synced. An open
//! after the replacement sees the whole new image, and one before it the
//! whole old image. A member already replaced stays valid if a later one
//! fails; the set is then incomplete and the run must be repeated.
//!
//! Limits:
//! - **A held reader blocks replacement.** casacore opens some storage, such
//!   as a pixel mask (`mask0`), by path when it is first read. Replacing an
//!   image whose top-level table or any subtable (`mask0`, `logtable`, ...) is
//!   held open by casacore or a locked `casa-rs` handle is refused with
//!   [`ProductsError::ImageInUse`] (or [`std::io::ErrorKind::ResourceBusy`]
//!   from [`publish_staged_image`]) instead of swapping directories underneath
//!   it. Once every held reader closes, a re-run replaces the image
//!   atomically.
//! - **Exchange needs local filesystem support.** A filesystem without an
//!   atomic exchange (SMB, some NFS) refuses a run into an existing image,
//!   with [`ProductsError::Io`].
//! - **A killed run leaves its staging.** A failed generation discards what
//!   it staged; a killed process leaves `.<name>.casa-rs-stage-*`
//!   directories beside the targets, which are safe to delete.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use casa_coordinates::CoordinateSystem;
use casa_core::{RecordField, RecordValue, ScalarValue, Value};
use casa_images::{
    GaussianBeam, ImageBeamSet, ImageInfo, ImageReplacementError, ImageReplacementLock, ImageType,
    PagedImage,
};
use casa_imaging_model::{
    ImageDomainRole, ProductPixelMask, ProductRole, ProductTerm, ProductUnit,
};
use ndarray::{ArrayD, IxDyn};

use crate::storage::{ProductWindow, ProductWindowLayout};
use crate::{PlannedContinuumGeneration, PlannedMember, ProductsError, RestoringBeam};

/// The CASA image member set of one run, staged until [`Self::publish`].
pub struct CasaImageWriter {
    domains: Arc<BTreeMap<ImageDomainRole, CasaImageDomainOutput>>,
    alternate_coordinates: Option<Vec<(ImageDomainRole, CoordinateSystem)>>,
    main_psf_coordinates: Option<Arc<CoordinateSystem>>,
    mem_alpha: Option<f32>,
    product_memory_gib: Option<ProductMemory>,
    staged: Arc<Mutex<Vec<StagedImage>>>,
}

#[derive(Clone, Copy)]
enum ProductMemory {
    Admitted([f32; 2]),
    Inherited(Option<[f32; 2]>),
}

struct MemberMetadata {
    memory: Option<[f32; 2]>,
    units: String,
}

fn saved_metadata(path: &Path) -> Result<MemberMetadata, ProductsError> {
    let header =
        PagedImage::<f32>::read_header(path, 64 * 1024).map_err(|source| ProductsError::Image {
            path: path.to_path_buf(),
            source,
        })?;
    let value = |key| match header.misc_info.get(key) {
        Some(Value::Scalar(ScalarValue::Float32(v))) => Some(*v),
        _ => None,
    };
    Ok(MemberMetadata {
        memory: value("memreq")
            .zip(value("memavail"))
            .map(|(required, available)| [required, available]),
        units: header.units,
    })
}

/// Where one compiled image domain's members are written, and their
/// coordinates.
#[derive(Clone)]
pub struct CasaImageDomainOutput {
    role: ImageDomainRole,
    base: PathBuf,
    coordinates: CoordinateSystem,
    /// The name the images give their object.
    object_name: String,
    /// The telescope in their `miscinfo`'s `INSTRUME`.
    telescope: String,
}

impl CasaImageDomainOutput {
    /// Bind one compiled domain role to its output prefix and coordinates.
    #[must_use]
    pub fn new(role: ImageDomainRole, base: PathBuf, coordinates: CoordinateSystem) -> Self {
        Self {
            role,
            base,
            coordinates,
            object_name: String::new(),
            telescope: String::new(),
        }
    }

    /// Name the observed source and telescope in these images.
    #[must_use]
    pub fn observing(mut self, object_name: &str, telescope: &str) -> Self {
        self.object_name = object_name.to_owned();
        self.telescope = telescope.to_owned();
        self
    }
}

struct StagedImage {
    _directory: tempfile::TempDir,
    staging: PathBuf,
    target: PathBuf,
}

/// Keep the `logtable` of the image at `target` in the image about to replace
/// it: a run on an existing image appends to its history, as CASA's does,
/// which updates the image in place.
fn carry_history(target: &Path, staging: &Path) -> std::io::Result<()> {
    let earlier = target.join("logtable");
    if !earlier.is_dir() {
        return Ok(());
    }
    let staged = staging.join("logtable");
    fs::remove_dir_all(&staged)?;
    copy_directory(&earlier, &staged)
}

fn copy_directory(from: &Path, to: &Path) -> std::io::Result<()> {
    fs::create_dir(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_directory(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

impl CasaImageWriter {
    /// Write the main domain's members under `base` with `coordinates`.
    #[must_use]
    pub fn new(base: PathBuf, coordinates: CoordinateSystem) -> Self {
        Self::for_domains([CasaImageDomainOutput::new(
            ImageDomainRole::Main,
            base,
            coordinates,
        )])
    }

    /// Write every compiled image domain's members under its own prefix.
    ///
    /// # Panics
    ///
    /// If two outputs share a role or a prefix, or none is the main domain.
    /// Compiling a request refuses domains that name one output, and always
    /// compiles the main domain.
    #[must_use]
    pub fn for_domains(domains: impl IntoIterator<Item = CasaImageDomainOutput>) -> Self {
        let mut outputs = BTreeMap::new();
        let mut roots = BTreeSet::new();
        for output in domains {
            let new_root = roots.insert(output.base.clone());
            let new_role = outputs.insert(output.role.clone(), output).is_none();
            assert!(
                new_root && new_role,
                "compiled image domains have distinct roles and output roots"
            );
        }
        assert!(
            outputs.contains_key(&ImageDomainRole::Main),
            "compiled image domains include the main domain"
        );
        Self {
            domains: Arc::new(outputs),
            alternate_coordinates: None,
            main_psf_coordinates: None,
            mem_alpha: None,
            product_memory_gib: None,
            staged: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Bind alternate coordinates to the same output domains and staging.
    ///
    /// Product families with different coordinate systems may be generated
    /// sequentially with the returned writer and this writer. Publishing from
    /// either publishes their combined staging; dropping one leaves the
    /// staging alive while the other remains. A failed generation discards
    /// only the members it staged.
    ///
    /// # Panics
    ///
    /// If the coordinates do not name each bound domain exactly once.
    #[must_use]
    pub fn with_coordinates(&self, coordinates: Vec<(ImageDomainRole, CoordinateSystem)>) -> Self {
        assert_eq!(
            coordinates.len(),
            self.domains.len(),
            "coordinates name every domain"
        );
        for (index, (role, _)) in coordinates.iter().enumerate() {
            assert!(self.domains.contains_key(role), "a bound domain");
            assert!(
                coordinates[..index].iter().all(|(prior, _)| prior != role),
                "each domain is named once"
            );
        }
        Self {
            domains: Arc::clone(&self.domains),
            alternate_coordinates: Some(coordinates),
            main_psf_coordinates: self.main_psf_coordinates.clone(),
            mem_alpha: self.mem_alpha,
            product_memory_gib: self.product_memory_gib,
            staged: Arc::clone(&self.staged),
        }
    }

    /// Record the admitted product phase's peak demand and available budget
    /// in bytes. CASA image miscinfo expresses both values in GiB.
    pub fn set_product_memory(&mut self, required: u64, available: u64) {
        self.product_memory_gib = Some(ProductMemory::Admitted(
            [required, available].map(|bytes| bytes as f32 / (1u64 << 30) as f32),
        ));
    }

    /// In standalone deconvolution, preserve the gridding memory metadata of
    /// replaced images. New members inherit the reference image's pair in GiB.
    /// Each replaced residual also keeps its own brightness unit.
    ///
    /// # Errors
    /// Returns an image error if the reference header cannot be read.
    pub fn inherit_product_memory(&mut self, reference: &Path) -> Result<(), ProductsError> {
        self.product_memory_gib = Some(ProductMemory::Inherited(saved_metadata(reference)?.memory));
        Ok(())
    }

    fn member_metadata(
        &self,
        target: &Path,
        member: &PlannedMember,
    ) -> Result<MemberMetadata, ProductsError> {
        let memory = match self.product_memory_gib {
            Some(ProductMemory::Admitted(pair)) => Some(pair),
            Some(ProductMemory::Inherited(_)) if target.is_dir() => {
                let saved = saved_metadata(target)?;
                // Standalone CASA updates each residual in place, keeping
                // its own brightness unit even across different Taylor terms.
                if matches!(member.role(), ProductRole::Residual(_)) {
                    return Ok(saved);
                }
                saved.memory
            }
            Some(ProductMemory::Inherited(pair)) => pair,
            None => None,
        };
        Ok(MemberMetadata {
            memory,
            units: member.storage().unit().map_or("", unit_label).to_owned(),
        })
    }

    /// Use the separately gridded main PSF's coordinates for its image.
    /// The residual, model, weight and other products keep the main grid.
    pub fn set_main_psf_coordinates(&mut self, coordinates: CoordinateSystem) {
        self.main_psf_coordinates = Some(Arc::new(coordinates));
    }

    fn member_coordinates(&self, member: &PlannedMember) -> &CoordinateSystem {
        let role = member.axes().domain();
        if role == &ImageDomainRole::Main
            && matches!(member.role(), ProductRole::Psf(_))
            && let Some(coordinates) = &self.main_psf_coordinates
        {
            return coordinates;
        }
        self.coordinates_for(role)
    }

    /// The planned main image grid, before any products have been written.
    pub fn main_coordinates(&self) -> &CoordinateSystem {
        self.coordinates_for(&ImageDomainRole::Main)
    }

    /// The coordinate binding of this family, or the original binding.
    fn coordinates_for(&self, role: &ImageDomainRole) -> &CoordinateSystem {
        match &self.alternate_coordinates {
            Some(coordinates) => {
                &coordinates
                    .iter()
                    .find(|(candidate, _)| candidate == role)
                    .expect("coordinates name every bound domain")
                    .1
            }
            None => &self.output(role).coordinates,
        }
    }

    /// Save the last CASA MEM entropy multiplier in the model image's
    /// existing misc-info record, alongside its zero flux multiplier.
    ///
    /// # Errors
    ///
    /// If `alpha` is not finite.
    pub fn set_mem_alpha(&mut self, alpha: f32) -> Result<(), ProductsError> {
        if !alpha.is_finite() {
            return Err(ProductsError::InvalidControls);
        }
        self.mem_alpha = Some(alpha);
        Ok(())
    }

    fn output(&self, role: &ImageDomainRole) -> &CasaImageDomainOutput {
        self.domains
            .get(role)
            .expect("the writer binds every compiled image domain")
    }

    /// Bytes the writer holds while writing windows: the image's tile cache
    /// and serialization buffers, the pixel mask's cache (opened with the
    /// image's budget, so up to four windows of validity), its coordinates and
    /// beam metadata, and the record of each staged member kept until
    /// [`Self::publish`].
    pub(crate) fn residency_bytes(
        &self,
        planned: &PlannedContinuumGeneration,
        window_payload_bytes: u64,
        window_validity_bytes: u64,
    ) -> Result<u64, ProductsError> {
        let overflow = || ProductsError::ResourceDemandOverflow("CASA image writer");
        let metadata = self.metadata_residency_bytes(planned)?;
        window_payload_bytes
            .checked_mul(4)
            // The validity pack and its copy, and the mask's cache.
            .and_then(|bytes| bytes.checked_add(window_validity_bytes.checked_mul(6)?))
            .and_then(|bytes| bytes.checked_add(metadata))
            .ok_or_else(overflow)
    }

    /// Bytes the writer holds while member windows are prepared before
    /// `write()`: its open metadata, the placeholder tile kept in
    /// `self.table` (`<= 1` window payload), and across multi-window writes its
    /// retained LRU tile (`+1` window payload). `put_mask_slice` opens,
    /// flushes, and closes its `PagedArray<bool>` inside `write()` itself.
    pub(crate) fn open_residency_bytes(
        &self,
        planned: &PlannedContinuumGeneration,
        window_payload_bytes: u64,
        cached_windows: bool,
    ) -> Result<u64, ProductsError> {
        let overflow = || ProductsError::ResourceDemandOverflow("CASA image writer");
        let metadata = self.metadata_residency_bytes(planned)?;
        let retained_windows = if cached_windows { 2 } else { 1 };
        window_payload_bytes
            .checked_mul(retained_windows)
            .and_then(|bytes| bytes.checked_add(metadata))
            .ok_or_else(overflow)
    }

    fn metadata_residency_bytes(
        &self,
        planned: &PlannedContinuumGeneration,
    ) -> Result<u64, ProductsError> {
        // The open image's table, data-manager and record metadata. An 8×8
        // PB-only member with empty coordinates measured 46 kB live against
        // 18 kB charged with a 4 kB envelope (review of #701).
        const IMAGE_ENVELOPE_BYTES: u64 = 64 * 1024;
        const STAGED_MEMBER_RECORD_BYTES: u64 = 512;
        let overflow = || ProductsError::ResourceDemandOverflow("CASA image writer");
        let coordinate_bytes = planned
            .members()
            .iter()
            .try_fold(0_u64, |maximum, member| {
                let bytes = self
                    .member_coordinates(member)
                    .to_record()
                    .retained_heap_bytes()
                    .and_then(|bytes| bytes.checked_mul(4))
                    .and_then(|bytes| u64::try_from(bytes).ok())
                    .ok_or_else(overflow)?;
                Ok::<_, ProductsError>(maximum.max(bytes))
            })?;
        let beam_bytes = planned
            .members()
            .iter()
            .try_fold(0_u64, |maximum, member| {
                let count = if member.storage().attach_beam() {
                    member
                        .axes()
                        .spectral()
                        .output_channels()
                        .checked_mul(member.axes().polarization().len())
                        .ok_or_else(overflow)?
                } else {
                    0
                };
                Ok::<_, ProductsError>(maximum.max(beam_metadata_residency_bytes(count)?))
            })?;
        let registry_bytes = planned.members().iter().try_fold(0_u64, |total, member| {
            let base = self.output(member.axes().domain()).base.as_os_str().len();
            let path_bytes = base
                .checked_add(member.name().len())
                .and_then(|bytes| bytes.checked_mul(2))
                .and_then(|bytes| u64::try_from(bytes).ok())
                .ok_or_else(overflow)?;
            total
                .checked_add(path_bytes)
                .and_then(|bytes| bytes.checked_add(STAGED_MEMBER_RECORD_BYTES))
                .ok_or_else(overflow)
        })?;
        IMAGE_ENVELOPE_BYTES
            .checked_add(coordinate_bytes)
            .and_then(|bytes| bytes.checked_add(beam_bytes))
            .and_then(|bytes| bytes.checked_add(registry_bytes))
            .ok_or_else(overflow)
    }

    /// The number of members staged and not yet published.
    pub(crate) fn staged_count(&self) -> usize {
        self.staged
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Discard the members staged after the first `kept`, deleting their
    /// staging: a failed generation publishes none of its members.
    pub(crate) fn discard_staged_after(&self, kept: usize) {
        self.staged
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .truncate(kept);
    }

    /// Replace every staged member's target, in generation order, telling
    /// `published` each target once it is replaced.
    ///
    /// Before replacing any member, acquires casacore write locks covering each
    /// existing target image and its table subtables (`mask0`, `logtable`, ...).
    /// If any member is held open, no targets are replaced and
    /// [`ProductsError::ImageInUse`] is returned.
    ///
    /// # Errors
    ///
    /// Returns [`ProductsError::ImageInUse`] if an existing target or subtable is
    /// held open, or the first replacement I/O failure. Members replaced before
    /// an I/O failure stay replaced, and `published` has heard of each; the run
    /// must be repeated.
    pub fn publish(&self, mut published: impl FnMut(&Path)) -> Result<(), ProductsError> {
        let staged =
            std::mem::take(&mut *self.staged.lock().unwrap_or_else(PoisonError::into_inner));
        let mut locks = acquire_replacement_locks(&staged)?;
        for image in staged {
            let failed = |source| ProductsError::Io {
                operation: "replacing",
                path: image.target.clone(),
                source,
            };
            let lock = locks
                .remove(&image.target)
                .expect("preflight lock captured every staged target");
            carry_history(&image.target, &image.staging).map_err(failed)?;
            publish_staged_image_unlocked(&image.staging, &image.target, &lock).map_err(failed)?;
            drop(lock);
            published(&image.target);
        }
        Ok(())
    }

    /// In-place CASA field rebuilds leave a filled scalar .sumwt table alone.
    pub(crate) fn has_positive_saved_scalar_sum(
        &self,
        domain: &ImageDomainRole,
    ) -> Result<bool, ProductsError> {
        let path = self.saved_image_path(domain, ".sumwt");
        if !path.exists() {
            return Ok(false);
        }
        let image_error = |source| ProductsError::Image {
            path: path.clone(),
            source,
        };
        let image = PagedImage::<f32>::open_with_cache(&path, 64 * 1024).map_err(image_error)?;
        let values = image.get_slice(&[0; 4], &[1; 4]).map_err(image_error)?;
        let value = values[&[0; 4][..]];
        Ok(value.is_finite() && value > 0.0)
    }

    pub(crate) fn has_saved_pb(&self, domain: &ImageDomainRole) -> bool {
        self.saved_image_path(domain, ".pb").exists()
    }

    /// Read the generated mask retained when standard imaging rebuilds the PB.
    pub(crate) fn existing_pb_mask(
        &self,
        domain: &ImageDomainRole,
    ) -> Result<Option<Vec<bool>>, ProductsError> {
        Ok(self
            .existing_mask(domain, ".pb", |name| name == "mask0")?
            .map(|mask| mask.pixels))
    }

    /// Read a persisted mask in channel, polarization, x, y order.
    pub(crate) fn existing_image_mask(
        &self,
        domain: &ImageDomainRole,
        suffix: &str,
    ) -> Result<Option<Vec<bool>>, ProductsError> {
        Ok(self
            .existing_mask(domain, suffix, |_| true)?
            .map(|mask| mask.pixels))
    }

    /// Read one default mask after checking its name, so an ignored mask
    /// does not allocate an image plane or open its backing table.
    pub(crate) fn existing_mask(
        &self,
        domain: &ImageDomainRole,
        suffix: &str,
        accepts_name: impl FnOnce(&str) -> bool,
    ) -> Result<Option<SavedPixelMask>, ProductsError> {
        let path = self.saved_image_path(domain, suffix);
        if !path.exists() {
            return Ok(None);
        }
        let image_error = |source| ProductsError::Image {
            path: path.clone(),
            source,
        };
        let image = PagedImage::<f32>::open_with_cache(&path, 64 * 1024).map_err(image_error)?;
        let Some(name) = image.default_mask_name() else {
            return Ok(None);
        };
        if !accepts_name(&name) {
            return Ok(None);
        }
        let mask = image
            .get_named_mask_slice(&name, &[0; 4], image.shape(), &[1; 4])
            .map_err(image_error)?;
        Ok(Some(SavedPixelMask {
            name,
            pixels: pixel_mask_planes(mask),
        }))
    }

    /// One on-disk apparent model plane retained by CASA's cube major cycle.
    pub(crate) fn saved_model_plane(
        &self,
        domain: &ImageDomainRole,
        channel: usize,
        polarization: usize,
    ) -> Result<ndarray::ArrayD<f32>, ProductsError> {
        let path = self.saved_image_path(domain, ".model");
        let image_error = |source| ProductsError::Image {
            path: path.clone(),
            source,
        };
        let image = PagedImage::<f32>::open_with_cache(&path, 64 * 1024).map_err(image_error)?;
        let shape = image.shape();
        image
            .get_slice(&[0, 0, polarization, channel], &[shape[0], shape[1], 1, 1])
            .map_err(image_error)
    }

    fn saved_image_path(&self, domain: &ImageDomainRole, suffix: &str) -> PathBuf {
        let mut name = self.output(domain).base.clone().into_os_string();
        name.push(suffix);
        PathBuf::from(name)
    }

    /// Read the default residual mask. Image restoration only propagates
    /// CASA's generated mask0. The spectral-index cutoff uses any default.
    /// A refreshed field that had no mask takes mask0 from its saved PB.
    pub(crate) fn saved_residual_mask(
        &self,
        domain: &ImageDomainRole,
        term: ProductTerm,
        restoring_image: bool,
        copy_pb_mask: bool,
    ) -> Result<Option<Vec<bool>>, ProductsError> {
        let mut name = self.output(domain).base.clone().into_os_string();
        match term {
            ProductTerm::Single => name.push(".residual"),
            ProductTerm::Taylor(term) => name.push(format!(".residual.tt{term}")),
        }
        let path = PathBuf::from(name);
        let image_error = |source| ProductsError::Image {
            path: path.clone(),
            source,
        };
        let image = PagedImage::<f32>::open_with_cache(&path, 64 * 1024).map_err(image_error)?;
        let image = if copy_pb_mask && image.default_mask_name().is_none() {
            drop(image);
            let path = self.saved_image_path(domain, ".pb");
            if !path.exists() {
                return Ok(None);
            }
            let beam = PagedImage::<f32>::open_with_cache(&path, 64 * 1024)
                .map_err(|source| ProductsError::Image { path, source })?;
            if beam.default_mask_name().as_deref() != Some("mask0") {
                return Ok(None);
            }
            beam
        } else {
            image
        };
        // SIImageStore::copyMask propagates only the generated mask0.
        if restoring_image && image.default_mask_name().as_deref() != Some("mask0") {
            return Ok(None);
        }
        let mask = image
            .get_mask_slice(&[0; 4], image.shape(), &[1; 4])
            .map_err(image_error)?;
        Ok(mask.map(pixel_mask_planes))
    }

    fn stage(&self, member: &PlannedMember) -> Result<StagedImage, ProductsError> {
        let output = self.output(member.axes().domain());
        let mut target = output.base.clone().into_os_string();
        target.push(member.name());
        let target = PathBuf::from(target);
        let io = |operation, path: &Path| {
            let path = path.to_path_buf();
            move |source| ProductsError::Io {
                operation,
                path,
                source,
            }
        };
        let parent = target.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent).map_err(io("creating", parent))?;
        let mut prefix = OsString::from(".");
        prefix.push(target.file_name().expect("a product target names a file"));
        prefix.push(".casa-rs-stage-");
        let directory = tempfile::Builder::new()
            .prefix(&prefix)
            .tempdir_in(parent)
            .map_err(io("staging", parent))?;
        let staging = directory.path().join("image");
        Ok(StagedImage {
            _directory: directory,
            staging,
            target,
        })
    }

    /// Attach a fitted beam without reading or normalizing the saved Float
    /// samples. Use the ordinary staging and replacement path.
    pub(crate) fn stage_saved_psf_beam(
        &self,
        member: &PlannedMember,
        beams: &[Option<RestoringBeam>],
    ) -> Result<(), ProductsError> {
        let staged = self.stage(member)?;
        copy_directory(&staged.target, &staged.staging).map_err(|source| ProductsError::Io {
            operation: "staging saved PSF",
            path: staged.target.clone(),
            source,
        })?;
        {
            let image_error = |source| ProductsError::Image {
                path: staged.target.clone(),
                source,
            };
            let mut image = PagedImage::<f32>::open_with_cache(&staged.staging, 64 * 1024)
                .map_err(image_error)?;
            let mut info = image.image_info().map_err(image_error)?;
            info.beam_set = persisted_beam_set(beams, member.axes().spectral().output_channels())?;
            image.set_image_info(&info).map_err(image_error)?;
            image.save().map_err(image_error)?;
        }
        // PagedImage serializes table.info when it edits keywords. Retain
        // the original file, including formatting from a CASA writer.
        fs::copy(
            staged.target.join("table.info"),
            staged.staging.join("table.info"),
        )
        .map_err(|source| ProductsError::Io {
            operation: "retaining saved PSF table info",
            path: staged.target.clone(),
            source,
        })?;
        self.keep_staged(staged);
        Ok(())
    }

    fn keep_staged(&self, image: StagedImage) {
        self.staged
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(image);
    }

    /// Create one member's image in private staging beside its target, with
    /// its units, beams and metadata.
    pub(crate) fn begin(
        &self,
        member: &PlannedMember,
        layout: ProductWindowLayout,
        beams: &[Option<RestoringBeam>],
        uses_weight_image: bool,
        mask_override: Option<Option<&str>>,
    ) -> Result<MemberImage<'_>, ProductsError> {
        let started = Instant::now();
        let staged = self.stage(member)?;
        let target = &staged.target;
        let output = self.output(member.axes().domain());
        let image_error = |source| ProductsError::Image {
            path: target.to_path_buf(),
            source,
        };
        let MemberMetadata { memory, units } = self.member_metadata(target, member)?;
        let mut tile = layout.shape();
        tile[layout.spectral_axis()] = 1;
        let mut image = PagedImage::<f32>::create_with_tile_shape_and_cache(
            layout.shape().to_vec(),
            tile.to_vec(),
            self.member_coordinates(member).clone(),
            &staged.staging,
            layout.maximum_values() * size_of::<f32>(),
        )
        .map_err(image_error)?;
        let storage = member.storage();
        image.set_units(units).map_err(image_error)?;
        let role = role_label(member.role());
        image
            .set_image_info(&ImageInfo {
                beam_set: if storage.attach_beam() {
                    persisted_beam_set(beams, layout.shape()[layout.spectral_axis()])?
                } else {
                    ImageBeamSet::default()
                },
                // CASA's tclean leaves every product the default type.
                image_type: ImageType::Intensity,
                object_name: output.object_name.clone(),
            })
            .map_err(image_error)?;
        // SynthesisImager::createIMStore metadata for this run.
        let mut miscinfo = vec![
            RecordField::new(
                "casars_imager_role",
                Value::Scalar(ScalarValue::String(role.to_string())),
            ),
            RecordField::new(
                "INSTRUME",
                Value::Scalar(ScalarValue::String(output.telescope.clone())),
            ),
            RecordField::new("distance", Value::Scalar(ScalarValue::Float64(0.0))),
            RecordField::new("mpiprocs", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new("chnchnks", Value::Scalar(ScalarValue::Int32(1))),
        ];
        if let Some([required, available]) = memory {
            for (name, value) in [("memreq", required), ("memavail", available)] {
                miscinfo.push(RecordField::new(
                    name,
                    Value::Scalar(ScalarValue::Float32(value)),
                ));
            }
        }
        if matches!(member.role(), ProductRole::Model(_))
            && let Some(alpha) = self.mem_alpha
        {
            miscinfo.push(RecordField::new(
                "ALPHA",
                Value::Scalar(ScalarValue::Float32(alpha)),
            ));
            miscinfo.push(RecordField::new(
                "BETA",
                Value::Scalar(ScalarValue::Float32(0.0)),
            ));
        }
        // CASA tools read `.sumwt`'s `useweightimage` to learn whether the
        // residual was divided by a weight image (`SIImageStore`
        // `getUseWeightImage`).
        if matches!(member.role(), ProductRole::SumWeights(_)) {
            miscinfo.push(RecordField::new(
                "useweightimage",
                Value::Scalar(ScalarValue::Bool(uses_weight_image)),
            ));
        }
        image
            .set_misc_info(RecordValue::new(miscinfo))
            .map_err(image_error)?;
        let mask_name = mask_override.unwrap_or(
            matches!(storage.pixel_mask(), ProductPixelMask::Explicit(_)).then_some("mask0"),
        );
        if let Some(name) = mask_name
            && (name.eq_ignore_ascii_case("logtable")
                || !matches!(
                    Path::new(name).components().next(),
                    Some(std::path::Component::Normal(part)) if part == name
                )
                || staged.staging.join(name).exists())
        {
            return Err(image_error(casa_images::ImageError::InvalidMetadata(
                format!("invalid output pixel-mask name {name:?}"),
            )));
        }
        Ok(MemberImage {
            image,
            mask_name: mask_name.map(str::to_owned),
            writer: self,
            staged,
            begin_nanos: started.elapsed().as_nanos(),
            window_nanos: 0,
        })
    }
}

/// A saved default mask's name and channel, polarization, x, y values.
pub(crate) struct SavedPixelMask {
    pub(crate) name: String,
    pub(crate) pixels: Vec<bool>,
}

/// One member's image in staging, written a window at a time.
pub(crate) struct MemberImage<'a> {
    image: PagedImage<f32>,
    mask_name: Option<String>,
    writer: &'a CasaImageWriter,
    staged: StagedImage,
    begin_nanos: u128,
    window_nanos: u128,
}

impl MemberImage<'_> {
    /// Write one generated window's values and, where the member stores
    /// one, its pixel mask.
    pub(crate) fn write(&mut self, window: ProductWindow) -> Result<(), ProductsError> {
        let started = Instant::now();
        let (start, shape, payload, validity) = window.into_parts();
        let image_error = |source| ProductsError::Image {
            path: self.staged.target.clone(),
            source,
        };
        let data = ArrayD::from_shape_vec(IxDyn(&shape), payload)
            .expect("a product window's payload fills its shape");
        self.image
            .put_slice_view(data.view(), &start)
            .map_err(image_error)?;
        if let Some(name) = &self.mask_name {
            let mask = ArrayD::from_shape_vec(IxDyn(&shape), validity)
                .expect("a product window's validity fills its shape");
            self.image
                .put_mask_slice(name, &mask, &start)
                .map_err(image_error)?;
        }
        self.window_nanos += started.elapsed().as_nanos();
        Ok(())
    }

    /// Save the image in staging and register it for [`CasaImageWriter::publish`].
    pub(crate) fn finish(mut self) -> Result<(), ProductsError> {
        let started = Instant::now();
        let target = self.staged.target.clone();
        let image_error = |source| ProductsError::Image {
            path: target.clone(),
            source,
        };
        if let Some(name) = &self.mask_name {
            self.image.set_default_mask(name).map_err(image_error)?;
        }
        self.image.save().map_err(image_error)?;
        if let Some(stats) = self.image.tiled_io_stats() {
            tracing::debug!(
                target = %self.staged.target.display(),
                pack_nanos = stats.direct_tile_pack_ns,
                swap_nanos = stats.direct_tile_swap_ns,
                write_nanos = stats.direct_tile_write_ns,
                direct_bytes = stats.direct_tile_write_bytes,
                direct_calls = stats.direct_tile_write_calls,
                "product image pixels written"
            );
        }
        let Self {
            image,
            writer,
            staged,
            begin_nanos,
            window_nanos,
            ..
        } = self;
        drop(image);
        tracing::debug!(
            target = %staged.target.display(),
            begin_nanos,
            window_nanos,
            finish_nanos = started.elapsed().as_nanos(),
            "product image staged"
        );
        writer.keep_staged(staged);
        Ok(())
    }
}

fn beam_metadata_residency_bytes(count: usize) -> Result<u64, ProductsError> {
    if count == 0 {
        return Ok(0);
    }
    let overflow = || ProductsError::ResourceDemandOverflow("beam metadata");
    let beam_record = GaussianBeam::new(1.0, 1.0, 0.0)
        .to_record()
        .retained_heap_bytes()
        .ok_or_else(overflow)?;
    let key_bytes = count.ilog10() as usize + 2;
    // The growable outer keyword record has at most twice its live field count.
    // Save overlaps owned keywords, the storage snapshot, table.dat keywords,
    // and the encoded control buffer; the record heap bounds its encoded form.
    let record = count
        .checked_add(2)
        .and_then(|fields| fields.checked_mul(2 * size_of::<RecordField>()))
        .and_then(|bytes| {
            bytes.checked_add(count.checked_mul(beam_record.checked_add(key_bytes)?)?)
        })
        .and_then(|bytes| bytes.checked_mul(4))
        .ok_or_else(overflow)?;
    let arrays = count
        .checked_mul(
            size_of::<RestoringBeam>() + size_of::<Vec<GaussianBeam>>() + size_of::<GaussianBeam>(),
        )
        .ok_or_else(overflow)?;
    u64::try_from(record.checked_add(arrays).ok_or_else(overflow)?).map_err(|_| overflow())
}

/// The beam set casacore keeps for a member's beams, which are listed channel
/// by channel with polarization fastest. As `SIImageStore::makeImageBeamSet`
/// and `restore` store them, one beam is the image's beam and more are a
/// channel × Stokes grid, equal or not: the shape `ImageInfo::checkBeamSet`
/// requires of an image with `channels` channels before it opens it. A
/// plane without a beam takes the largest one, as CASA's do. Beams that do
/// not fill whole channels are refused.
fn persisted_beam_set(
    beams: &[Option<RestoringBeam>],
    channels: usize,
) -> Result<ImageBeamSet, ProductsError> {
    if beams.is_empty() {
        return Ok(ImageBeamSet::default());
    }
    if let [Some(only)] = beams {
        return Ok(ImageBeamSet::new(gaussian_beam(*only)));
    }
    if channels == 0 || !beams.len().is_multiple_of(channels) {
        return Err(ProductsError::BeamGrid {
            beams: beams.len(),
            channels,
        });
    }
    let valid = beams.iter().flatten().copied().collect::<Vec<_>>();
    let filler = valid
        .iter()
        .copied()
        .max_by(|left, right| {
            beam_area(*left)
                .partial_cmp(&beam_area(*right))
                .expect("validated beam areas are finite")
        })
        .map(gaussian_beam)
        .unwrap_or_else(|| {
            let one_microarcsecond_rad = std::f64::consts::PI / (180.0 * 3_600_000_000.0);
            GaussianBeam::new(one_microarcsecond_rad, one_microarcsecond_rad, 0.0)
        });
    let polarizations = beams.len() / channels;
    Ok(ImageBeamSet::from_grid(
        beams
            .chunks(polarizations)
            .map(|channel| {
                channel
                    .iter()
                    .map(|beam| beam.map_or(filler, gaussian_beam))
                    .collect()
            })
            .collect(),
    ))
}

fn gaussian_beam(beam: RestoringBeam) -> GaussianBeam {
    GaussianBeam::new(
        beam.major_fwhm_rad(),
        beam.minor_fwhm_rad(),
        beam.position_angle_rad(),
    )
}

fn beam_area(beam: RestoringBeam) -> f64 {
    beam.major_fwhm_rad() * beam.minor_fwhm_rad()
}

const fn unit_label(unit: ProductUnit) -> &'static str {
    match unit {
        ProductUnit::NotApplicable | ProductUnit::Dimensionless | ProductUnit::VisibilityWeight => {
            ""
        }
        ProductUnit::JyPerBeam => "Jy/beam",
        ProductUnit::JyPerPixel => "Jy/pixel",
    }
}

const fn role_label(role: ProductRole) -> &'static str {
    match role {
        ProductRole::Psf(_) => "psf",
        ProductRole::Residual(_) => "residual",
        ProductRole::Model(_) => "model",
        ProductRole::RestoredImage(_) => "image",
        ProductRole::SumWeights(_) => "sumwt",
        ProductRole::CleanMask => "mask",
        ProductRole::Weight(_) => "weight",
        ProductRole::PrimaryBeam(_) => "pb",
        ProductRole::Sensitivity => "sensitivity",
        ProductRole::PbCorrectedImage(_) => "pbcor.image",
        ProductRole::SpectralIndex => "alpha",
        ProductRole::SpectralIndexError => "alpha.error",
        ProductRole::SpectralCurvature => "beta",
        ProductRole::PbCorrectedSpectralIndex => "alpha.pbcor",
        ProductRole::BeamMetadata => "beam",
        _ => "product",
    }
}

/// Preflight-lock every distinct existing target image (and its table subtables)
/// in sorted path order before exchanging any staged directory (#703).
fn acquire_replacement_locks(
    staged: &[StagedImage],
) -> Result<BTreeMap<PathBuf, ImageReplacementLock>, ProductsError> {
    let mut locks = BTreeMap::new();
    let targets: BTreeSet<&PathBuf> = staged.iter().map(|image| &image.target).collect();
    for target in targets {
        let lock = ImageReplacementLock::acquire(target).map_err(|error| match error {
            ImageReplacementError::InUse {
                image,
                table,
                reason,
            } => ProductsError::ImageInUse {
                path: image,
                table,
                reason,
            },
            ImageReplacementError::Io { path, source } => ProductsError::Io {
                operation: "locking",
                path,
                source,
            },
        })?;
        locks.insert(target.clone(), lock);
    }
    Ok(locks)
}

/// Publish a complete image from a private staging directory inside the
/// target's parent. An existing target is exchanged atomically after confirming
/// neither the target image nor any subtable (`mask0`, `logtable`, ...) is held
/// open by casacore or a locked `casa-rs` handle (#703); its old contents
/// remain at `staging` for the caller's staging guard to remove. Both containing
/// directories are synced before success is returned.
///
/// # Errors
///
/// [`std::io::ErrorKind::ResourceBusy`] if the target or a subtable is open,
/// invalid staging placement, unsupported directory exchange, or an I/O error.
/// A failed exchange leaves the previous target intact; a sync error after
/// publication can report failure with the complete new image already visible.
pub fn publish_staged_image(staging: &Path, target: &Path) -> std::io::Result<()> {
    let guard = ImageReplacementLock::acquire(target).map_err(|error| match error {
        ImageReplacementError::InUse {
            image,
            table,
            reason,
        } => std::io::Error::new(
            std::io::ErrorKind::ResourceBusy,
            format!(
                "cannot replace {} while {} is open ({reason})",
                image.display(),
                table.display()
            ),
        ),
        ImageReplacementError::Io { source, .. } => source,
    })?;
    publish_staged_image_unlocked(staging, target, &guard)
}

fn publish_staged_image_unlocked(
    staging: &Path,
    target: &Path,
    lock: &ImageReplacementLock,
) -> std::io::Result<()> {
    let parent = target.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "product target has no parent directory",
        )
    })?;
    if staging.parent().and_then(Path::parent) != Some(parent) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "product staging must be private to the output directory",
        ));
    }
    lock.publish_directory(staging, target)?;
    File::open(parent).and_then(|directory| directory.sync_all())?;
    File::open(
        staging
            .parent()
            .expect("validated private output directory"),
    )
    .and_then(|directory| directory.sync_all())?;
    Ok(())
}

fn pixel_mask_planes(mask: ndarray::ArrayD<bool>) -> Vec<bool> {
    let mut planes = Vec::with_capacity(mask.len());
    for channel in mask.axis_iter(ndarray::Axis(3)) {
        for pol in channel.axis_iter(ndarray::Axis(2)) {
            planes.extend(pol.iter().copied());
        }
    }
    planes
}

#[cfg(test)]
mod tests {
    use super::{CasaImageDomainOutput, CasaImageWriter, persisted_beam_set};
    use crate::{ProductsError, RestoringBeam};
    use casa_coordinates::CoordinateSystem;
    use casa_imaging_model::ImageDomainRole;

    #[test]
    fn beam_metadata_demand_scales_with_planes_and_bounds_keyword_storage() {
        let mut previous = 0;
        for count in [1, 16, 512, 16_384] {
            let bytes = super::beam_metadata_residency_bytes(count).unwrap();
            assert!(bytes > previous);
            previous = bytes;
        }
        let beams = (0..16)
            .map(|index| {
                Some(RestoringBeam::new(2.0e-6 + index as f64 * 1.0e-8, 1.0e-6, 0.0).unwrap())
            })
            .collect::<Vec<_>>();
        let record_bytes = persisted_beam_set(&beams, 16)
            .expect("a beam grid")
            .to_record()
            .retained_heap_bytes()
            .unwrap();
        assert!(super::beam_metadata_residency_bytes(16).unwrap() >= 4 * record_bytes as u64);
        assert!(super::beam_metadata_residency_bytes(usize::MAX).is_err());
    }

    #[test]
    fn domain_outputs_bind_every_role() {
        let main = CasaImageDomainOutput::new(
            ImageDomainRole::Main,
            "main".into(),
            CoordinateSystem::new(),
        );
        let outlier = CasaImageDomainOutput::new(
            ImageDomainRole::Outlier("north".into()),
            "north".into(),
            CoordinateSystem::new(),
        );
        let writer = CasaImageWriter::for_domains([main, outlier]);
        assert_eq!(writer.domains.len(), 2);
    }

    #[test]
    fn alternate_coordinates_name_every_domain_once() {
        let writer = CasaImageWriter::new("main".into(), CoordinateSystem::new());
        let check = |coordinates| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                writer.with_coordinates(coordinates)
            }))
            .is_err()
        };
        assert!(check(Vec::new()));
        assert!(check(vec![(
            ImageDomainRole::Outlier("north".into()),
            CoordinateSystem::new()
        )]));
        assert!(check(vec![
            (ImageDomainRole::Main, CoordinateSystem::new()),
            (ImageDomainRole::Main, CoordinateSystem::new()),
        ]));
    }

    #[test]
    fn blank_beam_slots_use_the_largest_valid_casa_persistence_filler() {
        let small = RestoringBeam::new(2.0e-6, 1.0e-6, 0.1).expect("small beam");
        let large = RestoringBeam::new(4.0e-6, 3.0e-6, -0.2).expect("large beam");
        let persisted =
            persisted_beam_set(&[Some(small), None, Some(large)], 3).expect("a beam grid");

        assert_eq!(persisted.shape(), (3, 1));
        assert_eq!(persisted.beam(0, 0).major, small.major_fwhm_rad());
        assert_eq!(persisted.beam(1, 0).major, large.major_fwhm_rad());
        assert_eq!(persisted.beam(2, 0).major, large.major_fwhm_rad());
    }

    #[test]
    fn equal_beams_of_several_planes_stay_a_grid_as_casa_stores_them() {
        let beam = RestoringBeam::new(2.0e-6, 1.0e-6, 0.1).expect("beam");
        assert_eq!(
            persisted_beam_set(&[Some(beam)], 1)
                .expect("a beam grid")
                .shape(),
            (1, 1)
        );
        assert!(
            persisted_beam_set(&[Some(beam)], 1)
                .expect("a beam grid")
                .single_beam()
                .is_some()
        );
        let continuum_iv = persisted_beam_set(&[Some(beam), Some(beam)], 1).expect("a beam grid");
        assert_eq!(continuum_iv.shape(), (1, 2));
        assert!(continuum_iv.single_beam().is_none());
    }

    #[test]
    fn a_cube_of_several_stokes_keeps_a_channel_by_stokes_beam_grid() {
        // casacore opens an image only when its beam set has one beam per
        // channel and Stokes plane (`ImageInfo::checkBeamSet`).
        let beam = |major| Some(RestoringBeam::new(major, 1.0e-6, 0.0).expect("beam"));
        let beams = [
            beam(2.0e-6),
            beam(3.0e-6),
            beam(4.0e-6),
            beam(5.0e-6),
            beam(6.0e-6),
            beam(7.0e-6),
        ];
        let persisted = persisted_beam_set(&beams, 3).expect("a beam grid");

        assert_eq!(persisted.shape(), (3, 2));
        assert_eq!(persisted.beam(1, 0).major, 4.0e-6);
        assert_eq!(persisted.beam(1, 1).major, 5.0e-6);
        assert_eq!(persisted.beam(2, 1).major, 7.0e-6);
        let record = persisted.to_record();
        let restored = casa_images::ImageBeamSet::from_record(&record).expect("record");
        assert_eq!(restored.shape(), (3, 2));
        assert!((restored.beam(2, 0).major - 6.0e-6).abs() < 1.0e-15);
    }

    #[test]
    fn beams_that_do_not_fill_whole_channels_are_refused() {
        let beam = Some(RestoringBeam::new(2.0e-6, 1.0e-6, 0.1).expect("beam"));
        assert!(matches!(
            persisted_beam_set(&[beam, beam, beam], 2),
            Err(ProductsError::BeamGrid {
                beams: 3,
                channels: 2
            })
        ));
        assert!(persisted_beam_set(&[beam, beam], 0).is_err());
    }

    #[test]
    fn all_blank_beam_slots_use_only_the_casa_imageinfo_placeholder() {
        let persisted = persisted_beam_set(&[None, None], 2).expect("a beam grid");
        let filler = persisted.beam(0, 0);
        assert_eq!(persisted.shape(), (2, 1));
        assert!(filler.major > 0.0);
        assert_eq!(filler.major, filler.minor);
        assert_eq!(persisted.beam(1, 0), filler);
    }

    #[test]
    fn individual_outputs_replace_atomically_and_failed_sets_require_rerun() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("image");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("pixels"), b"old").unwrap();
        let private = tempfile::tempdir_in(root.path()).unwrap();
        let staged = private.path().join("image");
        std::fs::create_dir(&staged).unwrap();
        std::fs::write(staged.join("pixels"), b"new").unwrap();
        super::publish_staged_image(&staged, &target).unwrap();
        assert_eq!(std::fs::read(target.join("pixels")).unwrap(), b"new");
        assert_eq!(std::fs::read(staged.join("pixels")).unwrap(), b"old");
        let missing = private.path().join("missing");
        assert!(super::publish_staged_image(&missing, &target).is_err());
        assert_eq!(std::fs::read(target.join("pixels")).unwrap(), b"new");
    }

    #[cfg(unix)]
    #[test]
    fn publish_staged_image_refuses_in_process_held_image() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("held.image");
        let mut image =
            casa_images::PagedImage::<f32>::create(vec![4, 4], CoordinateSystem::new(), &target)
                .unwrap();
        image.save().unwrap();
        drop(image);

        let held = casa_images::AnyPagedImage::open_with_lock(&target, 1).unwrap();
        let private = tempfile::tempdir_in(root.path()).unwrap();
        let staged = private.path().join("held.image");
        std::fs::create_dir(&staged).unwrap();
        let err = super::publish_staged_image(&staged, &target).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::ResourceBusy);
        drop(held);
    }
}
