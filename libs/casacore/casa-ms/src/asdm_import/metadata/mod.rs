// SPDX-License-Identifier: LGPL-3.0-or-later
//! Archive identities and measured quantities, normalized before either writer runs.
mod ancillary;
mod binary;
mod catalogue;
mod selection;
mod xml;
pub(crate) use ancillary::ancillary_table;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use casa_core::{RecordField, RecordValue, Value};

use super::ImportOptions;
use crate::asdm_table::AsdmTableError;
use xml::{keyed, supplemental_rows, table};

#[derive(Debug, thiserror::Error)]
pub(crate) enum MetadataError {
    #[error("ASDM metadata I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("ASDM XML: {0}")]
    Xml(#[from] quick_xml::Error),
    #[error(transparent)]
    Field(#[from] AsdmTableError),
    #[error("ASDM metadata requires {required} bytes, budget is {budget} bytes")]
    Budget { required: usize, budget: usize },
    #[error("invalid ASDM metadata: {0}")]
    Invalid(String),
    #[error("unsupported ASDM metadata profile: {0}")]
    Unsupported(String),
}
type Result<T> = std::result::Result<T, MetadataError>;
fn invalid(msg: impl Into<String>) -> MetadataError {
    MetadataError::Invalid(msg.into())
}
fn unsupported(msg: impl Into<String>) -> MetadataError {
    MetadataError::Unsupported(msg.into())
}

#[derive(Default, Debug)]
pub(crate) struct ArchiveMetadata {
    limit: usize,
    row_bytes: usize,
    index_bytes: usize,
    pub main: Vec<MainEntry>,
    pub antennas: Vec<Antenna>,
    pub fields: Vec<Field>,
    pub windows: Vec<Window>,
    pub polarizations: Vec<Polarization>,
    pub descriptions: Vec<Description>,
    pub flags: Vec<FlagCommand>,
    pub tables: BTreeMap<String, Vec<RecordValue>>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProcessorKind {
    Correlator,
    Radiometer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CorrelationMode {
    CrossAndAuto,
    AutoOnly,
}

#[derive(Debug)]
pub(crate) struct MainEntry {
    pub bdf: PathBuf,
    pub uid: String,
    pub telescope: String,
    pub config_id: usize,
    pub processor_kind: ProcessorKind,
    pub correlation_mode: CorrelationMode,
    pub scan: u32,
    pub subscan: u32,
    pub field: usize,
    pub observation: usize,
    pub processor: usize,
    pub state: usize,
    pub antennas: Vec<usize>,
    pub feeds: Vec<i32>,
    pub descriptions: Vec<usize>,
    pub num_integrations: usize,
}
#[derive(Debug)]
pub(crate) struct Antenna {
    pub name: String,
    pub station_position: [f64; 3],
}
#[derive(Debug)]
pub(crate) struct Field {
    pub phase_dir: [f64; 2],
}
#[derive(Debug)]
pub(crate) struct Window {
    pub name: String,
    pub baseband: String,
    pub frequencies: Vec<f64>,
    pub effective_bw: Vec<f64>,
}
#[derive(Debug, PartialEq)]
pub(crate) struct Polarization {
    pub products: Vec<String>,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Description {
    pub window: usize,
    pub polarization: usize,
}
#[derive(Debug)]
pub(crate) struct FlagCommand {
    pub start_ns: i64,
    pub end_ns: i64,
    pub reason: String,
    pub antennas: Vec<usize>,
    pub windows: Vec<usize>,
    pub polarization_types: Vec<String>,
}

fn row(values: impl IntoIterator<Item = (&'static str, Value)>) -> RecordValue {
    RecordValue::new(
        values
            .into_iter()
            .map(|(name, value)| RecordField::new(name, value))
            .collect(),
    )
}
impl ArchiveMetadata {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.row_bytes.saturating_add(self.index_bytes)
    }
    fn admit(&self, additional: usize) -> Result<()> {
        let required = self
            .row_bytes
            .checked_add(self.index_bytes)
            .and_then(|used| used.checked_add(additional))
            .ok_or_else(|| invalid("metadata size overflow"))?;
        if required > self.limit {
            return Err(MetadataError::Budget {
                required,
                budget: self.limit,
            });
        }
        Ok(())
    }
    fn push(&mut self, tab: &str, values: RecordValue) -> Result<()> {
        let retained = values
            .retained_heap_bytes()
            .ok_or_else(|| invalid("metadata size overflow"))?
            .checked_add(2 * size_of::<RecordValue>())
            .ok_or_else(|| invalid("metadata size overflow"))?;
        self.admit(retained)?;
        self.row_bytes = self.row_bytes.saturating_add(retained);
        self.tables.entry(tab.to_owned()).or_default().push(values);
        Ok(())
    }
    fn count_indexes(&mut self) -> Result<()> {
        fn buf<T>(v: &Vec<T>) -> usize {
            v.capacity().saturating_mul(size_of::<T>())
        }
        let mut bytes = 0usize;
        let mut add = |n: usize| bytes = bytes.saturating_add(n);
        add(buf(&self.main));
        add(buf(&self.antennas));
        add(buf(&self.fields));
        add(buf(&self.windows));
        add(buf(&self.polarizations));
        add(buf(&self.descriptions));
        add(buf(&self.flags));
        for e in &self.main {
            add(e.bdf.capacity());
            add(e.uid.capacity());
            add(e.telescope.capacity());
            add(buf(&e.antennas));
            add(buf(&e.feeds));
            add(buf(&e.descriptions));
        }
        for a in &self.antennas {
            add(a.name.capacity());
        }
        for w in &self.windows {
            add(w.name.capacity());
            add(w.baseband.capacity());
            add(buf(&w.frequencies));
            add(buf(&w.effective_bw));
        }
        for p in &self.polarizations {
            add(buf(&p.products));
            for s in &p.products {
                add(s.capacity());
            }
        }
        for f in &self.flags {
            add(f.reason.capacity());
            add(buf(&f.antennas));
            add(buf(&f.windows));
            add(buf(&f.polarization_types));
            for s in &f.polarization_types {
                add(s.capacity());
            }
        }
        self.index_bytes = bytes;
        self.admit(0)
    }
}

#[derive(Default)]
struct Joins {
    antennas: BTreeMap<usize, usize>,
    fields: BTreeMap<usize, usize>,
    windows: BTreeMap<usize, usize>,
    descriptions: BTreeMap<usize, usize>,
    processors: BTreeMap<usize, usize>,
    observations: BTreeMap<usize, usize>,
    telescopes: BTreeMap<usize, String>,
}
// The XML reader retains rows and owned field names/values while resolving joins.
// Reserve the input text plus space for a pair of owned strings, their map
// links and the row slot per minimum-sized XML element. Unselected archives'
// binary payloads and unconsumed XML tables do not enter this estimate.
fn xml_allowance(root: &Path, opts: &ImportOptions) -> Result<usize> {
    let mut bytes = 0usize;
    for name in [
        "ASDM",
        "Station",
        "Antenna",
        "Field",
        "Polarization",
        "SpectralWindow",
        "DataDescription",
        "Main",
        "Scan",
        "Subscan",
        "ConfigDescription",
        "ExecBlock",
        "SBSummary",
        "Processor",
        "CorrelatorMode",
        "State",
        "Feed",
        "Receiver",
        "Source",
        "Weather",
        "CalDevice",
        "Flag",
        "SysCal",
    ] {
        if (name == "Flag" && !opts.process_flags)
            || (name == "CalDevice" && !opts.process_caldevice)
        {
            continue;
        }
        match std::fs::metadata(root.join(format!("{name}.xml"))) {
            Ok(file) => {
                if !file.is_file() {
                    return Err(invalid(format!("{name}.xml is not a regular file")));
                }
                bytes = bytes.saturating_add(usize::try_from(file.len()).unwrap_or(usize::MAX));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    let field_slot = size_of::<(String, String)>() + 2 * size_of::<usize>() + size_of::<xml::Row>();
    Ok(bytes.saturating_add((bytes / 4).saturating_mul(field_slot)))
}

pub(crate) fn read_metadata(
    root: &Path,
    scans: &[(u32, u32)],
    options: &ImportOptions,
) -> Result<ArchiveMetadata> {
    let xml_bytes = xml_allowance(root, options)?;
    let limit = options
        .memory_bytes
        .checked_sub(xml_bytes)
        .ok_or(MetadataError::Budget {
            required: xml_bytes,
            budget: options.memory_bytes,
        })?;
    let manifest = table(root, "ASDM")?;
    if !matches!(manifest.version.as_deref(), None | Some("3")) {
        return Err(unsupported(format!(
            "schema version {:?}",
            manifest.version
        )));
    }
    let mut cardinalities = BTreeMap::new();
    for r in &manifest.rows {
        let name = r.get("Name")?.to_string();
        let count = r.num::<usize>("NumberRows")?;
        if cardinalities.insert(name.clone(), count).is_some() {
            return Err(invalid(format!("duplicate ASDM manifest entry {name}")));
        }
    }
    let flag_rows = if options.process_flags {
        supplemental_rows(root, "Flag", cardinalities.get("Flag").copied())?
    } else {
        Vec::new()
    };
    let caldevice_rows = if options.process_caldevice {
        supplemental_rows(root, "CalDevice", cardinalities.get("CalDevice").copied())?
    } else {
        Vec::new()
    };
    let stations = keyed(root, "Station", "stationId")?;
    let mut out = ArchiveMetadata {
        limit,
        ..Default::default()
    };
    let mut joins = Joins::default();
    catalogue::antennas(root, &stations, &mut out, &mut joins)?;
    catalogue::fields(root, &mut out, &mut joins)?;
    catalogue::spectra(root, &mut out, &mut joins)?;
    let times = selection::selected_main(root, scans, &mut out, &mut joins)?;
    let syscal = supplemental_rows(root, "SysCal", cardinalities.get("SysCal").copied())?;
    ancillary::syscals(syscal, &times, &joins, &mut out)?;
    ancillary::read(root, &times, &stations, &joins, &mut out)?;
    ancillary::caldevices(caldevice_rows, &times, &joins, &mut out)?;
    selection::flags(flag_rows, &mut out, &joins)?;
    out.count_indexes()?;
    drop(stations);
    out.limit = options.memory_bytes;
    binary::read(root, &times, &cardinalities, &joins, &mut out, options)?;
    Ok(out)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod hardening_tests {
    use super::*;
    use crate::asdm_import::OutputFormat;

    fn test_opts(root: &Path) -> ImportOptions {
        ImportOptions {
            input: root.to_path_buf(),
            output: root.join("out.ms"),
            format: OutputFormat::Msv2,
            scans: String::new(),
            process_flags: false,
            apply_flags: false,
            process_pointing: false,
            process_caldevice: false,
            process_syspower: false,
            asis: String::new(),
            bdfflags: false,
            flag_backup: false,
            flag_time_buffer_s: 0.0,
            memory_bytes: 1 << 20,
        }
    }

    #[test]
    fn admit_rejects_usize_overflow_even_when_limit_is_max() {
        let out = ArchiveMetadata {
            limit: usize::MAX,
            row_bytes: usize::MAX - 8,
            ..Default::default()
        };
        assert!(matches!(out.admit(16), Err(MetadataError::Invalid(_))));
    }

    #[test]
    fn xml_allowance_rejects_directory_named_as_xml_table() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("ASDM.xml")).unwrap();
        let err = xml_allowance(tmp.path(), &test_opts(tmp.path())).unwrap_err();
        assert!(
            matches!(err, MetadataError::Invalid(ref msg) if msg.contains("not a regular file")),
            "{err}"
        );
    }

    #[test]
    fn read_metadata_rejects_duplicate_asdm_manifest_table_names() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(
            tmp.path().join("ASDM.xml"),
            "<ASDM schemaVersion=\"3\">\
             <Table><Name>Main</Name><NumberRows>1</NumberRows></Table>\
             <Table><Name>Main</Name><NumberRows>2</NumberRows></Table>\
             </ASDM>",
        )
        .unwrap();
        let err = read_metadata(tmp.path(), &[], &test_opts(tmp.path())).unwrap_err();
        assert!(
            matches!(err, MetadataError::Invalid(ref msg) if msg.contains("duplicate ASDM manifest")),
            "{err}"
        );
    }
}
