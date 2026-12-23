// SPDX-License-Identifier: LGPL-3.0-or-later
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use super::xml::{Row, keyed, lookup, table};
use super::{
    ArchiveMetadata, CorrelationMode, FlagCommand, Joins, MainEntry, ProcessorKind, Result,
    invalid, row, unsupported,
};
use crate::subtable_rows::{b, f, f64_array, i, s, string_array};

fn processors(root: &Path, out: &mut ArchiveMetadata, j: &mut Joins) -> Result<()> {
    let modes = keyed(root, "CorrelatorMode", "correlatorModeId")?;
    for (id, r) in keyed(root, "Processor", "processorId")? {
        let typ = r.get("processorType")?;
        let mode = r
            .get("modeId")?
            .rsplit_once('_')
            .ok_or_else(|| invalid("invalid processor mode"))?
            .1
            .parse()
            .map_err(|_| invalid("invalid processor mode ID"))?;
        let subtype = if typ == "CORRELATOR" {
            lookup(&modes, "CorrelatorMode", r.id("modeId", "CorrelatorMode")?)?
                .get("correlatorName")?
        } else {
            r.get("processorSubType")?
        };
        j.processors.insert(id, j.processors.len());
        out.push(
            "PROCESSOR",
            row([
                ("TYPE", s(typ)),
                ("SUB_TYPE", s(subtype)),
                ("TYPE_ID", i(-1)),
                ("MODE_ID", i(mode)),
                ("FLAG_ROW", b(false)),
            ]),
        )?;
    }
    Ok(())
}
fn observations(
    root: &Path,
    execs: &BTreeSet<usize>,
    out: &mut ArchiveMetadata,
    j: &mut Joins,
) -> Result<()> {
    let schedule = keyed(root, "SBSummary", "sBSummaryId")?;
    for (id, r) in keyed(root, "ExecBlock", "execBlockId")? {
        if !execs.contains(&id) {
            continue;
        }
        let telescope = r.get("telescopeName")?;
        if !matches!(telescope, "ALMA" | "EVLA") {
            return Err(unsupported(format!("telescope {telescope}")));
        }
        let range = [
            r.num::<i64>("startTime")? as f64 / 1e9,
            r.num::<i64>("endTime")? as f64 / 1e9,
        ];
        let project = r.entity(if r.opt("projectUID").is_some() {
            "projectUID"
        } else {
            "projectId"
        })?;
        let sb = lookup(&schedule, "SBSummary", r.id("sBSummaryId", "SBSummary")?)?;
        let labels = [
            format!("SchedulingBlock {}", sb.entity("sbSummaryUID")?),
            format!("ExecBlock {}", r.entity("execBlockUID")?),
        ];
        let log = if r.opt("numObservingLog").is_some() {
            r.vec::<String>("observingLog")?
        } else {
            vec![r.get("observingLog")?.to_owned()]
        };
        let logs: Vec<&str> = if log.is_empty() {
            vec![""]
        } else {
            log.iter().map(String::as_str).collect()
        };
        j.observations.insert(id, j.observations.len());
        j.telescopes.insert(id, telescope.into());
        out.push(
            "OBSERVATION",
            row([
                ("TELESCOPE_NAME", s(telescope)),
                ("TIME_RANGE", f64_array(&range, vec![2])),
                ("OBSERVER", s(r.get("observerName")?)),
                ("LOG", string_array(&logs, vec![logs.len()])),
                ("SCHEDULE_TYPE", s(telescope)),
                ("SCHEDULE", string_array(&[&labels[0], &labels[1]], vec![2])),
                ("PROJECT", s(project)),
                (
                    "RELEASE_DATE",
                    f(r.optional::<i64>("releaseDate")?.unwrap_or(0) as f64 / 86_400e9),
                ),
                ("FLAG_ROW", b(false)),
            ]),
        )?;
    }
    Ok(())
}

type StateKey = (bool, bool, u32, String);
fn state_id(
    subscan: u32,
    obs_mode: &str,
    states: &BTreeMap<usize, Row>,
    ids: &mut BTreeMap<StateKey, usize>,
    out: &mut ArchiveMetadata,
) -> Result<usize> {
    // sdm::fillState visits every State row for each Main row. The final
    // inserted or matched ID is the one copied to the visibility records.
    let mut selected = None;
    for r in states.values() {
        let sig = r.num("sig")?;
        let reference = r.num("ref")?;
        let key = (sig, reference, subscan, obs_mode.to_owned());
        let next = ids.len();
        if let Some(&id) = ids.get(&key) {
            selected = Some(id);
            continue;
        }
        out.push(
            "STATE",
            row([
                ("SIG", b(sig)),
                ("REF", b(reference)),
                ("CAL", f(0.0)),
                ("LOAD", f(0.0)),
                ("SUB_SCAN", i(subscan as i32)),
                ("OBS_MODE", s(obs_mode)),
                ("FLAG_ROW", b(false)),
            ]),
        )?;
        ids.insert(key, next);
        selected = Some(next);
    }
    selected.ok_or_else(|| invalid("empty State"))
}
fn joined(ids: Vec<usize>, map: &BTreeMap<usize, usize>, kind: &str) -> Result<Vec<usize>> {
    ids.into_iter()
        .map(|id| lookup(map, kind, id).copied())
        .collect()
}

fn main_entry(
    root: &Path,
    r: &Row,
    config_id: usize,
    config: &Row,
    j: &Joins,
    state: usize,
) -> Result<MainEntry> {
    let processor_kind = match config.get("processorType")? {
        "CORRELATOR" => ProcessorKind::Correlator,
        "RADIOMETER" => ProcessorKind::Radiometer,
        other => return Err(unsupported(format!("processor type {other}"))),
    };
    let correlation_mode = match (processor_kind, config.get("correlationMode")?) {
        (ProcessorKind::Correlator, "CROSS_AND_AUTO") => CorrelationMode::CrossAndAuto,
        (ProcessorKind::Correlator | ProcessorKind::Radiometer, "AUTO_ONLY") => {
            CorrelationMode::AutoOnly
        }
        (_, mode) => {
            return Err(unsupported(format!(
                "correlation mode {mode} for processor {:?}",
                processor_kind
            )));
        }
    };
    if processor_kind == ProcessorKind::Correlator
        && config.vec::<String>("atmPhaseCorrection")? != ["AP_UNCORRECTED"]
    {
        return Err(unsupported(
            "correlator configuration requires AP_UNCORRECTED atmospheric phase correction",
        ));
    }
    if config.num::<usize>("numFeed")? != 1 {
        return Err(unsupported("configuration with more than one feed"));
    }
    if !matches!(r.get("timeSampling")?, "INTEGRATION" | "SUBINTEGRATION") {
        return Err(unsupported("unknown time sampling"));
    }
    let antennas = joined(config.tags("antennaId", "Antenna")?, &j.antennas, "Antenna")?;
    let feeds = config.arr::<i32>("feedId", &[antennas.len()])?;
    let descriptions = joined(
        config.tags("dataDescriptionId", "DataDescription")?,
        &j.descriptions,
        "DataDescription",
    )?;
    let min_antennas = if correlation_mode == CorrelationMode::CrossAndAuto {
        2
    } else {
        1
    };
    if antennas.len() != config.num::<usize>("numAntenna")?
        || antennas.len() != r.num::<usize>("numAntenna")?
        || descriptions.len() != config.num::<usize>("numDataDescription")?
        || antennas.len() < min_antennas
        || descriptions.is_empty()
    {
        return Err(invalid("configuration cardinalities disagree with Main"));
    }
    if antennas.iter().collect::<BTreeSet<_>>().len() != antennas.len()
        || descriptions.iter().collect::<BTreeSet<_>>().len() != descriptions.len()
    {
        return Err(invalid("duplicate antenna or description in configuration"));
    }
    let uid = r.entity(if r.opt("dataUID").is_some() {
        "dataUID"
    } else {
        "dataOid"
    })?;
    if !uid.starts_with("uid://")
        || !uid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b":/_-".contains(&b))
    {
        return Err(invalid("invalid Main data UID"));
    }
    let name = uid.replace([':', '/'], "_");
    Ok(MainEntry {
        bdf: root.join("ASDMBinary").join(name),
        uid: uid.into(),
        telescope: lookup(
            &j.telescopes,
            "ExecBlock",
            r.id("execBlockId", "ExecBlock")?,
        )?
        .clone(),
        config_id,
        processor_kind,
        correlation_mode,
        scan: r.num("scanNumber")?,
        subscan: r.num("subscanNumber")?,
        field: *lookup(&j.fields, "Field", r.id("fieldId", "Field")?)?,
        observation: *lookup(
            &j.observations,
            "ExecBlock",
            r.id("execBlockId", "ExecBlock")?,
        )?,
        processor: *lookup(
            &j.processors,
            "Processor",
            config.id("processorId", "Processor")?,
        )?,
        state,
        antennas,
        feeds,
        descriptions,
        num_integrations: r.num("numIntegration")?,
    })
}
pub(super) fn selected_main(
    root: &Path,
    requested: &[(u32, u32)],
    out: &mut ArchiveMetadata,
    j: &mut Joins,
) -> Result<Vec<(i64, i64)>> {
    let mut scans = BTreeMap::new();
    let mut ranges = Vec::new();
    let mut execs = BTreeSet::new();
    for r in table(root, "Scan")?.rows {
        let scan = r.num::<u32>("scanNumber")?;
        if !requested.is_empty() && !requested.iter().any(|&(lo, hi)| (lo..=hi).contains(&scan)) {
            continue;
        }
        let eb = r.id("execBlockId", "ExecBlock")?;
        execs.insert(eb);
        let span = (r.num("startTime")?, r.num("endTime")?);
        if span.0 >= span.1 {
            return Err(invalid("empty scan interval"));
        }
        ranges.push(span);
        if scans
            .insert((eb, scan), r.vec::<String>("scanIntent")?)
            .is_some()
        {
            return Err(invalid("duplicate Scan key"));
        }
    }
    if scans.is_empty() {
        return Err(invalid("no matching scans"));
    }
    let mut subscans = BTreeMap::new();
    for r in table(root, "Subscan")?.rows {
        let key = (
            r.id("execBlockId", "ExecBlock")?,
            r.num::<u32>("scanNumber")?,
            r.num::<u32>("subscanNumber")?,
        );
        if subscans
            .insert(key, r.get("subscanIntent")?.to_owned())
            .is_some()
        {
            return Err(invalid("duplicate Subscan key"));
        }
    }
    processors(root, out, j)?;
    observations(root, &execs, out, j)?;
    let configs = keyed(root, "ConfigDescription", "configDescriptionId")?;
    let states = keyed(root, "State", "stateId")?;
    let mut state_ids = BTreeMap::new();
    for r in table(root, "Main")?.rows {
        let eb = r.id("execBlockId", "ExecBlock")?;
        let scan = r.num::<u32>("scanNumber")?;
        let sub = r.num("subscanNumber")?;
        let Some(intents) = scans.get(&(eb, scan)) else {
            continue;
        };
        let sub_intent = subscans
            .get(&(eb, scan, sub))
            .ok_or_else(|| invalid("unresolved subscan"))?;
        let mode = intents
            .iter()
            .map(|intent| format!("{intent}#{sub_intent}"))
            .collect::<Vec<_>>()
            .join(",");
        if r.num::<usize>("numIntegration")? == 0 || r.optional::<u64>("dataSize")? == Some(0) {
            continue;
        }
        let config_id = r.id("configDescriptionId", "ConfigDescription")?;
        let config = lookup(&configs, "ConfigDescription", config_id)?;
        let raw_states = r.tags("stateId", "State")?;
        if raw_states.len() != r.num::<usize>("numAntenna")?
            || raw_states.iter().any(|s| !states.contains_key(s))
        {
            return Err(invalid("invalid Main state association"));
        }
        let state = state_id(sub, &mode, &states, &mut state_ids, out)?;
        out.main
            .push(main_entry(root, &r, config_id, config, j, state)?);
    }
    if out.main.is_empty() {
        return Err(invalid("no matching Main rows"));
    }
    Ok(ranges)
}

pub(super) fn flags(rows: Vec<Row>, out: &mut ArchiveMetadata, j: &Joins) -> Result<()> {
    for r in rows {
        if r.opt("pairedAntennaId").is_some() {
            return Err(unsupported("paired-antenna online flag command"));
        }
        let antennas = joined(r.tags("antennaId", "Antenna")?, &j.antennas, "Antenna")?;
        let windows = if r.opt("spectralWindowId").is_some() {
            joined(
                r.tags("spectralWindowId", "SpectralWindow")?,
                &j.windows,
                "SpectralWindow",
            )?
        } else {
            vec![]
        };
        let polarizations = if r.opt("polarizationType").is_some() {
            r.vec::<String>("polarizationType")?
        } else {
            vec![]
        };
        if antennas.len() != r.num::<usize>("numAntenna")?
            || r.optional::<usize>("numSpectralWindow")?
                .is_some_and(|n| n != windows.len())
            || r.optional::<usize>("numPolarizationType")?
                .is_some_and(|n| n != polarizations.len())
        {
            return Err(invalid("online flag command selection count"));
        }
        let start_ns = r.num("startTime")?;
        let end_ns = r.num("endTime")?;
        if end_ns < start_ns {
            return Err(invalid("backwards flag interval"));
        }
        out.flags.push(FlagCommand {
            start_ns,
            end_ns,
            antennas,
            windows,
            polarization_types: polarizations,
            reason: r.get("reason")?.to_owned(),
        });
    }
    Ok(())
}
