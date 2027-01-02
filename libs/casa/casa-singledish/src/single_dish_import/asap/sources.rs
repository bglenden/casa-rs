// SPDX-License-Identifier: LGPL-3.0-or-later
//! Source and field identities from ASAP scan-table rows.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use casa_core::RecordValue;
use casa_tables::Table;

use super::asap_row::{finite_doubles, finite_number, integer, invalid, string, strings};
use super::{DAY, direction, tag_rows};
use crate::single_dish_import::{Field, Source};
use casa_ms::MsResult;

pub(super) fn split_sources(
    rows: &[&RecordValue],
    molecules: &Table,
) -> MsResult<(Vec<Source>, HashMap<String, i32>)> {
    let molecule_rows = tag_rows(molecules)?;
    let mut sources = BTreeMap::new();
    for &row in rows {
        let key = (string(row, "SRCNAME")?, integer(row, "IFNO")?);
        let time = finite_number(row, "TIME")?;
        let interval = finite_number(row, "INTERVAL")?;
        let times = sources
            .entry(key)
            .or_insert((row, time, time, interval, interval));
        if time < times.1 {
            times.1 = time;
            times.3 = interval;
        }
        if time > times.2 {
            times.2 = time;
            times.4 = interval;
        }
    }
    let mut ids = HashMap::new();
    let mut result = Vec::with_capacity(sources.len());
    for ((name, window), (row, first, last, first_interval, last_interval)) in sources {
        let next_id = i32::try_from(ids.len()).map_err(|_| invalid("SRCNAME"))?;
        let id = *ids.entry(name.to_string()).or_insert(next_id);
        let before = first * DAY - 0.5 * first_interval;
        let after = last * DAY + 0.5 * last_interval;
        let mid = 0.5 * (before + after);
        let span = after - before;
        if !before.is_finite() || !after.is_finite() || !mid.is_finite() || !span.is_finite() {
            return Err(invalid("TIME"));
        }
        let molecule = molecule_rows.get(&integer(row, "MOLECULE_ID")?);
        let rest_frequencies = molecule
            .and_then(|value| finite_doubles(value, "RESTFREQUENCY").ok())
            .unwrap_or_default();
        let transitions = molecule
            .and_then(|value| strings(value, "NAME").ok())
            .unwrap_or_default();
        result.push(Source {
            id,
            name: name.into(),
            window,
            time: mid,
            interval: span,
            direction: finite_doubles(row, "SRCDIRECTION")?
                .try_into()
                .map_err(|_| invalid("SRCDIRECTION"))?,
            proper_motion: finite_doubles(row, "SRCPROPERMOTION")?
                .try_into()
                .map_err(|_| invalid("SRCPROPERMOTION"))?,
            rest_frequencies,
            transitions,
            velocity: finite_number(row, "SRCVELOCITY")?,
        });
    }
    Ok((result, ids))
}

pub(super) fn fields(
    rows: &[&RecordValue],
    sources: &HashMap<String, i32>,
) -> MsResult<(Vec<Field>, HashMap<String, i32>)> {
    let mut by_name = BTreeMap::new();
    for &row in rows {
        by_name.entry(string(row, "FIELDNAME")?).or_insert(row);
    }
    let count = i32::try_from(by_name.len()).map_err(|_| invalid("FIELDNAME"))?;
    let mut available = (0..count).collect::<BTreeSet<_>>();
    let mut ids = HashMap::new();
    let mut result = Vec::with_capacity(by_name.len());
    for (label, row) in by_name {
        let (name, claim) = label.split_once("__").unwrap_or((label, ""));
        let requested = claim.parse::<i32>().ok().filter(|id| available.remove(id));
        let id = requested
            .or_else(|| available.pop_first())
            .ok_or_else(|| invalid("FIELDNAME"))?;
        ids.insert(label.to_string(), id);
        let source_id = sources
            .get(string(row, "SRCNAME")?)
            .copied()
            .ok_or_else(|| invalid("SRCNAME"))?;
        let time = finite_number(row, "TIME")? * DAY;
        if !time.is_finite() {
            return Err(invalid("TIME"));
        }
        result.push(Field {
            id,
            name: name.into(),
            source_id,
            time,
            direction: direction(row, "SRCDIRECTION")?,
        });
    }
    result.sort_unstable_by_key(|field| field.id);
    Ok((result, ids))
}
