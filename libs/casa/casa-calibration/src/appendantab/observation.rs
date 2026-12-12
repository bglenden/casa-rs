// SPDX-License-Identifier: LGPL-3.0-or-later
//! Map station records into the dense XRADIO calibration axes.

use super::compute::{Gain, Metadata, Tsys, message};
use casa_ms::observation_io::{
    AntennaGainCurve, Msv4Observation, SystemTemperatures, persisted_namespace,
};

pub(super) fn metadata(ms: &Msv4Observation) -> Result<Metadata, String> {
    let ids = ms.catalogue().partition_ids();
    let [id] = ids.as_slice() else {
        return Err("ANTAB needs one MSv4 partition (#2599)".into());
    };
    let namespace = persisted_namespace(ms.path(), &Default::default()).map_err(message)?;
    if !namespace.describes(ms.catalogue()) {
        return Err("MSv4 ANTAB metadata changed during open".into());
    }
    Metadata::with_times(
        &namespace.subtables,
        ms.integration_extent(*id).map_err(message)?,
    )
}

fn curves(rows: &[Gain], count: usize) -> Result<Vec<AntennaGainCurve>, String> {
    let mut rows: Vec<_> = rows.iter().collect();
    rows.sort_by_key(|r| r.antenna);
    if rows.len() != count
        || rows
            .iter()
            .enumerate()
            .any(|(i, r)| r.antenna as usize != i)
    {
        return Err("MSv4 ANTAB requires one gain per station (#2599)".into());
    }
    Ok(rows
        .into_iter()
        .map(|r| AntennaGainCurve {
            kind: r.kind.into(),
            coefficients: r.coefficients.iter().copied().map(f64::from).collect(),
            sensitivities: r.sensitivities.map(f64::from),
        })
        .collect())
}

fn temperatures(rows: &[Tsys], meta: &Metadata) -> Result<SystemTemperatures, String> {
    let [window] = meta.spw_ids.as_slice() else {
        return Err("MSv4 ANTAB requires one spectral window (#2599)".into());
    };
    let mut rows: Vec<_> = rows.iter().collect();
    rows.sort_by(|a, b| {
        a.antenna
            .cmp(&b.antenna)
            .then_with(|| a.time.total_cmp(&b.time))
    });
    let times: Vec<_> = rows
        .iter()
        .take_while(|r| r.antenna == 0)
        .map(|r| r.time)
        .collect();
    let n = times.len();
    if n == 0
        || n.checked_mul(meta.names.len()) != Some(rows.len())
        || rows.iter().enumerate().any(|(i, r)| {
            r.window != *window || r.antenna as usize != i / n || r.time != times[i % n]
        })
    {
        return Err("MSv4 ANTAB requires the same TSYS epochs at every station (#2599)".into());
    }
    Ok(SystemTemperatures {
        times,
        temperatures: rows
            .into_iter()
            .map(|r| r.temperatures.map(f64::from))
            .collect(),
    })
}

pub(super) fn write(
    ms: &Msv4Observation,
    destination: &std::path::Path,
    metadata: &Metadata,
    gains: Option<&[Gain]>,
    temps: Option<&[Tsys]>,
) -> Result<(), String> {
    let gains = gains
        .map(|rows| curves(rows, metadata.names.len()))
        .transpose()?;
    let temps = temps.map(|rows| temperatures(rows, metadata)).transpose()?;
    let date = time::OffsetDateTime::from_unix_timestamp_nanos(
        ((metadata.gain_time - 40587. * 86400.) * 1e9).round() as i128,
    )
    .map_err(message)?;
    let date = format!(
        "{}T{:02}:{:02}:{:02}.{:03}",
        date.date(),
        date.hour(),
        date.minute(),
        date.second(),
        date.millisecond()
    );
    ms.stage_antenna_calibration(
        destination,
        gains
            .as_deref()
            .map(|rows| (rows, date.as_str(), metadata.gain_interval)),
        temps.as_ref(),
    )
    .map_err(message)
}
