// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA online flag selection and persistence for the admitted ASDM profile.

use casa_core::quanta::format::{YMD, format_time};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{RecordField, RecordValue, ScalarValue, Value};

use super::metadata::{ArchiveMetadata, FlagCommand};
use super::{Result, invalid, storage, unsupported};

const DAY_S: f64 = 86_400.0;

struct Command {
    antenna: Option<usize>,
    windows: Vec<String>,
    products: Option<Vec<&'static str>>,
    start_s: f64,
    end_s: f64,
    timerange: String,
    reason: String,
}

/// CASA sets FLAG_ROW for a command without a spectral-window or product
/// selector. Explicit selections can fill FLAG independently of FLAG_ROW.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Mask {
    pub(super) products: u8,
    pub(super) row: bool,
}

impl Mask {
    fn merge(&mut self, other: Self) {
        self.products |= other.products;
        self.row |= other.row;
    }

    pub(super) fn joined(mut self, other: Self) -> Self {
        self.merge(other);
        self
    }
}

pub(super) struct OnlineFlags {
    commands: Vec<Command>,
    min_start_s: f64,
    max_end_s: f64,
}

impl OnlineFlags {
    pub(super) fn new(metadata: &ArchiveMetadata, padding_s: f64) -> Result<Self> {
        if !padding_s.is_finite() || padding_s < 0.0 {
            return Err(invalid("invalid ASDM online flag time padding"));
        }
        let seconds = Unit::new("s").map_err(storage)?;
        let commands: Vec<Command> = metadata
            .flags
            .iter()
            .map(|raw| Command::from_raw(raw, padding_s, metadata, &seconds))
            .collect::<Result<_>>()?;
        let (min_start_s, max_end_s) = commands.iter().fold(
            (f64::INFINITY, f64::NEG_INFINITY),
            |(min_s, max_e), command| (min_s.min(command.start_s), max_e.max(command.end_s)),
        );
        Ok(Self {
            commands,
            min_start_s,
            max_end_s,
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.commands.is_empty()
    }

    pub(super) fn masks(
        &self,
        time_s: f64,
        window: &str,
        products: &[String],
        antennas: &mut [Mask],
    ) {
        antennas.fill(Mask::default());
        if self.commands.is_empty() || !(self.min_start_s..=self.max_end_s).contains(&time_s) {
            return;
        }
        let all_products = if products.len() >= 8 {
            u8::MAX
        } else {
            (1_u8 << products.len()) - 1
        };
        let mut everyone = Mask::default();
        for command in &self.commands {
            if !(command.start_s..=command.end_s).contains(&time_s)
                || (!command.windows.is_empty()
                    && !command.windows.iter().any(|name| name == window))
            {
                continue;
            }
            let products = if let Some(selected) = &command.products {
                products
                    .iter()
                    .enumerate()
                    .take(8)
                    .fold(0, |mask, (index, product)| {
                        mask | (u8::from(selected.contains(&product.as_str())) << index)
                    })
            } else {
                all_products
            };
            let addition = Mask {
                products,
                row: command.windows.is_empty() && command.products.is_none(),
            };
            match command.antenna {
                Some(antenna) => antennas[antenna].merge(addition),
                None => everyone.merge(addition),
            }
        }
        for mask in antennas {
            mask.merge(everyone);
        }
    }

    pub(super) fn table_rows(&self, metadata: &ArchiveMetadata, applied: bool) -> Vec<RecordValue> {
        self.commands
            .iter()
            .map(|command| command.table_row(metadata, applied))
            .collect()
    }
}

impl Command {
    fn from_raw(
        raw: &FlagCommand,
        padding_s: f64,
        metadata: &ArchiveMetadata,
        seconds: &Unit,
    ) -> Result<Self> {
        let antenna = match raw.antennas.as_slice() {
            [] => None,
            [antenna] if *antenna < metadata.antennas.len() => Some(*antenna),
            [_] => return Err(invalid("ASDM flag references an unknown antenna")),
            _ => return Err(unsupported("an ASDM online flag with several antennas")),
        };
        // The CASA command selects names. Several input IDs can share the
        // named window across scans or configurations.
        let windows =
            raw.windows
                .iter()
                .map(|&id| {
                    let definition = metadata.windows.get(id).ok_or_else(|| {
                        invalid("ASDM flag references an unknown spectral window")
                    })?;
                    if definition.name.is_empty() {
                        return Err(unsupported(
                            "an ASDM flag addressing an unnamed spectral window",
                        ));
                    }
                    Ok(definition.name.clone())
                })
                .collect::<Result<_>>()?;
        if raw
            .polarization_types
            .iter()
            .any(|pol| !matches!(pol.as_str(), "X" | "Y" | "R" | "L"))
        {
            return Err(unsupported(
                "ASDM online flag polarization other than X, Y, R or L",
            ));
        }
        let has = |label| raw.polarization_types.iter().any(|pol| pol == label);
        let products = match (has("R"), has("L"), has("X"), has("Y")) {
            (true, true, false, false) => Some(vec!["RR", "RL", "LR", "LL"]),
            (true, false, false, false) => Some(vec!["RR", "RL", "LR"]),
            (false, true, false, false) => Some(vec!["LL", "LR", "RL"]),
            (false, false, true, true) => Some(vec!["XX", "XY", "YX", "YY"]),
            (false, false, true, false) => Some(vec!["XX", "XY", "YX"]),
            (false, false, false, true) => Some(vec!["YY", "YX", "XY"]),
            (false, false, false, false) => None,
            _ => {
                return Err(unsupported(
                    "an ASDM flag with mixed linear and circular receptors",
                ));
            }
        };
        let start = raw.start_ns as f64 * 1e-9 - padding_s;
        let end = raw.end_ns as f64 * 1e-9 + padding_s;
        if raw.start_ns > raw.end_ns || !start.is_finite() || !end.is_finite() || start > end {
            return Err(invalid("invalid ASDM online flag time interval"));
        }
        // CASA builds the timerange string before applying the command. Use
        // those same millisecond bounds to select numeric integrations.
        let serialize = |time: f64| format_time(time / DAY_S, YMD, 9);
        let parse = |bound: &str| {
            let value = Quantity::read_at(bound, 0.).map_err(storage)?;
            let time = value.get_value_in(seconds).map_err(storage)?;
            Ok::<_, casa_observation::ObservationError>((time * 1_000.).round() * 0.001)
        };
        let start = serialize(start);
        let end = serialize(end);
        Ok(Self {
            antenna,
            windows,
            products,
            start_s: parse(&start)?,
            end_s: parse(&end)?,
            timerange: format!("{start}~{end}"),
            reason: raw.reason.replace(' ', "_"),
        })
    }

    fn table_row(&self, metadata: &ArchiveMetadata, applied: bool) -> RecordValue {
        let antenna = self.antenna.map_or_else(String::new, |id| {
            format!("{}&&*", metadata.antennas[id].name)
        });
        let mut command = format!("antenna='{antenna}' timerange='{}'", self.timerange);
        if !self.windows.is_empty() {
            let names = self
                .windows
                .iter()
                .map(|name| format!("\"{name}\""))
                .collect::<Vec<_>>()
                .join(",");
            command.push_str(&format!(" spw='{names}'"));
        }
        if let Some(products) = &self.products {
            let names = products.join(",");
            command.push_str(&format!(" correlation='{names}'"));
        }
        RecordValue::new(vec![
            RecordField::new("APPLIED", Value::from(ScalarValue::Bool(applied))),
            RecordField::new("COMMAND", Value::Scalar(ScalarValue::String(command))),
            RecordField::new("INTERVAL", Value::from(ScalarValue::Float64(0.))),
            RecordField::new("LEVEL", Value::from(ScalarValue::Int32(0_i32))),
            RecordField::new(
                "REASON",
                Value::Scalar(ScalarValue::String(self.reason.clone())),
            ),
            RecordField::new("SEVERITY", Value::from(ScalarValue::Int32(0_i32))),
            // CASA's FLAG_CMD writer keeps the selected limits in COMMAND.
            RecordField::new("TIME", Value::from(ScalarValue::Float64(0.))),
            RecordField::new("TYPE", Value::Scalar(ScalarValue::String(String::new()))),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asdm_import::metadata::Antenna;

    #[test]
    fn flag_command_cells_match_pinned_casa_order_and_half_millisecond_rounding() {
        let mut metadata = ArchiveMetadata::default();
        for name in ["CM02", "ea27"] {
            metadata.antennas.push(Antenna {
                name: name.to_owned(),
                station_position: [0.; 3],
            });
        }
        let seconds = Unit::new("s").unwrap();
        for (start_ns, end_ns, antenna, pol, expected) in [
            (
                4_891_197_465_666_518_000,
                4_891_197_468_508_500_000,
                0,
                None,
                "antenna='CM02&&*' timerange='2013/11/15/01:57:45.667~2013/11/15/01:57:48.508'",
            ),
            (
                4_836_666_656_009_999_360,
                4_836_666_656_030_000_128,
                1,
                Some("R"),
                "antenna='ea27&&*' timerange='2012/02/22/22:30:56.010~2012/02/22/22:30:56.030' correlation='RR,RL,LR'",
            ),
        ] {
            let raw = FlagCommand {
                start_ns,
                end_ns,
                reason: "independent reference".into(),
                antennas: vec![antenna],
                windows: Vec::new(),
                polarization_types: pol.into_iter().map(str::to_owned).collect(),
            };
            let row = Command::from_raw(&raw, 0., &metadata, &seconds)
                .unwrap()
                .table_row(&metadata, false);
            let s = |value: &str| Value::Scalar(ScalarValue::String(value.to_owned()));
            assert_eq!(row.get("COMMAND"), Some(&s(expected)));
            assert_eq!(row.get("TYPE"), Some(&s("")));
            assert_eq!(
                row.get("APPLIED"),
                Some(&Value::Scalar(ScalarValue::Bool(false)))
            );
            for column in ["INTERVAL", "TIME"] {
                assert_eq!(
                    row.get(column),
                    Some(&Value::Scalar(ScalarValue::Float64(0.)))
                );
            }
        }
    }

    #[test]
    fn product_union_and_window_specific_commands_keep_the_independent_row_flag_clear() {
        let command = |products: &[&'static str], antenna| Command {
            antenna: Some(antenna),
            windows: vec!["target".into()],
            products: (!products.is_empty()).then(|| products.to_vec()),
            start_s: 10.,
            end_s: 15.,
            timerange: String::new(),
            reason: String::new(),
        };
        let unrestricted = Command {
            windows: Vec::new(),
            antenna: Some(3),
            ..command(&[], 2)
        };
        let all_products = Command {
            windows: Vec::new(),
            ..command(&["XX", "YY"], 4)
        };
        let flags = OnlineFlags {
            commands: vec![
                command(&["XX"], 0),
                command(&["YY"], 1),
                command(&[], 2),
                unrestricted,
                all_products,
            ],
            min_start_s: 10.,
            max_end_s: 15.,
        };
        let pol = ["XX".to_owned(), "YY".to_owned()];
        let mut antennas = [Mask::default(); 5];
        flags.masks(10., "target", &pol, &mut antennas);
        assert_eq!(
            antennas[0].joined(antennas[1]),
            Mask {
                products: 3,
                row: false
            }
        );
        assert_eq!(
            antennas[0].joined(antennas[2]),
            Mask {
                products: 3,
                row: false
            }
        );
        assert_eq!(
            antennas[0].joined(antennas[3]),
            Mask {
                products: 3,
                row: true
            }
        );
        assert_eq!(
            antennas[4],
            Mask {
                products: 3,
                row: false
            }
        );
        flags.masks(9.99, "target", &pol, &mut antennas);
        assert_eq!(antennas, [Mask::default(); 5]);
        flags.masks(10., "other", &pol, &mut antennas);
        assert_eq!(antennas[..3], [Mask::default(); 3]);
        assert_eq!(
            antennas[3],
            Mask {
                products: 3,
                row: true
            }
        );
    }

    #[test]
    fn masks_reject_nan_time_handle_eight_plus_products_and_new_rejects_bad_padding() {
        let metadata = ArchiveMetadata::default();
        assert!(OnlineFlags::new(&metadata, -1.0).is_err());
        assert!(OnlineFlags::new(&metadata, f64::NAN).is_err());
        assert!(OnlineFlags::new(&metadata, f64::INFINITY).is_err());

        let flags = OnlineFlags {
            commands: vec![
                Command {
                    antenna: Some(0),
                    windows: Vec::new(),
                    products: None,
                    start_s: 10.,
                    end_s: 20.,
                    timerange: String::new(),
                    reason: String::new(),
                },
                Command {
                    antenna: Some(1),
                    windows: Vec::new(),
                    products: Some(vec!["XX"]),
                    start_s: 10.,
                    end_s: 20.,
                    timerange: String::new(),
                    reason: String::new(),
                },
            ],
            min_start_s: 10.,
            max_end_s: 20.,
        };
        let nine_products: Vec<String> = (0..9)
            .map(|i| if i == 0 { "XX".into() } else { format!("P{i}") })
            .collect();
        let mut antennas = [Mask::default(); 2];
        flags.masks(f64::NAN, "w", &nine_products, &mut antennas);
        assert_eq!(antennas, [Mask::default(); 2]);

        flags.masks(15., "w", &nine_products, &mut antennas);
        assert_eq!(
            antennas[0],
            Mask {
                products: u8::MAX,
                row: true
            }
        );
        assert_eq!(
            antennas[1],
            Mask {
                products: 1,
                row: false
            }
        );
    }
}
