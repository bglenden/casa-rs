// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read-only inspection of casacore table lock bytes.

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    use casa_tables::{LockType, TableLockStatus, table_lock_status};
    use std::process::ExitCode;
    let mut args = std::env::args_os().skip(1);
    let (Some(table), None) = (args.next(), args.next()) else {
        eprintln!("Usage: showtablelock TABLE");
        return ExitCode::FAILURE;
    };
    if table == "--help" || table == "-h" {
        println!(
            "Usage: showtablelock TABLE\nInspect the current table lock without acquiring it."
        );
        return ExitCode::SUCCESS;
    }
    let path = std::path::Path::new(&table);
    if !path.join("table.dat").is_file() {
        eprintln!("{} has no readable table.dat", path.display());
        return ExitCode::FAILURE;
    }
    let status = match table_lock_status(path) {
        Ok(None) => "no visible open handle or lock".to_owned(),
        Ok(Some(TableLockStatus::Local)) => "open in this process".to_owned(),
        Ok(Some(TableLockStatus::External {
            pid,
            lock,
            permanent,
        })) => {
            let state = match lock {
                None => "open without a lock",
                Some(LockType::Read) => "read-locked",
                Some(LockType::Write) => "write-locked",
            };
            let mode = if permanent { " (permanent)" } else { "" };
            format!("{state} by process {pid}{mode}")
        }
        Err(error) => {
            eprintln!("{}: {error}", path.display());
            return ExitCode::FAILURE;
        }
    };
    println!("{}: {status}", path.display());
    ExitCode::SUCCESS
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("showtablelock requires POSIX record locks");
    std::process::ExitCode::FAILURE
}
