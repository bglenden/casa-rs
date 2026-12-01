// SPDX-License-Identifier: LGPL-3.0-or-later
//! A C++ casacore reader that holds a table open between its lock periods,
//! run in its own process so that a writer under test in another process
//! does not share its `fcntl` locks.
//!
//! Usage: `casacore-held-table-reader <table_dir> [rows_to_keep]`. The table must have an
//! Int column "id". The reader opens the table with `UserLocking` and prints
//! `ready`; then, for each `read` line on stdin, it takes a read lock, reads
//! `id(0)`, releases the lock without closing the table and prints
//! `id <value>`. A `keyword <name>` line similarly reads an Int table keyword
//! and prints `keyword <value>`. It closes the table and exits at end of
//! input. A failure prints `error <message>` and exits with status 1.
//! If `rows_to_keep` is given, the process removes trailing rows under a write
//! lock and releases that lock before it prints `ready`.
//! `casacore-held-table-reader --delete <table_dir>` attempts a casacore
//! deletion from the separate process.

use std::io::{BufRead, Write};
use std::process::ExitCode;

use casa_test_support::{HeldCppTableReader, TableOracle};

fn fail(message: impl std::fmt::Display) -> ExitCode {
    println!("error {message}");
    ExitCode::FAILURE
}

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let (Some(table_dir), rows_to_keep, None) = (args.next(), args.next(), args.next()) else {
        eprintln!(
            "usage: casacore-held-table-reader <table_dir> [rows_to_keep] or --delete <table_dir>"
        );
        return ExitCode::from(2);
    };
    if table_dir == "--delete" {
        let Some(path) = rows_to_keep.as_deref() else {
            return fail("missing table path");
        };
        return match TableOracle::delete(std::path::Path::new(path)) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => fail(error),
        };
    }
    let table_dir = std::path::Path::new(&table_dir);
    let open = match rows_to_keep {
        Some(rows) => match rows.to_str().and_then(|rows| rows.parse::<u64>().ok()) {
            Some(rows) => HeldCppTableReader::open_after_shrink(table_dir, rows),
            None => return fail("rows_to_keep must be an unsigned row count"),
        },
        None => HeldCppTableReader::open(table_dir),
    };
    let mut reader = match open {
        Ok(reader) => reader,
        Err(error) => return fail(error),
    };
    println!("ready");
    for line in std::io::stdin().lock().lines() {
        let line = match line {
            Ok(line) => line,
            Err(error) => return fail(error),
        };
        let command = line.trim();
        let (label, value) = if command == "read" {
            ("id", reader.read_id())
        } else if let Some(name) = command.strip_prefix("keyword ") {
            ("keyword", reader.read_int_keyword(name))
        } else {
            return fail(format!("unknown command {command:?}"));
        };
        match value {
            Ok(value) => println!("{label} {value}"),
            Err(error) => return fail(error),
        }
        if let Err(error) = std::io::stdout().flush() {
            return fail(error);
        }
    }
    ExitCode::SUCCESS
}
