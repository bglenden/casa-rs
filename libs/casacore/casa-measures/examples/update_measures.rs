// SPDX-License-Identifier: LGPL-3.0-or-later
//! Download and install the latest CASA-compatible measures runtime.
//!
//! Usage:
//! `cargo run --example update_measures -p casa-measures --features update -- [--data-dir DIR]`
//!
//! If no directory is given, defaults to `CASA_RS_MEASURESPATH` when set or
//! `~/.casa/data` otherwise.

fn main() {
    #[cfg(not(feature = "update"))]
    {
        eprintln!("This example requires the 'update' feature:");
        eprintln!("  cargo run --example update_measures -p casa-measures --features update");
        std::process::exit(1);
    }

    #[cfg(feature = "update")]
    {
        let data_dir = match parse_data_dir() {
            Ok(Some(dir)) => dir,
            Ok(None) => return,
            Err(message) => {
                eprintln!("Error: {message}");
                std::process::exit(1);
            }
        };
        println!(
            "Refreshing CASA-compatible measures runtime in {}",
            data_dir.display()
        );

        match casa_measures::update::refresh_measures_path(&data_dir) {
            Ok(result) => {
                println!("Installed: {}", result.path.display());
                if let Some(previous) = result.previous_path {
                    println!("Previous data retained at: {}", previous.display());
                }
                println!("casarundata: {}", result.casarundata_version);
                println!("measures: {}", result.measures_version);
                println!("site: {}", result.measures_site);
            }
            Err(error) => {
                eprintln!("Error: {error}");
                std::process::exit(1);
            }
        }
    }
}

#[cfg(feature = "update")]
fn parse_data_dir() -> Result<Option<std::path::PathBuf>, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut data_dir = None;
    let mut idx = 0usize;
    while idx < args.len() {
        match args[idx].as_str() {
            "-h" | "--help" => {
                println!(
                    "Usage: update_measures [--data-dir DIR]\n\n\
                     Download and install CASA measures runtime data into DIR\n\
                     (defaults to $CASA_RS_MEASURESPATH or ~/.casa/data)."
                );
                return Ok(None);
            }
            "--data-dir" => {
                let dir = args
                    .get(idx + 1)
                    .ok_or_else(|| "--data-dir requires a directory argument".to_string())?;
                data_dir = Some(std::path::PathBuf::from(dir));
                idx += 2;
            }
            arg if arg.starts_with("--data-dir=") => {
                let dir = &arg["--data-dir=".len()..];
                if dir.is_empty() {
                    return Err("--data-dir requires a non-empty directory argument".to_string());
                }
                data_dir = Some(std::path::PathBuf::from(dir));
                idx += 1;
            }
            unknown => {
                return Err(format!("unrecognized argument: {unknown}"));
            }
        }
    }
    match data_dir {
        Some(dir) => Ok(Some(dir)),
        None => casa_measures::update::default_update_path()
            .map(Some)
            .map_err(|error| error.to_string()),
    }
}
