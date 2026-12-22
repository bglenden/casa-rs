// SPDX-License-Identifier: LGPL-3.0-or-later

fn main() {
    println!("cargo:rustc-check-cfg=cfg(coverage)");
    println!("cargo:rerun-if-changed=src/kernels");
    let mut entries: Vec<_> = std::fs::read_dir("src/kernels")
        .expect("src/kernels directory must exist")
        .map(|entry| entry.expect("failed to read src/kernels entry").path())
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("metal"))
        .collect();
    entries.sort();
    for path in entries {
        println!("cargo:rerun-if-changed={}", path.display());
    }
}
