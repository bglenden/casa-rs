// SPDX-License-Identifier: LGPL-3.0-or-later
//! HTTP configuration shared by calibration archive readers.

use std::{fs, io, path::Path, time::Duration};

use ureq::tls::{PemItem, RootCerts, TlsConfig, parse_pem};

/// External archive configuration for prior calibration generation.
#[derive(Debug, Clone, Copy, Default)]
pub struct GencalServiceOptions<'a> {
    /// Optional PEM root-certificate bundle path (for example from `SSL_CERT_FILE`).
    pub ssl_cert_file: Option<&'a Path>,
    /// Optional primary ALMA Jy/K database URL (for example from `JYPERKDB_URL`).
    pub jyperk_url: Option<&'a str>,
    /// Optional local directory containing yearly VLA baseline-correction files
    /// (`2010.htm`, `2011.htm`, ...; for example from `CASA_RS_VLA_ANTPOS_DIR`).
    pub vla_antpos_dir: Option<&'a Path>,
}

/// Creates a client with the supplied global request timeout and optional
/// PEM root-certificate bundle (for example from `SSL_CERT_FILE`).
///
/// When `ssl_cert_file` is `Some` and non-empty, returns an error when that
/// bundle cannot be read, parsed, or found to contain certificates.
/// Otherwise uses the default roots.
pub fn agent(timeout: Duration, ssl_cert_file: Option<&Path>) -> io::Result<ureq::Agent> {
    let mut config = ureq::Agent::config_builder().timeout_global(Some(timeout));
    // Honor an explicitly configured trust bundle used by institutional HTTP
    // proxies. The standard public roots remain the default otherwise.
    if let Some(path) = ssl_cert_file.filter(|path| !path.as_os_str().is_empty()) {
        let bundle = fs::read(path)?;
        let mut certificates = Vec::new();
        for item in parse_pem(&bundle) {
            if let PemItem::Certificate(certificate) = item.map_err(io::Error::other)? {
                certificates.push(certificate);
            }
        }
        if certificates.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SSL_CERT_FILE contains no certificates",
            ));
        }
        let tls = TlsConfig::builder()
            .root_certs(RootCerts::from(certificates))
            .build();
        config = config.tls_config(tls);
    }
    Ok(config.build().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_uses_explicit_ssl_cert_file_parameter() {
        assert!(agent(Duration::from_secs(1), None).is_ok());
        assert!(agent(Duration::from_secs(1), Some(Path::new(""))).is_ok());

        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.pem");
        let error = agent(Duration::from_secs(1), Some(&missing)).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);

        let empty = dir.path().join("empty.pem");
        fs::write(&empty, b"").unwrap();
        let error = agent(Duration::from_secs(1), Some(&empty)).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error
                .to_string()
                .contains("SSL_CERT_FILE contains no certificates")
        );
    }
}
