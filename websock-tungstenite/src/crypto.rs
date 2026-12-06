//! Simple crypto provider utilities for rustls.
//!
//! This module provides helper functions for working with rustls crypto providers,
//! supporting both ring and aws-lc-rs backends.

use std::sync::Arc;

use rustls::crypto::CryptoProvider;
use rustls::crypto::hash::{self, HashAlgorithm};
use rustls::pki_types::CertificateDer;

/// A shared reference to a crypto provider.
pub type Provider = Arc<CryptoProvider>;

/// Returns the default crypto provider.
///
/// Uses the process default when installed. Otherwise, selects aws-lc-rs
/// when requested without the ring feature, or the built-in ring provider.
pub fn default_provider() -> Provider {
    if let Some(provider) = CryptoProvider::get_default().cloned() {
        return provider;
    }
    #[cfg(all(feature = "aws-lc-rs", not(feature = "ring")))]
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    #[cfg(any(feature = "ring", not(feature = "aws-lc-rs")))]
    #[allow(
        deprecated,
        reason = "ring remains supported for callers selecting this provider"
    )]
    let provider = rustls::crypto::ring::default_provider();
    Arc::new(provider)
}

/// Computes the SHA-256 hash of a certificate using the provided crypto provider.
///
/// Returns [`websock_proto::Error::Unsupported`] if the provider has no TLS 1.3
/// cipher suite with a SHA-256 hash implementation.
pub fn sha256(
    provider: &Provider,
    cert: &CertificateDer<'_>,
) -> websock_proto::Result<hash::Output> {
    provider
        .cipher_suites
        .iter()
        .find_map(|suite| {
            let hash = suite.tls13()?.common.hash_provider;
            (hash.algorithm() == HashAlgorithm::SHA256).then(|| hash.hash(cert))
        })
        .ok_or_else(|| {
            websock_proto::Error::Unsupported("provider has no TLS 1.3 SHA-256 cipher suite".into())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certificate_hash_requires_a_sha256_suite() {
        let cert = CertificateDer::from(&b""[..]);
        let mut provider = default_provider();
        assert_eq!(
            sha256(&provider, &cert).unwrap().as_ref(),
            &[
                0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14, 0x9a, 0xfb, 0xf4, 0xc8, 0x99, 0x6f,
                0xb9, 0x24, 0x27, 0xae, 0x41, 0xe4, 0x64, 0x9b, 0x93, 0x4c, 0xa4, 0x95, 0x99, 0x1b,
                0x78, 0x52, 0xb8, 0x55,
            ]
        );
        Arc::make_mut(&mut provider).cipher_suites.clear();
        assert!(matches!(
            sha256(&provider, &cert),
            Err(websock_proto::Error::Unsupported(_))
        ));
    }
}
